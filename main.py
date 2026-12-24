
import os
import re
import json
import time
import math
import sqlite3
import threading
import logging
from datetime import datetime, timezone

import requests
import websocket
import pandas as pd
from flask import Flask, jsonify

# ==================================================
# ZARGOLD - HIVA LIVE PRICE + SIGNAL + TELEGRAM
# Manual trading only - No automatic orders
# ==================================================

app = Flask(__name__)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

HIVA_WS = "wss://hivaex.ir/ounce/ws/ounce/live-bars/"
HIVA_SUB = "0~hivaex~ounce~gold"

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
TWELVE_DATA_KEY = os.getenv("TWELVE_DATA_API_KEY", "").strip()

DB_PATH = os.getenv("ZARGOLD_DB_PATH", "zargold.sqlite3")

MAX_AGE = 15
RISK = 4.0
COOLDOWN = 15 * 60

PRICE = None
PRICE_AT = 0.0
PRICE_LOCK = threading.Lock()

LAST_SIGNAL_CANDLE = None
LAST_SIGNAL_AT = 0.0

STOP_EVENT = threading.Event()
TELEGRAM_OFFSET = 0
TELEGRAM_LOCK = threading.Lock()


# ---------------- DATABASE ----------------

def db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.execute("""
        CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            direction TEXT NOT NULL,
            entry REAL NOT NULL,
            sl REAL NOT NULL,
            tp1 REAL NOT NULL,
            tp2 REAL NOT NULL,
            tp3 REAL NOT NULL,
            status TEXT NOT NULL DEFAULT 'OPEN',
            created_at TEXT NOT NULL
        )
    """)
    con.commit()
    return con


def save_trade(signal):
    con = db()
    try:
        cur = con.execute("""
            INSERT INTO trades
            (direction, entry, sl, tp1, tp2, tp3, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, 'OPEN', ?)
        """, (
            signal["direction"],
            signal["entry"],
            signal["sl"],
            signal["tp1"],
            signal["tp2"],
            signal["tp3"],
            datetime.now(timezone.utc).isoformat()
        ))
        con.commit()
        return cur.lastrowid
    finally:
        con.close()


def update_trade(trade_id, status):
    con = db()
    try:
        cur = con.execute(
            "UPDATE trades SET status=? WHERE id=? AND status='OPEN'",
            (status, trade_id)
        )
        con.commit()
        return cur.rowcount > 0
    finally:
        con.close()


def trade_stats():
    con = db()
    try:
        rows = con.execute("""
            SELECT status, COUNT(*) FROM trades GROUP BY status
        """).fetchall()
        return {status: count for status, count in rows}
    finally:
        con.close()


# ---------------- HIVA PRICE ----------------

def parse_hiva(message):
    try:
        data = json.loads(message)

        if isinstance(data, list):
            items = data
        else:
            items = [data]

        for item in items:
            if not isinstance(item, dict):
                continue

            symbol = item.get("TSYM")
            raw_price = item.get("P", item.get("price"))

            if raw_price is None:
                continue

            if symbol is not None and str(symbol).lower() != "gold":
                continue

            price = float(raw_price)

            if math.isfinite(price) and price > 0:
                return price

    except Exception as exc:
        logging.warning("HIVA MESSAGE PARSE: %s", exc)

    return None


def on_hiva_message(ws, message):
    global PRICE, PRICE_AT

    logging.info("HIVA RAW MESSAGE: %s", str(message)[:400])

    price = parse_hiva(message)

    if price is not None:
        with PRICE_LOCK:
            PRICE = price
            PRICE_AT = time.time()

        logging.info("HIVA PRICE: %.2f", price)


def hiva_worker():
    while not STOP_EVENT.is_set():
        try:
            def opened(ws):
                logging.info("HIVA CONNECTED - SUBSCRIBING")
                ws.send(HIVA_SUB)

            def closed(ws, code, reason):
                logging.warning(
                    "HIVA CLOSED: code=%s reason=%s",
                    code, reason
                )

            ws = websocket.WebSocketApp(
                HIVA_WS,
                on_open=opened,
                on_message=on_hiva_message,
                on_error=lambda ws, err: logging.error(
                    "HIVA WS ERROR: %s", err
                ),
                on_close=closed,
                header=[
                    "Origin: https://hivaex.ir",
                    "User-Agent: Mozilla/5.0"
                ]
            )

            ws.run_forever(
                ping_interval=20,
                ping_timeout=10
            )

        except Exception:
            logging.exception("HIVA WORKER ERROR")

        STOP_EVENT.wait(5)


def live_price():
    with PRICE_LOCK:
        price = PRICE
        updated = PRICE_AT

    age = time.time() - updated if updated else None

    valid = (
        price is not None
        and age is not None
        and age <= MAX_AGE
    )

    return {
        "price": price if valid else None,
        "age": round(age, 2) if age is not None else None,
        "valid": valid,
        "source": "HIVA"
    }


# ---------------- CANDLE DATA ----------------

def get_candles(interval, outputsize=500):
    if not TWELVE_DATA_KEY:
        raise RuntimeError("TWELVE_DATA_API_KEY تنظیم نشده است")

    response = requests.get(
        "https://api.twelvedata.com/time_series",
        params={
            "symbol": "XAU/USD",
            "interval": interval,
            "outputsize": outputsize,
            "apikey": TWELVE_DATA_KEY,
            "format": "JSON"
        },
        timeout=20
    )

    response.raise_for_status()
    data = response.json()

    if "values" not in data:
        raise RuntimeError(
            "Twelve Data: " + str(data.get("message", data))
        )

    frame = pd.DataFrame(data["values"])

    for col in ["open", "high", "low", "close"]:
        frame[col] = pd.to_numeric(frame[col], errors="coerce")

    frame["datetime"] = pd.to_datetime(
        frame["datetime"], utc=True
    )

    frame = frame.dropna().sort_values("datetime")

    # Exclude the currently forming candle.
    now = pd.Timestamp.now(tz="UTC")
    frame = frame[frame["datetime"] < now]

    return frame.reset_index(drop=True)


# ---------------- INDICATORS ----------------

def calculate_indicators(frame):
    close = frame["close"]
    high = frame["high"]
    low = frame["low"]

    if len(frame) < 60:
        raise RuntimeError("تعداد کندل‌ها کافی نیست")

    ema20 = close.ewm(span=20, adjust=False).mean()
    ema50 = close.ewm(span=50, adjust=False).mean()

    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1/14, adjust=False, min_periods=14
    ).mean()

    avg_loss = loss.ewm(
        alpha=1/14, adjust=False, min_periods=14
    ).mean()

    rs = avg_gain / avg_loss.replace(0, float("nan"))
    rsi = 100 - (100 / (1 + rs))

    previous_close = close.shift(1)

    tr = pd.concat([
        high - low,
        (high - previous_close).abs(),
        (low - previous_close).abs()
    ], axis=1).max(axis=1)

    atr = tr.ewm(
        alpha=1/14, adjust=False, min_periods=14
    ).mean()

    up = high.diff()
    down = -low.diff()

    plus_dm = up.where(
        (up > down) & (up > 0), 0.0
    )

    minus_dm = down.where(
        (down > up) & (down > 0), 0.0
    )

    atr_smooth = tr.ewm(
        alpha=1/14, adjust=False, min_periods=14
    ).mean()

    pdi = 100 * plus_dm.ewm(
        alpha=1/14, adjust=False
    ).mean() / atr_smooth

    mdi = 100 * minus_dm.ewm(
        alpha=1/14, adjust=False
    ).mean() / atr_smooth

    dx = (
        100 * (pdi - mdi).abs() /
        (pdi + mdi).replace(0, float("nan"))
    )

    adx = dx.ewm(
        alpha=1/14, adjust=False, min_periods=14
    ).mean()

    return {
        "ema20": float(ema20.iloc[-1]),
        "ema50": float(ema50.iloc[-1]),
        "rsi": float(rsi.iloc[-1]),
        "atr": float(atr.iloc[-1]),
        "pdi": float(pdi.iloc[-1]),
        "mdi": float(mdi.iloc[-1]),
        "adx": float(adx.iloc[-1]),
        "close": float(close.iloc[-1]),
        "candle_time": str(frame["datetime"].iloc[-1])
    }


# ---------------- SIGNAL ENGINE ----------------

def analyze():
    result = {
        "status": "NO ENTRY",
        "reasons": [],
        "source": "HIVA"
    }

    price_data = live_price()

    if not price_data["valid"]:
        result["reasons"].append(
            "قیمت زنده هیوا تازه نیست؛ ورود ممنوع"
        )
        result["price"] = None
        result["price_age"] = price_data["age"]
        return result

    result["price"] = price_data["price"]
    result["price_age"] = price_data["age"]

    intervals = {
        "5m": "5min",
        "15m": "15min",
        "1h": "1h",
        "4h": "4h"
    }

    indicators = {}

    try:
        for tf, interval in intervals.items():
            candles = get_candles(interval, 500)
            indicators[tf] = calculate_indicators(candles)

    except Exception as exc:
        result["reasons"].append(str(exc))
        return result

    result["timeframes"] = indicators

    trends = {}

    for tf, values in indicators.items():
        if values["ema20"] > values["ema50"]:
            trends[tf] = "UP"
        elif values["ema20"] < values["ema50"]:
            trends[tf] = "DOWN"
        else:
            trends[tf] = "FLAT"

    if all(value == "UP" for value in trends.values()):
        direction = "BUY"

    elif all(value == "DOWN" for value in trends.values()):
        direction = "SELL"

    else:
        result["reasons"].append(
            "روند چهار تایم‌فریم هم‌جهت نیست"
        )
        return result

    base = indicators["5m"]

    if base["adx"] < 18:
        result["reasons"].append("ADX کمتر از 18 است")
        return result

    if direction == "BUY":
        if not (54 <= base["rsi"] <= 68):
            result["reasons"].append("RSI خرید تأیید نمی‌کند")
            return result

        if base["pdi"] <= base["mdi"]:
            result["reasons"].append("DMI خرید تأیید نمی‌کند")
            return result

    else:
        if not (32 <= base["rsi"] <= 46):
            result["reasons"].append("RSI فروش تأیید نمی‌کند")
            return result

        if base["mdi"] <= base["pdi"]:
            result["reasons"].append("DMI فروش تأیید نمی‌کند")
            return result

    price = float(price_data["price"])
    candle_close = base["close"]
    atr = base["atr"]

    if atr <= 0 or abs(price - candle_close) > atr * 0.75:
        result["reasons"].append(
            "فاصله قیمت هیوا از کندل بیش از حد مجاز است"
        )
        return result

    # Candle close position filter
    candle = get_candles("5min", 500).iloc[-1]
    candle_range = float(candle["high"] - candle["low"])

    if candle_range <= 0:
        result["reasons"].append("دامنه کندل معتبر نیست")
        return result

    close_position = (
        float(candle["close"]) - float(candle["low"])
    ) / candle_range

    if direction == "BUY" and close_position < 0.65:
        result["reasons"].append(
            "موقعیت بسته‌شدن کندل برای خرید مناسب نیست"
        )
        return result

    if direction == "SELL" and close_position > 0.35:
        result["reasons"].append(
            "موقعیت بسته‌شدن کندل برای فروش مناسب نیست"
        )
        return result

    entry = round(price, 2)

    if direction == "BUY":
        sl = entry - RISK
        tp1 = entry + 4
        tp2 = entry + 6
        tp3 = entry + 8
    else:
        sl = entry + RISK
        tp1 = entry - 4
        tp2 = entry - 6
        tp3 = entry - 8

    result.update({
        "status": direction,
        "direction": direction,
        "entry": entry,
        "sl": round(sl, 2),
        "tp1": round(tp1, 2),
        "tp2": round(tp2, 2),
        "tp3": round(tp3, 2),
        "reasons": [
            "روند چهار تایم‌فریم هم‌جهت است",
            "فیلترهای RSI، DMI، ADX و کندل تأیید شده‌اند",
            "قیمت ورود از هیوا دریافت شده است"
        ]
    })

    return result


# ---------------- TELEGRAM ----------------

def send_telegram(message):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        logging.warning("TELEGRAM SETTINGS MISSING")
        return False

    try:
        response = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": message
            },
            timeout=15
        )

        logging.info("TELEGRAM STATUS: %s", response.status_code)
        return response.ok

    except Exception:
        logging.exception("TELEGRAM SEND ERROR")
        return False


def format_signal(signal):
    if signal["status"] not in ("BUY", "SELL"):
        return (
            "ZARGOLD\n"
            "⛔ فعلاً ورود نداریم\n\n"
            + "\n".join(signal.get("reasons", []))
        )

    return (
        f"ZARGOLD {signal['status']}\n"
        f"منبع قیمت: HIVA\n"
        f"ورود: {signal['entry']}\n"
        f"حد ضرر: {signal['sl']}\n"
        f"TP1: {signal['tp1']}\n"
        f"TP2: {signal['tp2']}\n"
        f"TP3: {signal['tp3']}\n\n"
        f"ریسک ثابت: 4 دلار\n"
        f"سن قیمت: {signal['price_age']} ثانیه\n"
        "اجرای معامله فقط دستی است."
    )


def handle_command(text):
    text = text.strip()
    command, _, argument = text.partition(" ")

    if command in ("/start", "/help"):
        return (
            "ZARGOLD\n\n"
            "/status - قیمت زنده هیوا\n"
            "/check - بررسی سیگنال\n"
            "/stats - آمار معاملات\n"
            "/enter ID - ثبت ورود دستی\n"
            "/win ID - ثبت برد\n"
            "/loss ID - ثبت باخت"
        )

    if command == "/status":
        data = live_price()

        if not data["valid"]:
            return (
                "قیمت زنده هیوا در دسترس نیست.\n"
                f"سن آخرین قیمت: {data['age']}"
            )

        return (
            f"قیمت زنده HIVA: {data['price']}\n"
            f"سن قیمت: {data['age']} ثانیه"
        )

    if command == "/check":
        global LAST_SIGNAL_CANDLE, LAST_SIGNAL_AT

        signal = analyze()

        if signal["status"] in ("BUY", "SELL"):
            candle_id = signal["timeframes"]["5m"]["candle_time"]
            now = time.time()

            if candle_id == LAST_SIGNAL_CANDLE:
                return "این کندل قبلاً بررسی و سیگنال آن ثبت شده است."

            if now - LAST_SIGNAL_AT < COOLDOWN:
                return "فاصله زمانی مجاز بین سیگنال‌ها هنوز کامل نشده است."

            con = db()
            try:
                opened = con.execute(
                    "SELECT COUNT(*) FROM trades WHERE status IN ('OPEN','ENTERED')"
                ).fetchone()[0]
            finally:
                con.close()

            if opened:
                return "یک معامله باز ثبت شده است؛ ابتدا نتیجه آن را مشخص کنید."

            trade_id = save_trade(signal)
            LAST_SIGNAL_CANDLE = candle_id
            LAST_SIGNAL_AT = now

            return format_signal(signal) + f"\n\nشناسه ثبت: {trade_id}"

        return format_signal(signal)

    if command == "/stats":
        stats = trade_stats()
        return (
            "آمار معاملات ثبت‌شده:\n"
            f"باز: {stats.get('OPEN', 0) + stats.get('ENTERED', 0)}\n"
            f"برد: {stats.get('WIN', 0)}\n"
            f"باخت: {stats.get('LOSS', 0)}\n"
            f"نامشخص: {stats.get('AMBIGUOUS', 0)}"
        )

    match = re.fullmatch(r"/(enter|win|loss)\s+(\d+)", text)

    if match:
        action = match.group(1)
        trade_id = int(match.group(2))

        if action == "enter":
            ok = update_trade(trade_id, "ENTERED")
            return "ورود دستی ثبت شد." if ok else "شناسه باز پیدا نشد."

        if action == "win":
            ok = update_trade(trade_id, "WIN")
            return "برد ثبت شد." if ok else "شناسه باز پیدا نشد."

        if action == "loss":
            ok = update_trade(trade_id, "LOSS")
            return "باخت ثبت شد." if ok else "شناسه باز پیدا نشد."

    return "دستور نامعتبر است. /help را بفرستید."


def telegram_worker():
    global TELEGRAM_OFFSET

    if not TELEGRAM_TOKEN:
        logging.warning("TELEGRAM TOKEN NOT SET")
        return

    api = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"

    while not STOP_EVENT.is_set():
        try:
            response = requests.get(
                api + "/getUpdates",
                params={
                    "offset": TELEGRAM_OFFSET,
                    "timeout": 25
                },
                timeout=35
            )

            data = response.json()

            if not data.get("ok"):
                time.sleep(5)
                continue

            for update in data.get("result", []):
                TELEGRAM_OFFSET = update["update_id"] + 1

                message = update.get("message", {})
                chat = message.get("chat", {})
                chat_id = str(chat.get("id", ""))

                # Only respond to the configured private chat.
                if TELEGRAM_CHAT_ID and chat_id != TELEGRAM_CHAT_ID:
                    continue

                text = message.get("text", "")

                if not text:
                    continue

                answer = handle_command(text)
                send_telegram(answer)

        except Exception:
            logging.exception("TELEGRAM POLLING ERROR")
            time.sleep(5)


# ---------------- WEB ENDPOINTS ----------------

@app.route("/")
def home():
    return jsonify({
        "app": "ZARGOLD",
        "status": "running",
        "price_source": "HIVA",
        "manual_trading_only": True
    })


@app.route("/health")
def health():
    data = live_price()

    return jsonify({
        "status": "ok" if data["valid"] else "waiting_for_hiva",
        **data
    })


@app.route("/price")
def price_endpoint():
    data = live_price()
    return jsonify(data), 200 if data["valid"] else 503


@app.route("/check")
@app.route("/analysis")
def analysis_endpoint():
    return jsonify(analyze())


# ---------------- START ----------------

if __name__ == "__main__":
    logging.info("ZARGOLD STARTING")
    logging.info("PRICE SOURCE: HIVA")

    threading.Thread(
        target=hiva_worker,
        daemon=True
    ).start()

    if TELEGRAM_TOKEN:
        threading.Thread(
            target=telegram_worker,
            daemon=True
        ).start()

    port = int(os.getenv("PORT", "8080"))

    app.run(
        host="0.0.0.0",
        port=port,
        threaded=True
    )
