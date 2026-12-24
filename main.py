
import os
import time
import json
import sqlite3
import logging
import threading
from datetime import datetime, timezone

import requests
import pandas as pd
from flask import Flask, jsonify
from websocket import WebSocketApp

# ==============================
# ZARGOLD V10
# ==============================

APP_NAME = "ZARGOLD V10"
HIVA_WS = "wss://hivaex.ir/ounce/ws/ounce/live-bars/"

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

PORT = int(os.getenv("PORT", "8080"))
DB_FILE = "zargold_v10.db"

RISK = 4.0
TP1 = 4.0
TP2 = 6.0
TP3 = 8.0

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

app = Flask(__name__)

LOCK = threading.RLock()

STATE = {
    "ok": True,
    "hiva_connected": False,
    "price": None,
    "last_update": None,
    "signal": None,
    "last_signal_time": None,
    "candles_received": 0,
    "last_error": None
}

CANDLES = []
LAST_SIGNAL_KEY = None


# ==============================
# DATABASE
# ==============================

def init_db():
    with sqlite3.connect(DB_FILE) as db:
        db.execute("""
        CREATE TABLE IF NOT EXISTS signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            time TEXT,
            side TEXT,
            entry REAL,
            sl REAL,
            tp1 REAL,
            tp2 REAL,
            tp3 REAL,
            result TEXT DEFAULT 'OPEN'
        )
        """)
        db.commit()


def save_signal(signal):
    with sqlite3.connect(DB_FILE) as db:
        db.execute("""
        INSERT INTO signals
        (time, side, entry, sl, tp1, tp2, tp3)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            signal["time"],
            signal["side"],
            signal["entry"],
            signal["sl"],
            signal["tp1"],
            signal["tp2"],
            signal["tp3"]
        ))
        db.commit()


# ==============================
# TELEGRAM
# ==============================

def telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        logging.warning("Telegram credentials missing")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        response = requests.post(
            url,
            json={
                "chat_id": CHAT_ID,
                "text": message
            },
            timeout=15
        )
        response.raise_for_status()
        return response.json().get("ok", False)

    except Exception as exc:
        logging.error("Telegram error: %s", exc)
        return False


def startup_message():
    telegram(
        "🟢 ZARGOLD V10 STARTED\n"
        "HIVA price monitoring enabled.\n"
        "Signal execution is manual."
    )


# ==============================
# HIVA DATA
# ==============================

def find_price(data):
    if isinstance(data, dict):
        for key in ("P", "price", "last_price", "lastPrice"):
            value = data.get(key)
            try:
                if value is not None:
                    number = float(value)
                    if number > 0:
                        return number
            except (ValueError, TypeError):
                pass

        for value in data.values():
            result = find_price(value)
            if result is not None:
                return result

    elif isinstance(data, list):
        for item in data:
            result = find_price(item)
            if result is not None:
                return result

    return None


def find_candle(data):
    if isinstance(data, dict):
        aliases = {
            "open": ("open", "o", "O"),
            "high": ("high", "h", "H"),
            "low": ("low", "l", "L"),
            "close": ("close", "c", "C")
        }

        result = {}

        for field, names in aliases.items():
            for name in names:
                if name in data:
                    try:
                        result[field] = float(data[name])
                        break
                    except (ValueError, TypeError):
                        pass

        if len(result) == 4:
            if (
                result["high"] >= result["low"]
                and result["high"] >= max(result["open"], result["close"])
                and result["low"] <= min(result["open"], result["close"])
            ):
                return result

        for value in data.values():
            result = find_candle(value)
            if result is not None:
                return result

    elif isinstance(data, list):
        for item in data:
            result = find_candle(item)
            if result is not None:
                return result

    return None


def on_message(ws, message):
    global CANDLES

    try:
        data = json.loads(message)

        price = find_price(data)
        candle = find_candle(data)

        with LOCK:
            if price is not None:
                STATE["price"] = price
                STATE["last_update"] = datetime.now(
                    timezone.utc
                ).isoformat()

            if candle is not None:
                candle["time"] = datetime.now(
                    timezone.utc
                ).isoformat()

                CANDLES.append(candle)
                CANDLES = CANDLES[-2000:]

                STATE["candles_received"] = len(CANDLES)

    except Exception as exc:
        logging.error("HIVA message error: %s", exc)


def on_open(ws):
    logging.info("HIVA connected")

    with LOCK:
        STATE["hiva_connected"] = True
        STATE["last_error"] = None

    try:
        ws.send("0~hivaex~ounce~gold")
    except Exception as exc:
        logging.error("Subscribe error: %s", exc)


def on_close(ws, code, message):
    logging.warning("HIVA disconnected")

    with LOCK:
        STATE["hiva_connected"] = False


def on_error(ws, error):
    logging.error("HIVA websocket error: %s", error)

    with LOCK:
        STATE["hiva_connected"] = False
        STATE["last_error"] = str(error)


def hiva_worker():
    while True:
        try:
            ws = WebSocketApp(
                HIVA_WS,
                on_open=on_open,
                on_message=on_message,
                on_close=on_close,
                on_error=on_error
            )

            ws.run_forever(
                ping_interval=25,
                ping_timeout=10
            )

        except Exception as exc:
            logging.error("HIVA worker error: %s", exc)

        with LOCK:
            STATE["hiva_connected"] = False

        time.sleep(5)


# ==============================
# TECHNICAL ANALYSIS
# ==============================

def ema(series, period):
    return series.ewm(
        span=period,
        adjust=False
    ).mean()


def analyze():
    global LAST_SIGNAL_KEY

    with LOCK:
        rows = list(CANDLES)
        price = STATE["price"]

    if price is None or len(rows) < 100:
        return None

    df = pd.DataFrame(rows)

    required = ["open", "high", "low", "close"]

    if not all(col in df.columns for col in required):
        return None

    df = df.dropna(subset=required)

    if len(df) < 100:
        return None

    df = df.tail(2000).copy()

    close = df["close"]
    high = df["high"]
    low = df["low"]

    df["ema20"] = ema(close, 20)
    df["ema50"] = ema(close, 50)

    delta = close.diff()

    gain = delta.clip(lower=0).ewm(
        alpha=1/14,
        adjust=False
    ).mean()

    loss = (-delta.clip(upper=0)).ewm(
        alpha=1/14,
        adjust=False
    ).mean()

    rs = gain / loss.replace(0, 0.000001)

    df["rsi"] = 100 - (100 / (1 + rs))

    previous_close = close.shift(1)

    tr = pd.concat([
        high - low,
        (high - previous_close).abs(),
        (low - previous_close).abs()
    ], axis=1).max(axis=1)

    atr = tr.rolling(14).mean()

    last = df.iloc[-1]

    if pd.isna(last["rsi"]) or pd.isna(atr.iloc[-1]):
        return None

    current_price = float(price)
    volatility = float(atr.iloc[-1])

    if volatility <= 0:
        return None

    # Require price to remain near the candle close.
    if abs(current_price - float(last["close"])) > volatility * 0.75:
        return None

    buy = (
        last["ema20"] > last["ema50"]
        and 54 <= last["rsi"] <= 68
        and current_price > last["ema20"]
    )

    sell = (
        last["ema20"] < last["ema50"]
        and 32 <= last["rsi"] <= 46
        and current_price < last["ema20"]
    )

    if not buy and not sell:
        return None

    side = "BUY" if buy else "SELL"

    signal_key = (
        side,
        str(last["time"])
    )

    if signal_key == LAST_SIGNAL_KEY:
        return None

    if side == "BUY":
        sl = current_price - RISK
        tp1 = current_price + TP1
        tp2 = current_price + TP2
        tp3 = current_price + TP3
    else:
        sl = current_price + RISK
        tp1 = current_price - TP1
        tp2 = current_price - TP2
        tp3 = current_price - TP3

    signal = {
        "side": side,
        "entry": round(current_price, 2),
        "sl": round(sl, 2),
        "tp1": round(tp1, 2),
        "tp2": round(tp2, 2),
        "tp3": round(tp3, 2),
        "rsi": round(float(last["rsi"]), 2),
        "time": datetime.now(timezone.utc).isoformat(),
        "timeframe": "5m",
        "status": "MANUAL"
    }

    LAST_SIGNAL_KEY = signal_key

    return signal


# ==============================
# SIGNAL MONITOR
# ==============================

def signal_worker():
    while True:
        try:
            signal = analyze()

            if signal:
                save_signal(signal)

                with LOCK:
                    STATE["signal"] = signal
                    STATE["last_signal_time"] = signal["time"]

                message = (
                    f"🚨 ZARGOLD V10 SIGNAL\n\n"
                    f"Direction: {signal['side']}\n"
                    f"Timeframe: {signal['timeframe']}\n"
                    f"Entry: {signal['entry']}\n"
                    f"Stop Loss: {signal['sl']}\n"
                    f"TP1: {signal['tp1']}\n"
                    f"TP2: {signal['tp2']}\n"
                    f"TP3: {signal['tp3']}\n"
                    f"RSI: {signal['rsi']}\n\n"
                    f"Manual execution only."
                )

                telegram(message)

        except Exception as exc:
            logging.error("Signal worker error: %s", exc)

        time.sleep(60)


# ==============================
# FLASK API
# ==============================

@app.route("/")
def home():
    return jsonify({
        "app": APP_NAME,
        "ok": True,
        "hiva_connected": STATE["hiva_connected"],
        "price": STATE["price"],
        "last_update": STATE["last_update"],
        "telegram_configured": bool(BOT_TOKEN and CHAT_ID),
        "candles_received": STATE["candles_received"],
        "signal": STATE["signal"],
        "last_error": STATE["last_error"]
    })


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "service": APP_NAME
    })


@app.route("/price")
def get_price():
    with LOCK:
        return jsonify({
            "price": STATE["price"],
            "source": "HIVA",
            "connected": STATE["hiva_connected"],
            "last_update": STATE["last_update"]
        })


@app.route("/signal")
def get_signal():
    with LOCK:
        return jsonify(STATE["signal"] or {
            "status": "NO_SIGNAL",
            "message": "Waiting for valid market data"
        })


@app.route("/history")
def history():
    with sqlite3.connect(DB_FILE) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute(
            "SELECT * FROM signals ORDER BY id DESC LIMIT 100"
        ).fetchall()

    return jsonify([dict(row) for row in rows])


# ==============================
# START
# ==============================

def start_workers():
    threading.Thread(
        target=hiva_worker,
        daemon=True
    ).start()

    threading.Thread(
        target=signal_worker,
        daemon=True
    ).start()


if __name__ == "__main__":
    init_db()
    start_workers()

    threading.Thread(
        target=startup_message,
        daemon=True
    ).start()

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )
