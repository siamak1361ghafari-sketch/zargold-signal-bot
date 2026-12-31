
import os
import time
import json
import sqlite3
import logging
import threading
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import requests
import websocket
from flask import Flask, jsonify

# ZARGOLD V10
# Hiva live price + Twelve Data candles
# Signals only. No automatic trading.

app = Flask(__name__)

websocket.enableTrace(True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)



HIVA_WS = "wss://hivaex.ir/ounce/ws/ounce/live-bars"
HIVA_BASE_URL = "https://hivaex.ir"
HIVA_PROFILE_URL = "https://hivaex.ir/profile"
HIVA_XAUT_PAGE_URL = "https://hivaex.ir/trade/classic/xaut"
HIVA_SUB = "0~hivaex~ounce~gold"
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
TD_KEY = os.getenv("TWELVE_DATA_API_KEY", "")

PORT = int(os.getenv("PORT", "8080"))
DB_FILE = os.getenv("DB_FILE", "zargold.db")

LOCK = threading.Lock()
PRICE = None
PRICE_UPDATED = 0.0

LAST_SIGNAL_AT = 0.0
LAST_SIGNAL_CANDLE = None
LAST_ERROR = None
THREADS_STARTED = False

CANDLE_CACHE = {}
CACHE_LOCK = threading.Lock()

COOLDOWN_SECONDS = 900
RISK_DOLLARS = 4.0


def utcnow():
    return datetime.now(timezone.utc)


def db_connect():
    con = sqlite3.connect(DB_FILE, timeout=20)
    con.row_factory = sqlite3.Row
    return con


def init_db():
    with db_connect() as con:
        con.execute("""
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created TEXT NOT NULL,
                candle_time TEXT NOT NULL,
                direction TEXT NOT NULL,
                entry REAL NOT NULL,
                stop REAL NOT NULL,
                tp1 REAL NOT NULL,
                tp2 REAL NOT NULL,
                tp3 REAL NOT NULL,
                score INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'SIGNAL'
            )
        """)

        con.execute("""
            CREATE TABLE IF NOT EXISTS results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                signal_id INTEGER NOT NULL,
                result TEXT NOT NULL,
                created TEXT NOT NULL
            )
        """)


def send_telegram(message):
    if not TOKEN or not CHAT_ID:
        logging.warning("Telegram env vars are not configured")
        return False

    try:
        response = requests.post(
            f"https://api.telegram.org/bot{TOKEN}/sendMessage",
            json={
                "chat_id": CHAT_ID,
                "text": message
            },
            timeout=15
        )

        response.raise_for_status()
        payload = response.json()

        if not payload.get("ok"):
            logging.error("Telegram rejected message: %s", payload)
            return False

        return True

    except Exception as exc:
        logging.error("Telegram send failed: %s", exc)
        return False


def get_live_price():
    with LOCK:
        price = PRICE
        updated = PRICE_UPDATED

    if price is None or time.time() - updated > 15:
        return None

    return price


# ---------------- HIVA WEBSOCKET ----------------

def hiva_on_open(ws):
    logging.info("Connected to Hiva")
    try:
        ws.send(json.dumps({
    "action": "SubAdd",
    "subs": [HIVA_SUB]
}))
        logging.info("Hiva subscription sent: %s", HIVA_SUB)
    except Exception as exc:
        logging.error("Hiva subscription failed: %s", exc)
        ws.close()

def hiva_on_message(ws, message):
    global PRICE, PRICE_UPDATED

    logging.info("HIVA RAW MESSAGE: %s", message)

    try:
        payload = json.loads(message)
        items = payload if isinstance(payload, list) else [payload]

        for item in items:
            if not isinstance(item, dict):
                continue

            if str(item.get("TYPE", "")).split(".")[0] != "0":
                continue

            data = (
                item.get("data")
                if isinstance(item.get("data"), dict)
                else item
            )

            symbol = str(
                data.get("TSYM", data.get("symbol", ""))
            ).lower()

            if symbol not in (
                "gold", "ounce", "xauusd",
                "xau/usd", "xaut"
            ):
                continue

            value = data.get("P") or data.get("price")

            if value is not None:
                value = float(value)

                if value > 0:
                    with LOCK:
                        PRICE = value
                        PRICE_UPDATED = time.time()

                    logging.info("HIVA PRICE UPDATED: %s", value)

    except Exception as exc:
        logging.warning(
            "Cannot parse Hiva message: %s | RAW: %s",
            exc, message
        )


def hiva_worker():
    while True:
        try:
            ws = websocket.WebSocketApp(
                HIVA_WS,
                header=["User-Agent: Mozilla/5.0"],
                on_open=hiva_on_open,
                on_message=hiva_on_message,
                on_error=lambda _ws, err: logging.warning(
                    "Hiva WS error: %s", err
                ),
                on_close=lambda _ws, code, msg: logging.warning(
                    "Hiva WS closed: %s %s", code, msg
                )
            )

            ws.run_forever(
                ping_interval=25,
                ping_timeout=10,
                origin="https://hivaex.ir"
            )

        except Exception as exc:
            logging.exception("Hiva worker error: %s", exc)

        time.sleep(5)


# ---------------- MARKET DATA ----------------

def fetch_candles(interval, outputsize, cache_seconds):
    if not TD_KEY:
        raise RuntimeError(
            "TWELVE_DATA_API_KEY تنظیم نشده است"
        )

    now = time.time()

    with CACHE_LOCK:
        cached = CANDLE_CACHE.get(interval)

        if cached and now - cached[0] < cache_seconds:
            return cached[1]

    response = requests.get(
        "https://api.twelvedata.com/time_series",
        params={
            "symbol": "XAU/USD",
            "interval": interval,
            "outputsize": outputsize,
            "timezone": "UTC",
            "apikey": TD_KEY
        },
        timeout=25
    )

    response.raise_for_status()
    payload = response.json()

    if "values" not in payload:
        raise RuntimeError(
            payload.get("message", str(payload))
        )

    minutes = {
        "5min": 5,
        "4h": 240
    }[interval]

    candles = []

    for row in reversed(payload["values"]):
        try:
            stamp = datetime.strptime(
                row["datetime"],
                "%Y-%m-%d %H:%M:%S"
            ).replace(tzinfo=timezone.utc)

            if (utcnow() - stamp).total_seconds() < minutes * 60:
                continue

            candles.append({
                "time": stamp,
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"])
            })

        except (KeyError, TypeError, ValueError):
            continue

    if not candles:
        raise RuntimeError(
            f"داده کندل {interval} خالی است"
        )

    with CACHE_LOCK:
        CANDLE_CACHE[interval] = (now, candles)

    return candles


def fetch_5m_candles():
    return fetch_candles("5min", 5000, 240)


def fetch_4h_candles():
    return fetch_candles("4h", 120, 900)


def aggregate_candles(candles, minutes):
    buckets = {}
    bucket_seconds = minutes * 60
    expected = minutes // 5

    for candle in candles:
        ts = int(candle["time"].timestamp())
        start = ts - ts % bucket_seconds
        buckets.setdefault(start, []).append(candle)

    result = []

    for start in sorted(buckets):
        rows = sorted(
            buckets[start],
            key=lambda x: x["time"]
        )

        if len(rows) != expected:
            continue

        timestamps = [
            int(x["time"].timestamp())
            for x in rows
        ]

        if any(
            timestamps[i] - timestamps[i - 1] != 300
            for i in range(1, len(timestamps))
        ):
            continue

        result.append({
            "time": datetime.fromtimestamp(
                start,
                timezone.utc
            ),
            "open": rows[0]["open"],
            "high": max(x["high"] for x in rows),
            "low": min(x["low"] for x in rows),
            "close": rows[-1]["close"]
        })

    return result


# ---------------- INDICATORS ----------------

def ema(values, period):
    if len(values) < period:
        return None

    value = sum(values[:period]) / period
    alpha = 2.0 / (period + 1)

    for item in values[period:]:
        value = alpha * item + (1.0 - alpha) * value

    return value


def rsi(values, period=14):
    if len(values) < period + 1:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0.0) for x in changes[-period:]]
    losses = [max(-x, 0.0) for x in changes[-period:]]

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss
    return 100.0 - 100.0 / (1.0 + rs)


def atr(candles, period=14):
    if len(candles) < period + 1:
        return None

    ranges = []

    for i in range(1, len(candles)):
        cur = candles[i]
        prev = candles[i - 1]

        ranges.append(max(
            cur["high"] - cur["low"],
            abs(cur["high"] - prev["close"]),
            abs(cur["low"] - prev["close"])
        ))

    return sum(ranges[-period:]) / period


def adx_di(candles, period=14):
    if len(candles) < period * 2 + 1:
        return None, None, None

    plus_dm = []
    minus_dm = []
    true_ranges = []

    for i in range(1, len(candles)):
        cur = candles[i]
        prev = candles[i - 1]

        up = cur["high"] - prev["high"]
        down = prev["low"] - cur["low"]

        plus_dm.append(
            up if up > down and up > 0 else 0.0
        )

        minus_dm.append(
            down if down > up and down > 0 else 0.0
        )

        true_ranges.append(max(
            cur["high"] - cur["low"],
            abs(cur["high"] - prev["close"]),
            abs(cur["low"] - prev["close"])
        ))

    dx_values = []
    last_pdi = None
    last_mdi = None

    for end in range(period - 1, len(true_ranges)):
        start = end - period + 1
        tr_sum = sum(true_ranges[start:end + 1])

        if tr_sum <= 0:
            continue

        pdi = (
            100.0 *
            sum(plus_dm[start:end + 1]) /
            tr_sum
        )

        mdi = (
            100.0 *
            sum(minus_dm[start:end + 1]) /
            tr_sum
        )

        last_pdi = pdi
        last_mdi = mdi

        denom = pdi + mdi

        if denom > 0:
            dx_values.append(
                100.0 * abs(pdi - mdi) / denom
            )

    if len(dx_values) < period or last_pdi is None:
        return None, None, None

    return (
        sum(dx_values[-period:]) / period,
        last_pdi,
        last_mdi
    )


def trend(candles):
    closes = [x["close"] for x in candles]

    fast = ema(closes, 20)
    slow = ema(closes, 50)

    if fast is None or slow is None:
        return None

    if fast > slow:
        return "BUY"

    if fast < slow:
        return "SELL"

    return None


# ---------------- MARKET HOURS ----------------

def market_allowed():
    ny = utcnow().astimezone(
        ZoneInfo("America/New_York")
    )

    if ny.weekday() in (5, 6):
        return False

    if ny.weekday() == 4 and ny.hour >= 17:
        return False

    if ny.weekday() in (0, 1, 2, 3) and ny.hour == 17:
        return False

    return True


# ---------------- SIGNAL CREATION ----------------

def create_signal(direction, entry, score, candle_time):
    if direction == "BUY":
        stop = entry - RISK_DOLLARS
        tp1 = entry + 4
        tp2 = entry + 6
        tp3 = entry + 8
    else:
        stop = entry + RISK_DOLLARS
        tp1 = entry - 4
        tp2 = entry - 6
        tp3 = entry - 8

    with db_connect() as con:
        cur = con.execute(
            """
            INSERT INTO signals
            (
                created, candle_time, direction,
                entry, stop, tp1, tp2, tp3,
                score, status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'SIGNAL')
            """,
            (
                utcnow().isoformat(),
                candle_time,
                direction,
                entry,
                stop,
                tp1,
                tp2,
                tp3,
                score
            )
        )

        signal_id = cur.lastrowid

    return {
        "id": signal_id,
        "direction": direction,
        "entry": entry,
        "stop": stop,
        "tp1": tp1,
        "tp2": tp2,
        "tp3": tp3,
        "score": score
    }


def signal_text(s):
    return (
        f"🟡 ZARGOLD SIGNAL #{s['id']}\n"
        f"جهت: {s['direction']}\n"
        f"ورود: {s['entry']:.2f}\n"
        f"حد ضرر: {s['stop']:.2f}\n"
        f"TP1: {s['tp1']:.2f}\n"
        f"TP2: {s['tp2']:.2f}\n"
        f"TP3: {s['tp3']:.2f}\n"
        f"امتیاز: {s['score']}/100\n"
        "ریسک ثابت: ۴ دلار\n"
        "اجرای معامله فقط دستی است؛ ربات معامله انجام نمی‌دهد."
    )


# ---------------- MARKET ANALYSIS ----------------

def analyze_market():
    price = get_live_price()

    if price is None:
        return None, "قیمت زنده هیوا در دسترس یا تازه نیست"

    if not market_allowed():
        return None, "ساعت بازار طبق فیلتر مجاز نیست"

    candles5 = fetch_5m_candles()

    if len(candles5) < 100:
        return None, "حداقل ۱۰۰ کندل کامل ۵ دقیقه لازم است"

    candles15 = aggregate_candles(candles5, 15)
    candles60 = aggregate_candles(candles5, 60)
    candles240 = fetch_4h_candles()

    if len(candles15) < 30:
        return None, "حداقل ۳۰ کندل کامل ۱۵ دقیقه لازم است"

    if len(candles60) < 50 or len(candles240) < 50:
        return None, (
            "برای EMA50 یک‌ساعته و چهارساعته "
            "حداقل ۵۰ کندل کامل لازم است"
        )

    trends = [
        trend(candles5),
        trend(candles15),
        trend(candles60),
        trend(candles240)
    ]

    if None in trends or len(set(trends)) != 1:
        return None, (
            "روند ۵دقیقه، ۱۵دقیقه، "
            "۱ساعته و ۴ساعته هم‌جهت نیست"
        )

    direction = trends[0]

    closes = [x["close"] for x in candles5]
    last = candles5[-1]

    rsi_value = rsi(closes)
    atr_value = atr(candles5)
    adx_value, pdi, mdi = adx_di(candles5)

    if any(
        x is None
        for x in (
            rsi_value,
            atr_value,
            adx_value,
            pdi,
            mdi
        )
    ):
        return None, "اندیکاتورها آماده نیستند"

    if adx_value < 18:
        return None, "ADX کمتر از ۱۸ است"

    if last["high"] <= last["low"]:
        return None, "کندل نامعتبر است"

    close_position = (
        (last["close"] - last["low"]) /
        (last["high"] - last["low"])
    )

    previous = candles5[-2]

    if (
        direction == "BUY"
        and last["high"] > previous["high"]
        and last["close"] <= previous["high"]
    ):
        return None, "شکست صعودی با بسته‌شدن معتبر تأیید نشد"

    if (
        direction == "SELL"
        and last["low"] < previous["low"]
        and last["close"] >= previous["low"]
    ):
        return None, "شکست نزولی با بسته‌شدن معتبر تأیید نشد"

    ema20 = ema(closes, 20)

    if ema20 is None or abs(price - ema20) > atr_value * 0.75:
        return None, "قیمت بیش از حد از EMA20 فاصله دارد"

    if direction == "BUY":
        if (
            not 54 <= rsi_value <= 68
            or pdi <= mdi
            or close_position < 0.65
        ):
            return None, "فیلترهای خرید تأیید نشدند"

        if last["close"] <= last["open"]:
            return None, "کندل آخر صعودی نیست"

    else:
        if (
            not 32 <= rsi_value <= 46
            or mdi <= pdi
            or close_position > 0.35
        ):
            return None, "فیلترهای فروش تأیید نشدند"

        if last["close"] >= last["open"]:
            return None, "کندل آخر نزولی نیست"

    return {
        "direction": direction,
        "price": price,
        "score": 90,
        "candle_time": last["time"].isoformat(),
        "rsi": rsi_value,
        "adx": adx_value,
        "atr": atr_value
    }, "شرایط سیگنال تأیید شد"


def check_and_signal():
    global LAST_SIGNAL_AT
    global LAST_SIGNAL_CANDLE
    global LAST_ERROR

    try:
        analysis, reason = analyze_market()

        if analysis is None:
            LAST_ERROR = reason
            return {
                "signal": None,
                "reason": reason
            }

        now_ts = time.time()

        if now_ts - LAST_SIGNAL_AT < COOLDOWN_SECONDS:
            return {
                "signal": None,
                "reason": "فاصله ۱۵ دقیقه‌ای بین سیگنال‌ها فعال است"
            }

        if analysis["candle_time"] == LAST_SIGNAL_CANDLE:
            return {
                "signal": None,
                "reason": "این کندل قبلاً بررسی شده است"
            }

        with db_connect() as con:
            opened = con.execute(
                """
                SELECT id FROM signals
                WHERE status='OPEN'
                LIMIT 1
                """
            ).fetchone()

        if opened:
            return {
                "signal": None,
                "reason": (
                    f"معامله باز شماره {opened['id']} وجود دارد"
                )
            }

        signal = create_signal(
            analysis["direction"],
            analysis["price"],
            analysis["score"],
            analysis["candle_time"]
        )

        if not send_telegram(signal_text(signal)):
            with db_connect() as con:
                con.execute(
                    """
                    UPDATE signals
                    SET status='UNSENT'
                    WHERE id=?
                    """,
                    (signal["id"],)
                )

            LAST_ERROR = (
                "ارسال تلگرام ناموفق بود؛ "
                "سیگنال ارسال‌نشده ذخیره شد"
            )

            return {
                "signal": None,
                "reason": LAST_ERROR
            }

        LAST_SIGNAL_AT = now_ts
        LAST_SIGNAL_CANDLE = analysis["candle_time"]
        LAST_ERROR = None

        return {
            "signal": signal,
            "reason": reason
        }

    except Exception as exc:
        LAST_ERROR = str(exc)
        logging.exception("Analysis failed")

        return {
            "signal": None,
            "reason": str(exc)
        }


# ---------------- BACKGROUND SCHEDULER ----------------

def scheduler():
    while True:
        check_and_signal()
        time.sleep(30)


# ---------------- TELEGRAM COMMANDS ----------------

def handle_command(text_message, chat_id):
    parts = text_message.strip().split()

    if not parts:
        return

    command = parts[0].split("@")[0].lower()

    if command in ("/start", "/help"):
        send_telegram(
            "ZARGOLD V10\n"
            "/price - قیمت زنده هیوا\n"
            "/status - وضعیت ربات\n"
            "/check - بررسی دستی بازار\n"
            "/stats - آمار نتایج\n"
            "/enter ID - ثبت ورود دستی\n"
            "/result ID win|loss|ambiguous - ثبت نتیجه"
        )

    elif command == "/price":
        p = get_live_price()

        send_telegram(
            f"قیمت هیوا: {p:.2f}"
            if p is not None
            else "قیمت زنده در دسترس نیست"
        )

    elif command == "/status":
        p = get_live_price()

        send_telegram(
            f"وضعیت: فعال\nقیمت هیوا: {p:.2f}"
            if p is not None
            else "وضعیت: فعال\nقیمت هیوا: قطع یا قدیمی"
        )

    elif command == "/check":
        result = check_and_signal()

        if not result["signal"]:
            send_telegram(
                "سیگنالی صادر نشد:\n" + result["reason"]
            )

    elif command == "/stats":
        with db_connect() as con:
            rows = con.execute(
                """
                SELECT result, COUNT(*) n
                FROM results
                GROUP BY result
                """
            ).fetchall()

        counts = {
            row["result"]: row["n"]
            for row in rows
        }

        wins = counts.get("win", 0)
        losses = counts.get("loss", 0)
        total = wins + losses

        rate = (
            100 * wins / total
            if total
            else 0
        )

        send_telegram(
            f"برد: {wins}\n"
            f"باخت: {losses}\n"
            f"مبهم: {counts.get('ambiguous', 0)}\n"
            f"درصد برد از برد و باخت: {rate:.1f}%"
        )

    elif (
        command == "/enter"
        and len(parts) == 2
        and parts[1].isdigit()
    ):
        signal_id = int(parts[1])

        with db_connect() as con:
            already_open = con.execute(
                """
                SELECT id FROM signals
                WHERE status='OPEN'
                LIMIT 1
                """
            ).fetchone()

            if already_open:
                changed = 0
            else:
                cur = con.execute(
                    """
                    UPDATE signals
                    SET status='OPEN'
                    WHERE id=? AND status='SIGNAL'
                    """,
                    (signal_id,)
                )

                changed = cur.rowcount

        send_telegram(
            "ورود دستی ثبت شد."
            if changed
            else "معامله باز دیگری وجود دارد یا شناسه معتبر نیست."
        )

    elif (
        command == "/result"
        and len(parts) == 3
        and parts[1].isdigit()
    ):
        signal_id = int(parts[1])
        result = parts[2].lower()

        if result not in (
            "win",
            "loss",
            "ambiguous"
        ):
            send_telegram(
                "فرمت: /result ID win یا loss یا ambiguous"
            )
            return

        with db_connect() as con:
            row = con.execute(
                """
                SELECT id FROM signals
                WHERE id=? AND status='OPEN'
                """,
                (signal_id,)
            ).fetchone()

            if row:
                con.execute(
                    """
                    INSERT INTO results
                    (signal_id, result, created)
                    VALUES (?, ?, ?)
                    """,
                    (
                        signal_id,
                        result,
                        utcnow().isoformat()
                    )
                )

                con.execute(
                    """
                    UPDATE signals
                    SET status='CLOSED'
                    WHERE id=?
                    """,
                    (signal_id,)
                )

        send_telegram(
            "نتیجه ثبت شد."
            if row
            else "سیگنال باز با این شناسه پیدا نشد."
        )

    else:
        send_telegram(
            "دستور نامعتبر است. /help را بفرست."
        )


# ---------------- TELEGRAM POLLING ----------------

def telegram_poller():
    if not TOKEN or not CHAT_ID:
        logging.warning(
            "Telegram polling disabled: "
            "bot token or authorized chat id missing"
        )
        return

    offset = None

    while True:
        try:
            params = {"timeout": 25}

            if offset is not None:
                params["offset"] = offset

            response = requests.get(
                f"https://api.telegram.org/bot{TOKEN}/getUpdates",
                params=params,
                timeout=35
            )

            response.raise_for_status()
            payload = response.json()

            for update in payload.get("result", []):
                offset = update["update_id"] + 1

                message = update.get("message", {})
                chat = message.get("chat", {})

                text_message = message.get("text", "")
                received_chat = str(
                    chat.get("id", "")
                )

                if received_chat != str(CHAT_ID):
                    continue

                if text_message:
                    handle_command(
                        text_message,
                        received_chat
                    )

        except Exception as exc:
            logging.warning(
                "Telegram polling error: %s",
                exc
            )
            time.sleep(5)


# ---------------- WEB ROUTES ----------------

@app.route("/")
def home():
    return jsonify({
        "name": "ZARGOLD V10",
        "status": "running",
        "price": get_live_price(),
        "last_error": LAST_ERROR
    })


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "hiva_connected": get_live_price() is not None,
        "telegram_configured": bool(TOKEN and CHAT_ID),
        "twelve_data_configured": bool(TD_KEY)
    })


@app.route("/price")
def price_route():
    p = get_live_price()

    with LOCK:
        updated = PRICE_UPDATED

    return jsonify({
        "price": p,
        "source": "Hiva",
        "updated_seconds_ago": (
            round(time.time() - updated, 2)
            if p is not None
            else None
        )
    })


@app.route("/analysis")
def analysis_route():
    return jsonify({
        "message": (
            "برای بررسی و صدور احتمالی سیگنال "
            "از دستور تلگرام /check استفاده کنید."
        ),
        "price": get_live_price(),
        "last_error": LAST_ERROR
    })


@app.route("/signals")
def signals_route():
    with db_connect() as con:
        rows = con.execute(
            """
            SELECT * FROM signals
            ORDER BY id DESC
            LIMIT 20
            """
        ).fetchall()

    return jsonify([
        dict(row)
        for row in rows
    ])


# ---------------- STARTUP ----------------

def start_background():
    global THREADS_STARTED

    if THREADS_STARTED:
        return

    THREADS_STARTED = True

    threading.Thread(
        target=hiva_worker,
        daemon=True
    ).start()

    threading.Thread(
        target=scheduler,
        daemon=True
    ).start()

    threading.Thread(
        target=telegram_poller,
        daemon=True
    ).start()


init_db()

if __name__ == "__main__":
    start_background()

    app.run(
        host="0.0.0.0",
        port=PORT
    )
