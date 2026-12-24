import os
import json
import time
import sqlite3
import threading
import logging
from datetime import datetime, timezone

import requests
import websocket
from flask import Flask, jsonify

# =========================
# ZARGOLD V4
# HIVA ONLY - GOLD
# =========================

APP = Flask(__name__)
logging.basicConfig(level=logging.INFO)

HIVA_WS = "wss://hivaex.ir/ounce/ws/ounce/live-bars/"
HIVA_SUBSCRIBE = "0~hivaex~ounce~gold"

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

DB_FILE = "zargold_v4.db"

PRICE = None
LAST_UPDATE = 0
CURRENT_CANDLE = None
LOCK = threading.RLock()

MAX_PRICE_AGE = 20
RISK = 4.0
TP1 = 4.0
TP2 = 6.0
TP3 = 8.0

LAST_SIGNAL_TIME = 0
LAST_NEAR_TIME = 0
SIGNAL_COOLDOWN = 900
NEAR_COOLDOWN = 900


# =========================
# DATABASE
# =========================

def db():
    conn = sqlite3.connect(DB_FILE, timeout=20)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with db() as c:
        c.execute("""
        CREATE TABLE IF NOT EXISTS candles (
            ts INTEGER PRIMARY KEY,
            o REAL, h REAL, l REAL, c REAL
        )
        """)
        c.execute("""
        CREATE TABLE IF NOT EXISTS signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            time INTEGER,
            side TEXT,
            entry REAL,
            sl REAL,
            tp1 REAL,
            tp2 REAL,
            tp3 REAL,
            status TEXT DEFAULT 'OPEN',
            result REAL DEFAULT 0
        )
        """)


def save_candle(k):
    with db() as c:
        c.execute("""
        INSERT OR REPLACE INTO candles(ts,o,h,l,c)
        VALUES(?,?,?,?,?)
        """, (k["ts"], k["o"], k["h"], k["l"], k["c"]))


def get_candles(limit=1500):
    with db() as c:
        rows = c.execute(
            "SELECT ts,o,h,l,c FROM candles ORDER BY ts DESC LIMIT ?",
            (limit,)
        ).fetchall()

    return [
        {
            "ts": r["ts"],
            "o": r["o"],
            "h": r["h"],
            "l": r["l"],
            "c": r["c"]
        }
        for r in reversed(rows)
    ]


# =========================
# TELEGRAM
# =========================

def telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        logging.warning("Telegram environment variables are missing.")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        r = requests.post(
            url,
            json={
                "chat_id": CHAT_ID,
                "text": message,
                "disable_web_page_preview": True
            },
            timeout=12
        )
        logging.info("Telegram response: %s", r.status_code)
        return r.ok
    except Exception as e:
        logging.warning("Telegram error: %s", e)
        return False


# =========================
# PRICE AND CANDLE DATA
# =========================

def extract_price(data):
    if isinstance(data, list):
        for item in reversed(data):
            p = extract_price(item)
            if p is not None:
                return p

    if not isinstance(data, dict):
        return None

    if str(data.get("TSYM", "")).lower() == "gold":
        try:
            return float(data["P"])
        except Exception:
            pass

    if data.get("P") is not None:
        try:
            return float(data["P"])
        except Exception:
            pass

    for key in ("data", "payload", "message"):
        if key in data:
            p = extract_price(data[key])
            if p is not None:
                return p

    return None


def update_candle(price):
    global CURRENT_CANDLE

    now = int(time.time())
    bucket = (now // 300) * 300

    with LOCK:
        if CURRENT_CANDLE is None:
            CURRENT_CANDLE = {
                "ts": bucket,
                "o": price,
                "h": price,
                "l": price,
                "c": price
            }
            return

        if bucket == CURRENT_CANDLE["ts"]:
            CURRENT_CANDLE["h"] = max(CURRENT_CANDLE["h"], price)
            CURRENT_CANDLE["l"] = min(CURRENT_CANDLE["l"], price)
            CURRENT_CANDLE["c"] = price
            return

        finished = CURRENT_CANDLE.copy()

        if bucket > finished["ts"]:
            save_candle(finished)
            logging.info("Closed 5m candle: %s", finished)

            CURRENT_CANDLE = {
                "ts": bucket,
                "o": price,
                "h": price,
                "l": price,
                "c": price
            }

            threading.Thread(
                target=analyze_market,
                daemon=True
            ).start()


# =========================
# TIMEFRAME AGGREGATION
# =========================

def aggregate(candles, minutes):
    seconds = minutes * 60
    result = {}

    for k in candles:
        bucket = (k["ts"] // seconds) * seconds

        if bucket not in result:
            result[bucket] = {
                "ts": bucket,
                "o": k["o"],
                "h": k["h"],
                "l": k["l"],
                "c": k["c"],
                "count": 1
            }
        else:
            x = result[bucket]
            x["h"] = max(x["h"], k["h"])
            x["l"] = min(x["l"], k["l"])
            x["c"] = k["c"]
            x["count"] += 1

    output = []

    for x in sorted(result.values(), key=lambda z: z["ts"]):
        if x["count"] == minutes // 5:
            output.append(x)

    return output


# =========================
# INDICATORS
# =========================

def ema(values, period):
    if len(values) < period:
        return None

    value = sum(values[:period]) / period
    alpha = 2 / (period + 1)

    for x in values[period:]:
        value = x * alpha + value * (1 - alpha)

    return value


def rsi(values, period=14):
    if len(values) < period + 1:
        return None

    gains = []
    losses = []

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))

    avg_gain = sum(gains[-period:]) / period
    avg_loss = sum(losses[-period:]) / period

    if avg_loss == 0:
        return 100

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def atr(candles, period=14):
    if len(candles) < period + 1:
        return None

    trs = []

    for i in range(1, len(candles)):
        current = candles[i]
        previous = candles[i - 1]

        tr = max(
            current["h"] - current["l"],
            abs(current["h"] - previous["c"]),
            abs(current["l"] - previous["c"])
        )
        trs.append(tr)

    return sum(trs[-period:]) / period


def directional(candles, period=14):
    if len(candles) < period + 1:
        return None, None, None

    plus = []
    minus = []
    trs = []

    for i in range(1, len(candles)):
        a = candles[i]
        b = candles[i - 1]

        up = a["h"] - b["h"]
        down = b["l"] - a["l"]

        plus.append(up if up > down and up > 0 else 0)
        minus.append(down if down > up and down > 0 else 0)

        trs.append(max(
            a["h"] - a["l"],
            abs(a["h"] - b["c"]),
            abs(a["l"] - b["c"])
        ))

    tr = sum(trs[-period:]) / period

    if tr <= 0:
        return None, None, None

    pdi = 100 * (sum(plus[-period:]) / period) / tr
    mdi = 100 * (sum(minus[-period:]) / period) / tr

    dx = 100 * abs(pdi - mdi) / max(pdi + mdi, 0.0001)

    return pdi, mdi, dx


# =========================
# MARKET ANALYSIS
# =========================

def trend(candles):
    closes = [x["c"] for x in candles]

    if len(closes) < 30:
        return None

    fast = ema(closes, 9)
    slow = ema(closes, 21)

    if fast is None or slow is None:
        return None

    if fast > slow:
        return "BUY"

    if fast < slow:
        return "SELL"

    return "NEUTRAL"


def analyze_market():
    global LAST_SIGNAL_TIME, LAST_NEAR_TIME

    candles5 = get_candles()

    candles15 = aggregate(candles5, 15)
    candles60 = aggregate(candles5, 60)
    candles240 = aggregate(candles5, 240)

    if (
        len(candles5) < 60
        or len(candles15) < 20
        or len(candles60) < 20
        or len(candles240) < 10
    ):
        logging.info(
            "Waiting for candles: 5m=%s 15m=%s 1h=%s 4h=%s",
            len(candles5), len(candles15),
            len(candles60), len(candles240)
        )
        return

    trends = [
        trend(candles5),
        trend(candles15),
        trend(candles60),
        trend(candles240)
    ]

    closes = [x["c"] for x in candles5]
    price = closes[-1]

    current_rsi = rsi(closes)
    current_atr = atr(candles5)
    pdi, mdi, adx = directional(candles5)

    if None in (current_rsi, current_atr, pdi, mdi, adx):
        return

    side = None

    if (
        all(x == "BUY" for x in trends)
        and 54 <= current_rsi <= 68
        and pdi > mdi
        and adx >= 18
    ):
        side = "BUY"

    elif (
        all(x == "SELL" for x in trends)
        and 32 <= current_rsi <= 46
        and mdi > pdi
        and adx >= 18
    ):
        side = "SELL"

    if side is None:
        logging.info(
            "NO ENTRY | RSI=%.1f ADX=%.1f trends=%s",
            current_rsi, adx, trends
        )
        return

    now = time.time()

    if now - LAST_SIGNAL_TIME < SIGNAL_COOLDOWN:
        return

    with LOCK:
        if PRICE is None or now - LAST_UPDATE > MAX_PRICE_AGE:
            return
        entry = PRICE

    if side == "BUY":
        sl = entry - RISK
        tp1 = entry + TP1
        tp2 = entry + TP2
        tp3 = entry + TP3
    else:
        sl = entry + RISK
        tp1 = entry - TP1
        tp2 = entry - TP2
        tp3 = entry - TP3

    save_signal(side, entry, sl, tp1, tp2, tp3)
    LAST_SIGNAL_TIME = now

    message = (
        f"🟡 ZARGOLD V4\n\n"
        f"سیگنال: {'🟢 BUY' if side == 'BUY' else '🔴 SELL'}\n"
        f"منبع قیمت: HIVA\n"
        f"تایم‌فریم: 5m / 15m / 1h / 4h\n\n"
        f"ورود: {entry:.2f}\n"
        f"حد ضرر: {sl:.2f}\n"
        f"TP1: {tp1:.2f}\n"
        f"TP2: {tp2:.2f}\n"
        f"TP3: {tp3:.2f}\n\n"
        f"RSI: {current_rsi:.1f}\n"
        f"ADX: {adx:.1f}\n"
        f"ATR: {current_atr:.2f}\n\n"
        f"ریسک ثابت: 4 دلار\n"
        f"⚠️ اجرای معامله دستی است؛ سیگنال تضمین سود نیست."
    )

    telegram(message)
    logging.info("SIGNAL: %s at %.2f", side, entry)


def save_signal(side, entry, sl, tp1, tp2, tp3):
    with db() as c:
        c.execute("""
        INSERT INTO signals(time,side,entry,sl,tp1,tp2,tp3)
        VALUES(?,?,?,?,?,?,?)
        """, (
            int(time.time()), side,
            entry, sl, tp1, tp2, tp3
        ))


# =========================
# SIGNAL RESULT TRACKING
# =========================

def monitor_results(price):
    with db() as c:
        rows = c.execute(
            "SELECT * FROM signals WHERE status='OPEN'"
        ).fetchall()

        for s in rows:
            result = None

            if s["side"] == "BUY":
                if price <= s["sl"]:
                    result = "LOSS"
                elif price >= s["tp3"]:
                    result = "WIN"
            else:
                if price >= s["sl"]:
                    result = "LOSS"
                elif price <= s["tp3"]:
                    result = "WIN"

            if result:
                c.execute(
                    "UPDATE signals SET status=? WHERE id=?",
                    (result, s["id"])
                )
                telegram(
                    f"📊 نتیجه سیگنال ZARGOLD\n"
                    f"شماره: {s['id']}\n"
                    f"نتیجه: {result}\n"
                    f"قیمت: {price:.2f}"
                )


# =========================
# HIVA WEBSOCKET
# =========================

def on_open(ws):
    logging.info("HIVA WebSocket connected")
    ws.send(HIVA_SUBSCRIBE)


def on_message(ws, message):
    global PRICE, LAST_UPDATE

    try:
        data = json.loads(message)
        price = extract_price(data)

        if price is None or price <= 0:
            return

        with LOCK:
            PRICE = price
            LAST_UPDATE = time.time()

        update_candle(price)
        monitor_results(price)

        logging.info("HIVA PRICE: %.2f", price)

    except Exception as e:
        logging.warning("Message error: %s", e)


def on_error(ws, error):
    logging.warning("HIVA WebSocket error: %s", error)


def on_close(ws, code, message):
    logging.warning("HIVA WebSocket closed")


def hiva_worker():
    while True:
        try:
            ws = websocket.WebSocketApp(
                HIVA_WS,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close
            )

            ws.run_forever(
                ping_interval=25,
                ping_timeout=10
            )

        except Exception as e:
            logging.warning("HIVA connection error: %s", e)

        logging.info("Reconnecting to HIVA in 5 seconds...")
        time.sleep(5)


# =========================
# FLASK ENDPOINTS
# =========================

@APP.route("/")
def home():
    return jsonify({
        "bot": "ZARGOLD V4",
        "source": "HIVA",
        "status": "running",
        "price": PRICE,
        "price_age": (
            round(time.time() - LAST_UPDATE, 1)
            if LAST_UPDATE else None
        )
    })


@APP.route("/health")
def health():
    alive = (
        PRICE is not None
        and time.time() - LAST_UPDATE <= MAX_PRICE_AGE
    )

    return jsonify({
        "status": "ok" if alive else "waiting_for_hiva",
        "hiva_connected": alive,
        "price": PRICE
    }), (200 if alive else 503)


@APP.route("/price")
def price_endpoint():
    return jsonify({
        "source": "HIVA",
        "price": PRICE,
        "last_update": LAST_UPDATE,
        "age_seconds": (
            round(time.time() - LAST_UPDATE, 1)
            if LAST_UPDATE else None
        )
    })


@APP.route("/stats")
def stats():
    with db() as c:
        total = c.execute(
            "SELECT COUNT(*) FROM signals"
        ).fetchone()[0]

        wins = c.execute(
            "SELECT COUNT(*) FROM signals WHERE status='WIN'"
        ).fetchone()[0]

        losses = c.execute(
            "SELECT COUNT(*) FROM signals WHERE status='LOSS'"
        ).fetchone()[0]

    decided = wins + losses
    win_rate = round(100 * wins / decided, 1) if decided else 0

    return jsonify({
        "total": total,
        "wins": wins,
        "losses": losses,
        "open": total - decided,
        "win_rate_percent": win_rate
    })


# =========================
# START
# =========================

init_db()

threading.Thread(
    target=hiva_worker,
    daemon=True
).start()

if __name__ == "__main__":
    APP.run(
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8080"))
    )
