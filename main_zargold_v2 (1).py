import os
import json
import time
import math
import sqlite3
import threading
from datetime import datetime, timezone

import requests
import websocket
from flask import Flask, jsonify

APP = Flask(__name__)

DB_PATH = os.environ.get("ZARGOLD_DB_PATH", "zargold_candles.sqlite3")
HIVA_WS = "wss://hivaex.ir/ounce/ws/ounce/live-bars/"
HIVA_SUB = {"action": "SubAdd", "subs": ["0~hivaex~ounce~gold"]}

PRICE = None
PRICE_TS = 0.0
PRICE_LOCK = threading.Lock()
STOP_EVENT = threading.Event()

TIMEFRAMES = {"5m": 300, "15m": 900, "1h": 3600, "4h": 14400}


def db_connect():
    con = sqlite3.connect(DB_PATH, timeout=20)
    con.execute("""
        CREATE TABLE IF NOT EXISTS candles (
            timeframe TEXT NOT NULL,
            bucket INTEGER NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            ticks INTEGER NOT NULL DEFAULT 1,
            PRIMARY KEY(timeframe, bucket)
        )
    """)
    con.commit()
    return con


def save_tick(price, ts):
    con = db_connect()
    try:
        for tf, seconds in TIMEFRAMES.items():
            bucket = int(ts // seconds) * seconds
            row = con.execute(
                "SELECT open, high, low, close, ticks FROM candles "
                "WHERE timeframe=? AND bucket=?",
                (tf, bucket)
            ).fetchone()

            if row is None:
                con.execute(
                    "INSERT INTO candles(timeframe,bucket,open,high,low,close,ticks) "
                    "VALUES(?,?,?,?,?,?,1)",
                    (tf, bucket, price, price, price, price)
                )
            else:
                o, h, l, _c, ticks = row
                con.execute(
                    "UPDATE candles SET high=?, low=?, close=?, ticks=? "
                    "WHERE timeframe=? AND bucket=?",
                    (max(h, price), min(l, price), price, ticks + 1, tf, bucket)
                )
        con.commit()
    finally:
        con.close()


def get_candles(tf, limit=120):
    con = db_connect()
    try:
        rows = con.execute(
            "SELECT bucket,open,high,low,close,ticks FROM candles "
            "WHERE timeframe=? ORDER BY bucket DESC LIMIT ?",
            (tf, limit)
        ).fetchall()
        return [
            {"time": r[0], "open": r[1], "high": r[2],
             "low": r[3], "close": r[4], "ticks": r[5]}
            for r in reversed(rows)
        ]
    finally:
        con.close()


def ema(values, period):
    if len(values) < period:
        return None
    alpha = 2.0 / (period + 1)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = alpha * value + (1 - alpha) * result
    return result


def rsi(values, period=14):
    if len(values) <= period:
        return None
    gains, losses = [], []
    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0.0))
        losses.append(max(-change, 0.0))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    return 100.0 - (100.0 / (1.0 + avg_gain / avg_loss))


def dmi_adx(candles, period=14):
    if len(candles) < period + 2:
        return None, None, None

    plus_dm, minus_dm, tr_values = [], [], []
    for i in range(1, len(candles)):
        cur, prev = candles[i], candles[i - 1]
        up = cur["high"] - prev["high"]
        down = prev["low"] - cur["low"]
        plus_dm.append(up if up > down and up > 0 else 0.0)
        minus_dm.append(down if down > up and down > 0 else 0.0)
        tr_values.append(max(
            cur["high"] - cur["low"],
            abs(cur["high"] - prev["close"]),
            abs(cur["low"] - prev["close"])
        ))

    dx_values = []
    for i in range(period - 1, len(tr_values)):
        start = i - period + 1
        tr = sum(tr_values[start:i + 1])
        if tr <= 0:
            continue
        pdi = 100.0 * sum(plus_dm[start:i + 1]) / tr
        mdi = 100.0 * sum(minus_dm[start:i + 1]) / tr
        denom = pdi + mdi
        dx = 0.0 if denom == 0 else 100.0 * abs(pdi - mdi) / denom
        dx_values.append((pdi, mdi, dx))

    if not dx_values:
        return None, None, None
    pdi, mdi, _ = dx_values[-1]
    recent_dx = [x[2] for x in dx_values[-period:]]
    adx = sum(recent_dx) / len(recent_dx)
    return pdi, mdi, adx


def analyze():
    result = {"status": "WAIT", "reason": [], "timeframes": {}}
    required = {"5m": 55, "15m": 55, "1h": 55, "4h": 55}
    analyses = {}

    for tf in TIMEFRAMES:
        candles = get_candles(tf, 120)
        closes = [c["close"] for c in candles]
        if len(candles) < required[tf]:
            result["reason"].append(
                f"داده {tf} کافی نیست: {len(candles)}/{required[tf]} کندل"
            )
            result["timeframes"][tf] = {"candles": len(candles)}
            continue

        e20, e50 = ema(closes, 20), ema(closes, 50)
        rv = rsi(closes)
        pdi, mdi, adx = dmi_adx(candles)
        trend = "UP" if e20 > e50 else "DOWN" if e20 < e50 else "FLAT"
        analyses[tf] = {
            "trend": trend, "ema20": e20, "ema50": e50,
            "rsi": rv, "pdi": pdi, "mdi": mdi, "adx": adx,
            "candles": len(candles)
        }
        result["timeframes"][tf] = analyses[tf]

    if len(analyses) != 4:
        return result

    trends = [analyses[tf]["trend"] for tf in TIMEFRAMES]
    if all(t == "UP" for t in trends):
        direction = "BUY"
    elif all(t == "DOWN" for t in trends):
        direction = "SELL"
    else:
        result["reason"].append("روند چهار تایم‌فریم هم‌جهت نیست")
        return result

    base = analyses["5m"]
    if base["adx"] is None or base["adx"] < 18:
        result["reason"].append("قدرت روند (ADX) کمتر از 18 است")
        return result

    if direction == "BUY":
        if not (54 <= base["rsi"] <= 68) or not (base["pdi"] > base["mdi"]):
            result["reason"].append("تأیید RSI یا DMI برای خرید کامل نیست")
            return result
    else:
        if not (32 <= base["rsi"] <= 46) or not (base["mdi"] > base["pdi"]):
            result["reason"].append("تأیید RSI یا DMI برای فروش کامل نیست")
            return result

    with PRICE_LOCK:
        price = PRICE
        age = time.time() - PRICE_TS if PRICE_TS else None

    if price is None or age is None or age > 15:
        result["reason"].append("قیمت زنده Hiva تازه نیست")
        return result

    entry = round(float(price), 2)
    if direction == "BUY":
        sl, tp1, tp2, tp3 = entry - 4, entry + 4, entry + 6, entry + 8
    else:
        sl, tp1, tp2, tp3 = entry + 4, entry - 4, entry - 6, entry - 8

    result.update({
        "status": direction,
        "entry": entry,
        "stop_loss": round(sl, 2),
        "tp1": round(tp1, 2),
        "tp2": round(tp2, 2),
        "tp3": round(tp3, 2),
        "price_age_seconds": round(age, 2),
        "reason": ["روند چهار تایم‌فریم هم‌جهت است", "فیلترهای RSI، DMI و ADX تأیید شده‌اند"]
    })
    return result


def send_telegram(message):
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print("TELEGRAM SETTINGS MISSING", flush=True)
        return
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": message},
            timeout=15
        )
        print("TELEGRAM STATUS:", response.status_code, flush=True)
    except Exception as exc:
        print("TELEGRAM ERROR:", str(exc), flush=True)


def hiva_worker():
    def on_open(ws):
        print("HIVA CONNECTED", flush=True)
        ws.send(json.dumps(HIVA_SUB))

    def on_message(ws, message):
        global PRICE, PRICE_TS
        try:
            data = json.loads(message)
            if isinstance(data, list):
                items = data
            else:
                items = [data]
            for item in items:
                if not isinstance(item, dict):
                    continue
                raw = item.get("P", item.get("price"))
                if raw is None:
                    continue
                price = float(raw)
                if not math.isfinite(price) or price <= 0:
                    continue
                provider_ts = item.get("TS")
                now = time.time()
                ts = float(provider_ts) if provider_ts is not None else now
                if ts > 10_000_000_000:
                    ts /= 1000.0
                if abs(now - ts) > 120:
                    ts = now
                with PRICE_LOCK:
                    PRICE = price
                    PRICE_TS = now
                save_tick(price, ts)
                print(f"HIVA PRICE: {price}", flush=True)
        except Exception as exc:
            print("HIVA MESSAGE ERROR:", str(exc), flush=True)

    while not STOP_EVENT.is_set():
        try:
            ws = websocket.WebSocketApp(
                HIVA_WS, on_open=on_open, on_message=on_message,
                on_error=lambda _ws, err: print("HIVA ERROR:", err, flush=True),
                on_close=lambda _ws, code, msg: print("HIVA CLOSED:", code, msg, flush=True)
            )
            ws.run_forever(ping_interval=25, ping_timeout=10)
        except Exception as exc:
            print("HIVA WORKER ERROR:", str(exc), flush=True)
        STOP_EVENT.wait(5)


@APP.get("/")
def home():
    return jsonify({"app": "ZARGOLD", "source": "HIVA", "status": "running"})


@APP.get("/health")
def health():
    with PRICE_LOCK:
        price = PRICE
        age = time.time() - PRICE_TS if PRICE_TS else None
    return jsonify({
        "status": "ok" if price is not None and age is not None and age <= 15 else "waiting_for_hiva",
        "source": "HIVA", "price": price,
        "age": round(age, 2) if age is not None else None
    })


@APP.get("/price")
def price_endpoint():
    with PRICE_LOCK:
        price = PRICE
        age = time.time() - PRICE_TS if PRICE_TS else None
    return jsonify({"source": "HIVA", "price": price,
                    "age": round(age, 2) if age is not None else None})


@APP.get("/analysis")
def analysis_endpoint():
    return jsonify(analyze())


if __name__ == "__main__":
    threading.Thread(target=hiva_worker, daemon=True).start()
    port = int(os.environ.get("PORT", "8080"))
    print("ZARGOLD STARTING", flush=True)
    print("PRICE SOURCE: HIVA", flush=True)
    APP.run(host="0.0.0.0", port=port)
