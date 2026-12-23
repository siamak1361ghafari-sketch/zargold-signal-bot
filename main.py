import os
import json
import time
import threading
import websocket
from flask import Flask, jsonify

app = Flask(__name__)

PRICE = None
LAST_UPDATE = 0

def on_message(ws, message):
    global PRICE, LAST_UPDATE
    try:
        data = json.loads(message)
        if data.get("TSYM") == "gold" and data.get("P"):
            PRICE = float(data["P"])
            LAST_UPDATE = time.time()
            print("HIVA PRICE:", PRICE)
    except Exception as e:
        print("ERROR:", e)

def on_open(ws):
    print("HIVA CONNECTED")
    ws.send(json.dumps({
        "action": "SubAdd",
        "subs": ["0~hivaex~ounce~gold"]
    }))

def hiva_worker():
    while True:
        try:
            ws = websocket.WebSocketApp(
                "wss://hivaex.ir/ounce/ws/ounce/live-bars/",
                on_open=on_open,
                on_message=on_message
            )
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            print("CONNECTION ERROR:", e)
        time.sleep(5)

@app.route("/")
def home():
    return "ZARGOLD BOT ACTIVE"

@app.route("/health")
def health():
    return jsonify({
        "price": PRICE,
        "age": round(time.time() - LAST_UPDATE, 1)
        if LAST_UPDATE else None
    })

if __name__ == "__main__":
    threading.Thread(target=hiva_worker, daemon=True).start()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))


import os
import json
import time
import threading
import requests
import websocket
from flask import Flask, jsonify

app = Flask(__name__)

PRICE = None
LAST_UPDATE = 0

def send_telegram(text):
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")

    if not token or not chat_id:
        print("TELEGRAM SETTINGS MISSING")
        return

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        r = requests.post(
            url,
            data={"chat_id": chat_id, "text": text},
            timeout=15
        )
        print("TELEGRAM:", r.status_code, r.text)
    except Exception as e:
        print("TELEGRAM ERROR:", e)

def on_message(ws, message):
    global PRICE, LAST_UPDATE
    try:
        data = json.loads(message)
        if data.get("TSYM") == "gold" and data.get("P"):
            PRICE = float(data["P"])
            LAST_UPDATE = time.time()
            print("HIVA PRICE:", PRICE)
    except Exception as e:
        print("ERROR:", e)

def on_open(ws):
    print("HIVA CONNECTED")
    ws.send(json.dumps({
        "action": "SubAdd",
        "subs": ["0~hivaex~ounce~gold"]
    }))

def hiva_worker():
    while True:
        try:
            ws = websocket.WebSocketApp(
                "wss://hivaex.ir/ounce/ws/ounce/live-bars/",
                on_open=on_open,
                on_message=on_message
            )
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            print("CONNECTION ERROR:", e)
        time.sleep(5)

@app.route("/")
def home():
    return "ZARGOLD BOT ACTIVE"

@app.route("/health")
def health():
    return jsonify({
        "price": PRICE,
        "age": round(time.time() - LAST_UPDATE, 1)
        if LAST_UPDATE else None
    })

@app.route("/test-telegram")
def test_telegram():
    send_telegram("ZARGOLD: Telegram connection test")
    return "Telegram test sent"

if __name__ == "__main__":
    threading.Thread(target=hiva_worker, daemon=True).start()
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", 10000))
    )
