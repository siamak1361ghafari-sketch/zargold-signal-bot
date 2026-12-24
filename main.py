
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
LOCK = threading.Lock()
MAX_AGE = 15

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")


def send_telegram(message):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("TELEGRAM SETTINGS MISSING", flush=True)
        return False

    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        response = requests.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": message
            },
            timeout=15
        )

        print("TELEGRAM STATUS:", response.status_code, flush=True)
        print("TELEGRAM RESPONSE:", response.text[:300], flush=True)

        return response.ok

    except Exception as e:
        print("TELEGRAM ERROR:", str(e), flush=True)
        return False


def on_message(ws, message):
    global PRICE, LAST_UPDATE

    try:
        data = json.loads(message)

        if data.get("TSYM") == "gold" and data.get("P") is not None:
            price = float(data["P"])

            if price > 0:
                with LOCK:
                    PRICE = price
                    LAST_UPDATE = time.time()

                print("HIVA PRICE:", price, flush=True)

    except Exception as e:
        print("MESSAGE ERROR:", str(e), flush=True)


def on_open(ws):
    print("HIVA CONNECTED", flush=True)

    ws.send(json.dumps({
        "action": "SubAdd",
        "subs": ["0~hivaex~ounce~gold"]
    }))


def on_error(ws, error):
    print("HIVA ERROR:", error, flush=True)


def on_close(ws, close_status_code, close_msg):
    print("HIVA DISCONNECTED:", close_status_code, close_msg, flush=True)


def hiva_worker():
    while True:
        try:
            ws = websocket.WebSocketApp(
                "wss://hivaex.ir/ounce/ws/ounce/live-bars/",
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close
            )

            ws.run_forever(
                ping_interval=20,
                ping_timeout=10
            )

        except Exception as e:
            print("CONNECTION ERROR:", str(e), flush=True)

        print("RECONNECTING HIVA IN 5 SECONDS", flush=True)
        time.sleep(5)


def get_price_data():
    with LOCK:
        price = PRICE
        last_update = LAST_UPDATE

    age = round(time.time() - last_update, 1) if last_update else None

    valid = (
        price is not None
        and age is not None
        and age <= MAX_AGE
    )

    return {
        "source": "HIVA",
        "price": price if valid else None,
        "age": age,
        "valid": valid
    }


@app.route("/")
def home():
    return "ZARGOLD V3 ACTIVE - HIVA + TELEGRAM"


@app.route("/health")
def health():
    data = get_price_data()

    return jsonify({
        "status": "ok" if data["valid"] else "waiting",
        **data
    })


@app.route("/price")
def price():
    data = get_price_data()

    return jsonify(data), 200 if data["valid"] else 503


if __name__ == "__main__":
    print("ZARGOLD V3 STARTING", flush=True)
    print("PRICE SOURCE: HIVA", flush=True)

    threading.Thread(
        target=hiva_worker,
        daemon=True
    ).start()

    send_telegram(
        "✅ ZARGOLD V3 فعال شد؛ اتصال قیمت HIVA در حال راه‌اندازی است."
    )

    port = int(os.environ.get("PORT", 8080))

    app.run(
        host="0.0.0.0",
        port=port
    )
