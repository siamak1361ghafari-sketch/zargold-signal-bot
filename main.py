
import os
import json
import time
import threading
import websocket
from flask import Flask, jsonify

app = Flask(__name__)

PRICE = None
LAST_UPDATE = 0
LOCK = threading.Lock()
MAX_AGE = 15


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
        print("MESSAGE ERROR:", e, flush=True)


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
            print("CONNECTION ERROR:", e, flush=True)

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
    return "ZARGOLD BOT ACTIVE - HIVA PRICE BRIDGE"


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

    status_code = 200 if data["valid"] else 503

    return jsonify(data), status_code


if __name__ == "__main__":
    threading.Thread(
        target=hiva_worker,
        daemon=True
    ).start()

    port = int(os.environ.get("PORT", 8080))

    print("ZARGOLD STARTING", flush=True)
    print("PRICE SOURCE: HIVA", flush=True)

    app.run(
        host="0.0.0.0",
        port=port
    )
