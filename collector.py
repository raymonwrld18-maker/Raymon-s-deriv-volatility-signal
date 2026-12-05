
import json
import logging
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone

from flask import Flask, jsonify, Response
from websocket import WebSocketApp

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)

SYMBOL = "1HZ100V"
DERIV_WS = "wss://api.derivws.com/trading/v1/options/ws/public"

lock = threading.Lock()

digits_seen = []
transitions = defaultdict(Counter)

state = {
    "digit": None,
    "status": "CONNECTING",
    "last_tick": None,
    "total": 0,
    "wins": 0,
    "losses": 0,
    "pending": None,
    "message": "Waiting for live ticks"
}


def extract_digit(quote, pip_size):
    decimals = int(pip_size)
    formatted = f"{float(quote):.{decimals}f}"
    return int(formatted[-1])


def choose_digit(previous_digit):
    counts = transitions[previous_digit]
    total = sum(counts.values())

    # Smoothed estimates prevent zero-count problems.
    scores = {
        digit: (counts[digit] + 1) / (total + 10)
        for digit in range(10)
    }

    return max(scores, key=scores.get)


def on_message(ws, message):
    data = json.loads(message)

    if data.get("msg_type") != "tick":
        if data.get("error"):
            logging.error("Deriv error: %s", data["error"])
        return

    tick = data.get("tick", {})
    quote = tick.get("quote")
    pip_size = tick.get("pip_size")

    if quote is None or pip_size is None:
        return

    digit = extract_digit(quote, pip_size)
    timestamp = tick.get("epoch", int(time.time()))

    with lock:
        previous = digits_seen[-1] if digits_seen else None

        # First evaluate the previous prediction.
        if state["pending"] is not None:
            predicted = state["pending"]
            result = "WIN" if predicted == digit else "LOSS"

            state["total"] += 1
            if result == "WIN":
                state["wins"] += 1
            else:
                state["losses"] += 1

            logging.info(
                "Prediction %s | Actual %s | %s",
                predicted, digit, result
            )

        # Learn only after the previous prediction is evaluated.
        if previous is not None:
            transitions[previous][digit] += 1

        digits_seen.append(digit)

        if len(digits_seen) > 5000:
            digits_seen.pop(0)

        # Select the next candidate using past transitions.
        candidate = choose_digit(digit)

        state["digit"] = candidate
        state["pending"] = candidate
        state["last_tick"] = {
            "digit": digit,
            "time": datetime.fromtimestamp(
                timestamp, timezone.utc
            ).isoformat()
        }
        state["status"] = "LIVE"
        state["message"] = "Live prediction active"


def on_open(ws):
    logging.info("Connected to Deriv")
    ws.send(json.dumps({
        "ticks": SYMBOL,
        "subscribe": 1
    }))


def on_error(ws, error):
    logging.error("WebSocket error: %s", error)
    with lock:
        state["status"] = "RECONNECTING"


def on_close(ws, code, message):
    logging.warning("Connection closed")
    with lock:
        state["status"] = "RECONNECTING"


def deriv_connection():
    while True:
        try:
            ws = WebSocketApp(
                DERIV_WS,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close
            )
            ws.run_forever(ping_interval=30, ping_timeout=10)
        except Exception:
            logging.exception("Connection problem")

        with lock:
            state["status"] = "RECONNECTING"

        time.sleep(5)


@app.route("/")
def home():
    return Response("""
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Digit Signal</title>
<style>
body {
    background: #101827;
    color: white;
    font-family: Arial, sans-serif;
    text-align: center;
    padding-top: 65px;
}
#digit {
    font-size: 125px;
    font-weight: bold;
    margin: 35px;
}
</style>
</head>
<body>
<h2>VOLATILITY 100 (1s)</h2>
<div id="digit">--</div>
<script>
async function update() {
    try {
        const response = await fetch('/api/status');
        const data = await response.json();
        document.getElementById('digit').textContent =
            data.digit === null ? '--' : data.digit;
    } catch (error) {
        document.getElementById('digit').textContent = '--';
    }
}
update();
setInterval(update, 1000);
</script>
</body>
</html>
""", mimetype="text/html")


@app.route("/api/status")
def api_status():
    with lock:
        return jsonify(state)


if __name__ == "__main__":
    threading.Thread(
        target=deriv_connection,
        daemon=True
    ).start()

    app.run(host="0.0.0.0", port=10000)
  
