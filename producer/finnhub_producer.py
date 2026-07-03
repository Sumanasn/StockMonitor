import os
import json
import threading
import time
from datetime import datetime, timezone

import psycopg2
import websocket
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

FINNHUB_TOKEN = os.getenv("FINNHUB_TOKEN")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "market-ticks"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
STOCKMONITOR_DB = os.getenv("STOCKMONITOR_DB", "stockmonitor")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

# Finnhub's free tier rejects/ignores subscriptions beyond this many symbols
# on a single connection — enforced here regardless of how many rows
# tracked_symbols happens to have.
MAX_SYMBOLS = 50
SYMBOL_POLL_INTERVAL_SECONDS = 60

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
    acks="all",
    retries=3,
)

# Symbols currently subscribed to on the open WebSocket connection. Guarded by
# _lock since it's read/written from both the poll thread and on_open/on_close.
_subscribed_symbols = set()
_lock = threading.Lock()


def fetch_tracked_symbols():
    """Read the live symbol list from Postgres, capped at MAX_SYMBOLS."""
    conn = psycopg2.connect(
        host=POSTGRES_HOST, port=POSTGRES_PORT, dbname=STOCKMONITOR_DB,
        user=POSTGRES_USER, password=POSTGRES_PASSWORD,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT symbol FROM tracked_symbols WHERE is_active "
                "ORDER BY added_date, symbol LIMIT %s",
                (MAX_SYMBOLS,),
            )
            return {row[0] for row in cur.fetchall()}
    finally:
        conn.close()


def reconcile_subscriptions(ws):
    """Diff the DB's desired symbol set against what's currently subscribed,
    and subscribe/unsubscribe only the difference."""
    global _subscribed_symbols

    try:
        desired = fetch_tracked_symbols()
    except Exception as e:
        print(f"[symbol sync] failed to read tracked_symbols: {e}")
        return

    with _lock:
        to_add = desired - _subscribed_symbols
        to_remove = _subscribed_symbols - desired

        for symbol in to_add:
            ws.send(json.dumps({"type": "subscribe", "symbol": symbol}))
        for symbol in to_remove:
            ws.send(json.dumps({"type": "unsubscribe", "symbol": symbol}))

        _subscribed_symbols = desired

    if to_add or to_remove:
        print(f"[symbol sync] +{len(to_add)} -{len(to_remove)} "
              f"(tracking {len(desired)}/{MAX_SYMBOLS} symbols)")


def symbol_poll_loop(ws):
    """Runs for the lifetime of one WebSocket connection; exits once that
    connection is replaced by a reconnect, so it never talks to a stale ws."""
    while ws.keep_running:
        time.sleep(SYMBOL_POLL_INTERVAL_SECONDS)
        reconcile_subscriptions(ws)


def on_message(ws, message):
    data = json.loads(message)

    if data.get("type") != "trade":
        return  # skip ping / status frames

    for trade in data.get("data", []):
        tick = {
            "symbol":    trade["s"],
            "price":     trade["p"],
            "volume":    trade["v"],
            "timestamp": datetime.fromtimestamp(
                             trade["t"] / 1000, tz=timezone.utc
                         ).isoformat(),
        }
        # Partition by symbol so all ticks for a symbol stay ordered
        producer.send(KAFKA_TOPIC, key=tick["symbol"], value=tick)
        print(f"[→ Kafka] {tick['symbol']} | price={tick['price']} | vol={tick['volume']}")


def on_open(ws):
    print("Connected to Finnhub. Loading tracked symbols from Postgres...")
    with _lock:
        _subscribed_symbols.clear()  # fresh connection, no existing subscriptions
    reconcile_subscriptions(ws)
    threading.Thread(target=symbol_poll_loop, args=(ws,), daemon=True).start()


def on_error(ws, error):
    print(f"[WebSocket error] {error}")


def on_close(ws, close_status_code, close_msg):
    print(f"[WebSocket closed] {close_status_code} — {close_msg}. Reconnecting in 5s...")
    time.sleep(5)
    run()


def run():
    ws = websocket.WebSocketApp(
        f"wss://ws.finnhub.io?token={FINNHUB_TOKEN}",
        on_message=on_message,
        on_open=on_open,
        on_error=on_error,
        on_close=on_close,
    )
    ws.run_forever(ping_interval=30, ping_timeout=10)


if __name__ == "__main__":
    if not FINNHUB_TOKEN:
        raise RuntimeError("FINNHUB_TOKEN not set in .env")
    print(f"Starting StockMonitor producer → topic: {KAFKA_TOPIC}")
    run()