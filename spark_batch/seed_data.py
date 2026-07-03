import argparse
import os
import random
from datetime import datetime, timedelta, timezone

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ROOT_USER = os.getenv("MINIO_ROOT_USER")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
STOCKMONITOR_DB = os.getenv("STOCKMONITOR_DB", "stockmonitor")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

# Same cap producer/finnhub_producer.py enforces — kept in sync for consistency,
# not because this backfill script talks to Finnhub itself.
MAX_SYMBOLS = 50

# Approximate illustrative starting prices for the fake random walk below —
# not live quotes, just plausible order-of-magnitude seeds. Any tracked symbol
# not listed here falls back to DEFAULT_BASE_PRICE rather than erroring out,
# since tracked_symbols can grow independently of this list.
DEFAULT_BASE_PRICE = 100.0
BASE_PRICES = {
    "AAPL": 195.0, "MSFT": 425.0, "GOOGL": 175.0, "AMZN": 185.0, "NVDA": 120.0,
    "META": 500.0, "TSLA": 250.0, "ADBE": 550.0, "CRM": 300.0, "ORCL": 140.0,
    "CSCO": 48.0, "IBM": 175.0, "INTC": 32.0, "AMD": 160.0, "QCOM": 170.0,
    "TXN": 200.0, "NFLX": 650.0, "JPM": 200.0, "V": 275.0, "MA": 470.0,
    "BAC": 38.0, "UNH": 500.0, "MRK": 105.0, "ABBV": 175.0, "PFE": 28.0,
    "TMO": 550.0, "HD": 380.0, "PG": 165.0, "DIS": 105.0, "PYPL": 65.0,
    "KO": 62.0, "PEP": 170.0, "WMT": 68.0, "COST": 730.0, "NKE": 95.0,
    "MCD": 295.0, "SBUX": 95.0, "XOM": 115.0, "CVX": 155.0, "HON": 205.0,
    "UPS": 145.0, "CAT": 350.0, "GE": 165.0, "T": 17.0,
    "BINANCE:BTCUSDT": 62000.0, "BINANCE:ETHUSDT": 3400.0, "BINANCE:SOLUSDT": 145.0,
    "BINANCE:XRPUSDT": 0.55, "BINANCE:ADAUSDT": 0.45, "BINANCE:DOGEUSDT": 0.12,
}

# One symbol gets a deliberate volume surge so audit_job.py's position-limit
# check has a real breach to catch. Whichever symbol watchlist marks
# RESTRICTED separately triggers that flag automatically — no injection needed.
SURGE_SYMBOL = "AAPL"

TICK_SCHEMA = StructType([
    StructField("symbol", StringType()),
    StructField("price", DoubleType()),
    StructField("volume", DoubleType()),
    StructField("timestamp", StringType()),
])


def fetch_tracked_symbols():
    """Read the live symbol list from Postgres — the same source producer/
    finnhub_producer.py streams from, so backfilled and live data line up."""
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
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


def build_spark():
    return (
        SparkSession.builder
        .appName("StockMonitor-SeedHistoricalData")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ROOT_USER)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_ROOT_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def generate_ticks(symbols, trade_date, ticks_per_symbol, seed):
    rng = random.Random(seed)
    day_start = datetime.fromisoformat(trade_date).replace(tzinfo=timezone.utc)
    rows = []

    for symbol in symbols:
        price = BASE_PRICES.get(symbol, DEFAULT_BASE_PRICE)
        for _ in range(ticks_per_symbol):
            price *= 1 + rng.uniform(-0.002, 0.002)  # random walk
            volume = max(1, rng.gauss(200, 80))
            ts = day_start + timedelta(seconds=rng.randint(0, 86399))
            rows.append({
                "symbol": symbol,
                "price": round(price, 4),
                "volume": round(volume, 2),
                "timestamp": ts.isoformat(),
            })

    # Position-limit breach: a burst of oversized trades on SURGE_SYMBOL.
    if SURGE_SYMBOL in symbols:
        surge_base_price = BASE_PRICES.get(SURGE_SYMBOL, DEFAULT_BASE_PRICE)
        for _ in range(20):
            ts = day_start + timedelta(seconds=rng.randint(0, 86399))
            rows.append({
                "symbol": SURGE_SYMBOL,
                "price": round(surge_base_price * (1 + rng.uniform(-0.002, 0.002)), 4),
                "volume": round(rng.uniform(5000, 8000), 2),
                "timestamp": ts.isoformat(),
            })

    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--date",
        default=(datetime.utcnow().date() - timedelta(days=1)).isoformat(),
        help="Trading day to backfill, YYYY-MM-DD (default: yesterday)",
    )
    parser.add_argument("--ticks-per-symbol", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    symbols = fetch_tracked_symbols()
    print(f"[seed_data] Backfilling {len(symbols)} symbol(s) from tracked_symbols")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    rows = generate_ticks(symbols, args.date, args.ticks_per_symbol, args.seed)
    df = (
        spark.createDataFrame(rows, schema=TICK_SCHEMA)
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .withColumn("trade_date", F.to_date("event_time"))
    )

    (
        df.write
        .format("parquet")
        .mode("append")
        .partitionBy("trade_date", "symbol")
        .save("s3a://trade-ledger/raw_ticks/")
    )

    print(f"[seed_data] Wrote {df.count()} ticks for {args.date} to s3a://trade-ledger/raw_ticks/")


if __name__ == "__main__":
    main()