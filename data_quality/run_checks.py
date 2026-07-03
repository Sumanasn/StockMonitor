import argparse
import os
import sys
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ROOT_USER = os.getenv("MINIO_ROOT_USER")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD")

# Deliberately conservative — we don't yet know what a normal day's real
# observed volume from the live Finnhub feed looks like. This gate only needs
# to catch "the pipeline produced essentially nothing" (e.g. the producer was
# down all day), not fine-tune what "normal" volume is.
MIN_EXPECTED_ROWS = 100


def build_spark():
    return (
        SparkSession.builder
        .appName("StockMonitor-DataQualityGate")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ROOT_USER)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_ROOT_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def run_checks(df, trade_date):
    """Returns a list of human-readable failure descriptions; empty means pass."""
    failures = []

    row_count = df.count()
    if row_count < MIN_EXPECTED_ROWS:
        failures.append(
            f"only {row_count} row(s) found (expected at least {MIN_EXPECTED_ROWS}) — "
            f"looks like the pipeline produced little or no data for {trade_date}"
        )
    if row_count == 0:
        return failures  # nothing further to check against an empty dataset

    null_count = df.filter(
        "symbol IS NULL OR price IS NULL OR volume IS NULL OR timestamp IS NULL"
    ).count()
    if null_count > 0:
        failures.append(f"{null_count} row(s) with a NULL in symbol/price/volume/timestamp")

    bad_price_count = df.filter("price <= 0").count()
    if bad_price_count > 0:
        failures.append(f"{bad_price_count} row(s) with non-positive price")

    bad_volume_count = df.filter("volume <= 0").count()
    if bad_volume_count > 0:
        failures.append(f"{bad_volume_count} row(s) with non-positive volume")

    # Partition consistency: every row's own timestamp should fall on the
    # trade_date we read it from — catches a mis-partitioned write upstream.
    mismatched_date_count = (
        df.withColumn("actual_date", F.to_date(F.to_timestamp("timestamp")))
        .filter(F.col("actual_date") != F.lit(trade_date))
        .count()
    )
    if mismatched_date_count > 0:
        failures.append(
            f"{mismatched_date_count} row(s) whose timestamp doesn't match "
            f"the trade_date={trade_date} partition they were read from"
        )

    return failures


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--date",
        default=(datetime.utcnow().date() - timedelta(days=1)).isoformat(),
        help="Trading day to check, YYYY-MM-DD (default: yesterday)",
    )
    args = parser.parse_args()
    trade_date = args.date

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = spark.read.parquet(f"s3a://trade-ledger/raw_ticks/trade_date={trade_date}/")
    except Exception as e:
        print(f"[data_quality] Could not read raw_ticks for {trade_date}: {e}")
        sys.exit(1)

    failures = run_checks(df, trade_date)

    if failures:
        print(f"[data_quality] FAILED for {trade_date}:")
        for failure in failures:
            print(f"  - {failure}")
        sys.exit(1)

    print(f"[data_quality] PASSED for {trade_date}")


if __name__ == "__main__":
    main()