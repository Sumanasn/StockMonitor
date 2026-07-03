import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ROOT_USER = os.getenv("MINIO_ROOT_USER")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
STOCKMONITOR_DB = os.getenv("STOCKMONITOR_DB", "stockmonitor")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{STOCKMONITOR_DB}"


def build_spark():
    return (
        SparkSession.builder
        .appName("StockMonitor-NightlyAuditJob")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ROOT_USER)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_ROOT_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def jdbc_reader(spark, dbtable):
    return (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", dbtable)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
    )


def write_audit_run(spark, trade_date, total_trades, total_volume, violation_count):
    summary = spark.createDataFrame([{
        "trade_date": trade_date,
        "total_trades": total_trades,
        "total_volume": total_volume,
        "violation_count": violation_count,
        "run_timestamp": datetime.utcnow().isoformat(),
    }])
    (
        summary.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "audit_runs")
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--date",
        default=(datetime.utcnow().date() - timedelta(days=1)).isoformat(),
        help="Trading day to audit, YYYY-MM-DD (default: yesterday)",
    )
    args = parser.parse_args()
    trade_date = args.date

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    ticks = spark.read.parquet(f"s3a://trade-ledger/raw_ticks/trade_date={trade_date}/")
    watchlist = jdbc_reader(spark, "watchlist")

    # Heavy distributed join: the full day's ticks against the (small)
    # regulatory watchlist — broadcast since the watchlist is tiny by comparison.
    joined = ticks.join(F.broadcast(watchlist), on="symbol", how="left")

    per_symbol = (
        joined.groupBy("symbol", "restriction_type", "position_limit")
        .agg(
            F.sum("volume").alias("total_volume"),
            F.sum(F.col("price") * F.col("volume")).alias("total_notional"),
            F.count("*").alias("trade_count"),
        )
        .withColumn("is_restricted", F.col("restriction_type") == "RESTRICTED")
        .withColumn(
            "position_limit_breach",
            F.col("position_limit").isNotNull() & (F.col("total_volume") > F.col("position_limit")),
        )
        .withColumn("has_violation", F.col("is_restricted") | F.col("position_limit_breach"))
        .withColumn("trade_date", F.lit(trade_date))
    )
    per_symbol.cache()

    (
        per_symbol.write
        .format("parquet")
        .mode("overwrite")
        .save(f"s3a://compliance/audit/trade_date={trade_date}/")
    )

    violations = per_symbol.filter("has_violation")
    (
        violations.write
        .format("parquet")
        .mode("overwrite")
        .save(f"s3a://compliance/violations/trade_date={trade_date}/")
    )

    total_trades = per_symbol.agg(F.sum("trade_count")).first()[0] or 0
    total_volume = per_symbol.agg(F.sum("total_volume")).first()[0] or 0.0
    violation_count = violations.count()

    # Run metadata goes to Postgres (small, queryable) so the Airflow DAG can
    # decide whether to alert without having to read Parquet from MinIO.
    write_audit_run(spark, trade_date, int(total_trades), float(total_volume), violation_count)

    print(
        f"[audit_job] {trade_date}: {total_trades} trades, "
        f"{violation_count} symbol(s) with violations"
    )


if __name__ == "__main__":
    main()