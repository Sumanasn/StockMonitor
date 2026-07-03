import os

import pandas as pd
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
METRICS_TOPIC = "vwap-metrics"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
STOCKMONITOR_DB = os.getenv("STOCKMONITOR_DB", "stockmonitor")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

# Require this many past windows for a symbol before trusting its baseline —
# a z-score computed from 1-2 samples is meaningless.
MIN_BASELINE_SAMPLES = 5
ZSCORE_THRESHOLD = 3.0

METRICS_SCHEMA = StructType([
    StructField("symbol", StringType()),
    StructField("window_start", TimestampType()),
    StructField("window_end", TimestampType()),
    StructField("vwap", DoubleType()),
    StructField("total_volume", DoubleType()),
    StructField("high", DoubleType()),
    StructField("low", DoubleType()),
    StructField("tick_count", LongType()),
    StructField("price_swing_pct", DoubleType()),
])

OUTPUT_SCHEMA = StructType([
    StructField("symbol", StringType()),
    StructField("window_start", TimestampType()),
    StructField("window_end", TimestampType()),
    StructField("vwap", DoubleType()),
    StructField("total_volume", DoubleType()),
    StructField("price_swing_pct", DoubleType()),
    StructField("volume_zscore", DoubleType()),
    StructField("swing_zscore", DoubleType()),
    StructField("is_anomaly", BooleanType()),
    StructField("baseline_samples", LongType()),
])

# Running per-symbol Welford state: sample count plus mean/M2 (sum of squared
# deviations) for both volume and price-swing, so variance is exact and
# never requires replaying history.
STATE_SCHEMA = StructType([
    StructField("count", LongType()),
    StructField("mean_volume", DoubleType()),
    StructField("m2_volume", DoubleType()),
    StructField("mean_swing", DoubleType()),
    StructField("m2_swing", DoubleType()),
])


def update_baseline(key, pdf_iter, state):
    if state.exists:
        count, mean_volume, m2_volume, mean_swing, m2_swing = state.get
    else:
        count, mean_volume, m2_volume, mean_swing, m2_swing = 0, 0.0, 0.0, 0.0, 0.0

    out_rows = []
    for pdf in pdf_iter:
        for _, row in pdf.sort_values("window_end").iterrows():
            volume = float(row["total_volume"])
            swing = float(row["price_swing_pct"])

            # Score against the baseline as it stood *before* this point —
            # the current window never leaks into its own comparison.
            if count >= MIN_BASELINE_SAMPLES:
                std_volume = (m2_volume / count) ** 0.5
                std_swing = (m2_swing / count) ** 0.5
                volume_z = (volume - mean_volume) / std_volume if std_volume > 0 else 0.0
                swing_z = (swing - mean_swing) / std_swing if std_swing > 0 else 0.0
                is_anomaly = bool(abs(volume_z) > ZSCORE_THRESHOLD or abs(swing_z) > ZSCORE_THRESHOLD)
            else:
                volume_z, swing_z, is_anomaly = 0.0, 0.0, False

            out_rows.append({
                "symbol": key[0],
                "window_start": row["window_start"],
                "window_end": row["window_end"],
                "vwap": row["vwap"],
                "total_volume": volume,
                "price_swing_pct": swing,
                "volume_zscore": volume_z,
                "swing_zscore": swing_z,
                "is_anomaly": is_anomaly,
                "baseline_samples": count,
            })

            # Welford's online update — applied after scoring, so it only
            # ever reflects windows strictly earlier than the one just scored.
            count += 1
            delta = volume - mean_volume
            mean_volume += delta / count
            m2_volume += delta * (volume - mean_volume)

            delta_s = swing - mean_swing
            mean_swing += delta_s / count
            m2_swing += delta_s * (swing - mean_swing)

    state.update((count, mean_volume, m2_volume, mean_swing, m2_swing))

    if out_rows:
        yield pd.DataFrame(out_rows)
    else:
        yield pd.DataFrame(columns=[f.name for f in OUTPUT_SCHEMA.fields])


def auto_flag_anomalies(batch_df, batch_id):
    """For each anomalous window in this micro-batch: print it, and if the
    symbol isn't already in watchlist, add it as WATCH — never RESTRICTED,
    that classification is a human compliance call, not this job's to make."""
    rows = batch_df.collect()
    for row in rows:
        print(row.asDict())

    anomalies = [r for r in rows if r["is_anomaly"]]
    if not anomalies:
        return

    conn = psycopg2.connect(
        host=POSTGRES_HOST, port=POSTGRES_PORT, dbname=STOCKMONITOR_DB,
        user=POSTGRES_USER, password=POSTGRES_PASSWORD,
    )
    try:
        with conn.cursor() as cur:
            for row in anomalies:
                reason = (
                    f"AUTO-FLAGGED by anomaly_detector.py (not a compliance review) — "
                    f"volume z={row['volume_zscore']:.1f}, swing z={row['swing_zscore']:.1f}, "
                    f"window ending {row['window_end']}"
                )
                cur.execute(
                    """
                    INSERT INTO watchlist (symbol, restriction_type, reason)
                    VALUES (%s, 'WATCH', %s)
                    ON CONFLICT (symbol) DO NOTHING
                    """,
                    (row["symbol"], reason),
                )
        conn.commit()
    finally:
        conn.close()

    print(f"[auto-flag] batch {batch_id}: {len(anomalies)} anomalous window(s) checked against watchlist")


def main():
    spark = (
        SparkSession.builder
        .appName("StockMonitor-AnomalyDetector")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", METRICS_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    metrics = (
        raw.select(F.col("value").cast("string").alias("json"))
        .select(F.from_json("json", METRICS_SCHEMA).alias("m"))
        .select("m.*")
    )

    scored = metrics.groupBy("symbol").applyInPandasWithState(
        update_baseline,
        outputStructType=OUTPUT_SCHEMA,
        stateStructType=STATE_SCHEMA,
        outputMode="append",
        timeoutConf=GroupStateTimeout.NoTimeout,
    )

    (
        scored.writeStream
        .foreachBatch(auto_flag_anomalies)
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .queryName("symbol-baseline-anomalies")
        .start()
    )

    spark.streams.awaitTermination()


if __name__ == "__main__":
    main()