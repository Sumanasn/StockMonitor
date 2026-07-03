import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "market-ticks"
METRICS_TOPIC = "vwap-metrics"

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ROOT_USER = os.getenv("MINIO_ROOT_USER")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD")

TICK_SCHEMA = StructType([
    StructField("symbol", StringType()),
    StructField("price", DoubleType()),
    StructField("volume", DoubleType()),
    StructField("timestamp", StringType()),
])


def build_spark():
    return (
        SparkSession.builder
        .appName("StockMonitor-VolatilityJob")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ROOT_USER)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_ROOT_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    ticks = (
        raw.select(F.col("value").cast("string").alias("json"))
        .select(F.from_json("json", TICK_SCHEMA).alias("tick"))
        .select("tick.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .withWatermark("event_time", "30 seconds")
    )

    # --- Sink 1: raw ticks archived to MinIO — feeds the nightly batch audit job ---
    (
        ticks.withColumn("trade_date", F.to_date("event_time"))
        .writeStream
        .format("parquet")
        .option("path", "s3a://trade-ledger/raw_ticks/")
        .option("checkpointLocation", "s3a://trade-ledger/_checkpoints/raw_ticks/")
        .partitionBy("trade_date", "symbol")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # --- Sink 2: rolling 1-minute VWAP/volume/swing per symbol, published for
    #     the anomaly_detector job to score against each symbol's own baseline ---
    windowed = (
        ticks.groupBy(F.window("event_time", "1 minute"), F.col("symbol"))
        .agg(
            (F.sum(F.col("price") * F.col("volume")) / F.sum("volume")).alias("vwap"),
            F.sum("volume").alias("total_volume"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.count("*").alias("tick_count"),
        )
        .withColumn("price_swing_pct", (F.col("high") - F.col("low")) / F.col("vwap"))
        .select(
            F.col("symbol"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "vwap", "total_volume", "high", "low", "tick_count", "price_swing_pct",
        )
    )

    (
        windowed.select(
            F.col("symbol").alias("key"),
            F.to_json(F.struct(
                "symbol", "window_start", "window_end", "vwap",
                "total_volume", "high", "low", "tick_count", "price_swing_pct",
            )).alias("value"),
        )
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", METRICS_TOPIC)
        .option("checkpointLocation", "s3a://trade-ledger/_checkpoints/vwap_metrics/")
        .outputMode("update")
        .trigger(processingTime="30 seconds")
        .queryName("vwap-metrics-publisher")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()