"""Часть 2. Spark Structured Streaming: 10-секундные окна + аномалии -> iot-windows."""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, col, count, from_json, struct, sum as _sum, to_timestamp, to_json,
    when, window,
)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092")
TOPIC = os.environ.get("IOT_READINGS_TOPIC", "iot-readings")
OUT_TOPIC = os.environ.get("IOT_WINDOWS_TOPIC", "iot-windows")
TEMP_MIN = float(os.environ.get("IOT_TEMP_MIN", "2.0"))
TEMP_MAX = float(os.environ.get("IOT_TEMP_MAX", "8.0"))
CHECKPOINT = os.environ.get("IOT_CHECKPOINT", "/state/iot-checkpoint")

schema = "device_id string, ts string, temperature double"

spark = SparkSession.builder.appName("iot-windows").master("local[2]").getOrCreate()

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed = (
    raw.select(from_json(col("value").cast("string"), schema).alias("v"))
    .select("v.device_id", "v.ts", "v.temperature")
    .withColumn("ts", to_timestamp(col("ts")))
)

windows = (
    parsed
    .withWatermark("ts", "15 seconds")
    .groupBy(window("ts", "10 seconds"), col("device_id"))
    .agg(
        count("*").alias("n"),
        _sum(when((col("temperature") < TEMP_MIN) | (col("temperature") > TEMP_MAX), 1)
             .otherwise(0)).alias("anomalies"),
        avg("temperature").alias("avg_temp"),
    )
    .select(
        col("device_id").alias("key"),
        to_json(struct(
            col("device_id"),
            col("window.start").cast("string").alias("window_start"),
            col("window.end").cast("string").alias("window_end"),
            col("n"), col("anomalies"), col("avg_temp"),
        )).alias("value"),
    )
)

query = (
    windows.writeStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("topic", OUT_TOPIC)
    .option("checkpointLocation", CHECKPOINT)
    .outputMode("update")
    .trigger(processingTime="5 seconds")
    .start()
)
query.awaitTermination()
