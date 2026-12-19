"""Finalized event-time windows over the canonical clean topic."""
import os

from pyspark.sql import SparkSession, functions as F, types as T

from common.store import Store
from streaming.progress import ProgressLogger

PARSED = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("properties", T.StructType([T.StructField("product_id", T.StringType())])),
    T.StructField("event_type", T.StringType()),
    T.StructField("event_time", T.StringType()),
])


def write_windows(frame, batch_id):
    store = Store()
    try:
        for row in frame.toLocalIterator():
            store.execute(
                "INSERT INTO product_windows (product_id,window_day,window_start,"
                "window_end,event_type,event_count) VALUES (?,?,?,?,?,?)",
                (row.product_id, row.window.start.date(), row.window.start,
                 row.window.end, row.event_type, row["count"]),
            )
    finally:
        store.close()


def window_counts(source):
    parsed = source.select(F.from_json(
        F.col("value").cast("string"), PARSED, {"mode": "FAILFAST"}
    ).alias("e")).select(
        "e.event_id", F.col("e.properties.product_id").alias("product_id"), "e.event_type",
        F.to_timestamp("e.event_time").alias("event_time")
    ).filter("product_id IS NOT NULL")
    unique = parsed.withWatermark(
        "event_time", os.environ.get("WATERMARK_DELAY", "30 seconds")
    ).dropDuplicatesWithinWatermark(["event_id"])
    return unique.groupBy(
        F.window("event_time", "1 minute"), "product_id", "event_type"
    ).count()


def start_windows(spark):
    source = spark.readStream.format("kafka").option(
        "kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"]
    ).option("subscribe", os.environ["KAFKA_TOPIC"] + ".clean").option("startingOffsets", "earliest").option(
        "maxOffsetsPerTrigger", 200
    ).option("failOnDataLoss", "true").load()
    counts = window_counts(source)
    return counts.writeStream.queryName("windows-v1").outputMode("append").foreachBatch(write_windows).option(
        "checkpointLocation", "/checkpoints/windows-v1"
    ).trigger(processingTime="5 seconds").start()


def main():
    spark = SparkSession.builder.appName("ShopStreamWindows").config(
        "spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "2")
    ).config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())
    start_windows(spark).awaitTermination()


if __name__ == "__main__":
    main()
