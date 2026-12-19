import logging
import os
import time
from datetime import timezone

from pyspark.sql import SparkSession

from common.events import event_time, parse, utcnow
from common.kafka import new_producer, publish_many
from common.store import Store
from streaming.jobs.aggregates_job import start_windows
from streaming.progress import ProgressLogger

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("shopstream.streaming")


def process_batch(frame, batch_id):
    store = Store()
    started = time.monotonic()
    users, products = set(), set()
    offsets = {}
    accepted = []
    total = bad = 0
    try:
        for row in frame.toLocalIterator():
            total += 1
            offsets[row.topic, row.partition] = max(
                offsets.get((row.topic, row.partition), -1), row.offset
            )
            received = row.timestamp.replace(tzinfo=timezone.utc)
            try:
                event = parse(row.value, received)
                store.persist(event, received)
            except (ValueError, UnicodeDecodeError) as exc:
                store.dlq(row.topic, row.partition, row.offset, str(exc), row.value)
                bad += 1
                continue
            day = event_time(event).date()
            accepted.append(event)
            users.add((event["user_id"], day))
            product = event["properties"].get("product_id")
            if product:
                products.add((product, day))
        store.refresh(users, products)
        # Clean-topic publication is part of the replayable batch, not an atomic transaction.
        # A crash after publish can replay IDs; the window query deduplicates them.
        if accepted:
            publish_many(new_producer(), os.environ["KAFKA_TOPIC"] + ".clean", accepted)
        for (topic, partition), offset in offsets.items():
            store.execute(
                "INSERT INTO processed_offsets (topic,partition_id,kafka_offset) VALUES (?,?,?)",
                (topic, partition, offset),
            )
        elapsed = (time.monotonic() - started) * 1000
        store.execute(
            "INSERT INTO pipeline_metrics (job,batch_id,input_count,dlq_count,duration_ms,"
            "last_success) VALUES (?,?,?,?,?,?)",
            ("raw", batch_id, total, bad, elapsed, utcnow()),
        )
        log.info("batch=%s inputs=%s dlq=%s duration_ms=%.1f", batch_id, total, bad, elapsed)
    finally:
        store.close()


def main():
    spark = SparkSession.builder.appName("ShopStreamRaw").config(
        "spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "2")
    ).config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())
    frame = spark.readStream.format("kafka").option(
        "kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"]
    ).option("subscribe", os.environ["KAFKA_TOPIC"]).option(
        "startingOffsets", "earliest"
    ).option("maxOffsetsPerTrigger", 200).option("failOnDataLoss", "true").load()
    query = frame.selectExpr(
        "CAST(value AS STRING) AS value", "topic", "partition", "offset", "timestamp"
    ).writeStream.queryName("raw-v1").foreachBatch(process_batch).option(
        "checkpointLocation", "/checkpoints/raw-v1"
    ).trigger(processingTime="5 seconds").start()
    if os.environ.get("ENABLE_WINDOWS", "true").lower() == "true":
        start_windows(spark)
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for active in spark.streams.active:
            active.stop()
        spark.stop()


if __name__ == "__main__":
    main()
