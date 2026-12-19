"""Run with spark-submit: a real Spark co-occurrence check, with no external services."""
from pyspark.sql import SparkSession

from batch.train_cooccurrence import rank_products
from common.recommender import recommend
from streaming.jobs.aggregates_job import window_counts

spark = SparkSession.builder.master("local[1]").appName("ShopStreamAlgorithmCheck").config(
    "spark.sql.shuffle.partitions", "1"
).config("spark.ui.enabled", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
try:
    frame = spark.sql("""
        SELECT * FROM VALUES ('a','p001'), ('b','p001'), ('b','p002'),
        ('b','p002'), ('c','p003') AS interactions(user_id, product_id)
    """)
    product_ids = ["p001", "p002", "p003", "p004"]
    expected = recommend([(r.user_id, r.product_id) for r in frame.collect()], product_ids)
    actual = {user: [] for user in expected}
    for row in rank_products(spark, frame, product_ids).collect():
        actual[row.user_id].append(row.product_id)
    assert actual == expected, (actual, expected)
    print("PASS: Spark ranking matches independent co-occurrence oracle, excludes seen items, deduplicates interactions")
    source = spark.readStream.format("rate").load().selectExpr("CAST(value AS STRING) AS value")
    plan = window_counts(source)._jdf.queryExecution().analyzed()
    spark._jvm.org.apache.spark.sql.catalyst.analysis.UnsupportedOperationChecker.checkForStreaming(
        plan, spark._jvm.org.apache.spark.sql.streaming.OutputMode.Append()
    )
    print("PASS: Spark accepts the watermarked deduplication + append-window streaming plan (not an end-to-end stream test)")
finally:
    spark.stop()
