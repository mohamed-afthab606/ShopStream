import logging

from pyspark.sql import SparkSession, functions as F, Window

from batch.export_training_data import export
from common.events import PRODUCTS, utcnow
from common.recommender import recommend
from common.store import Store

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("shopstream.batch")


def rank_products(spark, frame, product_ids):
    seen = frame.distinct()
    pairs = seen.alias("a").join(
        seen.alias("b"),
        (F.col("a.user_id") == F.col("b.user_id")) &
        (F.col("a.product_id") != F.col("b.product_id")),
    ).select(F.col("a.product_id").alias("source"),
             F.col("b.product_id").alias("target")).groupBy("source", "target").count()
    scores = seen.join(pairs, seen.product_id == pairs.source).groupBy(
        "user_id", "target"
    ).agg(F.sum("count").alias("score")).withColumnRenamed("target", "product_id")
    # SQL literals from the internal validated catalog avoid a Python worker for 50 rows.
    catalog = spark.range(1).select(F.explode(F.array(
        *[F.lit(p) for p in sorted(product_ids)]
    )).alias("product_id"))
    candidates = seen.select("user_id").distinct().crossJoin(catalog).join(
        seen, ["user_id", "product_id"], "left_anti"
    )
    popularity = seen.groupBy("product_id").agg(F.count("*").alias("popularity"))
    ranking = Window.partitionBy("user_id").orderBy(
        F.desc("score"), F.desc("popularity"), F.asc("product_id")
    )
    return candidates.join(scores, ["user_id", "product_id"], "left").join(
        popularity, "product_id", "left"
    ).fillna(0, subset=["score", "popularity"]).withColumn(
        "rank", F.row_number().over(ranking)
    ).filter("rank <= 8").orderBy("user_id", "rank")


def main():
    spark = SparkSession.builder.appName("ShopStreamRecommendations").config(
        "spark.sql.shuffle.partitions", "2"
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    store = Store()
    try:
        interactions = list(store.all_interactions())
        frame = export(spark, interactions)
        if spark.read.parquet("/data/training").count() != len(interactions):
            raise RuntimeError("Parquet export row count mismatch")
        if not interactions:
            raise RuntimeError("No training interactions; run the simulator and raw pipeline first")
        seen = frame.distinct().cache()
        ranked = rank_products(spark, seen, PRODUCTS)
        recommendations = {r.user_id: [] for r in seen.select("user_id").distinct().collect()}
        for row in ranked.toLocalIterator():
            recommendations[row.user_id].append(row.product_id)
        if recommendations != recommend(interactions, PRODUCTS):
            raise RuntimeError("Spark ranking differs from independent reference implementation")
        trained = utcnow()
        for user, items in recommendations.items():
            store.execute(
                "INSERT INTO recommendations (user_id,product_ids,trained_at) VALUES (?,?,?)",
                (user, items, trained),
            )
            if list(store.recommendations(user).product_ids or []) != items:
                raise RuntimeError(f"Recommendation read-back mismatch for {user}")
        log.info("Trained %d users from %d interactions; exported /data/training",
                 len(recommendations), len(interactions))
    finally:
        store.close()
        spark.stop()


if __name__ == "__main__":
    main()
