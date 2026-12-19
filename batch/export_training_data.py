from pyspark.sql import types as T

TRAINING_SCHEMA = T.StructType([
    T.StructField("user_id", T.StringType(), False),
    T.StructField("product_id", T.StringType(), False),
])


def export(spark, interactions, path="/data/training"):
    frame = spark.createDataFrame(interactions, TRAINING_SCHEMA)
    frame.write.mode("overwrite").parquet(path)
    return frame
