from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ShopStreamBuildCheck").getOrCreate()
spark._jvm.java.lang.Class.forName("org.apache.spark.sql.kafka010.KafkaSourceProvider")
assert spark.range(3).count() == 3
spark.stop()
