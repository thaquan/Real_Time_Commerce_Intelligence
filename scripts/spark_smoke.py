"""Minimal Spark runtime check; does not claim Kafka integration."""

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("commerce-foundation-smoke").getOrCreate()
try:
    assert spark.range(10).count() == 10
    print("SPARK_SMOKE_PASS", spark.version)
finally:
    spark.stop()
