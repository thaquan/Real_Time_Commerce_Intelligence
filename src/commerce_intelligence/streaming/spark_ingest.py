"""Spark Structured Streaming Kafka source and typed classification."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from commerce_intelligence.streaming.spark_records import TOPIC_SOURCES, classify_record

CLASSIFIED = T.StructType(
    [
        T.StructField("route", T.StringType(), False),
        T.StructField("errors", T.ArrayType(T.StringType()), False),
        T.StructField("source_system", T.StringType()),
        T.StructField("schema_version", T.IntegerType()),
        T.StructField("event_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("event_time", T.TimestampType()),
        T.StructField("replay_event_time", T.TimestampType()),
        T.StructField("ingest_time", T.TimestampType()),
        T.StructField("user_id", T.StringType()),
        T.StructField("session_id", T.StringType()),
        T.StructField("run_id", T.StringType()),
        T.StructField("payload_json", T.StringType()),
    ]
)


def kafka_source(
    spark: SparkSession,
    servers: str,
    topics: list[str],
    starting_offsets: str = "earliest",
    max_offsets: int = 1000,
) -> DataFrame:
    """Read source-specific topics with explicit data-loss and offset policy."""
    if not topics or any(topic not in TOPIC_SOURCES for topic in topics):
        raise ValueError("Only versioned commerce event topics are supported")
    if len(set(topics)) != len(topics) or max_offsets < 1:
        raise ValueError("Duplicate topics or invalid offset limit")
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("subscribe", ",".join(topics))
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", max_offsets)
        .load()
    )


def classify_frame(frame: DataFrame) -> DataFrame:
    """Classify with the same strict JSON contract as the host Kafka boundary."""
    classify = F.udf(classify_record, CLASSIFIED)
    return frame.withColumn("classified", classify("topic", "key", "value")).select(
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.base64("key").alias("key_base64"),
        F.base64("value").alias("raw_base64"),
        "classified.*",
    )


def session(name: str) -> SparkSession:
    """Use a UTC session and bounded local shuffle parallelism."""
    spark = (
        SparkSession.builder.appName(name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
