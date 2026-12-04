"""Source-scoped Spark event-time state, windows and offline reconciliation."""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from commerce_intelligence.streaming.spark_ingest import CLASSIFIED

LANDING = T.StructType(
    [
        T.StructField("topic", T.StringType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("kafka_timestamp", T.TimestampType()),
        T.StructField("key_base64", T.StringType()),
        T.StructField("raw_base64", T.StringType()),
        *CLASSIFIED.fields,
    ]
)
WINDOW_MINUTES = (1, 5, 15)
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"


def read_landing(spark: SparkSession, path: str, streaming: bool = True) -> DataFrame:
    """Read typed classified JSON, including partitioned route and microsecond clocks."""
    reader = spark.readStream if streaming else spark.read
    return reader.schema(LANDING).option("timestampFormat", TIMESTAMP_FORMAT).json(path)


def scope(frame: DataFrame, source: str, run_id: str) -> DataFrame:
    """Isolate independent source/run clocks before computing a global watermark."""
    if source not in {"ga4", "sim"} or not run_id.strip():
        raise ValueError("A supported source and nonempty run ID are required")
    return frame.filter(
        (F.col("route") == "valid")
        & (F.col("source_system") == source)
        & (F.col("run_id") == run_id)
    )


def deduplicate(frame: DataFrame, delay: str = "10 minutes") -> DataFrame:
    """Bound event-ID state by replay time; this is not permanent deduplication."""
    return frame.withWatermark("replay_event_time", delay).dropDuplicatesWithinWatermark(
        ["source_system", "event_id"]
    )


def window_counts(frame: DataFrame, minutes: int, delay: str | None = "10 minutes") -> DataFrame:
    """Count events by event type, source and run; no inferred revenue or unique users."""
    if minutes not in WINDOW_MINUTES:
        raise ValueError("Supported window lengths: 1, 5, 15 minutes")
    if delay is not None:
        frame = frame.withWatermark("replay_event_time", delay)
    return (
        frame.groupBy(
            F.window("replay_event_time", f"{minutes} minutes").alias("interval"),
            "source_system",
            "run_id",
            "event_type",
        )
        .count()
        .select(
            F.col("interval.start").alias("window_start"),
            F.col("interval.end").alias("window_end"),
            "source_system",
            "run_id",
            "event_type",
            F.col("count").alias("event_count"),
            F.lit(minutes).alias("window_minutes"),
        )
    )


def write_available(
    frame: DataFrame,
    output: str,
    checkpoint: str,
    output_format: str = "parquet",
    continuous: bool = False,
) -> list[dict]:
    """Run an independently checkpointed append sink and report state metrics."""
    writer = (
        frame.writeStream.format(output_format)
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
    )
    writer = (
        writer.trigger(processingTime="5 seconds")
        if continuous
        else writer.trigger(availableNow=True)
    )
    query = writer.start(output)
    query.awaitTermination()
    return [
        {k: p[k] for k in ("batchId", "numInputRows", "eventTime", "stateOperators") if k in p}
        for p in query.recentProgress
    ]


def canonical(frame: DataFrame) -> DataFrame:
    """Choose one deterministic archived record per logical event, without time limits."""
    order = Window.partitionBy("source_system", "event_id").orderBy(
        "topic", "partition", "offset", "raw_base64"
    )
    return frame.withColumn("_rank", F.row_number().over(order)).filter("_rank = 1").drop("_rank")


def audit_backfill(archive: DataFrame, silver: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Identify archived IDs absent from online output and compute offline canonical events."""
    backfill = canonical(archive)
    missing = backfill.join(
        silver.select("source_system", "event_id").distinct(),
        ["source_system", "event_id"],
        "left_anti",
    ).withColumn("audit_reason", F.lit("not_in_online_output"))
    return missing, backfill
