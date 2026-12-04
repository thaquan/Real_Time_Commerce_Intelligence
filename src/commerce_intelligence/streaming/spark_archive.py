"""Partitioned immutable archive and lossless offline compaction."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commerce_intelligence.streaming.spark_state import read_landing

PARTITIONS = ("source_namespace", "archive_date", "route")


def archive_frame(frame: DataFrame) -> DataFrame:
    """Keep raw coordinates and payloads; date valid rows by event time, invalid by Kafka time."""
    namespace = F.regexp_extract("topic", r"^commerce(?:[.]qa)?[.](ga4|sim)[.]events[.]v1$", 1)
    return frame.withColumn(
        "source_namespace", F.when(namespace != "", namespace).otherwise("unknown")
    ).withColumn(
        "archive_date",
        F.to_date(
            F.when(F.col("route") == "valid", F.col("event_time")).otherwise(
                F.col("kafka_timestamp")
            )
        ),
    )


def archive_stream(
    spark: SparkSession, source: str, output: str, checkpoint: str, continuous: bool = False
) -> list[dict]:
    """Use Spark's checkpointed append file sink; do not delete or overwrite source files."""
    frame = archive_frame(read_landing(spark, source))
    writer = (
        frame.writeStream.format("parquet")
        .outputMode("append")
        .partitionBy(*PARTITIONS)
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
        {"batch_id": p["batchId"], "input_rows": p["numInputRows"]} for p in query.recentProgress
    ]


def compact_snapshot(spark: SparkSession, source: str, output: str, partitions: int = 3) -> dict:
    """Compact a quiescent archive into a new snapshot; verify multiset equality."""
    if partitions < 1:
        raise ValueError("Partition count must be positive")
    before = spark.read.parquet(source)
    columns = before.columns
    count = before.count()
    files_before = len(before.inputFiles())
    if not count:
        raise ValueError("Cannot compact an empty archive")
    (
        before.repartition(partitions, *PARTITIONS)
        .write.mode("errorifexists")
        .partitionBy(*PARTITIONS)
        .parquet(output)
    )
    after = spark.read.parquet(output).select(*columns)
    if (
        after.count() != count
        or before.exceptAll(after).limit(1).count()
        or after.exceptAll(before).limit(1).count()
    ):
        raise RuntimeError("Compaction changed the archived record multiset")
    return {
        "rows": count,
        "input_files": files_before,
        "output_files": len(after.inputFiles()),
        "multiset_equal": True,
    }
