"""Checkpointed CDC archive and synchronous ClickHouse serving."""

from pyspark.sql import functions as F
from pyspark.sql import types as T

from commerce_intelligence.streaming.cdc_records import TOPICS, normalize

NORMALIZED = T.StructType(
    [
        T.StructField("route", T.StringType()),
        T.StructField("error", T.StringType()),
        T.StructField("table_name", T.StringType()),
        T.StructField("primary_key", T.StringType()),
        T.StructField("operation", T.StringType()),
        T.StructField("source_lsn", T.LongType()),
        T.StructField("source_ts_us", T.LongType()),
        T.StructField("snapshot_rank", T.IntegerType()),
        T.StructField("row_json", T.StringType()),
        T.StructField("record_hash", T.StringType()),
    ]
)
ARCHIVE = T.StructType(
    [
        T.StructField("topic", T.StringType()),
        T.StructField("kafka_partition", T.IntegerType()),
        T.StructField("kafka_offset", T.LongType()),
        T.StructField("key_base64", T.StringType()),
        T.StructField("raw_base64", T.StringType()),
        *NORMALIZED.fields,
    ]
)
SERVING = (
    "table_name",
    "primary_key",
    "operation",
    "source_lsn",
    "source_ts_us",
    "snapshot_rank",
    "row_json",
    "record_hash",
    "topic",
    "kafka_partition",
    "kafka_offset",
)


def archive_stream(spark, servers, output, checkpoint, continuous=False):
    """Keep all arrivals including invalid and null-valued records."""
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("subscribe", ",".join(TOPICS))
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", 1000)
        .load()
    )
    classify = F.udf(normalize, NORMALIZED)
    frame = source.withColumn("normalized", classify("topic", "key", "value")).select(
        "topic",
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.base64("key").alias("key_base64"),
        F.base64("value").alias("raw_base64"),
        "normalized.*",
    )
    writer = (
        frame.writeStream.format("parquet")
        .outputMode("append")
        .partitionBy("route")
        .option("checkpointLocation", checkpoint)
    )
    writer = (
        writer.trigger(processingTime="5 seconds")
        if continuous
        else writer.trigger(availableNow=True)
    )
    query = writer.start(output)
    query.awaitTermination()
    return [{"batch": p["batchId"], "rows": p["numInputRows"]} for p in query.recentProgress]


def insert_rows(frame, client):
    """Insert only valid source changes, with bounded driver-side chunks."""
    chunk, size, count = [], 0, 0
    for raw in frame.select(*SERVING).toJSON().toLocalIterator():
        encoded = raw.encode("utf-8") + b"\n"
        if chunk and (len(chunk) >= 1000 or size + len(encoded) > 4 * 1024 * 1024):
            client.request("INSERT INTO cdc_events FORMAT JSONEachRow", b"".join(chunk))
            chunk, size = [], 0
        chunk.append(encoded)
        size += len(encoded)
        count += 1
    if chunk:
        client.request("INSERT INTO cdc_events FORMAT JSONEachRow", b"".join(chunk))
    return count


def serve_stream(spark, client, source, checkpoint, continuous=False):
    """Retry-safe logical state over the immutable Parquet archive."""
    frame = spark.readStream.schema(ARCHIVE).parquet(source).filter("route = 'valid'")

    def write(batch, batch_id):
        count = insert_rows(batch, client)
        print(f"CDC_BATCH {batch_id} ROWS {count}", flush=True)
        if client.rows("SELECT count() AS n FROM cdc_partition_conflicts")[0]["n"] not in (0, "0"):
            raise RuntimeError("CDC key partition drift; do not advance checkpoint")

    writer = (
        frame.writeStream.foreachBatch(write)
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
    )
    writer = (
        writer.trigger(processingTime="5 seconds")
        if continuous
        else writer.trigger(availableNow=True)
    )
    query = writer.start()
    query.awaitTermination()
    return [{"batch": p["batchId"], "rows": p["numInputRows"]} for p in query.recentProgress]
