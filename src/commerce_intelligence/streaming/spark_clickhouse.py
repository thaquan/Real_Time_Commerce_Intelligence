"""Replay-safe logical event serving via a Spark foreachBatch sink."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from commerce_intelligence.serving.clickhouse_http import ClickHouse

COLUMNS = (
    "source_system",
    "event_id",
    "event_type",
    "event_time",
    "replay_event_time",
    "ingest_time",
    "user_id",
    "session_id",
    "run_id",
    "payload_json",
    "topic",
    "kafka_partition",
    "kafka_offset",
)
CLOCKS = ("event_time", "replay_event_time", "ingest_time")
INSERT = "INSERT INTO fact_events FORMAT JSONEachRow"


def insert_batch(frame: DataFrame, client: ClickHouse) -> int:
    """Serialize bounded chunks, preserving UTC microseconds."""
    selected = (
        frame.withColumnRenamed("partition", "kafka_partition")
        .withColumnRenamed("offset", "kafka_offset")
        .select(*COLUMNS)
    )
    for field in CLOCKS:
        selected = selected.withColumn(field, F.date_format(field, "yyyy-MM-dd HH:mm:ss.SSSSSS"))
    selected = selected.withColumn(
        "record_hash", F.sha2(F.to_json(F.struct(*COLUMNS), {"ignoreNullFields": "false"}), 256)
    )
    chunk = []
    size = 0
    count = 0
    for raw in selected.toJSON().toLocalIterator():
        encoded = raw.encode("utf-8") + b"\n"
        if chunk and (len(chunk) >= 1000 or size + len(encoded) > 4 * 1024 * 1024):
            client.request(INSERT, b"".join(chunk))
            chunk, size = [], 0
        chunk.append(encoded)
        size += len(encoded)
        count += 1
    if chunk:
        client.request(INSERT, b"".join(chunk))
    return count


def stream_to_clickhouse(
    frame: DataFrame,
    client: ClickHouse,
    checkpoint: str,
    continuous: bool = False,
    fail_at: str | None = None,
) -> list[dict]:
    """Commit offsets after synchronous inserts; optionally inject a QA failure."""
    if fail_at not in (None, "before", "after"):
        raise ValueError("Invalid failure injection")
    if fail_at and not client.database.startswith("qa_stream_"):
        raise ValueError("Failure injection requires an isolated QA database")

    def write(batch: DataFrame, batch_id: int) -> None:
        if fail_at == "before":
            raise RuntimeError("QA failure before sink insert")
        count = insert_batch(batch, client)
        print(f"CLICKHOUSE_BATCH {batch_id} ROWS {count}", flush=True)
        if fail_at == "after":
            raise RuntimeError("QA failure after sink insert")

    writer = (
        frame.filter("route = 'valid'")
        .writeStream.foreachBatch(write)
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
    return [
        {"batch_id": p["batchId"], "input_rows": p["numInputRows"]} for p in query.recentProgress
    ]
