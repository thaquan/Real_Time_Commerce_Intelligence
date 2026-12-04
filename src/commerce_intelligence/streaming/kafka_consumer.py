"""Local Kafka consumer with durable batches and acknowledged quarantine."""

import hashlib
import os
import tempfile
import time
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from commerce_intelligence.producer.publisher import KafkaPublisher
from commerce_intelligence.producer.records import (
    Record,
    decode_event,
    event_key,
    invalid_record,
    json_bytes,
)
from commerce_intelligence.producer.topics import topic_names


def choose_offset(committed: int, low: int, high: int, start: str) -> int:
    """Honor committed offsets; reject expired offsets rather than skip records."""
    if start not in ("earliest", "latest"):
        raise ValueError("Invalid initial offset policy")
    if committed < 0:
        return low if start == "earliest" else high
    if not low <= committed <= high:
        raise RuntimeError("Committed offset is outside retained Kafka data")
    return committed


def open_consumer(servers: str, group: str, qa: bool = False) -> Consumer:
    """Create a consumer with no automatic commits or offset storage."""
    if not group.strip():
        raise ValueError("Consumer group must be nonblank")
    return Consumer(
        {
            "bootstrap.servers": servers,
            "group.id": group,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "error",
            "allow.auto.create.topics": False,
            "max.poll.interval.ms": 300000,
            "fetch.message.max.bytes": 2097152,
            "client.id": "commerce-qa-consumer" if qa else "commerce-consumer",
        }
    )


def subscribe(consumer: Consumer, topics: list[str], start: str = "earliest") -> None:
    """Resolve initial and resumed offsets explicitly when assigned partitions."""

    def assign(client, partitions):
        committed = client.committed(partitions, timeout=10)
        for partition in committed:
            if partition.error is not None:
                raise RuntimeError("Could not resolve committed offset")
            low, high = client.get_watermark_offsets(partition, timeout=10)
            partition.offset = choose_offset(partition.offset, low, high, start)
        client.assign(committed)

    consumer.subscribe(topics, on_assign=assign)


def classify(
    raw: bytes | None, key: bytes | None, origin: dict, expected_source: str
) -> tuple[dict | None, Record | None]:
    """Revalidate broker data and reject null values or incorrect partition keys."""
    if raw is None:
        return None, invalid_record(b"", origin, ["record.null_value"])
    event, errors = decode_event(raw, expected_source)
    if event is not None and key != event_key(event):
        errors = ["record.key_mismatch"]
        event = None
    if event is None:
        return None, invalid_record(raw, origin, errors)
    return {"origin": origin, "event": event}, None


def write_batch(directory: Path, rows: list[dict]) -> None:
    """Atomically publish an immutable, content-addressed JSONL batch."""
    if not rows:
        return
    directory.mkdir(parents=True, exist_ok=True)
    payload = b"".join(json_bytes(row) + b"\n" for row in rows)
    path = directory / f"batch-{hashlib.sha256(payload).hexdigest()}.jsonl"
    if path.exists():
        if path.read_bytes() != payload:
            raise RuntimeError("Journal batch checksum mismatch")
        return
    temp = None
    try:
        with tempfile.NamedTemporaryFile(dir=directory, suffix=".tmp", delete=False) as stream:
            temp = Path(stream.name)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def commit_offsets(consumer: Consumer, offsets: dict[tuple[str, int], int]) -> None:
    """Synchronously confirm the next offset of every processed partition."""
    if not offsets:
        return
    partitions = [
        TopicPartition(topic, partition, offset) for (topic, partition), offset in offsets.items()
    ]
    result = consumer.commit(offsets=partitions, asynchronous=False)
    if result is None or len(result) != len(partitions) or any(p.error for p in result):
        raise RuntimeError("Kafka offset commit was not confirmed")
    if {(p.topic, p.partition): p.offset for p in result} != offsets:
        raise RuntimeError("Committed offsets differ from processed offsets")


def process_batch(
    consumer: Consumer, publisher: KafkaPublisher, messages: list, directory: Path, qa: bool = False
) -> dict:
    """Persist valid events and confirm DLQ writes before committing source offsets."""
    sources = {topic: source for source, topic in topic_names(qa).items() if source != "invalid"}
    rows, invalid = [], []
    offsets: dict[tuple[str, int], int] = {}
    for msg in messages:
        if msg.error():
            raise RuntimeError(f"Kafka consume error: {msg.error().code()}")
        origin = {
            "kind": "kafka",
            "topic": msg.topic(),
            "partition": msg.partition(),
            "offset": msg.offset(),
        }
        row, rejected = classify(msg.value(), msg.key(), origin, sources[msg.topic()])
        if row is not None:
            rows.append(row)
        if rejected is not None:
            invalid.append(rejected)
        offsets[(msg.topic(), msg.partition())] = msg.offset() + 1
    write_batch(directory, rows)
    for record in invalid:
        publisher.send(record)
    if invalid:
        publisher.finish()
    commit_offsets(consumer, offsets)
    return {"valid": len(rows), "invalid": len(invalid)}


def consume(
    consumer: Consumer,
    publisher: KafkaPublisher,
    directory: Path,
    limit: int | None = None,
    idle_seconds: float = 15,
    batch_size: int = 100,
    qa: bool = False,
) -> dict:
    """Consume a bounded smoke run or drain until idle, with batched offsets."""
    if (limit is not None and limit < 1) or idle_seconds <= 0 or not 1 <= batch_size <= 1000:
        raise ValueError("Invalid consumer limits")
    result = {"valid": 0, "invalid": 0, "committed": 0}
    pending = []
    last_activity = time.monotonic()
    while limit is None or result["committed"] < limit:
        msg = consumer.poll(0.2)
        if msg is not None:
            if msg.error():
                raise RuntimeError(f"Kafka consume error: {msg.error().code()}")
            last_activity = time.monotonic()
            pending.append(msg)
        reached = limit is not None and result["committed"] + len(pending) >= limit
        if pending and (len(pending) >= batch_size or reached or msg is None):
            counts = process_batch(consumer, publisher, pending, directory, qa)
            result["valid"] += counts["valid"]
            result["invalid"] += counts["invalid"]
            result["committed"] += len(pending)
            pending.clear()
        if reached or (msg is None and time.monotonic() - last_activity >= idle_seconds):
            break
    return result


def inspect_offsets(consumer: Consumer, topics: list[str]) -> list[dict]:
    """Report retained bounds, committed next offsets and lag for one group."""
    partitions = []
    for topic in topics:
        metadata = consumer.list_topics(topic, timeout=10).topics[topic]
        if metadata.error is not None:
            raise RuntimeError(f"Topic unavailable: {topic}")
        partitions.extend(TopicPartition(topic, part) for part in sorted(metadata.partitions))
    result = []
    for part in consumer.committed(partitions, timeout=10):
        if part.error is not None:
            raise RuntimeError("Could not inspect committed offsets")
        low, high = consumer.get_watermark_offsets(part, timeout=10)
        committed = part.offset if part.offset >= 0 else None
        result.append(
            {
                "topic": part.topic,
                "partition": part.partition,
                "low": low,
                "high": high,
                "committed": committed,
                "lag": high - committed
                if committed is not None and low <= committed <= high
                else None,
            }
        )
    return result
