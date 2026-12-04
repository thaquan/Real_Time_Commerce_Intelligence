"""Measured local QA broker load with independent delivery and lag reconciliation."""

import json
import math
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

from confluent_kafka import TopicPartition

from commerce_intelligence.producer.publisher import KafkaPublisher, publish_lines
from commerce_intelligence.producer.records import json_bytes
from commerce_intelligence.producer.topics import topic_names
from commerce_intelligence.simulator.generator import generate
from commerce_intelligence.streaming.kafka_consumer import (
    commit_offsets,
    consume,
    inspect_offsets,
    open_consumer,
)


def _lag(client, topic: str) -> int:
    values = inspect_offsets(client, [topic])
    if not values or any(row["lag"] is None for row in values):
        raise RuntimeError("Benchmark group lag is not observable")
    return sum(row["lag"] for row in values)


def _monitor(servers: str, group: str, topic: str, stop: Event) -> list[int]:
    client = open_consumer(servers, group, True)
    try:
        samples = []
        while not stop.is_set():
            samples.append(_lag(client, topic))
            stop.wait(0.5)
        samples.append(_lag(client, topic))
        return samples
    finally:
        client.close()


def _consume(client, servers: str, directory: Path, count: int) -> dict:
    try:
        started = time.monotonic()
        result = consume(
            client,
            KafkaPublisher(servers, True),
            directory,
            limit=count,
            idle_seconds=20,
            batch_size=100,
            qa=True,
        )
        result["elapsed_seconds"] = time.monotonic() - started
        return result
    finally:
        client.close()


def run_benchmark(servers: str, output: Path, rate: int, seconds: int) -> dict:
    """Measure a fixed synthetic workload on an isolated QA consumer group."""
    if rate not in (10, 100, 500) or not 1 <= seconds <= 60:
        raise ValueError("Use a target of 10, 100 or 500 events/s for 1-60 seconds")
    count = rate * seconds
    events = generate(seed=rate, session_count=math.ceil(count / 6) + 8).events[:count]
    if len(events) != count:
        raise RuntimeError("Insufficient generated events")
    expected = Counter(event["event_id"] for event in events)
    if len(expected) != count:
        raise RuntimeError("Benchmark event IDs must be unique")
    group = f"qa-benchmark-{rate}-{uuid.uuid4().hex}"
    directory = output / group
    directory.mkdir(parents=True, exist_ok=False)
    topic = topic_names(True)["sim"]
    client = open_consumer(servers, group, True)
    try:
        metadata = client.list_topics(topic, timeout=10).topics[topic]
        if metadata.error is not None:
            raise RuntimeError("QA topic unavailable")
        partitions = []
        starts = {}
        for part in sorted(metadata.partitions):
            tp = TopicPartition(topic, part)
            _, high = client.get_watermark_offsets(tp, timeout=10)
            partitions.append(TopicPartition(topic, part, high))
            starts[(topic, part)] = high
        client.assign(partitions)
        # A fresh benchmark group starts at the retained high watermarks.
        commit_offsets(client, starts)
    except BaseException:
        client.close()
        raise

    stop = Event()
    with ThreadPoolExecutor(max_workers=2) as pool:
        consumed = pool.submit(_consume, client, servers, directory, count)
        monitored = pool.submit(_monitor, servers, group, topic, stop)
        try:
            published = publish_lines(
                KafkaPublisher(servers, True),
                (json_bytes(event) for event in events),
                "synthetic-benchmark.jsonl",
                expected_source="sim",
                rate=rate,
            )
            received = consumed.result()
        finally:
            stop.set()
        samples = monitored.result()

    journal = [
        json.loads(line)
        for path in directory.glob("batch-*.jsonl")
        for line in path.read_text(encoding="utf-8").splitlines()
    ]
    observed = Counter(row["event"]["event_id"] for row in journal)
    coordinates = {
        (row["origin"]["topic"], row["origin"]["partition"], row["origin"]["offset"])
        for row in journal
    }
    verifier = open_consumer(servers, group, True)
    try:
        offsets = inspect_offsets(verifier, [topic])
    finally:
        verifier.close()
    final_lag = sum(row["lag"] for row in offsets if row["lag"] is not None)
    offset_count = sum(
        row["committed"] - starts[(row["topic"], row["partition"])]
        for row in offsets
        if row["committed"] is not None
    )
    reconciled = (
        published["submitted"] == published["delivered"] == count
        and received["valid"] == received["committed"] == count
        and received["invalid"] == 0
        and observed == expected
        and len(coordinates) == count
        and offset_count == count
        and all(row["lag"] == 0 for row in offsets)
    )
    achieved = published["events_per_second"]
    return {
        "group": group,
        "target_events_per_second": rate,
        "seconds_requested": seconds,
        "expected": count,
        "acknowledged": published["delivered"],
        "consumer_committed": received["committed"],
        "unique_journal_ids": len(observed),
        "invalid": received["invalid"],
        "producer_seconds": round(published["elapsed_seconds"], 3),
        "producer_events_per_second": round(achieved, 2),
        "consumer_seconds": round(received["elapsed_seconds"], 3),
        "sampled_peak_lag": max(samples),
        "lag_samples": len(samples),
        "final_lag": final_lag,
        "reconciled": reconciled,
        "within_target": 0.90 * rate <= achieved <= 1.05 * rate,
    }
