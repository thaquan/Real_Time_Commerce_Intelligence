import base64
import json
import os
import time
import uuid
from collections import Counter
from pathlib import Path

import pytest
from confluent_kafka import Producer, TopicPartition

from commerce_intelligence.producer.publisher import KafkaPublisher
from commerce_intelligence.producer.records import event_key, json_bytes, prepare_record
from commerce_intelligence.producer.topics import bootstrap_servers, ensure_topics, topic_names
from commerce_intelligence.simulator.scenarios import fixtures
from commerce_intelligence.streaming.kafka_consumer import (
    consume,
    inspect_offsets,
    open_consumer,
    subscribe,
)

ROOT = Path(__file__).resolve().parents[2]
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.getenv("COMMERCE_TEST_KAFKA") != "1", reason="local Kafka opt-in"),
]


def _ready(consumer, topic, start):
    subscribe(consumer, [topic], start)
    deadline = time.monotonic() + 20
    while not consumer.assignment() and time.monotonic() < deadline:
        assert consumer.poll(0.2) is None
    assert len(consumer.assignment()) == 3


def test_real_consumer_quarantine_and_resume(tmp_path):
    servers = bootstrap_servers(ROOT)
    ensure_topics(ROOT, servers, True)
    topics = topic_names(True)
    group = f"qa-consumer-{uuid.uuid4()}"
    client = open_consumer(servers, group, True)
    dlq = open_consumer(servers, f"qa-dlq-{uuid.uuid4()}", True)
    try:
        _ready(client, topics["sim"], "latest")
        starts = [
            TopicPartition(
                topics["invalid"],
                part,
                dlq.get_watermark_offsets(TopicPartition(topics["invalid"], part), timeout=10)[1],
            )
            for part in range(3)
        ]
        dlq.assign(starts)
        cases = fixtures()
        valid = [case["event"] for case in cases if case["case"] != "malformed"]
        producer = KafkaPublisher(servers, True)
        for event in valid:
            producer.send(prepare_record(json_bytes(event), {"kind": "test"}))
        assert producer.finish()["delivered"] == 5
        # Bypass the validated producer to exercise defense at the consumer boundary.
        raw = Producer({"bootstrap.servers": servers, "acks": "all"})
        bad = b"not-json"
        raw.produce(topics["sim"], key=b"bad", value=bad)
        wrong = {**valid[0], "source_system": "ga4"}
        raw.produce(topics["sim"], key=event_key(wrong), value=json_bytes(wrong))
        assert raw.flush(10) == 0
        result = consume(
            client,
            KafkaPublisher(servers, True),
            tmp_path,
            limit=7,
            idle_seconds=15,
            batch_size=3,
            qa=True,
        )
        assert result == {"valid": 5, "invalid": 2, "committed": 7}
        journal = [
            json.loads(line)
            for path in tmp_path.glob("batch-*.jsonl")
            for line in path.read_text().splitlines()
        ]
        assert Counter(row["event"]["event_id"] for row in journal) == Counter(
            e["event_id"] for e in valid
        )
        assert len({(r["origin"]["partition"], r["origin"]["offset"]) for r in journal}) == 5
        invalid = []
        deadline = time.monotonic() + 20
        while len(invalid) < 2 and time.monotonic() < deadline:
            message = dlq.poll(0.5)
            if message is not None:
                assert message.error() is None
                invalid.append(json.loads(message.value()))
        assert len(invalid) == 2
        assert {tuple(row["errors"]) for row in invalid} == {
            ("json.invalid",),
            ("source_system.topic_mismatch",),
        }
        assert bad in [base64.b64decode(row["raw_base64"]) for row in invalid]
        assert all(row["origin"]["topic"] == topics["sim"] for row in invalid)
        offsets = inspect_offsets(client, [topics["sim"]])
        assert all(row["lag"] in (0, None) for row in offsets)
        # Restart the same group; its committed positions must override the initial policy.
        client.close()
        client = open_consumer(servers, group, True)
        _ready(client, topics["sim"], "latest")
        # A new record after the restart must be the only new journaled record.
        fresh = {**valid[0], "event_id": f"resume-{uuid.uuid4()}"}
        producer = KafkaPublisher(servers, True)
        producer.send(prepare_record(json_bytes(fresh), {"kind": "test"}))
        producer.finish()
        assert (
            consume(client, KafkaPublisher(servers, True), tmp_path, limit=1, qa=True)["committed"]
            == 1
        )
        journal = [
            json.loads(line)
            for path in tmp_path.glob("batch-*.jsonl")
            for line in path.read_text().splitlines()
        ]
        assert len(journal) == 6 and fresh["event_id"] in [r["event"]["event_id"] for r in journal]
    finally:
        client.close()
        dlq.close()
