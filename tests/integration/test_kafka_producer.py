import json
import os
import time
import uuid
from collections import Counter
from pathlib import Path

import pytest
from confluent_kafka import Consumer, TopicPartition

from commerce_intelligence.acquisition.synthetic import generate
from commerce_intelligence.producer.publisher import KafkaPublisher, publish_lines
from commerce_intelligence.producer.records import event_key, json_bytes
from commerce_intelligence.producer.topics import bootstrap_servers, ensure_topics, topic_names

ROOT = Path(__file__).resolve().parents[2]
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.getenv("COMMERCE_TEST_KAFKA") != "1", reason="local Kafka opt-in"),
]


def test_real_producer_delivery_and_source_routing():
    servers = bootstrap_servers(ROOT)
    specs = ensure_topics(ROOT, servers, True)
    topics = topic_names(True)
    consumer = Consumer(
        {
            "bootstrap.servers": servers,
            "group.id": f"qa-read-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )
    try:
        starts = [
            TopicPartition(
                topic,
                partition,
                consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)[1],
            )
            for topic, spec in specs.items()
            for partition in range(spec["partitions"])
        ]
        consumer.assign(starts)
        events = generate()
        # A synthetic GA4-shaped fixture tests routing, not historical source acquisition.
        ga4_fixture = {**events[0], "source_system": "ga4", "event_id": "qa-ga4-fixture"}
        lines = [json_bytes(event) for event in events] + [json_bytes(ga4_fixture), b"bad json"]
        result = publish_lines(KafkaPublisher(servers, True), lines, "qa.jsonl")
        assert result["submitted"] == result["delivered"] == len(lines)
        assert result["topics"] == {
            topics["sim"]: len(events),
            topics["ga4"]: 1,
            topics["invalid"]: 1,
        }
        messages = []
        deadline = time.monotonic() + 25
        while len(messages) < len(lines) and time.monotonic() < deadline:
            msg = consumer.poll(0.5)
            if msg is not None:
                assert msg.error() is None
                messages.append(msg)
        assert Counter(m.topic() for m in messages) == result["topics"]
        actual = [m for m in messages if m.topic() == topics["sim"]]
        assert Counter(json.loads(m.value())["event_id"] for m in actual) == Counter(
            e["event_id"] for e in events
        )
        assert all(m.key() == event_key(json.loads(m.value())) for m in actual)
        by_key = {}
        for msg in actual:
            by_key.setdefault(msg.key(), set()).add(msg.partition())
        assert all(len(partitions) == 1 for partitions in by_key.values())
        invalid = next(json.loads(m.value()) for m in messages if m.topic() == topics["invalid"])
        assert invalid["errors"] == ["json.invalid"]
    finally:
        consumer.close()
