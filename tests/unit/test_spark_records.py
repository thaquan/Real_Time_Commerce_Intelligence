import json
from datetime import timezone

import pytest

from commerce_intelligence.producer.records import event_key, json_bytes
from commerce_intelligence.simulator.generator import generate
from commerce_intelligence.streaming.spark_records import classify_record

TOPIC = "commerce.qa.sim.events.v1"


def test_valid_classification_preserves_clocks_and_payload():
    event = generate(seed=5, session_count=8).events[0]
    row = classify_record(TOPIC, event_key(event), json_bytes(event))
    assert row["route"] == "valid"
    assert row["event_id"] == event["event_id"]
    assert row["event_time"].tzinfo == timezone.utc
    assert row["replay_event_time"].isoformat() == event["replay_event_time"]
    assert json.loads(row["payload_json"]) == event["payload"]


@pytest.mark.parametrize(
    ("topic", "key", "value", "error"),
    [
        ("unknown", b"k", b"{}", "topic.unknown"),
        (TOPIC, b"k", None, "record.null_value"),
        (TOPIC, b"k", b"bad json", "json.invalid"),
        (TOPIC, b"k", b'{"a":1,"a":2}', "json.invalid"),
    ],
)
def test_invalid_classification(topic, key, value, error):
    assert classify_record(topic, key, value) == {"route": "invalid", "errors": [error]}


def test_wrong_source_and_key():
    event = generate(seed=5, session_count=8).events[0]
    assert classify_record(TOPIC, b"wrong", json_bytes(event))["errors"] == ["record.key_mismatch"]
    assert classify_record("commerce.qa.ga4.events.v1", event_key(event), json_bytes(event))[
        "errors"
    ] == ["source_system.topic_mismatch"]
