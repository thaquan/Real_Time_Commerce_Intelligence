import json

import pytest

from commerce_intelligence.acquisition.synthetic import generate
from commerce_intelligence.producer.records import event_key, json_bytes
from commerce_intelligence.streaming.kafka_consumer import (
    choose_offset,
    classify,
    write_batch,
)

ORIGIN = {"kind": "kafka", "topic": "test", "partition": 0, "offset": 10}


def test_offset_policy():
    assert choose_offset(-1001, 3, 10, "earliest") == 3
    assert choose_offset(-1001, 3, 10, "latest") == 10
    assert choose_offset(5, 3, 10, "latest") == 5
    with pytest.raises(RuntimeError, match="outside retained"):
        choose_offset(2, 3, 10, "earliest")
    with pytest.raises(RuntimeError, match="outside retained"):
        choose_offset(11, 3, 10, "earliest")


def test_consumer_validates_key_source_and_null():
    event = generate()[0]
    row, rejected = classify(json_bytes(event), event_key(event), ORIGIN, "sim")
    assert row == {"origin": ORIGIN, "event": event}
    assert rejected is None
    for raw, key, source, error in [
        (None, None, "sim", "record.null_value"),
        (b"bad", b"x", "sim", "json.invalid"),
        (json_bytes(event), b"x", "sim", "record.key_mismatch"),
        (json_bytes(event), event_key(event), "ga4", "source_system.topic_mismatch"),
    ]:
        row, rejected = classify(raw, key, ORIGIN, source)
        assert row is None and rejected.route == "invalid"
        assert json.loads(rejected.value)["errors"] == [error]


def test_immutable_journal(tmp_path):
    rows = [{"origin": ORIGIN, "event": generate()[0]}]
    write_batch(tmp_path, rows)
    write_batch(tmp_path, rows)
    files = list(tmp_path.iterdir())
    assert len(files) == 1
    assert json.loads(files[0].read_text()) == rows[0]
    files[0].write_bytes(b"corrupt")
    with pytest.raises(RuntimeError, match="checksum"):
        write_batch(tmp_path, rows)
