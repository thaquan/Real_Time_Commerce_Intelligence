import base64
import hashlib
import json

import pytest

from commerce_intelligence.acquisition.synthetic import generate
from commerce_intelligence.producer.records import (
    MAX_EVENT_BYTES,
    decode_event,
    event_key,
    json_bytes,
    prepare_record,
)

ORIGIN = {"kind": "file", "name": "fixture.jsonl", "line": 1}


def test_valid_event_keeps_source_id_and_clocks():
    event = generate()[0]
    record = prepare_record(json_bytes(event), ORIGIN)
    assert record.route == "sim"
    decoded = json.loads(record.value)
    assert decoded["event_id"] == event["event_id"]
    assert decoded["event_time"] == event["event_time"]
    assert decoded["replay_event_time"] == event["replay_event_time"]
    assert decoded["payload"] == event["payload"]
    assert not decode_event(record.value)[1]


def test_key_source_namespace_and_anonymous_fallback():
    event = generate()[0]
    assert event_key(event) == event_key({**event, "event_id": "other"})
    assert event_key(event) != event_key({**event, "source_system": "ga4"})
    anonymous = {**event, "user_id": None, "session_id": None}
    assert event_key(anonymous) != event_key({**anonymous, "event_id": "other"})


@pytest.mark.parametrize("raw", [b"not json", b'{"x":NaN}', b'{"a":1,"a":2}', b"[]", b"\xff"])
def test_invalid_json_is_quarantined(raw):
    record = prepare_record(raw, ORIGIN)
    assert record.route == "invalid"
    payload = json.loads(record.value)
    assert payload["errors"]
    assert base64.b64decode(payload["raw_base64"]) == raw
    assert payload["raw_sha256"] == hashlib.sha256(raw).hexdigest()
    assert record == prepare_record(raw, ORIGIN)


def test_source_mismatch_and_oversize():
    raw = json_bytes(generate()[0])
    result = prepare_record(raw, ORIGIN, "ga4")
    assert json.loads(result.value)["errors"] == ["source_system.topic_mismatch"]
    raw = b"x" * (MAX_EVENT_BYTES + 1)
    result = json.loads(prepare_record(raw, ORIGIN).value)
    assert result["truncated"] and result["raw_bytes"] == MAX_EVENT_BYTES + 1
    assert len(base64.b64decode(result["raw_base64"])) == MAX_EVENT_BYTES
