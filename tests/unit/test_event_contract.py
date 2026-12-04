import copy

import pytest

from commerce_intelligence.quality.event_contract import validate_event


@pytest.fixture
def valid():
    return {
        "source_system": "ga4",
        "schema_version": 1,
        "event_id": "test-event-001",
        "event_type": "view_item",
        "event_time": "2020-11-01T00:00:00Z",
        "replay_event_time": "2026-12-02T00:00:00+00:00",
        "ingest_time": "2026-12-02T00:00:01Z",
        "user_id": "pseudonymous-001",
        "session_id": "session-001",
        "payload": {"items": []},
        "run_id": "fixture",
    }


def test_valid_event_preserves_input(valid):
    original = copy.deepcopy(valid)
    assert validate_event(valid) == []
    assert valid == original


def test_nullable_ids(valid):
    valid["user_id"] = None
    valid["session_id"] = None
    assert validate_event(valid) == []


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("source_system", "uci", "source_system.invalid"),
        ("schema_version", True, "schema_version.invalid"),
        ("schema_version", 2, "schema_version.invalid"),
        ("event_id", "", "event_id.invalid"),
        ("event_type", "  ", "event_type.invalid"),
        ("user_id", 1, "user_id.invalid"),
        ("session_id", [], "session_id.invalid"),
        ("payload", [], "payload.invalid"),
        ("event_time", "2026-12-02", "event_time.invalid_utc"),
        ("event_time", "2026-12-02T01:00:00+07:00", "event_time.invalid_utc"),
        ("replay_event_time", None, "replay_event_time.invalid_utc"),
        ("ingest_time", "not a date", "ingest_time.invalid_utc"),
        ("run_id", None, "run_id.invalid"),
    ],
)
def test_invalid_fields(valid, field, value, expected):
    valid[field] = value
    assert expected in validate_event(valid)


def test_missing_and_unknown(valid):
    del valid["session_id"]
    valid["unexpected"] = "value"
    assert "missing.session_id" in validate_event(valid)
    assert "unknown.unexpected" in validate_event(valid)


def test_wrong_envelope():
    assert validate_event([]) == ["envelope.not_object"]
