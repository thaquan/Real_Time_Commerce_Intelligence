"""Validate JSON events and construct deterministic Kafka records."""

import base64
import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone

from commerce_intelligence.quality.event_contract import validate_event

MAX_EVENT_BYTES = 900_000


@dataclass(frozen=True)
class Record:
    """A serialized record ready for a source-specific topic."""

    route: str
    key: bytes
    value: bytes


def json_bytes(value: object) -> bytes:
    """Encode strict JSON, rejecting non-finite numbers."""
    return json.dumps(value, ensure_ascii=True, allow_nan=False, separators=(",", ":")).encode()


def _unique_object(pairs: list[tuple]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def decode_event(raw: bytes, expected_source: str | None = None) -> tuple[dict | None, list[str]]:
    """Validate raw bytes without silently coercing malformed inputs."""
    if len(raw) > MAX_EVENT_BYTES:
        return None, ["record.too_large"]
    try:
        event = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
        json_bytes(event)
    except (ValueError, UnicodeError, RecursionError):
        return None, ["json.invalid"]
    errors = validate_event(event)
    if errors:
        return None, errors
    if expected_source is not None and event["source_system"] != expected_source:
        return None, ["source_system.topic_mismatch"]
    return event, []


def event_key(event: dict) -> bytes:
    """Partition by source and user, with session/event fallback for anonymous traffic."""
    field = next(field for field in ("user_id", "session_id", "event_id") if event[field])
    identity = json_bytes([event["source_system"], field, event[field]])
    return f"{event['source_system']}:{hashlib.sha256(identity).hexdigest()}".encode()


def invalid_record(raw: bytes, origin: dict, errors: list[str]) -> Record:
    """Keep a bounded recoverable raw prefix and stable failure identity, without logging it."""
    digest = hashlib.sha256(raw).hexdigest()
    identity = hashlib.sha256(json_bytes([origin, digest])).hexdigest()
    invalid_id = f"invalid-{identity}"
    value = {
        "schema_version": 1,
        "invalid_id": invalid_id,
        "origin": origin,
        "errors": [error[:160] for error in errors[:32]],
        "raw_sha256": digest,
        "raw_bytes": len(raw),
        "raw_base64": base64.b64encode(raw[:MAX_EVENT_BYTES]).decode("ascii"),
        "truncated": len(raw) > MAX_EVENT_BYTES,
    }
    return Record("invalid", invalid_id.encode(), json_bytes(value))


def prepare_record(raw: bytes, origin: dict, expected_source: str | None = None) -> Record:
    """Route valid events to their source; preserve invalid input in quarantine."""
    event, errors = decode_event(raw, expected_source)
    if event is None:
        return invalid_record(raw, origin, errors)
    # This clock records submission to Kafka, not the original or replayed event time.
    event["ingest_time"] = datetime.now(timezone.utc).isoformat()
    value = json_bytes(event)
    if len(value) > MAX_EVENT_BYTES:
        return invalid_record(raw, origin, ["record.too_large"])
    return Record(event["source_system"], event_key(event), value)
