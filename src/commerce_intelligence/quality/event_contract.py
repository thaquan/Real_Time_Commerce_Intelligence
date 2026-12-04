"""Validate the v1 envelope before publishing. Payload rules are event-specific."""

from datetime import datetime, timedelta
from typing import Any

FIELDS = frozenset(
    {
        "source_system",
        "schema_version",
        "event_id",
        "event_type",
        "event_time",
        "replay_event_time",
        "ingest_time",
        "user_id",
        "session_id",
        "payload",
        "run_id",
    }
)
REQUIRED_STRINGS = ("event_id", "event_type", "run_id")
TIME_FIELDS = ("event_time", "replay_event_time", "ingest_time")


def validate_event(event: Any) -> list[str]:
    """Return stable error codes. Do not mutate or coerce the original record."""
    if not isinstance(event, dict):
        return ["envelope.not_object"]
    errors: list[str] = []
    errors.extend(f"missing.{key}" for key in sorted(FIELDS - event.keys()))
    errors.extend(f"unknown.{key}" for key in sorted(event.keys() - FIELDS, key=str))
    if event.get("source_system") not in ("ga4", "sim"):
        errors.append("source_system.invalid")
    if type(event.get("schema_version")) is not int or event["schema_version"] != 1:
        errors.append("schema_version.invalid")
    for field in REQUIRED_STRINGS:
        value = event.get(field)
        if not isinstance(value, str) or not value.strip():
            errors.append(f"{field}.invalid")
    for field in ("user_id", "session_id"):
        value = event.get(field)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            errors.append(f"{field}.invalid")
    for field in TIME_FIELDS:
        value = event.get(field)
        try:
            if not isinstance(value, str) or "T" not in value:
                raise ValueError("timestamp required")
            dt = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
            if dt.utcoffset() != timedelta(0):
                raise ValueError("UTC required")
        except (ValueError, TypeError, OverflowError):
            errors.append(f"{field}.invalid_utc")
    if not isinstance(event.get("payload"), dict):
        errors.append("payload.invalid")
    return errors
