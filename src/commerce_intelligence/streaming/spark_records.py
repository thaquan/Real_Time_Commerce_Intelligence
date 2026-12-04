"""Pure validation adapter shared by Spark executors and unit tests."""

from datetime import datetime

from commerce_intelligence.producer.records import decode_event, event_key, json_bytes

TOPIC_SOURCES = {
    f"commerce{prefix}.{source}.events.v1": source
    for prefix in ("", ".qa")
    for source in ("sim", "ga4")
}


def classify_record(topic: str, key: bytes | None, value: bytes | None) -> dict:
    """Preserve a canonical envelope or return stable rejection reasons."""
    source = TOPIC_SOURCES.get(topic)
    if source is None:
        return {"route": "invalid", "errors": ["topic.unknown"]}
    if value is None:
        return {"route": "invalid", "errors": ["record.null_value"]}
    event, errors = decode_event(bytes(value), source)
    if event is None:
        return {"route": "invalid", "errors": errors}
    if key is None or bytes(key) != event_key(event):
        return {"route": "invalid", "errors": ["record.key_mismatch"]}
    return {
        "route": "valid",
        "errors": [],
        "source_system": event["source_system"],
        "schema_version": event["schema_version"],
        "event_id": event["event_id"],
        "event_type": event["event_type"],
        "event_time": datetime.fromisoformat(event["event_time"].replace("Z", "+00:00")),
        "replay_event_time": datetime.fromisoformat(
            event["replay_event_time"].replace("Z", "+00:00")
        ),
        "ingest_time": datetime.fromisoformat(event["ingest_time"].replace("Z", "+00:00")),
        "user_id": event["user_id"],
        "session_id": event["session_id"],
        "run_id": event["run_id"],
        "payload_json": json_bytes(event["payload"]).decode("ascii"),
    }
