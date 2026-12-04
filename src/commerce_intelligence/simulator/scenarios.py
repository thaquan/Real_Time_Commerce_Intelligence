"""Labeled abnormal input fixtures for later pipeline testing."""

from copy import deepcopy

from commerce_intelligence.simulator.generator import generate


def fixtures() -> list[dict]:
    """Return valid, duplicate, out-of-order, late and malformed arrivals."""
    base = generate(seed=42, session_count=8).events
    early, later = deepcopy(base[0]), deepcopy(base[-1])
    malformed = deepcopy(later)
    malformed["event_id"] += "-malformed"
    malformed["event_time"] = "invalid-time"
    late = deepcopy(base[1])
    late["event_id"] += "-late"
    late["ingest_time"] = later["event_time"]
    return [
        {"case": "normal", "event": early},
        {"case": "duplicate", "event": deepcopy(early)},
        {"case": "normal_later", "event": later},
        {"case": "out_of_order", "event": deepcopy(base[2])},
        {"case": "late", "event": late},
        {"case": "malformed", "event": malformed},
    ]
