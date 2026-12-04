from datetime import date
from decimal import Decimal

import pytest

from commerce_intelligence.acquisition.profile import profile
from commerce_intelligence.acquisition.synthetic import acquire, generate
from commerce_intelligence.quality.event_contract import validate_event


def test_seeded_events_are_valid_and_reproducible():
    first = generate(42)
    assert first == generate(42)
    assert first != generate(43)
    assert len(first) == 8
    assert len({event["event_id"] for event in first}) == 8
    assert all(not validate_event(event) for event in first)
    assert all(event["source_system"] == "sim" for event in first)
    assert all(event["event_time"].endswith("+00:00") for event in first)


def test_real_parquet_round_trip_and_resume(tmp_path):
    day = date(2026, 12, 3)
    first = acquire(tmp_path, day)
    assert acquire(tmp_path, day) == first
    result = profile(tmp_path / "data/curated/sim/date=2026-12-03")
    assert result["row_count"] == result["unique_keys"] == 8
    assert result["duplicate_rows"] == 0
    assert result["currencies"] == ["USD"]
    assert result["purchase_value"] == Decimal("11.00")
    with pytest.raises(ValueError, match="seed"):
        acquire(tmp_path, day, seed=43)
