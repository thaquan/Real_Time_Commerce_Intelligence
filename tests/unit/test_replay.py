import json
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from commerce_intelligence.acquisition.manifest import write_manifest
from commerce_intelligence.producer import replay as replay_module
from commerce_intelligence.producer.replay import replay

DAY = date(2020, 11, 1)
ANCHOR = datetime(2026, 1, 1, tzinfo=timezone.utc)


def source(root):
    folder = root / "data/raw/ga4/date=2020-11-01"
    folder.mkdir(parents=True)
    row = {
        "event_date": "20201101",
        "event_timestamp": 1604188800000000,
        "event_name": "page_view",
        "user_pseudo_id": "test-user",
        "event_params": [{"key": "ga_session_id", "value": {"int_value": 1}}],
    }
    later = {**row, "event_timestamp": row["event_timestamp"] + 2000000}
    pq.write_table(pa.Table.from_pylist([later, row, row]), folder / "events.parquet")
    write_manifest(
        folder,
        {
            "source_system": "ga4",
            "partition": "date=2020-11-01",
            "url": "local:test",
            "license": "synthetic test",
            "row_count": 3,
            "source_row_count": 3,
        },
    )


def test_replay_order_resume_and_stable_identity(tmp_path):
    source(tmp_path)
    args = (tmp_path, DAY, DAY, "test", ANCHOR, 10000, 100000)
    partial = replay(*args, limit=1)
    assert partial["emitted"] == 1 and not partial["complete"]
    output = tmp_path / "data/exports/replay/test/events.jsonl"
    with output.open("ab") as stream:
        stream.write(b"uncommitted-tail")
    final = replay(*args, resume=True)
    assert final["emitted"] == 3 and final["complete"]
    rows = [json.loads(line) for line in output.read_text().splitlines()]
    assert len({e["event_id"] for e in rows}) == 3
    assert rows[0]["event_time"] == rows[1]["event_time"]
    assert rows[1]["event_time"] < rows[2]["event_time"]
    assert rows[0]["replay_event_time"] == ANCHOR.isoformat()
    assert rows[2]["replay_event_time"] == "2026-01-01T00:00:00.000200+00:00"
    assert rows[0]["session_id"] == "test-user:1"
    assert replay(*args, resume=True) == final
    replay(tmp_path, DAY, DAY, "other", ANCHOR, 10000, 100000)
    other = tmp_path / "data/exports/replay/other/events.jsonl"
    assert [e["event_id"] for e in rows] == [
        json.loads(line)["event_id"] for line in other.read_text().splitlines()
    ]


def test_replay_rejects_corrupt_prefix_or_changed_settings(tmp_path):
    source(tmp_path)
    args = (tmp_path, DAY, DAY, "test", ANCHOR, 10000, 100000)
    replay(*args, limit=1)
    with pytest.raises(ValueError, match="settings"):
        replay(tmp_path, DAY, DAY, "test", ANCHOR, 20000, 100000, resume=True)
    output = tmp_path / "data/exports/replay/test/events.jsonl"
    data = output.read_bytes()
    output.write_bytes(b"x" + data[1:])
    with pytest.raises(ValueError, match="checksum"):
        replay(*args, resume=True)


@pytest.mark.parametrize("speed,rate", [(0, 10), (float("nan"), 10), (1, 0)])
def test_replay_invalid_pacing(tmp_path, speed, rate):
    with pytest.raises(ValueError):
        replay(tmp_path, DAY, DAY, "test", ANCHOR, speed, rate)


def test_replay_pacing_with_deterministic_clock(tmp_path, monkeypatch):
    source(tmp_path)

    class Clock:
        now = 0.0

        def monotonic(self):
            return self.now

        def sleep(self, seconds):
            self.now += seconds

    clock = Clock()
    monkeypatch.setattr(replay_module, "time", clock)
    result = replay(tmp_path, DAY, DAY, "paced", ANCHOR, speed=2, rate=4)
    assert result["complete"] and result["emitted"] == 3
    assert clock.now == pytest.approx(1.0)
    output = tmp_path / "data/exports/replay/paced/events.jsonl"
    events = [json.loads(line) for line in output.read_text().splitlines()]
    assert events[2]["replay_event_time"] == "2026-01-01T00:00:01+00:00"
