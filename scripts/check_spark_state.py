"""Exercise real Spark state with deterministic, separately arriving file batches."""

import argparse
import json
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from commerce_intelligence.streaming.spark_ingest import session
from commerce_intelligence.streaming.spark_state import (
    LANDING,
    WINDOW_MINUTES,
    audit_backfill,
    deduplicate,
    read_landing,
    scope,
    window_counts,
    write_available,
)

BASE = datetime(2026, 1, 1, 10, tzinfo=timezone.utc)
RUN = "qa-state-fixture"


def record(
    event_id: str,
    minute: int,
    offset: int,
    kind: str = "view_item",
    source: str = "sim",
    run_id: str = RUN,
) -> dict:
    """Construct a labeled classified record for the deterministic state test."""
    clock = (BASE + timedelta(minutes=minute)).isoformat(timespec="microseconds")
    return {
        "topic": f"commerce.qa.{source}.events.v1",
        "partition": 0,
        "offset": offset,
        "kafka_timestamp": clock,
        "route": "valid",
        "errors": [],
        "source_system": source,
        "schema_version": 1,
        "event_id": event_id,
        "event_type": kind,
        "event_time": clock,
        "replay_event_time": clock,
        "ingest_time": clock,
        "run_id": run_id,
        "payload_json": "{}",
    }


def write_fixture(path: Path, rows: list[dict]) -> None:
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


def oracle(rows: list[dict], minutes: int, finalized_at: datetime | None) -> Counter:
    """Independent Python aggregation by UTC epoch-aligned tumbling windows."""
    result = Counter()
    for row in rows:
        stamp = int(datetime.fromisoformat(row["replay_event_time"]).timestamp())
        start = stamp // (minutes * 60) * (minutes * 60)
        end = start + minutes * 60
        if finalized_at is None or end <= finalized_at.timestamp():
            result[(start, row["event_type"])] += 1
    return result


def actual(frame) -> Counter:
    return Counter(
        {
            (
                int(row.window_start.replace(tzinfo=timezone.utc).timestamp()),
                row.event_type,
            ): row.event_count
            for row in frame.collect()
        }
    )


def main() -> None:
    """Prove bounded dedup, late drop, source isolation, windows and offline backfill."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=False)
    incoming = args.root / "incoming"
    incoming.mkdir()
    first = [
        record("e1", 0, 0),
        record("e2", 2, 1, "purchase"),
        record("e2", 2, 2, "purchase"),
        record("e3", 20, 3),
        record("other-source", 180, 4, source="ga4"),
        record("other-run", 180, 5, run_id="other-run"),
    ]
    second = [
        record("late", 1, 6),
        record("e5", 19, 7, "purchase"),
        record("e6", 40, 8),
        record("e2", 2, 9, "purchase"),
    ]
    write_fixture(incoming / "first.json", first)
    spark = session("commerce-state-qa")
    try:
        silver_path = str(args.root / "silver")
        checkpoint = str(args.root / "dedup-checkpoint")

        def run_dedup():
            source = scope(read_landing(spark, str(incoming)), "sim", RUN)
            return write_available(deduplicate(source), silver_path, checkpoint)

        first_progress = run_dedup()
        first_ids = {
            row.event_id for row in spark.read.parquet(silver_path).select("event_id").collect()
        }
        assert first_ids == {"e1", "e2", "e3"}, first_ids
        write_fixture(incoming / "second.json", second)
        second_progress = run_dedup()
        silver = spark.read.parquet(silver_path)
        ids = [row.event_id for row in silver.select("event_id").collect()]
        assert Counter(ids) == Counter(["e1", "e2", "e3", "e5", "e6"]), ids
        rows = [first[0], first[1], first[3], second[1], second[2]]
        final_watermark = BASE + timedelta(minutes=30)
        window_totals = {}
        for minutes in WINDOW_MINUTES:
            source = scope(spark.readStream.schema(LANDING).parquet(silver_path), "sim", RUN)
            output = str(args.root / f"windows-{minutes}")
            progress = write_available(
                window_counts(source, minutes),
                output,
                str(args.root / f"window-{minutes}-checkpoint"),
            )
            result = actual(spark.read.parquet(output))
            expected = oracle(rows, minutes, final_watermark)
            assert result == expected, (minutes, result, expected, progress)
            window_totals[str(minutes)] = sum(result.values())
        archive = scope(read_landing(spark, str(incoming), False), "sim", RUN)
        missing, backfill = audit_backfill(archive, silver)
        assert [row.event_id for row in missing.select("event_id").collect()] == ["late"]
        assert backfill.count() == 6
        for minutes in WINDOW_MINUTES:
            assert actual(window_counts(backfill, minutes, None)) == oracle(
                rows + [second[0]], minutes, None
            )
        metrics = {
            "online_ids": sorted(ids),
            "late_audit": 1,
            "backfill_ids": 6,
            "finalized_window_event_counts": window_totals,
            "first_progress": first_progress,
            "second_progress": second_progress,
        }
        (args.root / "result.json").write_text(json.dumps(metrics), encoding="utf-8")
        print(
            "SPARK_STATE_QA_PASS",
            json.dumps(
                {
                    "online": len(ids),
                    "late_audit": 1,
                    "backfill": 6,
                    "window_event_counts": window_totals,
                }
            ),
            flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
