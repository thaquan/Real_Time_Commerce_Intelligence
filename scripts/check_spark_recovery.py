"""Inject real Spark query failures around the synchronous serving sink."""

import argparse
import json
import uuid
from pathlib import Path

from pyspark.errors import StreamingQueryException

from commerce_intelligence.serving.clickhouse_http import ClickHouse
from commerce_intelligence.streaming.spark_clickhouse import stream_to_clickhouse
from commerce_intelligence.streaming.spark_ingest import session
from commerce_intelligence.streaming.spark_state import read_landing

ROOT = Path(__file__).resolve().parents[1]


def snapshot(client: ClickHouse) -> dict:
    """Read canonical IDs, event counts and source-separated cashflow."""
    return {
        "ids": client.rows(
            "SELECT source_system,event_id FROM fact_events_canonical ORDER BY source_system,event_id"
        ),
        "counts": client.rows(
            "SELECT source_system,event_type,window_minutes,window_start,event_count FROM event_counts ORDER BY source_system,event_type,window_minutes,window_start"
        ),
        "money": client.rows(
            "SELECT run_id,currency,paid,refunded,net FROM sim_cashflow ORDER BY run_id,currency"
        ),
    }


def main() -> None:
    """Verify retry before/after insert, restart and intentional replay."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=False)
    spark = session("commerce-recovery-qa")
    try:
        valid = read_landing(spark, args.input, False).filter("route = 'valid'")
        expected = sorted(
            [
                {"source_system": r.source_system, "event_id": r.event_id}
                for r in valid.select("source_system", "event_id").distinct().collect()
            ],
            key=lambda r: (r["source_system"], r["event_id"]),
        )
        assert len(expected) == 480
        results = {}
        baseline = None
        for phase in ("before", "after"):
            directory = args.root / phase
            checkpoint = directory / "checkpoint"
            database = "qa_stream_" + uuid.uuid4().hex[:16]
            client = ClickHouse.from_env(database)
            client.initialize(ROOT / "sql/clickhouse")

            def run(failure=None, cp=checkpoint, sink=client):
                return stream_to_clickhouse(
                    read_landing(spark, args.input), sink, str(cp), fail_at=failure
                )

            try:
                run(phase)
            except StreamingQueryException as exc:
                assert f"QA failure {phase} sink insert" in str(exc), "Unexpected query failure"
            else:
                raise AssertionError("Expected Spark query to fail")
            assert not (checkpoint / "commits" / "0").exists()
            failed_ids = snapshot(client)["ids"]
            assert failed_ids == ([] if phase == "before" else expected)
            progress = run()
            assert (checkpoint / "commits" / "0").is_file()
            recovered = snapshot(client)
            assert recovered["ids"] == expected
            if baseline is None:
                baseline = recovered
            else:
                assert recovered == baseline
            idle = run()
            assert snapshot(client) == baseline
            assert sum(p["input_rows"] for p in idle) == 0
            replay = run(cp=directory / "new-checkpoint")
            assert snapshot(client) == baseline
            results[phase] = {
                "failed_batch_not_committed": True,
                "visible_ids_at_failure": len(failed_ids),
                "recovered_ids": len(recovered["ids"]),
                "retry_input_rows": sum(p["input_rows"] for p in progress),
                "restart_input_rows": sum(p["input_rows"] for p in idle),
                "replay_input_rows": sum(p["input_rows"] for p in replay),
                "canonical_metrics_equal": True,
            }
        (args.root / "result.json").write_text(json.dumps(results), encoding="utf-8")
        print("SPARK_RECOVERY_QA_PASS", json.dumps(results), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
