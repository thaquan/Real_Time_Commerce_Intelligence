"""Reconcile actual Kafka landing and deterministic ledger against ClickHouse."""

import argparse
import json
import uuid
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from commerce_intelligence.producer.records import event_key, json_bytes
from commerce_intelligence.serving.clickhouse_http import ClickHouse
from commerce_intelligence.simulator.generator import generate
from commerce_intelligence.streaming.spark_clickhouse import stream_to_clickhouse
from commerce_intelligence.streaming.spark_ingest import session
from commerce_intelligence.streaming.spark_records import classify_record
from commerce_intelligence.streaming.spark_state import read_landing

ROOT = Path(__file__).resolve().parents[1]


def write_sim_fixture(directory: Path, events: list[dict]) -> None:
    """Produce explicitly synthetic classified arrivals for the ledger oracle."""
    directory.mkdir(parents=True, exist_ok=False)
    topic = "commerce.qa.sim.events.v1"
    with (directory / "ledger.json").open("w", encoding="utf-8") as stream:
        for index, event in enumerate(events):
            row = classify_record(topic, event_key(event), json_bytes(event))
            assert row["route"] == "valid"
            row.update(
                {
                    "topic": topic,
                    "partition": 0,
                    "offset": index,
                    "kafka_timestamp": row["ingest_time"],
                }
            )
            stream.write(
                json.dumps(row, default=lambda x: x.isoformat(timespec="microseconds")) + "\n"
            )


def canonical_counts(client: ClickHouse) -> Counter:
    """Obtain source-separated logical event counts."""
    return Counter(
        {
            row["source_system"]: int(row["n"])
            for row in client.rows(
                "SELECT source_system, count() AS n FROM fact_events_canonical GROUP BY source_system"
            )
        }
    )


def cashflow(client: ClickHouse) -> list[dict]:
    """Read exact source-scoped synthetic cashflow."""
    return client.rows("SELECT run_id,currency,paid,refunded,net FROM sim_cashflow ORDER BY run_id")


def micros(value: datetime) -> int:
    """Compute UTC epoch microseconds independently of ClickHouse."""
    delta = value.replace(tzinfo=timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return delta.days * 86400000000 + delta.seconds * 1000000 + delta.microseconds


def main() -> None:
    """Verify real ClickHouse writes, exact IDs, clocks, ledger and replay."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=False)
    database = "qa_stream_" + uuid.uuid4().hex[:16]
    client = ClickHouse.from_env(database)
    client.initialize(ROOT / "sql/clickhouse")
    run = generate(42, 80)
    fixture = args.root / "ledger"
    write_sim_fixture(fixture, run.events)
    spark = session("commerce-clickhouse-qa")
    try:
        expected = read_landing(spark, args.input, False).filter("route = 'valid'")
        rows = expected.select(
            "source_system", "event_id", "event_time", "replay_event_time", "ingest_time"
        ).collect()
        actual_ids = {(r.source_system, r.event_id) for r in rows}
        assert len(actual_ids) == 24
        assert not (actual_ids & {("sim", e["event_id"]) for e in run.events})
        stream_to_clickhouse(
            read_landing(spark, args.input), client, str(args.root / "kafka-checkpoint")
        )
        stream_to_clickhouse(
            read_landing(spark, str(fixture)), client, str(args.root / "ledger-checkpoint")
        )
        expected_ids = actual_ids | {("sim", e["event_id"]) for e in run.events}
        ids = {
            (r["source_system"], r["event_id"])
            for r in client.rows("SELECT source_system, event_id FROM fact_events_canonical")
        }
        assert ids == expected_ids
        expected_counts = Counter(source for source, _ in expected_ids)
        assert canonical_counts(client) == expected_counts
        ledger = cashflow(client)
        actual = next(r for r in ledger if r["run_id"] == run.run_id)
        paid = sum(row[3] for row in run.rows["payments"] if row[-1] == "succeeded")
        refunded = sum(row[3] for row in run.rows["refunds"])
        assert actual["currency"] == "USD"
        assert tuple(Decimal(str(actual[key])) for key in ("paid", "refunded", "net")) == (
            paid,
            refunded,
            paid - refunded,
        )
        windows = client.rows(
            "SELECT window_minutes, sum(event_count) AS n FROM event_counts GROUP BY window_minutes"
        )
        assert {int(r["window_minutes"]): int(r["n"]) for r in windows} == {
            m: len(ids) for m in (1, 5, 15)
        }
        observed = {
            (r["source_system"], r["event_id"]): r
            for r in client.rows(
                "SELECT source_system,event_id,toUnixTimestamp64Micro(event_time) AS original,"
                "toUnixTimestamp64Micro(replay_event_time) AS replay,"
                "toUnixTimestamp64Micro(ingest_time) AS ingest FROM fact_events_canonical"
            )
        }
        for row in rows:
            clocks = observed[(row.source_system, row.event_id)]
            assert tuple(int(clocks[k]) for k in ("original", "replay", "ingest")) == (
                micros(row.event_time),
                micros(row.replay_event_time),
                micros(row.ingest_time),
            )
        stream_to_clickhouse(
            read_landing(spark, str(fixture)), client, str(args.root / "replay-checkpoint")
        )
        assert canonical_counts(client) == expected_counts
        assert cashflow(client) == ledger
        result = {
            "database": database,
            "canonical_events": len(ids),
            "by_source": dict(expected_counts),
            "ledger_paid": str(paid),
            "ledger_refunded": str(refunded),
            "ledger_net": str(paid - refunded),
            "replay_safe": True,
            "physical_rows": int(client.rows("SELECT count() AS n FROM fact_events")[0]["n"]),
        }
        (args.root / "result.json").write_text(json.dumps(result), encoding="utf-8")
        print("SPARK_CLICKHOUSE_QA_PASS", json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
