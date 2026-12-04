"""Measure controlled Kafka backlog, Spark state, archive and serving performance."""

import argparse
import json
import time
import uuid
from pathlib import Path

from commerce_intelligence.serving.clickhouse_http import ClickHouse
from commerce_intelligence.streaming.spark_archive import archive_stream
from commerce_intelligence.streaming.spark_clickhouse import stream_to_clickhouse
from commerce_intelligence.streaming.spark_ingest import classify_frame, kafka_source, session
from commerce_intelligence.streaming.spark_state import (
    TIMESTAMP_FORMAT,
    deduplicate,
    read_landing,
    scope,
    write_available,
)

ROOT = Path(__file__).resolve().parents[1]


def cgroup_number(name: str) -> int | None:
    """Read container-wide cgroup v2 memory metrics if exposed by the runtime."""
    path = Path("/sys/fs/cgroup") / name
    if not path.exists():
        return None
    value = path.read_text().strip()
    return int(value) if value.isdigit() else None


def cpu_usec() -> int | None:
    """Read aggregate CPU time, including JVM and Python workers."""
    path = Path("/sys/fs/cgroup/cpu.stat")
    if not path.exists():
        return None
    values = dict(line.split() for line in path.read_text().splitlines())
    return int(values["usage_usec"]) if "usage_usec" in values else None


def identities(frame) -> set[tuple[str, str]]:
    return {(row.run_id, row.event_id) for row in frame.select("run_id", "event_id").collect()}


def timed_profile(
    spark, directory: Path, load: dict, max_offsets: int, shuffle: int, expected: set
) -> dict:
    """Run one complete bounded ingest and high-rate state workload."""
    directory.mkdir(exist_ok=False)
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle))
    started = time.monotonic()
    frame = classify_frame(
        kafka_source(spark, "kafka:29092", [load["topic"]], json.dumps(load["starts"]), max_offsets)
    )
    output = str(directory / "classified")
    query = (
        frame.writeStream.format("json")
        .outputMode("append")
        .partitionBy("route")
        .option("timestampFormat", TIMESTAMP_FORMAT)
        .option("checkpointLocation", str(directory / "ingest-checkpoint"))
        .trigger(availableNow=True)
        .start(output)
    )
    query.awaitTermination()
    ingest_seconds = time.monotonic() - started
    batches = [p for p in query.recentProgress if p["numInputRows"]]
    assert sum(p["numInputRows"] for p in batches) == len(expected)
    end = batches[-1]["sources"][0]["endOffset"]
    if isinstance(end, str):
        end = json.loads(end)
    assert end == load["ends"], (end, load["ends"])
    landing = read_landing(spark, output, False)
    assert landing.count() == len(expected)
    assert landing.filter("route != 'valid'").count() == 0
    assert identities(landing) == expected
    high = load["groups"][-1]
    state_input = scope(read_landing(spark, output), "sim", high["run_id"])
    state_path = str(directory / "silver")
    state_started = time.monotonic()
    progress = write_available(
        deduplicate(state_input), state_path, str(directory / "state-checkpoint")
    )
    state_seconds = time.monotonic() - state_started
    state = spark.read.parquet(state_path)
    high_expected = {pair for pair in expected if pair[0] == high["run_id"]}
    assert state.count() == high["count"] and identities(state) == high_expected
    operators = [op for batch in progress for op in batch.get("stateOperators", [])]
    assert operators
    durations = [p["durationMs"]["triggerExecution"] for p in batches]
    return {
        "max_offsets": max_offsets,
        "shuffle_partitions": shuffle,
        "input_rows": len(expected),
        "ingest_batches": len(batches),
        "ingest_seconds": round(ingest_seconds, 3),
        "ingest_events_per_second": round(len(expected) / ingest_seconds, 2),
        "max_trigger_ms": max(durations),
        "state_rows": high["count"],
        "state_seconds": round(state_seconds, 3),
        "state_events_per_second": round(high["count"] / state_seconds, 2),
        "peak_state_rows": max(op["numRowsTotal"] for op in operators),
        "peak_state_bytes": max(op["memoryUsedBytes"] for op in operators),
        "watermark_drops": sum(op["numRowsDroppedByWatermark"] for op in operators),
        "remaining_source_offsets": 0,
    }


def main() -> None:
    """Compare two settings and reconcile Parquet and canonical serving output."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    load = json.loads((args.root / "load.json").read_text(encoding="utf-8"))
    expected = {(row["run_id"], row["event_id"]) for row in load["expected"]}
    assert len(expected) == sum(row["count"] for row in load["groups"])
    spark = session("commerce-performance-qa")
    start = time.monotonic()
    cpu_start = cpu_usec()
    try:
        reports = []
        for max_offsets, shuffle in ((1000, 3), (3000, 6)):
            folder = args.root / f"profile-{max_offsets}-{shuffle}"
            report = timed_profile(spark, folder, load, max_offsets, shuffle, expected)
            report["directory"] = folder.name
            reports.append(report)
            print("SPARK_PROFILE", json.dumps(report), flush=True)
        selected = min(reports, key=lambda r: r["ingest_seconds"] + r["state_seconds"])
        spark.conf.set("spark.sql.shuffle.partitions", str(selected["shuffle_partitions"]))
        landing = str(args.root / selected["directory"] / "classified")
        archive = str(args.root / "archive")
        t = time.monotonic()
        archive_stream(spark, landing, archive, str(args.root / "archive-checkpoint"))
        archive_seconds = time.monotonic() - t
        archived = spark.read.parquet(archive)
        assert archived.count() == len(expected) and identities(archived) == expected
        database = "qa_stream_perf_" + uuid.uuid4().hex[:12]
        client = ClickHouse.from_env(database)
        client.initialize(ROOT / "sql/clickhouse")
        t = time.monotonic()
        stream_to_clickhouse(
            read_landing(spark, landing), client, str(args.root / "serving-checkpoint")
        )
        serving_seconds = time.monotonic() - t
        rows = client.rows(
            "SELECT run_id,event_id,toUnixTimestamp64Micro(ingest_time) AS ingest FROM fact_events_canonical"
        )
        verified_at = time.time()
        assert {(r["run_id"], r["event_id"]) for r in rows} == expected
        assert len(rows) == len(expected)
        groups = []
        for group in load["groups"]:
            ages = sorted(
                verified_at - int(r["ingest"]) / 1000000
                for r in rows
                if r["run_id"] == group["run_id"]
            )
            assert len(ages) == group["count"]
            groups.append(
                {
                    "target_rate": group["target_rate"],
                    "producer_rate": round(group["producer_rate"], 2),
                    "count": len(ages),
                    "verification_age_p95_seconds": round(ages[int((len(ages) - 1) * 0.95)], 3),
                }
            )
        cpu_end = cpu_usec()
        wall = time.monotonic() - start
        result = {
            "profiles": reports,
            "selected": selected["directory"],
            "groups": groups,
            "archive_rows": len(expected),
            "canonical_rows": len(rows),
            "archive_seconds": round(archive_seconds, 3),
            "serving_seconds": round(serving_seconds, 3),
            "serving_events_per_second": round(len(rows) / serving_seconds, 2),
            "container_peak_memory_bytes": cgroup_number("memory.peak"),
            "container_memory_limit_bytes": cgroup_number("memory.max"),
            "cpu_seconds": round((cpu_end - cpu_start) / 1000000, 3)
            if cpu_start is not None and cpu_end is not None
            else None,
            "benchmark_wall_seconds": round(wall, 3),
            "database": database,
            "reconciled": True,
        }
        (args.root / "result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        print("SPARK_PERFORMANCE_QA_PASS", json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
