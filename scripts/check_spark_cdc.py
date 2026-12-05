"""Verify an isolated CDC snapshot and lifecycle through Spark and ClickHouse."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.serving.clickhouse_http import ClickHouse
from commerce_intelligence.streaming.spark_cdc import archive_stream, serve_stream
from commerce_intelligence.streaming.spark_ingest import session

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Run a fresh archive and serving checkpoint and reconcile the controlled fixture."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--database", required=True)
    args = parser.parse_args()
    if not args.database.startswith("qa_cdc_"):
        parser.error("Use an isolated qa_cdc_ database")
    args.root.mkdir(parents=True, exist_ok=False)
    client = ClickHouse.from_env(args.database)
    client.initialize(ROOT / "sql/clickhouse/cdc")
    spark = session("commerce-cdc-qa")
    try:
        archive = str(args.root / "archive")
        progress = archive_stream(
            spark, "kafka:29092", archive, str(args.root / "archive-checkpoint")
        )
        frame = spark.read.parquet(archive)
        counts = {
            (row.route, row.operation): row["count"]
            for row in frame.groupBy("route", "operation").count().collect()
        }
        assert counts == {
            ("valid", "r"): 383,
            ("valid", "c"): 1,
            ("valid", "u"): 1,
            ("valid", "d"): 1,
            ("tombstone", "tombstone"): 1,
        }, counts
        assert frame.select("topic", "kafka_partition", "kafka_offset").distinct().count() == 387
        served = serve_stream(spark, client, archive, str(args.root / "serve-checkpoint"))
        expected = {
            (row.table_name, row.primary_key)
            for row in frame.filter("operation = 'r'").select("table_name", "primary_key").collect()
        }
        current = {
            (row["table_name"], row["primary_key"])
            for row in client.rows("SELECT table_name, primary_key FROM cdc_current")
        }
        assert len(expected) == 383 and current == expected
        deleted = client.rows("SELECT primary_key FROM cdc_latest WHERE operation = 'd'")
        assert len(deleted) == 1
        replay = serve_stream(spark, client, archive, str(args.root / "replay-checkpoint"))
        assert {
            (row["table_name"], row["primary_key"])
            for row in client.rows("SELECT table_name, primary_key FROM cdc_current")
        } == expected
        assert client.rows("SELECT primary_key FROM cdc_latest WHERE operation = 'd'") == deleted
        result = {
            "archive_rows": 387,
            "valid_rows": 386,
            "tombstones": 1,
            "current_keys": len(current),
            "deleted_keys": len(deleted),
            "replay_current_keys": len(current),
            "database": args.database,
            "archive_progress": progress,
            "serve_progress": served,
            "replay_progress": replay,
        }
        (args.root / "result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        print("CDC_SPARK_QA_PASS", json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
