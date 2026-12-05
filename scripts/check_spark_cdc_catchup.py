"""Verify the controlled connector-outage fixture through existing Spark checkpoints."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.serving.clickhouse_http import ClickHouse
from commerce_intelligence.streaming.spark_cdc import archive_stream, serve_stream
from commerce_intelligence.streaming.spark_ingest import session


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    proof = json.loads((args.root / "result.json").read_text(encoding="utf-8"))
    output = args.root / "catchup-result.json"
    if output.exists() or not proof["database"].startswith("qa_cdc_"):
        parser.error("Expected a new catch-up proof for the isolated CDC fixture")
    client = ClickHouse.from_env(proof["database"])
    before = client.rows(
        "SELECT table_name, primary_key, row_json FROM cdc_current ORDER BY table_name, primary_key"
    )
    assert len(before) == 383
    spark = session("commerce-cdc-catchup-qa")
    try:
        archive = str(args.root / "archive")
        archive_cp = str(args.root / "archive-checkpoint")
        serve_cp = str(args.root / "serve-checkpoint")
        progress = archive_stream(spark, "kafka:29092", archive, archive_cp)
        assert sum(p["rows"] for p in progress) == 5, progress
        frame = spark.read.parquet(archive)
        assert frame.count() == 392
        assert frame.select("topic", "kafka_partition", "kafka_offset").distinct().count() == 392
        counts = {
            (r.route, r.operation): r["count"]
            for r in frame.groupBy("route", "operation").count().collect()
        }
        assert counts == {
            ("valid", "r"): 383,
            ("valid", "c"): 2,
            ("valid", "u"): 3,
            ("valid", "d"): 2,
            ("tombstone", "tombstone"): 2,
        }, counts
        served = serve_stream(spark, client, archive, serve_cp)
        assert sum(p["rows"] for p in served) == 4, served
        assert (
            client.rows(
                "SELECT table_name, primary_key, row_json FROM cdc_current ORDER BY table_name, primary_key"
            )
            == before
        )
        assert len(client.rows("SELECT primary_key FROM cdc_latest WHERE operation = 'd'")) == 2
        idle_archive = archive_stream(spark, "kafka:29092", archive, archive_cp)
        idle_serve = serve_stream(spark, client, archive, serve_cp)
        assert sum(p["rows"] for p in idle_archive + idle_serve) == 0
        result = {
            "archive_rows": 392,
            "new_kafka_rows": 5,
            "new_valid_changes": 4,
            "current_rows": 383,
            "deleted_keys": 2,
            "idle_restart_rows": 0,
            "archive_progress": progress,
            "serve_progress": served,
        }
        output.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print("CDC_CATCHUP_QA_PASS", json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
