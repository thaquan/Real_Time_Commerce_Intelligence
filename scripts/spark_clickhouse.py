"""Publish classified valid events to the ClickHouse serving layer."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.serving.clickhouse_http import ClickHouse
from commerce_intelligence.streaming.spark_clickhouse import stream_to_clickhouse
from commerce_intelligence.streaming.spark_ingest import session
from commerce_intelligence.streaming.spark_state import read_landing

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Run a bounded or continuous foreachBatch sink with a dedicated checkpoint."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--database", default="commerce_stream")
    parser.add_argument("--url", default="http://clickhouse:8123")
    parser.add_argument("--continuous", action="store_true")
    parser.add_argument("--qa-fail-at", choices=("before", "after"))
    args = parser.parse_args()
    if args.qa_fail_at and not args.database.startswith("qa_stream_"):
        parser.error("Failure injection requires an isolated qa_stream database")
    client = ClickHouse.from_env(args.database, args.url)
    client.initialize(ROOT / "sql/clickhouse")
    spark = session("commerce-clickhouse")
    try:
        result = stream_to_clickhouse(
            read_landing(spark, args.input),
            client,
            args.checkpoint,
            args.continuous,
            fail_at=args.qa_fail_at,
        )
        print("CLICKHOUSE_PROGRESS", json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
