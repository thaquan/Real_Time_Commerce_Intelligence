"""Archive CDC topics or serve normalized records into ClickHouse."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.serving.clickhouse_http import ClickHouse
from commerce_intelligence.streaming.spark_cdc import archive_stream, serve_stream
from commerce_intelligence.streaming.spark_ingest import session

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("archive", "serve"))
    parser.add_argument("--input")
    parser.add_argument("--output")
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--database", default="commerce_cdc")
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()
    if args.stage == "archive" and not args.output:
        parser.error("archive requires --output")
    if args.stage == "serve" and not args.input:
        parser.error("serve requires --input")
    path = Path(args.output if args.stage == "archive" else args.input).resolve()
    cp = Path(args.checkpoint).resolve()
    if path == cp or cp in path.parents or path in cp.parents:
        parser.error("checkpoint and data paths must be disjoint")
    spark = session("commerce-cdc-" + args.stage)
    try:
        if args.stage == "archive":
            progress = archive_stream(
                spark, "kafka:29092", args.output, args.checkpoint, args.continuous
            )
        else:
            client = ClickHouse.from_env(args.database)
            client.initialize(ROOT / "sql/clickhouse/cdc")
            progress = serve_stream(spark, client, args.input, args.checkpoint, args.continuous)
        print("CDC_PROGRESS", json.dumps(progress), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
