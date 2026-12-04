"""Run a scoped deduplication, window or offline reconciliation job."""

import argparse
import json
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


def main() -> None:
    """Run independent stateful jobs using dedicated checkpoints."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("dedup", "window", "audit"))
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--checkpoint")
    parser.add_argument("--source", required=True, choices=("ga4", "sim"))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--delay", default="10 minutes")
    parser.add_argument("--minutes", type=int, choices=WINDOW_MINUTES, default=1)
    parser.add_argument("--silver")
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()
    if args.stage == "audit":
        if not args.silver or args.continuous:
            parser.error("audit requires --silver and is a finite batch job")
    elif not args.checkpoint:
        parser.error("stateful jobs require --checkpoint")
    paths = [
        Path(path).resolve()
        for path in (args.input, args.output, args.checkpoint, args.silver)
        if path
    ]
    if len(set(paths)) != len(paths):
        parser.error("input, output, silver and checkpoint paths must be distinct")
    spark = session(f"commerce-{args.stage}")
    try:
        if args.stage == "dedup":
            frame = scope(read_landing(spark, args.input), args.source, args.run_id)
            progress = write_available(
                deduplicate(frame, args.delay),
                args.output,
                args.checkpoint,
                continuous=args.continuous,
            )
        elif args.stage == "window":
            frame = scope(
                spark.readStream.schema(LANDING).parquet(args.input), args.source, args.run_id
            )
            progress = write_available(
                window_counts(frame, args.minutes, args.delay),
                args.output,
                args.checkpoint,
                continuous=args.continuous,
            )
        else:
            archive = scope(read_landing(spark, args.input, False), args.source, args.run_id)
            silver = scope(spark.read.parquet(args.silver), args.source, args.run_id)
            missing, backfill = audit_backfill(archive, silver)
            missing.write.mode("errorifexists").parquet(f"{args.output}/missing")
            backfill.write.mode("errorifexists").parquet(f"{args.output}/canonical")
            for minutes in WINDOW_MINUTES:
                window_counts(backfill, minutes, None).write.mode("errorifexists").parquet(
                    f"{args.output}/windows_{minutes}m"
                )
            progress = {"missing": missing.count(), "canonical": backfill.count()}
        print("STATE_PROGRESS", json.dumps(progress), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
