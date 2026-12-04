"""Run a checkpointed archive or compact a stopped archive into a new snapshot."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.streaming.spark_archive import archive_stream, compact_snapshot
from commerce_intelligence.streaming.spark_ingest import session


def main() -> None:
    """Keep archive and compacted snapshots distinct; never replace the original."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("archive", "compact"))
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--checkpoint")
    parser.add_argument("--partitions", type=int, default=3)
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()
    paths = [Path(p).resolve() for p in (args.input, args.output, args.checkpoint) if p]
    if len(set(paths)) != len(paths) or any(a in b.parents for a in paths for b in paths):
        parser.error("Input, output and checkpoint must be disjoint directories")
    if args.stage == "archive" and not args.checkpoint:
        parser.error("Archive requires a checkpoint")
    if args.stage == "compact" and (args.continuous or args.checkpoint):
        parser.error("Compaction is a finite offline operation")
    spark = session(f"commerce-{args.stage}")
    try:
        if args.stage == "archive":
            result = archive_stream(
                spark, args.input, args.output, args.checkpoint, args.continuous
            )
        else:
            result = compact_snapshot(spark, args.input, args.output, args.partitions)
        print("ARCHIVE_RESULT", json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
