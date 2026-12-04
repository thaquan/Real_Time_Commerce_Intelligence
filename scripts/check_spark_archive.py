"""Verify an actual classified landing through a partitioned archive and compaction."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.streaming.spark_archive import (
    PARTITIONS,
    archive_frame,
    archive_stream,
    compact_snapshot,
)
from commerce_intelligence.streaming.spark_ingest import session
from commerce_intelligence.streaming.spark_state import read_landing


def main() -> None:
    """Reconcile raw records, partition values, checkpoint restart and compacted rows."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=False)
    spark = session("commerce-archive-qa")
    try:
        output = str(args.root / "archive")
        checkpoint = str(args.root / "checkpoint")
        first = archive_stream(spark, args.input, output, checkpoint)
        restarted = archive_stream(spark, args.input, output, checkpoint)
        original = archive_frame(read_landing(spark, args.input, False))
        restored = spark.read.parquet(output).select(*original.columns)
        assert original.count() == restored.count() == 28
        assert not original.exceptAll(restored).limit(1).count()
        assert not restored.exceptAll(original).limit(1).count()
        counts = {
            (r.source_namespace, r.route): r["count"]
            for r in restored.groupBy("source_namespace", "route").count().collect()
        }
        assert counts == {("ga4", "valid"): 12, ("sim", "valid"): 12, ("sim", "invalid"): 4}
        assert restored.filter("archive_date is null").count() == 0
        assert restored.select("topic", "partition", "offset").distinct().count() == 28
        assert all(restored.schema[name].name == name for name in PARTITIONS)
        compact = compact_snapshot(spark, output, str(args.root / "compacted"))
        assert compact["rows"] == 28 and compact["multiset_equal"]
        assert compact["output_files"] <= compact["input_files"]
        result = {
            "archive_rows": 28,
            "valid": 24,
            "invalid": 4,
            "first_progress": first,
            "restart_progress": restarted,
            **compact,
        }
        (args.root / "result.json").write_text(json.dumps(result), encoding="utf-8")
        print("SPARK_ARCHIVE_QA_PASS", json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
