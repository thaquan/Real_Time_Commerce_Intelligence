"""Read Kafka continuously or through a finite AvailableNow trigger."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.streaming.spark_ingest import classify_frame, kafka_source, session


def main() -> None:
    """Write classified JSON to an append-only Spark file sink."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topics", nargs="+", required=True)
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    offsets = parser.add_mutually_exclusive_group()
    offsets.add_argument("--starting-offsets", default="earliest")
    offsets.add_argument("--starting-offsets-file", type=Path)
    parser.add_argument("--max-offsets", type=int, default=1000)
    parser.add_argument("--output", required=True)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()
    if args.output == args.checkpoint:
        parser.error("output and checkpoint must be separate directories")
    starting_offsets = (
        args.starting_offsets_file.read_text(encoding="utf-8-sig").strip()
        if args.starting_offsets_file
        else args.starting_offsets
    )
    spark = session("commerce-kafka-ingest")
    try:
        frame = classify_frame(
            kafka_source(
                spark,
                args.bootstrap_servers,
                args.topics,
                starting_offsets,
                args.max_offsets,
            )
        )
        writer = (
            frame.writeStream.format("json")
            .outputMode("append")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX")
            .partitionBy("route")
            .option("checkpointLocation", args.checkpoint)
        )
        writer = (
            writer.trigger(processingTime="5 seconds")
            if args.continuous
            else writer.trigger(availableNow=True)
        )
        query = writer.start(args.output)
        query.awaitTermination()
        progress = [
            {"batch_id": p["batchId"], "input_rows": p["numInputRows"]}
            for p in query.recentProgress
        ]
        print("INGEST_PROGRESS", json.dumps(progress), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
