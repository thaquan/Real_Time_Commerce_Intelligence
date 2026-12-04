"""Publish three paced synthetic cohorts for an isolated Spark benchmark."""

import argparse
import json
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from commerce_intelligence.producer.publisher import KafkaPublisher, publish_lines
from commerce_intelligence.producer.records import json_bytes
from commerce_intelligence.producer.topics import bootstrap_servers, ensure_topics, topic_names
from commerce_intelligence.simulator.generator import generate

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Record exact Kafka boundaries, source IDs and measured producer rates."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True)
    parser.add_argument("--seconds", type=int, default=10)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", args.run):
        parser.error("Invalid run name")
    if not 1 <= args.seconds <= 30:
        parser.error("Use 1-30 nominal seconds")
    directory = ROOT / "data/exports/spark" / args.run
    directory.mkdir(parents=True, exist_ok=False)
    servers = bootstrap_servers(ROOT)
    ensure_topics(ROOT, servers, True)
    topic = topic_names(True)["sim"]
    consumer = Consumer(
        {"bootstrap.servers": servers, "group.id": args.run, "enable.auto.commit": False}
    )

    def offsets():
        return {
            str(p): consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
            for p in range(3)
        }

    try:
        starts = {topic: offsets()}
        groups = []
        expected = []
        for rate in (10, 100, 500):
            count = rate * args.seconds
            events = generate(400000 + rate, count // 6 + 16).events[:count]
            assert len(events) == count
            run_id = f"{args.run}-{rate}"
            anchor = datetime.now(timezone.utc)
            for i, event in enumerate(events):
                event["run_id"] = run_id
                event["replay_event_time"] = (anchor + timedelta(seconds=i / rate)).isoformat()
            started = time.monotonic()
            report = publish_lines(
                KafkaPublisher(servers, True),
                (json_bytes(event) for event in events),
                "spark-performance-fixture.jsonl",
                "sim",
                rate=rate,
            )
            assert report["delivered"] == count and report["topics"] == {topic: count}
            groups.append(
                {
                    "target_rate": rate,
                    "run_id": run_id,
                    "count": count,
                    "producer_rate": report["events_per_second"],
                    "wall_seconds": time.monotonic() - started,
                }
            )
            expected.extend({"run_id": run_id, "event_id": e["event_id"]} for e in events)
            print("PUBLISHED", json.dumps(groups[-1]), flush=True)
        ends = {topic: offsets()}
        assert sum(ends[topic][p] - starts[topic][p] for p in starts[topic]) == len(expected)
        assert len({e["event_id"] for e in expected}) == len(expected)
        (directory / "load.json").write_text(
            json.dumps(
                {
                    "topic": topic,
                    "starts": starts,
                    "ends": ends,
                    "groups": groups,
                    "expected": expected,
                }
            ),
            encoding="utf-8",
        )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
