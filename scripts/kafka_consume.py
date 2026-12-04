"""Consume Kafka locally or inspect group offsets without mutating them."""

import argparse
import json
import re
from pathlib import Path

from commerce_intelligence.producer.publisher import KafkaPublisher
from commerce_intelligence.producer.topics import bootstrap_servers, topic_names
from commerce_intelligence.streaming.kafka_consumer import (
    consume,
    inspect_offsets,
    open_consumer,
    subscribe,
)

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Run a bounded smoke consumer or read-only group offset inspection."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", required=True)
    parser.add_argument("--source", choices=("ga4", "sim"))
    parser.add_argument("--qa", action="store_true")
    parser.add_argument("--start", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--limit", type=int)
    parser.add_argument("--idle-seconds", type=float, default=15)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--inspect", action="store_true")
    parser.add_argument("--bootstrap-servers", default=bootstrap_servers(ROOT))
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", args.group):
        parser.error("group must be 1-64 letters, digits, underscores or hyphens")
    names = topic_names(args.qa)
    topics = [names[args.source]] if args.source else [names["ga4"], names["sim"]]
    client = open_consumer(args.bootstrap_servers, args.group, args.qa)
    try:
        if args.inspect:
            print(json.dumps(inspect_offsets(client, topics), indent=2))
            return
        directory = ROOT / "data/exports/kafka" / ("qa" if args.qa else "live") / args.group
        directory.mkdir(parents=True, exist_ok=True)
        lock = directory / "consumer.lock"
        with lock.open("x"):
            pass
        try:
            subscribe(client, topics, args.start)
            result = consume(
                client,
                KafkaPublisher(args.bootstrap_servers, args.qa),
                directory,
                args.limit,
                args.idle_seconds,
                args.batch_size,
                args.qa,
            )
            print(json.dumps(result, sort_keys=True))
        finally:
            lock.unlink(missing_ok=True)
    finally:
        client.close()


if __name__ == "__main__":
    main()
