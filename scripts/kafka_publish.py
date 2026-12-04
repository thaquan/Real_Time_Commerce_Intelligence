"""Publish a GA4 replay or synthetic JSONL export to Kafka."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.producer.publisher import KafkaPublisher, publish_file
from commerce_intelligence.producer.topics import bootstrap_servers

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Validate, route and reconcile acknowledged deliveries."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--source", choices=("ga4", "sim"))
    parser.add_argument("--limit", type=int)
    parser.add_argument("--rate", type=float, help="Target input records per second")
    parser.add_argument("--qa", action="store_true")
    parser.add_argument("--bootstrap-servers", default=bootstrap_servers(ROOT))
    args = parser.parse_args()
    publisher = KafkaPublisher(args.bootstrap_servers, args.qa)
    print(
        json.dumps(
            publish_file(publisher, args.input, args.source, args.limit, args.rate), sort_keys=True
        )
    )


if __name__ == "__main__":
    main()
