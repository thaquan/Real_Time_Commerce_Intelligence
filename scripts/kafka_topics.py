"""Provision and verify the Kafka event and invalid topics."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.producer.topics import bootstrap_servers, ensure_topics

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Create missing topics; fail instead of silently altering existing topics."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=bootstrap_servers(ROOT))
    parser.add_argument("--qa", action="store_true")
    args = parser.parse_args()
    print(
        json.dumps(ensure_topics(ROOT, args.bootstrap_servers, args.qa), indent=2, sort_keys=True)
    )


if __name__ == "__main__":
    main()
