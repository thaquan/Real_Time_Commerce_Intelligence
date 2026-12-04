"""Replay GA4 events to a local checkpointed JSONL file before Kafka integration."""

import argparse
import json
from datetime import date, datetime
from pathlib import Path

from commerce_intelligence.producer.replay import replay

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Run or resume a named local replay."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--anchor", type=datetime.fromisoformat, required=True)
    parser.add_argument("--speed", type=float, default=1)
    parser.add_argument("--rate", type=float, default=100)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    state = replay(
        ROOT,
        args.start,
        args.end,
        args.run_id,
        args.anchor,
        args.speed,
        args.rate,
        args.limit,
        args.resume,
    )
    print(json.dumps({k: state[k] for k in ("emitted", "bytes", "complete", "sha256")}))


if __name__ == "__main__":
    main()
