"""Run real, bounded rate-control benchmarks against the local QA topics."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.producer.topics import bootstrap_servers, ensure_topics
from commerce_intelligence.streaming.kafka_benchmark import run_benchmark

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Measure acknowledgement throughput, journal counts and consumer lag."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rates", nargs="+", type=int, choices=(10, 100, 500), default=[10, 100, 500]
    )
    parser.add_argument("--seconds", type=int, default=10)
    parser.add_argument("--bootstrap-servers", default=bootstrap_servers(ROOT))
    args = parser.parse_args()
    ensure_topics(ROOT, args.bootstrap_servers, True)
    output = ROOT / "data/exports/kafka_benchmark"
    reports = []
    for rate in args.rates:
        report = run_benchmark(args.bootstrap_servers, output, rate, args.seconds)
        reports.append(report)
        print(json.dumps(report, sort_keys=True), flush=True)
    if not all(row["reconciled"] and row["within_target"] for row in reports):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
