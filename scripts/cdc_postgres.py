"""Provision PostgreSQL CDC or inspect replication slot health."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.streaming.cdc_postgres import provision, status

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("provision", "status"))
    args = parser.parse_args()
    result = provision(ROOT) if args.action == "provision" else status(ROOT)
    print(json.dumps(result, sort_keys=True))
    if result["alert"] == "critical":
        raise SystemExit(2)
    if result["alert"] == "warning":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
