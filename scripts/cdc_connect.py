"""Prepare, register and check the local Debezium connector."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.streaming.cdc_connect import (
    await_running,
    cdc_topics,
    ensure_cdc_topics,
    prepare_secret,
    register,
)

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "register", "status"))
    args = parser.parse_args()
    if args.action == "prepare":
        prepare_secret(ROOT)
        ensure_cdc_topics(ROOT)
        print(json.dumps({"data_topics": list(cdc_topics().values()), "internal_topics": 3}))
    elif args.action == "register":
        register(ROOT)
        print(json.dumps(await_running(ROOT)))
    else:
        print(json.dumps(await_running(ROOT)))


if __name__ == "__main__":
    main()
