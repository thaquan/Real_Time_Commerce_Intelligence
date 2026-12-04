"""Generate synthetic transactions and export their linked event history."""

import argparse
import json
from pathlib import Path

from commerce_intelligence.simulator.database import connect, persist
from commerce_intelligence.simulator.generator import generate

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Persist an immutable seed run and write an idempotent JSONL export."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--sessions", type=int, default=80)
    args = parser.parse_args()
    run = generate(args.seed, args.sessions)
    destination = ROOT / "data/exports/sim" / run.run_id / "events.jsonl"
    content = "".join(json.dumps(e, sort_keys=True) + "\n" for e in run.events)
    if destination.exists() and destination.read_text(encoding="utf-8") != content:
        raise ValueError("Existing synthetic export differs")
    with connect(ROOT) as connection:
        persist(connection, ROOT, run)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.exists():
        temp = destination.with_suffix(".tmp")
        temp.write_text(content, encoding="utf-8", newline="\n")
        temp.replace(destination)
    print(
        json.dumps(
            {
                "run_id": run.run_id,
                "events": len(run.events),
                "rows": {k: len(v) for k, v in run.rows.items()},
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
