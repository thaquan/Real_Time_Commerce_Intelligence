"""Command line entrypoint for reproducible source acquisition."""

import argparse
import json
import logging
from datetime import date, datetime, timezone
from pathlib import Path

from commerce_intelligence.acquisition import synthetic, uci
from commerce_intelligence.acquisition.profile import profile

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Acquire or independently profile one source without cross-source joins."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", choices=["uci", "sim", "ga4"])
    parser.add_argument(
        "--date", type=date.fromisoformat, default=datetime.now(timezone.utc).date()
    )
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--project")
    parser.add_argument("--transport", choices=["rest", "storage"], default="rest")
    parser.add_argument("--archive", type=Path, help="Locally downloaded official UCI ZIP")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--profile-only", action="store_true")
    args = parser.parse_args()
    if args.archive is not None and (args.source != "uci" or args.profile_only):
        parser.error("--archive is only valid for UCI acquisition")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if args.source == "ga4":
        from commerce_intelligence.acquisition import ga4

        if not args.start or not args.end:
            parser.error("GA4 requires --start and --end")
        if not args.profile_only:
            if not args.project:
                parser.error("GA4 requires --project for a verified no-billing sandbox")
            ga4.acquire(ROOT, args.project, args.start, args.end, transport=args.transport)
        directories = [
            ROOT / "data/raw/ga4" / f"date={day}" for day in ga4.days(args.start, args.end)
        ]
    else:
        if not args.profile_only:
            if args.source == "uci":
                uci.acquire(ROOT, args.date, args.archive)
            else:
                synthetic.acquire(ROOT, args.date, args.seed)
        directories = [ROOT / "data/curated" / args.source / f"date={args.date}"]
    for directory in directories:
        print(json.dumps(profile(directory), default=str, sort_keys=True))


if __name__ == "__main__":
    main()
