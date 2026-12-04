"""Small deterministic, explicitly synthetic acquisition fixtures."""

import json
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from commerce_intelligence.acquisition.manifest import (
    new_partition,
    sha256,
    verify_manifest,
    write_manifest,
)
from commerce_intelligence.quality.event_contract import validate_event

SCHEMA = pa.schema(
    [
        ("source_system", pa.string()),
        ("schema_version", pa.int32()),
        ("event_id", pa.string()),
        ("event_type", pa.string()),
        ("event_time", pa.timestamp("us", tz="UTC")),
        ("replay_event_time", pa.timestamp("us", tz="UTC")),
        ("ingest_time", pa.timestamp("us", tz="UTC")),
        ("user_id", pa.string()),
        ("session_id", pa.string()),
        ("payload_json", pa.string()),
        ("run_id", pa.string()),
    ]
)


def generate(seed: int = 42) -> list[dict]:
    """Generate three independent sessions with known funnel outcomes."""
    rng = random.Random(seed)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    events = []
    for session, steps in enumerate((4, 3, 1), start=1):
        item = f"sim-product-{rng.randint(1, 5)}"
        for step, name in enumerate(
            ("view_item", "add_to_cart", "begin_checkout", "purchase")[:steps]
        ):
            timestamp = (start + timedelta(minutes=session, seconds=step)).isoformat()
            payload = {"item_id": item}
            if name == "purchase":
                payload.update(
                    {
                        "order_id": f"sim-order-{session}",
                        "currency": "USD",
                        "value": f"{rng.randint(10, 50)}.00",
                    }
                )
            events.append(
                {
                    "source_system": "sim",
                    "schema_version": 1,
                    "event_id": f"sim-{seed}-{session}-{step}",
                    "event_type": name,
                    "event_time": timestamp,
                    "replay_event_time": timestamp,
                    "ingest_time": timestamp,
                    "user_id": f"sim-user-{session}",
                    "session_id": f"sim-session-{session}",
                    "payload": payload,
                    "run_id": f"sim-fixture-{seed}",
                }
            )
    return events


def acquire(root: Path, partition: date, seed: int = 42) -> dict:
    """Persist labeled JSONL and typed Parquet with deterministic content."""
    key = f"date={partition.isoformat()}"
    raw = root / "data/raw/sim" / key
    curated = root / "data/curated/sim" / key
    events = generate(seed)
    if any(validate_event(event) for event in events):
        raise ValueError("Synthetic event violates v1 contract")
    metadata = {
        "source_system": "sim",
        "kind": "synthetic",
        "partition": key,
        "url": "local:commerce_intelligence.acquisition.synthetic",
        "license": "Project-generated synthetic fixture",
        "seed": seed,
        "row_count": len(events),
        "timezone": "UTC",
    }
    content = "".join(json.dumps(event, sort_keys=True) + "\n" for event in events)
    if not raw.exists():
        with new_partition(raw) as stage:
            (stage / "events.jsonl").write_text(content, encoding="utf-8", newline="\n")
            write_manifest(stage, metadata)
    raw_manifest = verify_manifest(raw)
    if (
        raw_manifest["seed"] != seed
        or (raw / "events.jsonl").read_text(encoding="utf-8") != content
    ):
        raise ValueError("Synthetic partition differs from requested seed or content")
    source_hash = sha256(raw / "events.jsonl")
    if not curated.exists():
        with new_partition(curated) as stage:
            rows = []
            for event in events:
                row = {key: value for key, value in event.items() if key != "payload"}
                row["payload_json"] = json.dumps(event["payload"], sort_keys=True)
                for name in ("event_time", "replay_event_time", "ingest_time"):
                    row[name] = datetime.fromisoformat(row[name])
                rows.append(row)
            pq.write_table(
                pa.Table.from_pylist(rows, schema=SCHEMA),
                stage / "events.parquet",
                compression="zstd",
            )
            write_manifest(stage, {**metadata, "source_sha256": source_hash})
    manifest = verify_manifest(curated)
    if manifest["source_sha256"] != source_hash or manifest["row_count"] != len(events):
        raise ValueError("Synthetic curated provenance mismatch")
    return manifest
