"""Replay verified historical GA4 partitions into a resumable local JSONL sink."""

import hashlib
import json
import math
import os
import re
import time
from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb

from commerce_intelligence.acquisition.manifest import verify_manifest
from commerce_intelligence.quality.event_contract import validate_event

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def partitions(root: Path, start: date, end: date) -> list[tuple[Path, str, int]]:
    """Require every selected source day and verify its immutable checksum."""
    if start > end:
        raise ValueError("Invalid source date range")
    result = []
    while start <= end:
        directory = root / "data/raw/ga4" / f"date={start}"
        manifest = verify_manifest(directory)
        if (
            manifest["source_system"] != "ga4"
            or manifest["partition"] != f"date={start}"
            or manifest["source_row_count"] != manifest["row_count"]
        ):
            raise ValueError("GA4 partition provenance mismatch")
        files = [f for f in manifest["files"] if f["path"] == "events.parquet"]
        if len(files) != 1:
            raise ValueError("Expected one GA4 Parquet file")
        result.append((directory / "events.parquet", files[0]["sha256"], manifest["row_count"]))
        start += timedelta(days=1)
    return result


def ordered_rows(parts: list[tuple[Path, str, int]]) -> Iterator[tuple[str, int, dict]]:
    """Read source time order with stable physical-position tie breaking."""
    with duckdb.connect() as db:
        db.execute("SET memory_limit = '512MB'")
        db.execute("SET threads = 2")
        for path, digest, expected in parts:
            cursor = db.execute(
                "SELECT * FROM read_parquet(?, file_row_number=true, hive_partitioning=false) "
                "ORDER BY event_timestamp, file_row_number",
                [str(path)],
            )
            columns = [c[0] for c in cursor.description]
            count = 0
            while batch := cursor.fetchmany(512):
                for values in batch:
                    row = dict(zip(columns, values, strict=True))
                    position = row.pop("file_row_number")
                    if row["event_date"] != path.parent.name[5:].replace("-", ""):
                        raise ValueError("GA4 source date differs from partition")
                    count += 1
                    yield digest, position, row
            if count != expected:
                raise ValueError("GA4 replay count differs from manifest")


def _event(
    digest: str, position: int, row: dict, run_id: str, anchor: datetime, origin: int, speed: float
) -> dict:
    timestamp = row["event_timestamp"]
    session = next(
        (p["value"]["int_value"] for p in row["event_params"] if p["key"] == "ga_session_id"), None
    )
    user = row["user_pseudo_id"]
    identity = f"{row['event_date']}:{digest}:{position}"
    event = {
        "source_system": "ga4",
        "schema_version": 1,
        "event_id": "ga4-" + hashlib.sha256(identity.encode()).hexdigest(),
        "event_type": row["event_name"],
        "event_time": (EPOCH + timedelta(microseconds=timestamp)).isoformat(),
        "replay_event_time": (
            anchor + timedelta(microseconds=(timestamp - origin) / speed)
        ).isoformat(),
        "ingest_time": datetime.now(timezone.utc).isoformat(),
        "user_id": user,
        "session_id": f"{user}:{session}" if user and session is not None else None,
        "payload": row,
        "run_id": run_id,
    }
    if errors := validate_event(event):
        raise ValueError(f"Invalid GA4 envelope: {errors}")
    return event


def _checkpoint(path: Path, state: dict) -> None:
    temp = path.with_suffix(".tmp")
    with temp.open("w", encoding="utf-8", newline="\n") as stream:
        json.dump(state, stream, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(path)


def replay(
    root: Path,
    start: date,
    end: date,
    run_id: str,
    anchor: datetime,
    speed: float = 1.0,
    rate: float = 100.0,
    limit: int | None = None,
    resume: bool = False,
) -> dict:
    """Emit events with separate clocks; resume only a verified local sink prefix."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", run_id):
        raise ValueError("Invalid run_id")
    if anchor.utcoffset() != timedelta(0):
        raise ValueError("Anchor must be UTC")
    if not math.isfinite(speed) or speed <= 0 or not math.isfinite(rate) or rate <= 0:
        raise ValueError("Speed and rate must be positive finite numbers")
    if limit is not None and limit <= 0:
        raise ValueError("Limit must be positive")
    parts = partitions(root, start, end)
    settings = {
        "start": str(start),
        "end": str(end),
        "anchor": anchor.isoformat(),
        "speed": speed,
        "rate": rate,
        "run_id": run_id,
        "source_hashes": [p[1] for p in parts],
    }
    directory = root / "data/exports/replay" / run_id
    directory.mkdir(parents=True, exist_ok=True)
    # Exclusive file prevents simultaneous writers to one run.
    lock = directory / "writer.lock"
    with lock.open("x"):
        pass
    try:
        return _write_replay(directory, parts, settings, anchor, speed, rate, limit, resume)
    finally:
        lock.unlink()


def _write_replay(
    directory: Path,
    parts: list[tuple[Path, str, int]],
    settings: dict,
    anchor: datetime,
    speed: float,
    rate: float,
    limit: int | None,
    resume: bool,
) -> dict:
    output = directory / "events.jsonl"
    checkpoint = directory / "checkpoint.json"
    digest = hashlib.sha256()
    if resume:
        state = json.loads(checkpoint.read_text(encoding="utf-8"))
        if state["settings"] != settings:
            raise ValueError("Replay settings or source changed")
        remaining = state["bytes"]
        with output.open("rb") as stream:
            while remaining:
                block = stream.read(min(remaining, 1024 * 1024))
                if not block:
                    raise ValueError("Replay output is shorter than checkpoint")
                digest.update(block)
                remaining -= len(block)
        if digest.hexdigest() != state["sha256"]:
            raise ValueError("Replay checkpoint prefix checksum mismatch")
        mode = "r+b"
    else:
        if output.exists() or checkpoint.exists():
            raise FileExistsError("Run already exists; use --resume or a new run_id")
        state = {
            "settings": settings,
            "emitted": 0,
            "bytes": 0,
            "sha256": digest.hexdigest(),
            "origin": None,
            "complete": False,
        }
        mode = "xb"
    with output.open(mode) as stream:
        stream.seek(state["bytes"])
        if resume:
            stream.truncate()
        _checkpoint(checkpoint, state)
        if state["complete"]:
            return state
        initial = state["emitted"]
        wall_start = time.monotonic()
        first_offset = None
        last_emit = None
        total = sum(p[2] for p in parts)
        try:
            for index, (source_hash, position, row) in enumerate(ordered_rows(parts)):
                if state["origin"] is None:
                    state["origin"] = row["event_timestamp"]
                if index < initial:
                    continue
                offset = (row["event_timestamp"] - state["origin"]) / 1_000_000 / speed
                if first_offset is None:
                    first_offset = offset
                due = wall_start + offset - first_offset
                if last_emit is not None:
                    due = max(due, last_emit + 1 / rate)
                time.sleep(max(0.0, due - time.monotonic()))
                event = _event(
                    source_hash, position, row, settings["run_id"], anchor, state["origin"], speed
                )
                encoded = (json.dumps(event, sort_keys=True, allow_nan=False) + "\n").encode()
                stream.write(encoded)
                digest.update(encoded)
                state["emitted"] += 1
                state["bytes"] += len(encoded)
                state["sha256"] = digest.hexdigest()
                last_emit = time.monotonic()
                if state["emitted"] % 100 == 0:
                    stream.flush()
                    os.fsync(stream.fileno())
                    _checkpoint(checkpoint, state)
                if limit is not None and state["emitted"] - initial >= limit:
                    break
        except KeyboardInterrupt:
            # Recover only the last fully checkpointed prefix on an asynchronous interrupt.
            return json.loads(checkpoint.read_text(encoding="utf-8"))
        state["complete"] = state["emitted"] == total
        stream.flush()
        os.fsync(stream.fileno())
        _checkpoint(checkpoint, state)
        return state
