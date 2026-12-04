"""Immutable local acquisition partitions and file provenance."""

import hashlib
import json
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any


def utc_now() -> str:
    """Return an acquisition timestamp in UTC."""
    return datetime.now(timezone.utc).isoformat()


def sha256(path: Path) -> str:
    """Hash a file without loading it into memory."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_manifest(directory: Path, metadata: dict[str, Any]) -> dict[str, Any]:
    """Record all partition files, excluding the manifest itself."""
    manifest = {
        **metadata,
        "schema_version": 1,
        "acquired_at_utc": utc_now(),
        "files": [
            {
                "path": path.relative_to(directory).as_posix(),
                "bytes": path.stat().st_size,
                "sha256": sha256(path),
            }
            for path in sorted(directory.rglob("*"))
            if path.is_file() and path != directory / "manifest.json"
        ],
    }
    (directory / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return manifest


def verify_manifest(directory: Path) -> dict[str, Any]:
    """Reject incomplete, changed or unexpected files on resume."""
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 1:
        raise ValueError("Unsupported manifest schema")
    if manifest.get("source_system") not in ("ga4", "uci", "sim"):
        raise ValueError("Unknown manifest source")
    partition = manifest.get("partition", "")
    if not partition.startswith("date=") or len(partition) != 15:
        raise ValueError("Invalid manifest partition")
    date.fromisoformat(partition[5:])
    if any(
        not isinstance(manifest.get(field), str) or not manifest[field]
        for field in ("url", "license")
    ):
        raise ValueError("Missing manifest provenance")
    timestamp = datetime.fromisoformat(manifest["acquired_at_utc"])
    if timestamp.utcoffset() != timedelta(0):
        raise ValueError("Manifest acquisition time must be UTC")
    count = manifest.get("row_count", manifest.get("expected_row_count"))
    if type(count) is not int or count < 0:
        raise ValueError("Manifest row count must be a nonnegative integer")
    entries = manifest["files"]
    expected = {entry["path"] for entry in entries}
    actual = {
        path.relative_to(directory).as_posix()
        for path in directory.rglob("*")
        if path.is_file() and path != directory / "manifest.json"
    }
    if not entries or len(expected) != len(entries) or actual != expected:
        raise ValueError("Partition file inventory does not match manifest")
    for entry in entries:
        path = directory / entry["path"]
        if path.stat().st_size != entry["bytes"] or sha256(path) != entry["sha256"]:
            raise ValueError(f"Partition checksum mismatch: {entry['path']}")
    return manifest


@contextmanager
def new_partition(target: Path) -> Iterator[Path]:
    """Publish a completed partition only after all files have been written."""
    if target.exists():
        raise FileExistsError(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".acquire-", dir=target.parent) as temp:
        stage = Path(temp) / "partition"
        stage.mkdir()
        yield stage
        if target.exists():
            raise FileExistsError(target)
        verify_manifest(stage)
        stage.rename(target)
