import pytest

from commerce_intelligence.acquisition.manifest import (
    new_partition,
    verify_manifest,
    write_manifest,
)

METADATA = {
    "source_system": "sim",
    "row_count": 1,
    "partition": "date=2026-12-03",
    "url": "local:test",
    "license": "synthetic fixture",
}


def test_partition_publish_and_resume(tmp_path):
    target = tmp_path / "date=2026-12-03"
    with new_partition(target) as stage:
        (stage / "source.txt").write_text("example", encoding="utf-8")
        write_manifest(stage, METADATA)
        assert not target.exists()
    manifest = verify_manifest(target)
    assert manifest["row_count"] == 1
    assert len(manifest["files"][0]["sha256"]) == 64
    assert manifest["acquired_at_utc"].endswith("+00:00")
    with pytest.raises(FileExistsError), new_partition(target):
        pass


def test_corrupted_partition_fails_closed(tmp_path):
    target = tmp_path / "partition"
    with new_partition(target) as stage:
        (stage / "source.txt").write_text("first", encoding="utf-8")
        write_manifest(stage, METADATA)
    (target / "source.txt").write_text("other", encoding="utf-8")
    with pytest.raises(ValueError, match="checksum"):
        verify_manifest(target)


def test_unexpected_file_fails_resume(tmp_path):
    target = tmp_path / "partition"
    with new_partition(target) as stage:
        (stage / "source.txt").write_text("first", encoding="utf-8")
        write_manifest(stage, METADATA)
    (target / "extra").touch()
    with pytest.raises(ValueError, match="inventory"):
        verify_manifest(target)


def test_failed_acquisition_does_not_publish(tmp_path):
    target = tmp_path / "partition"
    with pytest.raises(RuntimeError), new_partition(target) as stage:
        (stage / "partial").touch()
        raise RuntimeError("network failure")
    assert not target.exists()
    assert not list(tmp_path.iterdir())
