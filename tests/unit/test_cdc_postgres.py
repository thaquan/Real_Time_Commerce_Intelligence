import pytest

from commerce_intelligence.streaming.cdc_postgres import CRITICAL_BYTES, WARN_BYTES, wal_status


@pytest.mark.parametrize(
    ("size", "state", "expected"),
    [
        (0, "reserved", "ok"),
        (WARN_BYTES - 1, "reserved", "ok"),
        (WARN_BYTES, "extended", "warning"),
        (CRITICAL_BYTES, "extended", "critical"),
        (0, "lost", "critical"),
        (0, "unreserved", "critical"),
    ],
)
def test_wal_alert(size, state, expected):
    assert wal_status(size, state) == expected


def test_negative_retention():
    with pytest.raises(ValueError):
        wal_status(-1, "reserved")
