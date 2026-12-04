import pytest

from commerce_intelligence.serving.clickhouse_http import ClickHouse, identifier


@pytest.mark.parametrize("value", ["default", "commerce_stream", "qa_stream_123"])
def test_identifier(value):
    assert identifier(value) == value


@pytest.mark.parametrize("value", ["", "a-b", "A", "a;drop", "a" * 64, "a\n"])
def test_invalid_identifier(value):
    with pytest.raises(ValueError):
        identifier(value)


def test_reject_embedded_credentials():
    with pytest.raises(ValueError):
        ClickHouse("http://user:secret@localhost:8123", "default", "u", "p")
