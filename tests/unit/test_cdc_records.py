import json

import pytest

from commerce_intelligence.streaming.cdc_records import normalize

TOPIC = "commerce.cdc.public.products"


def envelope(payload):
    return json.dumps({"schema": {}, "payload": payload}).encode()


KEY = envelope({"product_id": "p1"})


def change(op="c", **changes):
    source = {
        "connector": "postgresql",
        "name": "commerce.cdc",
        "schema": "public",
        "table": "products",
        "lsn": 123,
        "ts_us": 456,
        "snapshot": "true" if op == "r" else "false",
    }
    after = {"product_id": "p1", "product_name": "QA", "currency": "USD", "unit_price": "3.25"}
    payload = {
        "source": source,
        "op": op,
        "before": {"product_id": "p1"},
        "after": None if op == "d" else after,
    }
    payload.update(changes)
    return envelope(payload)


@pytest.mark.parametrize("op", ["r", "c", "u", "d"])
def test_valid_change(op):
    row = normalize(TOPIC, KEY, change(op))
    assert row["route"] == "valid"
    assert row["operation"] == op
    assert row["snapshot_rank"] == int(op != "r")
    assert row["source_lsn"] == 123
    assert (row["row_json"] == "") == (op == "d")


def test_tombstone():
    assert normalize(TOPIC, KEY, None)["route"] == "tombstone"


@pytest.mark.parametrize(
    "key,value",
    [
        (None, change()),
        (KEY, b"bad"),
        (KEY, change("t")),
        (KEY, change(after={"product_id": "p1"})),
        (
            KEY,
            change(
                after={
                    "product_id": "p1",
                    "product_name": "QA",
                    "currency": "USD",
                    "unit_price": 3.25,
                }
            ),
        ),
        (KEY, change("d", before={"product_id": "other"})),
    ],
)
def test_invalid(key, value):
    assert normalize(TOPIC, key, value)["route"] == "invalid"


@pytest.mark.parametrize(
    "flag", ["true", "last", "first", "first_in_data_collection", "last_in_data_collection"]
)
def test_snapshot_collection_markers(flag):
    payload = json.loads(change("r"))["payload"]
    payload["source"]["snapshot"] = flag
    assert normalize(TOPIC, KEY, envelope(payload))["route"] == "valid"
