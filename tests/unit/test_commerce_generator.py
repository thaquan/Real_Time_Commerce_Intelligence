from collections import Counter
from datetime import datetime
from decimal import Decimal

import pytest

from commerce_intelligence.quality.event_contract import validate_event
from commerce_intelligence.simulator.generator import generate
from commerce_intelligence.simulator.scenarios import fixtures


def test_seeded_lifecycle_and_financial_invariants():
    run = generate(42, 80)
    assert run == generate(42, 80)
    assert run != generate(43, 80)
    rows = run.rows
    assert len(rows["sessions"]) == 80
    assert len(rows["orders"]) == 60
    assert len(rows["refunds"]) == 20
    sessions = {s[0]: s[1] for s in rows["sessions"]}
    orders = {o[0]: o for o in rows["orders"]}
    payments = {p[0]: p for p in rows["payments"]}
    assert len({e["event_id"] for e in run.events}) == len(run.events)
    for event in run.events:
        assert not validate_event(event)
        assert sessions[event["session_id"]] == event["user_id"]
        payload = event["payload"]
        if "order_id" in payload:
            assert orders[payload["order_id"]][1] == event["session_id"]
        if event["event_type"] == "purchase":
            assert payments[payload["payment_id"]][-1] == "succeeded"
            assert Decimal(payload["value"]) == orders[payload["order_id"]][-1]
    for order in orders.values():
        total = sum(i[3] * i[4] for i in rows["order_items"] if i[1] == order[0])
        paid = sum(p[3] for p in payments.values() if p[1] == order[0] and p[4] == "succeeded")
        refunded = sum(r[3] for r in rows["refunds"] if payments[r[1]][1] == order[0])
        assert total == order[-1]
        assert 0 <= refunded <= paid <= total
        assert paid == (total if order[4] in ("paid", "refunded") else 0)
        if order[4] == "refunded":
            assert refunded == paid
    assert Counter(e["event_type"] for e in run.events)["payment_failed"] == 20


@pytest.mark.parametrize("count", [0, -1, 100001])
def test_invalid_session_counts(count):
    with pytest.raises(ValueError):
        generate(42, count)


def test_anomaly_fixture_order_duplicate_and_late():
    cases = {r["case"]: r["event"] for r in fixtures()}
    assert cases["normal"] == cases["duplicate"]
    assert cases["out_of_order"]["event_time"] < cases["normal_later"]["event_time"]
    assert datetime.fromisoformat(cases["late"]["ingest_time"]) > datetime.fromisoformat(
        cases["late"]["event_time"]
    )
    assert validate_event(cases["malformed"]) == ["event_time.invalid_utc"]
    assert all(not validate_event(e) for k, e in cases.items() if k != "malformed")
