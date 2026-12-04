import os
from copy import deepcopy
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from commerce_intelligence.simulator.database import connect, persist
from commerce_intelligence.simulator.generator import generate

ROOT = Path(__file__).resolve().parents[2]
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.getenv("COMMERCE_TEST_POSTGRES") != "1", reason="local PostgreSQL opt-in"
    ),
]


def test_real_postgres_referential_financial_and_rollback():
    run = generate(42, 80)
    with connect(ROOT) as db:
        persist(db, ROOT, run)
        persist(db, ROOT, run)
        with db.transaction(), db.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM orders WHERE order_id LIKE %s", (run.run_id + "-%",)
            )
            assert cursor.fetchone()[0] == 60
            cursor.execute((ROOT / "sql/oltp/002_invariants.sql").read_text())
            assert cursor.fetchall() == []
            cursor.execute(
                "SELECT SUM(amount) FROM payments WHERE status = 'succeeded' AND payment_id LIKE %s",
                (run.run_id + "-%",),
            )
            paid = sum(p[3] for p in run.rows["payments"] if p[-1] == "succeeded")
            assert cursor.fetchone()[0] == paid
            cursor.execute(
                "SELECT SUM(amount) FROM refunds WHERE refund_id LIKE %s", (run.run_id + "-%",)
            )
            assert cursor.fetchone()[0] == sum(r[3] for r in run.rows["refunds"])
        invalid = generate(987654, 8)
        altered = deepcopy(invalid)
        row = altered.rows["refunds"][0]
        altered.rows["refunds"][0] = (*row[:-1], Decimal("99999999.00"))
        with pytest.raises(ValueError, match="invariants"):
            persist(db, ROOT, altered)
        with db.transaction(), db.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM orders WHERE order_id LIKE %s", (invalid.run_id + "-%",)
            )
            assert cursor.fetchone()[0] == 0
        invalid = generate(987655, 8)
        row = invalid.rows["order_items"][0]
        invalid.rows["order_items"][0] = (row[0], "missing-order", *row[2:])
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            persist(db, ROOT, invalid)
        with db.transaction(), db.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM customers WHERE customer_id LIKE %s", (invalid.run_id + "-%",)
            )
            assert cursor.fetchone()[0] == 0
