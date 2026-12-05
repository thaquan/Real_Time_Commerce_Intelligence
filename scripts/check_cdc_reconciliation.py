"""Compare all current CDC rows and cashflow to a quiescent PostgreSQL snapshot."""

import argparse
import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from psycopg import sql

from commerce_intelligence.serving.clickhouse_http import ClickHouse
from commerce_intelligence.simulator.database import connect
from commerce_intelligence.simulator.generator import COLUMNS

ROOT = Path(__file__).resolve().parents[1]


def host_client(database: str) -> ClickHouse:
    """Read local credentials without printing them."""
    env = dict(
        line.split("=", 1)
        for line in (ROOT / ".env").read_text(encoding="utf-8-sig").splitlines()
        if "=" in line and not line.startswith("#")
    )
    return ClickHouse(
        "http://127.0.0.1:" + env.get("CLICKHOUSE_HTTP_PORT", "18123"),
        database,
        env["CLICKHOUSE_USER"],
        env["CLICKHOUSE_PASSWORD"],
    )


def comparable(value, reference):
    """Convert Debezium decimal strings and zoned timestamps to source types."""
    if isinstance(reference, Decimal):
        return Decimal(value)
    if isinstance(reference, datetime):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    if type(value) is not type(reference):
        raise AssertionError("CDC value type mismatch")
    return value


def reconcile(client: ClickHouse) -> dict:
    """Check full row equality and the signed ledger at an explicit quiet cutoff."""
    actual = {}
    for row in client.rows("SELECT table_name, primary_key, row_json FROM cdc_current"):
        key = (row["table_name"], row["primary_key"])
        assert key not in actual
        actual[key] = json.loads(row["row_json"])
    counts = {}
    expected_ledger = {}
    with connect(ROOT) as conn, conn.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SELECT pg_current_wal_lsn()::text")
        cutoff = cur.fetchone()[0]
        for table, columns in COLUMNS.items():
            cur.execute(
                sql.SQL("SELECT {} FROM {}").format(
                    sql.SQL(",").join(map(sql.Identifier, columns)), sql.Identifier("public", table)
                )
            )
            rows = cur.fetchall()
            counts[table] = len(rows)
            for values in rows:
                source = dict(zip(columns, values, strict=True))
                current = actual.pop((table, values[0]))
                assert set(current) == set(source)
                assert all(comparable(current[k], v) == v for k, v in source.items()), table
        assert not actual, "Extra current CDC rows"
        cur.execute("""SELECT 'payment', p.payment_id, p.order_id, o.currency, p.amount
                     FROM payments p JOIN orders o USING(order_id) WHERE p.status='succeeded'
                     UNION ALL
                     SELECT 'refund', r.refund_id, p.order_id, o.currency, -r.amount
                     FROM refunds r JOIN payments p USING(payment_id)
                     JOIN orders o USING(order_id) WHERE p.status='succeeded'""")
        for kind, tx, order, currency, amount in cur:
            expected_ledger[kind, tx] = (order, currency, amount)
        cur.execute("SELECT status,count(*) FROM orders GROUP BY status")
        statuses = dict(cur.fetchall())
    observed = {}
    for row in client.rows(
        "SELECT transaction_type,transaction_id,order_id,currency,toString(signed_amount) AS amount FROM transaction_ledger"
    ):
        key = (row["transaction_type"], row["transaction_id"])
        assert key not in observed
        observed[key] = (row["order_id"], row["currency"], Decimal(row["amount"]))
    assert observed == expected_ledger
    assert (
        dict(
            (r["status"], int(r["n"]))
            for r in client.rows("SELECT status,count() AS n FROM orders_latest GROUP BY status")
        )
        == statuses
    )
    totals = {}
    for row in client.rows(
        "SELECT currency,toString(paid) AS paid,toString(refunded) AS refunded,toString(net) AS net,payment_count,refund_count FROM cdc_cashflow"
    ):
        currency = row["currency"]
        payments = [
            v[2] for k, v in expected_ledger.items() if k[0] == "payment" and v[1] == currency
        ]
        refunds = [
            v[2] for k, v in expected_ledger.items() if k[0] == "refund" and v[1] == currency
        ]
        paid, refunded = sum(payments, Decimal(0)), -sum(refunds, Decimal(0))
        assert (Decimal(row["paid"]), Decimal(row["refunded"]), Decimal(row["net"])) == (
            paid,
            refunded,
            paid - refunded,
        )
        assert (int(row["payment_count"]), int(row["refund_count"])) == (
            len(payments),
            len(refunds),
        )
        totals[currency] = {
            "paid": str(paid),
            "refunded": str(refunded),
            "net": str(paid - refunded),
            "payments": len(payments),
            "refunds": len(refunds),
        }
    assert set(totals) == {v[1] for v in expected_ledger.values()}
    return {
        "quiet_postgres_wal_cutoff": cutoff,
        "rows": sum(counts.values()),
        "per_table": counts,
        "order_statuses": statuses,
        "ledger_rows": len(observed),
        "cashflow": totals,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Use a fresh evidence path")
    client = host_client(args.database)
    client.initialize(ROOT / "sql/clickhouse/cdc")
    result = reconcile(client)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print("CDC_RECONCILIATION_PASS", json.dumps(result))


if __name__ == "__main__":
    main()
