"""Reconcile Debezium's initial snapshot and actual PostgreSQL mutations."""

import argparse
import json
import time
import uuid
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from psycopg import sql

from commerce_intelligence.producer.topics import bootstrap_servers
from commerce_intelligence.simulator.database import connect
from commerce_intelligence.simulator.generator import COLUMNS
from commerce_intelligence.streaming.cdc_connect import await_running, cdc_topics, register

ROOT = Path(__file__).resolve().parents[1]


def expected_keys() -> dict[str, set[str]]:
    """Read a fixed snapshot of all primary keys; do not run concurrent writers."""
    with connect(ROOT) as conn, conn.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        result = {}
        for table, columns in COLUMNS.items():
            cur.execute(
                sql.SQL("SELECT {} FROM {}").format(
                    sql.Identifier(columns[0]), sql.Identifier("public", table)
                )
            )
            result[table] = {row[0] for row in cur}
        return result


def read_message(client, timeout: float):
    message = client.poll(timeout)
    if message is None:
        return None
    if message.error():
        raise RuntimeError(f"CDC Kafka read failed: {message.error().code()}")
    table = message.topic().rsplit(".", 1)[1]
    key = json.loads(message.key())
    assert isinstance(key["schema"], dict)
    primary_key = key["payload"][COLUMNS[table][0]]
    envelope = json.loads(message.value()) if message.value() is not None else None
    if envelope is not None:
        assert isinstance(envelope["schema"], dict)
        assert envelope["payload"]["source"]["table"] == table
    return table, primary_key, envelope


def main() -> None:
    """Initial snapshot must match the database, then stream one QA product lifecycle."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        raise ValueError("Use a fresh output path")
    keys = expected_keys()
    client = Consumer(
        {
            "bootstrap.servers": bootstrap_servers(ROOT),
            "group.id": "qa-cdc-" + uuid.uuid4().hex,
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )
    marker = "qa-cdc-" + uuid.uuid4().hex
    try:
        starts = []
        for topic in cdc_topics().values():
            for part in range(3):
                tp = TopicPartition(topic, part)
                low, high = client.get_watermark_offsets(tp, timeout=10)
                if low != 0:
                    raise RuntimeError("Initial snapshot QA requires unexpired topic history")
                starts.append(TopicPartition(topic, part, low))
        client.assign(starts)
        register(ROOT)
        observed = set()
        snapshots = Counter()
        expected = {(table, key) for table, values in keys.items() for key in values}
        deadline = time.monotonic() + 120
        while not expected.issubset(observed) and time.monotonic() < deadline:
            row = read_message(client, 0.5)
            if row is None:
                continue
            table, key, envelope = row
            assert envelope is not None and envelope["payload"]["op"] == "r"
            assert envelope["payload"]["after"][COLUMNS[table][0]] == key
            observed.add((table, key))
            snapshots[table] += 1
        assert observed == expected, (len(observed), len(expected))
        assert sum(snapshots.values()) == len(expected), "Unexpected duplicate snapshot rows"
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO products(product_id,product_name,unit_price,currency) VALUES (%s,'CDC QA',3.25,'USD')",
                (marker,),
            )
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute("UPDATE products SET unit_price=4.50 WHERE product_id=%s", (marker,))
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM products WHERE product_id=%s", (marker,))
        ops = []
        values = []
        deadline = time.monotonic() + 90
        while len(ops) < 4 and time.monotonic() < deadline:
            row = read_message(client, 0.5)
            if row is None:
                continue
            table, key, envelope = row
            if key != marker:
                continue
            assert table == "products"
            if envelope is None:
                ops.append("tombstone")
                continue
            payload = envelope["payload"]
            ops.append(payload["op"])
            if payload["after"] is not None:
                values.append(payload["after"]["unit_price"])
            else:
                assert payload["before"]["product_id"] == marker
        assert ops == ["c", "u", "d", "tombstone"], ops
        assert values == ["3.25", "4.50"], values
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM products WHERE product_id=%s", (marker,))
            assert cur.fetchone()[0] == 0
        result = {
            "snapshot_rows": len(expected),
            "per_table": dict(sorted(snapshots.items())),
            "stream_ops": ops,
            "decimal_values": values,
            "status": await_running(ROOT),
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print("CDC_CONNECT_QA_PASS", json.dumps(result))
    finally:
        client.close()
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM products WHERE product_id=%s", (marker,))


if __name__ == "__main__":
    main()
