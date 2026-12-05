"""Exercise a real connector outage, committed changes and transaction rollback."""

import argparse
import json
import subprocess
import time
import uuid
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from commerce_intelligence.producer.topics import bootstrap_servers
from commerce_intelligence.simulator.database import connect
from commerce_intelligence.streaming.cdc_connect import await_running, cdc_topics
from commerce_intelligence.streaming.cdc_postgres import status

ROOT = Path(__file__).resolve().parents[1]


def compose(*args: str) -> None:
    """Operate only on the existing connector service; preserve its offsets."""
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, timeout=180)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Use a new proof path")
    await_running(ROOT)
    topic = cdc_topics()["products"]
    marker = "qa-recovery-" + uuid.uuid4().hex
    rolled_back = marker + "-rollback"
    client = Consumer(
        {
            "bootstrap.servers": bootstrap_servers(ROOT),
            "group.id": marker,
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )
    offline = False
    try:
        starts = []
        for part in range(3):
            tp = TopicPartition(topic, part)
            _, high = client.get_watermark_offsets(tp, timeout=10)
            starts.append(TopicPartition(topic, part, high))
        client.assign(starts)
        initial = status(ROOT)
        compose("stop", "connect")
        offline = True
        stopped = status(ROOT)
        assert stopped["active"] is False
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO products(product_id,product_name,unit_price,currency) VALUES (%s,'CDC recovery QA',10.00,'USD')",
                (marker,),
            )
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute("UPDATE products SET unit_price=11.25 WHERE product_id=%s", (marker,))
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute("UPDATE products SET unit_price=12.50 WHERE product_id=%s", (marker,))
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO products(product_id,product_name,unit_price,currency) VALUES (%s,'CDC rollback QA',99.00,'USD')",
                (rolled_back,),
            )
            conn.rollback()
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM products WHERE product_id=%s", (marker,))
            assert cur.rowcount == 1
        lagged = status(ROOT)
        assert lagged["active"] is False
        assert lagged["unconfirmed_bytes"] > stopped["unconfirmed_bytes"]
        for tp in starts:
            _, high = client.get_watermark_offsets(tp, timeout=10)
            assert high == tp.offset, "Unexpected concurrent product writer"
        compose("up", "-d", "--wait", "--wait-timeout", "120", "connect")
        offline = False
        running = await_running(ROOT)
        observed, prices, lsns = [], [], []
        deadline = time.monotonic() + 90
        while len(observed) < 5 and time.monotonic() < deadline:
            msg = client.poll(0.5)
            if msg is None:
                continue
            assert msg.error() is None
            key = json.loads(msg.key())["payload"]["product_id"]
            assert key != rolled_back, "Rolled-back transaction leaked into CDC"
            assert key == marker, "Unexpected concurrent product writer"
            if msg.value() is None:
                observed.append("tombstone")
                continue
            payload = json.loads(msg.value())["payload"]
            observed.append(payload["op"])
            lsns.append(payload["source"]["lsn"])
            if payload["after"] is not None:
                prices.append(payload["after"]["unit_price"])
        assert observed == ["c", "u", "u", "d", "tombstone"], observed
        assert prices == ["10.00", "11.25", "12.50"], prices
        assert lsns == sorted(lsns)
        # All arrivals in the controlled outage must be accounted for.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            msg = client.poll(0.5)
            if msg is not None:
                raise AssertionError("Unexpected extra CDC record during quiet QA")
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            recovered = status(ROOT)
            if recovered["active"] and recovered["unconfirmed_bytes"] < lagged["unconfirmed_bytes"]:
                break
            time.sleep(1)
        else:
            raise AssertionError("Replication slot lag did not recover")
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM products WHERE product_id IN (%s,%s)", (marker, rolled_back)
            )
            assert cur.fetchone()[0] == 0
        result = {
            "operations": observed,
            "prices": prices,
            "rollback_absent": True,
            "snapshot_repeated": False,
            "connector": running,
            "initial": initial,
            "stopped": stopped,
            "offline_wal": lagged,
            "recovered": recovered,
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print("CDC_RECOVERY_QA_PASS", json.dumps(result), flush=True)
    finally:
        client.close()
        if offline:
            compose("up", "-d", "--wait", "--wait-timeout", "120", "connect")
        with connect(ROOT) as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM products WHERE product_id IN (%s,%s)", (marker, rolled_back))


if __name__ == "__main__":
    main()
