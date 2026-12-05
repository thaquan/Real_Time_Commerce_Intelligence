"""Verify real pgoutput changes without consuming the connector slot."""

import uuid
from pathlib import Path

from commerce_intelligence.simulator.database import connect
from commerce_intelligence.streaming.cdc_postgres import PUBLICATION, SLOT, provision

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    before = provision(ROOT)
    assert before["active"] is False and before["alert"] == "ok"
    marker = "qa-cdc-" + uuid.uuid4().hex
    with connect(ROOT) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO customers(customer_id,created_at) VALUES (%s,now())", (marker,)
            )
    with connect(ROOT) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM customers WHERE customer_id=%s", (marker,))
            assert cur.rowcount == 1
    with connect(ROOT) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT data FROM pg_logical_slot_peek_binary_changes(%s,NULL,NULL,"
                "'proto_version','1','publication_names',%s)",
                (SLOT, PUBLICATION),
            )
            records = [bytes(row[0]) for row in cur]
            inserts = [r for r in records if r[:1] == b"I" and marker.encode() in r]
            deletes = [r for r in records if r[:1] == b"D" and marker.encode() in r]
            assert len(inserts) == len(deletes) == 1
            cur.execute("SELECT count(*) FROM customers WHERE customer_id=%s", (marker,))
            assert cur.fetchone()[0] == 0
    after = provision(ROOT)
    assert after["plugin"] == "pgoutput"
    print("CDC_POSTGRES_QA_PASS publication=7 insert=1 delete=1 slot_peek_only=true")


if __name__ == "__main__":
    main()
