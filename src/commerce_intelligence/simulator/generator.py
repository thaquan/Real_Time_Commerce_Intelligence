"""Generate reproducible, source-isolated synthetic commerce transactions."""

import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from commerce_intelligence.quality.event_contract import validate_event

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
SCENARIOS = (
    "view_only",
    "cart_abandoned",
    "pending",
    "paid",
    "failed",
    "retried",
    "partial_refund",
    "full_refund",
)
COLUMNS = {
    "customers": ("customer_id", "created_at"),
    "products": ("product_id", "product_name", "unit_price", "currency"),
    "sessions": ("session_id", "customer_id", "started_at"),
    "orders": (
        "order_id",
        "session_id",
        "customer_id",
        "created_at",
        "status",
        "currency",
        "total_amount",
    ),
    "order_items": ("order_item_id", "order_id", "product_id", "quantity", "unit_price"),
    "payments": ("payment_id", "order_id", "attempted_at", "amount", "status"),
    "refunds": ("refund_id", "payment_id", "refunded_at", "amount"),
}


@dataclass
class CommerceRun:
    """A deterministic relational snapshot and its associated event history."""

    run_id: str
    rows: dict[str, list[tuple]]
    events: list[dict]


def generate(seed: int = 42, session_count: int = 80) -> CommerceRun:
    """Create linked synthetic events and rows, including all lifecycle cases."""
    if not 1 <= session_count <= 100_000:
        raise ValueError("session_count must be between 1 and 100000")
    rng = random.Random(seed)
    run_id = f"sim-commerce-{seed}-{session_count}"
    rows: dict[str, list[tuple]] = {table: [] for table in COLUMNS}
    events: list[dict] = []
    products = [
        (f"{run_id}-product-{i}", f"Product {i}", Decimal(rng.randint(500, 20000)) / 100, "USD")
        for i in range(1, 6)
    ]
    rows["products"].extend(products)
    for i in range(session_count):
        scenario = SCENARIOS[i % len(SCENARIOS)]
        now = START + timedelta(minutes=5 * i)
        customer = f"{run_id}-customer-{i // 2}"
        session = f"{run_id}-session-{i}"
        order = f"{run_id}-order-{i}"
        if i % 2 == 0:
            rows["customers"].append((customer, now))
        rows["sessions"].append((session, customer, now))
        seq = 0

        def emit(
            name: str,
            second: int,
            *,
            now=now,
            session=session,
            customer=customer,
            **payload: object,
        ) -> None:
            nonlocal seq
            ts = (now + timedelta(seconds=second)).isoformat()
            event = {
                "source_system": "sim",
                "schema_version": 1,
                "event_id": f"{session}-event-{seq}",
                "event_type": name,
                "event_time": ts,
                "replay_event_time": ts,
                "ingest_time": ts,
                "user_id": customer,
                "session_id": session,
                "payload": payload,
                "run_id": run_id,
            }
            if validate_event(event):
                raise ValueError("Generated event violates contract")
            events.append(event)
            seq += 1

        chosen = rng.sample(products, k=rng.randint(1, 3))
        items = [(p[0], rng.randint(1, 3), p[2]) for p in chosen]
        total = sum((qty * price for _, qty, price in items), Decimal("0.00"))
        payload_items = [
            {"item_id": product, "quantity": qty, "unit_price": f"{price:.2f}"}
            for product, qty, price in items
        ]
        emit("session_start", 0)
        emit("view_item", 1, item_id=items[0][0])
        if scenario == "view_only":
            continue
        emit("add_to_cart", 2, items=payload_items)
        if scenario == "cart_abandoned":
            continue
        emit("begin_checkout", 3, items=payload_items)
        status = {
            "pending": "pending",
            "failed": "cancelled",
            "full_refund": "refunded",
        }.get(scenario, "paid")
        rows["orders"].append(
            (order, session, customer, now + timedelta(seconds=4), status, "USD", total)
        )
        for j, (product, qty, price) in enumerate(items):
            rows["order_items"].append((f"{order}-item-{j}", order, product, qty, price))
        common = {"order_id": order, "currency": "USD", "value": f"{total:.2f}"}
        emit("order_created", 4, **common, items=payload_items)
        if scenario == "pending":
            continue
        if scenario in ("failed", "retried"):
            failed_id = f"{order}-payment-0"
            rows["payments"].append((failed_id, order, now + timedelta(seconds=5), total, "failed"))
            emit("payment_failed", 5, **common, payment_id=failed_id)
            if scenario == "failed":
                emit("order_cancelled", 6, order_id=order)
                continue
        payment = f"{order}-payment-1"
        rows["payments"].append((payment, order, now + timedelta(seconds=7), total, "succeeded"))
        emit("payment_succeeded", 7, **common, payment_id=payment)
        emit("purchase", 8, **common, items=payload_items, payment_id=payment)
        if scenario in ("partial_refund", "full_refund"):
            refund = total if scenario == "full_refund" else (total / 2).quantize(Decimal("0.01"))
            refund_id = f"{payment}-refund-0"
            rows["refunds"].append((refund_id, payment, now + timedelta(seconds=9), refund))
            emit(
                "refund",
                9,
                order_id=order,
                payment_id=payment,
                refund_id=refund_id,
                currency="USD",
                value=f"{refund:.2f}",
            )
    return CommerceRun(run_id, rows, events)
