"""Normalize Debezium pgoutput records without external service dependencies."""

import hashlib
import json
from decimal import Decimal, InvalidOperation

from commerce_intelligence.simulator.generator import COLUMNS

TOPICS = {f"commerce.cdc.public.{table}": table for table in COLUMNS}
MONEY = {"unit_price", "total_amount", "amount"}


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value
    return result


def _reject_constant(value):
    raise ValueError("Non-finite JSON number")


def _decode(raw):
    return json.loads(bytes(raw), object_pairs_hook=_object, parse_constant=_reject_constant)


def _encode(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )


def _envelope(raw):
    record = _decode(raw)
    if not isinstance(record, dict) or not isinstance(record.get("schema"), dict):
        raise ValueError("Missing Connect schema")
    payload = record.get("payload")
    if not isinstance(payload, dict):
        raise ValueError("Missing Connect payload")
    return payload


def normalize(topic: str, key: bytes | None, value: bytes | None) -> dict:
    """Validate identity, operation, exact money and version; keep tombstones audit-only."""
    table = TOPICS.get(topic)
    if table is None:
        return {"route": "invalid", "error": "unknown_topic"}
    try:
        fields = COLUMNS[table]
        identity = _envelope(key)
        if set(identity) != {fields[0]}:
            raise ValueError("Invalid key shape")
        primary = identity[fields[0]]
        if not isinstance(primary, str) or not primary:
            raise ValueError("Invalid primary key")
        base = {"table_name": table, "primary_key": primary}
        if value is None:
            return {**base, "route": "tombstone", "operation": "tombstone"}
        payload = _envelope(value)
        source = payload["source"]
        op = payload["op"]
        if (
            source["connector"] != "postgresql"
            or source["name"] != "commerce.cdc"
            or source["schema"] != "public"
            or source["table"] != table
        ):
            raise ValueError("Source/topic mismatch")
        if op not in ("r", "c", "u", "d"):
            raise ValueError("Unsupported operation")
        lsn = source["lsn"]
        if type(lsn) is not int or not 0 <= lsn < 2**63:
            raise ValueError("Invalid LSN")
        stamp = source["ts_us"]
        if type(stamp) is not int or stamp < 0:
            raise ValueError("Invalid source timestamp")
        after = payload["after"]
        before = payload["before"]
        if op == "d":
            if (
                after is not None
                or not isinstance(before, dict)
                or before.get(fields[0]) != primary
            ):
                raise ValueError("Invalid delete")
        else:
            if (
                not isinstance(after, dict)
                or set(after) != set(fields)
                or after[fields[0]] != primary
            ):
                raise ValueError("Invalid after image")
            for field in MONEY.intersection(fields):
                amount = after[field]
                if not isinstance(amount, str):
                    raise ValueError("Money must be a decimal string")
                number = Decimal(amount)
                if (
                    not number.is_finite()
                    or number < 0
                    or number >= Decimal("10000000000000000")
                    or number.as_tuple().exponent < -2
                ):
                    raise ValueError("Invalid money")
        if (op == "r") != (
            str(source["snapshot"]).lower()
            in ("true", "last", "first", "first_in_data_collection", "last_in_data_collection")
        ):
            raise ValueError("Snapshot flag mismatch")
        return {
            **base,
            "route": "valid",
            "operation": op,
            "source_lsn": lsn,
            "source_ts_us": stamp,
            "snapshot_rank": int(op != "r"),
            "row_json": _encode(after) if after is not None else "",
            "record_hash": hashlib.sha256(bytes(value)).hexdigest(),
        }
    except (ValueError, TypeError, KeyError, InvalidOperation, OverflowError, AttributeError):
        return {"route": "invalid", "error": "invalid_cdc_envelope"}
