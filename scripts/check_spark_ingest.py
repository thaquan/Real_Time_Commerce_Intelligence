"""Prepare an isolated Kafka fixture or verify the Spark classified output."""

import argparse
import base64
import json
import re
from datetime import datetime
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition

from commerce_intelligence.producer.records import event_key, json_bytes
from commerce_intelligence.producer.topics import bootstrap_servers, ensure_topics, topic_names
from commerce_intelligence.simulator.generator import generate

ROOT = Path(__file__).resolve().parents[1]


def prepare(directory: Path, ga4_input: Path | None) -> None:
    """Capture current high watermarks and send valid and intentionally invalid QA records."""
    directory.mkdir(parents=True, exist_ok=False)
    servers = bootstrap_servers(ROOT)
    ensure_topics(ROOT, servers, True)
    names = topic_names(True)
    topics = [names["sim"], names["ga4"]]
    client = Consumer(
        {"bootstrap.servers": servers, "group.id": directory.name, "enable.auto.commit": False}
    )
    try:
        starts = {
            topic: {
                str(part): client.get_watermark_offsets(TopicPartition(topic, part), timeout=10)[1]
                for part in range(3)
            }
            for topic in topics
        }
    finally:
        client.close()
    sim = generate(40401, 8).events[:12]
    if ga4_input is not None:
        with ga4_input.open("rb") as stream:
            ga4 = [json.loads(next(stream)) for _ in range(12)]
        if any(event["source_system"] != "ga4" for event in ga4):
            raise ValueError("Expected GA4 replay input")
    else:
        # Explicitly synthetic GA4-shaped fixtures, not historical source acquisition.
        ga4 = [
            {**event, "source_system": "ga4", "event_id": f"qa-ga4-{index}"}
            for index, event in enumerate(sim)
        ]
    items = [(names["ga4"], event_key(e), json_bytes(e), "valid", e["event_id"], []) for e in ga4]
    items += [(names["sim"], event_key(e), json_bytes(e), "valid", e["event_id"], []) for e in sim]
    items += [
        (names["sim"], b"bad", b"not-json", "invalid", None, ["json.invalid"]),
        (names["sim"], b"wrong", json_bytes(sim[0]), "invalid", None, ["record.key_mismatch"]),
        (
            names["sim"],
            event_key(ga4[0]),
            json_bytes(ga4[0]),
            "invalid",
            None,
            ["source_system.topic_mismatch"],
        ),
        (names["sim"], b"null", None, "invalid", None, ["record.null_value"]),
    ]
    producer = Producer({"bootstrap.servers": servers, "enable.idempotence": True, "acks": "all"})
    expected = []

    def callback(route, eid, errors, value):
        def ack(err, msg):
            if err is not None:
                raise RuntimeError("QA delivery failed")
            expected.append(
                {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "route": route,
                    "event_id": eid,
                    "errors": errors,
                    "raw_base64": base64.b64encode(value).decode() if value is not None else None,
                }
            )

        return ack

    for topic, key, value, route, eid, errors in items:
        producer.produce(
            topic, key=key, value=value, on_delivery=callback(route, eid, errors, value)
        )
    if producer.flush(20) or len(expected) != len(items):
        raise RuntimeError("Unconfirmed fixture delivery")
    (directory / "fixture.json").write_text(
        json.dumps({"topics": topics, "starts": starts, "expected": expected}), encoding="utf-8"
    )
    (directory / "starts.json").write_text(json.dumps(starts), encoding="utf-8")
    print(
        json.dumps(
            {
                "run": directory.name,
                "acknowledged": len(expected),
                "ga4": "real_replay" if ga4_input else "synthetic_fixture",
            }
        )
    )


def verify(directory: Path) -> None:
    """Compare broker acknowledgement coordinates and raw bytes to Spark's output."""
    expected = json.loads((directory / "fixture.json").read_text(encoding="utf-8"))["expected"]
    index = {(row["topic"], row["partition"], row["offset"]): row for row in expected}
    assert len(index) == len(expected)
    counts = {"valid": 0, "invalid": 0}
    for path in (directory / "classified").glob("route=*/part-*.json"):
        route = path.parent.name.split("=", 1)[1]
        for line in path.read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            original = index.pop((row["topic"], row["partition"], row["offset"]))
            assert route == original["route"]
            assert row["errors"] == original["errors"]
            raw = row.get("raw_base64")
            expected_raw = original["raw_base64"]
            assert (raw is None) == (expected_raw is None)
            if raw is not None:
                assert base64.b64decode(raw) == base64.b64decode(expected_raw)
            assert row.get("event_id") == original["event_id"]
            if route == "valid":
                event = json.loads(base64.b64decode(original["raw_base64"]))
                for field in (
                    "source_system",
                    "schema_version",
                    "event_type",
                    "user_id",
                    "session_id",
                    "run_id",
                ):
                    assert row.get(field) == event[field]
                for field in ("event_time", "replay_event_time", "ingest_time"):
                    assert datetime.fromisoformat(row[field].replace("Z", "+00:00")) == (
                        datetime.fromisoformat(event[field].replace("Z", "+00:00"))
                    )
                assert json.loads(row["payload_json"]) == event["payload"]
            counts[route] += 1
    assert not index, "Missing Kafka coordinates"
    assert counts == {"valid": 24, "invalid": 4}
    print("SPARK_INGEST_QA_PASS", json.dumps(counts))


def main() -> None:
    """Use a fresh run name and do not run concurrent QA producers."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "verify"))
    parser.add_argument("--run", required=True)
    parser.add_argument("--ga4-input", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", args.run):
        parser.error("Invalid run name")
    directory = ROOT / "data/exports/spark" / args.run
    if args.action == "prepare":
        prepare(directory, args.ga4_input)
    else:
        verify(directory)


if __name__ == "__main__":
    main()
