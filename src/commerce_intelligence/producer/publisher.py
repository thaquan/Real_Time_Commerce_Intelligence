"""Bounded asynchronous Kafka publishing with delivery reconciliation."""

import time
from collections import Counter
from collections.abc import Iterable
from itertools import islice
from pathlib import Path

from confluent_kafka import Producer

from commerce_intelligence.producer.rate import RateLimiter
from commerce_intelligence.producer.records import Record, prepare_record
from commerce_intelligence.producer.topics import topic_names


class KafkaPublisher:
    """Publish idempotently within a producer session and verify every acknowledgement."""

    def __init__(self, servers: str, qa: bool = False):
        self.topics = topic_names(qa)
        self.producer = Producer(
            {
                "bootstrap.servers": servers,
                "enable.idempotence": True,
                "acks": "all",
                "max.in.flight.requests.per.connection": 5,
                "delivery.timeout.ms": 30000,
                "request.timeout.ms": 10000,
                "linger.ms": 10,
                "batch.num.messages": 1000,
                "compression.type": "zstd",
                "message.max.bytes": 2097152,
                "queue.buffering.max.messages": 10000,
                "queue.buffering.max.kbytes": 16384,
                "allow.auto.create.topics": False,
            }
        )
        self.submitted: Counter = Counter()
        self.delivered: Counter = Counter()
        self.failures: Counter = Counter()

    def _delivery(self, error, message) -> None:
        if error is not None:
            self.failures[error.code()] += 1
        else:
            self.delivered[message.topic()] += 1

    def send(self, record: Record) -> None:
        """Enqueue with bounded backpressure and fail visibly on delivery errors."""
        topic = self.topics[record.route]
        deadline = time.monotonic() + 30
        while True:
            if self.failures:
                raise RuntimeError(f"Kafka delivery failed: {dict(self.failures)}")
            try:
                self.producer.produce(
                    topic, key=record.key, value=record.value, on_delivery=self._delivery
                )
                self.submitted[topic] += 1
                break
            except BufferError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Kafka producer queue did not drain") from None
                self.producer.poll(0.1)
        self.producer.poll(0)

    def finish(self) -> dict:
        """Flush pending deliveries and return counts only when all are accounted for."""
        remaining = self.producer.flush(35)
        if remaining or self.failures or self.submitted != self.delivered:
            raise RuntimeError(
                f"Unconfirmed Kafka deliveries: pending={remaining}, errors={dict(self.failures)}"
            )
        return {
            "submitted": sum(self.submitted.values()),
            "delivered": sum(self.delivered.values()),
            "topics": dict(sorted(self.delivered.items())),
        }


def publish_lines(
    publisher: KafkaPublisher,
    lines: Iterable[bytes],
    name: str,
    expected_source: str | None = None,
    limit: int | None = None,
    rate: float | None = None,
) -> dict:
    """Publish a JSONL input lazily; each physical line is accounted for."""
    if limit is not None and limit < 1:
        raise ValueError("limit must be positive")
    limiter = RateLimiter(rate) if rate is not None else None
    started = time.monotonic()
    for number, raw in enumerate(islice(lines, limit), 1):
        if limiter is not None:
            limiter.wait()
        publisher.send(
            prepare_record(
                raw.rstrip(b"\r\n"), {"kind": "file", "name": name, "line": number}, expected_source
            )
        )
    result = publisher.finish()
    if rate is not None:
        elapsed = time.monotonic() - started
        result.update(
            {
                "target_rate": rate,
                "elapsed_seconds": elapsed,
                "events_per_second": result["delivered"] / elapsed if elapsed > 0 else 0.0,
            }
        )
    return result


def publish_file(
    publisher: KafkaPublisher,
    path: Path,
    expected_source: str | None = None,
    limit: int | None = None,
    rate: float | None = None,
) -> dict:
    """Send a local replay or simulator export without loading the entire file."""
    with path.open("rb") as stream:
        return publish_lines(publisher, stream, path.name, expected_source, limit, rate)
