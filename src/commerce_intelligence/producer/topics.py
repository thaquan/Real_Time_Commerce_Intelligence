"""Explicit topic provisioning and drift checks for the local KRaft broker."""

import json
import os
from pathlib import Path

from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic


def bootstrap_servers(root: Path) -> str:
    """Resolve the host listener without exposing any other environment settings."""
    if address := os.getenv("KAFKA_BOOTSTRAP_SERVERS"):
        return address
    port = "19092"
    if (root / ".env").exists():
        for line in (root / ".env").read_text(encoding="utf-8-sig").splitlines():
            if line.startswith("KAFKA_PORT="):
                port = line.split("=", 1)[1].strip()
    return f"127.0.0.1:{os.getenv('KAFKA_PORT', port)}"


def topic_names(qa: bool = False) -> dict[str, str]:
    """Keep historical, synthetic and invalid records in separate namespaces."""
    prefix = "commerce.qa" if qa else "commerce"
    return {
        "ga4": f"{prefix}.ga4.events.v1",
        "sim": f"{prefix}.sim.events.v1",
        "invalid": f"{prefix}.invalid.v1",
    }


def topic_specs(root: Path, qa: bool = False) -> dict[str, dict]:
    """Load pinned retention, partitioning and message-size policy."""
    config = json.loads((root / "config/kafka_topics.json").read_text(encoding="utf-8"))
    return {
        name: {
            "partitions": config["partitions"],
            "replication_factor": config["replication_factor"],
            "config": {
                "cleanup.policy": "delete",
                "retention.ms": str(config["retention_ms"]),
                "retention.bytes": str(config["retention_bytes"]),
                "min.insync.replicas": "1",
                "max.message.bytes": str(
                    config["invalid_max_bytes" if source == "invalid" else "event_max_bytes"]
                ),
            },
        }
        for source, name in topic_names(qa).items()
    }


def ensure_topics(root: Path, servers: str, qa: bool = False) -> dict[str, dict]:
    """Create missing topics, verify actual settings and reject existing drift."""
    specs = topic_specs(root, qa)
    client = AdminClient({"bootstrap.servers": servers, "socket.timeout.ms": 10000})
    metadata = client.list_topics(timeout=15)
    missing = [
        NewTopic(
            name,
            num_partitions=spec["partitions"],
            replication_factor=spec["replication_factor"],
            config=spec["config"],
        )
        for name, spec in specs.items()
        if name not in metadata.topics
    ]
    if missing:
        futures = client.create_topics(missing, operation_timeout=20, request_timeout=30)
        for future in futures.values():
            future.result()
    metadata = client.list_topics(timeout=15)
    resources = [ConfigResource(ConfigResource.Type.TOPIC, name) for name in specs]
    configs = client.describe_configs(resources, request_timeout=20)
    result = {}
    for resource, future in configs.items():
        name = resource.name
        spec = specs[name]
        actual = metadata.topics[name]
        if actual.error is not None or len(actual.partitions) != spec["partitions"]:
            raise RuntimeError(f"Topic partition drift: {name}")
        if any(
            len(part.replicas) != spec["replication_factor"] or part.leader < 0
            for part in actual.partitions.values()
        ):
            raise RuntimeError(f"Topic replica or leader drift: {name}")
        entries = future.result()
        actual_config = {key: entries[key].value for key in spec["config"]}
        if actual_config != spec["config"]:
            raise RuntimeError(f"Topic configuration drift: {name}")
        result[name] = {**spec, "config": actual_config}
    return result
