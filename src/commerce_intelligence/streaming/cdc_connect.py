"""Explicit CDC topics and idempotent Debezium Connect registration."""

import json
import os
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from commerce_intelligence.producer.topics import bootstrap_servers
from commerce_intelligence.simulator.database import connect
from commerce_intelligence.streaming.cdc_postgres import PUBLICATION, ROLE, SLOT, TABLES, password

NAME = "commerce-postgres"
PREFIX = "commerce.cdc"
SECRET_REFERENCE = "${file:/run/commerce-cdc.properties:password}"


def cdc_topics() -> dict[str, str]:
    """Map each source table to its fixed Kafka topic."""
    return {table: f"{PREFIX}.public.{table}" for table in TABLES}


def prepare_secret(root: Path) -> None:
    """Create the worker-mounted properties file without exposing its contents."""
    path = root / ".env.cdc"
    content = "password=" + password(root) + "\n"
    if path.exists() and path.read_text(encoding="ascii") != content:
        raise RuntimeError("Existing Connect password file differs")
    if not path.exists():
        with path.open("x", encoding="ascii") as stream:
            stream.write(content)


def ensure_cdc_topics(root: Path) -> None:
    """Create and verify single-broker topic policies; preserve existing offsets."""
    client = AdminClient({"bootstrap.servers": bootstrap_servers(root)})
    specs = {
        topic: (
            3,
            {
                "cleanup.policy": "delete",
                "retention.ms": "172800000",
                "retention.bytes": "268435456",
            },
        )
        for topic in cdc_topics().values()
    }
    for kind, partitions in (("config", 1), ("offset", 3), ("status", 3)):
        specs[f"commerce.connect.{kind}"] = (
            partitions,
            {"cleanup.policy": "compact", "retention.ms": "-1", "retention.bytes": "-1"},
        )
    existing = client.list_topics(timeout=15).topics
    missing = [
        NewTopic(name, num_partitions=n, replication_factor=1, config=cfg)
        for name, (n, cfg) in specs.items()
        if name not in existing
    ]
    if missing:
        for future in client.create_topics(missing, request_timeout=30).values():
            future.result()
    actual = client.list_topics(timeout=15).topics
    resources = [ConfigResource(ConfigResource.Type.TOPIC, name) for name in specs]
    for resource, future in client.describe_configs(resources, request_timeout=20).items():
        name = resource.name
        n, cfg = specs[name]
        metadata = actual[name]
        if metadata.error is not None or len(metadata.partitions) != n:
            raise RuntimeError(f"CDC topic partition drift: {name}")
        if any(len(p.replicas) != 1 or p.leader < 0 for p in metadata.partitions.values()):
            raise RuntimeError(f"CDC topic replica drift: {name}")
        entries = future.result()
        if any(entries[key].value != value for key, value in cfg.items()):
            raise RuntimeError(f"CDC topic configuration drift: {name}")


def connector_config(database: str) -> dict[str, str]:
    """Use schema-enabled JSON and exact decimal strings."""
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": ROLE,
        "database.password": SECRET_REFERENCE,
        "database.dbname": database,
        "topic.prefix": PREFIX,
        "plugin.name": "pgoutput",
        "publication.name": PUBLICATION,
        "publication.autocreate.mode": "disabled",
        "slot.name": SLOT,
        "slot.drop.on.stop": "false",
        "table.include.list": ",".join(f"public.{table}" for table in TABLES),
        "snapshot.mode": "initial",
        "decimal.handling.mode": "string",
        "tombstones.on.delete": "true",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "true",
        "value.converter.schemas.enable": "true",
        "errors.tolerance": "none",
    }


def connect_url(root: Path) -> str:
    """Use the existing loopback Connect listener."""
    port = "18083"
    if (root / ".env").exists():
        for line in (root / ".env").read_text(encoding="utf-8-sig").splitlines():
            if line.startswith("CONNECT_PORT="):
                port = line.split("=", 1)[1].strip()
    return f"http://127.0.0.1:{os.getenv('CONNECT_PORT', port)}"


def request(root: Path, path: str, method: str = "GET", data=None):
    """Never print connector configuration or errors containing credentials."""
    body = json.dumps(data).encode() if data is not None else None
    req = Request(
        connect_url(root) + path,
        data=body,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(req, timeout=20) as response:
            raw = response.read()
            return json.loads(raw) if raw else None
    except HTTPError as exc:
        if exc.code == 404:
            return None
        raise RuntimeError(f"Connect request failed with HTTP {exc.code}") from None


def register(root: Path) -> None:
    """Create once; reject config drift rather than resetting a connector."""
    with connect(root) as conn:
        config = connector_config(conn.info.dbname)
    existing = request(root, f"/connectors/{NAME}/config")
    if existing is None:
        request(root, "/connectors", "POST", {"name": NAME, "config": config})
    elif any(existing.get(key) != value for key, value in config.items()):
        raise RuntimeError("Existing CDC connector config differs")
    await_running(root)


def await_running(root: Path, timeout: int = 90) -> dict:
    """Wait for the connector and exactly one task to report RUNNING."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        data = request(root, f"/connectors/{NAME}/status")
        if data is not None:
            states = [task["state"] for task in data["tasks"]]
            state = data["connector"]["state"]
            if state == "FAILED" or "FAILED" in states:
                raise RuntimeError("CDC connector or task failed; inspect local Connect logs")
            if state == "RUNNING" and states == ["RUNNING"]:
                return {"connector": state, "tasks": states}
        time.sleep(1)
    raise TimeoutError("Connector did not become running")
