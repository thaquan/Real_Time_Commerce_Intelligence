from pathlib import Path

from commerce_intelligence.producer.topics import bootstrap_servers, topic_names, topic_specs

ROOT = Path(__file__).resolve().parents[2]


def test_topics_are_versioned_and_isolated():
    live, qa = topic_names(), topic_names(True)
    assert set(live) == set(qa) == {"ga4", "sim", "invalid"}
    assert not set(live.values()) & set(qa.values())
    assert all(name.endswith(".v1") for name in (*live.values(), *qa.values()))
    specs = topic_specs(ROOT)
    assert all(
        spec["partitions"] == 3 and spec["replication_factor"] == 1 for spec in specs.values()
    )
    assert all(spec["config"]["retention.ms"] == "172800000" for spec in specs.values())
    assert int(specs[live["invalid"]]["config"]["max.message.bytes"]) > int(
        specs[live["ga4"]]["config"]["max.message.bytes"]
    )


def test_host_listener_is_configurable(tmp_path, monkeypatch):
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    monkeypatch.delenv("KAFKA_PORT", raising=False)
    assert bootstrap_servers(tmp_path) == "127.0.0.1:19092"
    (tmp_path / ".env").write_text("KAFKA_PORT=29093\n")
    assert bootstrap_servers(tmp_path) == "127.0.0.1:29093"
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:12345")
    assert bootstrap_servers(tmp_path) == "127.0.0.1:12345"
