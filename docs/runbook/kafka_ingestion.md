# Local Kafka ingestion

## Provisioning

Use the existing single-broker Kafka 4.0.2 KRaft Compose service. It binds its
external listener to loopback; internal containers use kafka:29092. PLAINTEXT
and replication factor 1 are development-only, not production security or HA.
Topic autocreation is disabled. No external access or paid infrastructure is
required.

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
docker compose up -d --wait --wait-timeout 180 kafka
.\.venv\Scripts\python.exe scripts/kafka_topics.py
.\.venv\Scripts\python.exe scripts/kafka_topics.py --qa
```

The three canonical topics are commerce.ga4.events.v1,
commerce.sim.events.v1 and commerce.invalid.v1. QA uses commerce.qa.* with
identical policy. Each has three partitions, replication factor 1,
48-hour retention and 256 MiB retention per partition (whichever limit is
reached first); the log segment cleanup schedule can delay physical deletion.
Invalid records have a larger message-size allowance for quarantine metadata.
Provisioning is idempotent and rejects drift rather than silently changing
existing topic settings. See config/kafka_topics.json. Do not delete persistent
Kafka volumes to rerun provisioning.

Use the explicit --bootstrap-servers option or KAFKA_BOOTSTRAP_SERVERS to
override the default local host listener. A named local Compose network and
loopback binding are the current development access boundary; no ACLs or
TLS are configured. Do not expose these services publicly.

Run the real broker tests with COMMERCE_TEST_KAFKA=1. The default CI suite
does not require a running broker.
