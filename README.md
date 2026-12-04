# Real-time Commerce Intelligence

Portfolio project: near-real-time event processing and customer analytics. Historical GA4 replay, UCI independent case study, and synthetic CDC are separate sources.

## Local quickstart
Requirements: Docker Desktop Linux engine / Compose, Git. Run `powershell -ExecutionPolicy RemoteSigned -File scripts/bootstrap.ps1` then `docker compose --profile core up -d --wait --wait-timeout 300`. Use `scripts/smoke.ps1` to check the services. Stop using `docker compose --profile core --profile cdc --profile observability down` (preserves volumes). Do not use `down -v` unless intentional data deletion.

Free-first: no paid cloud services or billing activation in current scope. Development services are not production-hardened.

## Development checks

Run `python -m venv .venv` (Python 3.10-3.13), then `.venv\Scripts\python.exe -m pip install -r requirements-dev.txt`, `.venv\Scripts\python.exe -m pip install -e .[ga4] --no-deps`, `.venv\Scripts\python.exe scripts/check_quality.py`. For the isolated Spark job run `docker compose --profile spark run --rm --no-deps spark`. The Spark job is a runtime smoke test, not a Kafka connector test. CI targets Python 3.10, 3.12 and 3.13; the official Spark image contains Python 3.10.12; GitHub execution requires a remote repository. Optional CDC and observability profiles are enabled only when required.

## Data acquisition

Use the [acquisition runbook](docs/runbook/data_acquisition.md) to acquire UCI, generate a labeled synthetic fixture, or extract GA4 through a verified no-billing sandbox. The [source dictionary](docs/data_dictionary/SOURCE_ACQUISITION.md) documents grain, provenance, time, currency and schema policies. Source data is stored locally and is not tracked.

## Transaction simulator and replay

See the [OLTP and replay runbook](docs/runbook/oltp_and_replay.md) for the local PostgreSQL schema, seeded synthetic transactions, GA4 replay and checkpoint recovery. Kafka ingestion is a separate integration.

## Streaming ingestion and processing

See the [Kafka ingestion runbook](docs/runbook/kafka_ingestion.md) and [Spark streaming runbook](docs/runbook/spark_streaming.md) for reproducible local Kafka, event-time processing, Parquet archival, ClickHouse canonical serving, recovery tests and measured performance. The benchmark is a bounded local workload, not a production latency guarantee.
