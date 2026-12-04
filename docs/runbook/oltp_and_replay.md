# Local commerce simulator and GA4 replay

## PostgreSQL

From the repository root, create the ignored environment using the bootstrap
script if necessary. Install the dev dependencies (or the package's oltp extra).

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
docker compose up -d --wait postgres
Get-Content -Raw sql/oltp/001_schema.sql | docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 --single-transaction -U commerce -d commerce
.\.venv\Scripts\python.exe scripts/simulate.py --seed 42 --sessions 80
```

Use the configured database/user instead of the default commerce names if
changed. The simulator connects only to the local host and loads credentials
from the ignored .env or environment variables. It does not log credentials.

The seven normalized tables contain synthetic customers, products, sessions,
orders, order items, payment attempts and refunds. Order lines retain the
transaction price, not the current catalog price. Money is exact decimal USD.
The composite session/customer key prevents an order from linking to another
customer's session. Foreign keys, checks and a partial unique index constrain
individual rows and successful payment cardinality. The serialized simulator
transaction checks aggregate financial and temporal invariants using
sql/oltp/002_invariants.sql before committing. This is not a general-purpose
payment API: arbitrary writers must implement the same invariants.

Seed and session count define the run namespace. Two sessions share a customer;
eight scenarios cycle through view-only, cart abandonment, pending order,
successful payment, failed/cancelled payment, successful retry, partial refund
and full refund. A repeated run checks the existing rows instead of replacing
them. Its event history has fixed synthetic UTC timestamps and stable IDs.
The current database contains the final relational snapshot; the JSONL
contains its chronological lifecycle. Live database mutation replay and
Debezium capture are later work, not demonstrated by this snapshot.

Events are stored in data/exports/sim/<run-id>/events.jsonl. The database
transaction and file export are separate resources; repeating an identical
run recovers a missing export. Do not delete persistent database volumes
to rerun a seed. The acquisition fixture under data/raw/sim is separate.

## Replay

```powershell
.\.venv\Scripts\python.exe scripts/replay.py --start 2020-11-01 --end 2020-11-01 --run-id demo --anchor 2026-01-01T00:00:00+00:00 --speed 10000 --rate 500 --limit 100
.\.venv\Scripts\python.exe scripts/replay.py --start 2020-11-01 --end 2020-11-01 --run-id demo --anchor 2026-01-01T00:00:00+00:00 --speed 10000 --rate 500 --resume
```

Replay verifies all selected source-day manifests, orders each partition by
original event_timestamp and physical file position, and reads bounded batches.
The event ID hashes the source date, immutable Parquet checksum and physical
row number. Identical source rows at different positions have distinct IDs;
re-extracting the source can change IDs. Do not call these native GA4 IDs.
User/session identity stays within GA4; a missing session stays null.

The original timestamp is unchanged. The scheduled replay clock is anchor
plus elapsed original time divided by speed. The rate is a maximum pacing
target, not a throughput guarantee; ingest_time records actual UTC emission.
A paused run resumes pacing relative to the first remaining event while
keeping the original schedule and run_id. Historical replay is not live
merchant traffic. Full-range replay can produce large JSONL files.

A local JSONL sink and atomic checkpoint live under data/exports/replay/<run-id>.
A limit pauses after that many additional events. Ctrl-C returns the last
fully committed checkpoint. Resume checks the source and settings, validates
the output prefix checksum, and truncates only bytes after that checkpoint.
A hard kill can leave writer.lock; verify the process has stopped before
manually removing that specific lock. Never remove a lock from a live writer.
The local sink recovery protocol does not establish Kafka exactly-once
delivery. Kafka publishing and measured throughput belong to later phases.

## Verification

```powershell
$env:COMMERCE_TEST_POSTGRES='1'
.\.venv\Scripts\python.exe scripts/check_quality.py
Remove-Item Env:COMMERCE_TEST_POSTGRES
```

The local integration test requires the initialized schema and a reachable
PostgreSQL. The default unit/contract suite skips the service test when not
explicitly enabled. Unit tests use a tiny labeled synthetic Parquet fixture;
the actual GA4 replay can be checked separately with the CLI. Fixtures for
duplicate, disorder, late arrival and malformed envelopes are available in
commerce_intelligence.simulator.scenarios for downstream consumers. They are
not evidence of downstream quarantine, watermark or dedup processing.
