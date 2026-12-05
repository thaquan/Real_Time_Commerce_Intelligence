# PostgreSQL change data capture

## Logical replication

Start the existing PostgreSQL service, initialize the OLTP schema if needed,
and provision the dedicated local replication role and pgoutput publication
and slot. The role has LOGIN, REPLICATION, CONNECT, public schema USAGE
and SELECT on the seven commerce tables, not superuser or table writes.
The built-in replication privilege itself is powerful; this is a local
development boundary, not a multi-tenant production security design.
Credentials are generated in an ignored local password file and never
printed. An existing incompatible role, slot or publication is rejected
rather than silently replaced.

```powershell
docker compose up -d --wait postgres
.\.venv\Scripts\python.exe scripts/cdc_postgres.py provision
.\.venv\Scripts\python.exe scripts/check_cdc_postgres.py
.\.venv\Scripts\python.exe scripts/cdc_postgres.py status
```

The publication captures committed inserts, updates and deletes for the
seven OLTP tables. TRUNCATE is deliberately excluded; do not truncate or
modify the published schema during CDC. Default replica identity provides
primary-key information for deletes; complete previous row images are
not promised. The slot is durable and must not be dropped or advanced to
resolve lag. PostgreSQL is configured with a 1 GiB slot WAL retention
limit. Status reports retained bytes and unconfirmed bytes, warns at
256 MiB and is critical at 768 MiB or an unreserved/lost slot. Status exit
codes: 0 normal, 1 warning, 2 critical. Poll from monitoring later; the
CLI is not a background alert service. Retention is checked at PostgreSQL
checkpoints, not an exact disk quota.

The pre-connector QA runner commits an isolated customer insert and
delete and checks the real binary pgoutput records using a non-consuming
peek. It verifies that the test customer is absent afterward. Run this
only before the connector starts; an active connector owns the slot.
Repeated provisioning verifies permissions and preserves offsets.
Observed: seven published tables, one insert and one delete found,
9,280 bytes retained WAL, reserved slot, normal alert.

## Debezium Kafka Connect

Run scripts/cdc_connect.py prepare before starting Connect. The command creates
seven fixed CDC topics with three partitions and three compacted internal
Connect topics. The ignored local properties file is mounted read-only and
referenced through FileConfigProvider; worker properties use CONNECT_ prefixes.
Start connect with docker compose up -d --wait connect. Run the initial-only
scripts/check_cdc_connect.py --output <new-local-proof.json> when the topics
contain no previous lifecycle test and no concurrent writers. Otherwise use
scripts/cdc_connect.py register and status without resetting offsets.
Initial snapshot proof: 383 rows across seven tables, actual product
insert/update/delete/tombstone and exact decimal strings 3.25 and 4.50.

## Spark CDC archive and serving

Use scripts/spark_cdc.py archive to consume the seven fixed topics into
Parquet with --output and a separate --checkpoint. Supply --continuous
for a processing-time trigger or omit it for AvailableNow. Pin the Spark
Kafka connector to org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 and
use the existing Compose Spark service. The archive retains original
Kafka coordinates and Base64 key/value bytes, partitioned by valid,
invalid or tombstone route. Schema-enabled Debezium JSON is normalized
with explicit source identity, key and operation checks, exact decimal
strings and snapshot flags (including first/last collection markers).
Invalid records remain in the archive and require review before acceptance.

Run scripts/spark_cdc.py serve with --input pointing at the archive,
--checkpoint to a distinct directory and --database to a dedicated CDC
ClickHouse database. The SQL definitions under sql/clickhouse/cdc are
separate from event analytics. Synchronous foreachBatch inserts are
at-least-once; current state is selected by table/key, streaming-vs-initial
snapshot rank, source LSN and Kafka offset. The tie-break hash is
deterministic, not a global source sequence. Tombstones are audit-only;
delete changes remain in latest state and are excluded from current state.
This assumes a single source database, initial snapshot only, fixed topic
partitions and preserved offsets. Do not reset/recreate topics, change
partition counts or use a new snapshot epoch with the same serving state.
Partition conflicts fail the serving query and require investigation.

The initial controlled QA run (scripts/check_spark_cdc.py) read 387 Kafka
records: 383 snapshot rows, one insert, update, delete and tombstone.
Thirteen snapshot boundary-marker records were rejected in the first run;
a corrected parser and fresh QA checkpoint/database reconciled all 387.
A fresh serving checkpoint replayed 386 valid changes; 383 current keys
and one deleted key remained unchanged.

## Financial reconciliation

The latest order, payment and refund views feed a signed transaction
ledger, one logical row per successful payment or refund. This is CDC
financial state, not an additive extension of T04 event cashflow. Use it
as the authoritative OLTP cashflow view for this synthetic database.
Run scripts/check_cdc_reconciliation.py --database <cdc-db> --output
<new-local-proof.json> only with source writers stopped and all CDC
checkpoints caught up. It compares every column of all seven tables and
transaction ledger identities, amounts, status counts and currency totals
against a repeatable-read PostgreSQL snapshot. The recorded WAL LSN is a
quiet-source cutoff, not a distributed atomic snapshot or arbitrary
concurrent-read guarantee. Observed 383 rows, 60 orders, 40 successful
payments and 20 refunds: USD 9500.67 paid, 3361.06 refunded, 6139.61 net,
zero discrepancy.

## Connector restart and retention

The controlled scripts/check_cdc_recovery.py test stops only the existing
Connect service, creates a unique product, updates it twice, rolls back
a separate insert and deletes the product while Connect is offline. It
restarts Connect without resetting its slot or offsets, verifies the five
Kafka arrivals (c/u/u/d/tombstone), absence of the rollback and lag
reduction. Run only with no other source writers and use a new proof path.
Observed unconfirmed WAL: 169728 bytes offline, 792 bytes after recovery;
connector and task RUNNING. The QA runner never deletes an existing slot.

Monitor scripts/cdc_postgres.py status, Connect status and Spark progress.
WAL retention limits apply at PostgreSQL checkpoints; the Kafka data
topics have bounded retention. Existing Spark checkpoints fail on lost
Kafka offsets; a new earliest checkpoint alone cannot prove that the
initial snapshot is still retained. Preserve the archive and checkpoints,
verify complete source history before replay. If offsets or slot become
invalid, stop ingestion, investigate and plan a reviewed new bootstrap
with isolated state/namespace; do not blindly drop slots, reset offsets,
truncate tables or delete volumes. No exactly-once physical insert, HA,
or live concurrent transaction consistency guarantee is claimed.

The follow-up scripts/check_spark_cdc_catchup.py reuses the initial QA
archive and serving checkpoints after the controlled connector-outage
test. It verifies five new Kafka rows (four valid, one tombstone), 392
unique archived coordinates, 383 unchanged current rows, two deleted
keys, and zero new input on an idle restart. Reconcile again with
scripts/check_cdc_reconciliation.py: all 383 rows and 60 ledger entries
remain exact after recovery. This fixture does not simulate host power
loss or arbitrary concurrent source mutations.

Final local quality gate: 115 tests passed, with live Kafka and PostgreSQL
integration enabled; Ruff, SQLFluff, dependency and Compose checks passed.
