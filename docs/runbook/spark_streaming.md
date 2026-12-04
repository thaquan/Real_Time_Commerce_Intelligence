# Spark Structured Streaming

## Kafka ingestion

The local Spark 4.0.1 image uses Scala 2.13.16, Java 17 and Python 3.10.
Pin spark-sql-kafka-0-10_2.13:4.0.1; the connector resolves kafka-clients
3.9.1 and its dependencies. The existing Compose Spark service runs
local[2] with a 1 GiB driver, a 2,200 MiB-class memory limit, UTC session
timezone and three shuffle partitions. The Kafka listener inside Compose
is kafka:29092. Ivy dependencies are cached under ignored data/exports/spark-ivy.

```powershell
docker compose up -d --wait kafka
$run = "qa-ingest-" + (Get-Date -Format yyyyMMddHHmmss)
.\.venv\Scripts\python.exe scripts/check_spark_ingest.py prepare --run $run
docker compose run --rm --no-deps spark --master "local[2]" --driver-memory 1g --conf spark.ui.enabled=false --conf spark.jars.ivy=/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 /workspace/scripts/spark_ingest.py --topics commerce.qa.sim.events.v1 commerce.qa.ga4.events.v1 --starting-offsets-file "/stream/$run/starts.json" --output "/stream/$run/classified" --checkpoint "/stream/$run/checkpoint" --max-offsets 1000
.\.venv\Scripts\python.exe scripts/check_spark_ingest.py verify --run $run
```

Supply --ga4-input to prepare with an existing historical GA4 JSONL replay
export to exercise actual GA4 events; without it, GA4-shaped input is
explicitly synthetic. Do not run other producers on the QA topics during
the bounded test. Source validation uses the same strict JSON envelope
contract as Kafka publishing, including source-topic and key consistency.
Arbitrary nested payloads are preserved as JSON, three clocks are explicit
Spark TimestampType fields, and the JSON file sink writes microseconds.
Kafka topic, partition, offset, broker timestamp, key and original raw bytes
(Base64) remain traceable. The classified output has route=valid and
route=invalid partitions; invalid rows preserve the raw bytes and error codes.
This is a local quarantine landing, not a second Kafka DLQ producer.

AvailableNow is the default finite execution mode; --continuous selects a
five-second processing-time trigger. Starting offsets apply to a fresh
checkpoint only; use a separate checkpoint and output for each query or
intentional replay. Data loss from expired Kafka offsets fails rather than
silently resetting. Raw values and payloads must not be logged or published.
The landing directory under data/exports/spark is ignored by Git.

## Measured connector acceptance

On the local Kafka 4.0.2 broker, a controlled run sent 12 actual GA4 replay
events, 12 synthetic events and 4 deliberately invalid messages. Spark
processed 28 input rows in one micro-batch; the independent verifier
matched all Kafka coordinates, decoded raw bytes, source IDs, payloads and
all three timestamps at microsecond precision. The four invalid records
were JSON syntax, wrong key, source-topic mismatch and null value.
The first trial exposed default JSON millisecond truncation; the explicit
timestamp format corrected it. This establishes real connector integration,
not yet stateful windows or ClickHouse sink acceptance.

## Event-time processing and bounded deduplication

Run one stateful query per source and run ID. This isolates historical
and replay clocks and prevents a later run from advancing an unrelated
watermark. Use replay_event_time as the state clock; original event_time
is preserved for historical analysis. The default watermark delay is
10 minutes, configurable with --delay. Spark dropDuplicatesWithinWatermark
uses the source/event ID and bounded state, not a permanent unique key.

The dedup stage reads the classified JSON landing and emits Parquet. Each
window stage reads that Parquet stream and uses its own checkpoint and
watermark. Windows are UTC epoch-aligned 1, 5 or 15 minute tumbling counts
by source, run and event type. Append output includes finalized windows
only; active windows remain stateful until watermark advancement. Counts
are event counts, not distinct users, financial revenue or conversion rates.

Run the deterministic state test independently:

```powershell
$run = "qa-state-" + (Get-Date -Format yyyyMMddHHmmss)
docker compose run --rm --no-deps spark --master "local[2]" --driver-memory 1g --conf spark.ui.enabled=false /workspace/scripts/check_spark_state.py --root "/stream/$run"
```

The production-style CLI scripts/spark_state.py supports dedup, window and
audit stages. Supply --source, --run-id, --input, --output and a distinct
--checkpoint for each streaming query; use --minutes 1, 5 or 15 for window.
For a finite audit, supply --silver instead of a checkpoint. Audit compares
canonical archived IDs with online output: an absent ID is marked
not_in_online_output, not automatically proven late in arbitrary data.
Offline backfill selects deterministic canonical records without a watermark
and recomputes all windows. Keep its output separate from the online sink;
never sum the two. Conflicting logical IDs require downstream policy.

Real Spark state test: two separate input batches, a checkpoint restart,
duplicate arrivals, out-of-order within-watermark event, one deliberately
late unique ID, unrelated source/run clocks and a final advancing event.
Five online IDs and six offline canonical IDs reconciled. One missing ID
matched the intentionally late record. Finalized windows of 1/5/15 minutes
each contained four events, exactly matching the independent Python oracle;
all offline windows including the late event also reconciled.

## Durable Parquet archive and compaction

The archive stage reads the classified landing, including malformed records
and duplicate logical IDs, and writes an append-only Parquet file sink.
Partition keys are source_namespace, archive_date and route. Valid rows
use the original UTC event date; invalid rows use the Kafka broker date.
Retain raw bytes, IDs, timestamps and Kafka coordinates. The separate
deduplicated Parquet stage remains the online silver output; finalized
window files are the event-count aggregate output. The archive is the
lossless input for offline audit and backfill.

```powershell
$run = "qa-archive-" + (Get-Date -Format yyyyMMddHHmmss)
# Replace <ingest-run> with an accepted 28-record ingestion QA run.
docker compose run --rm --no-deps spark --master "local[2]" --driver-memory 1g --conf spark.ui.enabled=false /workspace/scripts/check_spark_archive.py --input "/stream/<ingest-run>/classified" --root "/stream/$run"
```

Use scripts/spark_archive.py archive with --input, --output and --checkpoint
for routine runs. Use compact with a separate, new --output and optional
--partitions after stopping the archive writer. Compaction repartitions
by archive keys, never replaces existing data, and compares row counts and
full record multisets in both directions. Keep the old snapshot until a
verified replacement is selected explicitly. Do not compact an active
streaming sink or mutate its metadata log. All checkpoints are independent.

Measured with the actual 28-record ingestion fixture: 28 archived (24 valid,
4 invalid), 28 unique Kafka coordinates, exact archive/landing equality,
zero new rows on restart from the same checkpoint. Compaction reduced four
Parquet files to three while preserving all 28 rows and the full multiset.

## ClickHouse serving sink

Start the existing local ClickHouse service and use the same Spark image.
The Compose service passes ClickHouse credentials from the ignored .env.
The sink uses synchronous HTTP inserts, bounded chunks and a separate
foreachBatch checkpoint. The local credentials are not production access
controls. Do not expose the endpoint publicly.

```powershell
docker compose up -d --wait clickhouse
docker compose run --rm --no-deps spark --master "local[2]" --driver-memory 1g --conf spark.ui.enabled=false /workspace/scripts/spark_clickhouse.py --input "/stream/<ingest-run>/classified" --checkpoint "/stream/<serving-run>/checkpoint" --database commerce_stream
```

The serving input intentionally includes all valid classified arrivals,
including late records; it is independent of the watermark-bounded online
Silver/window query. SQL definitions are in sql/clickhouse. ReplacingMergeTree
stores exact record versions and may merge physical duplicates asynchronously.
The canonical view groups by source_system and event_id and selects a stable
winner ordered by Kafka topic, partition, offset and row hash. This is a
deterministic conflict policy, not a claim of global Kafka arrival order.
Do not query raw fact counts as business metrics. Event counts use original
event time in 1/5/15-minute windows, not replay time. Synthetic USD cashflow
uses canonical successful payment and refund IDs; purchases are not counted
again. GA4 revenue and session funnel semantics are not inferred here.

The local ClickHouse acceptance runner uses an isolated qa_stream database,
24 valid events from the actual Kafka landing (12 GA4 and 12 synthetic) and
480 separately labeled simulator fixture events. It checks canonical IDs,
original/replay/ingest clocks to microseconds, event-count totals and the
independent simulator payment/refund ledger. Replaying the 480 rows with a
new checkpoint left 504 canonical IDs (492 sim, 12 GA4) and synthetic paid
USD 9500.67, refunded USD 3361.06, net USD 6139.61 unchanged. Physical rows
were 984 at measurement, before asynchronous replacement; logical results
are independent of merge timing. No exactly-once insert guarantee.

Use scripts/check_spark_clickhouse.py with --input pointing to the accepted
classified QA landing and --root pointing to a new QA directory.

## Checkpoint recovery

The recovery runner injects a real Spark query exception immediately before
or after synchronous ClickHouse insertion, only in isolated qa_stream
databases. Do not use failure injection against production-style databases.

```powershell
$run = "qa-recovery-" + (Get-Date -Format yyyyMMddHHmmss)
# Replace <clickhouse-qa-run> with the accepted 480-event ledger fixture.
docker compose run --rm --no-deps spark --master "local[2]" --driver-memory 1g --conf spark.ui.enabled=false /workspace/scripts/check_spark_recovery.py --input "/stream/<clickhouse-qa-run>/ledger" --root "/stream/$run"
```

Both failure modes left batch 0 uncommitted. Before-insert failure had zero
visible IDs; after-insert failure had all 480. Retrying with the same
checkpoint recovered 480 canonical IDs, identical original-time windows
and cashflow; another restart consumed zero new rows. A fresh-checkpoint
replay consumed 480 again without changing logical metrics. The CLI also
supports --qa-fail-at before or after with an isolated qa_stream_ database.
A separate actual Docker driver run failed after insert with exit code 1;
a new container using the same checkpoint retried 480 rows and committed
the batch. Independent ClickHouse CLI readback confirmed 480 canonical IDs
and the same 9500.67/3361.06/6139.61 USD totals.

These are application failure and driver restart tests, not host power-loss
or broker/network-partition tests. Do not remove checkpoints to recover from
a transient failure. Inspect the failure, restart with matching source,
sink and checkpoint configuration. A deliberate fresh checkpoint is a
replay, not a continuation. Physical inserts are at-least-once; the
canonical serving views reconcile duplicate logical IDs.

## Bounded throughput and resource profile

```powershell
$run = "qa-perf-" + (Get-Date -Format yyyyMMddHHmmss)
.\.venv\Scripts\python.exe scripts/prepare_spark_load.py --run $run --seconds 10
docker compose run --rm --no-deps spark --master "local[2]" --driver-memory 1g --conf spark.ui.enabled=false --conf spark.jars.ivy=/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 /workspace/scripts/check_spark_performance.py --root "/stream/$run"
```

The producer creates three labeled synthetic cohorts, captures Kafka offset
bounds and measures actual acknowledgement rates. The runner then consumes
the same bounded Kafka backlog with two profiles, validates all IDs and end
offsets, and measures the highest-rate cohort's dedup state. It archives
and serves all valid classified rows from the selected profile and verifies
canonical IDs. No concurrent QA producers should run.

Measured producer rates: 10.09, 98.58 and 491.93 events/s (100, 1000 and 5000
records respectively). Spark local[2], 1 GiB driver, single Kafka broker:

| Max offsets / shuffle partitions | Batches | Ingest seconds | Ingest events/s | Max trigger ms | Dedup events/s | Peak state bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1000 / 3 | 7 | 38.094 | 160.13 | 10207 | 312.85 | 2230704 |
| 3000 / 6 | 3 | 12.146 | 502.21 | 3768 | 383.19 | 2115920 |

Both profiles consumed exactly 6100 arrivals and 5000 high-rate-cohort
state rows, zero invalid or watermark drops in this controlled workload,
zero remaining source offsets. The second profile was selected for the
measured run; it also benefited from JVM/connector warm-up. This is not
a controlled causal comparison or evidence that six partitions is
universally optimal. The defaults are unchanged pending repeated tuning.
Parquet archive 6100 rows in 5.842 s; ClickHouse 6100 canonical rows in
8.612 s (708.33 events/s), all exact IDs reconciled. Container cgroup
peak memory 1323388928 bytes of 2306867200 limit, aggregate CPU time
159.381 s during 113.682 s measured benchmark wall time. The measured
p95 ingest-to-final-verification ages by rate were 232.345, 222.311 and
212.017 s; they include preloading, sequential profile trials and staged
processing, not live end-to-end latency. No sustained 500/s SLA, live
continuous end-to-end latency or multi-node capacity claim.
