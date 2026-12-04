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
