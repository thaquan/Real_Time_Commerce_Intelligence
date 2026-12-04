# Acquisition data dictionary

## Source boundaries

| Source | Grain | Physical identity | Time policy | Currency policy |
| --- | --- | --- | --- | --- |
| GA4 | Selected source event projection | Source date + frozen extracted row occurrence (replay identity assigned later) | Original UTC microseconds and source property date retained | Currency from event parameters; no assumed default |
| UCI | Workbook invoice line | Source sheet + original Excel row number | Original workbook timestamp, no timezone asserted | GBP, documented by UCI; exact decimal |
| Synthetic | Generated event | Seeded event ID | UTC event, replay and ingestion fixture clocks | USD on synthetic purchase only |

Source systems must not share identity keys or revenue totals.

## Manifest

The versioned contract is [acquisition-manifest-v1.schema.json](../../contracts/acquisition-manifest-v1.schema.json).
Every published partition contains a JSON manifest with source, acquisition
time in UTC, schema version, source URL or generator reference, license,
partition key and file inventory (relative path, byte size and SHA256).
GA4 and synthetic manifests include observed row counts. The raw UCI ZIP
manifest records the published expected count; the curated UCI manifest
records observed per-sheet counts, source signed line value and workbook
hash after conversion. A partition is published by a directory rename
only after files have been written and their checksums verified.

## UCI Parquet schema v1

| Column | Type | Meaning |
| --- | --- | --- |
| source_system | string | Always uci |
| source_sheet | string | Original worksheet name |
| source_row | int64 | Original Excel row number, including header offset |
| invoice_id | string | Source invoice, may be a cancellation code |
| stock_code | string | Source product code, may be alphanumeric |
| description | string, nullable | Source item text |
| quantity | int64, nullable | Signed quantity |
| invoice_time_original | timestamp(us), nullable | Unmodified source time; no timezone inferred |
| unit_price | decimal(20,6), nullable | Sterling unit price, no float rounding |
| customer_id | string, nullable | Source-scoped customer identifier |
| country | string, nullable | Country from workbook |
| currency | string | GBP |

All original nonempty rows are preserved, including duplicate business
records. Missing values are not imputed. Fully empty spreadsheet rows are
not invoice lines. The converter rejects an unexpected header, nonintegral
quantity, non-datetime source timestamp, or unsupported price precision.
The signed line value is the sum of quantity times unit price for non-null
inputs; it is a raw reconciliation measure, not a curated revenue KPI.

## GA4 Parquet schema v1

The extraction retains the selected GA4 fields documented in the source query.
The BigQuery schema returned by the actual query is stored in each manifest
and mapped recursively to Arrow types, including repeated STRUCT fields.
The source timestamp remains an integer number of UTC microseconds; the
property-local event date is not treated as UTC. Exact duplicate projected
rows are counted, not removed, because they may be legitimate occurrences.
No synthetic GA4 replacement is generated.

## Synthetic schema v1

Raw JSONL uses the existing event envelope contract. The Parquet form stores
event/replay/ingest time as timezone-aware UTC timestamps; heterogeneous event
payloads are serialized to a JSON string in payload_json. All fixture events
are labeled sim. The acquisition date partition and fixed original event
clock are distinct.
