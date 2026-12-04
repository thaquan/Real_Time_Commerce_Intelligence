# Data acquisition

All sources are acquired independently using local Python, Parquet and DuckDB. No
billing account, cloud storage, paid API or managed service is required. The GA4
path requires a personal BigQuery sandbox project with no linked billing
account. Do not attach a billing account to work around a quota or permission
error.

## Setup

From the repository root in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pip install -e .[ga4] --no-deps
.\.venv\Scripts\python.exe scripts/check_quality.py
```

Install the dev requirements and then the named package in editable mode.
The GA4 SDK is optional outside development. Python 3.10-3.13 is supported. No credentials belong in this repository.

## UCI Online Retail II

Source: [UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii),
Daqing Chen (2012), [DOI](https://doi.org/10.24432/C5CG6D), CC BY 4.0.
The published dataset contains 1,067,371 invoice lines from 2009-12-01 to
2011-12-09. The official ZIP is downloaded and validated before publishing
an immutable raw partition. The acquisition date is not the invoice date.

```powershell
.\.venv\Scripts\python.exe scripts/acquire.py uci --date 2026-12-03
```

If the official endpoint is slow or unavailable, download the
[official ZIP](https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip)
through a browser or curl with TLS validation enabled. Import the downloaded
file using:

```powershell
.\.venv\Scripts\python.exe scripts/acquire.py uci --date 2026-12-03 --archive path\to\online-retail-ii.zip
```

The manifest distinguishes a directly downloaded ZIP from a locally supplied
one. A checksum identifies the exact acquired bytes; it is not an upstream
signature. The importer verifies the workbook inventory, expected headers,
published total row count, and typed Parquet count. DuckDB independently
checks sheet counts, unique physical row keys, signed line value, nulls,
duplicates, time range and currency. Returns, cancellations, zero prices,
nulls and duplicate business rows are preserved for downstream analysis.

## Synthetic fixtures

```powershell
.\.venv\Scripts\python.exe scripts/acquire.py sim --date 2026-12-03 --seed 42
```

This is a small generated event set, not historical GA4 or real transactions.
The seed, source-system namespace, fixed UTC event clock, JSONL checksum and
typed Parquet are recorded. Full transactional lifecycle simulation belongs
to the simulator phase, not this acquisition fixture.

## GA4 ecommerce sample

The [Google Analytics sample](https://developers.google.com/analytics/bigquery/web-ecommerce-demo-dataset)
contains obfuscated historical events from 2020-11-01 through 2021-01-31.
Create a project in the [BigQuery sandbox](https://cloud.google.com/bigquery/docs/sandbox)
without billing. Enable only the APIs required for read-only BigQuery and
billing-status verification. Use Application Default Credentials with
appropriate permissions, for example via the free Google Cloud CLI:

```powershell
gcloud auth application-default login
```

Never copy the ADC file, tokens or service-account keys into Git. The client
requires an explicit sandbox project ID, verifies that billing is disabled
and unlinked using the Cloud Billing API, and aborts if that status cannot
be confirmed. It performs a dry run before each count/export query and caps
each query at 2 GiB processed. The full selected range is 92 days; the per-query
cap is not a monthly quota tracker. If the sandbox quota is exhausted, stop.
No paid fallback is provided.

First test one source date:

```powershell
.\.venv\Scripts\python.exe scripts/acquire.py ga4 --project YOUR_SANDBOX_PROJECT --start 2020-11-01 --end 2020-11-01
```

Only after the single-day extraction and profile succeed, run the range:

```powershell
.\.venv\Scripts\python.exe scripts/acquire.py ga4 --project YOUR_SANDBOX_PROJECT --start 2020-11-01 --end 2021-01-31
```

The default SDK transport uses paginated query results. An optional Arrow-based
Storage Read API transport is available for a verified no-billing sandbox:

```powershell
.\.venv\Scripts\python.exe -m pip install -e .[ga4-storage]
.\.venv\Scripts\python.exe scripts/acquire.py ga4 --project YOUR_SANDBOX_PROJECT --start 2020-11-01 --end 2021-01-31 --transport storage
```

Both transports use the same dry-run, query, row count and immutable-partition
checks. Storage Read failures stop the run; never link billing to bypass an
error. No GCS export is used. The projected
fields preserve nested event parameters, items, ecommerce and contextual
records. Each source-day partition contains Parquet and a manifest with
query text, count/export job IDs, estimates, source/actual counts, nested
schema and checksums. Valid existing partitions are checked and skipped;
incomplete temporary partitions are not published. Missing dates or query
failures stop the run. A manually exported small result is not proof that
the complete range was acquired.

## Recheck without downloading

```powershell
.\.venv\Scripts\python.exe scripts/acquire.py uci --date 2026-12-03 --profile-only
.\.venv\Scripts\python.exe scripts/acquire.py sim --date 2026-12-03 --profile-only
.\.venv\Scripts\python.exe scripts/acquire.py ga4 --start 2020-11-01 --end 2020-11-01 --profile-only
```

Profiles are JSON printed to the console; no source payload or credentials
are logged. Profile-only verifies the selected Parquet partition, whereas
the acquisition command also checks its immutable raw input where applicable.
Keep raw, curated and generated profile outputs outside Git. To redo an
acquisition, choose a new acquisition-date partition for UCI/synthetic or
investigate and explicitly archive a corrupt GA4 partition before retrying.
Never silently overwrite historical inputs.
