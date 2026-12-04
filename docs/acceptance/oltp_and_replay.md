# OLTP and replay verification

Observed locally with PostgreSQL 17.7 and Python 3.13:

| Check | Observed result |
| --- | --- |
| Schema | 7 tables, 17 indexes |
| Seed 42, 80 sessions | 40 customers, 5 products, 80 sessions, 60 orders, 118 items, 60 payment attempts, 20 refunds, 480 events |
| Order states | 30 paid, 10 pending, 10 cancelled, 10 fully refunded |
| Successful payments | 40; USD 9,500.67 |
| Failed attempts | 20; attempted USD 5,219.84, not revenue |
| Refunds | 20; USD 3,361.06 |
| Payment net of refunds | USD 6,139.61 |
| Seed repeat | Same rows and event history, no extra rows |
| Invalid foreign key and over-refund | Entire invalid run rolled back |
| GA4 local replay | 100 events followed by resume to 200; unique IDs and ordered source times |
| Complete GA4 day 2020-11-01 | 31,272 source and output rows, unique derived IDs, source time preserved; completed resume unchanged |
| Local fixture recovery | Duplicate physical source rows receive different IDs; checkpoint prefix verified; uncommitted tail recovered; changed settings and corruption rejected |
| Anomalous input fixtures | Duplicate, out-of-order, late and malformed examples verified |

The complete-day JSONL was 111,904,707 bytes. The replay test uses a high
requested rate and compressed clock, not a measured sustained throughput
benchmark. No Kafka delivery, CDC, downstream deduplication or production
service-level claims are made. Only synthetic records are inserted into
PostgreSQL; UCI and GA4 remain independent historical sources.

## Final regression

- Windows Python 3.13: 50 tests passed, including the real PostgreSQL
  integration and deterministic replay pacing test. Ruff, SQLFluff,
  pre-commit, dependency check and Compose configuration passed.
- Spark image Python 3.10.12: 49 tests passed; the opt-in host PostgreSQL
  integration test was skipped. One Google API Core Python support warning.
- Pacing test uses a deterministic clock to check both the speed multiplier
  and rate limit; this is not a throughput benchmark.
