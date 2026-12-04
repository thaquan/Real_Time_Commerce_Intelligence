# ADR 0001: Local-first event processing

Status: accepted for development, core and Spark runtime smoke verified.
Use Kafka KRaft, Spark micro-batches, PostgreSQL OLTP and ClickHouse serving. One local broker is not highly available. Compose profiles isolate optional CDC and observability; Spark runs as a job, not an idle daemon. No external endpoints or cloud billing. Local host has approximately 16 GB RAM; Docker has approximately 8 GB assigned. Do not start every optional profile while running a large Spark job without checking memory. Pin versions in compose; verify image digests and connector compatibility before release. Kafka plaintext is restricted to the private local development network. T00 smoke is not a correctness or throughput benchmark.

Python runtime decision: retain the verified official Spark 4.0.1 image (Python 3.10.12, Java 17); shared code supports Python 3.10-3.13. Host 3.13 and Spark 3.10 tests pass. CI matrix includes Python 3.12. This supersedes the initial 3.11/3.12-only assumption; full connector integration remains in T04/T05.
