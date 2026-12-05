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
