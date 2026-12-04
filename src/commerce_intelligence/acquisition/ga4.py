"""Read the public GA4 sample using a verified no-billing project."""

import logging
import re
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from google.auth import default
from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery

from commerce_intelligence.acquisition.manifest import (
    new_partition,
    verify_manifest,
    write_manifest,
)

LOGGER = logging.getLogger(__name__)
TABLE = "bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*"
URL = "https://developers.google.com/analytics/bigquery/web-ecommerce-demo-dataset"
START = date(2020, 11, 1)
END = date(2021, 1, 31)
MAX_BYTES_PER_QUERY = 2 * 1024**3
FIELDS = (
    "event_date",
    "event_timestamp",
    "event_name",
    "user_pseudo_id",
    "user_id",
    "event_params",
    "items",
    "ecommerce",
    "device",
    "geo",
    "traffic_source",
    "event_bundle_sequence_id",
    "event_server_timestamp_offset",
    "stream_id",
    "platform",
)


def days(start: date, end: date) -> Iterator[date]:
    """Yield inclusive source dates only within the published dataset."""
    if not START <= start <= end <= END:
        raise ValueError("Date range is outside the GA4 sample")
    while start <= end:
        yield start
        start += timedelta(days=1)


def sandbox_client(project: str) -> bigquery.Client:
    """Fail closed unless Cloud Billing confirms the project is unlinked."""
    if (
        not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project)
        or project == "bigquery-public-data"
    ):
        raise ValueError("An explicit personal sandbox project is required")
    credentials, _ = default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    with AuthorizedSession(credentials) as session:
        response = session.get(
            f"https://cloudbilling.googleapis.com/v1/projects/{project}/billingInfo",
            timeout=20,
        )
        response.raise_for_status()
        billing = response.json()
    if billing.get("billingEnabled") is not False or billing.get("billingAccountName"):
        raise ValueError("Project billing is enabled, linked or not verified")
    return bigquery.Client(project=project, credentials=credentials, location="US")


def queries(day: date) -> tuple[str, str]:
    """Build fixed-table queries from a validated date, not arbitrary SQL."""
    if not START <= day <= END:
        raise ValueError("Date is outside the GA4 sample")
    source = f"FROM `{TABLE}` WHERE _TABLE_SUFFIX = '{day:%Y%m%d}'"
    return f"SELECT COUNT(*) AS row_count {source}", f"SELECT {', '.join(FIELDS)} {source}"


def _arrow_type(field: bigquery.SchemaField) -> pa.DataType:
    types = {
        "STRING": pa.string(),
        "INTEGER": pa.int64(),
        "INT64": pa.int64(),
        "FLOAT": pa.float64(),
        "FLOAT64": pa.float64(),
        "BOOLEAN": pa.bool_(),
        "BOOL": pa.bool_(),
        "TIMESTAMP": pa.timestamp("us", tz="UTC"),
        "DATE": pa.date32(),
        "BYTES": pa.binary(),
        "NUMERIC": pa.decimal128(38, 9),
    }
    if field.field_type in ("RECORD", "STRUCT"):
        value = pa.struct([pa.field(child.name, _arrow_type(child)) for child in field.fields])
    else:
        value = types[field.field_type]
    return pa.list_(value) if field.mode == "REPEATED" else value


def _plain(value: object) -> object:
    if isinstance(value, bigquery.table.Row):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, dict):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    return value


def _query(client: bigquery.Client, sql: str, budget: int) -> tuple:
    dry = client.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    estimate = dry.total_bytes_processed
    if estimate is None or estimate > budget:
        raise ValueError(f"Query dry-run estimate exceeds budget: {estimate}")
    job = client.query(
        sql, job_config=bigquery.QueryJobConfig(maximum_bytes_billed=budget, use_query_cache=False)
    )
    return job, job.result(page_size=5000, timeout=300), estimate


def _storage_batches(
    job: bigquery.QueryJob, project: str, schema: pa.Schema
) -> Iterator[pa.RecordBatch]:
    """Read a query result as Arrow using the optional Storage Read API SDK."""
    from google.cloud import bigquery_storage_v1

    credentials, _ = default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    destination = job.destination
    table = (
        f"projects/{destination.project}/datasets/{destination.dataset_id}"
        f"/tables/{destination.table_id}"
    )
    with bigquery_storage_v1.BigQueryReadClient(credentials=credentials) as reader:
        request = bigquery_storage_v1.types.ReadSession(
            table=table, data_format=bigquery_storage_v1.types.DataFormat.ARROW
        )
        session = reader.create_read_session(
            parent=f"projects/{project}", read_session=request, max_stream_count=1, timeout=60
        )
        for stream in session.streams:
            rows = reader.read_rows(stream.name, timeout=300).rows(session)
            for page in rows.pages:
                yield page.to_arrow().cast(schema)


def acquire(
    root: Path, project: str, start: date, end: date, *, transport: str = "rest"
) -> list[dict]:
    """Extract daily nested Parquet partitions with counts and resumable checksums."""
    if transport not in ("rest", "storage"):
        raise ValueError("Unknown GA4 transport")
    selected = list(days(start, end))
    results = []
    client = sandbox_client(project)
    try:
        for day in selected:
            key = f"date={day.isoformat()}"
            target = root / "data/raw/ga4" / key
            count_sql, export_sql = queries(day)
            if target.exists():
                manifest = verify_manifest(target)
                if (
                    manifest["query"] != export_sql
                    or manifest["source_system"] != "ga4"
                    or manifest["partition"] != key
                    or manifest["source_row_count"] != manifest["row_count"]
                ):
                    raise ValueError("Existing GA4 partition has different provenance")
                if (
                    pq.ParquetFile(target / "events.parquet").metadata.num_rows
                    != manifest["row_count"]
                ):
                    raise ValueError("Existing GA4 partition row count mismatch")
                results.append(manifest)
                continue
            count_job, count_rows, count_estimate = _query(client, count_sql, MAX_BYTES_PER_QUERY)
            expected = next(iter(count_rows)).row_count
            job, rows, estimate = _query(client, export_sql, MAX_BYTES_PER_QUERY)
            if rows.total_rows != expected:
                raise ValueError("GA4 count query and extraction disagree")
            schema = pa.schema([pa.field(field.name, _arrow_type(field)) for field in rows.schema])
            with new_partition(target) as stage:
                count = 0
                with pq.ParquetWriter(
                    stage / "events.parquet", schema, compression="zstd"
                ) as writer:
                    if transport == "storage":
                        for batch in _storage_batches(job, project, schema):
                            writer.write(batch)
                            count += batch.num_rows
                    else:
                        for page in rows.pages:
                            batch = [_plain(row) for row in page]
                            writer.write_table(pa.Table.from_pylist(batch, schema=schema))
                            count += len(batch)
                if (
                    count != expected
                    or pq.ParquetFile(stage / "events.parquet").metadata.num_rows != count
                ):
                    raise ValueError("GA4 exported row count mismatch")
                manifest = write_manifest(
                    stage,
                    {
                        "source_system": "ga4",
                        "transport": transport,
                        "partition": key,
                        "url": URL,
                        "license": "Google sample dataset; review source terms before redistribution",
                        "table": TABLE,
                        "query": export_sql,
                        "count_query": count_sql,
                        "job_id": job.job_id,
                        "count_job_id": count_job.job_id,
                        "row_count": count,
                        "source_row_count": expected,
                        "dry_run_bytes": estimate,
                        "count_dry_run_bytes": count_estimate,
                        "bytes_processed": job.total_bytes_processed,
                        "event_time": "UTC microseconds; event_date is source property date",
                        "bigquery_schema": [field.to_api_repr() for field in rows.schema],
                    },
                )
            LOGGER.info("Acquired GA4 %s: %d rows", key, count)
            results.append(manifest)
    finally:
        client.close()
    return results
