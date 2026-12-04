"""Independent DuckDB profiles for immutable acquisition partitions."""

from decimal import Decimal
from pathlib import Path

import duckdb

from commerce_intelligence.acquisition.manifest import verify_manifest

QUERIES = {
    "uci": """
        SELECT count(*) AS row_count, count(DISTINCT (source_sheet, source_row)) AS unique_keys,
            count(*) - count(DISTINCT (invoice_id, stock_code, description, quantity,
                invoice_time_original, unit_price, customer_id, country)) AS duplicate_rows,
            count(*) FILTER (WHERE customer_id IS NULL) AS null_customer,
            count(*) FILTER (WHERE description IS NULL) AS null_description,
            count(*) FILTER (WHERE invoice_id IS NULL) AS null_invoice,
            count(*) FILTER (WHERE invoice_time_original IS NULL) AS null_time,
            count(*) FILTER (WHERE quantity IS NULL OR unit_price IS NULL) AS null_money_inputs,
            min(invoice_time_original) AS min_time, max(invoice_time_original) AS max_time,
            list(DISTINCT currency ORDER BY currency) AS currencies,
            sum(quantity * unit_price) AS signed_line_value,
            count(*) FILTER (WHERE quantity < 0) AS negative_quantity
        FROM read_parquet(?)
    """,
    "sim": """
        SELECT count(*) AS row_count, count(DISTINCT event_id) AS unique_keys,
            count(*) - count(DISTINCT event_id) AS duplicate_rows,
            count(*) FILTER (WHERE user_id IS NULL) AS null_user,
            count(*) FILTER (WHERE session_id IS NULL) AS null_session,
            count(*) FILTER (WHERE event_time IS NULL) AS null_time,
            min(event_time) AS min_time, max(event_time) AS max_time,
            list(DISTINCT json_extract_string(payload_json, '$.currency')
                ORDER BY json_extract_string(payload_json, '$.currency'))
                FILTER (WHERE json_extract_string(payload_json, '$.currency') IS NOT NULL)
                AS currencies,
            sum(CAST(json_extract_string(payload_json, '$.value') AS DECIMAL(20, 2))) AS purchase_value
        FROM read_parquet(?)
    """,
    "ga4": """
        SELECT count(*) AS row_count,
            count(*) - count(DISTINCT to_json(t)) AS duplicate_rows,
            count(*) FILTER (WHERE user_pseudo_id IS NULL) AS null_user,
            count(*) FILTER (WHERE event_timestamp IS NULL) AS null_time,
            count(*) FILTER (WHERE event_name IS NULL) AS null_event_name,
            min(event_date) AS min_source_date, max(event_date) AS max_source_date,
            min(make_timestamptz(event_timestamp)) AS min_time,
            max(make_timestamptz(event_timestamp)) AS max_time
        FROM read_parquet(?) AS t
    """,
}


def profile(directory: Path) -> dict:
    """Reconcile manifest counts against an independent SQL engine."""
    manifest = verify_manifest(directory)
    source = manifest["source_system"]
    paths = [str(path) for path in sorted(directory.glob("*.parquet"))]
    if not paths:
        raise ValueError("No Parquet files to profile")
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        cursor = connection.execute(QUERIES[source], [paths])
        result = dict(zip((item[0] for item in cursor.description), cursor.fetchone(), strict=True))
        if source == "uci":
            result["sheet_counts"] = dict(
                connection.execute(
                    "SELECT source_sheet, count(*) FROM read_parquet(?) GROUP BY source_sheet",
                    [paths],
                ).fetchall()
            )
        if source == "ga4":
            currencies = connection.execute(
                """SELECT DISTINCT p.unnest.value.string_value
                FROM read_parquet(?) AS t, UNNEST(t.event_params) AS p
                WHERE p.unnest.key = 'currency'
                    AND p.unnest.value.string_value IS NOT NULL ORDER BY 1""",
                [paths],
            ).fetchall()
            result["currencies"] = [row[0] for row in currencies]
    if source == "uci":
        if result["sheet_counts"] != manifest["sheet_counts"]:
            raise ValueError("UCI worksheet counts disagree")
        if result["signed_line_value"] != Decimal(manifest["source_signed_line_value_gbp"]):
            raise ValueError("UCI signed line value differs from workbook")
    if source == "ga4" and result["row_count"]:
        expected_date = manifest["partition"].removeprefix("date=").replace("-", "")
        if result["min_source_date"] != expected_date or result["max_source_date"] != expected_date:
            raise ValueError("GA4 source dates differ from daily partition")
    if result["row_count"] != manifest["row_count"]:
        raise ValueError("Independent row count does not match manifest")
    if source in ("sim", "uci") and result["unique_keys"] != result["row_count"]:
        raise ValueError("Duplicate acquisition identity")
    return {"source_system": source, "partition": manifest["partition"], **result}
