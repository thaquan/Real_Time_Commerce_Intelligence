from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from google.cloud import bigquery

from commerce_intelligence.acquisition import ga4
from commerce_intelligence.acquisition.manifest import write_manifest
from commerce_intelligence.acquisition.profile import profile


def test_query_boundaries_and_nested_schema():
    days = list(ga4.days(ga4.START, ga4.END))
    assert len(days) == 92
    assert days[0] == date(2020, 11, 1)
    assert days[-1] == date(2021, 1, 31)
    count, query = ga4.queries(days[0])
    assert "COUNT(*)" in count
    assert "_TABLE_SUFFIX = '20201101'" in query
    assert "event_params" in query and "items" in query
    with pytest.raises(ValueError):
        list(ga4.days(date(2020, 10, 31), ga4.END))
    with pytest.raises(ValueError):
        list(ga4.days(ga4.END, ga4.START))
    with pytest.raises(ValueError):
        ga4.queries(date(2021, 2, 1))
    nested = bigquery.SchemaField(
        "event_params",
        "RECORD",
        mode="REPEATED",
        fields=(bigquery.SchemaField("key", "STRING"),),
    )
    assert ga4._arrow_type(nested) == pa.list_(pa.struct([pa.field("key", pa.string())]))


def test_missing_or_public_project_is_rejected():
    with pytest.raises(ValueError):
        ga4.sandbox_client("")
    with pytest.raises(ValueError):
        ga4.sandbox_client("bigquery-public-data")


def test_nested_parquet_profile_on_synthetic_test_only(tmp_path):
    row = {
        "event_date": "20201101",
        "event_timestamp": 1604188800000000,
        "event_name": "purchase",
        "user_pseudo_id": "synthetic-test-user",
        "event_params": [{"key": "currency", "value": {"string_value": "USD"}}],
        "items": [{"item_id": "synthetic-test-item", "quantity": 1}],
    }
    pq.write_table(pa.Table.from_pylist([row, row]), tmp_path / "events.parquet")
    write_manifest(
        tmp_path,
        {
            "source_system": "ga4",
            "kind": "synthetic unit test only",
            "partition": "date=2020-11-01",
            "url": "local:test",
            "license": "synthetic fixture",
            "row_count": 2,
        },
    )
    result = profile(tmp_path)
    assert result["row_count"] == 2
    assert result["duplicate_rows"] == 1
    assert result["currencies"] == ["USD"]


def test_billing_guard_rejects_linked_projects(monkeypatch):
    class Response:
        def raise_for_status(self):
            pass

        def json(self):
            return {"billingEnabled": True, "billingAccountName": "test-only"}

    class Session:
        def __init__(self, credentials):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def get(self, url, timeout):
            return Response()

    monkeypatch.setattr(ga4, "default", lambda **kwargs: (object(), None))
    monkeypatch.setattr(ga4, "AuthorizedSession", Session)
    with pytest.raises(ValueError, match="billing"):
        ga4.sandbox_client("sample-test-project")


def test_dry_run_budget_fails_before_execution():
    class DryRun:
        total_bytes_processed = ga4.MAX_BYTES_PER_QUERY + 1

    class Client:
        def query(self, sql, job_config):
            assert job_config.dry_run
            return DryRun()

    with pytest.raises(ValueError, match="exceeds budget"):
        ga4._query(Client(), "SELECT 1", ga4.MAX_BYTES_PER_QUERY)
