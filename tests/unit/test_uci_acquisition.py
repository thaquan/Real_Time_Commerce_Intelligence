from datetime import datetime
from decimal import Decimal
from zipfile import ZipFile

import openpyxl
import pyarrow.parquet as pq
import pytest

from commerce_intelligence.acquisition import uci
from commerce_intelligence.acquisition.manifest import write_manifest
from commerce_intelligence.acquisition.profile import profile


def _workbook(path):
    book = openpyxl.Workbook()
    sheet = book.active
    sheet.title = "Year 2009-2010"
    sheet.append(uci.HEADERS)
    timestamp = datetime(2009, 12, 1, 8, 0)
    row = ("00123", 10001, "Test item", 2, timestamp, 1.25, 12345, "United Kingdom")
    sheet.append(row)
    sheet.append(row)
    sheet.append(("C00123", 10001, None, -1, timestamp, 1.25, None, "United Kingdom"))
    sheet = book.create_sheet("Year 2010-2011")
    sheet.append(uci.HEADERS)
    sheet.append(("00456", "A01", "Test item", 1, datetime(2011, 1, 1), 2.50, 43210, "France"))
    book.save(path)


def test_safe_extract_and_convert_real_workbook(tmp_path):
    original = tmp_path / "fixture.xlsx"
    archive = tmp_path / "fixture.zip"
    _workbook(original)
    with ZipFile(archive, "w") as zipped:
        zipped.write(original, "online_retail_II.xlsx")
    extracted = tmp_path / "extracted.xlsx"
    uci.extract_workbook(archive, extracted)
    output = tmp_path / "output"
    output.mkdir()
    stats = uci.convert_workbook(extracted, output)
    assert stats.signed_line_value == Decimal("6.25")
    assert stats.sheet_counts == {"Year 2009-2010": 3, "Year 2010-2011": 1}
    rows = pq.read_table(output / "sheet-1.parquet").to_pylist()
    assert rows[0]["invoice_id"] == "00123"
    assert rows[0]["unit_price"] == Decimal("1.250000")
    assert rows[2]["customer_id"] is None
    assert rows[0]["invoice_time_original"].tzinfo is None
    write_manifest(
        output,
        {
            "source_system": "uci",
            "row_count": 4,
            "partition": "date=2026-12-03",
            "url": "local:test",
            "license": "synthetic fixture",
            "sheet_counts": stats.sheet_counts,
            "source_signed_line_value_gbp": str(stats.signed_line_value),
        },
    )
    result = profile(output)
    assert result["row_count"] == result["unique_keys"] == 4
    assert result["duplicate_rows"] == 1
    assert result["null_customer"] == result["negative_quantity"] == 1
    assert result["currencies"] == ["GBP"]
    assert result["signed_line_value"] == Decimal("6.25")


@pytest.mark.parametrize(
    "name", ["../online_retail_II.xlsx", "unexpected.xlsx", "folder/online_retail_II.xlsx"]
)
def test_reject_unsafe_zip_member(tmp_path, name):
    archive = tmp_path / "fixture.zip"
    with ZipFile(archive, "w") as zipped:
        zipped.writestr(name, b"not a workbook")
    with pytest.raises(ValueError, match="Unexpected workbook"):
        uci.extract_workbook(archive, tmp_path / "extracted.xlsx")
    assert not (tmp_path / "extracted.xlsx").exists()


def test_invalid_headers_fail(tmp_path):
    path = tmp_path / "wrong.xlsx"
    book = openpyxl.Workbook()
    book.active.append(["wrong"])
    book.save(path)
    with pytest.raises(ValueError, match="headers"):
        uci.convert_workbook(path, tmp_path)


def test_invalid_numeric_and_timestamp_fail():
    base = ("1", "2", "item", 1.5, datetime(2010, 1, 1), 1, None, "UK")
    with pytest.raises(ValueError, match="Non-integral quantity"):
        uci._row(base, "fixture", 2)
    with pytest.raises(ValueError, match="timestamp"):
        uci._row(("1", "2", "item", 1, "bad", 1, None, "UK"), "fixture", 2)
