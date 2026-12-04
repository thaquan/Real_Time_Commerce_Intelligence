"""Download and convert the independent UCI Online Retail II workbook."""

import logging
import shutil
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path, PurePosixPath
from urllib.request import Request, urlopen
from zipfile import ZipFile

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq

from commerce_intelligence.acquisition.manifest import (
    new_partition,
    sha256,
    verify_manifest,
    write_manifest,
)


@dataclass
class WorkbookStats:
    """Counts and signed line value observed directly in the workbook."""

    sheet_counts: dict[str, int]
    signed_line_value: Decimal


LOGGER = logging.getLogger(__name__)
URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
LICENSE = "CC BY 4.0"
EXPECTED_ROWS = 1_067_371
MAX_BYTES = 100 * 1024 * 1024
HEADERS = (
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "Customer ID",
    "Country",
)
SCHEMA = pa.schema(
    [
        ("source_system", pa.string()),
        ("source_sheet", pa.string()),
        ("source_row", pa.int64()),
        ("invoice_id", pa.string()),
        ("stock_code", pa.string()),
        ("description", pa.string()),
        ("quantity", pa.int64()),
        ("invoice_time_original", pa.timestamp("us")),
        ("unit_price", pa.decimal128(20, 6)),
        ("customer_id", pa.string()),
        ("country", pa.string()),
        ("currency", pa.string()),
    ]
)


def extract_workbook(archive: Path, destination: Path) -> None:
    """Extract only the expected workbook, never arbitrary archive paths."""
    with ZipFile(archive) as zipped:
        members = zipped.infolist()
        if len(members) != 1:
            raise ValueError("Unexpected ZIP inventory")
        member = members[0]
        if (
            PurePosixPath(member.filename).name.lower() != "online_retail_ii.xlsx"
            or member.filename != PurePosixPath(member.filename).name
            or member.file_size > MAX_BYTES
            or member.is_dir()
        ):
            raise ValueError("Unexpected workbook path or size")
        with zipped.open(member) as source, destination.open("xb") as output:
            shutil.copyfileobj(source, output)


def download_archive(destination: Path) -> None:
    """Download the official ZIP with a bounded response size and timeout."""
    request = Request(URL, headers={"User-Agent": "CommerceIntelligence/0.1"})
    with urlopen(request, timeout=60) as response, destination.open("xb") as output:
        if response.geturl() != URL:
            raise ValueError("Unexpected download redirect")
        size = 0
        while block := response.read(1024 * 1024):
            size += len(block)
            if size > MAX_BYTES:
                raise ValueError("Download exceeds size limit")
            output.write(block)
        if not size:
            raise ValueError("Empty download")
        length = response.headers.get("Content-Length")
        if length is not None and size != int(length):
            raise ValueError("Incomplete download")


def _text(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _row(values: tuple, sheet: str, number: int) -> dict:
    invoice, stock, description, quantity, timestamp, price, customer, country = values
    if timestamp is not None and (
        not isinstance(timestamp, datetime) or timestamp.tzinfo is not None
    ):
        raise ValueError(f"Unexpected invoice timestamp at {sheet}:{number}")
    if quantity is not None and int(quantity) != quantity:
        raise ValueError(f"Non-integral quantity at {sheet}:{number}")
    money = Decimal(str(price)) if price is not None else None
    if money is not None and money != money.quantize(Decimal("0.000001")):
        raise ValueError(f"Unexpected price precision at {sheet}:{number}")
    return {
        "source_system": "uci",
        "source_sheet": sheet,
        "source_row": number,
        "invoice_id": _text(invoice),
        "stock_code": _text(stock),
        "description": _text(description),
        "quantity": int(quantity) if quantity is not None else None,
        "invoice_time_original": timestamp,
        "unit_price": money,
        "customer_id": _text(customer),
        "country": _text(country),
        "currency": "GBP",
    }


def convert_workbook(workbook: Path, directory: Path) -> WorkbookStats:
    """Write typed, compressed Parquet per sheet, preserving all source rows."""
    book = openpyxl.load_workbook(workbook, read_only=True, data_only=True)
    counts = {}
    signed_value = Decimal(0)
    try:
        for index, sheet in enumerate(book.worksheets, start=1):
            rows = sheet.iter_rows(values_only=True)
            if tuple(next(rows)) != HEADERS:
                raise ValueError(f"Unexpected headers in {sheet.title}")
            count = 0
            batch = []
            with pq.ParquetWriter(
                directory / f"sheet-{index}.parquet", SCHEMA, compression="zstd"
            ) as writer:
                for number, values in enumerate(rows, start=2):
                    if all(value is None for value in values):
                        continue
                    batch.append(_row(values, sheet.title, number))
                    if values[3] is not None and values[5] is not None:
                        signed_value += Decimal(str(values[5])) * int(values[3])
                    count += 1
                    if len(batch) == 10_000:
                        writer.write_table(pa.Table.from_pylist(batch, schema=SCHEMA))
                        batch.clear()
                if batch:
                    writer.write_table(pa.Table.from_pylist(batch, schema=SCHEMA))
            counts[sheet.title] = count
            LOGGER.info("Converted UCI sheet %s: %d rows", sheet.title, count)
    finally:
        book.close()
    return WorkbookStats(counts, signed_value)


def acquire(root: Path, partition: date, archive: Path | None = None) -> dict:
    """Acquire immutable official data and reconcile the typed output."""
    key = f"date={partition.isoformat()}"
    raw = root / "data/raw/uci" / key
    curated = root / "data/curated/uci" / key
    metadata = {
        "source_system": "uci",
        "partition": key,
        "url": URL,
        "license": LICENSE,
        "citation": "Chen, D. (2012). Online Retail II. https://doi.org/10.24432/C5CG6D",
        "timezone": "Original workbook time; timezone not specified by source",
        "expected_row_count": EXPECTED_ROWS,
    }
    if not raw.exists():
        with new_partition(raw) as stage:
            if archive is None:
                download_archive(stage / "source.zip")
                method = "official HTTPS download"
            else:
                if not 0 < archive.stat().st_size <= MAX_BYTES:
                    raise ValueError("Invalid supplied ZIP size")
                shutil.copyfile(archive, stage / "source.zip")
                method = "locally supplied ZIP; origin supplied by operator"
            extract_workbook(stage / "source.zip", stage / "source.xlsx")
            write_manifest(stage, {**metadata, "acquisition_method": method})
    raw_manifest = verify_manifest(raw)
    if raw_manifest["url"] != URL or raw_manifest["partition"] != key:
        raise ValueError("UCI source or partition mismatch")
    if archive is not None and sha256(archive) != sha256(raw / "source.zip"):
        raise ValueError("Supplied ZIP differs from immutable raw partition")
    workbook_hash = sha256(raw / "source.xlsx")
    if not curated.exists():
        with new_partition(curated) as stage:
            stats = convert_workbook(raw / "source.xlsx", stage)
            counts = stats.sheet_counts
            total = sum(counts.values())
            actual = sum(pq.ParquetFile(path).metadata.num_rows for path in stage.glob("*.parquet"))
            if actual != total or total != EXPECTED_ROWS or len(counts) != 2:
                raise ValueError(f"UCI reconciliation failed: workbook={total}, parquet={actual}")
            write_manifest(
                stage,
                {
                    **metadata,
                    "row_count": total,
                    "sheet_counts": counts,
                    "source_signed_line_value_gbp": str(stats.signed_line_value),
                    "acquisition_method": raw_manifest["acquisition_method"],
                    "workbook_sha256": workbook_hash,
                },
            )
    result = verify_manifest(curated)
    if result["workbook_sha256"] != workbook_hash or result["row_count"] != EXPECTED_ROWS:
        raise ValueError("Curated data does not match the source")
    return result
