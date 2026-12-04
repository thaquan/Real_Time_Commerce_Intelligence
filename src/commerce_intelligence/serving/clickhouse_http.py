"""Minimal authenticated synchronous ClickHouse HTTP transport."""

import json
import os
import re
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,62}\Z")


def identifier(value: str) -> str:
    """Reject unsafe SQL database identifiers."""
    if not IDENTIFIER.fullmatch(value):
        raise ValueError("Invalid ClickHouse identifier")
    return value


class ClickHouse:
    """Send bounded synchronous requests without payloads or credentials in logs."""

    def __init__(self, url: str, database: str, user: str, password: str):
        parsed = urlsplit(url)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or parsed.path not in {"", "/"}
        ):
            raise ValueError("Expected ClickHouse HTTP endpoint without embedded credentials")
        self.url = url.rstrip("/")
        self.database = identifier(database)
        self.headers = {"X-ClickHouse-User": user, "X-ClickHouse-Key": password}

    @classmethod
    def from_env(cls, database: str, url: str = "http://clickhouse:8123"):
        """Resolve credentials at runtime."""
        return cls(url, database, os.environ["CLICKHOUSE_USER"], os.environ["CLICKHOUSE_PASSWORD"])

    def request(self, sql: str, data: bytes | None = None, database: str | None = None) -> bytes:
        """Execute one statement and fail visibly on unsuccessful inserts."""
        params = {
            "database": identifier(database or self.database),
            "wait_end_of_query": "1",
            "async_insert": "0",
        }
        if data is not None:
            params["query"] = sql
        req = Request(
            f"{self.url}/?{urlencode(params)}",
            data=sql.encode() if data is None else data,
            headers=self.headers,
            method="POST",
        )
        try:
            with urlopen(req, timeout=30) as response:
                return response.read()
        except HTTPError as exc:
            raise RuntimeError(f"ClickHouse HTTP failure ({exc.code})") from None

    def initialize(self, sql_directory: Path) -> None:
        """Install the versioned schema into the selected database."""
        self.request(f"CREATE DATABASE IF NOT EXISTS {self.database}", database="default")
        for path in sorted(sql_directory.glob("00*_*.sql")):
            self.request(path.read_text(encoding="utf-8"))

    def rows(self, sql: str) -> list[dict]:
        """Return JSONEachRow query results."""
        return [json.loads(line) for line in self.request(f"{sql} FORMAT JSONEachRow").splitlines()]
