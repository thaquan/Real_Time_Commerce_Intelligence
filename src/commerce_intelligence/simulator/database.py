"""Persist a synthetic run atomically and reconcile the relational snapshot."""

import os
from pathlib import Path

import psycopg
from psycopg import sql

from commerce_intelligence.simulator.generator import COLUMNS, CommerceRun


def connect(root: Path) -> psycopg.Connection:
    """Read local Compose settings without logging credentials."""
    settings = {}
    if (root / ".env").exists():
        for line in (root / ".env").read_text(encoding="utf-8-sig").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                settings[key.strip()] = value.strip().strip('"').strip("'")
    settings.update(
        {
            key: os.environ[key]
            for key in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_PORT")
            if key in os.environ
        }
    )
    if not settings.get("POSTGRES_PASSWORD"):
        raise ValueError("Local POSTGRES_PASSWORD is required")
    return psycopg.connect(
        host="127.0.0.1",
        port=int(settings.get("POSTGRES_PORT", "15432")),
        dbname=settings.get("POSTGRES_DB", "commerce"),
        user=settings.get("POSTGRES_USER", "commerce"),
        password=settings["POSTGRES_PASSWORD"],
        connect_timeout=5,
    )


def persist(connection: psycopg.Connection, root: Path, run: CommerceRun) -> None:
    """Insert immutable run rows, reject conflicts and roll back on violations."""
    with connection.transaction(), connection.cursor() as cursor:
        tables = sql.SQL(", ").join(map(sql.Identifier, COLUMNS))
        # Serialize simulator writers while checking cross-table financial invariants.
        cursor.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(tables))
        for table, columns in COLUMNS.items():
            fields = sql.SQL(", ").join(map(sql.Identifier, columns))
            insert = sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING").format(
                sql.Identifier(table),
                fields,
                sql.SQL(", ").join(sql.Placeholder() for _ in columns),
                sql.Identifier(columns[0]),
            )
            cursor.executemany(insert, run.rows[table])
            select = sql.SQL("SELECT {} FROM {} WHERE {} = ANY(%s)").format(
                fields,
                sql.Identifier(table),
                sql.Identifier(columns[0]),
            )
            cursor.execute(select, ([row[0] for row in run.rows[table]],))
            if set(cursor.fetchall()) != set(run.rows[table]):
                raise ValueError(f"Conflicting persisted rows in {table}")
        cursor.execute((root / "sql/oltp/002_invariants.sql").read_text(encoding="utf-8"))
        violations = cursor.fetchall()
        if violations:
            raise ValueError(f"Transaction invariants failed: {len(violations)}")
