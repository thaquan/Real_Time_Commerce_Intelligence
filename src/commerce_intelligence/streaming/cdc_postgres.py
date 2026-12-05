"""Provision a restricted local pgoutput replication stream."""

import secrets
from pathlib import Path

import psycopg
from psycopg import sql

from commerce_intelligence.simulator.database import connect
from commerce_intelligence.simulator.generator import COLUMNS

ROLE = "commerce_cdc"
PUBLICATION = "commerce_cdc"
SLOT = "commerce_cdc"
TABLES = tuple(COLUMNS)
WARN_BYTES = 256 * 1024 * 1024
CRITICAL_BYTES = 768 * 1024 * 1024


def wal_status(retained: int, wal_status: str | None) -> str:
    """Warn before the configured 1 GiB slot limit, including invalidated slots."""
    if retained < 0:
        raise ValueError("Negative WAL retention")
    if wal_status in ("lost", "unreserved") or retained >= CRITICAL_BYTES:
        return "critical"
    return "warning" if retained >= WARN_BYTES else "ok"


def password(root: Path) -> str:
    """Persist a separate local password without putting it in tracked files."""
    path = root / ".local" / "cdc-password.txt"
    path.parent.mkdir(exist_ok=True)
    if not path.exists():
        with path.open("x", encoding="ascii") as stream:
            stream.write(secrets.token_hex(32))
    value = path.read_text(encoding="ascii").strip()
    if len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
        raise ValueError("Invalid local CDC password file")
    return value


def provision(root: Path) -> dict:
    """Create only the owned publication/slot; fail on incompatible existing state."""
    secret = password(root)
    with connect(root) as admin:
        with admin.cursor() as cur:
            cur.execute("SHOW wal_level")
            if cur.fetchone()[0] != "logical":
                raise RuntimeError("PostgreSQL must use wal_level=logical")
            cur.execute("SELECT current_database()")
            database = cur.fetchone()[0]
            cur.execute(
                "SELECT rolcanlogin, rolreplication, rolsuper, rolcreatedb, "
                "rolcreaterole, rolbypassrls FROM pg_roles WHERE rolname=%s",
                (ROLE,),
            )
            attrs = cur.fetchone()
            if attrs is None:
                cur.execute(
                    sql.SQL(
                        "CREATE ROLE {} LOGIN REPLICATION NOSUPERUSER NOCREATEDB "
                        "NOCREATEROLE NOBYPASSRLS PASSWORD {}"
                    ).format(sql.Identifier(ROLE), sql.Literal(secret))
                )
            elif attrs != (True, True, False, False, False, False):
                raise RuntimeError("Existing replication role has incompatible attributes")
            cur.execute(
                "SELECT count(*) FROM pg_auth_members WHERE member=(SELECT oid FROM pg_roles WHERE rolname=%s)",
                (ROLE,),
            )
            if cur.fetchone()[0]:
                raise RuntimeError("Replication role must not inherit other roles")
            cur.execute(
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                    sql.Identifier(database), sql.Identifier(ROLE)
                )
            )
            cur.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(sql.Identifier(ROLE)))
            tables = sql.SQL(", ").join(sql.Identifier("public", table) for table in TABLES)
            cur.execute(
                sql.SQL("GRANT SELECT ON TABLE {} TO {}").format(tables, sql.Identifier(ROLE))
            )
            cur.execute(
                "SELECT puballtables,pubinsert,pubupdate,pubdelete,pubtruncate FROM pg_publication WHERE pubname=%s",
                (PUBLICATION,),
            )
            existing = cur.fetchone()
            if existing is None:
                cur.execute(
                    sql.SQL(
                        "CREATE PUBLICATION {} FOR TABLE {} WITH (publish = 'insert, update, delete')"
                    ).format(sql.Identifier(PUBLICATION), tables)
                )
            elif existing != (False, True, True, True, False):
                raise RuntimeError("Existing publication operation policy differs")
            cur.execute(
                "SELECT schemaname,tablename FROM pg_publication_tables WHERE pubname=%s",
                (PUBLICATION,),
            )
            if set(cur.fetchall()) != {("public", table) for table in TABLES}:
                raise RuntimeError("Existing publication table set differs")
            for table in TABLES:
                cur.execute(
                    "SELECT has_table_privilege(%s,%s,'SELECT'), "
                    "has_table_privilege(%s,%s,'INSERT,UPDATE,DELETE,TRUNCATE')",
                    (ROLE, f"public.{table}", ROLE, f"public.{table}"),
                )
                if cur.fetchone() != (True, False):
                    raise RuntimeError("Replication role privilege drift")
            cur.execute("SELECT has_schema_privilege(%s,'public','CREATE')", (ROLE,))
            if cur.fetchone()[0]:
                raise RuntimeError("Replication role can create schema objects")
    with connect(root) as admin:
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute(
                "SELECT plugin,database,slot_type FROM pg_replication_slots WHERE slot_name=%s",
                (SLOT,),
            )
            existing = cur.fetchone()
            if existing is None:
                cur.execute(
                    "SELECT slot_name FROM pg_create_logical_replication_slot(%s,'pgoutput')",
                    (SLOT,),
                )
            elif existing != ("pgoutput", database, "logical"):
                raise RuntimeError("Existing replication slot is incompatible")
    # Test password authentication and read permissions independently of the administrator.
    with connect(root) as admin:
        info = admin.info
        with psycopg.connect(
            host=info.host,
            port=info.port,
            dbname=info.dbname,
            user=ROLE,
            password=secret,
            connect_timeout=5,
        ) as reader:
            with reader.cursor() as cur:
                for table in TABLES:
                    cur.execute(
                        sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.Identifier("public", table))
                    )
    return status(root)


def status(root: Path) -> dict:
    """Inspect retained WAL and slot validity without advancing or dropping a slot."""
    with connect(root) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT slot_name,plugin,active,wal_status,"
            "pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint,"
            "pg_wal_lsn_diff(pg_current_wal_lsn(),confirmed_flush_lsn)::bigint "
            "FROM pg_replication_slots WHERE slot_name=%s",
            (SLOT,),
        )
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("CDC replication slot is missing")
        name, plugin, active, state, retained, lag = row
        cur.execute("SHOW max_slot_wal_keep_size")
        limit = cur.fetchone()[0]
        return {
            "slot": name,
            "plugin": plugin,
            "active": active,
            "wal_status": state,
            "retained_bytes": retained,
            "unconfirmed_bytes": lag,
            "configured_limit": limit,
            "alert": wal_status(retained or 0, state),
            "tables": list(TABLES),
        }
