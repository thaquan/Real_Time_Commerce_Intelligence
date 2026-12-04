"""Run the same free local checks as CI, including SQL by explicit dialect."""

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SQL_DIALECTS = {
    "sql/oltp": "postgres",
    "sql/clickhouse": "clickhouse",
    "sql/analytics": "clickhouse",
    "sql/bigquery": "bigquery",
    "sql/validation/postgres": "postgres",
    "sql/validation/clickhouse": "clickhouse",
    "sql/validation/bigquery": "bigquery",
    "sql/validation/duckdb": "duckdb",
    "tests/fixtures/sql/postgres": "postgres",
    "tests/fixtures/sql/clickhouse": "clickhouse",
}


def run(*args: str) -> None:
    """Run a quality command and fail on nonzero exit."""
    print("CHECK:", " ".join(args), flush=True)
    subprocess.run([sys.executable, "-m", *args], cwd=ROOT, check=True)


def main() -> None:
    """Validate code, tests and SQL; reject unknown dialect locations."""
    run("ruff", "check", "src", "tests", "scripts")
    run("ruff", "format", "--check", "src", "tests", "scripts")
    run("pytest", "-q")
    paths = sorted(
        set((ROOT / "sql").rglob("*.sql"))
        | set((ROOT / "tests" / "fixtures" / "sql").rglob("*.sql"))
    )
    by_dialect: dict[str, list[str]] = {}
    for path in paths:
        relative = path.relative_to(ROOT).as_posix()
        matches = [
            (prefix, dialect)
            for prefix, dialect in SQL_DIALECTS.items()
            if relative.startswith(prefix + "/")
        ]
        if not matches:
            raise SystemExit(f"No SQL dialect configured for {relative}")
        _, dialect = max(matches, key=lambda item: len(item[0]))
        by_dialect.setdefault(dialect, []).append(relative)
    if not by_dialect:
        print("SQL lint: SKIP (no SQL files)")
    for dialect, files in sorted(by_dialect.items()):
        run("sqlfluff", "lint", "--dialect", dialect, *files)


if __name__ == "__main__":
    main()
