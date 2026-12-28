from __future__ import annotations

import argparse
import hashlib
import re
import sys
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parents[2]
LOCK_KEY = 824_377_111
_BEGIN = re.compile(r"\s*begin\s*;\s*$", re.IGNORECASE)
_COMMIT = re.compile(r"\s*commit\s*;\s*$", re.IGNORECASE)

_TARGET_DIRS = {
    "legacy": (ROOT / "db" / "migrations", ROOT / "db" / "seeds"),
    "control": (ROOT / "db" / "migrations" / "control", ROOT / "db" / "seeds" / "control"),
    "workflow": (ROOT / "db" / "migrations" / "workflow", ROOT / "db" / "seeds" / "workflow"),
}
HISTORY_TABLE_SQL = """
create table if not exists public.dagflow_schema_history (
    change_type text not null,
    version text not null,
    checksum text not null,
    applied_at timestamptz not null default timezone('utc', now()),
    primary key (change_type, version)
);
"""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Dagflow SQL migration and seed runner")
    parser.add_argument("command", choices=["migrate", "seed", "status"])
    parser.add_argument("--dsn", required=True, help="PostgreSQL connection string")
    parser.add_argument(
        "--target",
        choices=["legacy", "control", "workflow"],
        default="legacy",
        help="Which migration set to apply (default: legacy = flat db/migrations/)",
    )
    return parser.parse_args()


def checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def discover(kind: str, target: str = "legacy") -> list[Path]:
    migrations_dir, seeds_dir = _TARGET_DIRS[target]
    base_dir = migrations_dir if kind == "migration" else seeds_dir
    if not base_dir.exists():
        return []
    return sorted(base_dir.glob("*.sql"))


def ensure_history_table(conn: psycopg.Connection) -> None:
    with conn.cursor() as cursor:
        cursor.execute(HISTORY_TABLE_SQL)
    conn.commit()


def fetch_applied(conn: psycopg.Connection, kind: str) -> dict[str, str]:
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """
            select version, checksum
            from public.dagflow_schema_history
            where change_type = %s
            order by version
            """,
            (kind,),
        )
        rows = cursor.fetchall()
    return {row["version"]: row["checksum"] for row in rows}


def without_own_transaction(sql: str) -> str:
    """Drop the BEGIN and COMMIT a script wraps itself in.

    apply_change() runs each file in one transaction together with its history
    row. A script that commits on its own ends that transaction early, and the
    runner then fails releasing a savepoint that no longer exists. Only an
    outermost pair is dropped: the first and the last statement line.
    """
    lines = sql.splitlines(keepends=True)
    statements = [
        index
        for index, line in enumerate(lines)
        if line.strip() and not line.lstrip().startswith("--")
    ]
    if len(statements) < 2:
        return sql
    first, last = statements[0], statements[-1]
    if not (_BEGIN.match(lines[first]) and _COMMIT.match(lines[last])):
        return sql
    lines[first] = lines[last] = "\n"
    return "".join(lines)


def apply_change(conn: psycopg.Connection, kind: str, path: Path) -> None:
    sql = without_own_transaction(path.read_text(encoding="utf-8"))
    digest = checksum(path)
    with conn.transaction():
        with conn.cursor() as cursor:
            cursor.execute(sql)
            cursor.execute(
                """
                insert into public.dagflow_schema_history (change_type, version, checksum)
                values (%s, %s, %s)
                on conflict (change_type, version) do update
                set checksum = excluded.checksum,
                    applied_at = timezone('utc', now())
                """,
                (kind, path.name, digest),
            )


def run_changes(conn: psycopg.Connection, kind: str, target: str = "legacy") -> int:
    applied = fetch_applied(conn, kind)
    files = discover(kind, target)
    executed = 0
    for path in files:
        digest = checksum(path)
        if path.name in applied:
            if applied[path.name] != digest:
                raise RuntimeError(
                    f"{kind} {path.name} has changed after being applied. "
                    "Create a new numbered SQL file instead of editing history."
                )
            continue
        print(f"Applying {kind}: {path.name}")
        apply_change(conn, kind, path)
        executed += 1
    return executed


def needs_legacy_bootstrap(conn: psycopg.Connection) -> bool:
    """Whether a workflow database still lacks the tables its own set alters.

    db/migrations/workflow/061 says how such a database is made: the legacy set
    first, which creates the tables and functions, then the workflow set. The
    Makefile applied the workflow set alone, and a fresh installation stopped at
    064 on a table that was never created. A database split off an existing
    installation already holds the tables and is left as it is.
    """
    with conn.cursor() as cursor:
        cursor.execute("select to_regclass('observability.pipeline_runs') is null")
        row = cursor.fetchone()
    return bool(row and row[0])


def print_status(conn: psycopg.Connection) -> None:
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """
            select change_type, version, checksum, applied_at
            from public.dagflow_schema_history
            order by change_type, version
            """
        )
        rows = cursor.fetchall()
    if not rows:
        print("No migrations or seeds have been applied yet.")
        return
    for row in rows:
        print(
            f"{row['change_type']:>9}  {row['version']:<40}  "
            f"{row['applied_at'].isoformat()}  {row['checksum'][:12]}"
        )


def main() -> int:
    args = parse_args()
    change_type = "migration" if args.command == "migrate" else "seed"
    with psycopg.connect(args.dsn, autocommit=False) as conn:
        ensure_history_table(conn)
        with conn.cursor() as cursor:
            cursor.execute("select pg_advisory_lock(%s)", (LOCK_KEY,))
        try:
            if args.command == "status":
                print_status(conn)
                conn.commit()
                return 0
            executed = 0
            if (
                change_type == "migration"
                and args.target == "workflow"
                and needs_legacy_bootstrap(conn)
            ):
                print("Empty workflow database: applying the legacy migrations first.")
                executed += run_changes(conn, change_type, "legacy")
            executed += run_changes(conn, change_type, args.target)
            conn.commit()
        finally:
            with conn.cursor() as cursor:
                cursor.execute("select pg_advisory_unlock(%s)", (LOCK_KEY,))
            conn.commit()
    print(f"Applied {executed} {change_type}(s).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
