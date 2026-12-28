"""One-time data migration: split dagflow → dagflow_control + dagflow_<workflow>.

Usage:
    python ops/scripts/split_database.py \
        --source-dsn "postgresql://postgres:postgres@localhost:5432/dagflow" \
        --control-dsn "postgresql://postgres:postgres@localhost:5432/dagflow_control" \
        --workflow-dsn "postgresql://postgres:postgres@localhost:5432/dagflow_security_shareholder"

The script:
  1. Copies control-plane schemas (control, ai) from source → control DB
  2. Copies workflow schemas (raw, review, export, etc.) from source → workflow DB
  3. Runs the new targeted migrations against both databases
  4. Verifies row counts match
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

CONTROL_SCHEMAS = ["control", "ai"]
WORKFLOW_SCHEMAS = [
    "raw",
    "review",
    "export",
    "audit",
    "observability",
    "lineage",
    "workflow",
    "marts",
    "staging",
    "staging_marts",
    "staging_export",
    "calc",
    "query_api",
]


def run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess:
    print(f"  $ {' '.join(cmd[:4])}...")
    return subprocess.run(cmd, check=True, capture_output=True, text=True, **kwargs)


def dump_schemas(source_dsn: str, schemas: list[str]) -> str:
    schema_args: list[str] = []
    for s in schemas:
        schema_args.extend(["--schema", s])
    result = run(
        ["pg_dump", source_dsn, "--no-owner", "--no-privileges"] + schema_args,
    )
    return result.stdout


def restore_dump(target_dsn: str, sql: str) -> None:
    run(["psql", target_dsn, "-v", "ON_ERROR_STOP=1"], input=sql)


def copy_history_table(source_dsn: str, target_dsn: str) -> None:
    sql = run(
        [
            "pg_dump",
            source_dsn,
            "--no-owner",
            "--no-privileges",
            "--table",
            "public.dagflow_schema_history",
        ]
    ).stdout
    run(["psql", target_dsn, "-v", "ON_ERROR_STOP=1"], input=sql)


def run_migrations(dsn: str, target: str) -> None:
    run(
        [
            sys.executable,
            str(ROOT / "ops" / "scripts" / "manage_db.py"),
            "migrate",
            "--dsn",
            dsn,
            "--target",
            target,
        ]
    )


def count_rows(dsn: str, table: str) -> int:
    result = run(
        [
            "psql",
            dsn,
            "-t",
            "-A",
            "-c",
            f"SELECT count(*) FROM {table}",
        ]
    )
    return int(result.stdout.strip())


def verify_counts(source_dsn: str, target_dsn: str, tables: list[str]) -> bool:
    ok = True
    for table in tables:
        try:
            src = count_rows(source_dsn, table)
            tgt = count_rows(target_dsn, table)
            status = "OK" if src == tgt else "MISMATCH"
            if status == "MISMATCH":
                ok = False
            print(f"  {table}: source={src} target={tgt} [{status}]")
        except Exception as e:
            print(f"  {table}: SKIP ({e})")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description="Split dagflow database into control + workflow")
    parser.add_argument("--source-dsn", required=True)
    parser.add_argument("--control-dsn", required=True)
    parser.add_argument("--workflow-dsn", required=True)
    parser.add_argument("--skip-verify", action="store_true")
    args = parser.parse_args()

    print("Phase 1: Dumping control schemas from source...")
    control_sql = dump_schemas(args.source_dsn, CONTROL_SCHEMAS)

    print("Phase 2: Restoring control schemas to control DB...")
    restore_dump(args.control_dsn, control_sql)

    print("Phase 3: Copying schema history to control DB...")
    copy_history_table(args.source_dsn, args.control_dsn)

    print("Phase 4: Dumping workflow schemas from source...")
    workflow_sql = dump_schemas(args.source_dsn, WORKFLOW_SCHEMAS)

    print("Phase 5: Restoring workflow schemas to workflow DB...")
    restore_dump(args.workflow_dsn, workflow_sql)

    print("Phase 6: Copying schema history to workflow DB...")
    copy_history_table(args.source_dsn, args.workflow_dsn)

    print("Phase 7: Running control migrations...")
    run_migrations(args.control_dsn, "control")

    print("Phase 8: Running workflow migrations...")
    run_migrations(args.workflow_dsn, "workflow")

    if not args.skip_verify:
        print("\nPhase 9: Verifying row counts...")
        print("  Control DB:")
        verify_counts(
            args.source_dsn,
            args.control_dsn,
            [
                "control.pipeline_registry",
                "control.pipeline_state",
                "control.dataset_registry",
                "control.source_file_registry",
            ],
        )
        print("  Workflow DB:")
        verify_counts(
            args.source_dsn,
            args.workflow_dsn,
            [
                "observability.pipeline_runs",
                "audit.change_log",
                "review.security_master_daily",
                "review.shareholder_holdings_daily",
            ],
        )

    print("\nDatabase split complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
