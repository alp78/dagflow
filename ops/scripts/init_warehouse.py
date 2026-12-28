"""Create the SQL Server warehouse and its tables where they are missing.

A pipeline writes to the warehouse on its first load. Nothing created the
database on a new installation, so that first load failed on a refused login.
`make db-init` runs this from the host, next to the PostgreSQL migrations, and
running it again on a warehouse that is in place changes nothing.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from dagflow_dagster.warehouse import WarehouseClient

SCHEMA = Path(__file__).resolve().parents[2] / "db" / "warehouse" / "001_initial_schema.sql"


def build_parser() -> argparse.ArgumentParser:
    env = os.environ
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    # The host is the published port of the sqlserver service, not the name the
    # containers use, so WAREHOUSE_HOST is not read here.
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=int(env.get("SQLSERVER_PORT", "1433")))
    parser.add_argument("--user", default=env.get("WAREHOUSE_USER", "sa"))
    parser.add_argument(
        "--password",
        default=env.get("WAREHOUSE_PASSWORD") or env.get("MSSQL_SA_PASSWORD") or "Dagflow1!Strong",
    )
    parser.add_argument("--database", default=env.get("WAREHOUSE_DATABASE", "dagflow_warehouse"))
    parser.add_argument("--schema", type=Path, default=SCHEMA)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    client = WarehouseClient(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        database=args.database,
    )
    print(client.initialise(str(args.schema)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
