"""Create the SQL Server warehouse and its tables where they are missing.

A pipeline writes to the warehouse on its first load, so the database and its
tables have to exist before it. `make db-init` runs this from the host, next to
the PostgreSQL migrations. SQL Server takes longer to start than the other
services: the script waits until it accepts connections. Running it again on a
warehouse that is in place changes nothing.
"""

from __future__ import annotations

import argparse
import os
import time
from collections.abc import Callable
from pathlib import Path

import pymssql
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
    parser.add_argument(
        "--wait",
        type=float,
        default=180.0,
        help="seconds to wait for SQL Server to accept connections (default: 180)",
    )
    return parser


def initialise_when_ready(
    client: WarehouseClient,
    schema: str,
    wait: float,
    *,
    pause: float = 3.0,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    say: Callable[[str], None] = print,
) -> str:
    """Initialise the warehouse once SQL Server accepts connections.

    A server that is starting refuses the connection, or the login. Both are
    tried again until `wait` seconds have passed. The last refusal is then
    raised as it came, so that a wrong password is not hidden behind a timeout.
    """
    deadline = clock() + wait
    announced = False
    while True:
        try:
            return client.initialise(schema)
        except pymssql.OperationalError:
            if clock() >= deadline:
                raise
            if not announced:
                say(f"Waiting up to {wait:.0f} s for SQL Server to accept connections.")
                announced = True
            sleep(pause)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    client = WarehouseClient(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        database=args.database,
    )
    print(initialise_when_ready(client, str(args.schema), args.wait))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
