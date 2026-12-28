"""The warehouse database and its tables are created where they are missing."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pymssql
import pytest
from dagflow_dagster import warehouse
from dagflow_dagster.warehouse import WarehouseClient


class FakeServer:
    """A SQL Server that knows its databases and which of them hold the tables."""

    def __init__(self, databases: set[str], with_tables: set[str]) -> None:
        self.databases = set(databases)
        self.with_tables = set(with_tables)
        self.statements: list[tuple[str, str]] = []

    def connect(self, **kwargs: Any) -> FakeConnection:
        database = kwargs["database"]
        if database not in self.databases:
            raise RuntimeError(f"Login failed: cannot open database {database}")
        return FakeConnection(self, database)


class FakeConnection:
    def __init__(self, server: FakeServer, database: str) -> None:
        self.server = server
        self.database = database
        self.row: dict[str, Any] | None = None

    def autocommit(self, value: bool) -> None:
        pass

    def commit(self) -> None:
        pass

    def close(self) -> None:
        pass

    def cursor(self) -> FakeConnection:
        return self

    def __enter__(self) -> FakeConnection:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self.server.statements.append((self.database, sql))
        if sql.startswith("SELECT 1 FROM sys.databases"):
            self.row = {"": 1} if params[0] in self.server.databases else None
        elif sql.startswith("CREATE DATABASE "):
            quoted = sql.removeprefix("CREATE DATABASE ")
            self.server.databases.add(quoted[1:-1].replace("]]", "]"))
        elif sql.startswith("SELECT OBJECT_ID"):
            held = self.database in self.server.with_tables
            self.row = {"table_id": 42 if held else None}
        elif sql.startswith("CREATE TABLE"):
            self.server.with_tables.add(self.database)

    def fetchone(self) -> dict[str, Any] | None:
        return self.row


@pytest.fixture
def schema_file(tmp_path: Any) -> str:
    path = tmp_path / "schema.sql"
    path.write_text("CREATE TABLE audit.pipeline_runs (id int)\nGO\n", encoding="utf-8")
    return str(path)


def _server(monkeypatch: pytest.MonkeyPatch, databases: set[str], with_tables: set[str]) -> Any:
    server = FakeServer(databases, with_tables)
    monkeypatch.setattr(warehouse.pymssql, "connect", server.connect)
    return server


def test_a_new_server_gets_the_database_and_the_tables(
    monkeypatch: pytest.MonkeyPatch, schema_file: str
) -> None:
    server = _server(monkeypatch, {"master"}, set())

    message = WarehouseClient(database="dagflow_warehouse").initialise(schema_file)

    assert server.databases == {"master", "dagflow_warehouse"}
    assert server.with_tables == {"dagflow_warehouse"}
    assert message == "Warehouse dagflow_warehouse: database created, tables created."


def test_a_warehouse_in_place_is_left_as_it_is(
    monkeypatch: pytest.MonkeyPatch, schema_file: str
) -> None:
    server = _server(monkeypatch, {"master", "dagflow_warehouse"}, {"dagflow_warehouse"})

    message = WarehouseClient(database="dagflow_warehouse").initialise(schema_file)

    assert not [sql for _, sql in server.statements if sql.startswith("CREATE")]
    assert message == "Warehouse dagflow_warehouse: database and tables already in place."


def test_an_empty_database_gets_the_tables(
    monkeypatch: pytest.MonkeyPatch, schema_file: str
) -> None:
    server = _server(monkeypatch, {"master", "dagflow_warehouse"}, set())

    message = WarehouseClient(database="dagflow_warehouse").initialise(schema_file)

    created = [sql for _, sql in server.statements if sql.startswith("CREATE")]
    assert created == ["CREATE TABLE audit.pipeline_runs (id int)"]
    assert message == "Warehouse dagflow_warehouse: tables created in the existing database."


def test_the_database_created_is_the_one_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    server = _server(monkeypatch, {"master"}, set())

    assert WarehouseClient(database="gold]store").ensure_database() is True

    assert ("master", "CREATE DATABASE [gold]]store]") in server.statements
    assert "gold]store" in server.databases
    assert "dagflow_warehouse" not in server.databases
    assert WarehouseClient(database="gold]store").ensure_database() is False


# init_warehouse lives in ops/scripts, which is not a package: put it on the path first.
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "ops" / "scripts"))
import init_warehouse  # noqa: E402


class StartingServer:
    """A warehouse whose server refuses the first connections, as it does while it starts."""

    def __init__(self, refusals: int) -> None:
        self.refusals = refusals
        self.attempts = 0

    def initialise(self, schema: str) -> str:
        self.attempts += 1
        if self.attempts <= self.refusals:
            raise pymssql.OperationalError(20009, b"Adaptive Server is unavailable")
        return f"Warehouse ready from {schema}."


class Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self.pauses: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.pauses.append(seconds)
        self.now += seconds


def test_the_script_waits_for_a_server_that_is_still_starting() -> None:
    server, clock, said = StartingServer(refusals=4), Clock(), []

    message = init_warehouse.initialise_when_ready(
        server, "schema.sql", 180, sleep=clock.sleep, clock=clock, say=said.append
    )

    assert message == "Warehouse ready from schema.sql."
    assert server.attempts == 5
    assert clock.pauses == [3.0] * 4
    assert said == ["Waiting up to 180 s for SQL Server to accept connections."]


def test_a_server_that_answers_at_once_is_not_waited_for() -> None:
    server, clock, said = StartingServer(refusals=0), Clock(), []

    init_warehouse.initialise_when_ready(
        server, "schema.sql", 180, sleep=clock.sleep, clock=clock, say=said.append
    )

    assert server.attempts == 1
    assert clock.pauses == []
    assert said == []


def test_a_server_that_never_answers_raises_its_own_refusal() -> None:
    server, clock = StartingServer(refusals=10_000), Clock()

    with pytest.raises(pymssql.OperationalError, match="Adaptive Server is unavailable"):
        init_warehouse.initialise_when_ready(
            server, "schema.sql", 30, sleep=clock.sleep, clock=clock, say=lambda _: None
        )

    assert clock.now == 30.0
