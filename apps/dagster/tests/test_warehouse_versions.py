"""An ingestion closes every version it supersedes, whatever run wrote it."""

from __future__ import annotations

import re
from datetime import date
from typing import Any
from uuid import UUID

import pytest
from dagflow_dagster import warehouse
from dagflow_dagster.warehouse import WarehouseClient

RUN = UUID("053d41aa-e5af-5d6e-9f62-d0bdee0e6967")
OTHER_RUN = UUID("11111111-2222-5333-8444-555555555555")
DAY = date(2026, 12, 28)


def _groups(pattern: str, sql: str) -> tuple[str, ...]:
    match = re.match(pattern, sql)
    assert match is not None, sql
    return match.groups()


class FakeWarehouse:
    """Tables held in memory, read and written through the client's own SQL."""

    def __init__(self) -> None:
        self.tables: dict[str, list[dict[str, Any]]] = {}

    def connect(self, **_: Any) -> FakeWarehouse:
        return self

    def cursor(self) -> FakeWarehouse:
        return self

    def __enter__(self) -> FakeWarehouse:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def commit(self) -> None:
        pass

    def close(self) -> None:
        pass

    def callproc(self, name: str, params: tuple[Any, ...]) -> None:
        raise AssertionError(f"the client called the procedure {name}")

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        if sql.startswith("INSERT INTO "):
            table, columns = _groups(r"INSERT INTO (\S+) \(([^)]*)\)", sql)
            names = [c.strip() for c in columns.split(",")]
            row = dict(zip(names, params, strict=True))
            self.tables.setdefault(table, []).append({**row, "is_current": 1})
            return
        table, where = _groups(r"UPDATE (\S+) SET .* WHERE (.*)$", sql)
        assert "is_current = 0" in sql
        remaining = list(params)
        tests: list[tuple[str, list[Any]]] = []
        for term in where.split(" AND "):
            column = term.split()[0]
            if term.endswith("= 1"):
                tests.append((column, [1]))
            else:
                tests.append((column, [remaining.pop(0) for _ in range(term.count("%s"))]))
        assert not remaining
        for row in self.tables.get(table, []):
            if all(row[column] in accepted for column, accepted in tests):
                row["is_current"] = 0

    def current(self, table: str) -> list[dict[str, Any]]:
        return [row for row in self.tables.get(table, []) if row["is_current"]]


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> FakeWarehouse:
    fake = FakeWarehouse()
    monkeypatch.setattr(warehouse.pymssql, "connect", fake.connect)
    return fake


def _securities(shares: int) -> list[dict[str, Any]]:
    return [
        {"security_id": 1, "cik": "0000018230", "ticker": "CAT", "shares_outstanding_raw": shares},
        {"security_id": 2, "cik": "0000909832", "ticker": "COST", "shares_outstanding_raw": 7},
    ]


def _holdings(shares: int) -> list[dict[str, Any]]:
    return [
        {"holding_id": 10, "security_identifier": "CAT", "shares_held_raw": shares},
        {"holding_id": 11, "security_identifier": "COST", "shares_held_raw": 3},
    ]


def test_a_second_load_of_the_same_date_closes_the_first(store: FakeWarehouse) -> None:
    client = WarehouseClient()
    # The run identifier comes from the pipeline, the universe and the date: both
    # loads carry the same one.
    client.ingest_securities("security_shareholder", DAY, RUN, _securities(100))
    client.ingest_securities("security_shareholder", DAY, RUN, _securities(200))

    current = store.current("security_shareholder.securities")
    assert sorted(row["shares_outstanding_raw"] for row in current) == [7, 200]
    assert len(store.tables["security_shareholder.securities"]) == 4


def test_a_second_load_of_the_holdings_closes_the_first(store: FakeWarehouse) -> None:
    client = WarehouseClient()
    client.ingest_holdings("security_shareholder", DAY, RUN, _holdings(50))
    client.ingest_holdings("security_shareholder", DAY, RUN, _holdings(60))

    current = store.current("security_shareholder.holdings")
    assert sorted(row["shares_held_raw"] for row in current) == [3, 60]


def test_a_new_load_closes_the_reviewed_version_of_the_date(store: FakeWarehouse) -> None:
    client = WarehouseClient()
    client.ingest_securities("security_shareholder", DAY, RUN, _securities(100))
    reviewed = [{**_securities(150)[0], "review_row_id": 25}]
    client.ingest_securities("security_shareholder", DAY, RUN, reviewed, version_source="review")
    assert sorted(
        (row["version_source"], row["shares_outstanding_raw"])
        for row in store.current("security_shareholder.securities")
    ) == [("ingestion", 7), ("review", 150)]

    client.ingest_securities("security_shareholder", DAY, RUN, _securities(100))

    assert sorted(
        (row["version_source"], row["shares_outstanding_raw"])
        for row in store.current("security_shareholder.securities")
    ) == [("ingestion", 7), ("ingestion", 100)]


def test_another_date_and_another_universe_stay_current(store: FakeWarehouse) -> None:
    client = WarehouseClient()
    client.ingest_securities("security_shareholder", date(2026, 12, 24), OTHER_RUN, _securities(1))
    client.ingest_securities(
        "security_shareholder", DAY, OTHER_RUN, _securities(2), universe_code="large_caps"
    )

    client.ingest_securities("security_shareholder", DAY, RUN, _securities(3))

    current = store.current("security_shareholder.securities")
    assert sorted((str(row["business_date"]), row["universe_code"]) for row in current) == [
        ("2026-12-24", "default"),
        ("2026-12-24", "default"),
        ("2026-12-28", "default"),
        ("2026-12-28", "default"),
        ("2026-12-28", "large_caps"),
        ("2026-12-28", "large_caps"),
    ]
