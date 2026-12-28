"""A SQL Server stand-in for the tests of the warehouse audit."""

from __future__ import annotations

from typing import Any


class FakeSqlServer:
    """Keeps what the client inserts, and only what it commits."""

    def __init__(self, fail_on_statement: int | None = None) -> None:
        self.pending: list[tuple[str, tuple[Any, ...]]] = []
        self.committed: list[tuple[str, tuple[Any, ...]]] = []
        self.closed = False
        self.fail_on_statement = fail_on_statement

    def connect(self, **_: Any) -> FakeSqlServer:
        return self

    def cursor(self) -> FakeSqlServer:
        return self

    def __enter__(self) -> FakeSqlServer:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        if self.fail_on_statement == len(self.pending) + 1:
            raise RuntimeError("the server refused the statement")
        self.pending.append((sql, params))

    def commit(self) -> None:
        self.committed += self.pending
        self.pending = []

    def close(self) -> None:
        self.closed = True

    def rows(self, table: str) -> list[dict[str, Any]]:
        found = []
        for sql, params in self.committed:
            if not sql.startswith(f"INSERT INTO {table} "):
                continue
            columns = sql.split("(", 1)[1].split(")", 1)[0]
            names = [name.strip() for name in columns.split(",")]
            found.append(dict(zip(names, params, strict=True)))
        return found
