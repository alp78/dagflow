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
        self.selected: list[dict[str, Any]] = []

    def connect(self, **_: Any) -> FakeSqlServer:
        return self

    def cursor(self) -> FakeSqlServer:
        return self

    def __enter__(self) -> FakeSqlServer:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        if sql.startswith("SELECT "):
            # The look-ups of the client: the rows of one run in one table.
            table = sql.split(" FROM ", 1)[1].split()[0]
            wanted = [name.strip() for name in sql[len("SELECT ") :].split(" FROM ")[0].split(",")]
            self.selected = [
                {name: row[name] for name in wanted}
                for row in self._inserted(table, self.committed + self.pending)
                if row["run_id"] == params[0]
            ]
            return
        if self.fail_on_statement == len(self.pending) + 1:
            raise RuntimeError("the server refused the statement")
        self.pending.append((sql, params))

    def fetchall(self) -> list[dict[str, Any]]:
        return self.selected

    def commit(self) -> None:
        self.committed += self.pending
        self.pending = []

    def close(self) -> None:
        self.closed = True

    def rows(self, table: str) -> list[dict[str, Any]]:
        return self._inserted(table, self.committed)

    @staticmethod
    def _inserted(
        table: str, statements: list[tuple[str, tuple[Any, ...]]]
    ) -> list[dict[str, Any]]:
        found = []
        for sql, params in statements:
            if not sql.startswith(f"INSERT INTO {table} "):
                continue
            columns = sql.split("(", 1)[1].split(")", 1)[0]
            names = [name.strip() for name in columns.split(",")]
            found.append(dict(zip(names, params, strict=True)))
        return found
