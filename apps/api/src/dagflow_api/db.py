from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool


class Database:
    def __init__(self, dsn: str) -> None:
        self.pool = ConnectionPool(
            conninfo=dsn,
            open=True,
            min_size=1,
            max_size=10,
            kwargs={"row_factory": dict_row, "prepare_threshold": None},
        )

    @contextmanager
    def connection(self) -> Iterator[Connection]:
        with self.pool.connection() as connection:
            yield connection

    def close(self) -> None:
        self.pool.close()


class DatabaseRegistry:
    def __init__(
        self,
        control_url: str,
        workflow_urls: dict[str, str],
        control_direct_url: str = "",
        legacy_url: str = "",
    ) -> None:
        self.control = Database(control_url)
        self.control_direct_dsn = control_direct_url or control_url
        self._workflows: dict[str, Database] = {
            name: Database(url) for name, url in workflow_urls.items()
        }
        self._legacy = Database(legacy_url) if legacy_url else None

    @property
    def legacy(self) -> Database:
        if self._legacy is not None:
            return self._legacy
        raise RuntimeError("No legacy database configured")

    def for_workflow(self, pipeline_code: str) -> Database:
        db = self._workflows.get(pipeline_code)
        if db is not None:
            return db
        if self._legacy is not None:
            return self._legacy
        raise KeyError(f"No database configured for workflow: {pipeline_code}")

    def close(self) -> None:
        self.control.close()
        for db in self._workflows.values():
            db.close()
        if self._legacy is not None:
            self._legacy.close()
