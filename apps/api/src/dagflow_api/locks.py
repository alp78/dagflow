"""Postgres-backed cell lock store.

Replaces the in-memory ``cell_locks`` dict that was in ``events.py``.
All operations go through the control database pool (pgbouncer-safe).
"""

from __future__ import annotations

import time
from typing import Protocol

from dagflow_api.db import Database

LOCK_TTL_SECONDS = 300


class LockStore(Protocol):
    def acquire_locks(
        self,
        review_table: str,
        cells: list[dict],
        session_id: str,
        username: str,
    ) -> tuple[list[dict], list[dict]]: ...

    def release_locks(
        self,
        review_table: str,
        cells: list[dict],
        session_id: str,
    ) -> list[dict]: ...

    def release_lock_for_cell(
        self,
        review_table: str,
        row_id: int,
        column: str,
        session_id: str,
    ) -> bool: ...

    def release_session_locks(self, session_id: str) -> list[str]: ...

    def get_locks_for_table(self, review_table: str) -> dict[str, str]: ...


def _lock_key(review_table: str, row_id: int, column: str) -> str:
    return f"{review_table}:{row_id}:{column}"


class PgLockStore:
    """Cell lock store backed by ``control.cell_locks``."""

    def __init__(self, control_db: Database) -> None:
        self._db = control_db

    def acquire_locks(
        self,
        review_table: str,
        cells: list[dict],
        session_id: str,
        username: str,
    ) -> tuple[list[dict], list[dict]]:
        locked: list[dict] = []
        denied: list[dict] = []

        with self._db.connection() as conn:
            for cell in cells:
                key = _lock_key(review_table, cell["row_id"], cell["column"])
                row = conn.execute(
                    "SELECT session_id, username, locked_at "
                    "FROM control.cell_locks WHERE lock_key = %s",
                    (key,),
                ).fetchone()

                if row is not None:
                    other_session = row["session_id"] != session_id
                    age = (time.time() - row["locked_at"].timestamp())
                    if other_session and age < LOCK_TTL_SECONDS:
                        denied.append({**cell, "locked_by": row["username"]})
                        continue

                conn.execute(
                    "INSERT INTO control.cell_locks "
                    "  (lock_key, review_table, row_id, column_name, session_id, username, locked_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s, now()) "
                    "ON CONFLICT (lock_key) DO UPDATE "
                    "  SET session_id = EXCLUDED.session_id, "
                    "      username   = EXCLUDED.username, "
                    "      locked_at  = EXCLUDED.locked_at",
                    (key, review_table, cell["row_id"], cell["column"],
                     session_id, username),
                )
                locked.append(cell)
            conn.commit()

        return locked, denied

    def release_locks(
        self,
        review_table: str,
        cells: list[dict],
        session_id: str,
    ) -> list[dict]:
        released: list[dict] = []
        keys = [
            _lock_key(review_table, c["row_id"], c["column"]) for c in cells
        ]
        if not keys:
            return released

        with self._db.connection() as conn:
            rows = conn.execute(
                "DELETE FROM control.cell_locks "
                "WHERE lock_key = ANY(%s) AND session_id = %s "
                "RETURNING lock_key",
                (keys, session_id),
            ).fetchall()
            conn.commit()

        deleted_keys = {r["lock_key"] for r in rows}
        for cell in cells:
            key = _lock_key(review_table, cell["row_id"], cell["column"])
            if key in deleted_keys:
                released.append(cell)

        return released

    def release_lock_for_cell(
        self,
        review_table: str,
        row_id: int,
        column: str,
        session_id: str,
    ) -> bool:
        key = _lock_key(review_table, row_id, column)
        with self._db.connection() as conn:
            row = conn.execute(
                "DELETE FROM control.cell_locks "
                "WHERE lock_key = %s AND session_id = %s "
                "RETURNING lock_key",
                (key, session_id),
            ).fetchone()
            conn.commit()
        return row is not None

    def release_session_locks(self, session_id: str) -> list[str]:
        with self._db.connection() as conn:
            rows = conn.execute(
                "DELETE FROM control.cell_locks "
                "WHERE session_id = %s "
                "RETURNING lock_key",
                (session_id,),
            ).fetchall()
            conn.commit()
        return [r["lock_key"] for r in rows]

    def get_locks_for_table(self, review_table: str) -> dict[str, str]:
        prefix = review_table + ":"
        with self._db.connection() as conn:
            rows = conn.execute(
                "SELECT lock_key, username FROM control.cell_locks "
                "WHERE review_table = %s "
                "  AND locked_at > now() - interval '5 minutes'",
                (review_table,),
            ).fetchall()
        result: dict[str, str] = {}
        for r in rows:
            suffix = r["lock_key"][len(prefix):]
            result[suffix] = r["username"]
        return result
