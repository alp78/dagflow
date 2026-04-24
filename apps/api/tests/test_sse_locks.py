"""Tests for the Postgres-backed SSE event bus and cell lock store.

Tests the module-level shim functions in ``events.py`` by injecting an
in-memory ``LockStore`` implementation. This validates the contract and
shim wiring without requiring a live Postgres connection.
"""

from __future__ import annotations

import time
from unittest.mock import patch

from dagflow_api import events
from dagflow_api.locks import _lock_key, LOCK_TTL_SECONDS


# ---------------------------------------------------------------------------
# In-memory LockStore for testing (mirrors PgLockStore contract)
# ---------------------------------------------------------------------------

class InMemoryLockStore:
    def __init__(self) -> None:
        self._locks: dict[str, dict] = {}

    def acquire_locks(
        self,
        review_table: str,
        cells: list[dict],
        session_id: str,
        username: str,
    ) -> tuple[list[dict], list[dict]]:
        locked: list[dict] = []
        denied: list[dict] = []
        for cell in cells:
            key = _lock_key(review_table, cell["row_id"], cell["column"])
            existing = self._locks.get(key)
            if existing is not None:
                other_session = existing["session_id"] != session_id
                age = time.time() - existing["locked_at"]
                if other_session and age < LOCK_TTL_SECONDS:
                    denied.append({**cell, "locked_by": existing["username"]})
                    continue
            self._locks[key] = {
                "session_id": session_id,
                "username": username,
                "locked_at": time.time(),
                "review_table": review_table,
            }
            locked.append(cell)
        return locked, denied

    def release_locks(
        self,
        review_table: str,
        cells: list[dict],
        session_id: str,
    ) -> list[dict]:
        released: list[dict] = []
        for cell in cells:
            key = _lock_key(review_table, cell["row_id"], cell["column"])
            existing = self._locks.get(key)
            if existing is not None and existing["session_id"] == session_id:
                del self._locks[key]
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
        existing = self._locks.get(key)
        if existing is not None and existing["session_id"] == session_id:
            del self._locks[key]
            return True
        return False

    def release_session_locks(self, session_id: str) -> list[str]:
        to_remove = [k for k, v in self._locks.items() if v["session_id"] == session_id]
        for k in to_remove:
            del self._locks[k]
        return to_remove

    def get_locks_for_table(self, review_table: str) -> dict[str, str]:
        prefix = review_table + ":"
        result: dict[str, str] = {}
        to_expire: list[str] = []
        for key, val in self._locks.items():
            if not key.startswith(prefix):
                continue
            if time.time() - val["locked_at"] >= LOCK_TTL_SECONDS:
                to_expire.append(key)
                continue
            result[key[len(prefix):]] = val["username"]
        for k in to_expire:
            del self._locks[k]
        return result


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

import pytest


@pytest.fixture(autouse=True)
def _inject_memory_lock_store():
    store = InMemoryLockStore()
    with patch.object(events, "_lock_store", store):
        yield store


# ---------------------------------------------------------------------------
# Lock key format
# ---------------------------------------------------------------------------

def test_lock_key_format():
    key = _lock_key("review.security_master_daily", 42, "shares_held")
    assert key == "review.security_master_daily:42:shares_held"


# ---------------------------------------------------------------------------
# Acquire / deny / reacquire
# ---------------------------------------------------------------------------

def test_acquire_lock_succeeds_for_new_cell():
    locked, denied = events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    assert len(locked) == 1
    assert locked[0]["row_id"] == 1
    assert denied == []


def test_acquire_lock_denied_by_different_session():
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    locked, denied = events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-B",
        "bob",
    )
    assert locked == []
    assert len(denied) == 1
    assert denied[0]["locked_by"] == "alice"


def test_acquire_lock_allows_reacquire_same_session():
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    locked, denied = events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    assert len(locked) == 1
    assert denied == []


def test_acquire_lock_overwrites_expired_lock(_inject_memory_lock_store):
    store = _inject_memory_lock_store
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    key = "review.holdings:1:shares_held"
    store._locks[key]["locked_at"] = time.time() - LOCK_TTL_SECONDS - 1

    locked, denied = events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-B",
        "bob",
    )
    assert len(locked) == 1
    assert denied == []
    assert store._locks[key]["session_id"] == "session-B"


# ---------------------------------------------------------------------------
# Release
# ---------------------------------------------------------------------------

def test_release_locks_only_releases_own_session(_inject_memory_lock_store):
    store = _inject_memory_lock_store
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    released = events.release_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-B",
    )
    assert released == []
    assert "review.holdings:1:shares_held" in store._locks


def test_release_session_locks_clears_all_for_session(_inject_memory_lock_store):
    store = _inject_memory_lock_store
    events.acquire_locks(
        "review.holdings",
        [
            {"row_id": 1, "column": "shares_held"},
            {"row_id": 2, "column": "market_value"},
        ],
        "session-A",
        "alice",
    )
    events.acquire_locks(
        "review.securities",
        [{"row_id": 10, "column": "ticker"}],
        "session-A",
        "alice",
    )
    removed = events.release_session_locks("session-A")
    assert len(removed) == 3
    assert not any(
        v["session_id"] == "session-A" for v in store._locks.values()
    )


def test_release_session_locks_leaves_other_session_intact(_inject_memory_lock_store):
    store = _inject_memory_lock_store
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 2, "column": "market_value"}],
        "session-B",
        "bob",
    )
    events.release_session_locks("session-A")
    assert "review.holdings:2:market_value" in store._locks
    assert store._locks["review.holdings:2:market_value"]["session_id"] == "session-B"


# ---------------------------------------------------------------------------
# Table-scoped queries
# ---------------------------------------------------------------------------

def test_get_locks_for_table_filters_by_prefix():
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    events.acquire_locks(
        "review.securities",
        [{"row_id": 10, "column": "ticker"}],
        "session-B",
        "bob",
    )
    locks = events.get_locks_for_table("review.holdings")
    assert "1:shares_held" in locks
    assert "10:ticker" not in locks


def test_get_locks_for_table_expires_stale_locks(_inject_memory_lock_store):
    store = _inject_memory_lock_store
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    key = "review.holdings:1:shares_held"
    store._locks[key]["locked_at"] = time.time() - LOCK_TTL_SECONDS - 1

    locks = events.get_locks_for_table("review.holdings")
    assert locks == {}
    assert key not in store._locks


# ---------------------------------------------------------------------------
# release_lock_for_cell (tested on store directly — no module-level shim)
# ---------------------------------------------------------------------------

def test_release_lock_for_cell_returns_true_on_success(_inject_memory_lock_store):
    store = _inject_memory_lock_store
    store.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    result = store.release_lock_for_cell("review.holdings", 1, "shares_held", "session-A")
    assert result is True
    assert "review.holdings:1:shares_held" not in store._locks


def test_release_lock_for_cell_returns_false_for_wrong_session(_inject_memory_lock_store):
    store = _inject_memory_lock_store
    store.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    result = store.release_lock_for_cell("review.holdings", 1, "shares_held", "session-B")
    assert result is False
    assert "review.holdings:1:shares_held" in store._locks


# ---------------------------------------------------------------------------
# SSE disconnect cleanup path
# ---------------------------------------------------------------------------

def test_sse_disconnect_cleanup_path(_inject_memory_lock_store):
    """Simulates the SSE disconnect cleanup: release_session_locks + broadcast."""
    store = _inject_memory_lock_store
    review_table = "review.security_master_daily"
    sid = "disconnect-session"

    events.acquire_locks(
        review_table,
        [{"row_id": 1, "column": "shares_held"}],
        sid,
        "alice",
    )
    assert "review.security_master_daily:1:shares_held" in store._locks

    released = events.release_session_locks(sid)
    assert len(released) == 1
    assert "review.security_master_daily:1:shares_held" not in store._locks


def test_sse_disconnect_without_session_id_skips_lock_release(_inject_memory_lock_store):
    store = _inject_memory_lock_store
    review_table = "review.security_master_daily"

    events.acquire_locks(
        review_table,
        [{"row_id": 1, "column": "shares_held"}],
        "other-session",
        "bob",
    )

    released = events.release_session_locks("")
    assert released == []
    assert "review.security_master_daily:1:shares_held" in store._locks


def test_multiple_locks_released_on_disconnect_path(_inject_memory_lock_store):
    store = _inject_memory_lock_store
    review_table = "review.security_master_daily"
    sid = "multi-lock-session"

    events.acquire_locks(
        review_table,
        [
            {"row_id": 1, "column": "shares_held"},
            {"row_id": 2, "column": "market_value"},
        ],
        sid,
        "alice",
    )
    assert len([k for k, v in store._locks.items() if v["session_id"] == sid]) == 2

    released = events.release_session_locks(sid)
    assert len(released) == 2
    remaining = [k for k, v in store._locks.items() if v["session_id"] == sid]
    assert remaining == []


# ---------------------------------------------------------------------------
# Shims return safe defaults when store is None
# ---------------------------------------------------------------------------

def test_shims_return_defaults_when_store_is_none():
    with patch.object(events, "_lock_store", None):
        locked, denied = events.acquire_locks("t", [{"row_id": 1, "column": "c"}], "s", "u")
        assert locked == []
        assert denied == [{"row_id": 1, "column": "c"}]

        assert events.release_locks("t", [{"row_id": 1, "column": "c"}], "s") == []
        assert events.release_session_locks("s") == []
        assert events.get_locks_for_table("t") == {}
