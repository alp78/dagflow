"""Characterization tests for the in-memory SSE event bus and cell lock store."""

from __future__ import annotations

import asyncio
import time
from unittest.mock import patch

from dagflow_api import events


def test_lock_key_format():
    key = events._lock_key("review.security_master_daily", 42, "shares_held")
    assert key == "review.security_master_daily:42:shares_held"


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
    assert "review.holdings:1:shares_held" in events.cell_locks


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


def test_acquire_lock_overwrites_expired_lock():
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    key = "review.holdings:1:shares_held"
    events.cell_locks[key]["locked_at"] = time.time() - events.LOCK_TTL_SECONDS - 1

    locked, denied = events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-B",
        "bob",
    )
    assert len(locked) == 1
    assert denied == []
    assert events.cell_locks[key]["session_id"] == "session-B"


def test_release_locks_only_releases_own_session():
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
    assert "review.holdings:1:shares_held" in events.cell_locks


def test_release_session_locks_clears_all_for_session():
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
        v["session_id"] == "session-A" for v in events.cell_locks.values()
    )


def test_release_session_locks_leaves_other_session_intact():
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
    assert "review.holdings:2:market_value" in events.cell_locks
    assert events.cell_locks["review.holdings:2:market_value"]["session_id"] == "session-B"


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


def test_get_locks_for_table_expires_stale_locks():
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    key = "review.holdings:1:shares_held"
    events.cell_locks[key]["locked_at"] = time.time() - events.LOCK_TTL_SECONDS - 1

    locks = events.get_locks_for_table("review.holdings")
    assert locks == {}
    assert key not in events.cell_locks


def test_publish_enqueues_payload_without_running_loop():
    q: asyncio.Queue = asyncio.Queue(maxsize=8)
    events.subscribers["test_table"].add(q)
    events._loop = None

    events.publish("test_table", {"type": "test-event", "data": 42})
    payload = q.get_nowait()
    assert '"type": "test-event"' in payload
    assert '"data": 42' in payload


def test_broadcast_all_sends_to_all_tables():
    q1: asyncio.Queue = asyncio.Queue(maxsize=8)
    q2: asyncio.Queue = asyncio.Queue(maxsize=8)
    events.subscribers["table_a"].add(q1)
    events.subscribers["table_b"].add(q2)
    events._loop = None

    events.broadcast_all({"type": "global-event"})
    assert not q1.empty()
    assert not q2.empty()


def test_release_lock_for_cell_returns_true_on_success():
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    result = events.release_lock_for_cell("review.holdings", 1, "shares_held", "session-A")
    assert result is True
    assert "review.holdings:1:shares_held" not in events.cell_locks


def test_release_lock_for_cell_returns_false_for_wrong_session():
    events.acquire_locks(
        "review.holdings",
        [{"row_id": 1, "column": "shares_held"}],
        "session-A",
        "alice",
    )
    result = events.release_lock_for_cell("review.holdings", 1, "shares_held", "session-B")
    assert result is False
    assert "review.holdings:1:shares_held" in events.cell_locks


def test_sse_disconnect_cleanup_path():
    """Simulates the SSE disconnect cleanup path from review.py's stream() finally block.

    The actual HTTP SSE test hangs because TestClient blocks on the infinite stream.
    Instead, we directly test the cleanup sequence that the finally block executes:
    1. Remove queue from subscribers
    2. Pop queue from queue_sessions to get session_id
    3. Call release_session_locks(session_id)
    4. Broadcast cells-unlocked event
    """
    review_table = "review.security_master_daily"
    sid = "disconnect-session"

    events.acquire_locks(
        review_table,
        [{"row_id": 1, "column": "shares_held"}],
        sid,
        "alice",
    )
    assert "review.security_master_daily:1:shares_held" in events.cell_locks

    q: asyncio.Queue = asyncio.Queue(maxsize=8)
    events.subscribers[review_table].add(q)
    events.queue_sessions[q] = sid

    events.subscribers[review_table].discard(q)
    resolved_sid = events.queue_sessions.pop(q, "")
    assert resolved_sid == sid

    released = events.release_session_locks(resolved_sid)
    assert len(released) == 1
    assert "review.security_master_daily:1:shares_held" not in events.cell_locks


def test_sse_disconnect_without_session_id_skips_lock_release():
    """When session_id is empty, the cleanup path should not error or release locks."""
    review_table = "review.security_master_daily"

    events.acquire_locks(
        review_table,
        [{"row_id": 1, "column": "shares_held"}],
        "other-session",
        "bob",
    )

    q: asyncio.Queue = asyncio.Queue(maxsize=8)
    events.subscribers[review_table].add(q)
    events.queue_sessions[q] = ""

    events.subscribers[review_table].discard(q)
    sid = events.queue_sessions.pop(q, "")
    assert sid == ""

    released = events.release_session_locks(sid)
    assert released == []
    assert "review.security_master_daily:1:shares_held" in events.cell_locks


def test_multiple_locks_released_on_disconnect_path():
    """All locks for a session are released when the SSE cleanup path runs."""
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
    assert len([k for k in events.cell_locks if events.cell_locks[k]["session_id"] == sid]) == 2

    q: asyncio.Queue = asyncio.Queue(maxsize=8)
    events.subscribers[review_table].add(q)
    events.queue_sessions[q] = sid

    events.subscribers[review_table].discard(q)
    resolved_sid = events.queue_sessions.pop(q, "")
    released = events.release_session_locks(resolved_sid)

    assert len(released) == 2
    remaining = [k for k in events.cell_locks if events.cell_locks.get(k, {}).get("session_id") == sid]
    assert remaining == []
