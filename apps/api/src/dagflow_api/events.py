"""In-process SSE event bus and cell lock store.

Sync FastAPI endpoints run in a threadpool, so we must schedule
queue puts on the event loop thread via call_soon_threadsafe.
"""

from __future__ import annotations

import asyncio
import json as _json
import time
from collections import defaultdict

# ---------------------------------------------------------------------------
# SSE subscribers
# ---------------------------------------------------------------------------
subscribers: dict[str, set[asyncio.Queue]] = defaultdict(set)
# Track which session owns each queue so we can clean up locks on disconnect.
queue_sessions: dict[asyncio.Queue, str] = {}

_loop: asyncio.AbstractEventLoop | None = None

LOCK_TTL_SECONDS = 300  # 5-minute safety net


def set_loop(loop: asyncio.AbstractEventLoop) -> None:
    global _loop
    _loop = loop


def _enqueue(q: asyncio.Queue, payload: str) -> None:
    try:
        q.put_nowait(payload)
    except asyncio.QueueFull:
        pass


def publish(review_table: str, event: dict) -> None:
    payload = _json.dumps(event)
    loop = _loop
    for q in list(subscribers.get(review_table, set())):
        if loop is not None and loop.is_running():
            loop.call_soon_threadsafe(_enqueue, q, payload)
        else:
            _enqueue(q, payload)


def broadcast_all(event: dict) -> None:
    for table in list(subscribers):
        publish(table, event)


# ---------------------------------------------------------------------------
# Cell locks  —  { "table:row_id:column" -> { session_id, username, locked_at } }
# ---------------------------------------------------------------------------
cell_locks: dict[str, dict] = {}


def _lock_key(review_table: str, row_id: int, column: str) -> str:
    return f"{review_table}:{row_id}:{column}"


def acquire_locks(
    review_table: str,
    cells: list[dict],
    session_id: str,
    username: str,
) -> tuple[list[dict], list[dict]]:
    now = time.time()
    locked: list[dict] = []
    denied: list[dict] = []
    for cell in cells:
        key = _lock_key(review_table, cell["row_id"], cell["column"])
        existing = cell_locks.get(key)
        if existing and existing["session_id"] != session_id:
            if now - existing["locked_at"] < LOCK_TTL_SECONDS:
                denied.append({**cell, "locked_by": existing["username"]})
                continue
        cell_locks[key] = {"session_id": session_id, "username": username, "locked_at": now}
        locked.append(cell)
    return locked, denied


def release_locks(
    review_table: str,
    cells: list[dict],
    session_id: str,
) -> list[dict]:
    released: list[dict] = []
    for cell in cells:
        key = _lock_key(review_table, cell["row_id"], cell["column"])
        existing = cell_locks.get(key)
        if existing and existing["session_id"] == session_id:
            del cell_locks[key]
            released.append(cell)
    return released


def release_lock_for_cell(review_table: str, row_id: int, column: str, session_id: str) -> bool:
    key = _lock_key(review_table, row_id, column)
    existing = cell_locks.get(key)
    if existing and existing["session_id"] == session_id:
        del cell_locks[key]
        return True
    return False


def release_session_locks(session_id: str) -> list[str]:
    to_remove = [k for k, v in cell_locks.items() if v["session_id"] == session_id]
    for k in to_remove:
        del cell_locks[k]
    return to_remove


def get_locks_for_table(review_table: str) -> dict[str, str]:
    prefix = review_table + ":"
    result: dict[str, str] = {}
    now = time.time()
    for key, info in list(cell_locks.items()):
        if not key.startswith(prefix):
            continue
        if now - info["locked_at"] >= LOCK_TTL_SECONDS:
            del cell_locks[key]
            continue
        suffix = key[len(prefix):]
        result[suffix] = info["username"]
    return result
