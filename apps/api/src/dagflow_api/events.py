"""Postgres-backed SSE event bus using LISTEN/NOTIFY.

Sync FastAPI endpoints call ``publish()`` / ``broadcast_all()`` which fire
``pg_notify()`` through the control pool (pgbouncer-safe).  A background
``_listen_loop`` task receives notifications on a direct Postgres connection
and dispatches to local ``asyncio.Queue`` subscribers.

Module-level shim functions preserve the existing import surface so that
``review.py``, ``workflow.py``, and ``audit.py`` require zero changes.
"""

from __future__ import annotations

import asyncio
import json as _json
import logging
import uuid
from collections import defaultdict
from typing import Protocol

import psycopg

from dagflow_api.db import Database
from dagflow_api.locks import PgLockStore

logger = logging.getLogger(__name__)

CHANNEL = "dagflow_realtime"
PAYLOAD_LIMIT = 7500


# ---------------------------------------------------------------------------
# Protocol
# ---------------------------------------------------------------------------

class EventBus(Protocol):
    def subscribe(self, review_table: str, queue: asyncio.Queue) -> None: ...
    def unsubscribe(self, review_table: str, queue: asyncio.Queue) -> None: ...
    def register_session(self, queue: asyncio.Queue, session_id: str) -> None: ...
    def unregister_session(self, queue: asyncio.Queue) -> str: ...
    def publish(self, review_table: str, event: dict) -> None: ...
    def broadcast_all(self, event: dict) -> None: ...


# ---------------------------------------------------------------------------
# Postgres-backed implementation
# ---------------------------------------------------------------------------

class PgEventBus:
    """SSE event bus backed by Postgres ``LISTEN``/``NOTIFY``."""

    def __init__(self, control_db: Database, direct_dsn: str) -> None:
        self._control_db = control_db
        self._direct_dsn = direct_dsn
        self._subscribers: dict[str, set[asyncio.Queue]] = defaultdict(set)
        self._queue_sessions: dict[asyncio.Queue, str] = {}
        self._listen_task: asyncio.Task | None = None
        self._cleanup_task: asyncio.Task | None = None
        self._stopping = False

    # -- lifecycle -----------------------------------------------------------

    async def start(self) -> None:
        self._stopping = False
        self._listen_task = asyncio.create_task(self._listen_loop())
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())
        logger.info("PgEventBus started (channel=%s)", CHANNEL)

    async def stop(self) -> None:
        self._stopping = True
        if self._listen_task is not None:
            self._listen_task.cancel()
            try:
                await self._listen_task
            except asyncio.CancelledError:
                pass
        if self._cleanup_task is not None:
            self._cleanup_task.cancel()
            try:
                await self._cleanup_task
            except asyncio.CancelledError:
                pass
        logger.info("PgEventBus stopped")

    # -- local subscriber management (event-loop thread only) ----------------

    def subscribe(self, review_table: str, queue: asyncio.Queue) -> None:
        self._subscribers[review_table].add(queue)

    def unsubscribe(self, review_table: str, queue: asyncio.Queue) -> None:
        subs = self._subscribers.get(review_table)
        if subs is not None:
            subs.discard(queue)
            if not subs:
                del self._subscribers[review_table]

    def register_session(self, queue: asyncio.Queue, session_id: str) -> None:
        self._queue_sessions[queue] = session_id

    def unregister_session(self, queue: asyncio.Queue) -> str:
        return self._queue_sessions.pop(queue, "")

    # -- publish (sync, called from threadpool workers) ----------------------

    def publish(self, review_table: str, event: dict) -> None:
        self._notify(review_table, event)

    def broadcast_all(self, event: dict) -> None:
        self._notify("__all__", event)

    def _notify(self, review_table: str, event: dict) -> None:
        envelope = {"review_table": review_table, "inline": event}
        payload = _json.dumps(envelope)

        if len(payload.encode("utf-8")) > PAYLOAD_LIMIT:
            event_id = self._store_overflow(event)
            payload = _json.dumps({"review_table": review_table, "event_id": str(event_id)})

        with self._control_db.connection() as conn:
            conn.execute("SELECT pg_notify(%s, %s)", (CHANNEL, payload))
            conn.commit()

    def _store_overflow(self, event: dict) -> uuid.UUID:
        event_id = uuid.uuid4()
        with self._control_db.connection() as conn:
            conn.execute(
                "INSERT INTO control.realtime_events (event_id, payload) "
                "VALUES (%s, %s)",
                (str(event_id), _json.dumps(event)),
            )
            conn.commit()
        return event_id

    def _fetch_overflow(self, event_id: str) -> str | None:
        with self._control_db.connection() as conn:
            row = conn.execute(
                "SELECT payload FROM control.realtime_events WHERE event_id = %s",
                (event_id,),
            ).fetchone()
        if row is None:
            return None
        return _json.dumps(row["payload"])

    # -- LISTEN loop (async, runs on event loop) -----------------------------

    async def _listen_loop(self) -> None:
        backoff = 1.0
        while not self._stopping:
            try:
                conn = await psycopg.AsyncConnection.connect(
                    self._direct_dsn, autocommit=True,
                )
                try:
                    await conn.execute(f"LISTEN {CHANNEL}")
                    logger.info("LISTEN %s connected", CHANNEL)
                    backoff = 1.0
                    async for notify in conn.notifies():
                        await self._dispatch(notify.payload)
                finally:
                    await conn.close()
            except asyncio.CancelledError:
                raise
            except Exception:
                if self._stopping:
                    return
                logger.exception(
                    "LISTEN connection lost, reconnecting in %.0fs", backoff,
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    async def _dispatch(self, raw_payload: str) -> None:
        try:
            envelope = _json.loads(raw_payload)
        except _json.JSONDecodeError:
            logger.warning("Malformed NOTIFY payload, ignoring")
            return

        if "inline" in envelope:
            event_str = _json.dumps(envelope["inline"])
        elif "event_id" in envelope:
            event_str = await asyncio.to_thread(
                self._fetch_overflow_sync, envelope["event_id"],
            )
            if event_str is None:
                return
        else:
            return

        target = envelope.get("review_table", "")
        if target == "__all__":
            tables = list(self._subscribers.keys())
        else:
            tables = [target] if target in self._subscribers else []

        for table in tables:
            for q in list(self._subscribers.get(table, set())):
                try:
                    q.put_nowait(event_str)
                except asyncio.QueueFull:
                    pass

    def _fetch_overflow_sync(self, event_id: str) -> str | None:
        try:
            return self._fetch_overflow(event_id)
        except Exception:
            logger.exception("Failed to fetch overflow event %s", event_id)
            return None

    # -- cleanup expired overflow rows ---------------------------------------

    async def _cleanup_loop(self) -> None:
        while not self._stopping:
            await asyncio.sleep(30)
            try:
                await asyncio.to_thread(self._cleanup_overflow)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Overflow cleanup failed")

    def _cleanup_overflow(self) -> None:
        with self._control_db.connection() as conn:
            conn.execute(
                "DELETE FROM control.realtime_events "
                "WHERE created_at < now() - interval '60 seconds'"
            )
            conn.commit()


# ---------------------------------------------------------------------------
# Module-level singleton + shim functions
# ---------------------------------------------------------------------------

_bus: PgEventBus | None = None
_lock_store: PgLockStore | None = None


async def initialize_bus(control_db: Database, direct_dsn: str) -> None:
    """Called from ``main.py`` lifespan to start the event bus."""
    global _bus, _lock_store
    _lock_store = PgLockStore(control_db)
    _bus = PgEventBus(control_db, direct_dsn)
    await _bus.start()


async def shutdown_bus() -> None:
    """Called from ``main.py`` lifespan on shutdown."""
    if _bus is not None:
        await _bus.stop()


def set_loop(loop: asyncio.AbstractEventLoop) -> None:
    """No-op retained for import compatibility."""


# -- event bus shims (preserve import surface for routers) -------------------

def publish(review_table: str, event: dict) -> None:
    if _bus is not None:
        _bus.publish(review_table, event)


def broadcast_all(event: dict) -> None:
    if _bus is not None:
        _bus.broadcast_all(event)


# -- lock store shims (preserve import surface for routers) ------------------

LOCK_TTL_SECONDS = 300


def acquire_locks(
    review_table: str,
    cells: list[dict],
    session_id: str,
    username: str,
) -> tuple[list[dict], list[dict]]:
    if _lock_store is None:
        return [], cells
    return _lock_store.acquire_locks(review_table, cells, session_id, username)


def release_locks(
    review_table: str,
    cells: list[dict],
    session_id: str,
) -> list[dict]:
    if _lock_store is None:
        return []
    return _lock_store.release_locks(review_table, cells, session_id)


def release_lock_for_cell(
    review_table: str,
    row_id: int,
    column: str,
    session_id: str,
) -> bool:
    if _lock_store is None:
        return False
    return _lock_store.release_lock_for_cell(review_table, row_id, column, session_id)


def release_session_locks(session_id: str) -> list[str]:
    if _lock_store is None:
        return []
    return _lock_store.release_session_locks(session_id)


def get_locks_for_table(review_table: str) -> dict[str, str]:
    if _lock_store is None:
        return {}
    return _lock_store.get_locks_for_table(review_table)
