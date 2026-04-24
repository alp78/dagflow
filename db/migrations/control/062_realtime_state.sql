-- Stage 50: Postgres-backed realtime state for SSE event bus and cell locks.
-- Replaces in-memory dicts in events.py with durable, cross-process state.

-- ---------------------------------------------------------------------------
-- Cell locks
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS control.cell_locks (
    lock_key     text        PRIMARY KEY,
    review_table text        NOT NULL,
    row_id       bigint      NOT NULL,
    column_name  text        NOT NULL,
    session_id   text        NOT NULL,
    username     text        NOT NULL,
    locked_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_cell_locks_session
    ON control.cell_locks (session_id);

CREATE INDEX IF NOT EXISTS idx_cell_locks_table
    ON control.cell_locks (review_table);

-- ---------------------------------------------------------------------------
-- Overflow store for NOTIFY payloads exceeding 7500 bytes.
-- In practice all current event types fit inline; this is a safety net.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS control.realtime_events (
    event_id   uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    payload    jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_realtime_events_created
    ON control.realtime_events (created_at);
