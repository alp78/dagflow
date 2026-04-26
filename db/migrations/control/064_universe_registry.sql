-- 064: Universe registry and membership
--   Universes scope pipeline runs to a defined set of securities.
--   A universe with zero members means "all securities" (no filter).

-- ── 1. universe_registry ───────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS control.universe_registry (
    universe_code       text NOT NULL,
    pipeline_code       text NOT NULL,
    label               text NOT NULL,
    parent_universe     text,
    member_key_column   text NOT NULL DEFAULT 'cik',
    member_count        int NOT NULL DEFAULT 0,
    created_at          timestamptz NOT NULL DEFAULT timezone('utc', now()),
    updated_at          timestamptz NOT NULL DEFAULT timezone('utc', now()),
    PRIMARY KEY (pipeline_code, universe_code)
);

-- ── 2. universe_members ────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS control.universe_members (
    pipeline_code   text NOT NULL,
    universe_code   text NOT NULL,
    member_key      text NOT NULL,
    ticker          text,
    label           text,
    added_at        timestamptz NOT NULL DEFAULT timezone('utc', now()),
    PRIMARY KEY (pipeline_code, universe_code, member_key),
    FOREIGN KEY (pipeline_code, universe_code)
        REFERENCES control.universe_registry(pipeline_code, universe_code)
        ON DELETE CASCADE
);

-- ── 3. Extend pipeline_state with universe_code ────────────────────────────────
--   Drop the old single-column PK, add universe_code, create composite PK.

ALTER TABLE control.pipeline_state
    DROP CONSTRAINT IF EXISTS pipeline_state_pkey;

ALTER TABLE control.pipeline_state
    ADD COLUMN IF NOT EXISTS universe_code text NOT NULL DEFAULT 'default';

ALTER TABLE control.pipeline_state
    ADD CONSTRAINT pipeline_state_pkey PRIMARY KEY (pipeline_code, universe_code);

-- ── 4. Seed function: upsert universes from config ─────────────────────────────

CREATE OR REPLACE FUNCTION control.sync_universe(
    p_pipeline_code     text,
    p_universe_code     text,
    p_label             text,
    p_parent_universe   text,
    p_member_key_column text,
    p_member_keys       text[]
)
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO control.universe_registry
        (pipeline_code, universe_code, label, parent_universe, member_key_column, member_count)
    VALUES
        (p_pipeline_code, p_universe_code, p_label, p_parent_universe, p_member_key_column, array_length(p_member_keys, 1))
    ON CONFLICT (pipeline_code, universe_code) DO UPDATE SET
        label = EXCLUDED.label,
        parent_universe = EXCLUDED.parent_universe,
        member_key_column = EXCLUDED.member_key_column,
        member_count = EXCLUDED.member_count,
        updated_at = timezone('utc', now());

    DELETE FROM control.universe_members
     WHERE pipeline_code = p_pipeline_code
       AND universe_code = p_universe_code;

    IF p_member_keys IS NOT NULL AND array_length(p_member_keys, 1) > 0 THEN
        INSERT INTO control.universe_members (pipeline_code, universe_code, member_key)
        SELECT p_pipeline_code, p_universe_code, unnest(p_member_keys);
    END IF;
END;
$$;
