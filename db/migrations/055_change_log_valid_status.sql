-- Add status column to audit.change_log for tracking which edits are the
-- final validated versions vs intermediate superseded ones.
--
-- Status lifecycle:
--   NULL      → edit recorded, not yet validated
--   'valid'   → the latest edit per (row, column) at validation time
--   'invalid' → an earlier edit for the same (row, column), superseded by a later one
--
-- validate_dataset stamps all change_log entries for the run before approving.

-- ── 1. Add status column ────────────────────────────────────────────────────

ALTER TABLE audit.change_log
    ADD COLUMN IF NOT EXISTS status text DEFAULT NULL;

CREATE INDEX IF NOT EXISTS idx_change_log_status
    ON audit.change_log (run_id, status)
    WHERE status IS NOT NULL;


-- ── 2. Patch validate_dataset to stamp valid/invalid ────────────────────────

CREATE OR REPLACE FUNCTION workflow.validate_dataset(
    p_pipeline_code text,
    p_dataset_code text,
    p_run_id uuid,
    p_business_date date,
    p_actor text default 'system',
    p_notes text default null
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    v_current_state text;
BEGIN
    SELECT review_state
    INTO v_current_state
    FROM workflow.dataset_review_state
    WHERE pipeline_code = p_pipeline_code
      AND dataset_code = p_dataset_code
      AND run_id = p_run_id;

    IF v_current_state = 'exported' THEN
        RAISE EXCEPTION
            'Run % for pipeline % has already been exported. Reset the latest daily run before validating again.',
            p_run_id,
            p_pipeline_code;
    END IF;

    -- Stamp all change_log entries for this run + dataset.
    -- Step 1: find the latest change_id per (review_table, row_pk, column_name).
    -- Step 2: mark those as 'valid', everything else as 'invalid'.

    -- Pass 1: stamp per (review_table, row_pk, column_name) — latest is valid, rest invalid
    WITH latest AS (
        SELECT DISTINCT ON (review_table, row_pk, column_name)
            change_id
        FROM audit.change_log
        WHERE run_id = p_run_id
        ORDER BY review_table, row_pk, column_name, changed_at DESC
    )
    UPDATE audit.change_log cl
    SET status = CASE
        WHEN cl.change_id IN (SELECT change_id FROM latest) THEN 'valid'
        ELSE 'invalid'
    END
    WHERE cl.run_id = p_run_id
      AND cl.status IS DISTINCT FROM CASE
          WHEN cl.change_id IN (SELECT change_id FROM latest) THEN 'valid'
          ELSE 'invalid'
      END;

    -- Pass 2: for created rows, re-stamp as one chain per row_pk
    -- (all entries for a created row form one lifecycle — only the absolute latest is valid)
    WITH created_pks AS (
        SELECT DISTINCT row_pk
        FROM audit.change_log
        WHERE run_id = p_run_id AND column_name = '__row_created__'
    ),
    latest_per_row AS (
        SELECT DISTINCT ON (cl.row_pk)
            cl.change_id
        FROM audit.change_log cl
        JOIN created_pks cp ON cp.row_pk = cl.row_pk
        WHERE cl.run_id = p_run_id
        ORDER BY cl.row_pk, cl.changed_at DESC
    )
    UPDATE audit.change_log cl
    SET status = CASE
        WHEN cl.change_id IN (SELECT change_id FROM latest_per_row) THEN 'valid'
        ELSE 'invalid'
    END
    WHERE cl.run_id = p_run_id
      AND cl.row_pk IN (SELECT row_pk FROM created_pks)
      AND cl.status IS DISTINCT FROM CASE
          WHEN cl.change_id IN (SELECT change_id FROM latest_per_row) THEN 'valid'
          ELSE 'invalid'
      END;

    RETURN workflow.set_dataset_review_state(
        p_pipeline_code,
        p_dataset_code,
        p_run_id,
        p_business_date,
        'approved',
        p_actor,
        coalesce(
            p_notes,
            'Dataset validated by reviewer and handed back to Dagster for export'
        )
    );
END;
$$;
