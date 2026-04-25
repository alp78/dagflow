-- 065: Multi-level approval mechanism
--   1. audit.approval_requests — tracks approval requests for field edits, row ops, and workflow actions
--   2. audit.approval_decisions — records individual approval decisions per request
--   3. Helper functions for approval lifecycle
--
--   Three approval types:
--     'field'  — single cell edit (correction/supersession)
--     'row'    — row creation or deletion; subsequent field edits on created rows stay row-level
--     'action' — workflow actions (validate_export)

-- ── 1. approval_requests table ──────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS audit.approval_requests (
    approval_id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id              uuid NOT NULL,
    pipeline_code       text NOT NULL,
    dataset_code        text NOT NULL,
    approval_type       text NOT NULL DEFAULT 'field',
    review_table        text,
    review_row_id       bigint,
    column_name         text,
    operation           text NOT NULL,
    old_value           text,
    new_value           text,
    row_snapshot        jsonb,
    reason              text,
    requested_by        text NOT NULL,
    requested_at        timestamptz NOT NULL DEFAULT timezone('utc', now()),
    levels_required     int NOT NULL,
    levels_completed    int NOT NULL DEFAULT 0,
    approval_status     text NOT NULL DEFAULT 'pending_approval',
    change_log_id       bigint,
    CONSTRAINT approval_requests_status_check
        CHECK (approval_status IN ('pending_approval', 'approved', 'invalid')),
    CONSTRAINT approval_requests_type_check
        CHECK (approval_type IN ('field', 'row', 'action'))
);

CREATE INDEX IF NOT EXISTS idx_approval_requests_run
    ON audit.approval_requests (run_id, pipeline_code);

CREATE INDEX IF NOT EXISTS idx_approval_requests_status
    ON audit.approval_requests (approval_status)
    WHERE approval_status = 'pending_approval';

CREATE INDEX IF NOT EXISTS idx_approval_requests_row
    ON audit.approval_requests (review_table, review_row_id)
    WHERE approval_status = 'pending_approval';

-- ── 2. approval_decisions table ─────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS audit.approval_decisions (
    decision_id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    approval_id         bigint NOT NULL REFERENCES audit.approval_requests(approval_id),
    level_number        int NOT NULL,
    decided_by          text NOT NULL,
    decided_at          timestamptz NOT NULL DEFAULT timezone('utc', now()),
    decision            text NOT NULL DEFAULT 'approved',
    CONSTRAINT approval_decisions_unique
        UNIQUE (approval_id, decided_by)
);

-- ── 3. create_field_approval_request ────────────────────────────────────────────

CREATE OR REPLACE FUNCTION audit.create_field_approval_request(
    p_run_id            uuid,
    p_pipeline_code     text,
    p_dataset_code      text,
    p_review_table      text,
    p_review_row_id     bigint,
    p_column_name       text,
    p_operation         text,
    p_old_value         text,
    p_new_value         text,
    p_reason            text,
    p_requested_by      text,
    p_levels_required   int,
    p_change_log_id     bigint DEFAULT NULL
)
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    v_approval_id bigint;
BEGIN
    UPDATE audit.approval_requests
       SET approval_status = 'invalid'
     WHERE review_table = p_review_table
       AND review_row_id = p_review_row_id
       AND column_name = p_column_name
       AND approval_type = 'field'
       AND approval_status = 'pending_approval';

    INSERT INTO audit.approval_requests (
        run_id, pipeline_code, dataset_code, approval_type,
        review_table, review_row_id, column_name,
        operation, old_value, new_value, reason,
        requested_by, levels_required, change_log_id
    ) VALUES (
        p_run_id, p_pipeline_code, p_dataset_code, 'field',
        p_review_table, p_review_row_id, p_column_name,
        p_operation, p_old_value, p_new_value, p_reason,
        p_requested_by, p_levels_required, p_change_log_id
    )
    RETURNING approval_id INTO v_approval_id;

    RETURN v_approval_id;
END;
$$;

-- ── 4. create_row_approval_request ──────────────────────────────────────────────

CREATE OR REPLACE FUNCTION audit.create_row_approval_request(
    p_run_id            uuid,
    p_pipeline_code     text,
    p_dataset_code      text,
    p_review_table      text,
    p_review_row_id     bigint,
    p_operation         text,
    p_row_snapshot      jsonb,
    p_reason            text,
    p_requested_by      text,
    p_levels_required   int
)
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    v_approval_id bigint;
BEGIN
    UPDATE audit.approval_requests
       SET approval_status = 'invalid'
     WHERE review_table = p_review_table
       AND review_row_id = p_review_row_id
       AND approval_type = 'row'
       AND approval_status = 'pending_approval';

    INSERT INTO audit.approval_requests (
        run_id, pipeline_code, dataset_code, approval_type,
        review_table, review_row_id,
        operation, row_snapshot, reason,
        requested_by, levels_required
    ) VALUES (
        p_run_id, p_pipeline_code, p_dataset_code, 'row',
        p_review_table, p_review_row_id,
        p_operation, p_row_snapshot, p_reason,
        p_requested_by, p_levels_required
    )
    RETURNING approval_id INTO v_approval_id;

    RETURN v_approval_id;
END;
$$;

-- ── 5. update_row_approval_snapshot ─────────────────────────────────────────────
--   When a field is edited on a created/deleted row, update the row snapshot
--   and reset approval progress (new cycle).

CREATE OR REPLACE FUNCTION audit.update_row_approval_snapshot(
    p_review_table      text,
    p_review_row_id     bigint,
    p_row_snapshot      jsonb,
    p_requested_by      text
)
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    v_approval_id bigint;
BEGIN
    UPDATE audit.approval_requests
       SET row_snapshot = p_row_snapshot,
           levels_completed = 0,
           approval_status = 'pending_approval',
           requested_by = p_requested_by,
           requested_at = timezone('utc', now())
     WHERE review_table = p_review_table
       AND review_row_id = p_review_row_id
       AND approval_type = 'row'
       AND approval_status IN ('pending_approval', 'approved')
    RETURNING approval_id INTO v_approval_id;

    IF v_approval_id IS NOT NULL THEN
        DELETE FROM audit.approval_decisions WHERE approval_id = v_approval_id;
    END IF;

    RETURN v_approval_id;
END;
$$;

-- ── 6. create_action_approval_request ───────────────────────────────────────────

CREATE OR REPLACE FUNCTION audit.create_action_approval_request(
    p_run_id            uuid,
    p_pipeline_code     text,
    p_dataset_code      text,
    p_operation         text,
    p_reason            text,
    p_requested_by      text,
    p_levels_required   int
)
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    v_approval_id bigint;
BEGIN
    UPDATE audit.approval_requests
       SET approval_status = 'invalid'
     WHERE run_id = p_run_id
       AND pipeline_code = p_pipeline_code
       AND approval_type = 'action'
       AND operation = p_operation
       AND approval_status = 'pending_approval';

    INSERT INTO audit.approval_requests (
        run_id, pipeline_code, dataset_code, approval_type,
        operation, reason,
        requested_by, levels_required
    ) VALUES (
        p_run_id, p_pipeline_code, p_dataset_code, 'action',
        p_operation, p_reason,
        p_requested_by, p_levels_required
    )
    RETURNING approval_id INTO v_approval_id;

    RETURN v_approval_id;
END;
$$;

-- ── 7. record_approval_decision ─────────────────────────────────────────────────

CREATE OR REPLACE FUNCTION audit.record_approval_decision(
    p_approval_id   bigint,
    p_decided_by    text
)
RETURNS jsonb
LANGUAGE plpgsql
AS $$
DECLARE
    v_req           audit.approval_requests%ROWTYPE;
    v_level         int;
    v_new_completed int;
    v_new_status    text;
BEGIN
    SELECT * INTO v_req
      FROM audit.approval_requests
     WHERE approval_id = p_approval_id
       FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Approval request % not found', p_approval_id;
    END IF;

    IF v_req.approval_status <> 'pending_approval' THEN
        RAISE EXCEPTION 'Approval request % is not pending (status: %)', p_approval_id, v_req.approval_status;
    END IF;

    IF v_req.requested_by = p_decided_by THEN
        RAISE EXCEPTION 'Cannot approve own request';
    END IF;

    v_level := v_req.levels_completed + 1;

    INSERT INTO audit.approval_decisions (approval_id, level_number, decided_by, decision)
    VALUES (p_approval_id, v_level, p_decided_by, 'approved');

    v_new_completed := v_req.levels_completed + 1;
    IF v_new_completed >= v_req.levels_required THEN
        v_new_status := 'approved';
    ELSE
        v_new_status := 'pending_approval';
    END IF;

    UPDATE audit.approval_requests
       SET levels_completed = v_new_completed,
           approval_status = v_new_status
     WHERE approval_id = p_approval_id;

    RETURN jsonb_build_object(
        'approval_id', p_approval_id,
        'decided_by', p_decided_by,
        'level_number', v_level,
        'levels_completed', v_new_completed,
        'levels_required', v_req.levels_required,
        'approval_status', v_new_status,
        'approval_type', v_req.approval_type,
        'review_table', v_req.review_table,
        'review_row_id', v_req.review_row_id,
        'column_name', v_req.column_name,
        'operation', v_req.operation
    );
END;
$$;

-- ── 8. invalidate row approvals (e.g. when restore undoes a deletion) ────────

CREATE OR REPLACE FUNCTION audit.invalidate_row_approvals(
    p_review_table  text,
    p_review_row_id bigint
)
RETURNS int
LANGUAGE plpgsql
AS $$
DECLARE
    v_count int;
BEGIN
    UPDATE audit.approval_requests
       SET approval_status = 'invalid'
     WHERE review_table = p_review_table
       AND review_row_id = p_review_row_id
       AND approval_type = 'row'
       AND approval_status = 'pending_approval';
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$$;

-- ── 9. check for active row approval on a given row ─────────────────────────────

CREATE OR REPLACE FUNCTION audit.has_row_approval(
    p_review_table  text,
    p_review_row_id bigint
)
RETURNS bigint
LANGUAGE sql STABLE
AS $$
    SELECT approval_id
      FROM audit.approval_requests
     WHERE review_table = p_review_table
       AND review_row_id = p_review_row_id
       AND approval_type = 'row'
       AND approval_status IN ('pending_approval', 'approved')
     ORDER BY requested_at DESC
     LIMIT 1;
$$;
