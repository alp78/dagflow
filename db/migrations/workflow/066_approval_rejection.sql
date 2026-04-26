-- 066: Add rejection to approval workflow
--   - Expand approval_status CHECK to include 'rejected'
--   - Add decision CHECK constraint ('approved', 'rejected')
--   - New function: audit.record_rejection_decision
--     Records a 'rejected' decision, sets request status to 'rejected',
--     and returns the old_value / row_snapshot so the caller can revert.

-- ── 1. Expand approval_status constraint ───────────────────────────────────────

ALTER TABLE audit.approval_requests
    DROP CONSTRAINT IF EXISTS approval_requests_status_check;

ALTER TABLE audit.approval_requests
    ADD CONSTRAINT approval_requests_status_check
        CHECK (approval_status IN ('pending_approval', 'approved', 'invalid', 'rejected'));

-- ── 2. Add decision constraint ─────────────────────────────────────────────────

ALTER TABLE audit.approval_decisions
    DROP CONSTRAINT IF EXISTS approval_decisions_decision_check;

ALTER TABLE audit.approval_decisions
    ADD CONSTRAINT approval_decisions_decision_check
        CHECK (decision IN ('approved', 'rejected'));

-- ── 3. record_rejection_decision ───────────────────────────────────────────────

CREATE OR REPLACE FUNCTION audit.record_rejection_decision(
    p_approval_id   bigint,
    p_decided_by    text,
    p_reason        text DEFAULT NULL
)
RETURNS jsonb
LANGUAGE plpgsql
AS $$
DECLARE
    v_req           audit.approval_requests%ROWTYPE;
    v_level         int;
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
        RAISE EXCEPTION 'Cannot reject own request';
    END IF;

    v_level := v_req.levels_completed + 1;

    INSERT INTO audit.approval_decisions (approval_id, level_number, decided_by, decision)
    VALUES (p_approval_id, v_level, p_decided_by, 'rejected');

    UPDATE audit.approval_requests
       SET approval_status = 'rejected'
     WHERE approval_id = p_approval_id;

    RETURN jsonb_build_object(
        'approval_id', p_approval_id,
        'decided_by', p_decided_by,
        'level_number', v_level,
        'levels_completed', v_req.levels_completed,
        'levels_required', v_req.levels_required,
        'approval_status', 'rejected',
        'approval_type', v_req.approval_type,
        'review_table', v_req.review_table,
        'review_row_id', v_req.review_row_id,
        'column_name', v_req.column_name,
        'operation', v_req.operation,
        'old_value', v_req.old_value,
        'new_value', v_req.new_value,
        'row_snapshot', v_req.row_snapshot,
        'reason', p_reason
    );
END;
$$;
