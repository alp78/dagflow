-- Config-driven action registry and wipe-protection flag for audit.workflow_events.
--
-- Design:
--   1. control.action_registry  — registry table for all trackable actions.
--      Adding a new tracked action = INSERT a row here. No code changes needed.
--   2. audit.workflow_events.is_wipe_protected — prevents wipe operations
--      from deleting records for destructive actions (e.g., reset_workbench).
--   3. audit.protect_change_log trigger — prevents direct DELETE on audit.change_log
--      except through whitelisted reset functions (SET LOCAL dagflow.allow_audit_delete).
--   4. audit.guard_review_update trigger — catches direct UPDATEs on editable review
--      columns that bypass review.apply_cell_edit.

-- ── 1. Action registry table ────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS control.action_registry (
    action_name       text PRIMARY KEY,
    label             text NOT NULL,
    description       text NOT NULL DEFAULT '',
    source_layer      text NOT NULL DEFAULT 'python'
        CHECK (source_layer IN ('python', 'sql', 'both')),
    is_active         boolean NOT NULL DEFAULT true,
    is_wipe_protected boolean NOT NULL DEFAULT false,
    sort_order        int  NOT NULL DEFAULT 0,
    created_at        timestamptz NOT NULL DEFAULT timezone('utc', now())
);

GRANT SELECT ON control.action_registry TO ui_svc, dashboard_ro_svc, pipeline_svc;

-- ── 2. Seed: existing SQL-inserted actions + new Python-inserted actions ────

INSERT INTO control.action_registry
    (action_name, label, description, source_layer, is_active, is_wipe_protected, sort_order)
VALUES
    ('set_review_state',
     'Set Review State',
     'Workflow state transition. Written by workflow.set_dataset_review_state().',
     'sql', true, false, 10),

    ('set_pipeline_enabled',
     'Set Pipeline Enabled',
     'Pipeline on/off toggle. Written by workflow.set_pipeline_enabled().',
     'sql', true, false, 20),

    ('reset_pipeline_run_data',
     'Reset Pipeline Run Data',
     'Per-run data reset. Written by workflow.reset_pipeline_run_data().',
     'sql', true, false, 30),

    ('reset_demo_runs',
     'Reset Demo Runs',
     'Full demo data reset. Written by workflow.reset_demo_runs().',
     'sql', true, false, 40),

    ('capture_sources',
     'Get Data',
     'User-triggered source file capture for a business date.',
     'python', true, false, 50),

    ('launch_pipeline_load',
     'Load Data',
     'User-triggered pipeline load launch for a business date.',
     'python', true, false, 60),

    ('reset_workbench',
     'Reset Workbench',
     'Full reviewer workbench reset. Written before wipe executes.',
     'python', true, true, 70),

    ('delete_source_files',
     'Delete Source Files',
     'Source file deletion for a business date. Written before files are deleted.',
     'python', true, true, 80),

    ('delete_export_bundle',
     'Reset Validation & Export',
     'Export bundle deletion and state rollback for a business date.',
     'python', true, false, 90)
ON CONFLICT (action_name) DO NOTHING;


-- ── 3. Add is_wipe_protected column to audit.workflow_events ────────────────

ALTER TABLE audit.workflow_events
    ADD COLUMN IF NOT EXISTS is_wipe_protected boolean NOT NULL DEFAULT false;

CREATE INDEX IF NOT EXISTS idx_workflow_events_protected
    ON audit.workflow_events (pipeline_code, dataset_code, is_wipe_protected)
    WHERE is_wipe_protected = true;


-- ── 4. Audit immutability trigger on audit.change_log ───────────────────────

CREATE OR REPLACE FUNCTION audit.protect_change_log()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF current_setting('dagflow.allow_audit_delete', true) = 'true' THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'Direct DELETE from audit.change_log is prohibited. Use reset functions with dagflow.allow_audit_delete.';
END;
$$;

DROP TRIGGER IF EXISTS trg_protect_change_log ON audit.change_log;
CREATE TRIGGER trg_protect_change_log
    BEFORE DELETE ON audit.change_log
    FOR EACH ROW EXECUTE FUNCTION audit.protect_change_log();


-- ── 5. Safety-net trigger on review table editable columns ──────────────────

CREATE OR REPLACE FUNCTION audit.guard_review_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF current_setting('dagflow.inside_apply_cell_edit', true) = 'true' THEN
        RETURN NEW;
    END IF;
    IF current_setting('dagflow.allow_unlogged_update', true) = 'true' THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'Direct UPDATE on editable review columns is prohibited. Use review.apply_cell_edit().';
END;
$$;

DROP TRIGGER IF EXISTS trg_guard_security_review ON review.security_master_daily;
CREATE TRIGGER trg_guard_security_review
    BEFORE UPDATE OF shares_outstanding_raw ON review.security_master_daily
    FOR EACH ROW EXECUTE FUNCTION audit.guard_review_update();

DROP TRIGGER IF EXISTS trg_guard_holdings_review ON review.shareholder_holdings_daily;
CREATE TRIGGER trg_guard_holdings_review
    BEFORE UPDATE OF shares_held_raw, reviewed_market_value_raw ON review.shareholder_holdings_daily
    FOR EACH ROW EXECUTE FUNCTION audit.guard_review_update();


-- ── 6. Patch apply_cell_edit to set the GUC flag ───────────────────────────

CREATE OR REPLACE FUNCTION review.apply_cell_edit(
    p_review_table regclass,
    p_row_id bigint,
    p_column_name text,
    p_new_value text,
    p_changed_by text,
    p_change_reason text default null
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
AS
$$
DECLARE
    v_schema_name text;
    v_table_name text;
    v_table_fq text;
    v_target_type text;
    v_old_value text;
    v_pipeline_code text;
    v_dataset_code text;
    v_run_id uuid;
    v_business_date date;
    v_origin_hash text;
    v_current_hash text;
    v_result jsonb;
BEGIN
    PERFORM set_config('dagflow.inside_apply_cell_edit', 'true', true);

    SELECT n.nspname, c.relname, format('%I.%I', n.nspname, c.relname)
    INTO v_schema_name, v_table_name, v_table_fq
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = p_review_table;

    IF v_schema_name <> 'review' THEN
        RAISE EXCEPTION 'Only review schema tables are editable';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM control.dataset_registry
        WHERE review_table_name = v_table_fq
    ) THEN
        RAISE EXCEPTION 'Review table % is not registered in control.dataset_registry', v_table_fq;
    END IF;

    SELECT format_type(a.atttypid, a.atttypmod)
    INTO v_target_type
    FROM pg_attribute a
    WHERE a.attrelid = p_review_table
      AND a.attname = p_column_name
      AND a.attnum > 0
      AND NOT a.attisdropped;

    IF v_target_type IS NULL THEN
        RAISE EXCEPTION 'Column % not found on %', p_column_name, v_table_fq;
    END IF;

    EXECUTE format('SELECT %I::text FROM %s WHERE review_row_id = $1', p_column_name, v_table_fq)
    INTO v_old_value
    USING p_row_id;

    EXECUTE format(
        'UPDATE %s AS t
         SET %I = cast($1 AS %s),
             edited_cells = coalesce(t.edited_cells, ''{}''::jsonb) || jsonb_build_object(
                 $2,
                 jsonb_build_object(
                     ''old'', to_jsonb($3),
                     ''new'', to_jsonb($1),
                     ''changed_by'', $4,
                     ''changed_at'', timezone(''utc'', now()),
                     ''reason'', $5
                 )
             ),
             manual_edit_count = coalesce(t.manual_edit_count, 0) + 1,
             row_version = coalesce(t.row_version, 0) + 1,
             current_row_hash = md5(coalesce(t.origin_mart_row_hash, '''') || ''|'' || $2 || ''|'' || coalesce($1, '''') || ''|'' || (coalesce(t.row_version, 0) + 1)::text),
             updated_at = timezone(''utc'', now())
         WHERE t.review_row_id = $6
         RETURNING jsonb_build_object(
             ''review_row_id'', t.review_row_id,
             ''table_name'', %L,
             ''column_name'', $2,
             ''old_value'', $3,
             ''new_value'', $1,
             ''row_version'', t.row_version,
             ''current_row_hash'', t.current_row_hash
         )',
        v_table_fq,
        p_column_name,
        v_target_type,
        v_table_fq
    )
    INTO v_result
    USING p_new_value, p_column_name, v_old_value, p_changed_by, p_change_reason, p_row_id;

    IF v_result IS NULL THEN
        RAISE EXCEPTION 'Row % not found in %', p_row_id, v_table_fq;
    END IF;

    EXECUTE format(
        'SELECT pipeline_code, dataset_code, run_id, business_date, origin_mart_row_hash, current_row_hash
         FROM %s
         WHERE review_row_id = $1',
        v_table_fq
    )
    INTO v_pipeline_code, v_dataset_code, v_run_id, v_business_date, v_origin_hash, v_current_hash
    USING p_row_id;

    PERFORM audit.log_review_change(
        v_pipeline_code,
        v_dataset_code,
        v_run_id,
        v_business_date,
        v_table_fq,
        p_row_id::text,
        p_column_name,
        v_old_value,
        p_new_value,
        p_change_reason,
        p_changed_by,
        v_origin_hash,
        v_current_hash
    );

    RETURN v_result;
END;
$$;


-- ── 7. Patch recalc functions to allow unlogged updates on derived columns ──

CREATE OR REPLACE FUNCTION calc.recalc_holding_review_fields(
    p_row_id bigint,
    p_changed_by text DEFAULT 'system'
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    v_result jsonb;
    v_run_id uuid;
    v_filer_cik text;
    v_security_review_row_id bigint;
BEGIN
    PERFORM set_config('dagflow.allow_unlogged_update', 'true', true);

    SELECT run_id, filer_cik, security_review_row_id
    INTO v_run_id, v_filer_cik, v_security_review_row_id
    FROM review.shareholder_holdings_daily
    WHERE review_row_id = p_row_id;

    WITH scoped_rows AS (
        SELECT review_row_id
        FROM review.shareholder_holdings_daily
        WHERE run_id = v_run_id
          AND filer_cik = v_filer_cik
    ),
    metrics AS (
        SELECT
            h.review_row_id,
            coalesce(h.shares_held_raw, 0) AS shares_held_value,
            coalesce(h.reviewed_market_value_raw, 0) AS market_value_value,
            nullif(coalesce(s.shares_outstanding_raw, 0), 0) AS outstanding_shares,
            sum(coalesce(h.reviewed_market_value_raw, 0))
                OVER (PARTITION BY h.run_id, h.filer_cik) AS filer_market_value
        FROM review.shareholder_holdings_daily h
        JOIN scoped_rows scoped
          ON scoped.review_row_id = h.review_row_id
        LEFT JOIN review.security_master_daily s
          ON s.review_row_id = h.security_review_row_id
    )
    UPDATE review.shareholder_holdings_daily AS h
    SET holding_pct_of_outstanding = CASE
            WHEN m.outstanding_shares IS NULL THEN NULL
            ELSE round(m.shares_held_value / m.outstanding_shares, 8)
        END,
        derived_price_per_share = CASE
            WHEN m.shares_held_value = 0 THEN NULL
            ELSE round(m.market_value_value / m.shares_held_value, 6)
        END,
        portfolio_weight = CASE
            WHEN coalesce(m.filer_market_value, 0) = 0 THEN NULL
            ELSE round(m.market_value_value / m.filer_market_value, 6)
        END,
        approval_state = CASE
            WHEN approval_state = 'pending_review' THEN 'in_review'
            ELSE approval_state
        END,
        updated_at = timezone('utc', now())
    FROM metrics m
    WHERE h.review_row_id = m.review_row_id;

    IF v_security_review_row_id IS NOT NULL THEN
        PERFORM calc.recalc_security_review_fields(v_security_review_row_id, p_changed_by);
    END IF;

    PERFORM audit.refresh_review_data_issues_for_row(
        'shareholder_holdings',
        p_row_id,
        p_changed_by
    );

    SELECT row_to_json(h)::jsonb
    INTO v_result
    FROM review.shareholder_holdings_daily h
    WHERE h.review_row_id = p_row_id;

    RETURN coalesce(v_result, '{}'::jsonb);
END;
$$;


CREATE OR REPLACE FUNCTION calc.recalc_security_review_fields(
    p_row_id bigint,
    p_changed_by text DEFAULT 'system'
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    v_total_held numeric;
    v_outstanding numeric;
    v_new_free_float numeric;
    v_outstanding_shares numeric;
    v_result jsonb;
BEGIN
    PERFORM set_config('dagflow.allow_unlogged_update', 'true', true);

    SELECT coalesce(sum(coalesce(h.shares_held_raw, 0)), 0)
    INTO v_total_held
    FROM review.shareholder_holdings_daily h
    WHERE h.security_review_row_id = p_row_id;

    SELECT coalesce(s.shares_outstanding_raw, 0)
    INTO v_outstanding
    FROM review.security_master_daily s
    WHERE s.review_row_id = p_row_id;

    IF v_outstanding > 0 AND v_total_held >= 0 THEN
        v_new_free_float := greatest(0, least(1, 1.0 - least(v_total_held / v_outstanding, 1)));
    ELSE
        v_new_free_float := NULL;
    END IF;

    UPDATE review.security_master_daily s
    SET free_float_pct_raw = coalesce(v_new_free_float, s.free_float_pct_raw),
        free_float_shares = CASE
            WHEN v_new_free_float IS NULL THEN NULL
            ELSE coalesce(s.shares_outstanding_raw, 0) * v_new_free_float
        END,
        investable_shares = CASE
            WHEN v_new_free_float IS NULL OR s.investability_factor_raw IS NULL THEN NULL
            ELSE coalesce(s.shares_outstanding_raw, 0)
                 * v_new_free_float
                 * s.investability_factor_raw
        END,
        review_materiality_score = CASE
            WHEN v_new_free_float IS NULL OR s.investability_factor_raw IS NULL THEN NULL
            ELSE round(
                coalesce(s.shares_outstanding_raw, 0)
                * v_new_free_float
                * s.investability_factor_raw
                / 1000000.0, 6)
        END,
        approval_state = CASE
            WHEN s.approval_state = 'pending_review' THEN 'in_review'
            ELSE s.approval_state
        END,
        updated_at = timezone('utc', now())
    WHERE s.review_row_id = p_row_id;

    SELECT coalesce(s.shares_outstanding_raw, 0)
    INTO v_outstanding_shares
    FROM review.security_master_daily s
    WHERE s.review_row_id = p_row_id;

    IF v_outstanding_shares > 0 THEN
        UPDATE review.shareholder_holdings_daily h
        SET holding_pct_of_outstanding = round(
                coalesce(h.shares_held_raw, 0) / v_outstanding_shares, 8),
            updated_at = timezone('utc', now())
        WHERE h.security_review_row_id = p_row_id;
    END IF;

    PERFORM audit.refresh_review_data_issues_for_row(
        'security_master',
        p_row_id,
        p_changed_by
    );

    SELECT row_to_json(s)::jsonb
    INTO v_result
    FROM review.security_master_daily s
    WHERE s.review_row_id = p_row_id;

    RETURN coalesce(v_result, '{}'::jsonb);
END;
$$;
