-- Migration 058: Soft-delete holdings
--
-- Convert hard DELETE to soft-delete (is_deleted flag). Deleted rows stay
-- visible in the UI but deactivated. A "Discard" action can restore them.
-- Both operations retrigger recalculations.

BEGIN;

-- 1. Add soft-delete column
ALTER TABLE review.shareholder_holdings_daily
    ADD COLUMN IF NOT EXISTS is_deleted boolean NOT NULL DEFAULT false;


-- 2. Replace delete_holding_rows — soft-delete instead of hard DELETE

CREATE OR REPLACE FUNCTION review.delete_holding_rows(
    p_row_ids bigint[],
    p_changed_by text DEFAULT 'reviewer'
)
RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER
AS $function$
DECLARE
    v_row              RECORD;
    v_deleted          bigint[] := '{}';
    v_parent_ids       bigint[] := '{}';
    v_parent_id        bigint;
BEGIN
    PERFORM set_config('dagflow.allow_unlogged_update', 'true', true);

    FOR v_row IN
        SELECT review_row_id, pipeline_code, dataset_code, run_id,
               business_date, filer_name, shares_held_raw,
               security_review_row_id
        FROM review.shareholder_holdings_daily
        WHERE review_row_id = ANY(p_row_ids)
          AND is_deleted = false
    LOOP
        PERFORM audit.log_review_change(
            v_row.pipeline_code,
            'shareholder_holdings',
            v_row.run_id,
            v_row.business_date,
            'review.shareholder_holdings_daily',
            v_row.review_row_id::text,
            '__row_deleted__',
            v_row.filer_name || ':' || coalesce(v_row.shares_held_raw::text, 'null'),
            v_row.security_review_row_id::text,
            'Manual row deleted by reviewer',
            p_changed_by,
            '',
            ''
        );

        UPDATE review.shareholder_holdings_daily
        SET is_deleted = true,
            updated_at = timezone('utc', now())
        WHERE review_row_id = v_row.review_row_id;

        v_deleted := v_deleted || v_row.review_row_id;

        IF v_row.security_review_row_id IS NOT NULL
           AND NOT (v_row.security_review_row_id = ANY(v_parent_ids)) THEN
            v_parent_ids := v_parent_ids || v_row.security_review_row_id;
        END IF;
    END LOOP;

    UPDATE audit.review_data_issues
    SET issue_status = 'superseded'
    WHERE dataset_code = 'shareholder_holdings'
      AND review_row_id = ANY(p_row_ids)
      AND issue_status IN ('pending_correction', 'original');

    FOREACH v_parent_id IN ARRAY v_parent_ids LOOP
        PERFORM calc.recalc_security_review_fields(v_parent_id, p_changed_by);
    END LOOP;

    RETURN jsonb_build_object(
        'deleted_row_ids', v_deleted,
        'deleted_count',   array_length(v_deleted, 1)
    );
END;
$function$;


-- 3. New function: restore (un-delete) holding rows

CREATE OR REPLACE FUNCTION review.restore_holding_rows(
    p_row_ids bigint[],
    p_changed_by text DEFAULT 'reviewer'
)
RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER
AS $function$
DECLARE
    v_row              RECORD;
    v_restored         bigint[] := '{}';
    v_parent_ids       bigint[] := '{}';
    v_parent_id        bigint;
BEGIN
    PERFORM set_config('dagflow.allow_unlogged_update', 'true', true);

    FOR v_row IN
        SELECT review_row_id, pipeline_code, dataset_code, run_id,
               business_date, filer_name, shares_held_raw,
               security_review_row_id
        FROM review.shareholder_holdings_daily
        WHERE review_row_id = ANY(p_row_ids)
          AND is_deleted = true
    LOOP
        PERFORM audit.log_review_change(
            v_row.pipeline_code,
            'shareholder_holdings',
            v_row.run_id,
            v_row.business_date,
            'review.shareholder_holdings_daily',
            v_row.review_row_id::text,
            '__row_restored__',
            v_row.security_review_row_id::text,
            v_row.filer_name || ':' || coalesce(v_row.shares_held_raw::text, 'null'),
            'Deleted row restored by reviewer',
            p_changed_by,
            '',
            ''
        );

        UPDATE review.shareholder_holdings_daily
        SET is_deleted = false,
            updated_at = timezone('utc', now())
        WHERE review_row_id = v_row.review_row_id;

        v_restored := v_restored || v_row.review_row_id;

        IF v_row.security_review_row_id IS NOT NULL
           AND NOT (v_row.security_review_row_id = ANY(v_parent_ids)) THEN
            v_parent_ids := v_parent_ids || v_row.security_review_row_id;
        END IF;
    END LOOP;

    FOREACH v_parent_id IN ARRAY v_parent_ids LOOP
        PERFORM calc.recalc_security_review_fields(v_parent_id, p_changed_by);
    END LOOP;

    RETURN jsonb_build_object(
        'restored_row_ids', v_restored,
        'restored_count',   array_length(v_restored, 1)
    );
END;
$function$;


-- 4. Replace recalc_security_review_fields — exclude soft-deleted holdings

CREATE OR REPLACE FUNCTION calc.recalc_security_review_fields(
    p_row_id bigint,
    p_changed_by text DEFAULT 'system'
)
RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER
AS $function$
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
    WHERE h.security_review_row_id = p_row_id
      AND h.is_deleted = false;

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
$function$;


-- 5. Replace recalc_holding_review_fields — exclude soft-deleted from aggregations

CREATE OR REPLACE FUNCTION calc.recalc_holding_review_fields(
    p_row_id bigint,
    p_changed_by text DEFAULT 'system'
)
RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER
AS $function$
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
          AND is_deleted = false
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
$function$;


-- 6. Replace fn_current_holding_review_issues — skip soft-deleted rows

CREATE OR REPLACE FUNCTION audit.fn_current_holding_review_issues(
    p_run_id uuid DEFAULT NULL,
    p_review_row_id bigint DEFAULT NULL
)
RETURNS TABLE(
    pipeline_code text,
    dataset_code text,
    run_id uuid,
    business_date date,
    review_table text,
    review_row_id bigint,
    current_row_hash text,
    issue_code text,
    issue_message text,
    offending_columns text[],
    row_snapshot jsonb,
    issue_category text
)
LANGUAGE sql STABLE SECURITY DEFINER
AS $function$
WITH base AS (
    SELECT
        h.pipeline_code,
        h.dataset_code,
        h.run_id,
        h.business_date,
        h.filer_cik,
        h.security_identifier,
        'review.shareholder_holdings_daily'::text AS review_table,
        h.review_row_id,
        h.current_row_hash,
        to_jsonb(h) AS row_snapshot,
        coalesce(h.shares_held_raw, 0)            AS shares_held_value,
        coalesce(h.reviewed_market_value_raw, 0)   AS market_value_value
    FROM review.shareholder_holdings_daily h
    WHERE (p_run_id IS NULL OR h.run_id = p_run_id)
      AND (p_review_row_id IS NULL OR h.review_row_id = p_review_row_id)
      AND h.is_deleted = false
)

SELECT pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'missing_security_identifier'::text,
    'Security identifier is missing.'::text,
    array['security_identifier']::text[], row_snapshot, 'validity'::text
FROM base
WHERE coalesce(nullif(btrim(row_snapshot ->> 'security_identifier'), ''), '') = ''

UNION ALL

SELECT pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'missing_filer_name',
    'Filer name is missing.',
    array['filer_name']::text[], row_snapshot, 'validity'
FROM base
WHERE coalesce(nullif(btrim(row_snapshot ->> 'filer_name'), ''), '') = ''

UNION ALL

SELECT pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'invalid_shares_held',
    'Shares held is missing or non-positive.',
    array['shares_held_raw']::text[], row_snapshot, 'validity'
FROM base
WHERE shares_held_value IS NULL OR shares_held_value <= 0

UNION ALL

SELECT pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'invalid_market_value',
    'Market value is missing or negative.',
    array['reviewed_market_value_raw']::text[], row_snapshot, 'validity'
FROM base
WHERE market_value_value IS NULL OR market_value_value < 0;
$function$;


COMMIT;
