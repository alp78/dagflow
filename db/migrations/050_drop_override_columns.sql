-- Remove unused override columns from review tables.
-- Edits go directly to _raw columns via apply_cell_edit; override columns were never written to.
-- Simplify all coalesce(override, raw) → raw in dependent SQL functions.

-- ── 1. Recreate recalc_holding_review_fields without overrides ──────────────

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


-- ── 2. Recreate recalc_security_review_fields without overrides ─────────────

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


-- ── 3. Recreate issue check functions without overrides ─────────────────────

DROP FUNCTION IF EXISTS audit.fn_current_security_review_issues(uuid, bigint);

CREATE FUNCTION audit.fn_current_security_review_issues(
    p_run_id uuid DEFAULT NULL,
    p_review_row_id bigint DEFAULT NULL
)
RETURNS TABLE (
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
LANGUAGE sql
STABLE
SECURITY DEFINER
AS $$
WITH base AS (
    SELECT
        s.pipeline_code,
        s.dataset_code,
        s.run_id,
        s.business_date,
        s.ticker,
        'review.security_master_daily'::text AS review_table,
        s.review_row_id,
        s.current_row_hash,
        to_jsonb(s) AS row_snapshot,
        coalesce(s.shares_outstanding_raw, 0) AS shares_outstanding_value
    FROM review.security_master_daily s
    WHERE (p_run_id IS NULL OR s.run_id = p_run_id)
      AND (p_review_row_id IS NULL OR s.review_row_id = p_review_row_id)
),
holdings_agg AS (
    SELECT
        h.security_review_row_id,
        coalesce(sum(coalesce(h.shares_held_raw, 0)), 0) AS total_held
    FROM review.shareholder_holdings_daily h
    WHERE h.security_review_row_id IN (SELECT review_row_id FROM base)
    GROUP BY h.security_review_row_id
),
prior_period AS (
    SELECT DISTINCT ON (prior.pipeline_code, prior.ticker)
        prior.pipeline_code,
        prior.ticker,
        coalesce(prior.shares_outstanding_raw, 0) AS prior_shares_outstanding
    FROM review.security_master_daily prior
    WHERE prior.pipeline_code = (SELECT pipeline_code FROM base LIMIT 1)
      AND prior.business_date < (SELECT business_date FROM base LIMIT 1)
      AND prior.ticker IN (SELECT ticker FROM base)
    ORDER BY prior.pipeline_code, prior.ticker, prior.business_date DESC
)

SELECT pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'missing_ticker'::text, 'Ticker is missing.'::text,
    array['ticker']::text[], row_snapshot, 'validity'::text
FROM base WHERE coalesce(nullif(btrim(row_snapshot ->> 'ticker'), ''), '') = ''

UNION ALL

SELECT pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'missing_issuer_name', 'Issuer name is missing.',
    array['issuer_name']::text[], row_snapshot, 'validity'
FROM base WHERE coalesce(nullif(btrim(row_snapshot ->> 'issuer_name'), ''), '') = ''

UNION ALL

SELECT pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'invalid_shares_outstanding', 'Shares outstanding is missing or non-positive.',
    array['shares_outstanding_raw']::text[], row_snapshot, 'validity'
FROM base WHERE shares_outstanding_value <= 0

UNION ALL

SELECT b.pipeline_code, b.dataset_code, b.run_id, b.business_date, b.review_table, b.review_row_id, b.current_row_hash,
    'holdings_exceed_outstanding',
    format('Total institutional holdings (%s) exceed shares outstanding (%s).',
           to_char(ha.total_held, 'FM999,999,999,999'), to_char(b.shares_outstanding_value, 'FM999,999,999,999')),
    array['shares_outstanding_raw']::text[], b.row_snapshot, 'validity'
FROM base b
JOIN holdings_agg ha ON ha.security_review_row_id = b.review_row_id
WHERE b.shares_outstanding_value > 0 AND ha.total_held > b.shares_outstanding_value

UNION ALL

SELECT b.pipeline_code, b.dataset_code, b.run_id, b.business_date, b.review_table, b.review_row_id, b.current_row_hash,
    'shares_outstanding_anomaly', format('Shares outstanding changed >15%% vs prior period (was %s).', to_char(pp.prior_shares_outstanding, 'FM999,999,999,999')),
    array['shares_outstanding_raw']::text[], b.row_snapshot, 'anomaly'
FROM base b JOIN prior_period pp ON pp.pipeline_code = b.pipeline_code AND pp.ticker = b.ticker
WHERE pp.prior_shares_outstanding > 0 AND b.shares_outstanding_value > 0
  AND abs(b.shares_outstanding_value - pp.prior_shares_outstanding) / pp.prior_shares_outstanding > 0.15
;
$$;


DROP FUNCTION IF EXISTS audit.fn_current_holding_review_issues(uuid, bigint);

CREATE FUNCTION audit.fn_current_holding_review_issues(
    p_run_id uuid DEFAULT NULL,
    p_review_row_id bigint DEFAULT NULL
)
RETURNS TABLE (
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
LANGUAGE sql
STABLE
SECURITY DEFINER
AS $$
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
        coalesce(h.reviewed_market_value_raw, 0)   AS market_value_value,
        coalesce(h.source_confidence_raw, 0)       AS source_confidence_value
    FROM review.shareholder_holdings_daily h
    WHERE (p_run_id IS NULL OR h.run_id = p_run_id)
      AND (p_review_row_id IS NULL OR h.review_row_id = p_review_row_id)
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
WHERE market_value_value IS NULL OR market_value_value < 0

UNION ALL

SELECT pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'invalid_source_confidence',
    'Source confidence is outside the 0-1 range.',
    array['source_confidence_raw']::text[], row_snapshot, 'validity'
FROM base
WHERE source_confidence_value IS NULL OR source_confidence_value < 0 OR source_confidence_value > 1

UNION ALL

SELECT pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'low_source_confidence'::text,
    format('Source confidence is low (%s).', round(source_confidence_value, 2)),
    array['source_confidence_raw']::text[],
    row_snapshot,
    'confidence'::text
FROM base
WHERE source_confidence_value IS NOT NULL
  AND source_confidence_value >= 0
  AND source_confidence_value < 0.30;
$$;


-- ── 4. Grants ───────────────────────────────────────────────────────────────

GRANT EXECUTE ON FUNCTION audit.fn_current_security_review_issues(uuid, bigint)
    TO pipeline_svc, ui_svc, dashboard_ro_svc;
GRANT EXECUTE ON FUNCTION audit.fn_current_holding_review_issues(uuid, bigint)
    TO pipeline_svc, ui_svc, dashboard_ro_svc;


-- ── 5. Drop override columns ───────────────────────────────────────────────

ALTER TABLE review.security_master_daily
    DROP COLUMN IF EXISTS shares_outstanding_override,
    DROP COLUMN IF EXISTS free_float_pct_override,
    DROP COLUMN IF EXISTS investability_factor_override;

ALTER TABLE review.shareholder_holdings_daily
    DROP COLUMN IF EXISTS shares_held_override,
    DROP COLUMN IF EXISTS reviewed_market_value_override,
    DROP COLUMN IF EXISTS source_confidence_override;
