-- Migration 057: Remove source_confidence_raw from shareholder holdings
--
-- The column was never populated from real data (dbt projects it as NULL)
-- and add_holding_row hardcoded it to 1.0. The two issue checks it drove
-- (invalid_source_confidence, low_source_confidence) were meaningless.

BEGIN;

-- 1. Replace audit.fn_current_holding_review_issues — remove source_confidence
--    checks and the source_confidence_value alias from the base CTE.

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


-- 2. Replace review.add_holding_row — remove source_confidence_raw from INSERT/VALUES.

CREATE OR REPLACE FUNCTION review.add_holding_row(
    p_security_review_row_id bigint,
    p_filer_name text,
    p_shares_held_raw numeric,
    p_market_value_raw numeric DEFAULT NULL,
    p_changed_by text DEFAULT 'reviewer'
)
RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER
AS $function$
DECLARE
    v_security    RECORD;
    v_new_row_id  bigint;
    v_result      jsonb;
    v_filer_cik   text;
BEGIN
    PERFORM set_config('dagflow.allow_unlogged_update', 'true', true);

    SELECT pipeline_code, dataset_code, run_id, business_date,
           ticker, issuer_name
    INTO v_security
    FROM review.security_master_daily
    WHERE review_row_id = p_security_review_row_id;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Security review row % not found', p_security_review_row_id;
    END IF;

    SELECT filer_cik INTO v_filer_cik
    FROM review.shareholder_holdings_daily
    WHERE run_id = v_security.run_id
      AND lower(filer_name) = lower(p_filer_name)
    LIMIT 1;

    IF v_filer_cik IS NULL THEN
        v_filer_cik := 'manual:' || lower(regexp_replace(p_filer_name, '[^a-zA-Z0-9]', '_', 'g'));
    END IF;

    INSERT INTO review.shareholder_holdings_daily (
        pipeline_code, dataset_code, run_id, business_date,
        origin_mart_row_hash, current_row_hash,
        accession_number, filer_cik, filer_name, security_identifier,
        security_name, security_review_row_id,
        shares_held_raw, reviewed_market_value_raw,
        approval_state, edited_cells
    )
    VALUES (
        v_security.pipeline_code,
        'shareholder_holdings',
        v_security.run_id,
        v_security.business_date,
        '',
        gen_random_uuid()::text,
        'manual:' || gen_random_uuid()::text,
        v_filer_cik,
        p_filer_name,
        coalesce(v_security.ticker, ''),
        coalesce(v_security.issuer_name, ''),
        p_security_review_row_id,
        p_shares_held_raw,
        p_market_value_raw,
        'in_review',
        jsonb_build_object('__created__', jsonb_build_object('changed_by', p_changed_by, 'changed_at', timezone('utc', now())::text))
    )
    RETURNING review_row_id INTO v_new_row_id;

    PERFORM audit.log_review_change(
        v_security.pipeline_code,
        'shareholder_holdings',
        v_security.run_id,
        v_security.business_date,
        'review.shareholder_holdings_daily',
        v_new_row_id::text,
        '__row_created__',
        NULL,
        p_filer_name || ':' || p_shares_held_raw::text || ':' || coalesce(p_market_value_raw::text, 'null'),
        'Manual row added by reviewer',
        p_changed_by,
        '',
        ''
    );

    PERFORM calc.recalc_holding_review_fields(v_new_row_id, p_changed_by);

    SELECT row_to_json(h)::jsonb INTO v_result
    FROM review.shareholder_holdings_daily h
    WHERE h.review_row_id = v_new_row_id;

    RETURN jsonb_build_object('row_id', v_new_row_id, 'row', v_result);
END;
$function$;


-- 3. Replace workflow.publish_review_snapshot — remove source_confidence_raw
--    from the shareholder_holdings INSERT/SELECT.

CREATE OR REPLACE FUNCTION workflow.publish_review_snapshot(
    p_pipeline_code text,
    p_dataset_code text,
    p_run_id uuid,
    p_business_date date,
    p_actor text DEFAULT 'dagster',
    p_notes text DEFAULT NULL
)
RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER
AS $function$
declare
    v_result jsonb;
begin
    if p_dataset_code = 'security_master' and to_regclass('marts.securities') is not null then
        insert into review.security_master_daily (
            run_id, business_date, origin_mart_row_id, origin_mart_row_hash, current_row_hash,
            source_record_id, cik, ticker, issuer_name, exchange,
            shares_outstanding_raw, free_float_pct_raw, investability_factor_raw,
            free_float_shares, investable_shares, review_materiality_score
        )
        select
            p_run_id, p_business_date, security_id, row_hash, row_hash,
            source_record_id, cik, ticker, issuer_name, exchange,
            shares_outstanding_raw, free_float_pct_raw, investability_factor_raw,
            free_float_shares, investable_shares, review_materiality_score
        from marts.securities
        where run_id = p_run_id
        ;

    elsif p_dataset_code = 'shareholder_holdings' and to_regclass('marts.holdings') is not null then
        insert into review.shareholder_holdings_daily (
            run_id, business_date, pipeline_code, dataset_code,
            origin_mart_row_id, origin_mart_row_hash, current_row_hash,
            source_record_id, accession_number, filer_cik, filer_name,
            security_identifier, security_name, security_review_row_id,
            shares_held_raw, reviewed_market_value_raw,
            holding_pct_of_outstanding, derived_price_per_share, portfolio_weight
        )
        select
            p_run_id, p_business_date, p_pipeline_code, p_dataset_code,
            h.holding_id, h.row_hash, h.row_hash,
            h.source_record_id, h.accession_number, h.filer_cik, h.filer_name,
            h.security_identifier, h.security_name,
            s.review_row_id,
            h.shares_held_raw, h.reviewed_market_value_raw,
            h.holding_pct_of_outstanding, h.derived_price_per_share, h.portfolio_weight
        from marts.holdings h
        left join review.security_master_daily s
          on s.run_id = p_run_id
         and s.ticker = h.security_identifier
        where h.run_id = p_run_id
        ;
    end if;

    insert into workflow.dataset_review_state (
        pipeline_code, dataset_code, run_id, business_date,
        review_state, review_required, review_started_at,
        last_action, last_actor, notes
    )
    values (
        p_pipeline_code, p_dataset_code, p_run_id, p_business_date,
        'pending_review', true, timezone('utc', now()),
        'published', p_actor, p_notes
    )
    on conflict (pipeline_code, dataset_code, run_id) do update
    set review_state = 'pending_review',
        last_action = 'republished',
        last_actor = excluded.last_actor,
        notes = excluded.notes,
        updated_at = timezone('utc', now());

    select jsonb_build_object(
        'pipeline_code', p_pipeline_code,
        'dataset_code', p_dataset_code,
        'run_id', p_run_id,
        'business_date', p_business_date,
        'review_state', 'pending_review',
        'actor', p_actor
    ) into v_result;

    return v_result;
end;
$function$;


-- 4. Replace query_api.fn_review_data_issues — remove source_confidence_raw
--    from the return type and the row_snapshot extraction.

DROP FUNCTION IF EXISTS query_api.fn_review_data_issues(text, uuid);

CREATE OR REPLACE FUNCTION query_api.fn_review_data_issues(
    p_dataset_code text,
    p_run_id uuid
)
RETURNS TABLE(
    issue_pair_id bigint,
    issue_role text,
    issue_audit_id bigint,
    correction_of_issue_audit_id bigint,
    issue_status text,
    issue_code text,
    issue_message text,
    issue_category text,
    created_at timestamptz,
    business_date date,
    run_id uuid,
    review_table text,
    review_row_id bigint,
    offending_columns text[],
    corrected_columns text[],
    ticker text,
    issuer_name text,
    exchange text,
    shares_outstanding_raw numeric,
    free_float_pct_raw numeric,
    investability_factor_raw numeric,
    free_float_shares numeric,
    investable_shares numeric,
    security_identifier text,
    security_name text,
    filer_name text,
    shares_held_raw numeric,
    reviewed_market_value_raw numeric,
    holding_pct_of_outstanding numeric,
    derived_price_per_share numeric,
    portfolio_weight numeric
)
LANGUAGE sql STABLE
AS $function$
with current_review_rows as (
    select review_row_id
    from review.security_master_daily
    where p_dataset_code = 'security_master'
      and run_id = p_run_id

    union all

    select review_row_id
    from review.shareholder_holdings_daily
    where p_dataset_code = 'shareholder_holdings'
      and run_id = p_run_id
),
manual_change_rows as (
    select distinct
        change_log.run_id,
        change_log.review_table,
        change_log.row_pk::bigint as review_row_id
    from audit.change_log change_log
    where change_log.dataset_code = p_dataset_code
      and change_log.run_id       = p_run_id
      and change_log.row_pk ~ '^[0-9]+$'
),
issue_base as (
    select
        issue.*,
        coalesce(issue.correction_of_issue_audit_id, issue.issue_audit_id) as issue_pair_id,
        case
            when issue.issue_status = 'corrected'          then 'corrected'
            when issue.issue_status = 'pending_correction'  then 'offending'
            else issue.issue_status
        end as issue_role
    from audit.review_data_issues issue
    join current_review_rows current_rows
      on current_rows.review_row_id = issue.review_row_id
    left join manual_change_rows manual_change
      on manual_change.run_id       = issue.run_id
     and manual_change.review_table = issue.review_table
     and manual_change.review_row_id = issue.review_row_id
    where issue.dataset_code = p_dataset_code
      and issue.run_id       = p_run_id
      and issue.issue_status in ('pending_correction', 'corrected')
      and (
            issue.issue_status <> 'corrected'
         or manual_change.review_row_id is not null
      )
),
issue_groups as (
    select
        issue.run_id,
        issue.review_table,
        issue.review_row_id,
        issue.issue_role,
        issue.issue_category,
        max(issue.issue_audit_id) as issue_audit_id,
        case
            when count(distinct issue.issue_pair_id) = 1 then max(issue.issue_pair_id)
            else null
        end as issue_pair_id,
        case
            when count(distinct issue.correction_of_issue_audit_id)
                 filter (where issue.correction_of_issue_audit_id is not null) = 1
            then max(issue.correction_of_issue_audit_id)
            else null
        end as correction_of_issue_audit_id,
        case
            when bool_or(issue.issue_status = 'corrected')
                 and not bool_or(issue.issue_status = 'pending_correction')
            then 'corrected'
            else 'pending_correction'
        end as issue_status,
        max(issue.created_at)     as created_at,
        max(issue.business_date)  as business_date
    from issue_base issue
    group by
        issue.run_id,
        issue.review_table,
        issue.review_row_id,
        issue.issue_role,
        issue.issue_category
)
select
    coalesce(issue_group.issue_pair_id, issue_group.issue_audit_id) as issue_pair_id,
    issue_group.issue_role,
    issue_group.issue_audit_id,
    issue_group.correction_of_issue_audit_id,
    issue_group.issue_status,
    latest_issue.issue_code,
    latest_issue.issue_message,
    issue_group.issue_category,
    issue_group.created_at,
    issue_group.business_date,
    issue_group.run_id,
    issue_group.review_table,
    issue_group.review_row_id,
    (
        select coalesce(array_agg(distinct offending_column order by offending_column), '{}'::text[])
        from issue_base issue
        cross join lateral unnest(issue.offending_columns) offending_column
        where issue.run_id          = issue_group.run_id
          and issue.review_table    = issue_group.review_table
          and issue.review_row_id   = issue_group.review_row_id
          and issue.issue_role      = issue_group.issue_role
          and issue.issue_category  = issue_group.issue_category
    ) as offending_columns,
    (
        select coalesce(array_agg(distinct corrected_column order by corrected_column), '{}'::text[])
        from issue_base issue
        cross join lateral unnest(issue.corrected_columns) corrected_column
        where issue.run_id          = issue_group.run_id
          and issue.review_table    = issue_group.review_table
          and issue.review_row_id   = issue_group.review_row_id
          and issue.issue_role      = issue_group.issue_role
          and issue.issue_category  = issue_group.issue_category
    ) as corrected_columns,
    latest_issue.row_snapshot ->> 'ticker'                                          as ticker,
    latest_issue.row_snapshot ->> 'issuer_name'                                     as issuer_name,
    latest_issue.row_snapshot ->> 'exchange'                                        as exchange,
    nullif(latest_issue.row_snapshot ->> 'shares_outstanding_raw', '')::numeric     as shares_outstanding_raw,
    nullif(latest_issue.row_snapshot ->> 'free_float_pct_raw',     '')::numeric     as free_float_pct_raw,
    nullif(latest_issue.row_snapshot ->> 'investability_factor_raw','')::numeric    as investability_factor_raw,
    nullif(latest_issue.row_snapshot ->> 'free_float_shares',       '')::numeric    as free_float_shares,
    nullif(latest_issue.row_snapshot ->> 'investable_shares',       '')::numeric    as investable_shares,
    latest_issue.row_snapshot ->> 'security_identifier'                             as security_identifier,
    latest_issue.row_snapshot ->> 'security_name'                                   as security_name,
    latest_issue.row_snapshot ->> 'filer_name'                                      as filer_name,
    nullif(latest_issue.row_snapshot ->> 'shares_held_raw',            '')::numeric as shares_held_raw,
    nullif(latest_issue.row_snapshot ->> 'reviewed_market_value_raw',  '')::numeric as reviewed_market_value_raw,
    nullif(latest_issue.row_snapshot ->> 'holding_pct_of_outstanding', '')::numeric as holding_pct_of_outstanding,
    nullif(latest_issue.row_snapshot ->> 'derived_price_per_share',    '')::numeric as derived_price_per_share,
    nullif(latest_issue.row_snapshot ->> 'portfolio_weight',           '')::numeric as portfolio_weight
from issue_groups issue_group
join issue_base latest_issue
  on latest_issue.issue_audit_id = issue_group.issue_audit_id
order by
    case when issue_group.issue_role = 'offending' then 0 else 1 end,
    issue_group.created_at desc,
    issue_group.review_row_id asc;
$function$;


-- 5. Drop the column (after functions no longer reference it).

ALTER TABLE review.shareholder_holdings_daily
    DROP COLUMN IF EXISTS source_confidence_raw;

COMMIT;
