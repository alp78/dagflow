-- 047_unified_issue_status.sql
-- Unified issue status system: original, pending_correction, corrected, superseded
-- Replaces the old open/corrected/superseded with a modular, registry-based model.

-- ============================================================================
-- 1. Registry table
-- ============================================================================

CREATE TABLE IF NOT EXISTS control.issue_status_registry (
    status_code text PRIMARY KEY,
    label       text NOT NULL,
    description text NOT NULL DEFAULT '',
    css_class   text NOT NULL DEFAULT '',
    sort_order  int  NOT NULL DEFAULT 0,
    is_active   boolean NOT NULL DEFAULT true
);

INSERT INTO control.issue_status_registry (status_code, label, css_class, sort_order) VALUES
    ('pending_correction', 'Pending Correction', 'status-pending',    0),
    ('corrected',          'Corrected',          'status-corrected',  1),
    ('original',           'Original',           'status-original',   2),
    ('superseded',         'Superseded',         'status-superseded', 3)
ON CONFLICT (status_code) DO NOTHING;

-- ============================================================================
-- 2. Drop old CHECK constraint first (before data migration)
-- ============================================================================

ALTER TABLE audit.review_data_issues
    DROP CONSTRAINT IF EXISTS review_data_issues_issue_status_check;

-- ============================================================================
-- 3. Migrate existing data
-- ============================================================================

UPDATE audit.review_data_issues
SET issue_status = 'pending_correction'
WHERE issue_status = 'superseded'
  AND EXISTS (
      SELECT 1 FROM audit.review_data_issues c
      WHERE c.correction_of_issue_audit_id = audit.review_data_issues.issue_audit_id
  );

UPDATE audit.review_data_issues
SET issue_status = 'pending_correction'
WHERE issue_status = 'open';

-- ============================================================================
-- 4. Add FK constraint to registry
-- ============================================================================

ALTER TABLE audit.review_data_issues
    ALTER COLUMN issue_status SET DEFAULT 'pending_correction';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'review_data_issues_issue_status_fk'
    ) THEN
        ALTER TABLE audit.review_data_issues
            ADD CONSTRAINT review_data_issues_issue_status_fk
            FOREIGN KEY (issue_status)
            REFERENCES control.issue_status_registry(status_code);
    END IF;
END $$;

-- ============================================================================
-- 4. Rewrite: audit.refresh_review_data_issues_for_run
-- ============================================================================

CREATE OR REPLACE FUNCTION audit.refresh_review_data_issues_for_run(
    p_dataset_code text,
    p_run_id uuid,
    p_business_date date,
    p_actor text DEFAULT 'system'
) RETURNS jsonb
LANGUAGE plpgsql AS $$
declare
    v_issue_count integer := 0;
begin
    -- Mark all active issues as superseded (stale from previous check)
    update audit.review_data_issues
    set issue_status = 'superseded'
    where dataset_code = p_dataset_code
      and run_id = p_run_id
      and issue_status in ('pending_correction', 'original');

    -- Insert fresh issues detected by current validation
    insert into audit.review_data_issues (
        pipeline_code, dataset_code, run_id, business_date,
        review_table, review_row_id, current_row_hash,
        issue_code, issue_status, issue_message,
        offending_columns, row_snapshot, created_by, issue_category
    )
    select
        pipeline_code, dataset_code, run_id, business_date,
        review_table, review_row_id, current_row_hash,
        issue_code, 'pending_correction', issue_message,
        offending_columns, row_snapshot, p_actor, issue_category
    from audit.fn_current_review_data_issues(p_dataset_code, p_run_id, null);

    get diagnostics v_issue_count = row_count;

    return jsonb_build_object(
        'dataset_code',  p_dataset_code,
        'run_id',        p_run_id,
        'business_date', p_business_date,
        'issue_count',   v_issue_count
    );
end;
$$;

-- ============================================================================
-- 5. Rewrite: audit.refresh_review_data_issues_for_row
-- ============================================================================

CREATE OR REPLACE FUNCTION audit.refresh_review_data_issues_for_row(
    p_dataset_code text,
    p_review_row_id bigint,
    p_actor text DEFAULT 'system'
) RETURNS jsonb
LANGUAGE plpgsql AS $$
declare
    v_context record;
    v_previous_issue record;
    v_active_issue_count integer := 0;
    v_corrected_count  integer := 0;
    v_corrected_ids bigint[] := '{}';
begin
    select *
    into v_context
    from audit.fn_review_row_snapshot(p_dataset_code, p_review_row_id)
    limit 1;

    if v_context.review_row_id is null then
        return jsonb_build_object(
            'dataset_code',   p_dataset_code,
            'review_row_id',  p_review_row_id,
            'open_issue_count', 0,
            'corrected_count',  0
        );
    end if;

    -- Check each active issue to see if it was resolved by the edit
    for v_previous_issue in
        select *
        from audit.review_data_issues
        where dataset_code  = p_dataset_code
          and run_id         = v_context.run_id
          and review_row_id  = p_review_row_id
          and issue_status   = 'pending_correction'
    loop
        if not exists (
            select 1
            from audit.fn_current_review_data_issues(
                p_dataset_code,
                v_context.run_id,
                p_review_row_id
            ) current_issue
            where current_issue.issue_code = v_previous_issue.issue_code
        ) then
            -- Issue resolved: insert corrected record
            -- Mark the original as 'original' (the "before" of the corrected pair)
            update audit.review_data_issues set issue_status = 'original'
            where issue_audit_id = v_previous_issue.issue_audit_id;

            -- Insert the corrected record (the "after")
            insert into audit.review_data_issues (
                pipeline_code, dataset_code, run_id, business_date,
                review_table, review_row_id, current_row_hash,
                issue_code, issue_status, issue_message,
                corrected_columns, row_snapshot,
                correction_of_issue_audit_id, created_by, issue_category
            )
            values (
                v_context.pipeline_code, v_context.dataset_code,
                v_context.run_id, v_context.business_date,
                v_context.review_table, v_context.review_row_id,
                v_context.current_row_hash,
                v_previous_issue.issue_code,
                'corrected',
                'Reviewer corrected the row and removed the data issue.',
                coalesce(v_previous_issue.offending_columns, '{}'::text[]),
                v_context.row_snapshot,
                v_previous_issue.issue_audit_id,
                p_actor, v_previous_issue.issue_category
            );
            v_corrected_count := v_corrected_count + 1;
            v_corrected_ids := v_corrected_ids || v_previous_issue.issue_audit_id;
        end if;
    end loop;

    -- Mark surviving (not corrected) pending issues as superseded for re-scan
    -- Corrected originals stay as pending_correction (the "before" of the pair)
    update audit.review_data_issues set issue_status = 'superseded'
    where dataset_code = p_dataset_code and run_id = v_context.run_id
      and review_row_id = p_review_row_id and issue_status = 'pending_correction'
      and issue_audit_id <> ALL(v_corrected_ids);

    -- Re-insert surviving issues as pending_correction
    insert into audit.review_data_issues (
        pipeline_code, dataset_code, run_id, business_date,
        review_table, review_row_id, current_row_hash,
        issue_code, issue_status, issue_message,
        offending_columns, row_snapshot, created_by, issue_category
    )
    select
        pipeline_code, dataset_code, run_id, business_date,
        review_table, review_row_id, current_row_hash,
        issue_code, 'pending_correction', issue_message,
        offending_columns, row_snapshot, 'system', issue_category
    from audit.fn_current_review_data_issues(
        p_dataset_code,
        v_context.run_id,
        p_review_row_id
    );

    get diagnostics v_active_issue_count = row_count;

    return jsonb_build_object(
        'dataset_code',     p_dataset_code,
        'review_row_id',    p_review_row_id,
        'run_id',           v_context.run_id,
        'open_issue_count', v_active_issue_count,
        'corrected_count',  v_corrected_count
    );
end;
$$;

-- ============================================================================
-- 6. Rewrite: query_api.fn_review_data_issues (UI-facing view)
-- ============================================================================

CREATE OR REPLACE FUNCTION query_api.fn_review_data_issues(
    p_dataset_code text,
    p_run_id uuid
) RETURNS TABLE (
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
    portfolio_weight numeric,
    source_confidence_raw numeric
) LANGUAGE sql STABLE AS $$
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
    nullif(latest_issue.row_snapshot ->> 'portfolio_weight',           '')::numeric as portfolio_weight,
    nullif(latest_issue.row_snapshot ->> 'source_confidence_raw',      '')::numeric as source_confidence_raw
from issue_groups issue_group
join issue_base latest_issue
  on latest_issue.issue_audit_id = issue_group.issue_audit_id
order by
    case when issue_group.issue_role = 'offending' then 0 else 1 end,
    issue_group.created_at desc,
    issue_group.review_row_id asc;
$$;
