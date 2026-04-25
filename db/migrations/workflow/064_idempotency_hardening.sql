-- 064: Idempotency hardening
--   1. publish_review_snapshot: DELETE-then-INSERT for review tables (same run_id)
--   2. pipeline_asset_metrics: unique constraint + ON CONFLICT DO UPDATE
--   3. write_export_bundle: ON CONFLICT DO UPDATE instead of DO NOTHING

-- ── 1. Idempotent publish_review_snapshot ────────────────────────────────────────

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
        SET LOCAL dagflow.allow_audit_delete = 'true';
        DELETE FROM review.security_master_daily WHERE run_id = p_run_id;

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
        SET LOCAL dagflow.allow_audit_delete = 'true';
        DELETE FROM review.shareholder_holdings_daily WHERE run_id = p_run_id;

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


-- ── 2. Unique constraint on pipeline_asset_metrics ───────────────────────────────

ALTER TABLE observability.pipeline_asset_metrics
    DROP CONSTRAINT IF EXISTS pipeline_asset_metrics_run_step_metric_uq;

ALTER TABLE observability.pipeline_asset_metrics
    ADD CONSTRAINT pipeline_asset_metrics_run_step_metric_uq
    UNIQUE (run_id, asset_group, asset_name, metric_name);


-- ── 3. Idempotent write_export_bundle ────────────────────────────────────────────

CREATE OR REPLACE FUNCTION workflow.write_export_bundle(
    p_pipeline_code text,
    p_dataset_code text,
    p_run_id uuid,
    p_business_date date
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
AS
$$
declare
    v_result jsonb;
begin
    if p_dataset_code = 'security_master' then
        insert into export.security_master_final (
            run_id,
            review_row_id,
            review_row_hash,
            business_date,
            ticker,
            issuer_name,
            investable_shares,
            review_materiality_score,
            _row_export_key
        )
        select
            run_id,
            review_row_id,
            current_row_hash,
            business_date,
            coalesce(ticker, 'UNKNOWN'),
            issuer_name,
            investable_shares,
            review_materiality_score,
            md5(run_id::text || '|' || review_row_id::text)
        from review.security_master_daily
        where run_id = p_run_id
          and approval_state in ('approved', 'exported')
        on conflict (_row_export_key) do update set
            review_row_hash = excluded.review_row_hash,
            business_date = excluded.business_date,
            ticker = excluded.ticker,
            issuer_name = excluded.issuer_name,
            investable_shares = excluded.investable_shares,
            review_materiality_score = excluded.review_materiality_score;
    elsif p_dataset_code = 'shareholder_holdings' then
        insert into export.shareholder_holdings_final (
            run_id,
            review_row_id,
            review_row_hash,
            business_date,
            filer_name,
            security_name,
            shares_held,
            holding_pct_of_outstanding,
            _row_export_key
        )
        select
            run_id,
            review_row_id,
            current_row_hash,
            business_date,
            filer_name,
            security_name,
            coalesce(shares_held_override, shares_held_raw, 0),
            holding_pct_of_outstanding,
            md5(run_id::text || '|' || review_row_id::text)
        from review.shareholder_holdings_daily
        where run_id = p_run_id
          and approval_state in ('approved', 'exported')
        on conflict (_row_export_key) do update set
            review_row_hash = excluded.review_row_hash,
            business_date = excluded.business_date,
            filer_name = excluded.filer_name,
            security_name = excluded.security_name,
            shares_held = excluded.shares_held,
            holding_pct_of_outstanding = excluded.holding_pct_of_outstanding;
    end if;

    v_result := workflow.set_dataset_review_state(
        p_pipeline_code, p_dataset_code, p_run_id, p_business_date,
        'exported', 'dagster', 'Export bundle written'
    );

    return jsonb_build_object(
        'pipeline_code', p_pipeline_code,
        'dataset_code', p_dataset_code,
        'run_id', p_run_id,
        'business_date', p_business_date,
        'export_row_count', (
            case p_dataset_code
                when 'security_master' then (select count(*) from export.security_master_final where run_id = p_run_id)
                when 'shareholder_holdings' then (select count(*) from export.shareholder_holdings_final where run_id = p_run_id)
                else 0
            end
        )
    );
end;
$$;
