-- Strip probable-cause / recommendation suffixes from issue messages.
-- Messages should state the issue only — no "Likely …", "Verify …", etc.

-- ── Security issues ─────────────────────────────────────────────────────────

drop function if exists audit.fn_current_security_review_issues(uuid, bigint);

create function audit.fn_current_security_review_issues(
    p_run_id uuid default null,
    p_review_row_id bigint default null
)
returns table (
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
language sql
stable
security definer
as
$$
with base as (
    select
        s.pipeline_code,
        s.dataset_code,
        s.run_id,
        s.business_date,
        s.ticker,
        'review.security_master_daily'::text as review_table,
        s.review_row_id,
        s.current_row_hash,
        to_jsonb(s) as row_snapshot,
        coalesce(s.shares_outstanding_override, s.shares_outstanding_raw) as shares_outstanding_value
    from review.security_master_daily s
    where (p_run_id is null or s.run_id = p_run_id)
      and (p_review_row_id is null or s.review_row_id = p_review_row_id)
),
holdings_agg as (
    select
        h.security_review_row_id,
        coalesce(sum(coalesce(h.shares_held_override, h.shares_held_raw, 0)), 0) as total_held
    from review.shareholder_holdings_daily h
    where h.security_review_row_id in (select review_row_id from base)
    group by h.security_review_row_id
),
prior_period as (
    select distinct on (prior.pipeline_code, prior.ticker)
        prior.pipeline_code,
        prior.ticker,
        coalesce(prior.shares_outstanding_override, prior.shares_outstanding_raw) as prior_shares_outstanding
    from review.security_master_daily prior
    where prior.pipeline_code = (select pipeline_code from base limit 1)
      and prior.business_date < (select business_date from base limit 1)
      and prior.ticker in (select ticker from base)
    order by prior.pipeline_code, prior.ticker, prior.business_date desc
)

-- ── validity (raw columns only) ──────────────────────────────────────────────

-- missing ticker
select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'missing_ticker'::text, 'Ticker is missing.'::text,
    array['ticker']::text[], row_snapshot, 'validity'::text
from base where coalesce(nullif(btrim(row_snapshot ->> 'ticker'), ''), '') = ''

union all

-- missing issuer name
select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'missing_issuer_name', 'Issuer name is missing.',
    array['issuer_name']::text[], row_snapshot, 'validity'
from base where coalesce(nullif(btrim(row_snapshot ->> 'issuer_name'), ''), '') = ''

union all

-- invalid shares outstanding
select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'invalid_shares_outstanding', 'Shares outstanding is missing or non-positive.',
    array['shares_outstanding_raw']::text[], row_snapshot, 'validity'
from base where coalesce(shares_outstanding_value, 0) <= 0

union all

-- holdings exceed outstanding
select b.pipeline_code, b.dataset_code, b.run_id, b.business_date, b.review_table, b.review_row_id, b.current_row_hash,
    'holdings_exceed_outstanding',
    format('Total institutional holdings (%s) exceed shares outstanding (%s).',
           to_char(ha.total_held, 'FM999,999,999,999'), to_char(b.shares_outstanding_value, 'FM999,999,999,999')),
    array['shares_outstanding_raw']::text[], b.row_snapshot, 'validity'
from base b
join holdings_agg ha on ha.security_review_row_id = b.review_row_id
where b.shares_outstanding_value > 0 and ha.total_held > b.shares_outstanding_value

union all

-- ── anomaly (raw column only) ────────────────────────────────────────────────

-- shares outstanding changed >15%
select b.pipeline_code, b.dataset_code, b.run_id, b.business_date, b.review_table, b.review_row_id, b.current_row_hash,
    'shares_outstanding_anomaly', format('Shares outstanding changed >15%% vs prior period (was %s).', to_char(pp.prior_shares_outstanding, 'FM999,999,999,999')),
    array['shares_outstanding_raw']::text[], b.row_snapshot, 'anomaly'
from base b join prior_period pp on pp.pipeline_code = b.pipeline_code and pp.ticker = b.ticker
where pp.prior_shares_outstanding > 0 and b.shares_outstanding_value > 0
  and abs(b.shares_outstanding_value - pp.prior_shares_outstanding) / pp.prior_shares_outstanding > 0.15
;
$$;


-- ── Holding issues ──────────────────────────────────────────────────────────

drop function if exists audit.fn_current_holding_review_issues(uuid, bigint);

create function audit.fn_current_holding_review_issues(
    p_run_id uuid default null,
    p_review_row_id bigint default null
)
returns table (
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
language sql
stable
security definer
as
$$
with base as (
    select
        h.pipeline_code,
        h.dataset_code,
        h.run_id,
        h.business_date,
        h.filer_cik,
        h.security_identifier,
        'review.shareholder_holdings_daily'::text as review_table,
        h.review_row_id,
        h.current_row_hash,
        to_jsonb(h) as row_snapshot,
        coalesce(h.shares_held_override,            h.shares_held_raw)            as shares_held_value,
        coalesce(h.reviewed_market_value_override,  h.reviewed_market_value_raw)  as market_value_value,
        coalesce(h.source_confidence_override,      h.source_confidence_raw)      as source_confidence_value
    from review.shareholder_holdings_daily h
    where (p_run_id is null or h.run_id = p_run_id)
      and (p_review_row_id is null or h.review_row_id = p_review_row_id)
)

-- ── validity (raw columns only) ──────────────────────────────────────────────

select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'missing_security_identifier'::text,
    'Security identifier is missing.'::text,
    array['security_identifier']::text[], row_snapshot, 'validity'::text
from base
where coalesce(nullif(btrim(row_snapshot ->> 'security_identifier'), ''), '') = ''

union all

select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'missing_filer_name',
    'Filer name is missing.',
    array['filer_name']::text[], row_snapshot, 'validity'
from base
where coalesce(nullif(btrim(row_snapshot ->> 'filer_name'), ''), '') = ''

union all

select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'invalid_shares_held',
    'Shares held is missing or non-positive.',
    array['shares_held_raw']::text[], row_snapshot, 'validity'
from base
where shares_held_value is null or shares_held_value <= 0

union all

select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'invalid_market_value',
    'Market value is missing or negative.',
    array['reviewed_market_value_raw']::text[], row_snapshot, 'validity'
from base
where market_value_value is null or market_value_value < 0

union all

select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'invalid_source_confidence',
    'Source confidence is outside the 0–1 range.',
    array['source_confidence_raw']::text[], row_snapshot, 'validity'
from base
where source_confidence_value is null or source_confidence_value < 0 or source_confidence_value > 1

-- ── confidence: low source-confidence score ───────────────────────────────────

union all

select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'low_source_confidence'::text,
    format('Source confidence is low (%s).', round(source_confidence_value, 2)),
    array['source_confidence_raw']::text[],
    row_snapshot,
    'confidence'::text
from base
where source_confidence_value is not null
  and source_confidence_value >= 0
  and source_confidence_value < 0.30;
$$;


-- ── Grant permissions ───────────────────────────────────────────────────────

grant execute on function audit.fn_current_security_review_issues(uuid, bigint)
    to pipeline_svc, ui_svc, dashboard_ro_svc;
grant execute on function audit.fn_current_holding_review_issues(uuid, bigint)
    to pipeline_svc, ui_svc, dashboard_ro_svc;
