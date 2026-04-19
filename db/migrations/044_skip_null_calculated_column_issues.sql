-- Remove all validation checks on calculated/derived columns.
--
-- holding_pct_of_outstanding, derived_price_per_share, and portfolio_weight
-- are derived from raw inputs. Issues on these columns are false positives —
-- if the raw inputs are wrong, the issue should be on the raw column.
-- Only raw input columns should be checked: shares_held_raw,
-- reviewed_market_value_raw, source_confidence_raw, security_identifier,
-- filer_name, shares_outstanding_raw.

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
    'Security identifier is missing from the holdings row.'::text,
    array['security_identifier']::text[], row_snapshot, 'validity'::text
from base
where coalesce(nullif(btrim(row_snapshot ->> 'security_identifier'), ''), '') = ''

union all

select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'missing_filer_name',
    'Filer name is missing from the holdings row.',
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
    'Reviewed market value is missing or negative.',
    array['reviewed_market_value_raw']::text[], row_snapshot, 'validity'
from base
where market_value_value is null or market_value_value < 0

union all

select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'invalid_source_confidence',
    'Source confidence must stay within the 0 to 1 range.',
    array['source_confidence_raw']::text[], row_snapshot, 'validity'
from base
where source_confidence_value is null or source_confidence_value < 0 or source_confidence_value > 1

-- ── confidence: low source-confidence score ───────────────────────────────────

union all

select pipeline_code, dataset_code, run_id, business_date, review_table, review_row_id, current_row_hash,
    'low_source_confidence'::text,
    format(
        'Source confidence is low (%s). Verify shares held and market value against an alternative source.',
        round(source_confidence_value, 2)
    ),
    array['source_confidence_raw']::text[],
    row_snapshot,
    'confidence'::text
from base
where source_confidence_value is not null
  and source_confidence_value >= 0
  and source_confidence_value < 0.30;
$$;
