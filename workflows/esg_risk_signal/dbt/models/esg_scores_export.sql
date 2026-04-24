{{ config(materialized='table', schema='export', tags=['esg_risk_signal', 'exports']) }}

select
    review_row_id,
    business_date,
    ticker,
    company_name,
    e_score,
    s_score,
    g_score,
    composite_score,
    confidence_level,
    controversy_count
from {{ source('review', 'esg_scores_daily') }}
where run_id = {{ dagflow_pipeline_run_id("esg_risk_signal") }}
  and approval_state in ('approved', 'exported')
