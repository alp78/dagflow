{{ config(materialized='table', schema='export', tags=['esg_risk_signal', 'exports']) }}

select
    controversy_review_row_id,
    business_date,
    company_name,
    ticker,
    controversy_code,
    severity,
    description,
    suggested_action
from {{ source('review', 'esg_controversies_daily') }}
where run_id = {{ dagflow_pipeline_run_id("esg_risk_signal") }}
  and approval_state in ('approved', 'exported')
  and is_deleted = false
