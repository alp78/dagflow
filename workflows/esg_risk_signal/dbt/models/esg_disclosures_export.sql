{{ config(materialized='table', schema='export', tags=['esg_risk_signal', 'exports']) }}

select
    review_row_id,
    business_date,
    ticker,
    company_name,
    topic_category,
    disclosure_quality,
    sentiment,
    paragraph_excerpt
from {{ source('review', 'esg_disclosures_daily') }}
where run_id = {{ dagflow_pipeline_run_id("esg_risk_signal") }}
  and approval_state in ('approved', 'exported')
