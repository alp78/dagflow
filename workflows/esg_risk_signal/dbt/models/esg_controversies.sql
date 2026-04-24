{{ config(materialized='table', schema='marts', tags=['esg_risk_signal']) }}

select
    1::bigint as controversy_id,
    {{ dagflow_pipeline_run_id("esg_risk_signal") }} as run_id,
    current_date as business_date,
    'STUB'::text as company_name,
    'STUB'::text as ticker,
    'greenwashing_signal'::text as controversy_code,
    'low'::text as severity,
    ''::text as description,
    ''::text as suggested_action,
    1::bigint as esg_score_review_row_id,
    md5('stub')::text as row_hash
where false
