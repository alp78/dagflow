{{ config(materialized='table', schema='marts', tags=['esg_risk_signal']) }}

select
    1::bigint as disclosure_id,
    {{ dagflow_pipeline_run_id("esg_risk_signal") }} as run_id,
    current_date as business_date,
    'STUB'::text as ticker,
    'Stub Company'::text as company_name,
    'environmental'::text as topic_category,
    'boilerplate'::text as disclosure_quality,
    'neutral'::text as sentiment,
    ''::text as paragraph_excerpt,
    md5('stub')::text as row_hash
where false
