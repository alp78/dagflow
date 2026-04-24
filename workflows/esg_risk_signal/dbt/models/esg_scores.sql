{{ config(materialized='table', schema='marts', tags=['esg_risk_signal']) }}

select
    1::bigint as score_id,
    {{ dagflow_pipeline_run_id("esg_risk_signal") }} as run_id,
    current_date as business_date,
    'STUB'::text as ticker,
    'Stub Company'::text as company_name,
    0::numeric as e_score,
    0::numeric as s_score,
    0::numeric as g_score,
    0::numeric as composite_score,
    'low'::text as confidence_level,
    0::int as controversy_count,
    md5('stub')::text as row_hash
where false
