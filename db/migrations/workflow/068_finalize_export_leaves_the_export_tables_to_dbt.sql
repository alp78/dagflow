-- workflow.finalize_export no longer writes to the export tables.
--
-- export.security_master_final and export.shareholder_holdings_final are built
-- by the dbt export models (securities_export, holdings_export), which run in
-- the export job before this function is called and replace both tables in
-- their own shape. The function still inserted into them with the columns of
-- the tables the legacy migrations had created (origin_review_row_id, file_id),
-- so every export wrote its Parquet bundle and then failed here on
-- "column origin_review_row_id does not exist", leaving the run unexported.
-- The holdings branch also read shares_held_override, dropped by migration 050.
--
-- What is left is what the function is for: recording that the dataset of the
-- run is exported.

create or replace function workflow.finalize_export(
    p_pipeline_code text,
    p_dataset_code text,
    p_run_id uuid,
    p_business_date date,
    p_actor text default 'system',
    p_notes text default null
)
returns jsonb
language plpgsql
security definer
as
$$
begin
    return workflow.set_dataset_review_state(
        p_pipeline_code,
        p_dataset_code,
        p_run_id,
        p_business_date,
        'exported',
        p_actor,
        coalesce(p_notes, 'Export finalized')
    );
end;
$$;
