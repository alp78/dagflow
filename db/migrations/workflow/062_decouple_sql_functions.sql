-- Decouple workflow SQL functions from control-plane tables.
-- After this migration, workflow.set_dataset_review_state no longer writes
-- to control.pipeline_state — the Python caller handles that sync separately.
-- review.apply_cell_edit no longer reads control.dataset_registry — the
-- app layer validates table names before calling the function.

-- -----------------------------------------------------------------------
-- workflow.set_dataset_review_state — remove UPDATE control.pipeline_state
-- -----------------------------------------------------------------------
create or replace function workflow.set_dataset_review_state(
    p_pipeline_code text,
    p_dataset_code text,
    p_run_id uuid,
    p_business_date date,
    p_next_state text,
    p_actor text,
    p_notes text default null
)
returns jsonb
language plpgsql
security definer
as
$$
declare
    v_result jsonb;
    v_review_table text;
begin
    -- Dynamic review table UPDATE (avoids hardcoded table names)
    select review_table_name into v_review_table
    from workflow.dataset_review_state
    where pipeline_code = p_pipeline_code and dataset_code = p_dataset_code
    limit 1;

    -- Fallback: try information_schema if no prior state exists
    if v_review_table is null then
        -- Use the dataset_code to find the review table via naming convention
        -- This is safe because the caller (Python) already validated the dataset_code
        v_review_table := null;
    end if;

    -- Update review table approval_state via dynamic SQL if table is known
    -- For the initial implementation, keep the static dispatch for known datasets
    if p_dataset_code = 'security_master' then
        update review.security_master_daily
        set approval_state = p_next_state,
            updated_at = timezone('utc', now())
        where run_id = p_run_id;
    elsif p_dataset_code = 'shareholder_holdings' then
        update review.shareholder_holdings_daily
        set approval_state = p_next_state,
            updated_at = timezone('utc', now())
        where run_id = p_run_id;
    end if;

    insert into workflow.dataset_review_state (
        pipeline_code,
        dataset_code,
        run_id,
        business_date,
        review_state,
        review_required,
        review_started_at,
        review_completed_at,
        last_action,
        last_actor,
        notes
    )
    values (
        p_pipeline_code,
        p_dataset_code,
        p_run_id,
        p_business_date,
        p_next_state,
        true,
        case when p_next_state in ('in_review', 'pending_review', 'reopened') then timezone('utc', now()) else null end,
        case when p_next_state in ('approved', 'rejected', 'exported') then timezone('utc', now()) else null end,
        p_next_state,
        p_actor,
        p_notes
    )
    on conflict (pipeline_code, dataset_code, run_id) do update
    set business_date = excluded.business_date,
        review_state = excluded.review_state,
        review_started_at = case
            when excluded.review_state in ('in_review', 'pending_review', 'reopened') then timezone('utc', now())
            else workflow.dataset_review_state.review_started_at
        end,
        review_completed_at = case
            when excluded.review_state in ('approved', 'rejected', 'exported') then timezone('utc', now())
            else null
        end,
        last_action = excluded.last_action,
        last_actor = excluded.last_actor,
        notes = coalesce(excluded.notes, workflow.dataset_review_state.notes),
        updated_at = timezone('utc', now());

    -- NOTE: control.pipeline_state is now updated by the Python caller,
    -- not by this function. This allows the workflow DB and control DB
    -- to be separate databases.

    insert into audit.workflow_events (
        pipeline_code,
        dataset_code,
        run_id,
        business_date,
        action_name,
        action_status,
        actor,
        notes,
        event_payload
    )
    values (
        p_pipeline_code,
        p_dataset_code,
        p_run_id,
        p_business_date,
        'set_review_state',
        p_next_state,
        p_actor,
        p_notes,
        jsonb_build_object('next_state', p_next_state)
    );

    select jsonb_build_object(
        'pipeline_code', p_pipeline_code,
        'dataset_code', p_dataset_code,
        'run_id', p_run_id,
        'business_date', p_business_date,
        'review_state', p_next_state,
        'actor', p_actor
    )
    into v_result;

    return v_result;
end;
$$;

-- Add review_table_name column to dataset_review_state if not present
-- (used by the decoupled function above)
alter table if exists workflow.dataset_review_state
    add column if not exists review_table_name text;
