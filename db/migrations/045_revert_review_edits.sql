-- Revert all review edits for a run by replaying old_value from the change_log,
-- then recalculating all affected rows and refreshing issues.

create or replace function review.revert_all_edits(
    p_run_id uuid,
    p_actor text default 'reviewer'
)
returns jsonb
language plpgsql
security definer
as
$$
declare
    v_edit record;
    v_revert_count integer := 0;
    v_sec_rows bigint[] := '{}';
    v_hold_rows bigint[] := '{}';
    v_rid bigint;
begin
    for v_edit in
        select distinct on (review_table, row_pk, column_name)
            review_table, row_pk, column_name, old_value
        from audit.change_log
        where run_id = p_run_id
        order by review_table, row_pk, column_name, changed_at asc
    loop
        perform review.apply_cell_edit(
            v_edit.review_table::regclass,
            v_edit.row_pk::bigint,
            v_edit.column_name,
            v_edit.old_value,
            p_actor,
            'Reverted to original value'
        );
        v_revert_count := v_revert_count + 1;

        if v_edit.review_table = 'review.security_master_daily' then
            v_sec_rows := array_append(v_sec_rows, v_edit.row_pk::bigint);
        elsif v_edit.review_table = 'review.shareholder_holdings_daily' then
            v_hold_rows := array_append(v_hold_rows, v_edit.row_pk::bigint);
        end if;
    end loop;

    foreach v_rid in array v_sec_rows loop
        perform calc.recalc_security_review_fields(v_rid, p_actor);
    end loop;

    foreach v_rid in array v_hold_rows loop
        perform calc.recalc_holding_review_fields(v_rid, p_actor);
    end loop;

    return jsonb_build_object(
        'run_id', p_run_id,
        'reverted_cells', v_revert_count
    );
end;
$$;
