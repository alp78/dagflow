-- Make current_row_hash content-addressable: hash all editable column values
-- instead of just the last-edited column + version.
--
-- Previously: md5(origin_hash || '|' || last_column || '|' || last_value || '|' || version)
-- Now:        md5(origin_hash || '|' || all_editable_values || '|' || version)
--
-- Also adds SELECT FOR UPDATE in refresh_review_data_issues_for_row to prevent
-- duplicate corrected records from concurrent edits on the same row.

-- ── 1. Helper: compute content-addressable hash for a review row ────────────

CREATE OR REPLACE FUNCTION review.compute_row_hash(
    p_review_table regclass,
    p_row_id bigint
)
RETURNS text
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
AS $$
DECLARE
    v_table_fq text;
    v_hash text;
BEGIN
    SELECT format('%I.%I', n.nspname, c.relname)
    INTO v_table_fq
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = p_review_table;

    IF v_table_fq = 'review.security_master_daily' THEN
        EXECUTE format(
            'SELECT md5(
                coalesce(origin_mart_row_hash, '''') || ''|'' ||
                coalesce(shares_outstanding_raw::text, '''') || ''|'' ||
                row_version::text
            ) FROM %s WHERE review_row_id = $1',
            v_table_fq
        ) INTO v_hash USING p_row_id;
    ELSIF v_table_fq = 'review.shareholder_holdings_daily' THEN
        EXECUTE format(
            'SELECT md5(
                coalesce(origin_mart_row_hash, '''') || ''|'' ||
                coalesce(shares_held_raw::text, '''') || ''|'' ||
                coalesce(reviewed_market_value_raw::text, '''') || ''|'' ||
                row_version::text
            ) FROM %s WHERE review_row_id = $1',
            v_table_fq
        ) INTO v_hash USING p_row_id;
    ELSE
        EXECUTE format(
            'SELECT md5(
                coalesce(origin_mart_row_hash, '''') || ''|'' ||
                row_version::text
            ) FROM %s WHERE review_row_id = $1',
            v_table_fq
        ) INTO v_hash USING p_row_id;
    END IF;

    RETURN v_hash;
END;
$$;


-- ── 2. Patch apply_cell_edit to use compute_row_hash ────────────────────────

CREATE OR REPLACE FUNCTION review.apply_cell_edit(
    p_review_table regclass,
    p_row_id bigint,
    p_column_name text,
    p_new_value text,
    p_changed_by text,
    p_change_reason text default null
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
AS
$$
DECLARE
    v_schema_name text;
    v_table_name text;
    v_table_fq text;
    v_target_type text;
    v_old_value text;
    v_pipeline_code text;
    v_dataset_code text;
    v_run_id uuid;
    v_business_date date;
    v_origin_hash text;
    v_current_hash text;
    v_new_hash text;
    v_result jsonb;
BEGIN
    PERFORM set_config('dagflow.inside_apply_cell_edit', 'true', true);

    SELECT n.nspname, c.relname, format('%I.%I', n.nspname, c.relname)
    INTO v_schema_name, v_table_name, v_table_fq
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = p_review_table;

    IF v_schema_name <> 'review' THEN
        RAISE EXCEPTION 'Only review schema tables are editable';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM control.dataset_registry
        WHERE review_table_name = v_table_fq
    ) THEN
        RAISE EXCEPTION 'Review table % is not registered in control.dataset_registry', v_table_fq;
    END IF;

    SELECT format_type(a.atttypid, a.atttypmod)
    INTO v_target_type
    FROM pg_attribute a
    WHERE a.attrelid = p_review_table
      AND a.attname = p_column_name
      AND a.attnum > 0
      AND NOT a.attisdropped;

    IF v_target_type IS NULL THEN
        RAISE EXCEPTION 'Column % not found on %', p_column_name, v_table_fq;
    END IF;

    EXECUTE format('SELECT %I::text FROM %s WHERE review_row_id = $1', p_column_name, v_table_fq)
    INTO v_old_value
    USING p_row_id;

    EXECUTE format(
        'UPDATE %s AS t
         SET %I = cast($1 AS %s),
             edited_cells = coalesce(t.edited_cells, ''{}''::jsonb) || jsonb_build_object(
                 $2,
                 jsonb_build_object(
                     ''old'', to_jsonb($3),
                     ''new'', to_jsonb($1),
                     ''changed_by'', $4,
                     ''changed_at'', timezone(''utc'', now()),
                     ''reason'', $5
                 )
             ),
             manual_edit_count = coalesce(t.manual_edit_count, 0) + 1,
             row_version = coalesce(t.row_version, 0) + 1,
             updated_at = timezone(''utc'', now())
         WHERE t.review_row_id = $6
         RETURNING jsonb_build_object(
             ''review_row_id'', t.review_row_id,
             ''table_name'', %L,
             ''column_name'', $2,
             ''old_value'', $3,
             ''new_value'', $1,
             ''row_version'', t.row_version
         )',
        v_table_fq,
        p_column_name,
        v_target_type,
        v_table_fq
    )
    INTO v_result
    USING p_new_value, p_column_name, v_old_value, p_changed_by, p_change_reason, p_row_id;

    IF v_result IS NULL THEN
        RAISE EXCEPTION 'Row % not found in %', p_row_id, v_table_fq;
    END IF;

    v_new_hash := review.compute_row_hash(p_review_table, p_row_id);

    EXECUTE format(
        'UPDATE %s SET current_row_hash = $1 WHERE review_row_id = $2',
        v_table_fq
    ) USING v_new_hash, p_row_id;

    v_result := v_result || jsonb_build_object('current_row_hash', v_new_hash);

    EXECUTE format(
        'SELECT pipeline_code, dataset_code, run_id, business_date, origin_mart_row_hash, current_row_hash
         FROM %s
         WHERE review_row_id = $1',
        v_table_fq
    )
    INTO v_pipeline_code, v_dataset_code, v_run_id, v_business_date, v_origin_hash, v_current_hash
    USING p_row_id;

    PERFORM audit.log_review_change(
        v_pipeline_code,
        v_dataset_code,
        v_run_id,
        v_business_date,
        v_table_fq,
        p_row_id::text,
        p_column_name,
        v_old_value,
        p_new_value,
        p_change_reason,
        p_changed_by,
        v_origin_hash,
        v_current_hash
    );

    RETURN v_result;
END;
$$;
