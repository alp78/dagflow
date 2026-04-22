-- Store the parent security_review_row_id in audit.change_log when deleting
-- holding rows, so the UI can detect "has deleted children" on security rows.

CREATE OR REPLACE FUNCTION review.delete_holding_rows(
    p_row_ids    bigint[],
    p_changed_by text DEFAULT 'reviewer'
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    v_row     RECORD;
    v_deleted bigint[] := '{}';
BEGIN
    FOR v_row IN
        SELECT review_row_id, pipeline_code, dataset_code, run_id,
               business_date, filer_name, shares_held_raw,
               security_review_row_id
        FROM review.shareholder_holdings_daily
        WHERE review_row_id = ANY(p_row_ids)
    LOOP
        PERFORM audit.log_review_change(
            v_row.pipeline_code,
            'shareholder_holdings',
            v_row.run_id,
            v_row.business_date,
            'review.shareholder_holdings_daily',
            v_row.review_row_id::text,
            '__row_deleted__',
            v_row.filer_name || ':' || coalesce(v_row.shares_held_raw::text, 'null'),
            v_row.security_review_row_id::text,
            'Manual row deleted by reviewer',
            p_changed_by,
            '',
            ''
        );

        DELETE FROM review.shareholder_holdings_daily
        WHERE review_row_id = v_row.review_row_id;

        v_deleted := v_deleted || v_row.review_row_id;
    END LOOP;

    UPDATE audit.review_data_issues
    SET issue_status = 'superseded'
    WHERE dataset_code = 'shareholder_holdings'
      AND review_row_id = ANY(p_row_ids)
      AND issue_status IN ('pending_correction', 'original');

    RETURN jsonb_build_object(
        'deleted_row_ids', v_deleted,
        'deleted_count',   array_length(v_deleted, 1)
    );
END;
$$;
