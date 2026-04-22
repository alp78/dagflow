-- Move recalc calls into add_holding_row and delete_holding_rows so that
-- the mutation and its derived-field recomputation happen in a single transaction.
-- Previously, the Python layer called recalc_* as a separate DB round-trip after
-- the mutation committed — a partial failure left derived fields stale.

-- ── 1. add_holding_row now calls recalc_holding_review_fields ───────────────

CREATE OR REPLACE FUNCTION review.add_holding_row(
    p_security_review_row_id bigint,
    p_filer_name              text,
    p_shares_held_raw         numeric,
    p_market_value_raw        numeric DEFAULT NULL,
    p_changed_by              text DEFAULT 'reviewer'
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    v_security    RECORD;
    v_new_row_id  bigint;
    v_result      jsonb;
    v_filer_cik   text;
BEGIN
    PERFORM set_config('dagflow.allow_unlogged_update', 'true', true);

    SELECT pipeline_code, dataset_code, run_id, business_date,
           ticker, issuer_name
    INTO v_security
    FROM review.security_master_daily
    WHERE review_row_id = p_security_review_row_id;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Security review row % not found', p_security_review_row_id;
    END IF;

    SELECT filer_cik INTO v_filer_cik
    FROM review.shareholder_holdings_daily
    WHERE run_id = v_security.run_id
      AND lower(filer_name) = lower(p_filer_name)
    LIMIT 1;

    IF v_filer_cik IS NULL THEN
        v_filer_cik := 'manual:' || lower(regexp_replace(p_filer_name, '[^a-zA-Z0-9]', '_', 'g'));
    END IF;

    INSERT INTO review.shareholder_holdings_daily (
        pipeline_code, dataset_code, run_id, business_date,
        origin_mart_row_hash, current_row_hash,
        accession_number, filer_cik, filer_name, security_identifier,
        security_name, security_review_row_id,
        shares_held_raw, reviewed_market_value_raw,
        source_confidence_raw,
        approval_state, edited_cells
    )
    VALUES (
        v_security.pipeline_code,
        'shareholder_holdings',
        v_security.run_id,
        v_security.business_date,
        '',
        gen_random_uuid()::text,
        'manual:' || gen_random_uuid()::text,
        v_filer_cik,
        p_filer_name,
        coalesce(v_security.ticker, ''),
        coalesce(v_security.issuer_name, ''),
        p_security_review_row_id,
        p_shares_held_raw,
        p_market_value_raw,
        1.0,
        'in_review',
        jsonb_build_object('__created__', jsonb_build_object('changed_by', p_changed_by, 'changed_at', timezone('utc', now())::text))
    )
    RETURNING review_row_id INTO v_new_row_id;

    PERFORM audit.log_review_change(
        v_security.pipeline_code,
        'shareholder_holdings',
        v_security.run_id,
        v_security.business_date,
        'review.shareholder_holdings_daily',
        v_new_row_id::text,
        '__row_created__',
        NULL,
        p_filer_name || ':' || p_shares_held_raw::text || ':' || coalesce(p_market_value_raw::text, 'null'),
        'Manual row added by reviewer',
        p_changed_by,
        '',
        ''
    );

    PERFORM calc.recalc_holding_review_fields(v_new_row_id, p_changed_by);

    SELECT row_to_json(h)::jsonb INTO v_result
    FROM review.shareholder_holdings_daily h
    WHERE h.review_row_id = v_new_row_id;

    RETURN jsonb_build_object('row_id', v_new_row_id, 'row', v_result);
END;
$$;


-- ── 2. delete_holding_rows now calls recalc_security_review_fields ──────────

CREATE OR REPLACE FUNCTION review.delete_holding_rows(
    p_row_ids    bigint[],
    p_changed_by text DEFAULT 'reviewer'
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    v_row              RECORD;
    v_deleted          bigint[] := '{}';
    v_parent_ids       bigint[] := '{}';
    v_parent_id        bigint;
BEGIN
    PERFORM set_config('dagflow.allow_unlogged_update', 'true', true);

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

        IF v_row.security_review_row_id IS NOT NULL
           AND NOT (v_row.security_review_row_id = ANY(v_parent_ids)) THEN
            v_parent_ids := v_parent_ids || v_row.security_review_row_id;
        END IF;
    END LOOP;

    UPDATE audit.review_data_issues
    SET issue_status = 'superseded'
    WHERE dataset_code = 'shareholder_holdings'
      AND review_row_id = ANY(p_row_ids)
      AND issue_status IN ('pending_correction', 'original');

    FOREACH v_parent_id IN ARRAY v_parent_ids LOOP
        PERFORM calc.recalc_security_review_fields(v_parent_id, p_changed_by);
    END LOOP;

    RETURN jsonb_build_object(
        'deleted_row_ids', v_deleted,
        'deleted_count',   array_length(v_deleted, 1)
    );
END;
$$;
