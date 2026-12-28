from collections.abc import Iterator

from dagflow_dagster.asset_helpers import (
    DBT_PROJECT,
    _maybe_generate_context,
    business_date,
    export_rows_check,
    pipeline_run_id,
    review_issue_scan_check,
    review_rows_check,
    rows_loaded_check,
    stream_dbt_build,
)
from dagflow_dagster.dbt_topology import asset_description, asset_metadata
from dagflow_dagster.resources import ControlPlaneResource
from dagflow_dagster.workflow_config import dataset_codes_for_pipeline
from dagster import (
    AssetCheckSpec,
    AssetExecutionContext,
    AssetKey,
    AssetOut,
    MaterializeResult,
    Output,
    asset,
    multi_asset,
)
from dagster_dbt import DbtCliResource, dbt_assets

from dagflow_security_shareholder.topology import (
    DAGFLOW_DBT_TRANSLATOR,
    PIPELINE_CODE,
    dbt_asset_key,
    manual_asset_key,
    manual_asset_narrative,
)

# ── Manual asset keys ──────────────────────────────────────────────────────────
CAPTURE_SOURCES_ASSET_KEY = manual_asset_key("source_capture")
LOAD_TO_RAW_ASSET_KEY = manual_asset_key("contract_load")
REVIEW_SNAPSHOT_ASSET_KEY = manual_asset_key("review_snapshot")
CSV_EXPORT_ASSET_KEY = manual_asset_key("csv_export")


# ── Step 1: Capture Sources ────────────────────────────────────────────────────


@asset(
    key=CAPTURE_SOURCES_ASSET_KEY,
    group_name="source_capture",
    kinds={"python", "csv", "filesystem", "edgar"},
    description=asset_description(
        manual_asset_narrative("source_capture"),
        layer="source_capture",
        tool="python",
        database="filesystem",
    ),
    metadata=asset_metadata(
        manual_asset_narrative("source_capture"),
        pipeline_code=PIPELINE_CODE,
        layer="source_capture",
        tool="python",
        database="filesystem",
    ),
    check_specs=[AssetCheckSpec("rows_loaded", asset=CAPTURE_SOURCES_ASSET_KEY)],
)
def capture_sources(
    context: AssetExecutionContext, control_plane: ControlPlaneResource
) -> MaterializeResult:
    bdate = business_date(context, control_plane)
    run_id = pipeline_run_id(context, PIPELINE_CODE)
    control_plane.ensure_pipeline_run(
        pipeline_code=PIPELINE_CODE,
        dataset_code="security_master",
        run_id=run_id,
        business_date=bdate,
        orchestrator_run_id=context.run_id,
    )
    total_rows = 0

    step_name_map = {
        "sec_company_tickers": "sec_company_tickers_capture",
        "sec_company_facts": "sec_company_facts_capture",
        "holdings_13f": "holdings_13f_capture",
        "holdings_13f_filers": "holdings_13f_filers_capture",
    }
    dataset_map = {
        "sec_company_tickers": "security_master",
        "sec_company_facts": "security_master",
        "holdings_13f": "shareholder_holdings",
        "holdings_13f_filers": "shareholder_holdings",
    }

    for source_name in (
        "sec_company_tickers",
        "sec_company_facts",
        "holdings_13f",
        "holdings_13f_filers",
    ):
        sname = step_name_map[source_name]
        dcode = dataset_map[source_name]
        control_plane.start_pipeline_step(
            pipeline_code=PIPELINE_CODE,
            dataset_code=dcode,
            run_id=run_id,
            business_date=bdate,
            step_key=sname,
            metadata={"source_name": source_name},
        )
        record = control_plane.capture_source_file(source_name, bdate)
        row_count = int(record.get("row_count", 0))
        total_rows += row_count
        record_meta = record.get("metadata") or {}
        step_metadata = {
            "source_name": source_name,
            "source_file_id": str(record.get("source_file_id", "")),
            "storage_path": str(record.get("storage_path", "")),
            "object_key": str(record.get("object_key", "")),
            "row_count": row_count,
            "file_size_bytes": record.get("file_size_bytes"),
            "content_checksum": record.get("content_checksum"),
            "source_format": record.get("source_format"),
            "captured_at": str(record.get("captured_at", "")),
            "derived_from": record_meta.get("derived_from_source_name"),
        }
        control_plane.complete_pipeline_step(run_id=run_id, step_key=sname, metadata=step_metadata)
        control_plane.record_asset_metric(
            run_id=run_id,
            pipeline_code=PIPELINE_CODE,
            dataset_code=dcode,
            asset_group="source_capture",
            asset_name=sname,
            metric_name="rows_captured",
            row_count=row_count,
            metadata={"source_name": source_name},
        )
        context.log.info("Captured %s: %d rows", source_name, row_count)

    _maybe_generate_context(
        control_plane,
        run_id,
        PIPELINE_CODE,
        "holdings_13f_filers_capture",
        step_label="Capture Sources",
        step_narrative_purpose=(
            "Fetched four source files from SEC EDGAR: sec_company_tickers (CIK-to-ticker "
            "mappings with institutional holder counts), sec_company_facts (XBRL "
            "shares_outstanding per CIK — derived from tickers), holdings_13f (individual "
            "filer-security positions from recent 13-F quarterly filings), "
            "holdings_13f_filers (unique filer roster — derived from holdings). Ticker "
            "resolution uses edgartools, then OpenFIGI and Finnhub fallbacks for "
            "CUSIP-to-ticker mapping. Each file is stored as immutable CSV + Parquet "
            "with SHA-256 checksum."
        ),
        step_narrative_significance=(
            "These four files anchor the entire pipeline run. sec_company_facts is derived "
            "from sec_company_tickers (only the XBRL fact 'shares_outstanding' is extracted). "
            "holdings_13f_filers is derived from holdings_13f (one row per unique filer "
            "with most recent report period). Row counts and checksums are the primary "
            "data quality signals."
        ),
        step_metadata={"sources_captured": 4, "total_rows": total_rows},
        business_context_parts=[f"Captured 4 source files with a combined {total_rows} rows."],
    )

    return MaterializeResult(
        metadata={"sources_captured": 4, "total_rows": total_rows},
        check_results=[rows_loaded_check(total_rows)],
    )


# ── Step 2: Load to Raw ────────────────────────────────────────────────────────

RAW_TICKERS_KEY = AssetKey(["security_shareholder__raw_tickers"])
RAW_FACTS_KEY = AssetKey(["security_shareholder__raw_facts"])
RAW_HOLDINGS_KEY = AssetKey(["security_shareholder__raw_holdings"])
RAW_FILERS_KEY = AssetKey(["security_shareholder__raw_filers"])


_LOAD_KINDS = {"dagster/kind/python": "", "dagster/kind/postgres": ""}


@multi_asset(
    outs={
        "raw_tickers": AssetOut(
            key=RAW_TICKERS_KEY, group_name="contract_load", is_required=False, tags=_LOAD_KINDS
        ),
        "raw_facts": AssetOut(
            key=RAW_FACTS_KEY, group_name="contract_load", is_required=False, tags=_LOAD_KINDS
        ),
        "raw_holdings": AssetOut(
            key=RAW_HOLDINGS_KEY, group_name="contract_load", is_required=False, tags=_LOAD_KINDS
        ),
        "raw_filers": AssetOut(
            key=RAW_FILERS_KEY, group_name="contract_load", is_required=False, tags=_LOAD_KINDS
        ),
    },
    deps=[CAPTURE_SOURCES_ASSET_KEY],
    name="load_to_raw",
)
def load_to_raw(context: AssetExecutionContext, control_plane: ControlPlaneResource):
    bdate = business_date(context, control_plane)
    run_id = pipeline_run_id(context, PIPELINE_CODE)
    step_key = "load_to_raw"

    control_plane.ensure_pipeline_run(
        pipeline_code=PIPELINE_CODE,
        dataset_code=PIPELINE_CODE,
        run_id=run_id,
        business_date=bdate,
        orchestrator_run_id=context.run_id,
    )
    control_plane.start_pipeline_step(
        pipeline_code=PIPELINE_CODE,
        dataset_code=PIPELINE_CODE,
        run_id=run_id,
        business_date=bdate,
        step_key=step_key,
        metadata={"stage": "load_to_raw"},
        mark_run_running=True,
    )

    total_rows = 0
    for source_name, output_name in [
        ("sec_company_tickers", "raw_tickers"),
        ("sec_company_facts", "raw_facts"),
        ("holdings_13f", "raw_holdings"),
        ("holdings_13f_filers", "raw_filers"),
    ]:
        rows = control_plane.load_source(source_name, run_id, bdate)
        total_rows += rows
        context.log.info("Loaded %d rows into %s", rows, source_name)
        yield Output(value=None, output_name=output_name, metadata={"rows": rows})

    control_plane.complete_pipeline_step(
        run_id=run_id,
        step_key=step_key,
        metadata={
            "total_rows_loaded": total_rows,
        },
    )
    _maybe_generate_context(
        control_plane,
        run_id,
        PIPELINE_CODE,
        step_key,
        step_label="Load Raw",
        step_narrative_purpose=(
            "Bulk-inserted all four captured CSV files into typed Postgres raw tables: "
            "raw.sec_company_tickers, raw.sec_company_facts, raw.holdings_13f, "
            "raw.holdings_13f_filers. Each row is tagged with run_id and business_date. "
            "The connector's load_source() owns the INSERT SQL and handles JSONB "
            "wrapping of source_payload fields."
        ),
        step_narrative_significance=(
            "Creates the replayable warehouse boundary. No external API calls happen "
            "after this point — all downstream dbt transformations read from these "
            "raw tables. The source_payload JSONB in raw.sec_company_tickers contains "
            "holder_count_recent_window, reported_shares_recent_window, and "
            "top_holder_shares_recent_window used by the securities dbt model."
        ),
        step_metadata={"total_rows_loaded": total_rows},
    )
    control_plane.record_asset_metric(
        run_id=run_id,
        pipeline_code=PIPELINE_CODE,
        dataset_code=PIPELINE_CODE,
        asset_group="contract_load",
        asset_name="load_to_raw",
        metric_name="rows_loaded",
        row_count=total_rows,
    )


# ── Step 3: Transform (dbt) — non-export models ────────────────────────────────


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    project=DBT_PROJECT,
    name="security_shareholder_transform_assets",
    select="tag:security_shareholder",
    exclude="tag:exports",
    dagster_dbt_translator=DAGFLOW_DBT_TRANSLATOR,
)
def transform_assets(
    context: AssetExecutionContext,
    dbt: DbtCliResource,
    control_plane: ControlPlaneResource,
) -> Iterator:
    yield from stream_dbt_build(
        context, dbt, control_plane, PIPELINE_CODE, "security_master", "dbt_build"
    )


# ── Step 4: Publish Review ─────────────────────────────────────────────────────


@asset(
    key=REVIEW_SNAPSHOT_ASSET_KEY,
    deps=[
        dbt_asset_key(PIPELINE_CODE, "securities"),
        dbt_asset_key(PIPELINE_CODE, "holdings"),
    ],
    group_name="review",
    kinds={"python", "postgres"},
    description=asset_description(
        manual_asset_narrative("review_snapshot"),
        layer="review",
        tool="python",
        database="postgres",
        relation="review.security_master_daily / review.shareholder_holdings_daily",
    ),
    metadata=asset_metadata(
        manual_asset_narrative("review_snapshot"),
        pipeline_code=PIPELINE_CODE,
        layer="review",
        tool="python",
        database="postgres",
        relation="review.security_master_daily / review.shareholder_holdings_daily",
    ),
    check_specs=[
        AssetCheckSpec("review_rows_published", asset=REVIEW_SNAPSHOT_ASSET_KEY),
        AssetCheckSpec("review_data_issues_scanned", asset=REVIEW_SNAPSHOT_ASSET_KEY),
    ],
)
def review_snapshot(
    context: AssetExecutionContext, control_plane: ControlPlaneResource
) -> MaterializeResult:
    pipeline_code = PIPELINE_CODE
    run_id = pipeline_run_id(context, pipeline_code)
    bdate = business_date(context, control_plane)
    all_datasets = dataset_codes_for_pipeline(pipeline_code)

    control_plane.ensure_pipeline_run(
        pipeline_code=pipeline_code,
        dataset_code="security_master",
        run_id=run_id,
        business_date=bdate,
        orchestrator_run_id=context.run_id,
    )

    for dataset_code in all_datasets:
        sname = f"{pipeline_code}_{dataset_code}_review"
        control_plane.start_pipeline_step(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=bdate,
            step_key=sname,
            metadata={"stage": "publish_review_snapshot"},
        )
        payload = control_plane.publish_review_snapshot(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=bdate,
            actor="dagster",
            notes="Review snapshot published by pipeline",
        )
        row_count = control_plane.review_row_count(dataset_code, run_id)
        control_plane.complete_pipeline_step(
            run_id=run_id,
            step_key=sname,
            metadata={
                **payload,
                "review_row_count": row_count,
            },
        )
        control_plane.record_asset_metric(
            run_id=run_id,
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            asset_group="review",
            asset_name=sname,
            metric_name="rows_published",
            row_count=row_count,
        )
        context.log.info("Published %s review: %d rows", dataset_code, row_count)

    total_issues = 0
    for dataset_code in all_datasets:
        issue_payload = control_plane.scan_review_data_issues(
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=bdate,
            actor="dagster",
        )
        dataset_issue_count = int(issue_payload.get("issue_count", 0))
        total_issues += dataset_issue_count
        control_plane.record_asset_metric(
            run_id=run_id,
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            asset_group="review",
            asset_name=f"{pipeline_code}_{dataset_code}_issues",
            metric_name="issues_detected",
            row_count=dataset_issue_count,
        )
        context.log.info("Scanned %s issues: %s", dataset_code, dataset_issue_count)

    total_rows = sum(control_plane.review_row_count(dc, run_id) for dc in all_datasets)
    control_plane.relink_current_holdings_security_reviews(bdate)

    wh_result = control_plane.ingest_marts_to_warehouse(
        pipeline_code=pipeline_code,
        business_date=bdate,
        run_id=run_id,
    )
    if wh_result.get("securities") or wh_result.get("holdings"):
        context.log.info("Warehouse ingest: %s", wh_result)

    control_plane.complete_pipeline_run(
        run_id=run_id, status="pending_review", metadata={}, pipeline_code=pipeline_code
    )

    _last_review_step = f"{pipeline_code}_shareholder_holdings_review"
    _maybe_generate_context(
        control_plane,
        run_id,
        pipeline_code,
        _last_review_step,
        step_label="Review Snapshot",
        step_narrative_purpose=(
            "Published securities and holdings mart rows into review workbench tables "
            "and ran the full data quality issue scan. Security checks: missing_ticker, "
            "missing_issuer_name, invalid_shares_outstanding (<=0), "
            "holdings_exceed_outstanding (total institutional > outstanding — typically "
            "multi-class share problem in SEC XBRL), shares_outstanding_anomaly (>15%% "
            "change vs prior). Holding checks: missing_security_identifier, "
            "missing_filer_name, invalid_shares_held (<=0), invalid_market_value (<0)."
        ),
        step_narrative_significance=(
            "Every flagged issue requires analyst review and potential cell-level "
            "correction before export. The holdings_exceed_outstanding check is the most "
            "business-critical — it often indicates SEC XBRL reports the wrong share "
            "class. Pipeline transitions to pending_review status after this step."
        ),
        step_metadata={"review_row_count": total_rows, "issue_count": total_issues},
        business_context_parts=[
            f"Total issues detected across all datasets: {total_issues}.",
            f"Datasets reviewed: {', '.join(all_datasets)}.",
        ],
    )

    # A run that is reset before it is exported has still ingested versions into
    # the warehouse, which carry its identifier: the warehouse keeps the run and
    # the steps of the load from here on, whatever becomes of it.
    run_audit = control_plane.record_run_in_warehouse(
        pipeline_code=pipeline_code,
        universe_code=context.run.tags.get("dagflow_universe_code", "default"),
        business_date=bdate,
        run_id=run_id,
    )
    if run_audit.get("pipeline_runs"):
        context.log.info("Warehouse run audit: %s", run_audit)

    return MaterializeResult(
        metadata={"review_row_count": total_rows, "issue_count": total_issues},
        check_results=[
            review_rows_check(total_rows),
            review_issue_scan_check(total_issues),
        ],
    )


# ── Step 5: Export (dbt) — export-tagged models ────────────────────────────────


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    project=DBT_PROJECT,
    name="security_shareholder_export_assets",
    select="tag:security_shareholder,tag:exports",
    dagster_dbt_translator=DAGFLOW_DBT_TRANSLATOR,
)
def export_assets(
    context: AssetExecutionContext,
    dbt: DbtCliResource,
    control_plane: ControlPlaneResource,
) -> Iterator:
    yield from stream_dbt_build(
        context, dbt, control_plane, PIPELINE_CODE, "security_master", "dbt_export_build"
    )


# ── Step 6: Write Export CSVs ──────────────────────────────────────────────────


@asset(
    key=CSV_EXPORT_ASSET_KEY,
    deps=[
        dbt_asset_key(PIPELINE_CODE, "securities_export"),
        dbt_asset_key(PIPELINE_CODE, "holdings_export"),
    ],
    group_name="validated_export",
    kinds={"python", "csv", "filesystem"},
    description=asset_description(
        manual_asset_narrative("csv_export"),
        layer="validated_export",
        tool="python",
        database="filesystem",
    ),
    metadata=asset_metadata(
        manual_asset_narrative("csv_export"),
        pipeline_code=PIPELINE_CODE,
        layer="validated_export",
        tool="python",
        database="filesystem",
    ),
    check_specs=[AssetCheckSpec("csv_written", asset=CSV_EXPORT_ASSET_KEY)],
)
def csv_export(
    context: AssetExecutionContext, control_plane: ControlPlaneResource
) -> MaterializeResult:
    run_id = pipeline_run_id(context, PIPELINE_CODE)
    bdate = business_date(context, control_plane)
    step_key = "security_shareholder__csv_export"

    control_plane.ensure_pipeline_run(
        pipeline_code=PIPELINE_CODE,
        dataset_code=PIPELINE_CODE,
        run_id=run_id,
        business_date=bdate,
        orchestrator_run_id=context.run_id,
    )
    control_plane.start_pipeline_step(
        pipeline_code=PIPELINE_CODE,
        dataset_code=PIPELINE_CODE,
        run_id=run_id,
        business_date=bdate,
        step_key=step_key,
        metadata={"stage": "unified_export"},
        mark_run_running=False,
    )

    bundle = control_plane.write_unified_export_bundle(
        pipeline_code=PIPELINE_CODE,
        run_id=run_id,
        business_date=bdate,
    )
    context.log.info(
        "Exported unified bundle: %d holdings, %d securities, %d superseded, %d issues",
        bundle["holdings_enriched_rows"],
        bundle["securities_rows"],
        bundle["superseded_rows"],
        bundle["data_issues_rows"],
    )

    control_plane.complete_pipeline_step(run_id=run_id, step_key=step_key, metadata=bundle)
    _maybe_generate_context(
        control_plane,
        run_id,
        PIPELINE_CODE,
        step_key,
        step_label="Write Parquet Bundle",
        step_narrative_purpose=(
            "Wrote the unified Parquet export bundle: holdings_enriched (denormalized "
            "holdings joined with security columns), securities (standalone reference), "
            "data_issues (original/corrected pairs for each issue correction), superseded "
            "(original/superseded pairs for non-issue manual edits), workflow_events, "
            "run_metadata, pipeline_steps, pipeline_context (AI narratives), and "
            "manifest.json with checksums and row counts per artifact."
        ),
        step_narrative_significance=(
            "Terminal step of the pipeline. Only rows with approval_state 'approved' or "
            "'exported' are included in the data files. Override values are baked into "
            "the effective columns — the raw vs override distinction is preserved only "
            "in data_issues and superseded audit files. Pipeline transitions to "
            "'exported' status."
        ),
        step_metadata={
            "holdings_enriched_rows": bundle.get("holdings_enriched_rows"),
            "securities_rows": bundle.get("securities_rows"),
            "superseded_rows": bundle.get("superseded_rows"),
            "data_issues_rows": bundle.get("data_issues_rows"),
            "export_row_count": bundle.get("export_row_count"),
        },
        business_context_parts=[
            f"Holdings exported: {bundle.get('holdings_enriched_rows', 0)}, "
            f"Securities: {bundle.get('securities_rows', 0)}, "
            f"Superseded edits: {bundle.get('superseded_rows', 0)}, "
            f"Data issues: {bundle.get('data_issues_rows', 0)}.",
        ],
    )
    control_plane.record_asset_metric(
        run_id=run_id,
        pipeline_code=PIPELINE_CODE,
        dataset_code=PIPELINE_CODE,
        asset_group="validated_export",
        asset_name=step_key,
        metric_name="rows_exported",
        row_count=int(bundle.get("export_row_count", 0)),
        metadata={
            "holdings_enriched_rows": bundle.get("holdings_enriched_rows"),
            "securities_rows": bundle.get("securities_rows"),
            "superseded_rows": bundle.get("superseded_rows"),
            "data_issues_rows": bundle.get("data_issues_rows"),
        },
    )

    for dataset_code in ("security_master", "shareholder_holdings"):
        control_plane.finalize_export(
            pipeline_code=PIPELINE_CODE,
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=bdate,
        )

    universe_code = context.run.tags.get("dagflow_universe_code", "default")
    wb_result = control_plane.writeback_review_to_warehouse(
        pipeline_code=PIPELINE_CODE,
        universe_code=universe_code,
        business_date=bdate,
        run_id=run_id,
    )
    if wb_result.get("securities") or wb_result.get("holdings"):
        context.log.info("Warehouse writeback: %s", wb_result)

    total_rows = int(bundle.get("export_row_count", 0))
    control_plane.complete_pipeline_run(
        run_id=run_id,
        status="exported",
        metadata={"total_export_rows": total_rows},
        pipeline_code=PIPELINE_CODE,
    )
    # After the run is marked as exported: the registry keeps the state of the
    # run and of its steps as they are at the end.
    control_plane.record_unified_export_bundle(
        pipeline_code=PIPELINE_CODE,
        run_id=run_id,
        business_date=bdate,
        bundle=bundle,
        universe_code=universe_code,
    )
    run_audit = control_plane.record_run_in_warehouse(
        pipeline_code=PIPELINE_CODE,
        universe_code=universe_code,
        business_date=bdate,
        run_id=run_id,
    )
    if run_audit.get("pipeline_runs"):
        context.log.info("Warehouse run audit: %s", run_audit)

    return MaterializeResult(
        metadata=bundle,
        check_results=[export_rows_check(total_rows, f"security_shareholder_{bdate.isoformat()}")],
    )
