from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from uuid import UUID, uuid4

from dagster import AssetCheckResult, AssetCheckSeverity, AssetExecutionContext, MaterializeResult
from dagster_dbt import DbtCliResource

from dagflow_dagster.dbt_topology import get_dbt_project
from dagflow_dagster.execution import export_step_key
from dagflow_dagster.resources import ControlPlaneResource
from dagflow_dagster.workflow_config import ai_context_config

DBT_PROJECT = get_dbt_project()


def _maybe_generate_context(
    control_plane: ControlPlaneResource,
    run_id: UUID,
    pipeline_code: str,
    step_key: str,
    step_label: str,
    step_narrative_purpose: str,
    step_narrative_significance: str,
    step_metadata: dict,
    business_context_parts: list[str] | None = None,
) -> None:
    cfg = ai_context_config(pipeline_code)
    if not cfg:
        return
    from dagflow_dagster.workflow_config import get_workflow
    _wf = get_workflow(pipeline_code)
    control_plane.generate_ai_context(
        run_id=run_id,
        pipeline_code=pipeline_code,
        step_key=step_key,
        step_label=step_label,
        step_narrative_purpose=step_narrative_purpose,
        step_narrative_significance=step_narrative_significance,
        step_metadata=step_metadata,
        business_context_parts=business_context_parts or [],
        model=cfg.get("model", "claude-sonnet-4-6"),
        business_description=_wf.get("business_description", ""),
    )


def orchestrator_run_id(context: AssetExecutionContext) -> UUID:
    return UUID(context.run_id)


def pipeline_run_id(context: AssetExecutionContext, pipeline_code: str) -> UUID:
    tagged_run_id = context.run_tags.get("dagflow_run_id")
    tagged_pipeline_code = context.run_tags.get("dagflow_pipeline_code")
    if tagged_run_id and tagged_pipeline_code == pipeline_code:
        return UUID(tagged_run_id)
    return orchestrator_run_id(context)


def business_date(
    context: AssetExecutionContext, control_plane: ControlPlaneResource
) -> date:
    for tag_name in ("dagflow_business_date", "validated_business_date", "business_date"):
        tag_value = context.run_tags.get(tag_name)
        if tag_value:
            return date.fromisoformat(tag_value)
    return control_plane.current_business_date()


def rows_loaded_check(row_count: int) -> AssetCheckResult:
    return AssetCheckResult(
        check_name="rows_loaded",
        passed=row_count > 0,
        metadata={"row_count": row_count},
        description="Verifies that the ingestion asset loaded at least one row.",
    )


def review_rows_check(row_count: int) -> AssetCheckResult:
    return AssetCheckResult(
        check_name="review_rows_published",
        passed=row_count > 0,
        metadata={"review_row_count": row_count},
        description="Verifies that the review snapshot published rows for analysts.",
    )


def review_issue_scan_check(issue_count: int) -> AssetCheckResult:
    return AssetCheckResult(
        check_name="review_data_issues_scanned",
        passed=issue_count == 0,
        severity=AssetCheckSeverity.WARN,
        metadata={"issue_count": issue_count},
        description=(
            "Scans the published review snapshot for non-blocking bad-data rows and "
            "logs them into audit.review_data_issues."
        ),
    )


def export_rows_check(row_count: int, file_path: str) -> AssetCheckResult:
    return AssetCheckResult(
        check_name="csv_written",
        passed=row_count > 0,
        metadata={"export_row_count": row_count, "file_path": file_path},
        description="Verifies that the validated review run was written to a CSV export.",
    )


def dbt_vars(
    context: AssetExecutionContext,
    control_plane: ControlPlaneResource,
    pipeline_code: str,
) -> dict[str, str]:
    bdate = business_date(context, control_plane)
    payload: dict[str, str] = {
        "dagflow_run_id": str(pipeline_run_id(context, pipeline_code)),
        "dagflow_pipeline_code": pipeline_code,
        "dagflow_dataset_code": pipeline_code,
        "dagflow_business_date": bdate.isoformat(),
    }
    return payload


def dbt_target_path(context: AssetExecutionContext) -> Path:
    unique_id = uuid4().hex[:7]
    return Path(DBT_PROJECT.target_path).joinpath(
        f"{context.op_execution_context.op.name}-{context.run.run_id[:7]}-{unique_id}"
    )


def stream_dbt_build(
    context: AssetExecutionContext,
    dbt: DbtCliResource,
    control_plane: ControlPlaneResource,
    pipeline_code: str,
    dataset_code: str,
    stage: str,
) -> Iterator:
    bdate = business_date(context, control_plane)
    run_id = pipeline_run_id(context, pipeline_code)
    step_name = (
        f"{pipeline_code}_transform_assets"
        if stage == "dbt_build"
        else f"{pipeline_code}_export_assets"
    )
    command = ["build", "--vars", json.dumps(dbt_vars(context, control_plane, pipeline_code))]
    control_plane.start_pipeline_step(
        pipeline_code=pipeline_code,
        dataset_code=dataset_code,
        run_id=run_id,
        business_date=bdate,
        step_key=step_name,
        metadata={"stage": stage, "dbt_command": command},
    )
    target = dbt_target_path(context)
    try:
        yield from dbt.cli(command, context=context, target_path=target).stream()
    except Exception as error:
        control_plane.capture_failure(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            step_name=step_name,
            stage=stage,
            business_date=bdate,
            error=error,
            diagnostic_metadata={"dbt_command": command},
        )
        raise
    dbt_row_counts = control_plane.count_dbt_output_rows(stage)
    control_plane.complete_pipeline_step(
        run_id=run_id,
        step_key=step_name,
        metadata={"stage": stage, "dbt_command": command, "row_counts": dbt_row_counts},
    )
    _is_transform = stage == "dbt_build"
    _biz_parts: list[str] = []
    if ai_context_config(pipeline_code):
        from dagflow_dagster.ai_context import read_dbt_model_sql
        from dagflow_dagster.workflow_config import get_workflow
        _wf = get_workflow(pipeline_code)
        _all_model_names = [
            m for ds in _wf.get("datasets", [])
            for m in ds.get("dbt_model_names", [])
        ]
        _models = (
            [m for m in _all_model_names if not m.endswith("_export")]
            if _is_transform
            else [m for m in _all_model_names if m.endswith("_export")]
        ) or (["securities", "holdings"] if _is_transform else ["securities_export", "holdings_export"])
        _sql = read_dbt_model_sql(_wf.get("path", ""), _models)
        _biz_parts = [f"### {n}.sql\n```sql\n{s}\n```" for n, s in _sql.items()]
    _maybe_generate_context(
        control_plane, run_id, pipeline_code, step_name,
        step_label="dbt Transform" if _is_transform else "dbt Export",
        step_narrative_purpose=(
            "Ran dbt build to materialize mart tables from raw contract tables. "
            "securities.sql: joins sec_company_tickers + sec_company_facts (XBRL "
            "shares_outstanding only) by CIK; derives free_float_pct = 1 - "
            "(institutional_shares / outstanding), investability_factor = 1 - "
            "(top_holder / total_institutional), both clamped [0,1]; computes "
            "free_float_shares, investable_shares, review_materiality_score "
            "(investable_shares / 1M). holdings.sql: deduplicates filers by "
            "(run_id, filer_cik) keeping most recent report_period; joins to "
            "securities by ticker; derives holding_pct_of_outstanding, "
            "derived_price_per_share, portfolio_weight."
            if _is_transform else
            "Ran dbt build to materialize export tables from approved review rows. "
            "securities_export.sql: filters to approval_state IN ('approved','exported'); "
            "keeps only ticker, issuer_name, investable_shares, review_materiality_score; "
            "drops cik, exchange, shares_outstanding, free_float_pct, investability_factor. "
            "holdings_export.sql: same approval filter; keeps filer_name, security_name, "
            "shares_held, holding_pct_of_outstanding; drops market_value, "
            "derived_price_per_share, portfolio_weight."
        ),
        step_narrative_significance=(
            "All float/investability formulas are heuristics based on 13-F institutional "
            "filings, not definitive calculations. Securities with null shares_outstanding "
            "will have null derived metrics. The filer dedup strategy means each filer "
            "appears once per run. Unmatched holdings (no ticker in securities) are "
            "preserved with null security linkage."
            if _is_transform else
            "Column exclusions are intentional — downstream consumers receive only the "
            "final investable_shares and materiality_score (securities) or "
            "holding_pct_of_outstanding (holdings), not the intermediate components. "
            "Only approved/exported rows pass through the filter."
        ),
        step_metadata={"stage": stage, "row_counts": dbt_row_counts},
        business_context_parts=_biz_parts,
    )
    total_rows = sum(dbt_row_counts.values()) if dbt_row_counts else None
    control_plane.record_asset_metric(
        run_id=run_id, pipeline_code=pipeline_code, dataset_code=dataset_code,
        asset_group="dbt_build" if stage == "dbt_build" else "validated_export",
        asset_name=step_name,
        metric_name="dbt_build_complete",
        row_count=total_rows,
        metadata={"stage": stage, "row_counts": dbt_row_counts},
    )


def asset_step_name(context: AssetExecutionContext) -> str:
    op_name = getattr(getattr(context, "op", None), "name", None)
    if isinstance(op_name, str) and op_name:
        return op_name
    op_def_name = getattr(getattr(context, "op_def", None), "name", None)
    if isinstance(op_def_name, str) and op_def_name:
        return op_def_name
    try:
        return context.asset_key.to_user_string()
    except Exception:
        return "dagster_asset_step"


def capture_source(
    context: AssetExecutionContext,
    control_plane: ControlPlaneResource,
    *,
    pipeline_code: str,
    dataset_code: str,
    source_name: str,
) -> MaterializeResult:
    bdate = business_date(context, control_plane)
    run_id = pipeline_run_id(context, pipeline_code)
    sname = f"{source_name}_capture"
    connector = control_plane._connector_for_source(source_name)
    descriptor = connector.source_descriptor(source_name, bdate)
    control_plane.ensure_pipeline_run(
        pipeline_code=pipeline_code,
        dataset_code=dataset_code,
        run_id=run_id,
        business_date=bdate,
        orchestrator_run_id=context.run_id,
    )
    control_plane.start_pipeline_step(
        pipeline_code=pipeline_code,
        dataset_code=dataset_code,
        run_id=run_id,
        business_date=bdate,
        step_key=sname,
        metadata={"source_name": source_name},
    )
    try:
        file_record = control_plane.capture_source_file(source_name, bdate)
    except Exception as error:
        control_plane.capture_failure(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            step_name=sname,
            stage="source_capture",
            business_date=bdate,
            error=error,
            diagnostic_metadata={"source_name": source_name},
        )
        raise
    record_meta = file_record.get("metadata") or {}
    metadata = {
        "run_id": str(run_id),
        "business_date": bdate.isoformat(),
        "source_name": source_name,
        "source_file_id": str(file_record["source_file_id"]),
        "storage_path": str(file_record["storage_path"]),
        "object_key": str(file_record["object_key"]),
        "source_url": descriptor.source_url,
        "row_count": int(file_record["row_count"]),
        "derived_from_source_name": record_meta.get("derived_from_source_name"),
        "derived_from_source_file_id": record_meta.get("derived_from_source_file_id"),
        "dagflow_layer": "source_capture",
        "dagflow_tool": "python",
        "dagflow_database": "filesystem",
    }
    control_plane.complete_pipeline_step(run_id=run_id, step_key=sname, metadata=metadata)
    _maybe_generate_context(
        control_plane, run_id, pipeline_code, sname,
        step_label=f"Capture {source_name.replace('_', ' ').title()}",
        step_narrative_purpose=(
            f"Fetched source '{source_name}' from SEC EDGAR and wrote it as an immutable "
            f"CSV + Parquet landing artifact with SHA-256 checksum. Derived sources "
            f"(sec_company_facts, holdings_13f_filers) are computed from their parent "
            f"source's already-captured rows, not fetched independently."
        ),
        step_narrative_significance=(
            "Each source file is the atomic unit of data provenance. The row count, "
            "checksum, and source_url in the metadata establish the audit trail for "
            "everything downstream. If a derived source, the parent linkage is in "
            "derived_from_source_name / derived_from_source_file_id."
        ),
        step_metadata=metadata,
    )
    control_plane.record_asset_metric(
        run_id=run_id, pipeline_code=pipeline_code, dataset_code=dataset_code,
        asset_group="source_capture", asset_name=sname,
        metric_name="rows_captured", row_count=int(file_record["row_count"]),
        metadata={"source_name": source_name},
    )
    return MaterializeResult(
        metadata=metadata,
        check_results=[rows_loaded_check(int(file_record["row_count"]))],
    )


def publish_snapshot(
    context: AssetExecutionContext,
    control_plane: ControlPlaneResource,
    pipeline_code: str,
    dataset_code: str,
) -> MaterializeResult:
    run_id = pipeline_run_id(context, pipeline_code)
    bdate = business_date(context, control_plane)
    sname = f"{pipeline_code}_review_snapshot"
    control_plane.start_pipeline_step(
        pipeline_code=pipeline_code,
        dataset_code=dataset_code,
        run_id=run_id,
        business_date=bdate,
        step_key=sname,
        metadata={"stage": "publish_review_snapshot"},
    )
    try:
        payload = control_plane.publish_review_snapshot(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=bdate,
            actor="dagster",
            notes="Review snapshot published by Dagster live SEC pipeline",
        )
        review_row_count = control_plane.review_row_count(dataset_code, run_id)
        issue_payload = control_plane.scan_review_data_issues(
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=bdate,
            actor="dagster",
        )
        control_plane.complete_pipeline_run(
            run_id=run_id,
            status="pending_review",
            metadata={
                "review_state": payload["review_state"],
                "review_issue_count": issue_payload["issue_count"],
            },
        )
    except Exception as error:
        control_plane.capture_failure(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            step_name=sname,
            stage="publish_review_snapshot",
            business_date=bdate,
            error=error,
        )
        raise
    meta = {**payload, **issue_payload, "review_row_count": review_row_count}
    control_plane.complete_pipeline_step(run_id=run_id, step_key=sname, metadata=meta)
    _maybe_generate_context(
        control_plane, run_id, pipeline_code, sname,
        step_label="Publish Review Snapshot",
        step_narrative_purpose=(
            "Published mart rows into review workbench tables and ran the full data "
            "quality issue scan. Security checks: missing_ticker, missing_issuer_name, "
            "invalid_shares_outstanding (<=0), holdings_exceed_outstanding (total "
            "institutional > outstanding — often a multi-class share problem in SEC XBRL), "
            "shares_outstanding_anomaly (>15%% change vs prior period). Holding checks: "
            "missing_security_identifier, missing_filer_name, invalid_shares_held (<=0), "
            "invalid_market_value (<0)."
        ),
        step_narrative_significance=(
            "The human approval boundary. Every flagged issue requires analyst review "
            "and potential cell-level correction. holdings_exceed_outstanding is the most "
            "business-critical check — it typically indicates the SEC XBRL data reports "
            "the wrong share class. The pipeline transitions to pending_review status "
            "after this step."
        ),
        step_metadata=meta,
        business_context_parts=[
            f"Issue count: {issue_payload.get('issue_count', 0)}",
            f"Review state: {payload.get('review_state', 'unknown')}",
        ],
    )
    control_plane.record_asset_metric(
        run_id=run_id, pipeline_code=pipeline_code, dataset_code=dataset_code,
        asset_group="review", asset_name=sname,
        metric_name="rows_published", row_count=review_row_count,
        metadata={"issue_count": issue_payload["issue_count"]},
    )
    return MaterializeResult(
        metadata=meta,
        check_results=[
            review_rows_check(review_row_count),
            review_issue_scan_check(int(issue_payload["issue_count"])),
        ],
    )


def write_validated_export_csv(
    context: AssetExecutionContext,
    control_plane: ControlPlaneResource,
    pipeline_code: str,
    dataset_code: str,
) -> MaterializeResult:
    run_id = pipeline_run_id(context, pipeline_code)
    bdate = business_date(context, control_plane)
    sname = export_step_key(pipeline_code)
    control_plane.start_pipeline_step(
        pipeline_code=pipeline_code,
        dataset_code=dataset_code,
        run_id=run_id,
        business_date=bdate,
        step_key=sname,
        metadata={"stage": "validated_export"},
        mark_run_running=False,
    )
    try:
        file_payload = control_plane.write_export_bundle(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=bdate,
        )
        workflow_payload = control_plane.finalize_export(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=bdate,
            actor="dagster",
            notes="Validated dataset exported automatically after review handoff",
        )
        export_meta = {**file_payload, **workflow_payload}
        control_plane.complete_pipeline_step(
            run_id=run_id, step_key=sname, metadata=export_meta
        )
        _maybe_generate_context(
            control_plane, run_id, pipeline_code, sname,
            step_label="Write Export Bundle",
            step_narrative_purpose=(
                "Wrote the unified Parquet export bundle: holdings_enriched (denormalized "
                "holdings joined with security columns), securities (standalone reference), "
                "data_issues (original/corrected pairs for issue corrections), superseded "
                "(original/superseded pairs for non-issue edits), workflow_events, "
                "run_metadata, pipeline_steps, and manifest.json with checksums."
            ),
            step_narrative_significance=(
                "Only rows with approval_state 'approved' or 'exported' are included. "
                "Override values are baked in — the raw vs override distinction is "
                "preserved only in data_issues and superseded audit files. This is the "
                "terminal step; the pipeline transitions to 'exported' status."
            ),
            step_metadata=export_meta,
        )
        registry_payload = control_plane.record_export_bundle_registry(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=bdate,
            artifact_payload=export_meta,
        )
        control_plane.record_asset_metric(
            run_id=run_id, pipeline_code=pipeline_code, dataset_code=dataset_code,
            asset_group="validated_export", asset_name=sname,
            metric_name="rows_exported", row_count=int(file_payload["export_row_count"]),
            metadata={"manifest_file_path": str(file_payload.get("manifest_file_path", ""))},
        )
    except Exception as error:
        control_plane.capture_failure(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            step_name=sname,
            stage="write_export_csv",
            business_date=bdate,
            error=error,
        )
        raise
    meta = {**file_payload, **workflow_payload, "export_registry": registry_payload}
    return MaterializeResult(
        metadata=meta,
        check_results=[
            export_rows_check(
                int(file_payload["export_row_count"]),
                str(file_payload["reviewed_file_path"]),
            )
        ],
    )
