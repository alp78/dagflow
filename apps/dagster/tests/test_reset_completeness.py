"""Characterization tests for reset workbench table/schema lists."""

from __future__ import annotations

from dagflow_dagster.runner import _WIPE_SCHEMAS, _WIPE_TABLES


def test_wipe_tables_list_snapshot():
    expected = [
        "export.shareholder_holdings_final",
        "export.security_master_final",
        "review.shareholder_holdings_daily",
        "review.security_master_daily",
        "lineage.export_file_lineage",
        "lineage.entity_lineage_summary",
        "lineage.row_lineage_edges",
        "observability.data_quality_results",
        "observability.pipeline_asset_metrics",
        "observability.pipeline_failures",
        "observability.pipeline_step_runs",
        "observability.pipeline_runs",
        "workflow.dataset_review_state",
        "audit.review_data_issues",
        "audit.change_log",
        "audit.workflow_events",
        "control.export_bundle_registry",
    ]
    assert _WIPE_TABLES == expected


def test_wipe_schemas_list_snapshot():
    expected = ["raw", "marts", "staging", "staging_marts", "staging_export"]
    assert _WIPE_SCHEMAS == expected


def test_wipe_tables_excludes_ai_tables():
    for table in _WIPE_TABLES:
        assert not table.startswith("ai."), f"AI table {table} should not be wiped"


def test_wipe_schemas_excludes_ai_schema():
    assert "ai" not in _WIPE_SCHEMAS


def test_wipe_tables_includes_all_audit_tables():
    audit_tables = [t for t in _WIPE_TABLES if t.startswith("audit.")]
    assert "audit.review_data_issues" in audit_tables
    assert "audit.change_log" in audit_tables
    assert "audit.workflow_events" in audit_tables


def test_wipe_tables_includes_all_observability_tables():
    obs_tables = [t for t in _WIPE_TABLES if t.startswith("observability.")]
    assert len(obs_tables) == 5
    assert "observability.pipeline_runs" in obs_tables
    assert "observability.pipeline_step_runs" in obs_tables
    assert "observability.pipeline_failures" in obs_tables
    assert "observability.pipeline_asset_metrics" in obs_tables
    assert "observability.data_quality_results" in obs_tables
