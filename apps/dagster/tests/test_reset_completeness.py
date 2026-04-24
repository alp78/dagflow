"""Characterization tests for reset workbench table/schema lists."""

from __future__ import annotations

from dagflow_dagster.runner import _CONTROL_WIPE_TABLES, _WIPE_SCHEMAS, _WORKFLOW_WIPE_TABLES


def test_workflow_wipe_tables_contains_observability():
    obs_tables = [t for t in _WORKFLOW_WIPE_TABLES if t.startswith("observability.")]
    assert len(obs_tables) == 5
    assert "observability.pipeline_runs" in obs_tables
    assert "observability.pipeline_step_runs" in obs_tables
    assert "observability.pipeline_failures" in obs_tables
    assert "observability.pipeline_asset_metrics" in obs_tables
    assert "observability.data_quality_results" in obs_tables


def test_workflow_wipe_tables_contains_audit():
    audit_tables = [t for t in _WORKFLOW_WIPE_TABLES if t.startswith("audit.")]
    assert "audit.review_data_issues" in audit_tables
    assert "audit.change_log" in audit_tables
    assert "audit.workflow_events" in audit_tables


def test_control_wipe_tables():
    assert "control.export_bundle_registry" in _CONTROL_WIPE_TABLES


def test_wipe_schemas_list_snapshot():
    expected = ["raw", "marts", "staging", "staging_marts", "staging_export"]
    assert _WIPE_SCHEMAS == expected


def test_wipe_tables_excludes_ai_tables():
    all_tables = _CONTROL_WIPE_TABLES + _WORKFLOW_WIPE_TABLES
    for table in all_tables:
        assert not table.startswith("ai."), f"AI table {table} should not be wiped"


def test_wipe_schemas_excludes_ai_schema():
    assert "ai" not in _WIPE_SCHEMAS
