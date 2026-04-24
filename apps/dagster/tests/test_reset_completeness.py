"""Characterization tests for reset workbench table/schema lists."""

from __future__ import annotations

from dagflow_dagster.runner import _PLATFORM_WIPE_TABLES, _WIPE_SCHEMAS, _WIPE_TABLES


def test_wipe_tables_contains_workflow_tables():
    assert "export.shareholder_holdings_final" in _WIPE_TABLES
    assert "export.security_master_final" in _WIPE_TABLES
    assert "review.shareholder_holdings_daily" in _WIPE_TABLES
    assert "review.security_master_daily" in _WIPE_TABLES


def test_wipe_tables_contains_platform_tables():
    for table in _PLATFORM_WIPE_TABLES:
        assert table in _WIPE_TABLES, f"Platform table {table} missing from _WIPE_TABLES"


def test_wipe_tables_workflow_before_platform():
    first_platform_idx = min(
        _WIPE_TABLES.index(t) for t in _PLATFORM_WIPE_TABLES if t in _WIPE_TABLES
    )
    workflow_tables = [t for t in _WIPE_TABLES if t.startswith(("export.", "review."))]
    for wt in workflow_tables:
        assert _WIPE_TABLES.index(wt) < first_platform_idx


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
