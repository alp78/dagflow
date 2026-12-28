"""Characterization tests for reset workbench table/schema lists."""

from __future__ import annotations

from typing import Any

import pytest
from dagflow_dagster import runner
from dagflow_dagster.runner import (
    _CONTROL_WIPE_TABLES,
    _DAGSTER_STATE_TABLES,
    _WIPE_SCHEMAS,
    _WORKFLOW_WIPE_TABLES,
)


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


def test_workflow_wipe_tables_contains_the_approvals():
    # The next load of the same business date carries the same run identifier:
    # requests that outlived the reset would attach themselves to it.
    assert "audit.approval_requests" in _WORKFLOW_WIPE_TABLES
    assert "audit.approval_decisions" in _WORKFLOW_WIPE_TABLES


def test_dagster_state_tables_hold_both_sensor_tables():
    # A row left in jobs with none in instigators stops the export sensor.
    assert "jobs" in _DAGSTER_STATE_TABLES
    assert "instigators" in _DAGSTER_STATE_TABLES
    assert "job_ticks" in _DAGSTER_STATE_TABLES


def test_truncate_dagster_state_clears_every_state_table(monkeypatch: pytest.MonkeyPatch):
    statements: list[str] = []
    committed: list[bool] = []
    opened: list[str] = []

    class Connection:
        def __enter__(self) -> Any:
            return self

        def __exit__(self, *exc: object) -> None:
            pass

        def cursor(self) -> Any:
            return self

        def execute(self, sql: str) -> None:
            statements.append(sql)

        def commit(self) -> None:
            committed.append(True)

    import psycopg

    def connect(url: str) -> Connection:
        opened.append(url)
        return Connection()

    monkeypatch.setattr(psycopg, "connect", connect)

    runner._truncate_dagster_state("postgresql://dagster")

    assert statements == [f"TRUNCATE {table} CASCADE" for table in _DAGSTER_STATE_TABLES]
    assert committed == [True]
    assert opened == ["postgresql://dagster"]
