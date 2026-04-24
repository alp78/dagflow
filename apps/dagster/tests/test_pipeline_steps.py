"""Characterization tests for pipeline step definitions and execution helpers."""

from __future__ import annotations

from dagflow_dagster.execution import (
    PIPELINE_STEP_DEFINITIONS,
    export_step_key,
    pipeline_step_definition,
    pipeline_step_definitions,
)
from dagflow_dagster.runner import deterministic_run_id
from datetime import date


def test_pipeline_step_definitions_exist_for_security_shareholder():
    steps = pipeline_step_definitions("security_shareholder")
    assert len(steps) == 12


def test_pipeline_step_definitions_cover_all_groups():
    steps = pipeline_step_definitions("security_shareholder")
    groups = {s.group for s in steps}
    assert groups == {"source_capture", "contract_load", "dbt_build", "review", "validated_export"}


def test_pipeline_step_definitions_sort_order_is_monotonic():
    steps = pipeline_step_definitions("security_shareholder")
    sort_orders = [s.sort_order for s in steps]
    assert sort_orders == sorted(sort_orders)
    assert len(set(sort_orders)) == len(sort_orders)


def test_export_steps_are_not_seeded_on_prepare():
    steps = pipeline_step_definitions("security_shareholder")
    export_steps = [s for s in steps if s.group == "validated_export"]
    assert len(export_steps) == 4
    assert all(not s.seed_on_prepare for s in export_steps)


def test_non_export_steps_are_seeded_on_prepare():
    steps = pipeline_step_definitions("security_shareholder")
    non_export = [s for s in steps if s.group != "validated_export"]
    assert all(s.seed_on_prepare for s in non_export)


def test_export_step_key_format():
    assert export_step_key("security_shareholder") == "security_shareholder_export_bundle"
    assert export_step_key("esg_risk") == "esg_risk_export_bundle"


def test_pipeline_step_definition_lookup_by_key():
    step = pipeline_step_definition("security_shareholder", "load_to_raw")
    assert step is not None
    assert step.label == "Load Raw"
    assert step.group == "contract_load"


def test_pipeline_step_definition_returns_none_for_unknown_key():
    step = pipeline_step_definition("security_shareholder", "nonexistent_step")
    assert step is None


def test_pipeline_step_definitions_returns_empty_for_unknown_pipeline():
    steps = pipeline_step_definitions("nonexistent_pipeline")
    assert steps == ()


def test_deterministic_run_id_is_stable():
    id1 = deterministic_run_id("security_shareholder", date(2026, 1, 8))
    id2 = deterministic_run_id("security_shareholder", date(2026, 1, 8))
    assert id1 == id2


def test_deterministic_run_id_differs_for_different_dates():
    id1 = deterministic_run_id("security_shareholder", date(2026, 1, 8))
    id2 = deterministic_run_id("security_shareholder", date(2026, 1, 9))
    assert id1 != id2


def test_deterministic_run_id_differs_for_different_pipelines():
    id1 = deterministic_run_id("security_shareholder", date(2026, 1, 8))
    id2 = deterministic_run_id("esg_risk", date(2026, 1, 8))
    assert id1 != id2
