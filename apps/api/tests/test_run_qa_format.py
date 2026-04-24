"""Tests for generic _format_run_context() in run_qa.py."""
from __future__ import annotations

from unittest.mock import patch

from dagflow_api.run_qa import _format_run_context


def _base_context(**overrides):
    ctx = {
        "run": {
            "pipeline_code": "test_pipeline",
            "business_date": "2026-04-01",
            "status": "pending_review",
            "started_at": None,
            "ended_at": None,
        },
        "pipeline_code": "test_pipeline",
        "steps": [],
        "issues": [],
        "issue_entities": [],
        "metrics": [],
        "lineage": {"total_edges": 0, "summary": []},
        "dataset_rows": {},
    }
    ctx.update(overrides)
    return ctx


def test_format_run_context_generic_dataset_rows():
    context = _base_context(
        pipeline_code="esg_risk_signal",
        dataset_rows={
            "esg_scores": [
                {"ticker": "AAPL", "e_score": 72.5, "confidence_level": "high"},
            ],
        },
    )
    context["run"]["pipeline_code"] = "esg_risk_signal"
    fake_datasets = [
        {
            "dataset_code": "esg_scores",
            "review_table": "review.esg_scores_daily",
            "display_column": "ticker",
            "label_column": "company_name",
            "context_columns": ["ticker", "e_score", "confidence_level"],
        },
    ]
    with patch("dagflow_dagster.workflow_config.datasets_for_pipeline", return_value=fake_datasets):
        result = _format_run_context(context)

    assert "AAPL" in result
    assert "72.5" in result or "72.50" in result
    assert "Esg Scores" in result


def test_format_run_context_no_sec_hardcodes_for_unknown_pipeline():
    context = _base_context(
        pipeline_code="unknown_workflow",
        dataset_rows={},
    )
    result = _format_run_context(context)
    lower = result.lower()
    assert "securities data" not in lower
    assert "holdings summary" not in lower


def test_format_run_context_empty_dataset_rows_produces_no_tables():
    context = _base_context(dataset_rows={})
    result = _format_run_context(context)
    assert "| " not in result or "Step" in result


def test_format_run_context_multiple_datasets():
    context = _base_context(
        pipeline_code="multi_test",
        dataset_rows={
            "dataset_a": [{"col1": "val1", "col2": 42}],
            "dataset_b": [{"col3": "val3", "col4": 99}],
        },
    )
    fake_datasets = [
        {
            "dataset_code": "dataset_a",
            "review_table": "review.dataset_a_daily",
            "context_columns": ["col1", "col2"],
        },
        {
            "dataset_code": "dataset_b",
            "review_table": "review.dataset_b_daily",
            "context_columns": ["col3", "col4"],
        },
    ]
    with patch("dagflow_dagster.workflow_config.datasets_for_pipeline", return_value=fake_datasets):
        result = _format_run_context(context)

    assert "Dataset A" in result
    assert "Dataset B" in result
    assert "val1" in result
    assert "99" in result
