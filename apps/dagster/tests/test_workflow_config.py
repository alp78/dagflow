"""Characterization tests for workflow_config.py lookups against config.json."""

from __future__ import annotations

from dagflow_dagster.workflow_config import (
    ai_context_config,
    dataset_codes_for_pipeline,
    datasets_for_pipeline,
    load_config,
    resolve_pipeline_code,
    requires_approval_of,
    review_table_for_dataset,
    sources_for_pipeline,
    workspace_relations_for_pipeline,
)


def test_config_has_security_shareholder_workflow():
    config = load_config()
    names = [wf["name"] for wf in config["workflows"]]
    assert "security_shareholder" in names


def test_resolve_pipeline_code_from_pipeline():
    assert resolve_pipeline_code("security_shareholder") == "security_shareholder"


def test_resolve_pipeline_code_from_security_master_dataset():
    assert resolve_pipeline_code("security_master") == "security_shareholder"


def test_resolve_pipeline_code_from_shareholder_holdings_dataset():
    assert resolve_pipeline_code("shareholder_holdings") == "security_shareholder"


def test_dataset_codes_for_pipeline():
    codes = dataset_codes_for_pipeline("security_shareholder")
    assert "security_master" in codes
    assert "shareholder_holdings" in codes
    assert len(codes) == 2


def test_review_table_for_security_master():
    assert review_table_for_dataset("security_master") == "review.security_master_daily"


def test_review_table_for_shareholder_holdings():
    assert review_table_for_dataset("shareholder_holdings") == "review.shareholder_holdings_daily"


def test_sources_for_pipeline():
    sources = sources_for_pipeline("security_shareholder")
    source_names = [s["source_name"] for s in sources]
    assert "sec_company_tickers" in source_names
    assert "sec_company_facts" in source_names
    assert "holdings_13f" in source_names
    assert "holdings_13f_filers" in source_names
    assert len(source_names) == 4


def test_requires_approval_of_shareholder_holdings():
    assert requires_approval_of("shareholder_holdings") == "security_master"


def test_requires_approval_of_security_master_is_none():
    assert requires_approval_of("security_master") is None


def test_workspace_relations_for_pipeline():
    relations = workspace_relations_for_pipeline("security_shareholder")
    assert "review.security_master_daily" in relations
    assert "review.shareholder_holdings_daily" in relations
    assert len(relations) > 4


def test_ai_context_config_returns_config_when_enabled():
    cfg = ai_context_config("security_shareholder")
    assert cfg is not None
    assert cfg["enabled"] is True
    assert "model" in cfg


def test_ai_context_config_returns_none_for_unknown_pipeline():
    cfg = ai_context_config("nonexistent_pipeline")
    assert cfg is None


def test_datasets_for_pipeline_returns_list():
    datasets = datasets_for_pipeline("security_shareholder")
    assert len(datasets) == 2
    codes = [d["dataset_code"] for d in datasets]
    assert "security_master" in codes
    assert "shareholder_holdings" in codes


def test_datasets_for_unknown_pipeline_returns_empty():
    datasets = datasets_for_pipeline("nonexistent")
    assert datasets == []
