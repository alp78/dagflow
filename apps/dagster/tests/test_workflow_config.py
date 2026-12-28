"""Characterization tests for workflow_config.py lookups against config.json."""

from __future__ import annotations

from dagflow_dagster import workflow_config
from dagflow_dagster.workflow_config import (
    ai_context_config,
    all_pipeline_codes,
    asset_catalog_for_pipeline,
    asset_check_specs_for_pipeline,
    dataset_codes_for_pipeline,
    datasets_for_pipeline,
    export_tables_for_dataset,
    get_workflow_runtime,
    load_config,
    pipeline_run_metadata,
    requires_approval_of,
    resolve_pipeline_code,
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


def _set_ai_context(monkeypatch, ai_context: dict[str, object]) -> None:
    """Give security_shareholder this ai_context, whatever config.json ships."""
    workflow = {**workflow_config._workflow_index()["security_shareholder"]}
    workflow["ai_context"] = ai_context
    monkeypatch.setattr(
        workflow_config, "_workflow_index", lambda: {"security_shareholder": workflow}
    )


def test_ai_context_config_returns_config_when_enabled(monkeypatch):
    _set_ai_context(monkeypatch, {"enabled": True, "model": "claude-sonnet-4-6"})
    assert ai_context_config("security_shareholder") == {
        "enabled": True,
        "model": "claude-sonnet-4-6",
    }


def test_ai_context_config_returns_none_when_disabled(monkeypatch):
    _set_ai_context(monkeypatch, {"enabled": False, "model": "claude-sonnet-4-6"})
    assert ai_context_config("security_shareholder") is None


def test_ai_context_config_follows_the_shipped_setting():
    shipped = workflow_config._workflow_index()["security_shareholder"].get("ai_context") or {}
    assert (ai_context_config("security_shareholder") is not None) is bool(shipped.get("enabled"))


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


def test_all_pipeline_codes():
    codes = all_pipeline_codes()
    assert "security_shareholder" in codes
    assert len(codes) >= 1


def test_export_tables_for_security_master():
    tables = export_tables_for_dataset("security_master")
    assert "export.security_master_final" in tables


def test_export_tables_for_shareholder_holdings():
    tables = export_tables_for_dataset("shareholder_holdings")
    assert "export.shareholder_holdings_final" in tables


def test_pipeline_run_metadata_has_mode():
    meta = pipeline_run_metadata("security_shareholder")
    assert meta.get("mode") == "edgar_live"
    assert "edgartools" in meta.get("identifier_mapping", [])


def test_pipeline_run_metadata_unknown_pipeline():
    meta = pipeline_run_metadata("nonexistent")
    assert meta == {}


def test_asset_check_specs_for_pipeline():
    specs = asset_check_specs_for_pipeline("security_shareholder")
    assert "security_shareholder__source_capture" in specs
    assert "rows_loaded" in specs["security_shareholder__source_capture"]


def test_asset_catalog_for_pipeline():
    catalog = asset_catalog_for_pipeline("security_shareholder")
    assert len(catalog) == 11
    keys = [e["asset_key"] for e in catalog]
    assert "security_shareholder__source_capture" in keys
    assert "security_shareholder__csv_export" in keys


def test_get_workflow_runtime():
    rt = get_workflow_runtime("security_shareholder")
    assert rt.pipeline_code == "security_shareholder"
    assert rt.workspace_pipeline_codes == ("security_shareholder",)
    assert rt.relations == {"security_shareholder": "primary"}
    assert "security_master" in rt.dataset_codes
    assert "shareholder_holdings" in rt.dataset_codes


def test_get_workflow_runtime_unknown_pipeline():
    import pytest

    with pytest.raises(KeyError):
        get_workflow_runtime("nonexistent")
