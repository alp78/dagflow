from __future__ import annotations

from pathlib import Path

import yaml
from dagflow_pipeline_framework.manifest import WorkflowManifest

MANIFEST_PATH = (
    Path(__file__).resolve().parents[3] / "workflows" / "security_shareholder" / "workflow.yaml"
)
ESG_MANIFEST_PATH = (
    Path(__file__).resolve().parents[3] / "workflows" / "esg_risk_signal" / "workflow.yaml"
)


def _load() -> WorkflowManifest:
    raw = yaml.safe_load(MANIFEST_PATH.read_text(encoding="utf-8"))
    return WorkflowManifest(**raw)


def _load_esg() -> WorkflowManifest:
    raw = yaml.safe_load(ESG_MANIFEST_PATH.read_text(encoding="utf-8"))
    return WorkflowManifest(**raw)


def test_manifest_loads_from_yaml():
    manifest = _load()
    assert manifest.name == "security_shareholder"


def test_manifest_has_required_fields():
    manifest = _load()
    assert manifest.package == "dagflow_security_shareholder"
    assert manifest.path == "workflows/security_shareholder"
    assert "connector" in manifest.connector_class.lower()
    assert manifest.calendar_code == "us_sec"


def test_manifest_dataset_graph_has_two_datasets():
    manifest = _load()
    codes = [ds.dataset_code for ds in manifest.datasets]
    assert codes == ["security_master", "shareholder_holdings"]


def test_manifest_dataset_relations_model_parent_child():
    manifest = _load()
    assert len(manifest.dataset_relations) == 1
    rel = manifest.dataset_relations[0]
    assert rel.from_dataset == "shareholder_holdings"
    assert rel.to_dataset == "security_master"
    assert rel.fk_column == "security_review_row_id"


def test_manifest_step_count():
    manifest = _load()
    assert len(manifest.pipeline_steps) == 12


def test_manifest_step_sort_order_monotonic():
    manifest = _load()
    orders = [s.sort_order for s in manifest.pipeline_steps]
    assert orders == sorted(orders)
    assert len(set(orders)) == len(orders)


def test_manifest_export_steps_not_seeded():
    manifest = _load()
    export_steps = [s for s in manifest.pipeline_steps if s.group == "validated_export"]
    assert len(export_steps) == 4
    assert all(not s.seed_on_prepare for s in export_steps)


def test_manifest_ai_context_matches_the_yaml():
    raw = yaml.safe_load(MANIFEST_PATH.read_text(encoding="utf-8"))
    manifest = _load()
    assert manifest.ai_context.enabled is raw["ai_context"]["enabled"]
    assert manifest.ai_context.model == "claude-sonnet-4-6"


def test_manifest_ai_context_is_off_unless_the_yaml_turns_it_on():
    raw = yaml.safe_load(MANIFEST_PATH.read_text(encoding="utf-8"))
    raw.pop("ai_context", None)
    assert WorkflowManifest(**raw).ai_context.enabled is False
    raw["ai_context"] = {"enabled": True}
    assert WorkflowManifest(**raw).ai_context.enabled is True


def test_manifest_business_description_not_empty():
    manifest = _load()
    assert len(manifest.business_description) > 50


def test_manifest_dbt_model_names_per_dataset():
    manifest = _load()
    for ds in manifest.datasets:
        assert len(ds.dbt_model_names) >= 2, f"{ds.dataset_code} missing dbt_model_names"


def test_manifest_security_master_does_not_support_soft_delete():
    manifest = _load()
    sec = next(ds for ds in manifest.datasets if ds.dataset_code == "security_master")
    assert sec.supports_soft_delete is False


def test_manifest_shareholder_holdings_supports_soft_delete():
    manifest = _load()
    hld = next(ds for ds in manifest.datasets if ds.dataset_code == "shareholder_holdings")
    assert hld.supports_soft_delete is True


def test_manifest_sources_count():
    manifest = _load()
    assert len(manifest.sources) == 4


def test_manifest_derived_sources_have_parent():
    manifest = _load()
    derived = [s for s in manifest.sources if s.derived_from]
    assert len(derived) == 2
    parents = {s.derived_from for s in derived}
    assert parents == {"sec_company_tickers", "holdings_13f"}


# ── ESG Risk Signal Pipeline manifest tests ──────────────────────────────────


def test_esg_manifest_loads():
    manifest = _load_esg()
    assert manifest.name == "esg_risk_signal"


def test_esg_manifest_has_three_datasets():
    manifest = _load_esg()
    codes = [ds.dataset_code for ds in manifest.datasets]
    assert set(codes) == {"esg_scores", "esg_disclosures", "esg_controversies"}


def test_esg_manifest_has_dataset_relation():
    manifest = _load_esg()
    assert len(manifest.dataset_relations) == 1
    rel = manifest.dataset_relations[0]
    assert rel.from_dataset == "esg_controversies"
    assert rel.to_dataset == "esg_scores"


def test_esg_manifest_controversies_supports_soft_delete():
    manifest = _load_esg()
    c = next(ds for ds in manifest.datasets if ds.dataset_code == "esg_controversies")
    assert c.supports_soft_delete is True


def test_esg_manifest_connector_class():
    manifest = _load_esg()
    assert "EsgRiskSignalConnector" in manifest.connector_class


def test_esg_manifest_context_columns_nonempty():
    manifest = _load_esg()
    for ds in manifest.datasets:
        assert len(ds.context_columns) > 0, f"{ds.dataset_code} has no context_columns"


def test_esg_manifest_ai_context_matches_the_yaml():
    raw = yaml.safe_load(ESG_MANIFEST_PATH.read_text(encoding="utf-8"))
    assert _load_esg().ai_context.enabled is raw["ai_context"]["enabled"]


def test_esg_manifest_business_description_not_empty():
    manifest = _load_esg()
    assert len(manifest.business_description) > 50


def test_esg_manifest_four_sources():
    manifest = _load_esg()
    assert len(manifest.sources) == 4


def test_esg_manifest_step_sort_order_monotonic():
    manifest = _load_esg()
    orders = [s.sort_order for s in manifest.pipeline_steps]
    assert orders == sorted(orders)
    assert len(set(orders)) == len(orders)
