"""Tests for multi-workflow manifest compilation."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import yaml

# compile_manifests lives in ops/scripts, which is not a package: put it on the path first.
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "packages/pipeline-framework/src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "ops/scripts"))

import pytest
from compile_manifests import (
    emit_compiled_steps,
    emit_config_json,
    generate_compose_override,
    generate_dbt_project,
    generate_nginx_upstreams,
    generate_workspace,
)
from dagflow_pipeline_framework.manifest import WorkflowManifest

REPO_ROOT = Path(__file__).resolve().parents[3]
SEC_PATH = REPO_ROOT / "workflows" / "security_shareholder" / "workflow.yaml"
ESG_PATH = REPO_ROOT / "workflows" / "esg_risk_signal" / "workflow.yaml"


def _load(path: Path) -> WorkflowManifest:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return WorkflowManifest(**raw)


def _load_both() -> list[WorkflowManifest]:
    return [_load(ESG_PATH), _load(SEC_PATH)]


def test_both_manifests_validate():
    manifests = _load_both()
    assert len(manifests) == 2


def test_emit_config_json_has_two_workflows():
    result = json.loads(emit_config_json(_load_both()))
    assert len(result["workflows"]) == 2
    names = {w["name"] for w in result["workflows"]}
    assert names == {"security_shareholder", "esg_risk_signal"}


def test_db_name_isolation():
    result = json.loads(emit_config_json(_load_both()))
    db_names = {w["db_name"] for w in result["workflows"]}
    assert len(db_names) == 2
    assert "dagflow_security_shareholder" in db_names
    assert "dagflow_esg_risk_signal" in db_names


def test_compiled_steps_has_both_workflows():
    output = emit_compiled_steps(_load_both())
    assert '"esg_risk_signal"' in output
    assert '"security_shareholder"' in output


def test_generate_workspace_has_two_grpc_entries():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    output = generate_workspace(wfs)
    assert output.count("grpc_server:") == 2
    assert "dagster-user-code-esg-risk-signal" in output
    assert "dagster-user-code-security-shareholder" in output


def test_generate_compose_override_has_two_services():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    output = generate_compose_override(wfs)
    assert "dagster-user-code-esg-risk-signal:" in output
    assert "dagster-user-code-security-shareholder:" in output


def test_esg_service_has_no_sec_env_vars():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    output = generate_compose_override(wfs)
    esg_start = output.index("dagster-user-code-esg-risk-signal:")
    sec_start = output.index("dagster-user-code-security-shareholder:")
    esg_block = output[esg_start:sec_start]
    assert "EDGAR_IDENTITY" not in esg_block
    assert "SEC_13F_LOOKBACK_DAYS" not in esg_block
    assert "OPENFIGI_API_KEY" not in esg_block


def test_security_shareholder_service_has_sec_env_vars():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    output = generate_compose_override(wfs)
    sec_start = output.index("dagster-user-code-security-shareholder:")
    sec_block = output[sec_start:]
    assert "EDGAR_IDENTITY" in sec_block
    assert "SEC_13F_LOOKBACK_DAYS" in sec_block


def test_the_pooler_lists_the_database_of_every_workflow():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    override = yaml.safe_load(generate_compose_override(wfs))
    value = override["services"]["pgbouncer"]["environment"]["PGBOUNCER_DATABASES"]
    default = value.removeprefix("${PGBOUNCER_DATABASES:-").removesuffix("}")
    # An API reaches the control database and its own workflow database through
    # the pooler, which refuses a database it does not list.
    assert default.split(";") == [
        "dagflow=dagflow",
        "dagflow_control=dagflow_control",
        "dagflow_esg_risk_signal=dagflow_esg_risk_signal",
        "dagflow_security_shareholder=dagflow_security_shareholder",
    ]


def test_no_service_waits_for_a_service_the_compose_file_does_not_define():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    override = yaml.safe_load(generate_compose_override(wfs))
    base = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    defined = set(base["services"]) | set(override["services"])
    for name, service in {**base["services"], **override["services"]}.items():
        for dependency in service.get("depends_on", {}):
            assert dependency in defined, f"{name} waits for {dependency}"


def test_the_committed_override_is_the_one_the_generator_writes():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    committed = (REPO_ROOT / "docker-compose.override.yml").read_text(encoding="utf-8")
    assert committed == generate_compose_override(wfs)


def _routes(conf: str, variable: str) -> dict[str, str]:
    """The entries of the map that sets one nginx variable."""
    block = conf.split(f"{variable} {{", 1)[1].split("}", 1)[0]
    entries = [line.split() for line in block.splitlines() if line.strip()]
    return {key: value.rstrip(";") for key, value in entries}


def test_every_workflow_is_routed_to_its_own_api_by_name():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    routes = _routes(generate_nginx_upstreams(wfs), "$workflow_upstream")
    assert routes["esg_risk_signal"] == "api-esg-risk-signal:8000"
    assert routes["security_shareholder"] == "api-security-shareholder:8000"


def test_the_default_api_is_the_workflow_that_serves_the_global_routes():
    # The ESG workflow comes first in the list and is not the default.
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    assert [wf["name"] for wf in wfs][0] == "esg_risk_signal"
    conf = generate_nginx_upstreams(wfs)
    assert _routes(conf, "$workflow_upstream")["default"] == "api-security-shareholder:8000"
    assert _routes(conf, "$default_upstream") == {"default": "api-security-shareholder:8000"}


def test_the_first_workflow_is_the_default_when_none_is_named():
    wfs = [{"name": "alpha"}, {"name": "beta_gamma"}]
    conf = generate_nginx_upstreams(wfs)
    assert _routes(conf, "$default_upstream") == {"default": "api-alpha:8000"}
    assert _routes(conf, "$workflow_upstream")["beta_gamma"] == "api-beta-gamma:8000"


def test_two_workflows_cannot_both_serve_the_global_routes():
    wfs = [
        {"name": "alpha", "serves_global_routes": True},
        {"name": "beta", "serves_global_routes": True},
    ]
    with pytest.raises(ValueError, match="alpha, beta"):
        generate_nginx_upstreams(wfs)


def test_no_api_address_is_fixed_when_nginx_starts():
    # An upstream block, or a proxy_pass to a name, is resolved once at start:
    # after an API restarts at another address, its requests go to whatever
    # container took the old one.
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    generated = generate_nginx_upstreams(wfs)
    assert not [line for line in generated.splitlines() if line.lstrip().startswith("upstream")]
    nginx_conf = (REPO_ROOT / "apps" / "ui-react" / "nginx.conf").read_text(encoding="utf-8")
    targets = [part.split()[0].rstrip(";") for part in nginx_conf.split("proxy_pass")[1:]]
    assert targets
    assert set(targets) == {"http://$workflow_upstream", "http://$default_upstream"}
    assert "resolver ${NGINX_LOCAL_RESOLVERS}" in nginx_conf


def test_the_committed_nginx_routing_is_the_one_the_generator_writes():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    committed = (REPO_ROOT / "apps" / "ui-react" / "nginx-upstreams.conf").read_text(
        encoding="utf-8"
    )
    assert committed == generate_nginx_upstreams(wfs)


def test_esg_datasets_in_config():
    result = json.loads(emit_config_json(_load_both()))
    esg = next(w for w in result["workflows"] if w["name"] == "esg_risk_signal")
    dataset_codes = {d["dataset_code"] for d in esg["datasets"]}
    assert dataset_codes == {"esg_scores", "esg_disclosures", "esg_controversies"}


def test_esg_controversies_supports_soft_delete():
    result = json.loads(emit_config_json(_load_both()))
    esg = next(w for w in result["workflows"] if w["name"] == "esg_risk_signal")
    controversies = next(d for d in esg["datasets"] if d["dataset_code"] == "esg_controversies")
    assert controversies["supports_soft_delete"] is True


def test_dbt_project_has_both_model_paths():
    wfs = [json.loads(m.model_dump_json()) for m in _load_both()]
    output = generate_dbt_project(wfs)
    assert "esg_risk_signal" in output
    assert "security_shareholder" in output
