#!/usr/bin/env python3
"""Compile workflow manifests into runtime artifacts.

Discovers all workflows/*/workflow.yaml files, validates them against the
manifest schema, and emits:
    config.json                             — backward-compatible runtime config
    dbt/dbt_project.yml                     — model-paths and models config
    apps/dagster/workspace.yaml             — one gRPC code location per workflow
    docker-compose.override.yml             — per-workflow dagster + API services
    apps/dagster/src/dagflow_dagster/_compiled_steps.py — pipeline step definitions
    apps/ui-react/nginx-upstreams.conf      — nginx upstream/map blocks for API routing

Run via: make sync-config
"""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "packages" / "pipeline-framework" / "src"))

from dagflow_pipeline_framework.manifest import WorkflowManifest  # noqa: E402

CONFIG_PATH = REPO_ROOT / "config.json"
DBT_PROJECT_PATH = REPO_ROOT / "dbt" / "dbt_project.yml"
WORKSPACE_PATH = REPO_ROOT / "apps" / "dagster" / "workspace.yaml"
COMPOSE_OVERRIDE_PATH = REPO_ROOT / "docker-compose.override.yml"
COMPILED_STEPS_PATH = (
    REPO_ROOT / "apps" / "dagster" / "src" / "dagflow_dagster" / "_compiled_steps.py"
)
NGINX_UPSTREAMS_PATH = REPO_ROOT / "apps" / "ui-react" / "nginx-upstreams.conf"

LAYER_SCHEMAS = [
    ("staging", "staging"),
    ("intermediate", "intermediate"),
    ("marts", "marts"),
    ("exports", "export"),
]


def discover_manifests() -> list[Path]:
    workflows_dir = REPO_ROOT / "workflows"
    if not workflows_dir.is_dir():
        return []
    paths = sorted(workflows_dir.glob("*/workflow.yaml"))
    return paths


def load_manifest(path: Path) -> WorkflowManifest:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return WorkflowManifest(**raw)


def _derive_approval_and_fk(manifest: WorkflowManifest) -> dict[str, dict[str, str | None]]:
    """Walk dataset_relations to produce requires_approval_of and parent_fk_column per dataset."""
    result: dict[str, dict[str, str | None]] = {
        ds.dataset_code: {"requires_approval_of": None, "parent_fk_column": None}
        for ds in manifest.datasets
    }
    for rel in manifest.dataset_relations:
        result[rel.from_dataset]["requires_approval_of"] = rel.to_dataset
        result[rel.from_dataset]["parent_fk_column"] = rel.fk_column
    return result


def _load_universe_members(manifest: WorkflowManifest, manifest_path: Path) -> dict[str, dict]:
    """Load universe definitions and their CSV member lists."""
    workflow_dir = manifest_path.parent
    universes: dict[str, dict] = {}
    for code, udef in manifest.universes.items():
        csv_path = workflow_dir / udef.members_file
        members: list[dict[str, str]] = []
        if csv_path.exists():
            with open(csv_path, encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    members.append(dict(row))
        universes[code] = {
            "universe_code": code,
            "label": udef.label,
            "member_key_column": udef.member_key_column,
            "parent": udef.parent,
            "member_count": len(members),
            "members": members,
        }
    if not universes:
        universes["default"] = {
            "universe_code": "default",
            "label": "All",
            "member_key_column": "cik",
            "parent": None,
            "member_count": 0,
            "members": [],
        }
    return universes


def emit_config_json(
    manifests: list[WorkflowManifest], manifest_paths: list[Path] | None = None
) -> str:
    workflows = []
    paths = manifest_paths or [Path("unknown")] * len(manifests)
    for m, mpath in zip(manifests, paths, strict=True):
        approval_map = _derive_approval_and_fk(m)

        datasets = []
        for ds in m.datasets:
            entry: dict = {
                "dataset_code": ds.dataset_code,
                "review_table": ds.review_table,
                "mart_table": ds.mart_table,
                "raw_tables": ds.raw_tables,
                "export_tables": ds.export_tables,
                "review_order_by": ds.review_order_by,
                "requires_approval_of": approval_map[ds.dataset_code]["requires_approval_of"],
                "parent_fk_column": approval_map[ds.dataset_code]["parent_fk_column"],
                "row_id_column": ds.row_id_column,
                "display_column": ds.display_column,
                "label_column": ds.label_column,
                "dbt_model_names": ds.dbt_model_names,
                "context_columns": ds.context_columns,
                "supports_soft_delete": ds.supports_soft_delete,
            }
            datasets.append(entry)

        sources = []
        for src in m.sources:
            entry = {
                "source_name": src.source_name,
                "adapter_type": src.adapter_type,
                "adapter_index": src.adapter_index,
                "dataset_code": src.dataset_code,
            }
            if src.derived_from:
                entry["derived_from"] = src.derived_from
            sources.append(entry)

        db_name = m.db_name or f"dagflow_{m.name}"
        wf: dict = {
            "name": m.name,
            "package": m.package,
            "path": m.path,
            "db_name": db_name,
            "connector_class": m.connector_class,
            "calendar_code": m.calendar_code,
            "business_description": m.business_description.strip(),
            "display_label": m.display_label or m.name.replace("_", " ").title(),
            "ui_tabs": m.ui_tabs,
            "ui_tabs_require_export": m.ui_tabs_require_export,
            "ai_context": {"enabled": m.ai_context.enabled, "model": m.ai_context.model},
            "approval_rules": m.approval_rules.model_dump(),
            "run_metadata": m.run_metadata,
            "asset_check_specs": m.asset_check_specs,
            "asset_catalog": [e.model_dump() for e in m.asset_catalog],
            "datasets": datasets,
            "sources": sources,
            "extra_workspace_relations": m.extra_workspace_relations,
            "connector_env_vars": m.connector_env_vars,
            "universes": _load_universe_members(m, mpath),
        }
        workflows.append(wf)

    return json.dumps({"workflows": workflows}, indent=2, ensure_ascii=False) + "\n"


def emit_compiled_steps(manifests: list[WorkflowManifest]) -> str:
    lines = [
        '"""Generated by ops/scripts/compile_manifests.py — do not edit manually."""',
        "from dagflow_dagster.execution import PipelineStepDefinition",
        "",
        "COMPILED_PIPELINE_STEP_DEFINITIONS: dict[str, tuple[PipelineStepDefinition, ...]] = {",
    ]
    for m in manifests:
        lines.append(f'    "{m.name}": (')
        for step in m.pipeline_steps:
            seed = "True" if step.seed_on_prepare else "False"
            lines.append(
                f"        PipelineStepDefinition("
                f'step_key="{step.step_key}", '
                f'label="{step.label}", '
                f'group="{step.group}", '
                f"sort_order={step.sort_order}, "
                f"seed_on_prepare={seed}),"
            )
        lines.append("    ),")
    lines.append("}")
    lines.append("")
    return "\n".join(lines)


# ── generation helpers (migrated from sync_config.py) ─────────────────────────


def _indent(text: str, spaces: int) -> str:
    pad = " " * spaces
    return "\n".join(pad + line if line.strip() else line for line in text.splitlines())


def _models_block(workflows: list[dict]) -> str:
    lines = ["models:", "  dagflow:", "    +materialized: table"]
    for wf in workflows:
        lines.append(f"    {wf['name']}:")
        for layer, schema in LAYER_SCHEMAS:
            lines.append(f"      {layer}:")
            lines.append(f"        +schema: {schema}")
    return "\n".join(lines)


def _list_block(label: str, items: list[str]) -> str:
    lines = [f"{label}:"]
    for item in items:
        lines.append(f'  - "{item}"')
    return "\n".join(lines)


def generate_dbt_project(workflows: list[dict]) -> str:
    model_paths = [f"../{wf['path']}/dbt/models" for wf in workflows]
    test_paths = [f"../{wf['path']}/dbt/tests" for wf in workflows]
    jinja_hook = "{{ log_dq_results(results) }}"

    sections = [
        "# Generated by ops/scripts/compile_manifests.py — do not edit manually.",
        "# Edit workflow.yaml in the workflow directory, then run: make sync-config",
        "",
        "name: dagflow",
        "version: 1.0.0",
        "config-version: 2",
        "",
        "profile: dagflow",
        "",
        _list_block("model-paths", model_paths),
        _list_block("snapshot-paths", ["snapshots"]),
        _list_block("test-paths", test_paths),
        _list_block("macro-paths", ["macros"]),
        "",
        "target-path: target",
        "clean-targets:",
        "  - target",
        "  - dbt_packages",
        "  - logs",
        "",
        _models_block(workflows),
        "",
        "snapshots:",
        "  dagflow:",
        "    +target_schema: marts",
        "",
        "on-run-end:",
        f'  - "{jinja_hook}"',
        "",
    ]
    return "\n".join(sections)


def generate_workspace(workflows: list[dict]) -> str:
    lines = [
        "# Generated by ops/scripts/compile_manifests.py — do not edit manually.",
        "# Edit workflow.yaml in the workflow directory, then run: make sync-config",
        "",
        "load_from:",
    ]
    for wf in workflows:
        host = f"dagster-user-code-{wf['name'].replace('_', '-')}"
        lines += [
            "  - grpc_server:",
            f"      host: {host}",
            "      port: 4000",
            f"      location_name: {wf['name']}",
        ]
    lines.append("")
    return "\n".join(lines)


def _e(var: str, default: str = "") -> str:
    return f"${{{var}:-{default}}}" if default else f"${{{var}}}"


def generate_compose_override(workflows: list[dict]) -> str:
    lines = [
        "# Generated by ops/scripts/compile_manifests.py — do not edit manually.",
        "# Edit workflow.yaml in the workflow directory, then run: make sync-config",
        "",
        "services:",
    ]
    # The pooler serves a database only when it is listed. The APIs reach the
    # control database and their own workflow database through it.
    pooled = ["dagflow", "dagflow_control"]
    pooled += [wf.get("db_name") or f"dagflow_{wf['name']}" for wf in workflows]
    pooled_entries = ";".join(f"{name}={name}" for name in dict.fromkeys(pooled))
    lines += [
        "  pgbouncer:",
        "    environment:",
        f"      PGBOUNCER_DATABASES: {_e('PGBOUNCER_DATABASES', pooled_entries)}",
    ]
    for wf in workflows:
        svc = f"dagster-user-code-{wf['name'].replace('_', '-')}"
        landing = f"/workspace/{wf['path']}/source_landing"
        export = f"/workspace/{wf['path']}/generated_exports"
        db_name = wf.get("db_name") or f"dagflow_{wf['name']}"
        lines += [
            f"  {svc}:",
            "    build:",
            "      context: .",
            "      dockerfile: apps/dagster/Dockerfile",
            "    restart: unless-stopped",
            "    command: >",
            "      dagster api grpc",
            "      -h 0.0.0.0",
            "      -p 4000",
            f"      -m {wf['package']}.definitions",
            "    environment:",
            f"      APP_ENV: {_e('APP_ENV', 'local')}",
            f"      DATABASE_URL: {_e('DATABASE_URL', 'postgresql://postgres:postgres@pgbouncer:6432/dagflow')}",
            f"      DIRECT_DATABASE_URL: {_e('DIRECT_DATABASE_URL', 'postgresql://postgres:postgres@postgres:5432/dagflow')}",
            f"      CONTROL_DIRECT_DATABASE_URL: {_e('CONTROL_DIRECT_DATABASE_URL', 'postgresql://postgres:postgres@postgres:5432/dagflow_control')}",
            f"      WORKFLOW_DIRECT_DATABASE_URL: {_e('WORKFLOW_DIRECT_DATABASE_URL', f'postgresql://postgres:postgres@postgres:5432/{db_name}')}",
            f"      DBT_DBNAME: {db_name}",
            "      DAGSTER_HOME: /opt/dagster/dagster_home",
            "      DAGSTER_PG_URL: postgresql://postgres:postgres@postgres:5432/dagster",
            "      DBT_PROFILES_DIR: /workspace/dbt",
            f"      LANDING_ROOT_DIR: {landing}",
            f"      EXPORT_ROOT_DIR: {export}",
            f"      ANTHROPIC_API_KEY: {_e('ANTHROPIC_API_KEY')}",
        ]
        dagster_base_keys = {
            "APP_ENV",
            "DATABASE_URL",
            "DIRECT_DATABASE_URL",
            "CONTROL_DIRECT_DATABASE_URL",
            "WORKFLOW_DIRECT_DATABASE_URL",
            "DBT_DBNAME",
            "DAGSTER_HOME",
            "DAGSTER_PG_URL",
            "DBT_PROFILES_DIR",
            "LANDING_ROOT_DIR",
            "EXPORT_ROOT_DIR",
            "ANTHROPIC_API_KEY",
        }
        for env_key, env_val in wf.get("connector_env_vars", {}).items():
            if env_key not in dagster_base_keys:
                lines.append(f"      {env_key}: {env_val}")
        lines += [
            f"      WAREHOUSE_HOST: {_e('WAREHOUSE_HOST', 'sqlserver')}",
            f"      WAREHOUSE_PORT: {_e('WAREHOUSE_PORT', '1433')}",
            f"      WAREHOUSE_USER: {_e('WAREHOUSE_USER', 'sa')}",
            f"      WAREHOUSE_PASSWORD: {_e('WAREHOUSE_PASSWORD', 'Dagflow1!Strong')}",
            f"      WAREHOUSE_DATABASE: {_e('WAREHOUSE_DATABASE', 'dagflow_warehouse')}",
            "    depends_on:",
            "      postgres:",
            "        condition: service_healthy",
            "      pgbouncer:",
            "        condition: service_started",
            "    healthcheck:",
            '      test: ["CMD", "dagster", "api", "grpc-health-check", "-p", "4000"]',
            "      interval: 10s",
            "      timeout: 5s",
            "      retries: 10",
            "      start_period: 30s",
            "    volumes:",
            "      - .:/workspace",
            "      - dagster-home:/opt/dagster/dagster_home",
        ]

    # Per-workflow FastAPI services
    for idx, wf in enumerate(workflows):
        svc = f"api-{wf['name'].replace('_', '-')}"
        landing = f"/workspace/{wf['path']}/source_landing"
        export = f"/workspace/{wf['path']}/generated_exports"
        db_name = wf.get("db_name") or f"dagflow_{wf['name']}"
        api_port = 8001 + idx
        lines += [
            f"  {svc}:",
            "    build:",
            "      context: .",
            "      dockerfile: apps/api/Dockerfile",
            "    restart: unless-stopped",
            "    environment:",
            f"      APP_ENV: {_e('APP_ENV', 'local')}",
            f"      DATABASE_URL: postgresql://postgres:postgres@pgbouncer:6432/{db_name}",
            f"      DIRECT_DATABASE_URL: postgresql://postgres:postgres@postgres:5432/{db_name}",
            "      CONTROL_DATABASE_URL: postgresql://postgres:postgres@pgbouncer:6432/dagflow_control",
            "      CONTROL_DIRECT_DATABASE_URL: postgresql://postgres:postgres@postgres:5432/dagflow_control",
            f"      WORKFLOW_DATABASE_URLS: {wf['name']}=postgresql://postgres:postgres@pgbouncer:6432/{db_name}",
            f"      WORKFLOW_DIRECT_DATABASE_URLS: {wf['name']}=postgresql://postgres:postgres@postgres:5432/{db_name}",
            f"      BUSINESS_TIMEZONE: {_e('BUSINESS_TIMEZONE', 'UTC')}",
            f"      LANDING_ROOT_DIR: {landing}",
            f"      EXPORT_ROOT_DIR: {export}",
            "      DAGSTER_HOME: /opt/dagster/dagster_home",
            "      DAGSTER_PG_URL: postgresql://postgres:postgres@postgres:5432/dagster",
            "      DAGSTER_WEBSERVER_HOST: dagster-webserver",
            '      DAGSTER_WEBSERVER_PORT: "3000"',
            f"      ANTHROPIC_API_KEY: {_e('ANTHROPIC_API_KEY')}",
            f"      WAREHOUSE_HOST: {_e('WAREHOUSE_HOST', 'sqlserver')}",
            f"      WAREHOUSE_PORT: {_e('WAREHOUSE_PORT', '1433')}",
            f"      WAREHOUSE_USER: {_e('WAREHOUSE_USER', 'sa')}",
            f"      WAREHOUSE_PASSWORD: {_e('WAREHOUSE_PASSWORD', 'Dagflow1!Strong')}",
            f"      WAREHOUSE_DATABASE: {_e('WAREHOUSE_DATABASE', 'dagflow_warehouse')}",
        ]
        base_keys = {
            "APP_ENV",
            "DATABASE_URL",
            "DIRECT_DATABASE_URL",
            "CONTROL_DATABASE_URL",
            "CONTROL_DIRECT_DATABASE_URL",
            "WORKFLOW_DATABASE_URLS",
            "WORKFLOW_DIRECT_DATABASE_URLS",
            "BUSINESS_TIMEZONE",
            "LANDING_ROOT_DIR",
            "EXPORT_ROOT_DIR",
            "DAGSTER_HOME",
            "DAGSTER_PG_URL",
            "DAGSTER_WEBSERVER_HOST",
            "DAGSTER_WEBSERVER_PORT",
            "ANTHROPIC_API_KEY",
        }
        for env_key, env_val in wf.get("connector_env_vars", {}).items():
            if env_key not in base_keys:
                lines.append(f"      {env_key}: {env_val}")
        lines += [
            "    depends_on:",
            "      postgres:",
            "        condition: service_healthy",
            "      pgbouncer:",
            "        condition: service_started",
            "      dagster-webserver:",
            "        condition: service_started",
            "    ports:",
            f'      - "{api_port}:8000"',
            "    volumes:",
            "      - .:/workspace",
            "      - dagster-home:/opt/dagster/dagster_home",
        ]

    lines.append("")
    return "\n".join(lines)


def api_address(workflow: dict) -> str:
    """The API of a workflow, by the name of its service and its port."""
    return f"api-{workflow['name'].replace('_', '-')}:8000"


def default_api_workflow(workflows: list[dict]) -> dict | None:
    """The workflow whose API answers what belongs to no workflow.

    It is the one that sets serves_global_routes. Without one, it is the first,
    which is all an installation of a single workflow needs.
    """
    flagged = [wf for wf in workflows if wf.get("serves_global_routes")]
    if len(flagged) > 1:
        names = ", ".join(wf["name"] for wf in flagged)
        raise ValueError(f"serves_global_routes is set by more than one workflow: {names}")
    if flagged:
        return flagged[0]
    return workflows[0] if workflows else None


def generate_nginx_upstreams(workflows: list[dict]) -> str:
    default = default_api_workflow(workflows)
    default_address = api_address(default) if default else "api-default:8000"
    width = max([len(wf["name"]) for wf in workflows] + [len("default")])
    lines = [
        "# Generated by ops/scripts/compile_manifests.py — do not edit manually.",
        "# Edit workflow.yaml in the workflow directory, then run: make sync-config",
        "",
        "# Each value is the address of an API by the name of its service. nginx looks",
        "# the name up when a request needs it, through the resolver of nginx.conf,",
        "# and again a few seconds later: an API that restarted or was built again is",
        "# found at its new address. An upstream block would keep the address the",
        "# name had when nginx started.",
        "map $pipeline_code $workflow_upstream {",
    ]
    for wf in workflows:
        lines.append(f"    {wf['name']:<{width}}  {api_address(wf)};")
    lines += [
        f"    {'default':<{width}}  {default_address};",
        "}",
        "",
        "# The API that answers the routes that belong to no workflow: the workflow",
        "# that sets serves_global_routes in its workflow.yaml.",
        "map $host $default_upstream {",
        f"    default  {default_address};",
        "}",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    manifest_paths = discover_manifests()
    if not manifest_paths:
        print("No workflow manifests found in workflows/*/workflow.yaml")
        sys.exit(1)

    manifests: list[WorkflowManifest] = []
    for p in manifest_paths:
        m = load_manifest(p)
        manifests.append(m)
        print(f"  validated {p.relative_to(REPO_ROOT)}")

    workflow_dicts = [json.loads(m.model_dump_json()) for m in manifests]

    config_json = emit_config_json(manifests, manifest_paths)
    CONFIG_PATH.write_text(config_json, encoding="utf-8")
    print(f"  wrote {CONFIG_PATH.relative_to(REPO_ROOT)}")

    compiled_steps = emit_compiled_steps(manifests)
    COMPILED_STEPS_PATH.write_text(compiled_steps, encoding="utf-8")
    print(f"  wrote {COMPILED_STEPS_PATH.relative_to(REPO_ROOT)}")

    dbt_yml = generate_dbt_project(workflow_dicts)
    DBT_PROJECT_PATH.write_text(dbt_yml)
    print(f"  wrote {DBT_PROJECT_PATH.relative_to(REPO_ROOT)}")

    workspace_yml = generate_workspace(workflow_dicts)
    WORKSPACE_PATH.write_text(workspace_yml)
    print(f"  wrote {WORKSPACE_PATH.relative_to(REPO_ROOT)}")

    compose_override = generate_compose_override(workflow_dicts)
    COMPOSE_OVERRIDE_PATH.write_text(compose_override)
    print(f"  wrote {COMPOSE_OVERRIDE_PATH.relative_to(REPO_ROOT)}")

    nginx_upstreams = generate_nginx_upstreams(workflow_dicts)
    NGINX_UPSTREAMS_PATH.write_text(nginx_upstreams)
    print(f"  wrote {NGINX_UPSTREAMS_PATH.relative_to(REPO_ROOT)}")

    print(f"compile-manifests complete — {len(manifests)} workflow(s) compiled.")


if __name__ == "__main__":
    main()
