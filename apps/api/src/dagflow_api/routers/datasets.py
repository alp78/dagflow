from __future__ import annotations

import logging
import re
from pathlib import Path

import yaml
from dagflow_dagster.workflow_config import load_config
from fastapi import APIRouter, Depends, HTTPException, Query
from starlette.responses import Response

from dagflow_api.dependencies import get_repository
from dagflow_api.repository import DagflowRepository
from dagflow_api.schema_diagram import generate_schema_svg
from dagflow_api.schemas import DatasetProfile, DatasetSnapshot, PipelineAssetState

logger = logging.getLogger(__name__)


def _find_repo_root() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / "config.json").exists():
            return parent
    return Path("/workspace")


router = APIRouter(prefix="/datasets", tags=["datasets"])


@router.get("/datasets")
def list_datasets(pipeline_code: str = Query(default="")) -> list[dict]:
    if not pipeline_code:
        from dagflow_api.config import get_settings

        served = get_settings().served_workflow_codes()
        if len(served) == 1:
            pipeline_code = served[0]
    cfg = load_config()
    result: list[dict] = []
    for wf in cfg.get("workflows", []):
        if pipeline_code and wf["name"] != pipeline_code:
            continue
        calendar_code = wf.get("calendar_code", "")
        for ds in wf.get("datasets", []):
            result.append(
                {
                    "dataset_code": ds["dataset_code"],
                    "label": ds["dataset_code"].replace("_", " ").title(),
                    "pipeline_code": wf["name"],
                    "review_table": ds.get("review_table", ""),
                    "row_id_column": ds.get("row_id_column", "review_row_id"),
                    "display_column": ds.get("display_column", ""),
                    "label_column": ds.get("label_column", ""),
                    "requires_approval_of": ds.get("requires_approval_of"),
                    "parent_fk_column": ds.get("parent_fk_column"),
                    "calendar_code": calendar_code,
                    "context_columns": ds.get("context_columns", []),
                    "supports_soft_delete": ds.get("supports_soft_delete", False),
                    "review_order_by": ds.get("review_order_by", "review_row_id"),
                    "dbt_model_names": ds.get("dbt_model_names", []),
                }
            )
    return result


@router.get("/universes")
def list_universes(pipeline_code: str = Query(default="")) -> list[dict]:
    if not pipeline_code:
        from dagflow_api.config import get_settings

        served = get_settings().served_workflow_codes()
        if len(served) == 1:
            pipeline_code = served[0]
    cfg = load_config()
    result: list[dict] = []
    for wf in cfg.get("workflows", []):
        if pipeline_code and wf["name"] != pipeline_code:
            continue
        universes = wf.get("universes", {})
        if not universes:
            result.append(
                {
                    "universe_code": "default",
                    "label": "All",
                    "pipeline_code": wf["name"],
                    "parent": None,
                    "member_count": 0,
                }
            )
        else:
            for code, udef in universes.items():
                result.append(
                    {
                        "universe_code": code,
                        "label": udef.get("label", code),
                        "pipeline_code": wf["name"],
                        "parent": udef.get("parent"),
                        "member_count": udef.get("member_count", 0),
                    }
                )
    return result


@router.get("/current/{dataset_code}", response_model=DatasetSnapshot)
def get_dataset_snapshot(
    dataset_code: str,
    repository: DagflowRepository = Depends(get_repository),
) -> DatasetSnapshot:
    try:
        return repository.get_dataset_snapshot(dataset_code)
    except Exception as exc:
        logger.exception("Failed to load dataset snapshot for %s", dataset_code)
        raise HTTPException(
            503, detail=f"Dataset service unavailable: {type(exc).__name__}"
        ) from exc


@router.get("/data-profile/{dataset_code}", response_model=DatasetProfile)
def get_data_profile(
    dataset_code: str,
    repository: DagflowRepository = Depends(get_repository),
) -> DatasetProfile:
    try:
        return repository.get_dataset_profile(dataset_code)
    except Exception as exc:
        logger.exception("Failed to load data profile for %s", dataset_code)
        raise HTTPException(
            503, detail=f"Dataset service unavailable: {type(exc).__name__}"
        ) from exc


@router.get("/asset-state/{pipeline_code}", response_model=PipelineAssetState)
def get_asset_state(
    pipeline_code: str,
    repository: DagflowRepository = Depends(get_repository),
) -> PipelineAssetState:
    try:
        return repository.get_pipeline_asset_state(pipeline_code)
    except Exception as exc:
        logger.exception("Failed to load asset state for %s", pipeline_code)
        raise HTTPException(
            503, detail=f"Dataset service unavailable: {type(exc).__name__}"
        ) from exc


@router.get("/schema-diagram/{pipeline_code}")
def get_schema_diagram(
    pipeline_code: str,
    repository: DagflowRepository = Depends(get_repository),
) -> Response:
    try:
        svg = generate_schema_svg(repository.database, pipeline_code)
    except Exception as exc:
        logger.exception("Failed to generate schema diagram for %s", pipeline_code)
        raise HTTPException(
            503, detail=f"Dataset service unavailable: {type(exc).__name__}"
        ) from exc
    return Response(content=svg, media_type="image/svg+xml")


@router.get("/dbt-models/{pipeline_code}")
def get_dbt_models(pipeline_code: str) -> list[dict[str, str]]:
    cfg = load_config()
    root = _find_repo_root()
    result: list[dict[str, str]] = []
    for wf in cfg.get("workflows", []):
        if wf["name"] != pipeline_code:
            continue
        models_dir = root / wf["path"] / "dbt" / "models"
        if not models_dir.is_dir():
            break
        for sql_file in sorted(models_dir.glob("*.sql")):
            result.append(
                {
                    "name": sql_file.stem,
                    "sql": sql_file.read_text(),
                }
            )
        break
    return result


def _parse_dbt_relation(model_sql: str, model_name: str) -> str:
    m = re.search(r"\{\{\s*config\(([^)]+)\)\s*\}\}", model_sql)
    if not m:
        return model_name
    config_str = m.group(1)
    schema_m = re.search(r"schema\s*=\s*['\"]([^'\"]+)['\"]", config_str)
    alias_m = re.search(r"alias\s*=\s*['\"]([^'\"]+)['\"]", config_str)
    schema = schema_m.group(1) if schema_m else "public"
    alias = alias_m.group(1) if alias_m else model_name
    return f"{schema}.{alias}"


_TEST_SQL_TEMPLATES = {
    "not_null": "SELECT *\nFROM {relation}\nWHERE {column} IS NULL",
    "unique": (
        "SELECT\n    {column},\n    count(*) AS n_records\n"
        "FROM {relation}\nGROUP BY {column}\nHAVING count(*) > 1"
    ),
}


@router.get("/dbt-tests/{pipeline_code}")
def get_dbt_tests(pipeline_code: str) -> list[dict[str, str]]:
    cfg = load_config()
    root = _find_repo_root()
    result: list[dict[str, str]] = []
    for wf in cfg.get("workflows", []):
        if wf["name"] != pipeline_code:
            continue
        models_dir = root / wf["path"] / "dbt" / "models"
        schema_file = models_dir / "schema.yml"
        if not schema_file.is_file():
            break
        relation_map: dict[str, str] = {}
        for sql_file in models_dir.glob("*.sql"):
            relation_map[sql_file.stem] = _parse_dbt_relation(sql_file.read_text(), sql_file.stem)
        schema = yaml.safe_load(schema_file.read_text()) or {}
        for model in schema.get("models", []):
            model_name = model["name"]
            relation = relation_map.get(model_name, model_name)
            for col in model.get("columns", []):
                col_name = col["name"]
                for test in col.get("data_tests", []):
                    if isinstance(test, str):
                        test_type = test
                        severity = "error"
                    elif isinstance(test, dict):
                        test_type = next(iter(test))
                        test_cfg = test[test_type]
                        severity = (
                            test_cfg.get("config", {}).get("severity", "error")
                            if isinstance(test_cfg, dict)
                            else "error"
                        )
                    else:
                        continue
                    template = _TEST_SQL_TEMPLATES.get(test_type)
                    sql = (
                        template.format(relation=relation, column=col_name)
                        if template
                        else f"-- {test_type} test on {relation}.{col_name}"
                    )
                    result.append(
                        {
                            "name": f"{test_type}_{model_name}_{col_name}",
                            "model": model_name,
                            "column": col_name,
                            "test_type": test_type,
                            "severity": severity,
                            "sql": sql,
                        }
                    )
        break
    return result
