from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter, Depends
from starlette.responses import Response

from dagflow_api.dependencies import get_repository
from dagflow_api.repository import DagflowRepository
from dagflow_api.schema_diagram import generate_schema_svg
from dagflow_api.schemas import DashboardDataProfile, DashboardDatasetSnapshot, PipelineAssetState
from dagflow_dagster.workflow_config import load_config


def _find_repo_root() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / "config.json").exists():
            return parent
    return Path("/workspace")

router = APIRouter(prefix="/dashboard", tags=["dashboard"])


@router.get("/datasets")
def list_datasets() -> list[dict]:
    cfg = load_config()
    result: list[dict] = []
    for wf in cfg.get("workflows", []):
        calendar_code = wf.get("calendar_code", "")
        for ds in wf.get("datasets", []):
            result.append({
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
            })
    return result


@router.get("/current/{dataset_code}", response_model=DashboardDatasetSnapshot)
def get_dashboard_snapshot(
    dataset_code: str,
    repository: DagflowRepository = Depends(get_repository),
) -> DashboardDatasetSnapshot:
    return repository.get_dashboard_dataset_snapshot(dataset_code)


@router.get("/data-profile/{dataset_code}", response_model=DashboardDataProfile)
def get_data_profile(
    dataset_code: str,
    repository: DagflowRepository = Depends(get_repository),
) -> DashboardDataProfile:
    return repository.get_dashboard_data_profile(dataset_code)


@router.get("/asset-state/{pipeline_code}", response_model=PipelineAssetState)
def get_asset_state(
    pipeline_code: str,
    repository: DagflowRepository = Depends(get_repository),
) -> PipelineAssetState:
    return repository.get_pipeline_asset_state(pipeline_code)


@router.get("/schema-diagram/{pipeline_code}")
def get_schema_diagram(
    pipeline_code: str,
    repository: DagflowRepository = Depends(get_repository),
) -> Response:
    svg = generate_schema_svg(repository.database, pipeline_code)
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
            result.append({
                "name": sql_file.stem,
                "sql": sql_file.read_text(),
            })
        break
    return result
