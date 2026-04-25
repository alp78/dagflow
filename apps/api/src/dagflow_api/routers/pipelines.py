from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Query

from dagflow_api.dependencies import get_current_user, get_repository
from dagflow_api.repository import DagflowRepository
from dagflow_api.schemas import PipelineToggleRequest, PipelineView

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/pipelines", tags=["pipelines"])


@router.get("", response_model=list[PipelineView])
def list_pipelines(
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[PipelineView]:
    if not pipeline_code:
        from dagflow_api.config import get_settings
        served = get_settings().served_workflow_codes()
        if len(served) == 1:
            pipeline_code = served[0]
    try:
        return repository.list_pipelines(pipeline_code)
    except Exception as exc:
        logger.exception("Failed to load pipelines")
        raise HTTPException(503, detail=f"Pipeline service unavailable: {type(exc).__name__}") from exc


@router.post("/{pipeline_code}/activate")
def activate_pipeline(
    pipeline_code: str,
    request: PipelineToggleRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
) -> dict[str, object]:
    changed_by = current_user
    return repository.set_pipeline_enabled(pipeline_code, True, changed_by)


@router.post("/{pipeline_code}/deactivate")
def deactivate_pipeline(
    pipeline_code: str,
    request: PipelineToggleRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
) -> dict[str, object]:
    changed_by = current_user
    return repository.set_pipeline_enabled(pipeline_code, False, changed_by)
