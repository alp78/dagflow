from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Query

from dagflow_api.dependencies import get_current_user, get_repository, get_session_id
from dagflow_api.event_types import SseEventType as E
from dagflow_api.events import broadcast_all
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
        raise HTTPException(
            503, detail=f"Pipeline service unavailable: {type(exc).__name__}"
        ) from exc


@router.post("/{pipeline_code}/activate")
def activate_pipeline(
    pipeline_code: str,
    request: PipelineToggleRequest,  # noqa: ARG001  required body, no field read
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    changed_by = current_user
    result = repository.set_pipeline_enabled(pipeline_code, True, changed_by)
    broadcast_all(
        {
            "type": E.PIPELINE_TOGGLED,
            "_sid": session_id,
            "pipeline_code": pipeline_code,
            "enabled": True,
            "changed_by": changed_by,
        }
    )
    return result


@router.post("/{pipeline_code}/deactivate")
def deactivate_pipeline(
    pipeline_code: str,
    request: PipelineToggleRequest,  # noqa: ARG001  required body, no field read
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    changed_by = current_user
    result = repository.set_pipeline_enabled(pipeline_code, False, changed_by)
    broadcast_all(
        {
            "type": E.PIPELINE_TOGGLED,
            "_sid": session_id,
            "pipeline_code": pipeline_code,
            "enabled": False,
            "changed_by": changed_by,
        }
    )
    return result
