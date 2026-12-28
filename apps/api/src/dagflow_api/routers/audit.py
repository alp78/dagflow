from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Query

from dagflow_api.dependencies import get_current_user, get_repository, get_session_id
from dagflow_api.event_types import SseEventType as E
from dagflow_api.events import broadcast_all
from dagflow_api.repository import DagflowRepository
from dagflow_api.schemas import AuditArtifactPage, AuditBundleSummary, AuditDateEntry

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/audit", tags=["audit"])


def _auto_pipeline_code(pipeline_code: str) -> str:
    if not pipeline_code:
        from dagflow_api.config import get_settings

        served = get_settings().served_workflow_codes()
        if len(served) == 1:
            return served[0]
    return pipeline_code


@router.get("/dates", response_model=list[AuditDateEntry])
def list_dates(
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return repository.list_audit_dates(_auto_pipeline_code(pipeline_code))


@router.get("/bundles/{business_date}", response_model=list[AuditBundleSummary])
def list_bundles_for_date(
    business_date: str,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return repository.list_audit_bundles_for_date(business_date, _auto_pipeline_code(pipeline_code))


@router.get("/bundles/{business_date}/{run_id}/manifest")
def get_manifest(
    run_id: str,
    repository: DagflowRepository = Depends(get_repository),
) -> dict:
    try:
        return repository.get_audit_manifest(run_id)
    except FileNotFoundError as e:
        raise HTTPException(
            status_code=404, detail=f"Manifest not found for run {run_id}: {e}"
        ) from e


@router.get(
    "/bundles/{business_date}/{run_id}/artifact/{artifact_key}",
    response_model=AuditArtifactPage,
)
def get_artifact_page(
    run_id: str,
    artifact_key: str,
    limit: int = Query(default=500, ge=1, le=2000),
    offset: int = Query(default=0, ge=0),
    repository: DagflowRepository = Depends(get_repository),
) -> dict:
    try:
        return repository.get_audit_artifact_page(run_id, artifact_key, limit, offset)
    except KeyError as e:
        raise HTTPException(
            status_code=404, detail=f"Artifact '{artifact_key}' not found for run {run_id}: {e}"
        ) from e
    except FileNotFoundError as e:
        raise HTTPException(
            status_code=404, detail=f"Artifact file not found for run {run_id}: {e}"
        ) from e
    except RuntimeError as e:
        raise HTTPException(
            status_code=500, detail=f"Failed to read artifact '{artifact_key}': {e}"
        ) from e


@router.get("/review-actions/{run_id}")
def get_review_actions(
    run_id: str,
    pipeline_code: str = Query(default=""),
    status: str = Query(default="all"),
    limit: int = Query(default=500),
    offset: int = Query(default=0),
    dataset_code: str | None = Query(default=None),
    repository: DagflowRepository = Depends(get_repository),
) -> dict:
    return repository.get_review_actions_page(
        run_id,
        pipeline_code,
        status_filter=status,
        limit=limit,
        offset=offset,
        dataset_code=dataset_code,
    )


@router.get("/row-action-history/{run_id}/{review_table}/{row_id}")
def get_row_action_history(
    run_id: str,
    review_table: str,
    row_id: int,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return repository.get_row_action_history(
        run_id, review_table, row_id, pipeline_code=pipeline_code
    )


@router.get("/pipeline-metrics/{run_id}")
def get_pipeline_metrics(
    run_id: str,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return repository.get_pipeline_metrics(run_id, pipeline_code)


@router.get("/pipeline-steps/{run_id}")
def get_pipeline_steps(
    run_id: str,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return repository.get_pipeline_steps(run_id, pipeline_code)


@router.get("/run-lineage/{run_id}")
def get_run_lineage(
    run_id: str,
    dataset_code: str | None = Query(default=None),
    repository: DagflowRepository = Depends(get_repository),
) -> dict:
    return repository.get_run_lineage_summary(run_id, dataset_code=dataset_code)


@router.get("/workflow-events/{run_id}")
def get_workflow_events(
    run_id: str,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return repository.get_workflow_events(run_id, pipeline_code)


@router.get("/row-action-counts/{run_id}")
def get_row_action_counts(
    run_id: str,
    dataset_code: str | None = Query(default=None),
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> dict[str, int]:
    return repository.get_row_action_counts(
        run_id, dataset_code=dataset_code, pipeline_code=pipeline_code
    )


@router.get("/review-change-report/{run_id}")
def get_review_change_report(
    run_id: str,
    status: str = Query(default="all"),
    limit: int = Query(default=10, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    dataset_code: str | None = Query(default=None),
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> dict:
    return repository.get_review_change_report(
        run_id,
        status_filter=status,
        limit=limit,
        offset=offset,
        dataset_code=dataset_code,
        pipeline_code=pipeline_code,
    )


@router.delete("/bundles/{business_date}")
def delete_export_files(
    business_date: str,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    result = repository.delete_export_files_for_date(business_date)
    repository.log_action(
        action_name="delete_export_bundle",
        action_status="deleted",
        actor=current_user,
        event_payload={"business_date": business_date},
        notes=f"Export bundle for {business_date} deleted",
    )
    broadcast_all(
        {
            "type": E.EXPORTS_DELETED,
            "_sid": session_id,
            "changed_by": current_user,
            "business_date": business_date,
        }
    )
    return result
