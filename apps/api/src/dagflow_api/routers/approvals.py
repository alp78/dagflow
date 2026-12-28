from __future__ import annotations

import logging
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from dagflow_dagster.workflow_config import dataset_codes_for_pipeline
from fastapi import APIRouter, Depends, HTTPException, Query

from dagflow_api.dependencies import get_current_user, get_repository, get_session_id
from dagflow_api.event_types import SseEventType as E
from dagflow_api.events import broadcast_all, publish
from dagflow_api.repository import DagflowRepository
from dagflow_api.schemas import ApproveRequest, RejectRequest

logger = logging.getLogger(__name__)

# The action an approval rule can gate, and what a request for it covers when
# it is not one dataset: every dataset of the pipeline.
VALIDATE_EXPORT = "validate_export"
WORKSPACE_SCOPE = "*"

router = APIRouter(prefix="/approvals", tags=["approvals"])


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (int, float, bool, str)):
        return value
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    return str(value)


def _safe_rows(rows: list[dict]) -> list[dict]:
    return [_json_safe(r) for r in rows]


@router.get("/pending")
def list_pending_approvals(
    run_id: str = Query(...),
    pipeline_code: str = Query(...),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return _safe_rows(repository.get_pending_approvals(run_id, pipeline_code))


@router.get("/history")
def list_approval_history(
    run_id: str = Query(...),
    pipeline_code: str = Query(...),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict]:
    return _safe_rows(repository.get_approval_history(run_id, pipeline_code))


@router.post("/approve")
def approve_request(
    body: ApproveRequest,
    pipeline_code: str = Query(...),
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict:
    try:
        result = repository.record_approval_decision(pipeline_code, body.approval_id, current_user)
    except Exception as exc:
        msg = str(exc)
        if "not found" in msg or "not pending" in msg or "Cannot approve own" in msg:
            raise HTTPException(status_code=409, detail=msg) from exc
        raise

    broadcast_all(
        {
            "type": E.APPROVAL_DECIDED,
            "_sid": session_id,
            "pipeline_code": pipeline_code,
            "approval_id": body.approval_id,
            "decided_by": current_user,
            "level_number": result.get("level_number"),
            "levels_completed": result.get("levels_completed"),
            "levels_required": result.get("levels_required"),
            "approval_status": result.get("approval_status"),
        }
    )

    if result.get("approval_status") == "approved":
        broadcast_all(
            {
                "type": E.APPROVAL_COMPLETED,
                "_sid": session_id,
                "pipeline_code": pipeline_code,
                "approval_id": body.approval_id,
                "review_row_id": result.get("review_row_id"),
                "column_name": result.get("column_name"),
                "approval_status": "approved",
            }
        )
        if result.get("approval_type") == "action" and result.get("operation") == VALIDATE_EXPORT:
            result["workflow"] = _run_approved_validation(
                repository, pipeline_code, body.approval_id, current_user, session_id
            )

    return result


def _run_approved_validation(
    repository: DagflowRepository,
    pipeline_code: str,
    approval_id: int,
    approver: str,
    session_id: str,
) -> dict:
    """Carry out the validation that an approved request asked for.

    The validation routes open the request in place of the validation, so the
    last approval is what has to run it. Nothing did: the request reached
    `approved`, the data stayed where it was, and asking again opened a second
    request. A request for the workspace validates every dataset of the
    pipeline, in the order the direct route takes them. The validation is
    recorded under the person who asked.
    """
    asked = repository.get_approval_request_with_date(pipeline_code, approval_id)
    workspace = asked["dataset_code"] == WORKSPACE_SCOPE
    dataset_codes = (
        dataset_codes_for_pipeline(pipeline_code) if workspace else [asked["dataset_code"]]
    )
    workflow_payload: dict = {}
    try:
        for dataset_code in dataset_codes:
            workflow_payload = repository.call_workflow_action(
                "validate_dataset",
                {
                    "pipeline_code": pipeline_code,
                    "dataset_code": dataset_code,
                    "run_id": asked["run_id"],
                    "business_date": asked["business_date"],
                    "actor": asked["requested_by"],
                    "notes": asked.get("reason") or f"Validated after approval by {approver}",
                },
            )
    except PermissionError as error:
        raise HTTPException(
            status_code=409,
            detail=f"The request is approved, but the validation could not run: {error}",
        ) from error
    if workspace:
        broadcast_all(
            {
                "type": E.WORKSPACE_APPROVED,
                "_sid": session_id,
                "changed_by": asked["requested_by"],
                "pipeline_code": pipeline_code,
                "business_date": str(asked["business_date"]),
                "run_id": str(asked["run_id"]),
            }
        )
    else:
        broadcast_all(
            {
                "type": E.DATASET_VALIDATED,
                "_sid": session_id,
                "changed_by": asked["requested_by"],
                "dataset_code": asked["dataset_code"],
            }
        )
    return workflow_payload


@router.post("/reject")
def reject_request(
    body: RejectRequest,
    pipeline_code: str = Query(...),
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict:
    try:
        result = repository.record_rejection_decision(
            pipeline_code, body.approval_id, current_user, body.reason
        )
    except Exception as exc:
        msg = str(exc)
        if "not found" in msg or "not pending" in msg or "Cannot reject own" in msg:
            raise HTTPException(status_code=409, detail=msg) from exc
        raise

    approval_type = result.get("approval_type")
    review_table = result.get("review_table")
    review_row_id = result.get("review_row_id")

    if approval_type == "field" and review_table and review_row_id is not None:
        old_value = result.get("old_value")
        column_name = result.get("column_name")
        if column_name and old_value is not None:
            try:
                repository.revert_field_edit(
                    review_table,
                    review_row_id,
                    column_name,
                    old_value,
                    current_user,
                )
            except Exception:
                logger.warning(
                    "Failed to revert field edit for rejected approval %s",
                    body.approval_id,
                    exc_info=True,
                )

    broadcast_all(
        {
            "type": E.APPROVAL_REJECTED,
            "_sid": session_id,
            "pipeline_code": pipeline_code,
            "approval_id": body.approval_id,
            "rejected_by": current_user,
            "approval_type": approval_type,
            "review_table": review_table,
            "review_row_id": review_row_id,
            "column_name": result.get("column_name"),
            "approval_status": "rejected",
            "reason": body.reason,
        }
    )

    if review_table and review_row_id is not None and approval_type == "field":
        publish(
            review_table,
            {
                "type": E.CELL_EDIT,
                "_sid": session_id,
                "changed_by": current_user,
                "review_table": review_table,
                "row_id": review_row_id,
                "column": result.get("column_name"),
            },
        )

    return result


@router.get("/config")
def get_approval_config(
    pipeline_code: str = Query(...),
) -> dict:
    from dagflow_dagster.workflow_config import approval_rules_for_pipeline

    return approval_rules_for_pipeline(pipeline_code)
