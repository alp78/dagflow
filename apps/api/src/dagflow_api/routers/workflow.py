from __future__ import annotations

from typing import TYPE_CHECKING, cast
from uuid import UUID

from dagflow_dagster.runner import (
    heal_dagster_state,
    launch_pipeline_for_date,
    reset_workbench,
    run_pipeline_for_date,
)
from dagflow_dagster.workflow_config import (
    all_pipeline_codes,
    dataset_codes_for_pipeline,
    sources_for_pipeline,
)
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import FileResponse

from dagflow_api.dependencies import get_current_user, get_repository, get_session_id
from dagflow_api.event_types import SseEventType as E
from dagflow_api.events import broadcast_all
from dagflow_api.repository import DagflowRepository
from dagflow_api.routers.approvals import VALIDATE_EXPORT, WORKSPACE_SCOPE
from dagflow_api.schemas import (
    LegacyResetRequest,
    LoadDateLaunchResponse,
    LoadDateRequest,
    PipelineExecutionStatusResponse,
    WorkbenchResetRequest,
    WorkflowActionRequest,
    WorkflowValidationResponse,
    WorkspaceApprovalRequest,
)

if TYPE_CHECKING:
    from dagflow_dagster.resources import ControlPlaneResource

router = APIRouter(prefix="/workflow", tags=["workflow"])


def _validate_export_rule(pipeline_code: str) -> dict | None:
    """The approval rule on validating and exporting, when the pipeline has one."""
    from dagflow_dagster.workflow_config import approval_rules_for_pipeline

    action_rules = approval_rules_for_pipeline(pipeline_code).get("action_approvals", [])
    return next((r for r in action_rules if r.get("action") == VALIDATE_EXPORT), None)


def _refuse_while_approvals_are_pending(
    repository: DagflowRepository, run_id: object, pipeline_code: str
) -> None:
    pending_count = repository.count_pending_approvals(str(run_id), pipeline_code)
    if pending_count > 0:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot validate: {pending_count} approval(s) pending",
        )


def _request_validation_approval(
    repository: DagflowRepository,
    rule: dict,
    *,
    pipeline_code: str,
    run_id: object,
    scope: str,
    dataset_codes: list[str],
    notes: str | None,
    requested_by: str,
    session_id: str,
) -> dict[str, object]:
    """Open the approval request that stands in for a validation.

    `scope` is what the request covers: one dataset code, or WORKSPACE_SCOPE
    for every dataset of the pipeline. The last approval carries it out, in
    routers/approvals.py.
    """
    if rule.get("reason_required") and not (notes or "").strip():
        what = "the workspace" if scope == WORKSPACE_SCOPE else "this dataset"
        raise HTTPException(
            status_code=422,
            detail={
                "error_code": "reason_required",
                "message": f"A reason is required to validate and export {what}.",
            },
        )
    # The checks the validation itself starts with, so that nobody is asked to
    # approve a request that could never be carried out.
    run = UUID(str(run_id))
    try:
        for dataset_code in dataset_codes:
            repository.ensure_current_review_snapshot(dataset_code, run)
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    approval_id = repository.create_action_approval(
        pipeline_code=pipeline_code,
        run_id=str(run),
        dataset_code=scope,
        operation=VALIDATE_EXPORT,
        reason=notes,
        requested_by=requested_by,
        levels_required=rule["levels"],
    )
    broadcast_all(
        {
            "type": E.APPROVAL_REQUESTED,
            "_sid": session_id,
            "pipeline_code": pipeline_code,
            "approval_id": approval_id,
            "approval_type": "action",
            "review_row_id": None,
            "column_name": None,
            "operation": VALIDATE_EXPORT,
            "requested_by": requested_by,
            "levels_required": rule["levels"],
            "levels_completed": 0,
        }
    )
    return {
        "workflow": {"approval_id": approval_id, "approval_pending": True},
        "export_launch": None,
    }


@router.post("/validate", response_model=WorkflowValidationResponse)
def validate_dataset(
    request: WorkflowActionRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    _refuse_while_approvals_are_pending(repository, request.run_id, request.pipeline_code)

    validate_rule = _validate_export_rule(request.pipeline_code)
    if validate_rule is not None:
        return _request_validation_approval(
            repository,
            validate_rule,
            pipeline_code=request.pipeline_code,
            run_id=request.run_id,
            scope=request.dataset_code,
            dataset_codes=[request.dataset_code],
            notes=request.notes,
            requested_by=current_user,
            session_id=session_id,
        )

    payload = request.model_dump()
    payload["actor"] = current_user
    try:
        workflow_payload = repository.call_workflow_action("validate_dataset", payload)
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    broadcast_all(
        {
            "type": E.DATASET_VALIDATED,
            "_sid": session_id,
            "changed_by": payload["actor"],
            "dataset_code": payload.get("dataset_code", ""),
        }
    )
    return {
        "workflow": workflow_payload,
        "export_launch": None,
    }


@router.post("/validate-workspace")
def validate_full_workspace(
    request: WorkspaceApprovalRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    actor = current_user
    run_id = request.run_id
    if not run_id:
        state = repository.get_current_pipeline_run(request.pipeline_code)
        run_id = state["last_run_id"]
    dataset_codes = dataset_codes_for_pipeline(request.pipeline_code)
    if not dataset_codes:
        raise HTTPException(
            status_code=404,
            detail=f"Pipeline '{request.pipeline_code}' has no dataset to validate.",
        )

    # The gate /workflow/validate has always had. This is the route the review
    # screen calls, and it passed neither check: a workspace was validated and
    # exported with approvals still pending, and without the approval its own
    # manifest requires for exactly that.
    _refuse_while_approvals_are_pending(repository, run_id, request.pipeline_code)
    validate_rule = _validate_export_rule(request.pipeline_code)
    if validate_rule is not None:
        return _request_validation_approval(
            repository,
            validate_rule,
            pipeline_code=request.pipeline_code,
            run_id=run_id,
            scope=WORKSPACE_SCOPE,
            dataset_codes=dataset_codes,
            notes=request.notes,
            requested_by=current_user,
            session_id=session_id,
        )

    result: dict[str, object] = {}
    try:
        for dataset_code in dataset_codes:
            result = repository.call_workflow_action(
                "validate_dataset",
                {
                    "pipeline_code": request.pipeline_code,
                    "dataset_code": dataset_code,
                    "run_id": run_id,
                    "business_date": request.business_date,
                    "actor": actor,
                    "notes": request.notes or "Workspace approved from unified review",
                },
            )
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    broadcast_all(
        {
            "type": E.WORKSPACE_APPROVED,
            "_sid": session_id,
            "changed_by": actor,
            "pipeline_code": request.pipeline_code,
            "business_date": str(request.business_date),
            "run_id": str(run_id) if run_id else "",
        }
    )
    return {"workflow": result, "export_launch": None}


@router.post("/load-date")
def load_pipeline_for_date(request: LoadDateRequest) -> dict[str, object]:
    try:
        return run_pipeline_for_date(request.pipeline_code, request.business_date)
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@router.post("/load-date/launch", response_model=LoadDateLaunchResponse)
def launch_pipeline_load_for_date(
    request: LoadDateRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    active = repository.get_active_capture_date(request.pipeline_code)
    if active and active != request.business_date:
        raise HTTPException(
            status_code=409,
            detail=f"Active capture date is {active}. Cannot load a different date.",
        )
    try:
        result = launch_pipeline_for_date(
            request.pipeline_code, request.business_date, universe_code=request.universe_code
        )
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    actor = current_user
    run_ids = [str(rid) for rid in (result.get("run_ids") or [])]
    repository.log_action(
        action_name="launch_pipeline_load",
        action_status="launched",
        actor=actor,
        pipeline_code=request.pipeline_code,
        dataset_code=request.dataset_code,
        business_date=request.business_date,
        event_payload={"run_ids": run_ids},
    )
    broadcast_all(
        {
            "type": E.PIPELINE_LAUNCHED,
            "_sid": session_id,
            "changed_by": actor,
            "business_date": str(request.business_date),
            "run_ids": run_ids,
            "pipeline_code": request.pipeline_code,
            "universe_code": request.universe_code,
        }
    )
    return result


@router.get("/execution-status", response_model=PipelineExecutionStatusResponse)
def get_pipeline_execution_status(
    run_ids: str,
    relations: str | None = None,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> PipelineExecutionStatusResponse:
    parsed_run_ids = [UUID(item) for item in run_ids.split(",") if item]
    relation_map: dict[UUID, str] = {}
    if relations:
        for relation_entry in relations.split(","):
            if not relation_entry or ":" not in relation_entry:
                continue
            run_id_raw, relation = relation_entry.split(":", 1)
            relation_map[UUID(run_id_raw)] = relation
    return repository.get_pipeline_execution_status(
        parsed_run_ids, relation_map, pipeline_code=pipeline_code
    )


@router.get("/export-artifacts/{run_id}/{artifact_name:path}")
def open_export_artifact(
    run_id: UUID,
    artifact_name: str,
    repository: DagflowRepository = Depends(get_repository),
) -> FileResponse:
    try:
        artifact_path = repository.get_export_artifact_path(run_id, artifact_name)
    except KeyError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except FileNotFoundError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    return FileResponse(path=artifact_path, filename=artifact_path.name)


@router.post("/capture-sources")
def capture_sources_for_date(
    request: LoadDateRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    from dagflow_dagster.resources import build_resources

    actor = current_user
    bdate = request.business_date
    resources = build_resources()
    control_plane = cast("ControlPlaneResource", resources["control_plane"])

    pipeline_sources = sources_for_pipeline(request.pipeline_code)
    if pipeline_sources:
        first_source = pipeline_sources[0]["source_name"]
        try:
            connector = control_plane._connector_for_source(first_source)
            connector.source_descriptor(first_source, bdate)
        except NotImplementedError as exc:
            raise HTTPException(
                status_code=501,
                detail=(
                    f"Workflow '{request.pipeline_code}' connector is not yet implemented. "
                    "Data capture is not available."
                ),
            ) from exc

    active = repository.get_active_capture_date(request.pipeline_code)
    if active and active != request.business_date:
        raise HTTPException(
            status_code=409,
            detail=f"A capture is already active for {active}. Delete source files first.",
        )
    repository.set_active_capture_date(request.pipeline_code, request.business_date)
    broadcast_all(
        {
            "type": E.CAPTURE_STARTED,
            "_sid": session_id,
            "changed_by": actor,
            "business_date": str(request.business_date),
        }
    )
    results = []
    for src in pipeline_sources:
        source_name = src["source_name"]
        try:
            record = control_plane.capture_source_file(source_name, bdate)
            results.append(
                {
                    "source_name": source_name,
                    "status": "captured",
                    "row_count": record.get("row_count", 0),
                }
            )
        except Exception as err:
            results.append({"source_name": source_name, "status": "error", "error": str(err)})
    error_count = sum(1 for r in results if r["status"] == "error")
    if error_count == len(results):
        action_status = "failed"
        repository.set_active_capture_date(request.pipeline_code, None)
    elif error_count > 0:
        action_status = "partial"
    else:
        action_status = "completed"
    repository.log_action(
        action_name="capture_sources",
        action_status=action_status,
        actor=actor,
        pipeline_code=request.pipeline_code,
        dataset_code=request.dataset_code,
        business_date=request.business_date,
        event_payload={"sources": results},
    )
    broadcast_all(
        {
            "type": E.CAPTURE_COMPLETE,
            "_sid": session_id,
            "changed_by": actor,
            "business_date": str(request.business_date),
            "status": action_status,
        }
    )
    return {"business_date": request.business_date, "sources": results, "status": action_status}


@router.post("/delete-source-files")
def delete_source_files(
    request: LoadDateRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    from dagflow_dagster.resources import build_resources

    actor = current_user
    active = repository.get_active_capture_date(request.pipeline_code)
    if active and active != request.business_date:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Cannot delete files for {request.business_date}: active capture date is {active}."
            ),
        )
    repository.log_action(
        action_name="delete_source_files",
        action_status="initiated",
        actor=actor,
        pipeline_code=request.pipeline_code,
        dataset_code=request.dataset_code,
        business_date=request.business_date,
    )
    resources = build_resources()
    control_plane = cast("ControlPlaneResource", resources["control_plane"])
    result = control_plane.delete_source_files_for_date(
        request.pipeline_code, request.business_date
    )
    repository.set_active_capture_date(request.pipeline_code, None)
    broadcast_all(
        {
            "type": E.SOURCES_DELETED,
            "_sid": session_id,
            "changed_by": actor,
            "business_date": str(request.business_date),
        }
    )
    return result


@router.post("/reset-workbench")
def reset_reviewer_workbench(
    request: WorkbenchResetRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    actor = current_user
    from dagflow_api.config import get_settings

    served = get_settings().served_workflow_codes()
    log_pipeline = request.pipeline_code or (served[0] if served else all_pipeline_codes()[0])
    repository.log_action(
        action_name="reset_workbench",
        action_status="initiated",
        actor=actor,
        pipeline_code=log_pipeline,
        dataset_code=log_pipeline,
        notes=request.notes,
    )
    try:
        result = reset_workbench(actor=actor, notes=request.notes, pipeline_codes=served)
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    target_codes = served if served else all_pipeline_codes()
    for pc in target_codes:
        repository.set_active_capture_date(pc, None)
    broadcast_all({"type": E.WORKBENCH_RESET, "_sid": session_id, "changed_by": actor})
    return result


@router.get("/active-date")
def get_active_capture_date(
    pipeline_code: str = Query(default=None),
    repository: DagflowRepository = Depends(get_repository),
) -> dict[str, object]:
    if pipeline_code is None:
        from dagflow_api.config import get_settings

        served = get_settings().served_workflow_codes()
        pipeline_code = served[0] if served else all_pipeline_codes()[0]
    active = repository.get_active_capture_date(pipeline_code)
    return {"active_capture_date": str(active) if active else None}


@router.get("/warehouse-dates")
def get_warehouse_dates(
    pipeline_code: str = Query(default=""),
) -> list[dict[str, object]]:
    if not pipeline_code:
        from dagflow_api.config import get_settings

        served = get_settings().served_workflow_codes()
        pipeline_code = served[0] if served else ""
    if not pipeline_code:
        return []
    try:
        from dagflow_dagster.resources import build_resources

        resources = build_resources()
        control_plane = cast("ControlPlaneResource", resources["control_plane"])
        wh = control_plane._warehouse_client
        if wh is None:
            return []
        return wh.available_dates(pipeline_code)
    except Exception:
        return []


@router.get("/calendar/{calendar_code}")
def get_calendar_days(
    calendar_code: str,
    year: int | None = None,
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    if year:
        return repository.get_calendar_days(calendar_code, year)
    return repository.get_all_calendar_days(calendar_code)


@router.post("/heal-dagster-state", dependencies=[Depends(get_current_user)])
def heal_dagster_state_endpoint() -> dict[str, object]:
    result = heal_dagster_state()
    if not result["healed"]:
        raise HTTPException(500, detail=f"Dagster state heal failed: {result['error']}")
    return result


@router.post("/reset-legacy")
def reset_legacy_runs(
    request: LegacyResetRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    actor = current_user
    result = repository.reset_legacy_runs(actor, request.notes)
    broadcast_all({"type": E.WORKBENCH_RESET, "_sid": session_id, "changed_by": actor})
    return result
