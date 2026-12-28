from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from datetime import date
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse

from dagflow_api.dependencies import get_current_user, get_repository, get_session_id
from dagflow_api.event_types import SseEventType as E
from dagflow_api.events import (
    acquire_locks,
    broadcast_all,
    get_bus,
    get_locks_for_table,
    publish,
    release_locks,
    release_session_locks,
)
from dagflow_api.repository import DagflowRepository
from dagflow_api.schemas import (
    AddHoldingRowRequest,
    AvailableSourceDate,
    CellEditRequest,
    DeleteHoldingRowsRequest,
    RecalcRequest,
    RestoreHoldingRowsRequest,
    ReviewRowsResponse,
    ReviewSnapshotSummary,
    RowEditRequest,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/review", tags=["review"])


@router.get("/events")
async def review_events(
    review_table: str = Query(...),
    session_id: str = Query(default=""),
) -> StreamingResponse:
    queue: asyncio.Queue = asyncio.Queue(maxsize=64)
    bus = get_bus()
    if bus is not None:
        bus.subscribe(review_table, queue)
        if session_id:
            bus.register_session(queue, session_id)

    async def stream() -> AsyncIterator[str]:
        try:
            while True:
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=30.0)
                    yield f"data: {payload}\n\n"
                except TimeoutError:
                    yield ": heartbeat\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            if bus is not None:
                bus.unsubscribe(review_table, queue)
                sid = bus.unregister_session(queue)
            else:
                sid = ""
            if sid:

                def _release_and_broadcast(s: str) -> None:
                    released = release_session_locks(s)
                    if released:
                        by_table: dict[str, list[dict]] = {}
                        for key in released:
                            parts = key.split(":", 2)
                            if len(parts) == 3:
                                tbl, row_id, col = parts
                                by_table.setdefault(tbl, []).append(
                                    {"row_id": int(row_id), "column": col}
                                )
                        for tbl, cells in by_table.items():
                            broadcast_all(
                                {
                                    "type": E.CELLS_UNLOCKED,
                                    "_sid": s,
                                    "review_table": tbl,
                                    "cells": cells,
                                }
                            )

                await asyncio.to_thread(_release_and_broadcast, sid)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/locks")
def list_cell_locks(review_table: str = Query(...)) -> dict[str, str]:
    return get_locks_for_table(review_table)


@router.get("/status-registry")
def get_status_registry(
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    return repository.get_issue_status_registry()


@router.post("/lock-cells")
def lock_cells(
    payload: dict,
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    review_table = payload["review_table"]
    cells = payload["cells"]
    username = current_user
    locked, denied = acquire_locks(review_table, cells, session_id, username)
    if locked:
        broadcast_all(
            {
                "type": E.CELLS_LOCKED,
                "_sid": session_id,
                "review_table": review_table,
                "cells": locked,
                "username": username,
            }
        )
    return {"locked": locked, "denied": denied}


@router.post("/unlock-cells")
def unlock_cells(
    payload: dict,
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    review_table = payload["review_table"]
    cells = payload["cells"]
    released = release_locks(review_table, cells, session_id)
    if released:
        broadcast_all(
            {
                "type": E.CELLS_UNLOCKED,
                "_sid": session_id,
                "review_table": review_table,
                "cells": released,
            }
        )
    return {"released": released}


@router.get("/{dataset_code}/rows", response_model=ReviewRowsResponse)
def list_review_rows(
    dataset_code: str,
    run_id: UUID | None = Query(default=None),
    business_date: date | None = Query(default=None),
    limit: int = Query(default=200, ge=1, le=5000),
    repository: DagflowRepository = Depends(get_repository),
) -> ReviewRowsResponse:
    try:
        review_table = repository.resolve_review_table(dataset_code)
    except KeyError:
        return ReviewRowsResponse(dataset_code=dataset_code, review_table="", rows=[])
    try:
        rows = repository.list_review_rows(dataset_code, run_id, business_date, limit)
    except Exception as exc:
        logger.exception("Failed to load review rows for %s", dataset_code)
        raise HTTPException(
            status_code=503, detail=f"Failed to load review data: {type(exc).__name__}: {exc}"
        ) from exc
    return ReviewRowsResponse(dataset_code=dataset_code, review_table=review_table, rows=rows)


@router.get("/{dataset_code}/snapshots", response_model=list[ReviewSnapshotSummary])
def list_review_snapshots(
    dataset_code: str,
    limit: int = Query(default=5000, ge=1, le=5000),
    repository: DagflowRepository = Depends(get_repository),
) -> list[ReviewSnapshotSummary]:
    try:
        return repository.list_review_snapshots(dataset_code, limit)
    except Exception as exc:
        logger.exception("Failed to load snapshots for %s", dataset_code)
        raise HTTPException(
            status_code=503, detail=f"Failed to load snapshots: {type(exc).__name__}: {exc}"
        ) from exc


@router.get("/{dataset_code}/available-dates", response_model=list[AvailableSourceDate])
def list_available_source_dates(
    dataset_code: str,
    repository: DagflowRepository = Depends(get_repository),
) -> list[AvailableSourceDate]:
    try:
        return [
            AvailableSourceDate.model_validate(row)
            for row in repository.list_available_source_dates(dataset_code)
        ]
    except Exception as exc:
        logger.exception("Failed to load available dates for %s", dataset_code)
        raise HTTPException(
            status_code=503, detail=f"Failed to load source dates: {type(exc).__name__}: {exc}"
        ) from exc


@router.post("/cell-edit")
def apply_cell_edit(
    request_body: CellEditRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    if not (request_body.change_reason or "").strip() and _reason_required_for(
        request_body.review_table, request_body.column_name
    ):
        raise HTTPException(
            status_code=422,
            detail={
                "error_code": REASON_REQUIRED,
                "message": f"A reason is required to change {request_body.column_name}.",
            },
        )
    payload = request_body.model_dump()
    payload["changed_by"] = current_user
    try:
        result = repository.apply_cell_edit(payload)
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    publish(
        request_body.review_table,
        {
            "type": E.CELL_EDIT,
            "_sid": session_id,
            "changed_by": payload["changed_by"],
            "review_table": request_body.review_table,
            "row_id": request_body.row_id,
            "column": request_body.column_name,
        },
    )

    approval_id = _check_approval_rules(
        repository,
        request_body,
        current_user,
        session_id,
        result,
    )
    if approval_id is not None:
        result["approval_id"] = approval_id
        result["approval_pending"] = True

    return result


def _resolve_dataset(review_table: str) -> tuple[dict, str, str] | None:
    from dagflow_dagster.workflow_config import _dataset_index

    ds_entry = next(
        (ds for ds in _dataset_index().values() if ds.get("review_table") == review_table),
        None,
    )
    if not ds_entry:
        return None
    return ds_entry, ds_entry["pipeline_code"], ds_entry["dataset_code"]


# The code the UI waits for before it asks the reviewer for a reason.
REASON_REQUIRED = "reason_required"


def _reason_required_for(review_table: str, column_name: str) -> bool:
    """Whether an approval rule wants a reason before this column changes.

    Asked before the edit is applied, because an edit refused afterwards is
    already in the table. Whether it will count as a correction or as a
    supersession is only known once it is applied, so a reason is required as
    soon as one rule covering either asks for one.
    """
    from dagflow_dagster.workflow_config import approval_rules_for_pipeline

    resolved = _resolve_dataset(review_table)
    if not resolved:
        return False
    _, pipeline_code, _ = resolved
    field_rules = approval_rules_for_pipeline(pipeline_code).get("field_approvals", [])
    return any(
        rule.get("reason_required")
        and column_name in rule.get("columns", [])
        and {"correction", "supersession"} & set(rule.get("operations", []))
        for rule in field_rules
    )


def _find_matching_rule(field_rules: list[dict], column_name: str, operation: str) -> dict | None:
    for rule in field_rules:
        if column_name in rule.get("columns", []):
            if operation in rule.get("operations", []):
                return rule
    return None


def _editable_columns_for_rules(field_rules: list[dict]) -> list[str]:
    cols: list[str] = []
    for rule in field_rules:
        cols.extend(rule.get("columns", []))
    return list(dict.fromkeys(cols))


def _check_approval_rules(
    repository: DagflowRepository,
    request_body: CellEditRequest,
    current_user: str,
    session_id: str,
    edit_result: dict,
) -> int | None:
    from dagflow_dagster.workflow_config import approval_rules_for_pipeline

    resolved = _resolve_dataset(request_body.review_table)
    if not resolved:
        return None
    ds_entry, pipeline_code, dataset_code = resolved

    rules = approval_rules_for_pipeline(pipeline_code)
    field_rules = rules.get("field_approvals", [])
    if not field_rules:
        return None

    row_context = repository._review_row_context(request_body.review_table, request_body.row_id)
    run_id = row_context.get("run_id")
    if not run_id:
        return None

    old_value = edit_result.get("old_value")
    operation = "supersession" if old_value is not None else "correction"

    existing_row_approval = repository.has_row_approval(
        pipeline_code, request_body.review_table, request_body.row_id
    )
    if existing_row_approval is not None:
        editable_cols = _editable_columns_for_rules(field_rules)
        snapshot = repository.get_row_editable_snapshot(
            pipeline_code, request_body.review_table, request_body.row_id, editable_cols
        )
        updated_id = repository.update_row_approval_snapshot(
            pipeline_code,
            request_body.review_table,
            request_body.row_id,
            snapshot,
            current_user,
        )
        if updated_id is not None:
            broadcast_all(
                {
                    "type": E.APPROVAL_REQUESTED,
                    "_sid": session_id,
                    "pipeline_code": pipeline_code,
                    "approval_id": updated_id,
                    "approval_type": "row",
                    "review_row_id": request_body.row_id,
                    "column_name": None,
                    "operation": "creation",
                    "requested_by": current_user,
                    "levels_required": None,
                    "levels_completed": 0,
                }
            )
            return updated_id

    matched_rule = _find_matching_rule(field_rules, request_body.column_name, operation)
    if matched_rule is None:
        return None

    new_value = str(request_body.new_value) if request_body.new_value is not None else None

    approval_id = repository.create_field_approval(
        pipeline_code=pipeline_code,
        run_id=str(run_id),
        dataset_code=dataset_code,
        review_table=request_body.review_table,
        review_row_id=request_body.row_id,
        column_name=request_body.column_name,
        operation=operation,
        old_value=str(old_value) if old_value is not None else None,
        new_value=new_value,
        reason=request_body.change_reason,
        requested_by=current_user,
        levels_required=matched_rule["levels"],
    )

    broadcast_all(
        {
            "type": E.APPROVAL_REQUESTED,
            "_sid": session_id,
            "pipeline_code": pipeline_code,
            "approval_id": approval_id,
            "approval_type": "field",
            "review_row_id": request_body.row_id,
            "column_name": request_body.column_name,
            "operation": operation,
            "requested_by": current_user,
            "levels_required": matched_rule["levels"],
            "levels_completed": 0,
        }
    )

    return approval_id


def _check_row_approval(
    repository: DagflowRepository,
    pipeline_code: str,
    dataset_code: str,
    review_table: str,
    review_row_id: int,
    operation: str,
    row_snapshot: dict,
    run_id: str,
    current_user: str,
    session_id: str,
) -> int | None:
    from dagflow_dagster.workflow_config import approval_rules_for_pipeline

    rules = approval_rules_for_pipeline(pipeline_code)
    field_rules = rules.get("field_approvals", [])
    if not field_rules:
        return None

    matched_rule = None
    for rule in field_rules:
        if operation in rule.get("operations", []):
            matched_rule = rule
            break

    if matched_rule is None:
        return None

    approval_id = repository.create_row_approval(
        pipeline_code=pipeline_code,
        run_id=run_id,
        dataset_code=dataset_code,
        review_table=review_table,
        review_row_id=review_row_id,
        operation=operation,
        row_snapshot=row_snapshot,
        reason=None,
        requested_by=current_user,
        levels_required=matched_rule["levels"],
    )

    broadcast_all(
        {
            "type": E.APPROVAL_REQUESTED,
            "_sid": session_id,
            "pipeline_code": pipeline_code,
            "approval_id": approval_id,
            "approval_type": "row",
            "review_row_id": review_row_id,
            "column_name": None,
            "operation": operation,
            "requested_by": current_user,
            "levels_required": matched_rule["levels"],
            "levels_completed": 0,
        }
    )

    return approval_id


@router.post("/row-edit")
def apply_row_edit(
    request_body: RowEditRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    payload = request_body.model_dump()
    payload["changed_by"] = current_user
    try:
        result = repository.apply_row_edit(payload)
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    publish(
        request_body.review_table,
        {
            "type": E.ROW_EDIT,
            "_sid": session_id,
            "changed_by": payload["changed_by"],
            "review_table": request_body.review_table,
            "row_id": request_body.row_id,
        },
    )
    return result


@router.get("/edited-cells")
def get_edited_cells(
    review_table: str,
    row_id: int,
    repository: DagflowRepository = Depends(get_repository),
) -> dict[str, object]:
    return repository.get_edited_cells(review_table, row_id)


@router.get("/row-diff")
def get_row_diff(
    review_table: str,
    row_id: int,
    repository: DagflowRepository = Depends(get_repository),
) -> dict[str, object]:
    return repository.get_row_diff(review_table, row_id)


@router.get("/row-meta")
def get_row_meta(
    review_table: str,
    row_id: int,
    row_hash: str | None = Query(default=None),
    repository: DagflowRepository = Depends(get_repository),
) -> dict[str, object]:
    diff_result = repository.get_row_diff(review_table, row_id)
    lineage_result = repository.get_lineage_trace(row_hash) if row_hash is not None else []
    return {"diff": diff_result, "lineage": lineage_result}


@router.post("/recalculate/security")
def recalc_security(
    request: RecalcRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    changed_by = current_user
    try:
        result = repository.recalc_security(request.row_id, changed_by)
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    broadcast_all(
        {"type": E.RECALC, "_sid": session_id, "changed_by": changed_by, "row_id": request.row_id}
    )
    return result


@router.post("/recalculate/holding")
def recalc_holding(
    request: RecalcRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    changed_by = current_user
    try:
        result = repository.recalc_holding(request.row_id, changed_by)
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    broadcast_all(
        {"type": E.RECALC, "_sid": session_id, "changed_by": changed_by, "row_id": request.row_id}
    )
    return result


@router.post("/revert-edits")
def revert_edits(
    payload: dict[str, str],
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    run_id = UUID(payload["run_id"])
    pc = payload.get("pipeline_code", "")
    changed_by = current_user
    repository.ensure_run_not_exported(run_id, pipeline_code=pc)
    result = repository.revert_all_edits(run_id, changed_by, pipeline_code=pc)
    broadcast_all(
        {
            "type": E.REVERT_EDITS,
            "_sid": session_id,
            "changed_by": changed_by,
            "run_id": str(run_id),
        }
    )
    return result


@router.post("/holding/add-row")
def add_holding_row(
    request_body: AddHoldingRowRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    changed_by = current_user
    try:
        result = repository.add_holding_row(
            request_body.security_review_row_id,
            request_body.filer_name,
            request_body.shares_held_raw,
            request_body.market_value_raw,
            changed_by,
        )
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    new_row_id = result["row_id"]
    broadcast_all(
        {
            "type": E.HOLDING_ROW_ADDED,
            "_sid": session_id,
            "changed_by": changed_by,
            "security_review_row_id": request_body.security_review_row_id,
            "new_row_id": new_row_id,
        }
    )

    from dagflow_dagster.workflow_config import (
        resolve_pipeline_code,
        review_table_for_dataset,
    )

    review_table = review_table_for_dataset("shareholder_holdings")
    pc = resolve_pipeline_code("shareholder_holdings")
    row_data = result.get("row") or {}
    run_id = row_data.get("run_id") or result.get("run_id")
    if not run_id and new_row_id:
        try:
            ctx = repository._review_row_context(review_table, new_row_id)
            run_id = ctx.get("run_id")
        except KeyError:
            pass
    if run_id and new_row_id:
        snapshot = {
            "filer_name": request_body.filer_name,
            "shares_held_raw": request_body.shares_held_raw,
            "reviewed_market_value_raw": request_body.market_value_raw,
        }
        aid = _check_row_approval(
            repository,
            pc,
            "shareholder_holdings",
            review_table,
            new_row_id,
            "creation",
            snapshot,
            str(run_id),
            current_user,
            session_id,
        )
        if aid is not None:
            result["approval_id"] = aid
            result["approval_pending"] = True

    return result


@router.post("/holding/delete-rows")
def delete_holding_rows(
    request_body: DeleteHoldingRowsRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    changed_by = current_user

    from dagflow_dagster.workflow_config import (
        approval_rules_for_pipeline,
        resolve_pipeline_code,
        review_table_for_dataset,
    )

    review_table = review_table_for_dataset("shareholder_holdings")
    pc = resolve_pipeline_code("shareholder_holdings")
    rules = approval_rules_for_pipeline(pc)
    editable_cols = _editable_columns_for_rules(rules.get("field_approvals", []))
    snapshots: dict[int, dict] = {}
    run_id: str | None = None
    for rid in request_body.row_ids:
        snapshots[rid] = repository.get_row_editable_snapshot(pc, review_table, rid, editable_cols)
        if run_id is None:
            try:
                ctx = repository._review_row_context(review_table, rid)
                run_id = str(ctx["run_id"]) if ctx.get("run_id") else None
            except KeyError:
                pass

    try:
        result = repository.delete_holding_rows(
            request_body.row_ids,
            changed_by,
        )
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    # review.delete_holding_rows skips a row that is already deleted or that it
    # does not know, and says which rows it deleted. What follows is about
    # those, not about the rows that were named: each of the others used to be
    # announced as deleted and given an approval request for a deletion that
    # had not happened.
    deleted = [int(rid) for rid in (result.get("deleted_row_ids") or [])]
    if deleted:
        broadcast_all(
            {
                "type": E.HOLDING_ROWS_DELETED,
                "_sid": session_id,
                "changed_by": changed_by,
                "security_review_row_id": request_body.security_review_row_id,
                "deleted_row_ids": deleted,
            }
        )

    if run_id:
        for rid in deleted:
            _check_row_approval(
                repository,
                pc,
                "shareholder_holdings",
                review_table,
                rid,
                "deletion",
                snapshots.get(rid, {}),
                run_id,
                current_user,
                session_id,
            )

    return result


@router.post("/holding/restore-rows")
def restore_holding_rows(
    request_body: RestoreHoldingRowsRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    changed_by = current_user
    try:
        result = repository.restore_holding_rows(
            request_body.row_ids,
            changed_by,
        )
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    broadcast_all(
        {
            "type": E.HOLDING_ROWS_RESTORED,
            "_sid": session_id,
            "changed_by": changed_by,
            "security_review_row_id": request_body.security_review_row_id,
            "restored_row_ids": request_body.row_ids,
        }
    )

    from dagflow_dagster.workflow_config import resolve_pipeline_code, review_table_for_dataset

    review_table = review_table_for_dataset("shareholder_holdings")
    pc = resolve_pipeline_code("shareholder_holdings")
    invalidated = 0
    for rid in request_body.row_ids:
        invalidated += repository.invalidate_row_approvals(pc, review_table, rid)
    if invalidated > 0:
        broadcast_all(
            {
                "type": E.APPROVAL_COMPLETED,
                "_sid": session_id,
                "pipeline_code": pc,
                "approval_id": None,
                "review_row_id": None,
                "column_name": None,
                "approval_status": "invalid",
            }
        )

    return result
