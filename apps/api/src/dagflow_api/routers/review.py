from __future__ import annotations

import asyncio
import logging
from datetime import date
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

logger = logging.getLogger(__name__)

from dagflow_api.dependencies import get_current_user, get_repository, get_session_id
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
    RestoreHoldingRowsRequest,
    RecalcRequest,
    ReviewRowsResponse,
    ReviewSnapshotSummary,
    RowEditRequest,
)

router = APIRouter(prefix="/review", tags=["review"])


@router.get("/events")
async def review_events(
    review_table: str = Query(...),
    session_id: str = Query(default=""),
    request: Request = None,  # type: ignore[assignment]
) -> StreamingResponse:
    queue: asyncio.Queue = asyncio.Queue(maxsize=64)
    bus = get_bus()
    if bus is not None:
        bus.subscribe(review_table, queue)
        if session_id:
            bus.register_session(queue, session_id)

    async def stream():
        try:
            while True:
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=30.0)
                    yield f"data: {payload}\n\n"
                except asyncio.TimeoutError:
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
                        broadcast_all({"type": "cells-unlocked", "session_id": s, "keys": released})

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
        broadcast_all({
            "type": "cells-locked",
            "_sid": session_id,
            "review_table": review_table,
            "cells": locked,
            "username": username,
        })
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
        broadcast_all({
            "type": "cells-unlocked",
            "_sid": session_id,
            "review_table": review_table,
            "cells": released,
        })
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
        raise HTTPException(status_code=503, detail=f"Failed to load review data: {type(exc).__name__}: {exc}") from exc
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
        raise HTTPException(status_code=503, detail=f"Failed to load snapshots: {type(exc).__name__}: {exc}") from exc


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
        raise HTTPException(status_code=503, detail=f"Failed to load source dates: {type(exc).__name__}: {exc}") from exc


@router.post("/cell-edit")
def apply_cell_edit(
    request_body: CellEditRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    payload = request_body.model_dump()
    payload["changed_by"] = current_user
    try:
        result = repository.apply_cell_edit(payload)
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    publish(request_body.review_table, {
        "type": "cell-edit",
        "_sid": session_id,
        "changed_by": payload["changed_by"],
        "review_table": request_body.review_table,
        "row_id": request_body.row_id,
        "column": request_body.column_name,
    })
    return result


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
    publish(request_body.review_table, {
        "type": "row-edit",
        "_sid": session_id,
        "changed_by": payload["changed_by"],
        "review_table": request_body.review_table,
        "row_id": request_body.row_id,
    })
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
    broadcast_all({"type": "recalc", "_sid": session_id, "changed_by": changed_by, "row_id": request.row_id})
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
    broadcast_all({"type": "recalc", "_sid": session_id, "changed_by": changed_by, "row_id": request.row_id})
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
    broadcast_all({"type": "revert-edits", "_sid": session_id, "changed_by": changed_by, "run_id": str(run_id)})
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
    broadcast_all({
        "type": "holding-row-added",
        "_sid": session_id,
        "changed_by": changed_by,
        "security_review_row_id": request_body.security_review_row_id,
        "new_row_id": new_row_id,
    })
    return result


@router.post("/holding/delete-rows")
def delete_holding_rows(
    request_body: DeleteHoldingRowsRequest,
    repository: DagflowRepository = Depends(get_repository),
    current_user: str = Depends(get_current_user),
    session_id: str = Depends(get_session_id),
) -> dict[str, object]:
    changed_by = current_user
    try:
        result = repository.delete_holding_rows(
            request_body.row_ids,
            changed_by,
        )
    except PermissionError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    broadcast_all({
        "type": "holding-rows-deleted",
        "_sid": session_id,
        "changed_by": changed_by,
        "security_review_row_id": request_body.security_review_row_id,
        "deleted_row_ids": request_body.row_ids,
    })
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
    broadcast_all({
        "type": "holding-rows-restored",
        "_sid": session_id,
        "changed_by": changed_by,
        "security_review_row_id": request_body.security_review_row_id,
        "restored_row_ids": request_body.row_ids,
    })
    return result
