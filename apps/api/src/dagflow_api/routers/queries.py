from __future__ import annotations

import logging
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query

from dagflow_api.dependencies import get_repository
from dagflow_api.repository import DagflowRepository

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/queries", tags=["queries"])


@router.get("/review/{dataset_code}/{run_id}/bad-data-rows")
def get_review_data_issues(
    dataset_code: str,
    run_id: UUID,
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_review_data_issues(dataset_code, run_id)
    except Exception as exc:
        logger.exception("Failed to load data issues for %s/%s", dataset_code, run_id)
        raise HTTPException(503, detail=f"Query service unavailable: {type(exc).__name__}") from exc


@router.get("/review/{dataset_code}/{run_id}/edited-cells")
def get_review_edited_cells(
    dataset_code: str,
    run_id: UUID,
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_review_edited_cells(dataset_code, run_id)
    except Exception as exc:
        logger.exception("Failed to load edited cells for %s/%s", dataset_code, run_id)
        raise HTTPException(503, detail=f"Query service unavailable: {type(exc).__name__}") from exc


@router.get("/security/{security_review_row_id}/shareholder-breakdown")
def get_security_shareholder_breakdown(
    security_review_row_id: int,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_security_shareholder_breakdown(
            security_review_row_id, pipeline_code=pipeline_code
        )
    except Exception as exc:
        logger.exception("Failed to load shareholder breakdown for row %d", security_review_row_id)
        raise HTTPException(503, detail=f"Query service unavailable: {type(exc).__name__}") from exc


@router.get("/security/{security_review_row_id}/holder-valuations")
def get_security_holder_valuations(
    security_review_row_id: int,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_security_holder_valuations(
            security_review_row_id, pipeline_code=pipeline_code
        )
    except Exception as exc:
        logger.exception("Failed to load holder valuations for row %d", security_review_row_id)
        raise HTTPException(503, detail=f"Query service unavailable: {type(exc).__name__}") from exc


@router.get("/security/{security_review_row_id}/holdings")
def get_security_holdings_unified(
    security_review_row_id: int,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_security_holdings_unified(
            security_review_row_id, pipeline_code=pipeline_code
        )
    except Exception as exc:
        logger.exception("Failed to load holdings for row %d", security_review_row_id)
        raise HTTPException(503, detail=f"Query service unavailable: {type(exc).__name__}") from exc


@router.get("/holding/{holding_review_row_id}/peer-holders")
def get_holding_peer_holders(
    holding_review_row_id: int,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_holding_peer_holders(
            holding_review_row_id, pipeline_code=pipeline_code
        )
    except Exception as exc:
        logger.exception("Failed to load peer holders for row %d", holding_review_row_id)
        raise HTTPException(503, detail=f"Query service unavailable: {type(exc).__name__}") from exc


@router.get("/holding/{holding_review_row_id}/filer-portfolio")
def get_filer_portfolio_snapshot(
    holding_review_row_id: int,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_filer_portfolio_snapshot(
            holding_review_row_id, pipeline_code=pipeline_code
        )
    except Exception as exc:
        logger.exception("Failed to load filer portfolio for row %d", holding_review_row_id)
        raise HTTPException(503, detail=f"Query service unavailable: {type(exc).__name__}") from exc


@router.get("/holding/{holding_review_row_id}/filer-weight-bands")
def get_filer_weight_bands(
    holding_review_row_id: int,
    pipeline_code: str = Query(default=""),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_filer_weight_bands(holding_review_row_id, pipeline_code=pipeline_code)
    except Exception as exc:
        logger.exception("Failed to load filer weight bands for row %d", holding_review_row_id)
        raise HTTPException(503, detail=f"Query service unavailable: {type(exc).__name__}") from exc
