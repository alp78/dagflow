from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Query

from dagflow_api.dependencies import get_repository
from dagflow_api.repository import DagflowRepository

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/lineage", tags=["lineage"])


@router.get("/{row_hash}")
def get_row_lineage(
    row_hash: str,
    run_id: str | None = Query(default=None),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_lineage_trace(row_hash, run_id=run_id)
    except Exception as exc:
        logger.exception("Failed to load lineage for hash %s", row_hash)
        raise HTTPException(
            503, detail=f"Lineage service unavailable: {type(exc).__name__}"
        ) from exc
