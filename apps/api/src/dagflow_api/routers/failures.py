from __future__ import annotations

import logging
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException

from dagflow_api.dependencies import get_repository
from dagflow_api.repository import DagflowRepository

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/failures", tags=["failures"])


@router.get("/runs/{run_id}")
def get_run_failure_rows(
    run_id: UUID,
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    try:
        return repository.get_failure_rows(run_id)
    except Exception as exc:
        logger.exception("Failed to load failure rows for run %s", run_id)
        raise HTTPException(
            503, detail=f"Failure service unavailable: {type(exc).__name__}"
        ) from exc
