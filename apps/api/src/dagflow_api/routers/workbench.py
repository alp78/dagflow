from __future__ import annotations

import re

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from dagflow_api.dependencies import get_repository
from dagflow_api.repository import DagflowRepository

router = APIRouter(prefix="/workbench", tags=["workbench"])

FORBIDDEN_PATTERN = re.compile(
    r"\b(insert|update|delete|drop|truncate|alter|create|grant|revoke"
    r"|reset|copy|vacuum|reindex|cluster|call"
    r"|notify|listen|unlisten|deallocate|lock|import)\b",
    re.IGNORECASE,
)

MAX_ROWS = 2000


class QueryRequest(BaseModel):
    sql: str
    limit: int = 500


def _strip_strings_and_comments(sql: str) -> str:
    result = re.sub(r"--[^\n]*", "", sql)
    result = re.sub(r"/\*.*?\*/", "", result, flags=re.DOTALL)
    result = re.sub(r"\$\$.*?\$\$", "''", result, flags=re.DOTALL)
    result = re.sub(r"'[^']*'", "''", result)
    return result


def _check_sql_safety(sql: str) -> None:
    stripped = _strip_strings_and_comments(sql)
    if FORBIDDEN_PATTERN.search(stripped):
        raise HTTPException(
            status_code=400,
            detail="Only SELECT queries are permitted in the workbench.",
        )


@router.get("/schemas")
def list_schemas(
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    return repository.workbench_list_schemas()


@router.get("/tables")
def list_tables(
    schema: str = Query(..., min_length=1, max_length=63),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    return repository.workbench_list_tables(schema)


@router.get("/columns")
def list_columns(
    schema: str = Query(..., min_length=1, max_length=63),
    table: str = Query(..., min_length=1, max_length=63),
    repository: DagflowRepository = Depends(get_repository),
) -> list[dict[str, object]]:
    return repository.workbench_list_columns(schema, table)


@router.post("/execute")
def execute_query(
    body: QueryRequest,
    repository: DagflowRepository = Depends(get_repository),
) -> dict[str, object]:
    _check_sql_safety(body.sql)
    effective_limit = min(max(1, body.limit), MAX_ROWS)
    try:
        return repository.workbench_execute(body.sql, effective_limit)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
