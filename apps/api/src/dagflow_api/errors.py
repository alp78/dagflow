from __future__ import annotations

import logging

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel

logger = logging.getLogger(__name__)


class ErrorResponse(BaseModel):
    error_code: str
    message: str
    severity: str = "fatal"
    fixable: bool = False
    detail: str | None = None


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(RequestValidationError)
    async def validation_handler(_request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = exc.errors()
        first = errors[0] if errors else {}
        msg = first.get("msg", "Invalid request body")
        loc_parts = first.get("loc", [])
        loc = " → ".join(str(x) for x in loc_parts if x != "body")
        return JSONResponse(
            status_code=422,
            content=ErrorResponse(
                error_code="validation_error",
                message=f"{msg}" + (f" (field: {loc})" if loc else ""),
                severity="warning",
                fixable=False,
            ).model_dump(),
        )

    @app.exception_handler(HTTPException)
    async def http_handler(_request: Request, exc: HTTPException) -> JSONResponse:
        # A refusal the UI has to tell apart from every other one of its status
        # carries its own code: detail={"error_code": ..., "message": ...}.
        error_code = f"http_{exc.status_code}"
        if isinstance(exc.detail, dict) and isinstance(exc.detail.get("message"), str):
            detail_str = exc.detail["message"]
            error_code = str(exc.detail.get("error_code") or error_code)
        else:
            detail_str = str(exc.detail) if isinstance(exc.detail, str) else "Request failed"
        return JSONResponse(
            status_code=exc.status_code,
            content=ErrorResponse(
                error_code=error_code,
                message=detail_str,
                severity="warning" if exc.status_code < 500 else "fatal",
                fixable=exc.status_code in (409, 429, 503),
            ).model_dump(),
        )

    @app.exception_handler(Exception)
    async def unhandled_handler(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("Unhandled error on %s %s", request.method, request.url.path)
        return JSONResponse(
            status_code=500,
            content=ErrorResponse(
                error_code="internal_error",
                message="An unexpected server error occurred. Check server logs for details.",
                severity="fatal",
                fixable=True,
                detail=type(exc).__name__,
            ).model_dump(),
        )
