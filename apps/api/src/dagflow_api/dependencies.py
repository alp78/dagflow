from __future__ import annotations

from fastapi import Request

from dagflow_api.repository import DagflowRepository

DAGFLOW_USER_HEADER = "X-Dagflow-User"
DAGFLOW_SESSION_HEADER = "X-Dagflow-Session"
DAGFLOW_SESSION_COOKIE = "dagflow_session"


def get_repository(request: Request) -> DagflowRepository:
    repo = DagflowRepository(request.app.state.database)
    db_registry = getattr(request.app.state, "db_registry", None)
    if db_registry is not None:
        repo.db_registry = db_registry
    return repo


def get_current_user(request: Request) -> str:
    token = request.cookies.get(DAGFLOW_SESSION_COOKIE, "").strip()
    if not token:
        auth_header = request.headers.get("Authorization", "")
        if auth_header.startswith("Bearer "):
            token = auth_header[7:].strip()

    if token:
        provider = getattr(request.app.state, "auth_provider", None)
        if provider is not None:
            user = provider.validate_token(token)
            if user is not None:
                return user.display_name

    raw = request.headers.get(DAGFLOW_USER_HEADER, "").strip()
    if raw and len(raw) <= 64:
        return raw
    return "anonymous"


def get_session_id(request: Request) -> str:
    return request.headers.get(DAGFLOW_SESSION_HEADER, "").strip()
