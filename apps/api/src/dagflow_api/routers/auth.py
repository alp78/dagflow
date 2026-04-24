from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from dagflow_api.auth.local_provider import LocalAuthProvider
from dagflow_api.config import get_settings

router = APIRouter(prefix="/auth", tags=["auth"])

COOKIE_NAME = "dagflow_session"


class LoginRequest(BaseModel):
    username: str


def _get_provider(request: Request) -> LocalAuthProvider:
    provider = getattr(request.app.state, "auth_provider", None)
    if provider is None:
        raise HTTPException(status_code=503, detail="Auth provider not configured")
    return provider


def _extract_token(request: Request) -> str:
    token = request.cookies.get(COOKIE_NAME, "").strip()
    if not token:
        auth_header = request.headers.get("Authorization", "")
        if auth_header.startswith("Bearer "):
            token = auth_header[7:].strip()
    return token


@router.post("/login")
def login(body: LoginRequest, request: Request) -> JSONResponse:
    provider = _get_provider(request)
    try:
        user = provider.authenticate({"username": body.username})
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    token = provider.store.create_session(
        user.user_id,
        user_agent=request.headers.get("User-Agent"),
        ip_address=request.client.host if request.client else None,
    )
    provider.store.log_event(
        user_id=user.user_id,
        provider=user.provider,
        event_type="login",
        session_token=token,
        ip_address=request.client.host if request.client else None,
        user_agent=request.headers.get("User-Agent"),
    )

    response = JSONResponse(
        content={
            "token": token,
            "username": user.username,
            "display_name": user.display_name,
        }
    )
    secure = get_settings().auth_cookie_secure
    response.set_cookie(
        key=COOKIE_NAME,
        value=token,
        httponly=True,
        samesite="none" if secure else "lax",
        secure=secure,
        path="/",
    )
    return response


@router.post("/logout")
def logout(request: Request) -> JSONResponse:
    provider = _get_provider(request)
    token = _extract_token(request)
    if token:
        user = provider.validate_token(token)
        provider.logout(token)
        if user:
            provider.store.log_event(
                user_id=user.user_id,
                provider=user.provider,
                event_type="logout",
                session_token=token,
                ip_address=request.client.host if request.client else None,
                user_agent=request.headers.get("User-Agent"),
            )
    response = JSONResponse(content={"ok": True})
    response.delete_cookie(key=COOKIE_NAME, path="/")
    return response


@router.get("/me")
def me(request: Request) -> dict:
    provider = _get_provider(request)
    token = _extract_token(request)
    if token:
        user = provider.validate_token(token)
        if user is not None:
            return {
                "username": user.username,
                "display_name": user.display_name,
            }
    raw = request.headers.get("X-Dagflow-User", "").strip()
    if raw and len(raw) <= 64:
        return {"username": raw, "display_name": raw}
    raise HTTPException(status_code=401, detail="Not authenticated")
