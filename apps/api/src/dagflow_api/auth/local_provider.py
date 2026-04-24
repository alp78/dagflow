from __future__ import annotations

from dagflow_api.auth.models import AuthUser
from dagflow_api.auth.session_store import SessionStore


class LocalAuthProvider:
    def __init__(self, store: SessionStore) -> None:
        self._store = store

    @property
    def store(self) -> SessionStore:
        return self._store

    def authenticate(self, credentials: dict) -> AuthUser:
        username = (credentials.get("username") or "").strip()
        if not username or len(username) > 64:
            raise ValueError("username must be 1-64 characters")
        return self._store.find_or_create_local_user(username)

    def validate_token(self, token: str) -> AuthUser | None:
        return self._store.validate_session(token)

    def logout(self, token: str) -> None:
        self._store.invalidate_session(token)
