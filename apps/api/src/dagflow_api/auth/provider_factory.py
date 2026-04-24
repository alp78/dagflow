from __future__ import annotations

from dagflow_api.auth.local_provider import LocalAuthProvider
from dagflow_api.auth.protocol import AuthProvider
from dagflow_api.auth.session_store import SessionStore
from dagflow_api.config import Settings
from dagflow_api.db import Database


def get_auth_provider(settings: Settings, control_db: Database) -> AuthProvider:
    store = SessionStore(control_db, session_days=settings.auth_session_days)
    if settings.auth_provider == "local":
        return LocalAuthProvider(store)
    raise ValueError(f"Unknown auth_provider: {settings.auth_provider!r}")
