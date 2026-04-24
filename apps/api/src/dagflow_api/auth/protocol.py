from __future__ import annotations

from typing import Protocol

from dagflow_api.auth.models import AuthUser


class AuthProvider(Protocol):
    def authenticate(self, credentials: dict) -> AuthUser: ...
    def validate_token(self, token: str) -> AuthUser | None: ...
    def logout(self, token: str) -> None: ...
