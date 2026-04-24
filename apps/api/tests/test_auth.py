"""Tests for the provider-based auth system.

Uses an in-memory SessionStore mock to validate the auth router and
get_current_user dependency without a live database.
"""

from __future__ import annotations

import time
from uuid import UUID, uuid4

import pytest
from unittest.mock import patch

from fastapi.testclient import TestClient

from dagflow_api.auth.models import AuthUser
from dagflow_api.auth.local_provider import LocalAuthProvider
from dagflow_api.dependencies import get_current_user
from dagflow_api.main import app


# ---------------------------------------------------------------------------
# In-memory SessionStore for testing
# ---------------------------------------------------------------------------

class InMemorySessionStore:
    def __init__(self) -> None:
        self._users: dict[str, AuthUser] = {}
        self._sessions: dict[str, AuthUser] = {}
        self._events: list[dict] = []

    def find_or_create_local_user(self, username: str) -> AuthUser:
        if username in self._users:
            return self._users[username]
        user = AuthUser(
            user_id=uuid4(),
            username=username,
            display_name=username,
            provider="local",
        )
        self._users[username] = user
        return user

    def create_session(self, user_id: UUID, **kwargs) -> str:
        import secrets
        token = secrets.token_hex(32)
        for u in self._users.values():
            if u.user_id == user_id:
                self._sessions[token] = u
                break
        return token

    def validate_session(self, token: str) -> AuthUser | None:
        return self._sessions.get(token)

    def invalidate_session(self, token: str) -> None:
        self._sessions.pop(token, None)

    def log_event(self, **kwargs) -> None:
        self._events.append(kwargs)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def memory_store():
    return InMemorySessionStore()


@pytest.fixture
def auth_provider(memory_store):
    return LocalAuthProvider(memory_store)


@pytest.fixture
def auth_client(auth_provider):
    app.state.auth_provider = auth_provider
    client = TestClient(app)
    yield client
    del app.state.auth_provider


# ---------------------------------------------------------------------------
# Login
# ---------------------------------------------------------------------------

def test_local_login_creates_session(auth_client):
    resp = auth_client.post("/auth/login", json={"username": "alice"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["username"] == "alice"
    assert body["display_name"] == "alice"
    assert "token" in body
    assert "dagflow_session" in resp.cookies


def test_local_login_same_username_returns_same_user(auth_client, memory_store):
    auth_client.post("/auth/login", json={"username": "alice"})
    auth_client.post("/auth/login", json={"username": "alice"})
    assert len(memory_store._users) == 1


def test_local_login_rejects_empty_username(auth_client):
    resp = auth_client.post("/auth/login", json={"username": ""})
    assert resp.status_code == 400


def test_local_login_rejects_long_username(auth_client):
    resp = auth_client.post("/auth/login", json={"username": "a" * 65})
    assert resp.status_code == 400


# ---------------------------------------------------------------------------
# /auth/me
# ---------------------------------------------------------------------------

def test_auth_me_with_valid_cookie(auth_client):
    login_resp = auth_client.post("/auth/login", json={"username": "bob"})
    token = login_resp.json()["token"]
    auth_client.cookies.set("dagflow_session", token)
    me_resp = auth_client.get("/auth/me")
    assert me_resp.status_code == 200
    assert me_resp.json()["display_name"] == "bob"


def test_auth_me_without_cookie_returns_401(auth_client):
    auth_client.cookies.clear()
    resp = auth_client.get("/auth/me", headers={"X-Dagflow-User": ""})
    assert resp.status_code == 401


def test_auth_me_falls_back_to_header(auth_client):
    auth_client.cookies.clear()
    resp = auth_client.get("/auth/me", headers={"X-Dagflow-User": "header-user"})
    assert resp.status_code == 200
    assert resp.json()["display_name"] == "header-user"


# ---------------------------------------------------------------------------
# Logout
# ---------------------------------------------------------------------------

def test_logout_clears_session(auth_client):
    login_resp = auth_client.post("/auth/login", json={"username": "carol"})
    token = login_resp.json()["token"]
    auth_client.cookies.set("dagflow_session", token)

    logout_resp = auth_client.post("/auth/logout")
    assert logout_resp.status_code == 200

    auth_client.cookies.clear()
    me_resp = auth_client.get("/auth/me", headers={"X-Dagflow-User": ""})
    assert me_resp.status_code == 401


# ---------------------------------------------------------------------------
# get_current_user dependency
# ---------------------------------------------------------------------------

def test_get_current_user_with_valid_token(auth_client):
    login_resp = auth_client.post("/auth/login", json={"username": "dave"})
    token = login_resp.json()["token"]
    auth_client.cookies.set("dagflow_session", token)
    me_resp = auth_client.get("/auth/me")
    assert me_resp.json()["display_name"] == "dave"


def test_get_current_user_unknown_token_falls_back(auth_client):
    auth_client.cookies.set("dagflow_session", "nonexistent-token")
    resp = auth_client.get("/auth/me", headers={"X-Dagflow-User": "fallback-user"})
    assert resp.status_code == 200
    assert resp.json()["display_name"] == "fallback-user"


def test_get_current_user_no_token_no_header_is_anonymous(auth_client):
    auth_client.cookies.clear()
    resp = auth_client.get("/auth/me", headers={"X-Dagflow-User": ""})
    assert resp.status_code == 401


# ---------------------------------------------------------------------------
# Token hashing
# ---------------------------------------------------------------------------

def test_session_token_is_hashed_before_storage():
    from dagflow_api.auth.session_store import _hash_token
    raw = "abc123"
    hashed = _hash_token(raw)
    assert hashed != raw
    assert len(hashed) == 64
    assert _hash_token(raw) == hashed
