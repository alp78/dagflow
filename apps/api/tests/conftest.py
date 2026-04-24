from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from dagflow_api import events
from dagflow_api.dependencies import get_current_user, get_repository, get_session_id
from dagflow_api.main import app


@pytest.fixture
def client():
    return TestClient(app)


@pytest.fixture(autouse=True)
def clear_event_state():
    events.cell_locks.clear()
    events.subscribers.clear()
    events.queue_sessions.clear()
    yield
    events.cell_locks.clear()
    events.subscribers.clear()
    events.queue_sessions.clear()


@pytest.fixture
def override_user():
    def _override(username: str = "test-user"):
        app.dependency_overrides[get_current_user] = lambda: username
    yield _override
    app.dependency_overrides.pop(get_current_user, None)


@pytest.fixture
def override_session():
    def _override(session_id: str = "test-session-001"):
        app.dependency_overrides[get_session_id] = lambda: session_id
    yield _override
    app.dependency_overrides.pop(get_session_id, None)


@pytest.fixture
def override_repo():
    def _override(stub):
        app.dependency_overrides[get_repository] = lambda: stub
    yield _override
    app.dependency_overrides.pop(get_repository, None)
