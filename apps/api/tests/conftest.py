from __future__ import annotations

import pytest
from dagflow_api.dependencies import get_current_user, get_repository, get_session_id
from dagflow_api.main import app
from dagflow_dagster import workflow_config
from fastapi.testclient import TestClient


@pytest.fixture
def client():
    return TestClient(app)


@pytest.fixture(autouse=True)
def clear_event_state():
    yield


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


@pytest.fixture
def approval_rules(monkeypatch):
    """Pin the approval rules the routers read, instead of those shipped in config.json.

    The routers import ``approval_rules_for_pipeline`` from ``workflow_config`` at call
    time, so replacing the module attribute is enough.
    """

    def _pin(*, field_approvals=(), action_approvals=()):
        rules = {
            "field_approvals": list(field_approvals),
            "action_approvals": list(action_approvals),
        }
        requested = []

        def fake_rules(pipeline_code):
            requested.append(pipeline_code)
            return rules

        monkeypatch.setattr(workflow_config, "approval_rules_for_pipeline", fake_rules)
        return requested

    return _pin
