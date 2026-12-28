"""Characterization tests for capture-date locking (409 on conflicting date)."""

from __future__ import annotations

from datetime import date
from unittest.mock import patch

from dagflow_api import config as api_config
from dagflow_api.routers import workflow as workflow_router
from dagflow_dagster.workflow_config import all_pipeline_codes

RUN_ID = "8948c205-fe07-58ea-a625-a98cd99838b0"


def _serve_workflows(monkeypatch, workflow_database_urls):
    settings = api_config.Settings(workflow_database_urls=workflow_database_urls)
    monkeypatch.setattr(api_config, "get_settings", lambda: settings)


def _fake_launch(calls):
    def fake_launch(pipeline_code, business_date, universe_code="default"):
        calls.append((pipeline_code, business_date, universe_code))
        return {
            "requested_pipeline_code": pipeline_code,
            "dataset_code": pipeline_code,
            "business_date": business_date.isoformat(),
            "requested_run_id": RUN_ID,
            "run_ids": [RUN_ID],
            "runs": [],
            "already_running": False,
        }

    return fake_launch


def _fake_reset(calls):
    def fake_reset(*, actor="ui", notes=None, pipeline_codes=None):
        calls.append({"actor": actor, "notes": notes, "pipeline_codes": pipeline_codes})
        return {
            "workspace": "review",
            "wiped": "all data except source files and AI chat history",
            "dagster_wipe_error": None,
        }

    return fake_reset


class StubCaptureDateRepo:
    def __init__(self, active_date=None):
        self._active_date = active_date
        self.calls = []

    def get_active_capture_date(self, pipeline_code):
        return self._active_date

    def set_active_capture_date(self, pipeline_code, business_date):
        self.calls.append(("set_active_capture_date", pipeline_code, business_date))
        self._active_date = business_date

    def log_action(self, **kwargs):
        self.calls.append(("log_action", kwargs))


def test_active_date_returns_current_capture_date(client, override_repo):
    override_repo(StubCaptureDateRepo(active_date=date(2026, 1, 8)))

    response = client.get("/workflow/active-date", params={"pipeline_code": "security_shareholder"})
    assert response.status_code == 200
    assert response.json()["active_capture_date"] == "2026-01-08"


def test_active_date_returns_null_when_no_capture(client, override_repo):
    override_repo(StubCaptureDateRepo(active_date=None))

    response = client.get("/workflow/active-date")
    assert response.status_code == 200
    assert response.json()["active_capture_date"] is None


def test_load_date_rejects_conflicting_capture_date(
    client, override_repo, override_user, override_session, monkeypatch
):
    stub = StubCaptureDateRepo(active_date=date(2026, 1, 8))
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    launches = []
    monkeypatch.setattr(workflow_router, "launch_pipeline_for_date", _fake_launch(launches))

    response = client.post(
        "/workflow/load-date/launch",
        json={
            "pipeline_code": "security_shareholder",
            "dataset_code": "security_master",
            "business_date": "2026-01-09",
        },
    )

    assert response.status_code == 409
    body = response.json()
    assert body["error_code"] == "http_409"
    assert "2026-01-08" in body["message"]
    assert launches == []
    assert stub.calls == []


def test_load_date_allows_same_capture_date(
    client, override_repo, override_user, override_session, monkeypatch
):
    stub = StubCaptureDateRepo(active_date=date(2026, 1, 8))
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    launches = []
    monkeypatch.setattr(workflow_router, "launch_pipeline_for_date", _fake_launch(launches))

    with patch("dagflow_api.routers.workflow.broadcast_all"):
        response = client.post(
            "/workflow/load-date/launch",
            json={
                "pipeline_code": "security_shareholder",
                "dataset_code": "security_master",
                "business_date": "2026-01-08",
            },
        )

    assert response.status_code == 200
    assert response.json()["run_ids"] == [RUN_ID]
    assert launches == [("security_shareholder", date(2026, 1, 8), "default")]
    logged = [c[1] for c in stub.calls if c[0] == "log_action"]
    assert len(logged) == 1
    assert logged[0]["action_name"] == "launch_pipeline_load"
    assert logged[0]["actor"] == "alice"
    assert logged[0]["event_payload"] == {"run_ids": [RUN_ID]}


def test_load_date_allows_no_active_date(
    client, override_repo, override_user, override_session, monkeypatch
):
    override_repo(StubCaptureDateRepo(active_date=None))
    override_user("alice")
    override_session("sess-1")

    launches = []
    monkeypatch.setattr(workflow_router, "launch_pipeline_for_date", _fake_launch(launches))

    broadcast = []
    with patch("dagflow_api.routers.workflow.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/workflow/load-date/launch",
            json={
                "pipeline_code": "security_shareholder",
                "dataset_code": "security_master",
                "business_date": "2026-01-08",
                "universe_code": "sp500",
            },
        )

    assert response.status_code == 200
    assert launches == [("security_shareholder", date(2026, 1, 8), "sp500")]
    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "pipeline-launched"
    assert broadcast[0]["universe_code"] == "sp500"
    assert broadcast[0]["run_ids"] == [RUN_ID]


def test_reset_workbench_clears_active_capture_date(
    client, override_repo, override_user, override_session, monkeypatch
):
    stub = StubCaptureDateRepo(active_date=date(2026, 1, 8))
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    resets = []
    monkeypatch.setattr(workflow_router, "reset_workbench", _fake_reset(resets))
    _serve_workflows(monkeypatch, "")

    with patch("dagflow_api.routers.workflow.broadcast_all"):
        response = client.post("/workflow/reset-workbench", json={"actor": "alice"})

    assert response.status_code == 200
    assert resets == [{"actor": "alice", "notes": None, "pipeline_codes": []}]
    set_calls = [c for c in stub.calls if c[0] == "set_active_capture_date"]
    assert [c[1] for c in set_calls] == all_pipeline_codes()
    assert all(c[2] is None for c in set_calls)


def test_reset_workbench_is_limited_to_served_workflows(
    client, override_repo, override_user, override_session, monkeypatch
):
    stub = StubCaptureDateRepo(active_date=date(2026, 1, 8))
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    resets = []
    monkeypatch.setattr(workflow_router, "reset_workbench", _fake_reset(resets))
    _serve_workflows(monkeypatch, "security_shareholder=postgresql://unused/db")

    with patch("dagflow_api.routers.workflow.broadcast_all"):
        response = client.post("/workflow/reset-workbench", json={"notes": "clean slate"})

    assert response.status_code == 200
    assert resets == [
        {"actor": "alice", "notes": "clean slate", "pipeline_codes": ["security_shareholder"]}
    ]
    set_calls = [c for c in stub.calls if c[0] == "set_active_capture_date"]
    assert set_calls == [("set_active_capture_date", "security_shareholder", None)]


def test_reset_workbench_broadcasts_event(
    client, override_repo, override_user, override_session, monkeypatch
):
    stub = StubCaptureDateRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    monkeypatch.setattr(workflow_router, "reset_workbench", _fake_reset([]))

    broadcast = []
    with patch(
        "dagflow_api.routers.workflow.broadcast_all",
        side_effect=lambda event: broadcast.append(event),
    ):
        response = client.post("/workflow/reset-workbench", json={"actor": "alice"})

    assert response.status_code == 200
    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "workbench-reset"
    assert broadcast[0]["_sid"] == "sess-1"
