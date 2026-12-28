"""Characterization tests for capture-date locking (409 on conflicting date)."""

from __future__ import annotations

from datetime import date
from unittest.mock import patch

from dagflow_api.routers import workflow as workflow_router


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
    client, override_repo, override_user, override_session
):
    override_repo(StubCaptureDateRepo(active_date=date(2026, 1, 8)))
    override_user("alice")
    override_session("sess-1")

    response = client.post(
        "/workflow/load-date/launch",
        json={
            "pipeline_code": "security_shareholder",
            "dataset_code": "security_master",
            "business_date": "2026-01-09",
        },
    )

    assert response.status_code == 409
    assert "2026-01-08" in response.json()["detail"]


def test_load_date_allows_same_capture_date(
    client, override_repo, override_user, override_session, monkeypatch
):
    override_repo(StubCaptureDateRepo(active_date=date(2026, 1, 8)))
    override_user("alice")
    override_session("sess-1")

    def fake_launch(pipeline_code, business_date):
        return {
            "requested_pipeline_code": pipeline_code,
            "dataset_code": "security_master",
            "business_date": str(business_date),
            "requested_run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
            "run_ids": ["8948c205-fe07-58ea-a625-a98cd99838b0"],
            "runs": [],
            "already_running": False,
        }

    monkeypatch.setattr(workflow_router, "launch_pipeline_for_date", fake_launch)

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


def test_load_date_allows_no_active_date(
    client, override_repo, override_user, override_session, monkeypatch
):
    override_repo(StubCaptureDateRepo(active_date=None))
    override_user("alice")
    override_session("sess-1")

    def fake_launch(pipeline_code, business_date):
        return {
            "requested_pipeline_code": pipeline_code,
            "dataset_code": "security_master",
            "business_date": str(business_date),
            "requested_run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
            "run_ids": ["8948c205-fe07-58ea-a625-a98cd99838b0"],
            "runs": [],
            "already_running": False,
        }

    monkeypatch.setattr(workflow_router, "launch_pipeline_for_date", fake_launch)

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


def test_reset_workbench_clears_active_capture_date(
    client, override_repo, override_user, override_session, monkeypatch
):
    stub = StubCaptureDateRepo(active_date=date(2026, 1, 8))
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    def fake_reset(*, actor, notes=None):
        return {"workspace": "review", "pipelines": []}

    monkeypatch.setattr(workflow_router, "reset_workbench", fake_reset)

    with patch("dagflow_api.routers.workflow.broadcast_all"):
        response = client.post("/workflow/reset-workbench", json={"actor": "alice"})

    assert response.status_code == 200
    set_calls = [c for c in stub.calls if c[0] == "set_active_capture_date"]
    assert len(set_calls) >= 1
    assert all(c[2] is None for c in set_calls)


def test_reset_workbench_broadcasts_event(
    client, override_repo, override_user, override_session, monkeypatch
):
    stub = StubCaptureDateRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    def fake_reset(*, actor, notes=None):
        return {"workspace": "review", "pipelines": []}

    monkeypatch.setattr(workflow_router, "reset_workbench", fake_reset)

    broadcast = []
    with patch(
        "dagflow_api.routers.workflow.broadcast_all",
        side_effect=lambda event: broadcast.append(event),
    ):
        client.post("/workflow/reset-workbench", json={"actor": "alice"})

    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "workbench-reset"
    assert broadcast[0]["_sid"] == "sess-1"
