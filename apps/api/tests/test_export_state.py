"""Characterization tests for export state API contract (tab disable gate).

The frontend uses the approval_state field from GET /pipelines to derive
whether the export has completed and which tabs should be enabled.
"""

from __future__ import annotations

_BASE_PIPELINE = {
    "pipeline_code": "security_shareholder",
    "pipeline_name": "Security Shareholder",
    "dataset_code": "security_master",
    "source_type": "sec_json",
    "adapter_type": "sec_json",
    "is_enabled": True,
    "is_schedulable": False,
    "default_schedule": "",
    "review_required": True,
    "review_table_name": "review.security_master_daily",
    "export_contract_code": "security_shareholder",
    "calc_package_code": "security_shareholder",
    "approval_workflow_code": "standard",
    "storage_prefix": "security_shareholder",
    "owner_team": "platform",
}


class StubPipelineRepo:
    """Returns the row shape of DagflowRepository.list_pipelines (control.pipeline_registry)."""

    approval_state = "exported"
    last_run_id: str | None = "8948c205-fe07-58ea-a625-a98cd99838b0"
    last_business_date: str | None = "2026-01-08"

    def __init__(self):
        self.calls = []

    def list_pipelines(self, pipeline_code=""):
        self.calls.append(("list_pipelines", pipeline_code))
        return [
            {
                **_BASE_PIPELINE,
                "is_active": True,
                "approval_state": self.approval_state,
                "last_run_id": self.last_run_id,
                "last_business_date": self.last_business_date,
                "universe_code": "default",
            }
        ]


class StubPipelineRepoPending(StubPipelineRepo):
    approval_state = "pending_review"
    last_run_id = None
    last_business_date = None


class StubPipelineRepoUnavailable:
    def list_pipelines(self, pipeline_code=""):
        raise ConnectionError("control database is down")


def test_pipeline_view_includes_approval_state_exported(client, override_repo):
    override_repo(StubPipelineRepo())

    response = client.get("/pipelines")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 1
    assert data[0]["approval_state"] == "exported"


def test_pipeline_view_passes_pipeline_code_filter_to_repository(client, override_repo):
    stub = StubPipelineRepo()
    override_repo(stub)

    response = client.get("/pipelines", params={"pipeline_code": "security_shareholder"})
    assert response.status_code == 200
    assert stub.calls == [("list_pipelines", "security_shareholder")]


def test_pipeline_view_returns_503_when_repository_fails(client, override_repo):
    override_repo(StubPipelineRepoUnavailable())

    response = client.get("/pipelines")
    assert response.status_code == 503
    body = response.json()
    assert body["error_code"] == "http_503"
    assert "ConnectionError" in body["message"]


def test_pipeline_view_includes_approval_state_pending(client, override_repo):
    override_repo(StubPipelineRepoPending())

    response = client.get("/pipelines")
    assert response.status_code == 200
    data = response.json()
    assert data[0]["approval_state"] == "pending_review"
    assert data[0]["last_run_id"] is None


class StubPipelineRepoApproved(StubPipelineRepo):
    approval_state = "approved"


def test_pipeline_view_includes_approval_state_approved(client, override_repo):
    override_repo(StubPipelineRepoApproved())

    response = client.get("/pipelines")
    assert response.status_code == 200
    data = response.json()
    assert data[0]["approval_state"] == "approved"
    assert data[0]["last_run_id"] is not None


def test_pipeline_view_response_has_stable_field_schema(client, override_repo):
    """All pipeline list entries must include the fields the UI uses for tab gating."""
    override_repo(StubPipelineRepo())

    response = client.get("/pipelines")
    assert response.status_code == 200
    data = response.json()
    entry = data[0]
    required_fields = [
        "pipeline_code",
        "approval_state",
        "last_run_id",
        "last_business_date",
        "is_active",
    ]
    for field in required_fields:
        assert field in entry, f"Missing pipeline field: {field}"
