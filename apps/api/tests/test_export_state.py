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
    def list_pipelines(self):
        return [
            {
                **_BASE_PIPELINE,
                "is_active": True,
                "approval_state": "exported",
                "last_run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
                "last_business_date": "2026-01-08",
            }
        ]


class StubPipelineRepoPending:
    def list_pipelines(self):
        return [
            {
                **_BASE_PIPELINE,
                "is_active": True,
                "approval_state": "pending_review",
                "last_run_id": None,
                "last_business_date": None,
            }
        ]


def test_pipeline_view_includes_approval_state_exported(client, override_repo):
    override_repo(StubPipelineRepo())

    response = client.get("/pipelines")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 1
    assert data[0]["approval_state"] == "exported"


def test_pipeline_view_includes_approval_state_pending(client, override_repo):
    override_repo(StubPipelineRepoPending())

    response = client.get("/pipelines")
    assert response.status_code == 200
    data = response.json()
    assert data[0]["approval_state"] == "pending_review"
    assert data[0]["last_run_id"] is None


class StubPipelineRepoApproved:
    def list_pipelines(self):
        return [
            {
                **_BASE_PIPELINE,
                "is_active": True,
                "approval_state": "approved",
                "last_run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
                "last_business_date": "2026-01-08",
            }
        ]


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
