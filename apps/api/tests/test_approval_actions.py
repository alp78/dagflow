"""The last approval of a requested validation is what carries it out."""

from __future__ import annotations

from datetime import date
from unittest.mock import patch
from uuid import UUID

import pytest

RUN_ID = UUID("8948c205-fe07-58ea-a625-a98cd99838b0")


class StubApprovalRepo:
    """The DagflowRepository methods the approve route calls."""

    def __init__(
        self,
        *,
        approval_type="action",
        operation="validate_export",
        status="approved",
        scope="security_master",
    ):
        self.calls: list[tuple[object, ...]] = []
        self.scope = scope
        self.decision = {
            "approval_id": 7,
            "decided_by": "bob",
            "level_number": 1,
            "levels_completed": 1,
            "levels_required": 1,
            "approval_status": status,
            "approval_type": approval_type,
            "review_table": None,
            "review_row_id": None,
            "column_name": None,
            "operation": operation,
        }
        self.refusal = ""

    def record_approval_decision(self, pipeline_code, approval_id, decided_by):
        self.calls.append(("record_approval_decision", pipeline_code, approval_id, decided_by))
        return dict(self.decision)

    def get_approval_request_with_date(self, pipeline_code, approval_id):
        self.calls.append(("get_approval_request_with_date", pipeline_code, approval_id))
        return {
            "approval_id": approval_id,
            "run_id": RUN_ID,
            "pipeline_code": pipeline_code,
            "dataset_code": self.scope,
            "approval_type": "action",
            "operation": "validate_export",
            "reason": "Quarter end",
            "requested_by": "alice",
            "approval_status": "approved",
            "business_date": date(2026, 1, 8),
        }

    def call_workflow_action(self, function_name, payload):
        self.calls.append(("call_workflow_action", function_name, payload))
        if self.refusal:
            raise PermissionError(self.refusal)
        return {"review_state": "approved", "dataset_code": payload["dataset_code"]}


def _approve(client):
    return client.post(
        "/approvals/approve?pipeline_code=security_shareholder", json={"approval_id": 7}
    )


def test_the_last_approval_of_a_validation_validates_the_dataset(
    client, override_repo, override_user, override_session
):
    """The request used to reach `approved` and nothing ran: the dataset stayed
    where it was, and asking again opened a second request."""
    stub = StubApprovalRepo()
    override_repo(stub)
    override_user("bob")
    override_session("sess-9")

    broadcast = []
    with patch("dagflow_api.routers.approvals.broadcast_all", side_effect=broadcast.append):
        response = _approve(client)

    assert response.status_code == 200
    assert response.json()["workflow"] == {
        "review_state": "approved",
        "dataset_code": "security_master",
    }
    # Validated for the run that was asked about, under the person who asked.
    assert stub.calls[-1] == (
        "call_workflow_action",
        "validate_dataset",
        {
            "pipeline_code": "security_shareholder",
            "dataset_code": "security_master",
            "run_id": RUN_ID,
            "business_date": date(2026, 1, 8),
            "actor": "alice",
            "notes": "Quarter end",
        },
    )
    assert [event["type"] for event in broadcast] == [
        "approval-decided",
        "approval-completed",
        "dataset-validated",
    ]
    assert broadcast[-1] == {
        "type": "dataset-validated",
        "_sid": "sess-9",
        "changed_by": "alice",
        "dataset_code": "security_master",
    }


@pytest.mark.parametrize(
    "stub",
    [
        StubApprovalRepo(status="pending_approval"),
        StubApprovalRepo(approval_type="field", operation="correction"),
    ],
    ids=["a level is still missing", "the approval of a field edit"],
)
def test_nothing_is_validated_by_any_other_approval(
    client, override_repo, override_user, override_session, stub
):
    override_repo(stub)
    override_user("bob")
    override_session("sess-9")

    with patch("dagflow_api.routers.approvals.broadcast_all"):
        response = _approve(client)

    assert response.status_code == 200
    assert "workflow" not in response.json()
    assert [call[0] for call in stub.calls] == ["record_approval_decision"]


def test_an_approved_validation_that_cannot_run_says_why(
    client, override_repo, override_user, override_session
):
    stub = StubApprovalRepo()
    stub.refusal = "This run has already been exported."
    override_repo(stub)
    override_user("bob")
    override_session("sess-9")

    with patch("dagflow_api.routers.approvals.broadcast_all"):
        response = _approve(client)

    assert response.status_code == 409
    assert response.json()["message"] == (
        "The request is approved, but the validation could not run: "
        "This run has already been exported."
    )


def test_the_last_approval_of_a_workspace_request_validates_every_dataset(
    client, override_repo, override_user, override_session
):
    """The request the review screen opens covers the whole workspace."""
    stub = StubApprovalRepo(scope="*")
    override_repo(stub)
    override_user("bob")
    override_session("sess-9")

    broadcast = []
    with patch("dagflow_api.routers.approvals.broadcast_all", side_effect=broadcast.append):
        response = _approve(client)

    assert response.status_code == 200
    validated = [call[2] for call in stub.calls if call[0] == "call_workflow_action"]
    # In the order the direct route takes them: holdings stay locked until the
    # security master is validated.
    assert [payload["dataset_code"] for payload in validated] == [
        "security_master",
        "shareholder_holdings",
    ]
    for payload in validated:
        assert payload["run_id"] == RUN_ID
        assert payload["business_date"] == date(2026, 1, 8)
        assert payload["actor"] == "alice"
    assert response.json()["workflow"]["dataset_code"] == "shareholder_holdings"
    assert broadcast[-1] == {
        "type": "workspace-approved",
        "_sid": "sess-9",
        "changed_by": "alice",
        "pipeline_code": "security_shareholder",
        "business_date": "2026-01-08",
        "run_id": str(RUN_ID),
    }
