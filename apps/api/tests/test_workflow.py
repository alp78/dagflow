from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest
from dagflow_api.dependencies import get_repository
from dagflow_api.main import app
from dagflow_api.routers import workflow as workflow_router
from fastapi.testclient import TestClient

_STALE = pytest.mark.xfail(
    reason="App startup lifecycle changed — dependency injection needs app.state.database",
    strict=True,
)


VALIDATE_EXPORT_RULE = {"action": "validate_export", "levels": 1, "reason_required": False}


class StubWorkflowRepository:
    pending_approval_count = 0

    def __init__(self) -> None:
        self.calls: list[tuple[object, ...]] = []

    def count_pending_approvals(self, run_id: str, pipeline_code: str) -> int:
        self.calls.append(("count_pending_approvals", run_id, pipeline_code))
        return self.pending_approval_count

    snapshot_refusal: str = ""

    def ensure_current_review_snapshot(self, dataset_code: str, run_id: UUID) -> None:
        self.calls.append(("ensure_current_review_snapshot", dataset_code, run_id))
        if self.snapshot_refusal:
            raise PermissionError(self.snapshot_refusal)

    def create_action_approval(
        self,
        pipeline_code: str,
        run_id: str,
        dataset_code: str,
        operation: str,
        reason: str | None,
        requested_by: str,
        levels_required: int,
    ) -> int:
        self.calls.append(
            (
                "create_action_approval",
                {
                    "pipeline_code": pipeline_code,
                    "run_id": run_id,
                    "dataset_code": dataset_code,
                    "operation": operation,
                    "reason": reason,
                    "requested_by": requested_by,
                    "levels_required": levels_required,
                },
            )
        )
        return 9001

    def call_workflow_action(
        self,
        function_name: str,
        payload: dict[str, object],
    ) -> dict[str, object]:
        assert function_name == "validate_dataset"
        self.calls.append(("call_workflow_action", function_name, payload))
        return {
            "pipeline_code": str(payload["pipeline_code"]),
            "dataset_code": str(payload["dataset_code"]),
            "run_id": str(payload["run_id"]),
            "business_date": str(payload["business_date"]),
            "review_state": "approved",
        }

    def get_pipeline_execution_status(
        self,
        run_ids: list[UUID],
        relations_by_run_id: dict[UUID, str] | None = None,
        pipeline_code: str = "",
    ) -> dict[str, object]:
        self.calls.append(("get_pipeline_execution_status", run_ids, pipeline_code))
        return {
            "run_ids": [str(run_id) for run_id in run_ids],
            "is_complete": False,
            "runs": [
                {
                    "pipeline_code": "security_shareholder",
                    "dataset_code": "security_master",
                    "run_id": str(run_ids[0]),
                    "business_date": "2026-01-08",
                    "status": "running",
                    "started_at": None,
                    "ended_at": None,
                    "relation": (relations_by_run_id or {}).get(run_ids[0], "primary"),
                    "metadata": {},
                    "current_step_label": "Capture SEC tickers",
                    "completed_step_count": 1,
                    "total_step_count": 6,
                    "steps": [
                        {
                            "step_key": "sec_company_tickers_capture",
                            "step_label": "Capture SEC tickers",
                            "step_group": "source_capture",
                            "sort_order": 10,
                            "status": "running",
                            "started_at": None,
                            "ended_at": None,
                            "metadata": {},
                        }
                    ],
                }
            ],
        }

    def get_export_artifact_path(
        self, run_id: UUID, artifact_name: str, pipeline_code: str = ""
    ) -> Path:
        assert str(run_id) == "8948c205-fe07-58ea-a625-a98cd99838b0"
        assert artifact_name == "reviewed.csv"
        return Path("/tmp/reviewed.csv")


@_STALE
def test_launch_pipeline_load_route_returns_run_graph(monkeypatch) -> None:
    def fake_launch_pipeline_for_date(pipeline_code: str, business_date) -> dict[str, object]:
        assert pipeline_code == "security_master"
        assert str(business_date) == "2026-01-08"
        return {
            "requested_pipeline_code": "security_master",
            "dataset_code": "security_master",
            "business_date": "2026-01-08",
            "requested_run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
            "run_ids": ["8948c205-fe07-58ea-a625-a98cd99838b0"],
            "runs": [
                {
                    "pipeline_code": "security_master",
                    "dataset_code": "security_master",
                    "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
                    "business_date": "2026-01-08",
                    "status": "queued",
                    "relation": "primary",
                    "steps": [],
                }
            ],
            "already_running": False,
        }

    monkeypatch.setattr(workflow_router, "launch_pipeline_for_date", fake_launch_pipeline_for_date)

    client = TestClient(app)
    response = client.post(
        "/workflow/load-date/launch",
        json={
            "pipeline_code": "security_master",
            "dataset_code": "security_master",
            "business_date": "2026-01-08",
            "actor": "ui",
        },
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["requested_run_id"] == "8948c205-fe07-58ea-a625-a98cd99838b0"
    assert payload["runs"][0]["status"] == "queued"


def test_execution_status_route_returns_step_graph() -> None:
    stub = StubWorkflowRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    try:
        client = TestClient(app)

        response = client.get(
            "/workflow/execution-status",
            params={
                "run_ids": "8948c205-fe07-58ea-a625-a98cd99838b0",
                "relations": "8948c205-fe07-58ea-a625-a98cd99838b0:primary",
                "pipeline_code": "security_shareholder",
            },
        )

        assert response.status_code == 200
        payload = response.json()
        assert payload["is_complete"] is False
        assert payload["runs"][0]["relation"] == "primary"
        assert payload["runs"][0]["steps"][0]["step_label"] == "Capture SEC tickers"
        assert stub.calls == [
            (
                "get_pipeline_execution_status",
                [UUID("8948c205-fe07-58ea-a625-a98cd99838b0")],
                "security_shareholder",
            )
        ]
    finally:
        app.dependency_overrides.clear()


def test_validate_route_approves_security_stage_without_launching_export(approval_rules) -> None:
    stub = StubWorkflowRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    approval_rules()
    try:
        client = TestClient(app)
        response = client.post(
            "/workflow/validate",
            json={
                "pipeline_code": "security_shareholder",
                "dataset_code": "security_master",
                "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
                "business_date": "2026-01-08",
                "actor": "ui",
                "notes": "Approve and export",
            },
            headers={"X-Dagflow-User": "alice"},
        )

        assert response.status_code == 200
        payload = response.json()
        assert payload["workflow"]["review_state"] == "approved"
        assert payload["export_launch"] is None
        assert [call[0] for call in stub.calls] == [
            "count_pending_approvals",
            "call_workflow_action",
        ]
        assert stub.calls[0] == (
            "count_pending_approvals",
            "8948c205-fe07-58ea-a625-a98cd99838b0",
            "security_shareholder",
        )
        # The actor is the authenticated user, never the one named in the body.
        assert stub.calls[1][2]["actor"] == "alice"
        assert stub.calls[1][2]["dataset_code"] == "security_master"
    finally:
        app.dependency_overrides.clear()


def test_validate_route_is_refused_while_approvals_are_pending(approval_rules) -> None:
    class PendingApprovalsRepository(StubWorkflowRepository):
        pending_approval_count = 2

    stub = PendingApprovalsRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    approval_rules()
    try:
        client = TestClient(app)
        response = client.post(
            "/workflow/validate",
            json={
                "pipeline_code": "security_shareholder",
                "dataset_code": "security_master",
                "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
                "business_date": "2026-01-08",
            },
        )

        assert response.status_code == 409
        assert response.json()["message"] == "Cannot validate: 2 approval(s) pending"
        assert [call[0] for call in stub.calls] == ["count_pending_approvals"]
    finally:
        app.dependency_overrides.clear()


def test_validate_route_requests_approval_when_validate_export_needs_one(approval_rules) -> None:
    stub = StubWorkflowRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    requested_for = approval_rules(action_approvals=[VALIDATE_EXPORT_RULE])
    broadcast: list[dict[str, object]] = []
    try:
        client = TestClient(app)
        with patch("dagflow_api.routers.workflow.broadcast_all", side_effect=broadcast.append):
            response = client.post(
                "/workflow/validate",
                json={
                    "pipeline_code": "security_shareholder",
                    "dataset_code": "security_master",
                    "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
                    "business_date": "2026-01-08",
                    "notes": "Approve and export",
                },
                headers={"X-Dagflow-User": "alice", "X-Dagflow-Session": "sess-1"},
            )

        assert response.status_code == 200
        assert response.json() == {
            "workflow": {"approval_id": 9001, "approval_pending": True},
            "export_launch": None,
            "export_error": None,
        }
        assert requested_for == ["security_shareholder"]
        # The dataset is not validated: the request waits for its approval.
        assert [call[0] for call in stub.calls] == [
            "count_pending_approvals",
            "ensure_current_review_snapshot",
            "create_action_approval",
        ]
        assert stub.calls[2][1] == {
            "pipeline_code": "security_shareholder",
            "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
            "dataset_code": "security_master",
            "operation": "validate_export",
            "reason": "Approve and export",
            "requested_by": "alice",
            "levels_required": 1,
        }
        assert broadcast == [
            {
                "type": "approval-requested",
                "_sid": "sess-1",
                "pipeline_code": "security_shareholder",
                "approval_id": 9001,
                "approval_type": "action",
                "review_row_id": None,
                "column_name": None,
                "operation": "validate_export",
                "requested_by": "alice",
                "levels_required": 1,
                "levels_completed": 0,
            }
        ]
    finally:
        app.dependency_overrides.clear()


@_STALE
def test_validate_route_approves_holdings_and_launches_workspace_export(
    monkeypatch,
) -> None:
    app.dependency_overrides[get_repository] = lambda: StubWorkflowRepository()

    def fake_launch_workspace_export(
        pipeline_code: str,
        business_date,
    ) -> dict[str, object]:
        assert pipeline_code == "shareholder_holdings"
        assert str(business_date) == "2026-01-08"
        return {
            "requested_pipeline_code": "shareholder_holdings",
            "dataset_code": "shareholder_holdings",
            "business_date": "2026-01-08",
            "requested_run_id": "c3a04810-4cf6-55dd-8779-ca12b23aa58a",
            "run_ids": [
                "8948c205-fe07-58ea-a625-a98cd99838b0",
                "c3a04810-4cf6-55dd-8779-ca12b23aa58a",
            ],
            "runs": [
                {
                    "pipeline_code": "security_master",
                    "dataset_code": "security_master",
                    "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
                    "business_date": "2026-01-08",
                    "status": "approved",
                    "relation": "prerequisite",
                    "steps": [],
                },
                {
                    "pipeline_code": "shareholder_holdings",
                    "dataset_code": "shareholder_holdings",
                    "run_id": "c3a04810-4cf6-55dd-8779-ca12b23aa58a",
                    "business_date": "2026-01-08",
                    "status": "approved",
                    "relation": "primary",
                    "steps": [],
                },
            ],
            "already_running": False,
        }

    monkeypatch.setattr(workflow_router, "launch_workspace_export", fake_launch_workspace_export)
    try:
        client = TestClient(app)
        response = client.post(
            "/workflow/validate",
            json={
                "pipeline_code": "shareholder_holdings",
                "dataset_code": "shareholder_holdings",
                "run_id": "c3a04810-4cf6-55dd-8779-ca12b23aa58a",
                "business_date": "2026-01-08",
                "actor": "ui",
                "notes": "Approve holdings and export workspace",
            },
        )

        assert response.status_code == 200
        payload = response.json()
        assert payload["workflow"]["review_state"] == "approved"
        assert payload["export_launch"]["requested_pipeline_code"] == "shareholder_holdings"
        assert len(payload["export_launch"]["runs"]) == 2
    finally:
        app.dependency_overrides.clear()


def test_validate_route_blocks_holdings_until_security_master_is_approved(approval_rules) -> None:
    class LockedHoldingsRepository(StubWorkflowRepository):
        def call_workflow_action(
            self,
            function_name: str,
            payload: dict[str, object],
        ) -> dict[str, object]:
            assert function_name == "validate_dataset"
            assert payload["dataset_code"] == "shareholder_holdings"
            raise PermissionError(
                "Validate Security Master first. Shareholder Holdings only becomes "
                "editable after Security Master is approved."
            )

    app.dependency_overrides[get_repository] = lambda: LockedHoldingsRepository()
    approval_rules()
    broadcast: list[dict[str, object]] = []
    try:
        client = TestClient(app)
        with patch("dagflow_api.routers.workflow.broadcast_all", side_effect=broadcast.append):
            response = client.post(
                "/workflow/validate",
                json={
                    "pipeline_code": "security_shareholder",
                    "dataset_code": "shareholder_holdings",
                    "run_id": "c3a04810-4cf6-55dd-8779-ca12b23aa58a",
                    "business_date": "2026-01-08",
                    "actor": "ui",
                    "notes": "Approve holdings",
                },
            )

        assert response.status_code == 409
        body = response.json()
        assert body["error_code"] == "http_409"
        assert "Validate Security Master first" in body["message"]
        assert broadcast == []
    finally:
        app.dependency_overrides.clear()


def test_export_artifact_route_streams_file(tmp_path) -> None:
    artifact_path = tmp_path / "reviewed.csv"
    artifact_path.write_text("ticker\nAAPL\n", encoding="utf-8")

    class ArtifactRepository(StubWorkflowRepository):
        def get_export_artifact_path(
            self, run_id: UUID, artifact_name: str, pipeline_code: str = ""
        ) -> Path:
            assert str(run_id) == "8948c205-fe07-58ea-a625-a98cd99838b0"
            assert artifact_name == "reviewed.csv"
            return artifact_path

    app.dependency_overrides[get_repository] = lambda: ArtifactRepository()
    try:
        client = TestClient(app)
        response = client.get(
            "/workflow/export-artifacts/8948c205-fe07-58ea-a625-a98cd99838b0/reviewed.csv"
        )

        assert response.status_code == 200
        assert response.text == "ticker\nAAPL\n"
    finally:
        app.dependency_overrides.clear()


@_STALE
def test_reset_workbench_route_calls_runner(monkeypatch) -> None:
    def fake_reset_workbench(*, actor: str, notes: str | None = None) -> dict[str, object]:
        assert actor == "ui"
        assert notes == "Reset from workbench"
        return {
            "workspace": "review",
            "pipelines": [
                {"pipeline_code": "security_master"},
                {"pipeline_code": "shareholder_holdings"},
            ],
        }

    monkeypatch.setattr(workflow_router, "reset_workbench", fake_reset_workbench)

    client = TestClient(app)
    response = client.post(
        "/workflow/reset-workbench",
        json={"actor": "ui", "notes": "Reset from workbench"},
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["workspace"] == "review"
    assert [entry["pipeline_code"] for entry in payload["pipelines"]] == [
        "security_master",
        "shareholder_holdings",
    ]


_VALIDATE = {
    "pipeline_code": "security_shareholder",
    "dataset_code": "security_master",
    "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
    "business_date": "2026-01-08",
}


def test_validate_route_opens_no_request_for_a_run_that_cannot_be_validated(
    approval_rules,
) -> None:
    """Nobody should be asked to approve what could never be carried out."""
    stub = StubWorkflowRepository()
    stub.snapshot_refusal = "This run has already been exported."
    app.dependency_overrides[get_repository] = lambda: stub
    approval_rules(action_approvals=[VALIDATE_EXPORT_RULE])
    try:
        response = TestClient(app).post(
            "/workflow/validate", json=_VALIDATE, headers={"X-Dagflow-User": "alice"}
        )
        assert response.status_code == 409
        assert "already been exported" in response.json()["message"]
        assert "create_action_approval" not in [call[0] for call in stub.calls]
    finally:
        app.dependency_overrides.clear()


def test_validate_route_wants_the_reason_its_rule_requires(approval_rules) -> None:
    stub = StubWorkflowRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    approval_rules(action_approvals=[{**VALIDATE_EXPORT_RULE, "reason_required": True}])
    try:
        client = TestClient(app)
        refused = client.post(
            "/workflow/validate", json=_VALIDATE, headers={"X-Dagflow-User": "alice"}
        )
        assert refused.status_code == 422
        assert refused.json()["error_code"] == "reason_required"
        assert "create_action_approval" not in [call[0] for call in stub.calls]

        with patch("dagflow_api.routers.workflow.broadcast_all"):
            accepted = client.post(
                "/workflow/validate",
                json={**_VALIDATE, "notes": "Quarter end"},
                headers={"X-Dagflow-User": "alice"},
            )
        assert accepted.status_code == 200
        assert accepted.json()["workflow"] == {"approval_id": 9001, "approval_pending": True}
    finally:
        app.dependency_overrides.clear()


def test_validate_workspace_says_so_when_the_pipeline_has_no_dataset(monkeypatch) -> None:
    """It used to fall through the empty loop and fail on a name never bound."""
    stub = StubWorkflowRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    monkeypatch.setattr(workflow_router, "dataset_codes_for_pipeline", lambda _code: [])
    try:
        response = TestClient(app).post(
            "/workflow/validate-workspace",
            json={
                "pipeline_code": "esg_risk_signal",
                "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
                "business_date": "2026-01-08",
            },
            headers={"X-Dagflow-User": "alice"},
        )
        assert response.status_code == 404
        assert response.json()["message"] == (
            "Pipeline 'esg_risk_signal' has no dataset to validate."
        )
        assert stub.calls == []
    finally:
        app.dependency_overrides.clear()


_WORKSPACE = {
    "pipeline_code": "security_shareholder",
    "run_id": "8948c205-fe07-58ea-a625-a98cd99838b0",
    "business_date": "2026-01-08",
}
_RUN = UUID("8948c205-fe07-58ea-a625-a98cd99838b0")


def test_validate_workspace_waits_for_the_approval_its_rule_requires(approval_rules) -> None:
    """The route the review screen calls. It validated and exported at once,
    whatever the manifest said about validate_export."""
    stub = StubWorkflowRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    approval_rules(action_approvals=[VALIDATE_EXPORT_RULE])
    broadcast: list[dict[str, object]] = []
    try:
        with patch("dagflow_api.routers.workflow.broadcast_all", side_effect=broadcast.append):
            response = TestClient(app).post(
                "/workflow/validate-workspace",
                json=_WORKSPACE,
                headers={"X-Dagflow-User": "alice", "X-Dagflow-Session": "sess-1"},
            )

        assert response.status_code == 200
        assert response.json() == {
            "workflow": {"approval_id": 9001, "approval_pending": True},
            "export_launch": None,
        }
        # One request for the whole workspace, and nothing validated yet.
        assert stub.calls == [
            ("count_pending_approvals", str(_RUN), "security_shareholder"),
            ("ensure_current_review_snapshot", "security_master", _RUN),
            ("ensure_current_review_snapshot", "shareholder_holdings", _RUN),
            (
                "create_action_approval",
                {
                    "pipeline_code": "security_shareholder",
                    "run_id": str(_RUN),
                    "dataset_code": "*",
                    "operation": "validate_export",
                    "reason": None,
                    "requested_by": "alice",
                    "levels_required": 1,
                },
            ),
        ]
        assert [event["type"] for event in broadcast] == ["approval-requested"]
        assert broadcast[0]["approval_type"] == "action"
        assert broadcast[0]["operation"] == "validate_export"
    finally:
        app.dependency_overrides.clear()


def test_validate_workspace_refuses_while_approvals_are_pending(approval_rules) -> None:
    stub = StubWorkflowRepository()
    stub.pending_approval_count = 2
    app.dependency_overrides[get_repository] = lambda: stub
    approval_rules()
    try:
        response = TestClient(app).post(
            "/workflow/validate-workspace", json=_WORKSPACE, headers={"X-Dagflow-User": "alice"}
        )
        assert response.status_code == 409
        assert response.json()["message"] == "Cannot validate: 2 approval(s) pending"
        assert [call[0] for call in stub.calls] == ["count_pending_approvals"]
    finally:
        app.dependency_overrides.clear()


def test_validate_workspace_validates_at_once_when_no_rule_gates_it(approval_rules) -> None:
    stub = StubWorkflowRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    approval_rules()
    broadcast: list[dict[str, object]] = []
    try:
        with patch("dagflow_api.routers.workflow.broadcast_all", side_effect=broadcast.append):
            response = TestClient(app).post(
                "/workflow/validate-workspace",
                json=_WORKSPACE,
                headers={"X-Dagflow-User": "alice", "X-Dagflow-Session": "sess-1"},
            )

        assert response.status_code == 200
        validated = [
            call[2]["dataset_code"] for call in stub.calls if call[0] == "call_workflow_action"
        ]
        assert validated == ["security_master", "shareholder_holdings"]
        # The event names its pipeline, so the review screen of another
        # workflow does not take it for its own.
        assert broadcast == [
            {
                "type": "workspace-approved",
                "_sid": "sess-1",
                "changed_by": "alice",
                "pipeline_code": "security_shareholder",
                "business_date": "2026-01-08",
                "run_id": str(_RUN),
            }
        ]
    finally:
        app.dependency_overrides.clear()


def test_validate_workspace_wants_the_reason_its_rule_requires(approval_rules) -> None:
    stub = StubWorkflowRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    approval_rules(action_approvals=[{**VALIDATE_EXPORT_RULE, "reason_required": True}])
    try:
        response = TestClient(app).post(
            "/workflow/validate-workspace", json=_WORKSPACE, headers={"X-Dagflow-User": "alice"}
        )
        assert response.status_code == 422
        body = response.json()
        assert body["error_code"] == "reason_required"
        assert body["message"] == "A reason is required to validate and export the workspace."
        assert "create_action_approval" not in [call[0] for call in stub.calls]
    finally:
        app.dependency_overrides.clear()
