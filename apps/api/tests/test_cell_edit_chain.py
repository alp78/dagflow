"""Characterization tests for cell-edit → recalc → SSE event chain."""

from __future__ import annotations

from datetime import date
from unittest.mock import patch
from uuid import UUID

import pytest

RUN_ID = "8948c205-fe07-58ea-a625-a98cd99838b0"
SECURITY_TABLE = "review.security_master_daily"
APPROVAL_ID = 501

# Same shape as an entry of approval_rules.field_approvals in a workflow manifest.
SHARES_OUTSTANDING_RULE = {
    "columns": ["shares_outstanding_raw"],
    "operations": ["correction", "supersession"],
    "levels": 2,
    "reason_required": True,
}
HOLDINGS_RULE = {
    "columns": ["shares_held_raw", "reviewed_market_value_raw"],
    "operations": ["correction", "supersession", "creation", "deletion"],
    "levels": 1,
    "reason_required": False,
}


class StubCellEditRepo:
    """The DagflowRepository methods the cell-edit and recalc routes call."""

    def __init__(self, old_value=None):
        self.calls = []
        self.old_value = old_value

    def calls_named(self, name):
        return [call for call in self.calls if call[0] == name]

    def apply_cell_edit(self, payload):
        self.calls.append(("apply_cell_edit", payload))
        # Payload built by the SQL function review.apply_cell_edit.
        return {
            "review_row_id": payload["row_id"],
            "table_name": payload["review_table"],
            "column_name": payload["column_name"],
            "old_value": self.old_value,
            "new_value": payload["new_value"],
            "row_version": 2,
            "current_row_hash": "hash-after-edit",
        }

    def _review_row_context(self, review_table, row_id):
        self.calls.append(("_review_row_context", review_table, row_id))
        return {
            "pipeline_code": "security_shareholder",
            "dataset_code": "security_master",
            "run_id": UUID(RUN_ID),
            "business_date": date(2026, 1, 8),
        }

    def has_row_approval(self, pipeline_code, review_table, review_row_id):
        self.calls.append(("has_row_approval", pipeline_code, review_table, review_row_id))
        return None

    def create_field_approval(
        self,
        pipeline_code,
        run_id,
        dataset_code,
        review_table,
        review_row_id,
        column_name,
        operation,
        old_value,
        new_value,
        reason,
        requested_by,
        levels_required,
        change_log_id=None,
    ):
        self.calls.append(
            (
                "create_field_approval",
                {
                    "pipeline_code": pipeline_code,
                    "run_id": run_id,
                    "dataset_code": dataset_code,
                    "review_table": review_table,
                    "review_row_id": review_row_id,
                    "column_name": column_name,
                    "operation": operation,
                    "old_value": old_value,
                    "new_value": new_value,
                    "reason": reason,
                    "requested_by": requested_by,
                    "levels_required": levels_required,
                    "change_log_id": change_log_id,
                },
            )
        )
        return APPROVAL_ID

    def recalc_security(self, row_id, changed_by):
        self.calls.append(("recalc_security", row_id, changed_by))
        return {"row_id": row_id, "recalculated": True}

    def recalc_holding(self, row_id, changed_by):
        self.calls.append(("recalc_holding", row_id, changed_by))
        return {"row_id": row_id, "recalculated": True}


class StubCellEditRepoPermissionError:
    def apply_cell_edit(self, payload):
        raise PermissionError("Run is exported — edits are blocked.")


def test_cell_edit_calls_apply_with_correct_params(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")
    approval_rules()

    response = client.post(
        "/review/cell-edit",
        json={
            "review_table": "review.security_master_daily",
            "row_id": 42,
            "column_name": "shares_outstanding_raw",
            "new_value": "1000000",
            "changed_by": "should-be-overwritten",
        },
    )

    assert response.status_code == 200
    assert len(stub.calls) == 1
    name, payload = stub.calls[0]
    assert name == "apply_cell_edit"
    assert payload["changed_by"] == "alice"
    assert payload["column_name"] == "shares_outstanding_raw"
    assert payload["row_id"] == 42


def test_cell_edit_publishes_sse_event_with_sid(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")
    approval_rules()

    published = []
    with patch(
        "dagflow_api.routers.review.publish",
        side_effect=lambda table, event: published.append((table, event)),
    ):
        client.post(
            "/review/cell-edit",
            json={
                "review_table": "review.security_master_daily",
                "row_id": 42,
                "column_name": "shares_outstanding_raw",
                "new_value": "1000000",
            },
        )

    assert len(published) == 1
    table, event = published[0]
    assert table == "review.security_master_daily"
    assert event["type"] == "cell-edit"
    assert event["_sid"] == "sess-123"
    assert event["changed_by"] == "alice"
    assert event["row_id"] == 42
    assert event["column"] == "shares_outstanding_raw"


def test_cell_edit_returns_409_on_permission_error(
    client, override_repo, override_user, override_session
):
    override_repo(StubCellEditRepoPermissionError())
    override_user("alice")
    override_session("sess-123")

    response = client.post(
        "/review/cell-edit",
        json={
            "review_table": "review.security_master_daily",
            "row_id": 42,
            "column_name": "shares_outstanding_raw",
            "new_value": "1000000",
            "change_reason": "Annual report, page 12",
        },
    )

    assert response.status_code == 409
    body = response.json()
    assert body["error_code"] == "http_409"
    assert "exported" in body["message"].lower()


def test_recalc_security_broadcasts_recalc_event(
    client, override_repo, override_user, override_session
):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")

    broadcast = []
    with patch(
        "dagflow_api.routers.review.broadcast_all",
        side_effect=lambda event: broadcast.append(event),
    ):
        response = client.post("/review/recalculate/security", json={"row_id": 42})

    assert response.status_code == 200
    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "recalc"
    assert broadcast[0]["_sid"] == "sess-123"
    assert broadcast[0]["row_id"] == 42


def test_recalc_holding_broadcasts_recalc_event(
    client, override_repo, override_user, override_session
):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")

    broadcast = []
    with patch(
        "dagflow_api.routers.review.broadcast_all",
        side_effect=lambda event: broadcast.append(event),
    ):
        response = client.post("/review/recalculate/holding", json={"row_id": 99})

    assert response.status_code == 200
    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "recalc"
    assert broadcast[0]["row_id"] == 99


def test_cell_edit_response_returns_the_edit_payload(
    client, override_repo, override_user, override_session, approval_rules
):
    """Without an approval rule the response is the payload of review.apply_cell_edit."""
    stub = StubCellEditRepo(old_value="900000")
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")
    approval_rules()

    response = client.post(
        "/review/cell-edit",
        json={
            "review_table": "review.security_master_daily",
            "row_id": 42,
            "column_name": "shares_outstanding_raw",
            "new_value": "1000000",
        },
    )

    assert response.status_code == 200
    assert response.json() == {
        "review_row_id": 42,
        "table_name": "review.security_master_daily",
        "column_name": "shares_outstanding_raw",
        "old_value": "900000",
        "new_value": "1000000",
        "row_version": 2,
        "current_row_hash": "hash-after-edit",
    }


@pytest.mark.parametrize(
    ("old_value", "operation"),
    [(None, "correction"), ("900000", "supersession")],
)
def test_cell_edit_requests_field_approval_when_a_rule_covers_the_column(
    client, override_repo, override_user, override_session, approval_rules, old_value, operation
):
    stub = StubCellEditRepo(old_value=old_value)
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")
    requested_for = approval_rules(field_approvals=[HOLDINGS_RULE, SHARES_OUTSTANDING_RULE])

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/review/cell-edit",
            json={
                "review_table": SECURITY_TABLE,
                "row_id": 42,
                "column_name": "shares_outstanding_raw",
                "new_value": "1000000",
                "change_reason": "Restated filing",
            },
        )

    assert response.status_code == 200
    data = response.json()
    assert data["approval_id"] == APPROVAL_ID
    assert data["approval_pending"] is True
    assert requested_for == ["security_shareholder"]
    assert stub.calls_named("_review_row_context") == [("_review_row_context", SECURITY_TABLE, 42)]
    assert stub.calls_named("has_row_approval") == [
        ("has_row_approval", "security_shareholder", SECURITY_TABLE, 42)
    ]
    assert stub.calls_named("create_field_approval") == [
        (
            "create_field_approval",
            {
                "pipeline_code": "security_shareholder",
                "run_id": RUN_ID,
                "dataset_code": "security_master",
                "review_table": SECURITY_TABLE,
                "review_row_id": 42,
                "column_name": "shares_outstanding_raw",
                "operation": operation,
                "old_value": old_value,
                "new_value": "1000000",
                "reason": "Restated filing",
                "requested_by": "alice",
                "levels_required": 2,
                "change_log_id": None,
            },
        )
    ]
    assert broadcast == [
        {
            "type": "approval-requested",
            "_sid": "sess-123",
            "pipeline_code": "security_shareholder",
            "approval_id": APPROVAL_ID,
            "approval_type": "field",
            "review_row_id": 42,
            "column_name": "shares_outstanding_raw",
            "operation": operation,
            "requested_by": "alice",
            "levels_required": 2,
            "levels_completed": 0,
        }
    ]


def test_cell_edit_skips_approval_when_no_rule_covers_the_column(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")
    approval_rules(field_approvals=[HOLDINGS_RULE])

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/review/cell-edit",
            json={
                "review_table": SECURITY_TABLE,
                "row_id": 42,
                "column_name": "shares_outstanding_raw",
                "new_value": "1000000",
            },
        )

    assert response.status_code == 200
    data = response.json()
    assert "approval_id" not in data
    assert "approval_pending" not in data
    assert stub.calls_named("create_field_approval") == []
    assert broadcast == []


def test_cell_edit_followed_by_recalc_produces_both_events(
    client, override_repo, override_user, override_session, approval_rules
):
    """Full chain: cell edit → SSE publish, then recalc → SSE broadcast."""
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")
    approval_rules()

    published = []
    broadcast = []
    with patch(
        "dagflow_api.routers.review.publish",
        side_effect=lambda table, event: published.append((table, event)),
    ):
        client.post(
            "/review/cell-edit",
            json={
                "review_table": "review.security_master_daily",
                "row_id": 42,
                "column_name": "shares_outstanding_raw",
                "new_value": "999",
            },
        )

    with patch(
        "dagflow_api.routers.review.broadcast_all",
        side_effect=lambda event: broadcast.append(event),
    ):
        client.post("/review/recalculate/security", json={"row_id": 42})

    assert len(published) == 1
    assert published[0][1]["type"] == "cell-edit"
    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "recalc"
    assert [call[0] for call in stub.calls] == ["apply_cell_edit", "recalc_security"]
    assert stub.calls[0][1]["new_value"] == "999"
    assert stub.calls[1] == ("recalc_security", 42, "alice")


def test_cell_edit_changed_by_always_from_header(
    client, override_repo, override_user, override_session, approval_rules
):
    """The request body changed_by is overwritten by the X-Dagflow-User header."""
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("server-alice")
    override_session("sess-123")
    approval_rules()

    client.post(
        "/review/cell-edit",
        json={
            "review_table": "review.security_master_daily",
            "row_id": 42,
            "column_name": "shares_outstanding_raw",
            "new_value": "5000",
            "changed_by": "attacker",
        },
    )

    _, payload = stub.calls[0]
    assert payload["changed_by"] == "server-alice"


def test_cell_edit_without_a_required_reason_is_refused_before_anything_changes(
    client, override_repo, override_user, override_session, approval_rules
):
    """`reason_required` was declared in the manifest and read by nothing."""
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")
    approval_rules(field_approvals=[HOLDINGS_RULE, SHARES_OUTSTANDING_RULE])

    response = client.post(
        "/review/cell-edit",
        json={
            "review_table": SECURITY_TABLE,
            "row_id": 42,
            "column_name": "shares_outstanding_raw",
            "new_value": "1000000",
            "change_reason": "   ",
        },
    )

    assert response.status_code == 422
    body = response.json()
    # The UI waits for this code to ask the reviewer for the reason.
    assert body["error_code"] == "reason_required"
    assert body["message"] == "A reason is required to change shares_outstanding_raw."
    assert stub.calls == []


def test_cell_edit_on_a_column_that_wants_no_reason_goes_through_without_one(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")
    approval_rules(field_approvals=[HOLDINGS_RULE, SHARES_OUTSTANDING_RULE])

    with patch("dagflow_api.routers.review.broadcast_all"):
        response = client.post(
            "/review/cell-edit",
            json={
                "review_table": SECURITY_TABLE,
                "row_id": 42,
                "column_name": "reviewed_market_value_raw",
                "new_value": "1000000",
            },
        )

    assert response.status_code == 200
    assert len(stub.calls_named("apply_cell_edit")) == 1
