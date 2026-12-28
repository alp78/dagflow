"""Characterization tests for soft-delete holding lifecycle (add/delete/restore)."""

from __future__ import annotations

from datetime import date
from unittest.mock import patch
from uuid import UUID

RUN_ID = "8948c205-fe07-58ea-a625-a98cd99838b0"
PIPELINE_CODE = "security_shareholder"
HOLDINGS_TABLE = "review.shareholder_holdings_daily"
EDITABLE_COLUMNS = ["shares_held_raw", "reviewed_market_value_raw"]

# Same shape as an entry of approval_rules.field_approvals in a workflow manifest.
HOLDINGS_RULE = {
    "columns": EDITABLE_COLUMNS,
    "operations": ["correction", "supersession", "creation", "deletion"],
    "levels": 1,
    "reason_required": False,
}


class StubHoldingRepo:
    """The DagflowRepository methods the holding add, delete and restore routes call."""

    def __init__(self, invalidated_per_row=0, already_deleted=()):
        self.calls = []
        self.invalidated_per_row = invalidated_per_row
        self.already_deleted = set(already_deleted)
        self.last_approval_id = 700

    def calls_named(self, name):
        return [call for call in self.calls if call[0] == name]

    def add_holding_row(
        self, security_review_row_id, filer_name, shares_held_raw, market_value_raw, changed_by
    ):
        self.calls.append(("add_holding_row", security_review_row_id, changed_by))
        # Payload built by the SQL function review.add_holding_row: the id and the whole row.
        return {
            "row_id": 999,
            "row": {
                "review_row_id": 999,
                "run_id": RUN_ID,
                "security_review_row_id": security_review_row_id,
                "filer_name": filer_name,
                "shares_held_raw": shares_held_raw,
                "reviewed_market_value_raw": market_value_raw,
            },
        }

    def get_row_editable_snapshot(self, pipeline_code, review_table, review_row_id, columns):
        self.calls.append(
            ("get_row_editable_snapshot", pipeline_code, review_table, review_row_id, columns)
        )
        return dict.fromkeys(columns, review_row_id * 10)

    def _review_row_context(self, review_table, row_id):
        self.calls.append(("_review_row_context", review_table, row_id))
        return {
            "pipeline_code": PIPELINE_CODE,
            "dataset_code": "shareholder_holdings",
            "run_id": UUID(RUN_ID),
            "business_date": date(2026, 1, 8),
        }

    def delete_holding_rows(self, row_ids, changed_by):
        self.calls.append(("delete_holding_rows", row_ids, changed_by))
        # Payload built by the SQL function review.delete_holding_rows, which
        # leaves out a row that is already deleted. Its count is null, not zero,
        # when nothing was deleted: array_length of an empty array.
        deleted = [rid for rid in row_ids if rid not in self.already_deleted]
        return {"deleted_row_ids": deleted, "deleted_count": len(deleted) or None}

    def restore_holding_rows(self, row_ids, changed_by):
        self.calls.append(("restore_holding_rows", row_ids, changed_by))
        # Payload built by the SQL function review.restore_holding_rows.
        return {"restored_row_ids": row_ids, "restored_count": len(row_ids)}

    def invalidate_row_approvals(self, pipeline_code, review_table, review_row_id):
        self.calls.append(("invalidate_row_approvals", pipeline_code, review_table, review_row_id))
        return self.invalidated_per_row

    def create_row_approval(
        self,
        pipeline_code,
        run_id,
        dataset_code,
        review_table,
        review_row_id,
        operation,
        row_snapshot,
        reason,
        requested_by,
        levels_required,
    ):
        self.calls.append(
            (
                "create_row_approval",
                {
                    "pipeline_code": pipeline_code,
                    "run_id": run_id,
                    "dataset_code": dataset_code,
                    "review_table": review_table,
                    "review_row_id": review_row_id,
                    "operation": operation,
                    "row_snapshot": row_snapshot,
                    "reason": reason,
                    "requested_by": requested_by,
                    "levels_required": levels_required,
                },
            )
        )
        self.last_approval_id += 1
        return self.last_approval_id


class StubHoldingRepoPermissionError(StubHoldingRepo):
    def delete_holding_rows(self, row_ids, changed_by):
        raise PermissionError("Run is exported")

    def restore_holding_rows(self, row_ids, changed_by):
        raise PermissionError("Run is exported")


def test_add_holding_row_calls_repository(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")
    approval_rules()

    with patch("dagflow_api.routers.review.broadcast_all"):
        response = client.post(
            "/review/holding/add-row",
            json={
                "security_review_row_id": 10,
                "filer_name": "Test Filer",
                "shares_held_raw": 50000,
                "market_value_raw": 1000000,
            },
        )

    assert response.status_code == 200
    assert stub.calls == [("add_holding_row", 10, "alice")]
    assert response.json()["row_id"] == 999
    assert "approval_pending" not in response.json()


def test_add_holding_row_publishes_sse_event(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")
    approval_rules()

    broadcast = []
    with patch(
        "dagflow_api.routers.review.broadcast_all",
        side_effect=lambda event: broadcast.append(event),
    ):
        client.post(
            "/review/holding/add-row",
            json={
                "security_review_row_id": 10,
                "filer_name": "Test Filer",
                "shares_held_raw": 50000,
                "market_value_raw": 1000000,
            },
        )

    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "holding-row-added"
    assert broadcast[0]["new_row_id"] == 999
    assert broadcast[0]["_sid"] == "sess-1"


def test_add_holding_row_requests_row_approval_when_creation_needs_one(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")
    requested_for = approval_rules(field_approvals=[HOLDINGS_RULE])

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/review/holding/add-row",
            json={
                "security_review_row_id": 10,
                "filer_name": "Test Filer",
                "shares_held_raw": 50000,
                "market_value_raw": 1000000,
            },
        )

    assert response.status_code == 200
    data = response.json()
    assert data["approval_id"] == 701
    assert data["approval_pending"] is True
    assert requested_for == [PIPELINE_CODE]
    # The row returned by the insert carries its run_id, so no extra lookup is made.
    assert stub.calls_named("_review_row_context") == []
    assert stub.calls_named("create_row_approval") == [
        (
            "create_row_approval",
            {
                "pipeline_code": PIPELINE_CODE,
                "run_id": RUN_ID,
                "dataset_code": "shareholder_holdings",
                "review_table": HOLDINGS_TABLE,
                "review_row_id": 999,
                "operation": "creation",
                "row_snapshot": {
                    "filer_name": "Test Filer",
                    "shares_held_raw": 50000.0,
                    "reviewed_market_value_raw": 1000000.0,
                },
                "reason": None,
                "requested_by": "alice",
                "levels_required": 1,
            },
        )
    ]
    assert [event["type"] for event in broadcast] == ["holding-row-added", "approval-requested"]
    assert broadcast[1] == {
        "type": "approval-requested",
        "_sid": "sess-1",
        "pipeline_code": PIPELINE_CODE,
        "approval_id": 701,
        "approval_type": "row",
        "review_row_id": 999,
        "column_name": None,
        "operation": "creation",
        "requested_by": "alice",
        "levels_required": 1,
        "levels_completed": 0,
    }


def test_delete_holding_rows_calls_repository(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")
    approval_rules()

    with patch("dagflow_api.routers.review.broadcast_all"):
        response = client.post(
            "/review/holding/delete-rows",
            json={
                "row_ids": [101, 102],
                "security_review_row_id": 10,
            },
        )

    assert response.status_code == 200
    assert stub.calls_named("delete_holding_rows") == [("delete_holding_rows", [101, 102], "alice")]
    assert response.json() == {"deleted_row_ids": [101, 102], "deleted_count": 2}
    assert stub.calls_named("create_row_approval") == []


def test_delete_holding_rows_publishes_sse_event(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")
    approval_rules()

    broadcast = []
    with patch(
        "dagflow_api.routers.review.broadcast_all",
        side_effect=lambda event: broadcast.append(event),
    ):
        client.post(
            "/review/holding/delete-rows",
            json={
                "row_ids": [101, 102],
                "security_review_row_id": 10,
            },
        )

    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "holding-rows-deleted"
    assert broadcast[0]["deleted_row_ids"] == [101, 102]
    assert broadcast[0]["_sid"] == "sess-1"


def test_delete_holding_rows_requests_row_approval_with_the_values_read_before_deletion(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")
    approval_rules(field_approvals=[HOLDINGS_RULE])

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/review/holding/delete-rows",
            json={
                "row_ids": [101, 102],
                "security_review_row_id": 10,
            },
        )

    assert response.status_code == 200
    names = [call[0] for call in stub.calls]
    assert names == [
        "get_row_editable_snapshot",
        "_review_row_context",
        "get_row_editable_snapshot",
        "delete_holding_rows",
        "create_row_approval",
        "create_row_approval",
    ]
    assert stub.calls_named("get_row_editable_snapshot") == [
        ("get_row_editable_snapshot", PIPELINE_CODE, HOLDINGS_TABLE, 101, EDITABLE_COLUMNS),
        ("get_row_editable_snapshot", PIPELINE_CODE, HOLDINGS_TABLE, 102, EDITABLE_COLUMNS),
    ]
    assert stub.calls_named("_review_row_context") == [("_review_row_context", HOLDINGS_TABLE, 101)]
    approvals = [call[1] for call in stub.calls_named("create_row_approval")]
    assert [approval["review_row_id"] for approval in approvals] == [101, 102]
    assert [approval["row_snapshot"] for approval in approvals] == [
        {"shares_held_raw": 1010, "reviewed_market_value_raw": 1010},
        {"shares_held_raw": 1020, "reviewed_market_value_raw": 1020},
    ]
    for approval in approvals:
        assert approval["pipeline_code"] == PIPELINE_CODE
        assert approval["run_id"] == RUN_ID
        assert approval["dataset_code"] == "shareholder_holdings"
        assert approval["review_table"] == HOLDINGS_TABLE
        assert approval["operation"] == "deletion"
        assert approval["requested_by"] == "alice"
        assert approval["levels_required"] == 1
    assert [event["type"] for event in broadcast] == [
        "holding-rows-deleted",
        "approval-requested",
        "approval-requested",
    ]
    assert [event["approval_id"] for event in broadcast[1:]] == [701, 702]


def test_restore_holding_rows_calls_repository(
    client, override_repo, override_user, override_session
):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    with patch("dagflow_api.routers.review.broadcast_all"):
        response = client.post(
            "/review/holding/restore-rows",
            json={
                "row_ids": [101, 102],
                "security_review_row_id": 10,
            },
        )

    assert response.status_code == 200
    assert stub.calls[0] == ("restore_holding_rows", [101, 102], "alice")
    assert response.json() == {"restored_row_ids": [101, 102], "restored_count": 2}
    assert stub.calls_named("invalidate_row_approvals") == [
        ("invalidate_row_approvals", PIPELINE_CODE, HOLDINGS_TABLE, 101),
        ("invalidate_row_approvals", PIPELINE_CODE, HOLDINGS_TABLE, 102),
    ]


def test_restore_holding_rows_publishes_sse_event(
    client, override_repo, override_user, override_session
):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    broadcast = []
    with patch(
        "dagflow_api.routers.review.broadcast_all",
        side_effect=lambda event: broadcast.append(event),
    ):
        client.post(
            "/review/holding/restore-rows",
            json={
                "row_ids": [101, 102],
                "security_review_row_id": 10,
            },
        )

    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "holding-rows-restored"
    assert broadcast[0]["restored_row_ids"] == [101, 102]


def test_restore_holding_rows_announces_invalidated_row_approvals(
    client, override_repo, override_user, override_session
):
    stub = StubHoldingRepo(invalidated_per_row=1)
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/review/holding/restore-rows",
            json={
                "row_ids": [101, 102],
                "security_review_row_id": 10,
            },
        )

    assert response.status_code == 200
    assert [event["type"] for event in broadcast] == [
        "holding-rows-restored",
        "approval-completed",
    ]
    assert broadcast[1] == {
        "type": "approval-completed",
        "_sid": "sess-1",
        "pipeline_code": PIPELINE_CODE,
        "approval_id": None,
        "review_row_id": None,
        "column_name": None,
        "approval_status": "invalid",
    }


def test_delete_holding_rows_returns_409_on_permission_error(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubHoldingRepoPermissionError()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")
    approval_rules(field_approvals=[HOLDINGS_RULE])

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/review/holding/delete-rows",
            json={
                "row_ids": [101],
                "security_review_row_id": 10,
            },
        )

    assert response.status_code == 409
    body = response.json()
    assert body["error_code"] == "http_409"
    assert body["message"] == "Run is exported"
    assert stub.calls_named("create_row_approval") == []
    assert broadcast == []


def test_restore_holding_rows_returns_409_on_permission_error(
    client, override_repo, override_user, override_session
):
    stub = StubHoldingRepoPermissionError()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/review/holding/restore-rows",
            json={
                "row_ids": [101],
                "security_review_row_id": 10,
            },
        )

    assert response.status_code == 409
    body = response.json()
    assert body["error_code"] == "http_409"
    assert body["message"] == "Run is exported"
    assert stub.calls_named("invalidate_row_approvals") == []
    assert broadcast == []


def test_delete_holding_rows_asks_approval_only_for_the_rows_it_deleted(
    client, override_repo, override_user, override_session, approval_rules
):
    """A row already deleted is skipped by the SQL function. It used to be
    announced as deleted all the same, and given an approval request for a
    deletion that had not happened."""
    stub = StubHoldingRepo(already_deleted={102})
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")
    approval_rules(field_approvals=[HOLDINGS_RULE])

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/review/holding/delete-rows",
            json={"row_ids": [101, 102, 103], "security_review_row_id": 10},
        )

    assert response.status_code == 200
    assert response.json() == {"deleted_row_ids": [101, 103], "deleted_count": 2}
    approvals = [call[1] for call in stub.calls_named("create_row_approval")]
    assert [approval["review_row_id"] for approval in approvals] == [101, 103]
    assert broadcast[0] == {
        "type": "holding-rows-deleted",
        "_sid": "sess-1",
        "changed_by": "alice",
        "security_review_row_id": 10,
        "deleted_row_ids": [101, 103],
    }
    assert [event["review_row_id"] for event in broadcast[1:]] == [101, 103]


def test_delete_holding_rows_that_deletes_nothing_announces_and_asks_nothing(
    client, override_repo, override_user, override_session, approval_rules
):
    stub = StubHoldingRepo(already_deleted={101, 102})
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")
    approval_rules(field_approvals=[HOLDINGS_RULE])

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=broadcast.append):
        response = client.post(
            "/review/holding/delete-rows",
            json={"row_ids": [101, 102], "security_review_row_id": 10},
        )

    assert response.status_code == 200
    assert response.json() == {"deleted_row_ids": [], "deleted_count": None}
    assert stub.calls_named("create_row_approval") == []
    assert broadcast == []
