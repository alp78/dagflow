"""Characterization tests for soft-delete holding lifecycle (add/delete/restore)."""

from __future__ import annotations

from unittest.mock import patch


class StubHoldingRepo:
    def __init__(self):
        self.calls = []

    def add_holding_row(
        self, security_review_row_id, filer_name, shares_held_raw, market_value_raw, changed_by
    ):
        self.calls.append(("add_holding_row", security_review_row_id, changed_by))
        return {"row_id": 999, "row": {"review_row_id": 999, "filer_name": filer_name}}

    def delete_holding_rows(self, row_ids, changed_by):
        self.calls.append(("delete_holding_rows", row_ids, changed_by))
        return {"deleted_count": len(row_ids), "soft_deleted": True}

    def restore_holding_rows(self, row_ids, changed_by):
        self.calls.append(("restore_holding_rows", row_ids, changed_by))
        return {"restored_count": len(row_ids)}


class StubHoldingRepoPermissionError:
    def delete_holding_rows(self, row_ids, changed_by):
        raise PermissionError("Run is exported")

    def restore_holding_rows(self, row_ids, changed_by):
        raise PermissionError("Run is exported")


def test_add_holding_row_calls_repository(client, override_repo, override_user, override_session):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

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
    assert stub.calls[0][0] == "add_holding_row"
    assert stub.calls[0][1] == 10
    assert stub.calls[0][2] == "alice"


def test_add_holding_row_publishes_sse_event(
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


def test_delete_holding_rows_calls_repository(
    client, override_repo, override_user, override_session
):
    stub = StubHoldingRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-1")

    with patch("dagflow_api.routers.review.broadcast_all"):
        response = client.post(
            "/review/holding/delete-rows",
            json={
                "row_ids": [101, 102],
                "security_review_row_id": 10,
            },
        )

    assert response.status_code == 200
    assert stub.calls[0][0] == "delete_holding_rows"
    assert stub.calls[0][1] == [101, 102]
    assert stub.calls[0][2] == "alice"


def test_delete_holding_rows_publishes_sse_event(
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
    assert stub.calls[0][0] == "restore_holding_rows"
    assert stub.calls[0][1] == [101, 102]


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


def test_delete_holding_rows_returns_409_on_permission_error(
    client, override_repo, override_user, override_session
):
    override_repo(StubHoldingRepoPermissionError())
    override_user("alice")
    override_session("sess-1")

    response = client.post(
        "/review/holding/delete-rows",
        json={
            "row_ids": [101],
            "security_review_row_id": 10,
        },
    )

    assert response.status_code == 409


def test_restore_holding_rows_returns_409_on_permission_error(
    client, override_repo, override_user, override_session
):
    override_repo(StubHoldingRepoPermissionError())
    override_user("alice")
    override_session("sess-1")

    response = client.post(
        "/review/holding/restore-rows",
        json={
            "row_ids": [101],
            "security_review_row_id": 10,
        },
    )

    assert response.status_code == 409
