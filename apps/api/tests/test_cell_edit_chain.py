"""Characterization tests for cell-edit → recalc → SSE event chain."""

from __future__ import annotations

from unittest.mock import patch

from dagflow_api.dependencies import get_repository
from dagflow_api.main import app
from fastapi.testclient import TestClient


class StubCellEditRepo:
    def __init__(self):
        self.calls = []

    def apply_cell_edit(self, payload):
        self.calls.append(("apply_cell_edit", payload))
        return {
            "review_table": payload["review_table"],
            "row_id": payload["row_id"],
            "column_name": payload["column_name"],
            "new_value": payload["new_value"],
            "edited_cells": {payload["column_name"]: payload["new_value"]},
        }

    def recalc_security(self, row_id, changed_by):
        self.calls.append(("recalc_security", row_id, changed_by))
        return {"row_id": row_id, "recalculated": True}

    def recalc_holding(self, row_id, changed_by):
        self.calls.append(("recalc_holding", row_id, changed_by))
        return {"row_id": row_id, "recalculated": True}


class StubCellEditRepoPermissionError:
    def apply_cell_edit(self, payload):
        raise PermissionError("Run is exported — edits are blocked.")


def test_cell_edit_calls_apply_with_correct_params(client, override_repo, override_user, override_session):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")

    response = client.post("/review/cell-edit", json={
        "review_table": "review.security_master_daily",
        "row_id": 42,
        "column_name": "shares_outstanding_raw",
        "new_value": "1000000",
        "changed_by": "should-be-overwritten",
    })

    assert response.status_code == 200
    assert len(stub.calls) == 1
    _, payload = stub.calls[0]
    assert payload["changed_by"] == "alice"
    assert payload["column_name"] == "shares_outstanding_raw"
    assert payload["row_id"] == 42


def test_cell_edit_publishes_sse_event_with_sid(client, override_repo, override_user, override_session):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")

    published = []
    with patch("dagflow_api.routers.review.publish", side_effect=lambda table, event: published.append((table, event))):
        client.post("/review/cell-edit", json={
            "review_table": "review.security_master_daily",
            "row_id": 42,
            "column_name": "shares_outstanding_raw",
            "new_value": "1000000",
        })

    assert len(published) == 1
    table, event = published[0]
    assert table == "review.security_master_daily"
    assert event["type"] == "cell-edit"
    assert event["_sid"] == "sess-123"
    assert event["changed_by"] == "alice"
    assert event["row_id"] == 42
    assert event["column"] == "shares_outstanding_raw"


def test_cell_edit_returns_409_on_permission_error(client, override_repo, override_user, override_session):
    override_repo(StubCellEditRepoPermissionError())
    override_user("alice")
    override_session("sess-123")

    response = client.post("/review/cell-edit", json={
        "review_table": "review.security_master_daily",
        "row_id": 42,
        "column_name": "shares_outstanding_raw",
        "new_value": "1000000",
    })

    assert response.status_code == 409
    assert "exported" in response.json()["detail"].lower()


def test_recalc_security_broadcasts_recalc_event(client, override_repo, override_user, override_session):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=lambda event: broadcast.append(event)):
        response = client.post("/review/recalculate/security", json={"row_id": 42})

    assert response.status_code == 200
    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "recalc"
    assert broadcast[0]["_sid"] == "sess-123"
    assert broadcast[0]["row_id"] == 42


def test_recalc_holding_broadcasts_recalc_event(client, override_repo, override_user, override_session):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")

    broadcast = []
    with patch("dagflow_api.routers.review.broadcast_all", side_effect=lambda event: broadcast.append(event)):
        response = client.post("/review/recalculate/holding", json={"row_id": 99})

    assert response.status_code == 200
    assert len(broadcast) == 1
    assert broadcast[0]["type"] == "recalc"
    assert broadcast[0]["row_id"] == 99


def test_cell_edit_response_includes_edited_cells(client, override_repo, override_user, override_session):
    stub = StubCellEditRepo()
    override_repo(stub)
    override_user("alice")
    override_session("sess-123")

    response = client.post("/review/cell-edit", json={
        "review_table": "review.security_master_daily",
        "row_id": 42,
        "column_name": "shares_outstanding_raw",
        "new_value": "1000000",
    })

    data = response.json()
    assert "edited_cells" in data
    assert "shares_outstanding_raw" in data["edited_cells"]
