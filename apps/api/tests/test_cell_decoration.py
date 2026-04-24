"""Characterization tests for server-driven cell decoration fields in review rows."""

from __future__ import annotations

from dagflow_api.main import app
from fastapi.testclient import TestClient


class StubDecoratedRowsRepo:
    def resolve_review_table(self, dataset_code):
        return f"review.{dataset_code}_daily"

    def list_review_rows(self, dataset_code, run_id, business_date, limit):
        return [
            {
                "review_row_id": 1,
                "ticker": "AAPL",
                "edited_cells": {"shares_outstanding_raw": "1000000"},
                "calculation_affected_columns": ["free_float_pct", "investable_shares"],
                "child_edited_columns": ["shares_held"],
                "has_created_children": True,
                "has_deleted_children": False,
            },
            {
                "review_row_id": 2,
                "ticker": "MSFT",
                "edited_cells": {},
                "calculation_affected_columns": [],
                "child_edited_columns": [],
                "has_created_children": False,
                "has_deleted_children": False,
            },
        ]


def test_review_rows_response_includes_edited_cells(client, override_repo):
    override_repo(StubDecoratedRowsRepo())

    response = client.get("/review/security_master/rows")
    assert response.status_code == 200
    rows = response.json()["rows"]
    assert "edited_cells" in rows[0]
    assert rows[0]["edited_cells"]["shares_outstanding_raw"] == "1000000"
    assert rows[1]["edited_cells"] == {}


def test_review_rows_response_includes_calculation_affected_columns(client, override_repo):
    override_repo(StubDecoratedRowsRepo())

    response = client.get("/review/security_master/rows")
    rows = response.json()["rows"]
    assert rows[0]["calculation_affected_columns"] == ["free_float_pct", "investable_shares"]
    assert rows[1]["calculation_affected_columns"] == []


def test_review_rows_response_includes_child_edited_columns(client, override_repo):
    override_repo(StubDecoratedRowsRepo())

    response = client.get("/review/security_master/rows")
    rows = response.json()["rows"]
    assert rows[0]["child_edited_columns"] == ["shares_held"]
    assert rows[1]["child_edited_columns"] == []


def test_review_rows_response_includes_has_created_children(client, override_repo):
    override_repo(StubDecoratedRowsRepo())

    response = client.get("/review/security_master/rows")
    rows = response.json()["rows"]
    assert rows[0]["has_created_children"] is True
    assert rows[1]["has_created_children"] is False


def test_review_rows_response_shape(client, override_repo):
    override_repo(StubDecoratedRowsRepo())

    response = client.get("/review/security_master/rows")
    data = response.json()
    assert data["dataset_code"] == "security_master"
    assert data["review_table"] == "review.security_master_daily"
    assert len(data["rows"]) == 2
