"""Characterization tests for cross-dataset dot computation API contracts.

Dots are derived on the frontend from server data:
- Red: open issues (pending_correction)
- Green: all issues corrected
- Yellow: non-issue cell edit (superseded)
- Blue: manually created child holdings (has_created_children)

These tests verify the API returns the fields needed for dot derivation.
"""

from __future__ import annotations


class StubDotRepo:
    def resolve_review_table(self, dataset_code):
        return f"review.{dataset_code}_daily"

    def list_review_rows(self, dataset_code, run_id, business_date, limit):
        return [
            {
                "review_row_id": 1,
                "ticker": "AAPL",
                "edited_cells": {"shares_outstanding_raw": "5000000"},
                "calculation_affected_columns": [],
                "child_edited_columns": ["shares_held"],
                "has_created_children": True,
                "has_deleted_children": False,
            },
        ]


def test_rows_include_child_edited_columns_for_dot(client, override_repo):
    override_repo(StubDotRepo())

    response = client.get("/review/security_master/rows")
    assert response.status_code == 200
    row = response.json()["rows"][0]
    assert "child_edited_columns" in row
    assert "shares_held" in row["child_edited_columns"]


def test_rows_include_has_created_children_for_blue_dot(client, override_repo):
    override_repo(StubDotRepo())

    response = client.get("/review/security_master/rows")
    row = response.json()["rows"][0]
    assert row["has_created_children"] is True


def test_rows_include_edited_cells_for_yellow_dot(client, override_repo):
    override_repo(StubDotRepo())

    response = client.get("/review/security_master/rows")
    row = response.json()["rows"][0]
    assert "edited_cells" in row
    assert len(row["edited_cells"]) > 0
