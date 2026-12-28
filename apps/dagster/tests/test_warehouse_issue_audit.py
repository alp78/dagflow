"""The data issues of an exported run go to the warehouse, one row for each column."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from dagflow_dagster import warehouse
from dagflow_dagster.resources import ControlPlaneResource, issues_per_offending_column
from dagflow_dagster.warehouse import WarehouseClient
from warehouse_fakes import FakeSqlServer

RUN = UUID("053d41aa-e5af-5d6e-9f62-d0bdee0e6967")
DAY = date(2026, 12, 28)
DETECTED = datetime(2026, 12, 28, 7, 48, 50, tzinfo=UTC)
CORRECTED = datetime(2026, 12, 28, 8, 5, 12, tzinfo=UTC)


def _issue(**changes: Any) -> dict[str, Any]:
    issue = {
        "review_table": "review.security_master_daily",
        "review_row_id": 31,
        "issue_code": "invalid_shares_outstanding",
        "issue_status": "pending_correction",
        "issue_severity": "error",
        "offending_columns": ["shares_outstanding_raw"],
        "corrected_columns": [],
        "created_at": DETECTED,
    }
    return {**issue, **changes}


def test_an_issue_on_two_columns_gives_two_rows() -> None:
    rows = issues_per_offending_column(
        [_issue(offending_columns=["shares_held_raw", "reviewed_market_value_raw"])]
    )

    assert [row["column_name"] for row in rows] == ["shares_held_raw", "reviewed_market_value_raw"]
    assert {row["issue_type"] for row in rows} == {"invalid_shares_outstanding"}
    assert {row["review_row_id"] for row in rows} == {31}
    assert {row["severity"] for row in rows} == {"error"}
    assert {row["status"] for row in rows} == {"pending_correction"}
    assert {row["detected_at"] for row in rows} == {DETECTED}


def test_a_correction_names_the_columns_of_the_issue_it_corrected() -> None:
    rows = issues_per_offending_column(
        [
            _issue(issue_status="original"),
            _issue(
                issue_status="corrected",
                offending_columns=[],
                corrected_columns=["shares_outstanding_raw"],
                created_at=CORRECTED,
            ),
        ]
    )

    assert [(row["status"], row["column_name"], row["detected_at"]) for row in rows] == [
        ("original", "shares_outstanding_raw", DETECTED),
        ("corrected", "shares_outstanding_raw", CORRECTED),
    ]


def test_an_issue_that_names_no_column_keeps_one_row() -> None:
    rows = issues_per_offending_column(
        [_issue(offending_columns=[], corrected_columns=None, issue_code="duplicate_row")]
    )

    assert len(rows) == 1
    assert rows[0]["column_name"] is None
    assert rows[0]["issue_type"] == "duplicate_row"


def test_the_issues_are_written_with_the_rest_of_the_audit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = FakeSqlServer()
    monkeypatch.setattr(warehouse.pymssql, "connect", server.connect)
    change = {
        "review_table": "review.security_master_daily",
        "review_row_id": 31,
        "column_name": "shares_outstanding_raw",
        "old_value": "0",
        "new_value": "915000000",
        "changed_by": "alice",
        "changed_at": CORRECTED,
    }

    written = WarehouseClient().writeback_audit(
        "security_shareholder",
        "default",
        RUN,
        DAY,
        [change],
        [],
        [],
        data_quality_issues=issues_per_offending_column(
            [_issue(offending_columns=["shares_held_raw", "reviewed_market_value_raw"])]
        ),
    )

    assert written["data_quality_issues"] == 2
    assert written["change_log"] == 1
    issues = server.rows("audit.data_quality_issues")
    assert [issue["column_name"] for issue in issues] == [
        "shares_held_raw",
        "reviewed_market_value_raw",
    ]
    assert issues[0]["pipeline_code"] == "security_shareholder"
    assert issues[0]["run_id"] == str(RUN)
    assert issues[0]["business_date"] == DAY
    assert issues[0]["review_table"] == "review.security_master_daily"
    assert issues[0]["review_row_id"] == 31
    assert issues[0]["issue_type"] == "invalid_shares_outstanding"
    assert issues[0]["severity"] == "error"
    assert issues[0]["status"] == "pending_correction"
    assert issues[0]["detected_at"] == datetime(2026, 12, 28, 7, 48, 50)
    assert len(server.rows("audit.change_log")) == 1


def test_an_audit_without_issues_is_written_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    server = FakeSqlServer()
    monkeypatch.setattr(warehouse.pymssql, "connect", server.connect)

    written = WarehouseClient().writeback_audit(
        "security_shareholder", "default", RUN, DAY, [], [], []
    )

    assert written["data_quality_issues"] == 0
    assert server.rows("audit.data_quality_issues") == []


class FakeWorkflowDatabase:
    """Answers each query of the write-back by the table it reads."""

    def __init__(self, issues: list[dict[str, Any]]) -> None:
        self.issues = issues
        self.issue_query: tuple[str, tuple[Any, ...]] | None = None
        self.answer: Any = None

    def __enter__(self) -> FakeWorkflowDatabase:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def execute(self, query: str, params: tuple[Any, ...] = ()) -> FakeWorkflowDatabase:
        if "audit.review_data_issues" in query:
            self.issue_query = (query, params)
            self.answer = self.issues
        elif "information_schema.columns" in query:
            self.answer = None
        else:
            self.answer = []
        return self

    def fetchone(self) -> Any:
        return self.answer

    def fetchall(self) -> Any:
        return self.answer


class RecordingWarehouse:
    def __init__(self) -> None:
        self.audits: list[dict[str, Any]] = []

    def writeback_audit(self, *args: Any, **kwargs: Any) -> dict[str, int]:
        self.audits.append({"args": args, **kwargs})
        return {"data_quality_issues": len(kwargs["data_quality_issues"])}


def test_the_write_back_reads_the_issues_the_export_bundle_holds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = FakeWorkflowDatabase([_issue(), _issue(review_row_id=44)])
    monkeypatch.setattr(
        "dagflow_dagster.resources.psycopg.connect", lambda *_args, **_kwargs: database
    )
    control_plane = ControlPlaneResource(
        direct_database_url="postgresql://unused",
        export_root_dir=str(tmp_path / "exports"),
        landing_root_dir=str(tmp_path / "landing"),
    )
    recorder = RecordingWarehouse()
    control_plane.__dict__["_warehouse_client"] = recorder

    result = control_plane.writeback_review_to_warehouse(
        pipeline_code="security_shareholder",
        universe_code="default",
        business_date=DAY,
        run_id=RUN,
    )

    assert result["audit"] == {"data_quality_issues": 2}
    assert database.issue_query is not None
    _, params = database.issue_query
    # A detection replaced by a later scan stays out, as it does in the bundle.
    assert params == (RUN, ["pending_correction", "original", "corrected"])
    issues = recorder.audits[0]["data_quality_issues"]
    assert [(issue["review_row_id"], issue["column_name"]) for issue in issues] == [
        (31, "shares_outstanding_raw"),
        (44, "shares_outstanding_raw"),
    ]
