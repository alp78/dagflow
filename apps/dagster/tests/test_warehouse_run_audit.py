"""An exported run and its steps are written to the audit of the warehouse."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from dagflow_dagster import warehouse
from dagflow_dagster.resources import ControlPlaneResource
from dagflow_dagster.warehouse import WarehouseClient

RUN = UUID("053d41aa-e5af-5d6e-9f62-d0bdee0e6967")
DAY = date(2026, 12, 28)
STARTED = datetime(2026, 12, 28, 7, 48, 29, tzinfo=UTC)
ENDED = datetime(2026, 12, 28, 8, 20, 3, tzinfo=UTC)


class FakeSqlServer:
    """Keeps what the client inserts, and only what it commits."""

    def __init__(self, fail_on_statement: int | None = None) -> None:
        self.pending: list[tuple[str, tuple[Any, ...]]] = []
        self.committed: list[tuple[str, tuple[Any, ...]]] = []
        self.closed = False
        self.fail_on_statement = fail_on_statement

    def connect(self, **_: Any) -> FakeSqlServer:
        return self

    def cursor(self) -> FakeSqlServer:
        return self

    def __enter__(self) -> FakeSqlServer:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        if self.fail_on_statement == len(self.pending) + 1:
            raise RuntimeError("the server refused the statement")
        self.pending.append((sql, params))

    def commit(self) -> None:
        self.committed += self.pending
        self.pending = []

    def close(self) -> None:
        self.closed = True

    def rows(self, table: str) -> list[dict[str, Any]]:
        found = []
        for sql, params in self.committed:
            if not sql.startswith(f"INSERT INTO {table} "):
                continue
            columns = sql.split("(", 1)[1].split(")", 1)[0]
            names = [name.strip() for name in columns.split(",")]
            found.append(dict(zip(names, params, strict=True)))
        return found


def _steps() -> list[dict[str, Any]]:
    return [
        {
            "step_key": "sec_company_tickers_capture",
            "step_label": "Capture Tickers",
            "status": "succeeded",
            "started_at": STARTED,
            "ended_at": STARTED + timedelta(seconds=4),
            "metadata": {"row_count": 12},
        },
        {
            "step_key": "security_shareholder__csv_export",
            "step_label": "Write Exports",
            "status": "succeeded",
            "started_at": ENDED - timedelta(seconds=9),
            "ended_at": ENDED,
            "metadata": {},
        },
    ]


def test_the_run_and_each_of_its_steps_are_written_together(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = FakeSqlServer()
    monkeypatch.setattr(warehouse.pymssql, "connect", server.connect)

    written = WarehouseClient().record_pipeline_run(
        "security_shareholder",
        "default",
        RUN,
        DAY,
        status="exported",
        started_at=STARTED,
        ended_at=ENDED,
        metadata={"total_export_rows": 48},
        steps=_steps(),
    )

    assert written == {"pipeline_runs": 1, "pipeline_steps": 2}
    runs = server.rows("audit.pipeline_runs")
    assert len(runs) == 1
    assert runs[0]["run_id"] == str(RUN)
    assert runs[0]["pipeline_code"] == "security_shareholder"
    assert runs[0]["universe_code"] == "default"
    assert runs[0]["business_date"] == DAY
    assert runs[0]["status"] == "exported"
    assert json.loads(runs[0]["metadata"]) == {"total_export_rows": 48}
    steps = server.rows("audit.pipeline_steps")
    assert [step["step_key"] for step in steps] == [
        "sec_company_tickers_capture",
        "security_shareholder__csv_export",
    ]
    assert {step["run_id"] for step in steps} == {str(RUN)}
    assert steps[0]["step_label"] == "Capture Tickers"
    assert json.loads(steps[0]["metadata"]) == {"row_count": 12}
    assert steps[1]["metadata"] is None
    assert server.closed is True


def test_times_are_written_in_utc_without_an_offset(monkeypatch: pytest.MonkeyPatch) -> None:
    server = FakeSqlServer()
    monkeypatch.setattr(warehouse.pymssql, "connect", server.connect)
    zurich = timezone(timedelta(hours=1))

    WarehouseClient().record_pipeline_run(
        "security_shareholder",
        "default",
        RUN,
        DAY,
        status="exported",
        started_at=datetime(2026, 12, 28, 8, 48, 29, tzinfo=zurich),
        ended_at=None,
    )

    run = server.rows("audit.pipeline_runs")[0]
    assert run["started_at"] == datetime(2026, 12, 28, 7, 48, 29)
    assert run["ended_at"] is None
    assert run["metadata"] is None


def test_a_step_the_server_refuses_leaves_no_run_without_its_steps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The run is the first statement, the steps follow: the second step fails.
    server = FakeSqlServer(fail_on_statement=3)
    monkeypatch.setattr(warehouse.pymssql, "connect", server.connect)

    with pytest.raises(RuntimeError):
        WarehouseClient().record_pipeline_run(
            "security_shareholder", "default", RUN, DAY, status="exported", steps=_steps()
        )

    assert server.committed == []
    assert server.closed is True


class FakeWorkflowDatabase:
    """Answers the two queries of the control plane with a run and its steps."""

    def __init__(self, run: dict[str, Any] | None, steps: list[dict[str, Any]]) -> None:
        self.run = run
        self.steps = steps
        self.queries: list[tuple[str, tuple[Any, ...]]] = []
        self.answer: Any = None

    def __enter__(self) -> FakeWorkflowDatabase:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def execute(self, query: str, params: tuple[Any, ...]) -> FakeWorkflowDatabase:
        self.queries.append((query, params))
        self.answer = self.steps if "pipeline_step_runs" in query else self.run
        return self

    def fetchone(self) -> Any:
        return self.answer

    def fetchall(self) -> Any:
        return self.answer


class RecordingWarehouse:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def record_pipeline_run(self, *args: Any, **kwargs: Any) -> dict[str, int]:
        self.calls.append({"args": args, **kwargs})
        return {"pipeline_runs": 1, "pipeline_steps": len(kwargs["steps"])}


def _control_plane(tmp_path: Path, warehouse_client: Any) -> ControlPlaneResource:
    control_plane = ControlPlaneResource(
        direct_database_url="postgresql://unused",
        export_root_dir=str(tmp_path / "exports"),
        landing_root_dir=str(tmp_path / "landing"),
    )
    control_plane.__dict__["_warehouse_client"] = warehouse_client
    return control_plane


def test_the_control_plane_hands_the_run_of_the_workflow_database_to_the_warehouse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = {
        "status": "exported",
        "started_at": STARTED,
        "ended_at": ENDED,
        "metadata": {"total_export_rows": 48},
    }
    database = FakeWorkflowDatabase(run, _steps())
    monkeypatch.setattr(
        "dagflow_dagster.resources.psycopg.connect", lambda *_args, **_kwargs: database
    )
    recorder = RecordingWarehouse()

    written = _control_plane(tmp_path, recorder).record_run_in_warehouse(
        pipeline_code="security_shareholder",
        universe_code="large_caps",
        business_date=DAY,
        run_id=RUN,
    )

    assert written == {"pipeline_runs": 1, "pipeline_steps": 2}
    assert [params for _, params in database.queries] == [(RUN,), (RUN,)]
    call = recorder.calls[0]
    assert call["args"] == ("security_shareholder", "large_caps", RUN, DAY)
    assert call["status"] == "exported"
    assert call["started_at"] == STARTED
    assert call["ended_at"] == ENDED
    assert call["metadata"] == {"total_export_rows": 48}
    assert [step["step_key"] for step in call["steps"]] == [
        "sec_company_tickers_capture",
        "security_shareholder__csv_export",
    ]


def test_nothing_is_written_for_a_run_the_workflow_database_does_not_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = FakeWorkflowDatabase(None, [])
    monkeypatch.setattr(
        "dagflow_dagster.resources.psycopg.connect", lambda *_args, **_kwargs: database
    )
    recorder = RecordingWarehouse()

    written = _control_plane(tmp_path, recorder).record_run_in_warehouse(
        pipeline_code="security_shareholder",
        universe_code="default",
        business_date=DAY,
        run_id=RUN,
    )

    assert written == {"pipeline_runs": 0, "pipeline_steps": 0}
    assert recorder.calls == []


def test_nothing_is_written_without_a_warehouse(tmp_path: Path) -> None:
    written = _control_plane(tmp_path, None).record_run_in_warehouse(
        pipeline_code="security_shareholder",
        universe_code="default",
        business_date=DAY,
        run_id=RUN,
    )

    assert written == {"pipeline_runs": 0, "pipeline_steps": 0}
