from __future__ import annotations

import os
import uuid
from datetime import date
from threading import Lock
from typing import TYPE_CHECKING, Any

from dagflow_dagster.execution import export_step_key
from dagflow_dagster.resources import ControlPlaneResource, build_resources
from dagflow_dagster.workflow_config import (
    all_pipeline_codes,
    dataset_codes_for_pipeline,
    get_workflow_runtime,
    resolve_pipeline_code,
)

if TYPE_CHECKING:
    from dagster_graphql import DagsterGraphQLClient

_RESET_LOCK = Lock()


def _graphql_client() -> DagsterGraphQLClient:
    from dagster_graphql import DagsterGraphQLClient

    host = os.environ.get("DAGSTER_WEBSERVER_HOST", "dagster-webserver")
    port = int(os.environ.get("DAGSTER_WEBSERVER_PORT", "3000"))
    return DagsterGraphQLClient(host, port_number=port)


def deterministic_run_id(
    pipeline_code: str, business_date: date, universe_code: str = "default"
) -> uuid.UUID:
    return uuid.uuid5(
        uuid.NAMESPACE_URL,
        f"https://dagflow.local/operational/{pipeline_code}/{universe_code}/{business_date.isoformat()}",
    )


def _job_name_for_pipeline(pipeline_code: str, *, export: bool = False) -> str:
    if export:
        return f"{pipeline_code}_export_job"
    return f"{pipeline_code}_job"


def _control_plane(resources: dict[str, Any]) -> ControlPlaneResource:
    resource = resources["control_plane"]
    if not isinstance(resource, ControlPlaneResource):
        raise RuntimeError("Dagster control_plane resource is not configured correctly.")
    return resource


def _ensure_available_date(
    control_plane: ControlPlaneResource,
    pipeline_code: str,
    business_date: date,
) -> None:
    available_dates = control_plane.list_available_source_dates(pipeline_code)
    for entry in available_dates:
        if entry["business_date"] == business_date.isoformat() and bool(entry["is_ready"]):
            return
    raise RuntimeError(
        f"{pipeline_code} has no ready landed sources for {business_date.isoformat()}."
    )


def _workspace_loaded_state(
    control_plane: ControlPlaneResource,
    pipeline_code: str,
) -> list[dict[str, Any]]:
    loaded_states: list[dict[str, Any]] = []
    for required_pipeline_code in _required_workspace_pipelines(pipeline_code):
        state = control_plane.current_pipeline_state(required_pipeline_code)
        if state is None:
            continue
        if state.get("last_run_id") is None or state.get("last_business_date") is None:
            continue
        loaded_states.append(
            {
                "pipeline_code": required_pipeline_code,
                "dataset_code": state.get("dataset_code") or required_pipeline_code,
                "run_id": str(state["last_run_id"]),
                "business_date": str(state["last_business_date"]),
            }
        )
    return loaded_states


def _assert_workspace_available(
    control_plane: ControlPlaneResource,
    pipeline_code: str,
    target_date: date | None = None,
) -> None:
    loaded_states = _workspace_loaded_state(control_plane, pipeline_code)
    if not loaded_states:
        return
    if target_date is not None:
        loaded_dates_set = {state["business_date"] for state in loaded_states}
        if loaded_dates_set == {target_date.isoformat()}:
            return
    loaded_dates = sorted({str(state["business_date"]) for state in loaded_states})
    date_label = ", ".join(loaded_dates)
    raise RuntimeError(
        "The review workbench already has loaded operational data for "
        f"{date_label}. Reset the workbench before loading another day."
    )


def _planned_pipeline_runs(
    control_plane: ControlPlaneResource,
    pipeline_code: str,
    business_date: date,
    universe_code: str = "default",
) -> list[dict[str, Any]]:
    planned_runs: list[dict[str, Any]] = []
    relations = _workspace_relations(pipeline_code)
    for required_pipeline_code in _required_workspace_pipelines(pipeline_code):
        _ensure_available_date(control_plane, required_pipeline_code, business_date)
        planned_runs.append(
            {
                "pipeline_code": required_pipeline_code,
                "dataset_code": required_pipeline_code,
                "universe_code": universe_code,
                "run_id": str(
                    deterministic_run_id(required_pipeline_code, business_date, universe_code)
                ),
                "business_date": business_date.isoformat(),
                "relation": relations.get(required_pipeline_code, "primary"),
                "status": "queued",
            }
        )
    return planned_runs


def _workspace_relations(pipeline_code: str) -> dict[str, str]:
    return get_workflow_runtime(resolve_pipeline_code(pipeline_code)).relations


def _required_workspace_pipelines(pipeline_code: str) -> tuple[str, ...]:
    return get_workflow_runtime(resolve_pipeline_code(pipeline_code)).workspace_pipeline_codes


def _current_workspace_runs(
    control_plane: ControlPlaneResource,
    pipeline_code: str,
    business_date: date,
) -> list[dict[str, Any]]:
    runs: list[dict[str, Any]] = []
    relations = _workspace_relations(pipeline_code)
    for required_pipeline_code in _required_workspace_pipelines(pipeline_code):
        state = control_plane.current_pipeline_state(required_pipeline_code)
        if state is None:
            return []
        run_id = state.get("last_run_id")
        if run_id is None or state.get("last_business_date") != business_date:
            return []
        runs.append(
            {
                "pipeline_code": required_pipeline_code,
                "dataset_code": state.get("dataset_code") or required_pipeline_code,
                "run_id": str(run_id),
                "business_date": business_date.isoformat(),
                "relation": relations.get(required_pipeline_code, "primary"),
                "status": (
                    control_plane.pipeline_run_status(uuid.UUID(str(run_id))) or "pending_review"
                ),
            }
        )
    return runs


def _prepare_planned_runs(
    control_plane: ControlPlaneResource,
    planned_runs: list[dict[str, Any]],
) -> None:
    for planned_run in planned_runs:
        control_plane.prepare_pipeline_run(
            pipeline_code=str(planned_run["pipeline_code"]),
            dataset_code=str(planned_run["dataset_code"]),
            run_id=uuid.UUID(str(planned_run["run_id"])),
            business_date=date.fromisoformat(str(planned_run["business_date"])),
            universe_code=str(planned_run.get("universe_code", "default")),
            orchestrator_run_id=None,
            status="queued",
            metadata={"launch_relation": planned_run["relation"]},
        )


def _submit_job(
    pipeline_code: str,
    run_id: uuid.UUID,
    business_date: date,
    *,
    export: bool = False,
    universe_code: str = "default",
) -> str:
    tags = {
        "pipeline_code": pipeline_code,
        "dagflow_pipeline_code": pipeline_code,
        "dagflow_run_id": str(run_id),
        "business_date": business_date.isoformat(),
        "dagflow_business_date": business_date.isoformat(),
        "dagflow_universe_code": universe_code,
    }
    if export:
        tags["validated_business_date"] = business_date.isoformat()
    client = _graphql_client()
    return client.submit_job_execution(
        job_name=_job_name_for_pipeline(pipeline_code, export=export),
        tags=tags,
    )


def launch_pipeline_for_date(
    pipeline_code: str,
    business_date: date,
    universe_code: str = "default",
) -> dict[str, Any]:
    resources = build_resources()
    control_plane = _control_plane(resources)
    _ensure_available_date(control_plane, pipeline_code, business_date)
    planned_runs = _planned_pipeline_runs(
        control_plane, pipeline_code, business_date, universe_code=universe_code
    )
    requested_run_id = str(deterministic_run_id(pipeline_code, business_date, universe_code))

    if planned_runs:
        _assert_workspace_available(control_plane, pipeline_code, target_date=business_date)
        _prepare_planned_runs(control_plane, planned_runs)
        for planned_run in planned_runs:
            _submit_job(
                str(planned_run["pipeline_code"]),
                uuid.UUID(str(planned_run["run_id"])),
                business_date,
                universe_code=universe_code,
            )

    return {
        "requested_pipeline_code": pipeline_code,
        "dataset_code": pipeline_code,
        "business_date": business_date.isoformat(),
        "requested_run_id": requested_run_id,
        "run_ids": [str(run["run_id"]) for run in planned_runs],
        "runs": planned_runs,
        "already_running": False,
    }


def _export_run_payload(
    pipeline_code: str,
    run_id: uuid.UUID,
    business_date: date,
    *,
    status: str = "approved",
    already_running: bool = False,
) -> dict[str, Any]:
    return {
        "requested_pipeline_code": pipeline_code,
        "dataset_code": pipeline_code,
        "business_date": business_date.isoformat(),
        "requested_run_id": str(run_id),
        "run_ids": [str(run_id)],
        "runs": [
            {
                "pipeline_code": pipeline_code,
                "dataset_code": pipeline_code,
                "run_id": str(run_id),
                "business_date": business_date.isoformat(),
                "relation": "primary",
                "status": status,
                "steps": [],
            }
        ],
        "already_running": already_running,
    }


def _workspace_export_payload(
    requested_pipeline_code: str,
    business_date: date,
    runs: list[dict[str, Any]],
    *,
    already_running: bool = False,
) -> dict[str, Any]:
    fallback_run_id = str(deterministic_run_id(requested_pipeline_code, business_date))
    requested_run_id = next(
        (
            str(run["run_id"])
            for run in runs
            if str(run["pipeline_code"]) == requested_pipeline_code
        ),
        str(runs[0]["run_id"]) if runs else fallback_run_id,
    )
    return {
        "requested_pipeline_code": requested_pipeline_code,
        "dataset_code": requested_pipeline_code,
        "business_date": business_date.isoformat(),
        "requested_run_id": requested_run_id,
        "run_ids": [str(run["run_id"]) for run in runs],
        "runs": runs,
        "already_running": already_running,
    }


def launch_export_for_run(
    pipeline_code: str,
    run_id: uuid.UUID,
    business_date: date,
) -> dict[str, Any]:
    resources = build_resources()
    control_plane = _control_plane(resources)
    run_status = control_plane.pipeline_run_status(run_id)
    if run_status == "exported":
        return _export_run_payload(
            pipeline_code,
            run_id,
            business_date,
            status="exported",
        )

    control_plane.start_pipeline_step(
        pipeline_code=pipeline_code,
        dataset_code=pipeline_code,
        run_id=run_id,
        business_date=business_date,
        step_key=export_step_key(pipeline_code),
        metadata={"stage": "validated_export", "trigger": "review_approval"},
        mark_run_running=False,
    )
    _submit_job(pipeline_code, run_id, business_date, export=True)

    return _export_run_payload(
        pipeline_code,
        run_id,
        business_date,
        status="approved",
    )


def launch_workspace_export(
    requested_pipeline_code: str,
    business_date: date,
) -> dict[str, Any]:
    resources = build_resources()
    control_plane = _control_plane(resources)
    relations = _workspace_relations(requested_pipeline_code)
    runs: list[dict[str, Any]] = []

    for pipeline_code in _required_workspace_pipelines(requested_pipeline_code):
        state = control_plane.current_pipeline_state(pipeline_code)
        if (
            state is None
            or state.get("last_run_id") is None
            or state.get("last_business_date") != business_date
        ):
            raise RuntimeError(
                "The full workspace must be loaded for the selected business "
                "date before export can start."
            )

        run_id = uuid.UUID(str(state["last_run_id"]))
        run_status = control_plane.pipeline_run_status(run_id)
        if not run_status:
            run_status = str(state.get("approval_state") or "")
        if not run_status:
            raise RuntimeError(
                f"Cannot determine approval state for pipeline {pipeline_code} "
                f"run {run_id}. Refusing to export without verified status."
            )
        run_payload: dict[str, Any] = {
            "pipeline_code": pipeline_code,
            "dataset_code": state.get("dataset_code") or pipeline_code,
            "run_id": str(run_id),
            "business_date": business_date.isoformat(),
            "relation": relations.get(pipeline_code, "primary"),
            "status": run_status,
            "steps": [],
        }

        if run_status == "exported":
            runs.append(run_payload)
            continue

        control_plane.start_pipeline_step(
            pipeline_code=pipeline_code,
            dataset_code=str(state.get("dataset_code") or pipeline_code),
            run_id=run_id,
            business_date=business_date,
            step_key=export_step_key(pipeline_code),
            metadata={
                "stage": "validated_export",
                "trigger": "workspace_review_approval",
            },
            mark_run_running=False,
        )
        _submit_job(pipeline_code, run_id, business_date, export=True)
        run_payload["status"] = "exporting"
        runs.append(run_payload)

    return _workspace_export_payload(
        requested_pipeline_code,
        business_date,
        runs,
    )


def run_pipeline_for_date(
    pipeline_code: str,
    business_date: date,
    *,
    workspace_prepared: bool = False,
) -> dict[str, Any]:
    resources = build_resources()
    control_plane = _control_plane(resources)
    _ensure_available_date(control_plane, pipeline_code, business_date)

    rt = get_workflow_runtime(resolve_pipeline_code(pipeline_code))
    if not workspace_prepared and len(rt.workspace_pipeline_codes) > 1:
        _assert_workspace_available(control_plane, pipeline_code, target_date=business_date)
        for required_pipeline_code in _required_workspace_pipelines(pipeline_code):
            run_pipeline_for_date(
                required_pipeline_code,
                business_date,
                workspace_prepared=True,
            )
        return {
            "requested_pipeline_code": pipeline_code,
            "dataset_code": pipeline_code,
            "business_date": business_date.isoformat(),
            "requested_run_id": str(deterministic_run_id(pipeline_code, business_date)),
            "run_ids": [
                str(deterministic_run_id(required_pipeline_code, business_date))
                for required_pipeline_code in _required_workspace_pipelines(pipeline_code)
            ],
            "runs": [
                {
                    "pipeline_code": required_pipeline_code,
                    "dataset_code": required_pipeline_code,
                    "run_id": str(deterministic_run_id(required_pipeline_code, business_date)),
                    "business_date": business_date.isoformat(),
                    "relation": _workspace_relations(pipeline_code).get(
                        required_pipeline_code,
                        "primary",
                    ),
                    "status": "queued",
                }
                for required_pipeline_code in _required_workspace_pipelines(pipeline_code)
            ],
            "status": "queued",
        }

    run_id = deterministic_run_id(pipeline_code, business_date)
    codes = dataset_codes_for_pipeline(pipeline_code)
    dataset_code = codes[0] if codes else pipeline_code
    control_plane.prepare_pipeline_run(
        pipeline_code=pipeline_code,
        dataset_code=dataset_code,
        run_id=run_id,
        business_date=business_date,
        orchestrator_run_id=None,
        status="queued",
    )
    _submit_job(pipeline_code, run_id, business_date)
    return {
        "pipeline_code": pipeline_code,
        "dataset_code": pipeline_code,
        "run_id": str(run_id),
        "business_date": business_date.isoformat(),
        "status": "queued",
    }


_CONTROL_WIPE_TABLES = [
    "control.export_bundle_registry",
]

_WORKFLOW_WIPE_TABLES = [
    "lineage.export_file_lineage",
    "lineage.entity_lineage_summary",
    "lineage.row_lineage_edges",
    "observability.data_quality_results",
    "observability.pipeline_asset_metrics",
    "observability.pipeline_failures",
    "observability.pipeline_step_runs",
    "observability.pipeline_runs",
    "workflow.dataset_review_state",
    "audit.review_data_issues",
    "audit.change_log",
    "audit.workflow_events",
    # A run takes its identifier from the pipeline and the business date, so the
    # next load of the same date carries the identifier of the run wiped here.
    # Requests left behind would attach themselves to that new run: a pending
    # one would block its export, and all of them would be written to the
    # warehouse a second time.
    "audit.approval_decisions",
    "audit.approval_requests",
]

# Dagster keeps the state of a sensor in two tables, jobs and instigators. Both
# go together: with a row left in jobs and none in instigators the daemon can
# neither read the state nor write it again, and the sensor that launches the
# export of an approved workspace stops ticking for good.
_DAGSTER_STATE_TABLES = ["jobs", "instigators", "job_ticks", "runs", "event_logs"]


def _truncate_dagster_state(dagster_pg_url: str) -> None:
    import psycopg

    with psycopg.connect(dagster_pg_url) as conn:
        with conn.cursor() as cur:
            for table in _DAGSTER_STATE_TABLES:
                cur.execute(f"TRUNCATE {table} CASCADE")
        conn.commit()


_WIPE_SCHEMAS = ["raw", "marts", "staging", "staging_marts", "staging_export"]


def _per_workflow_wipe_tables(pipeline_code: str) -> list[str]:
    from dagflow_dagster.workflow_config import workspace_relations_for_pipeline

    tables: list[str] = []
    for rel in workspace_relations_for_pipeline(pipeline_code):
        if rel.startswith("export.") or rel.startswith("review."):
            tables.append(rel)
    return tables


def reset_workbench(
    *,
    actor: str = "ui",  # noqa: ARG001  accepted for the callers, not recorded
    notes: str | None = None,  # noqa: ARG001
    pipeline_codes: list[str] | None = None,
) -> dict[str, Any]:
    if not _RESET_LOCK.acquire(blocking=False):
        raise RuntimeError("A workbench reset is already in progress.")
    try:
        resources = build_resources()
        control_plane = _control_plane(resources)

        import psycopg

        target_codes = pipeline_codes or all_pipeline_codes()
        for pc in target_codes:
            wf_url = control_plane._workflow_url_for(pc)
            wf_tables = _per_workflow_wipe_tables(pc)

            with psycopg.connect(wf_url) as conn:
                with conn.cursor() as cur:
                    cur.execute("SET LOCAL dagflow.allow_audit_delete = 'true'")
                    for table in _WORKFLOW_WIPE_TABLES:
                        try:
                            cur.execute(f"TRUNCATE {table} CASCADE")
                        except (psycopg.errors.UndefinedTable, psycopg.errors.InvalidSchemaName):
                            conn.rollback()
                            cur.execute("SET LOCAL dagflow.allow_audit_delete = 'true'")
                    for table in wf_tables:
                        try:
                            cur.execute(f"TRUNCATE {table} CASCADE")
                        except (psycopg.errors.UndefinedTable, psycopg.errors.InvalidSchemaName):
                            conn.rollback()
                            cur.execute("SET LOCAL dagflow.allow_audit_delete = 'true'")
                    for schema in _WIPE_SCHEMAS:
                        cur.execute(
                            "SELECT tablename FROM pg_tables WHERE schemaname = %s",
                            (schema,),
                        )
                        for row in cur.fetchall():
                            cur.execute(f"TRUNCATE {schema}.{row[0]} CASCADE")
                conn.commit()

        with psycopg.connect(control_plane._control_url) as conn:
            with conn.cursor() as cur:
                for table in _CONTROL_WIPE_TABLES:
                    cur.execute(f"TRUNCATE {table} CASCADE")
                for pc in target_codes:
                    cur.execute(
                        """
                        UPDATE control.pipeline_state
                        SET last_run_id = NULL,
                            last_business_date = NULL,
                            approval_state = 'pending_review',
                            active_capture_date = NULL,
                            updated_at = timezone('utc', now())
                        WHERE pipeline_code = %s
                        """,
                        (pc,),
                    )
            conn.commit()

        control_plane.clear_ingestion_caches()

        _dagster_wipe_error: str | None = None
        try:
            from dagster import DagsterInstance

            with DagsterInstance.get() as instance:
                asset_keys = instance.all_asset_keys()
                if asset_keys:
                    instance.wipe_assets(asset_keys)
                instance.wipe()
            dagster_pg_url = os.environ.get("DAGSTER_PG_URL", "")
            if dagster_pg_url:
                _truncate_dagster_state(dagster_pg_url)
        except Exception as exc:
            import logging

            logging.getLogger("dagflow.runner").warning(
                "Dagster instance wipe failed during workbench reset: %s",
                exc,
            )
            _dagster_wipe_error = str(exc)
        return {
            "workspace": "review",
            "wiped": "all data except source files and AI chat history",
            "dagster_wipe_error": _dagster_wipe_error,
        }
    finally:
        _RESET_LOCK.release()


def heal_dagster_state() -> dict[str, object]:
    """Wipe Dagster materializations, run history, and sensor cursors."""
    try:
        import logging

        from dagster import DagsterInstance

        log = logging.getLogger("dagflow.runner")
        with DagsterInstance.get() as instance:
            asset_keys = instance.all_asset_keys()
            if asset_keys:
                instance.wipe_assets(asset_keys)
                log.info("Wiped %d asset keys", len(asset_keys))
            instance.wipe()
            log.info("Dagster instance wiped")

        dagster_pg_url = os.environ.get("DAGSTER_PG_URL", "")
        if dagster_pg_url:
            _truncate_dagster_state(dagster_pg_url)
            log.info("Dagster Postgres tables truncated")

        return {"healed": True, "error": None}
    except Exception as exc:
        return {"healed": False, "error": str(exc)}
