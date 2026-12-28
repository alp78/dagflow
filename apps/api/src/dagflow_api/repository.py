from __future__ import annotations

import json
import math
import shutil
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg
from dagflow_dagster.config import get_settings as get_dagster_settings
from dagflow_dagster.execution import export_step_key
from dagflow_dagster.resources import ControlPlaneResource
from dagflow_dagster.workflow_config import (
    _dataset_index,
    all_pipeline_codes,
    asset_check_specs_for_pipeline,
    dataset_codes_for_pipeline,
    datasets_for_pipeline,
    export_tables_for_dataset,
    get_dataset,
    requires_approval_of,
    resolve_pipeline_code,
    review_order_for_dataset,
    review_table_for_dataset,
)
from psycopg.sql import SQL, Identifier
from psycopg.types.json import Jsonb

from dagflow_api.db import Database, DatabaseRegistry
from dagflow_api.schemas import (
    AssetCheckState,
    AssetMaterializationState,
    DatasetApprovalBreakdown,
    DatasetChartPoint,
    DatasetColumnProfile,
    DatasetFocusSecurity,
    DatasetIssueCategoryCount,
    DatasetIssueSummary,
    DatasetMetric,
    DatasetMissingField,
    DatasetProfile,
    DatasetSnapshot,
    PipelineAssetState,
    PipelineExecutionRun,
    PipelineExecutionStatusResponse,
    PipelineExecutionStep,
    PipelineView,
    ReviewSnapshotSummary,
)

DASHBOARD_COLORS = [
    "#f29e5c",
    "#5ea1f6",
    "#72c7a8",
    "#d78af5",
    "#f0d36c",
    "#7fd1e8",
]

REVIEW_EDIT_BLOCK_MARKERS = (
    "is not editable in review",
    "only factual provider corrections are allowed",
)

ACTIVE_EXECUTION_STATUSES = {"queued", "running"}
ACTIVE_STEP_STATUSES = {"pending", "running"}
EXPORT_ARTIFACT_PATH_KEYS = {
    "baseline.csv": "baseline_file_path",
    "reviewed.csv": "reviewed_file_path",
    "audit_events.parquet": "audit_file_path",
    "manifest.json": "manifest_file_path",
}


def _artifact_metadata_from_row(row: dict[str, Any]) -> dict[str, str]:
    # The Parquet bundle holds no baseline file: a path that is not recorded is
    # left out, not passed on as the text "None".
    keys = ("baseline_file_path", "reviewed_file_path", "audit_file_path", "manifest_file_path")
    return {key: str(row[key]) for key in keys if row.get(key)}


def _control_plane() -> ControlPlaneResource:
    from dagflow_dagster.resources import build_resources

    resources = build_resources()
    return resources["control_plane"]


def _to_float(value: Any) -> float:
    if value is None:
        return 0.0
    return float(value)


def _to_json_safe(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (int, float, bool, str)):
        return value
    from datetime import date as date_type
    from datetime import datetime as datetime_type
    from decimal import Decimal

    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime_type):
        return value.isoformat()
    if isinstance(value, date_type):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, (list, tuple)):
        return [_to_json_safe(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _to_json_safe(v) for k, v in value.items()}
    return str(value)


def _compact_number(value: float) -> str:
    magnitude = abs(value)
    if magnitude < 1_000 and math.isclose(value, round(value)):
        return str(int(round(value)))
    if magnitude >= 1_000_000_000_000:
        return f"{value / 1_000_000_000_000:.1f}T"
    if magnitude >= 1_000_000_000:
        return f"{value / 1_000_000_000:.1f}B"
    if magnitude >= 1_000_000:
        return f"{value / 1_000_000:.1f}M"
    if magnitude >= 1_000:
        return f"{value / 1_000:.1f}K"
    if magnitude >= 100:
        return f"{value:.0f}"
    if magnitude >= 10:
        return f"{value:.1f}"
    if magnitude >= 1:
        return f"{value:.2f}"
    return f"{value:.4f}".rstrip("0").rstrip(".")


def _format_value(value: float, *, percent: bool = False) -> str:
    if percent:
        return f"{value * 100:.1f}%"
    return _compact_number(value)


def _raise_permission_for_review_edit(error: psycopg.Error) -> None:
    message = str(error).splitlines()[0]
    if any(marker in message.lower() for marker in REVIEW_EDIT_BLOCK_MARKERS):
        raise PermissionError(message) from error


def _range_label(lower: float, upper: float, *, percent: bool = False) -> str:
    return f"{_format_value(lower, percent=percent)}-{_format_value(upper, percent=percent)}"


def _metric(
    label: str,
    value: float,
    note: str | None = None,
    *,
    percent: bool = False,
) -> DatasetMetric:
    return DatasetMetric(
        label=label,
        value=value,
        display_value=_format_value(value, percent=percent),
        note=note,
    )


def _distribution_points(counter: Counter[str]) -> list[DatasetChartPoint]:
    total = sum(counter.values())
    points: list[DatasetChartPoint] = []
    for index, (label, value) in enumerate(counter.most_common()):
        points.append(
            DatasetChartPoint(
                label=label,
                value=float(value),
                display_value=str(value),
                percentage=(value / total * 100) if total else None,
                color=DASHBOARD_COLORS[index % len(DASHBOARD_COLORS)],
            )
        )
    return points


def _top_distribution_points(
    counter: Counter[str],
    *,
    limit: int = 6,
    other_label: str = "Other",
) -> list[DatasetChartPoint]:
    if len(counter) <= limit:
        return _distribution_points(counter)

    top_items = counter.most_common(limit)
    total = sum(counter.values())
    other_count = total - sum(value for _, value in top_items)
    points: list[DatasetChartPoint] = []
    for index, (label, value) in enumerate(top_items):
        points.append(
            DatasetChartPoint(
                label=label,
                value=float(value),
                display_value=str(value),
                percentage=(value / total * 100) if total else None,
                color=DASHBOARD_COLORS[index % len(DASHBOARD_COLORS)],
            )
        )
    if other_count > 0:
        points.append(
            DatasetChartPoint(
                label=other_label,
                value=float(other_count),
                display_value=str(other_count),
                percentage=(other_count / total * 100) if total else None,
                color=DASHBOARD_COLORS[len(top_items) % len(DASHBOARD_COLORS)],
            )
        )
    return points


def _histogram_points(
    values: list[float], *, bins: int = 8, percent: bool = False, log_scale: bool = False
) -> list[DatasetChartPoint]:
    clean_values = [max(0.0, _to_float(value)) for value in values if value is not None]
    if not clean_values:
        return []

    if len(clean_values) == 1 or math.isclose(min(clean_values), max(clean_values)):
        only_value = clean_values[0]
        return [
            DatasetChartPoint(
                label=_range_label(only_value, only_value, percent=percent),
                value=float(len(clean_values)),
                display_value=str(len(clean_values)),
                percentage=100.0,
                color=DASHBOARD_COLORS[0],
            )
        ]

    transformed = [math.log10(value + 1.0) if log_scale else value for value in clean_values]
    lower_bound = min(transformed)
    upper_bound = max(transformed)
    step = (upper_bound - lower_bound) / bins
    counts = [0] * bins

    for transformed_value in transformed:
        bucket = min(bins - 1, int((transformed_value - lower_bound) / step))
        counts[bucket] += 1

    points: list[DatasetChartPoint] = []
    total = len(clean_values)
    for index, count in enumerate(counts):
        start_t = lower_bound + (step * index)
        end_t = lower_bound + (step * (index + 1))
        start = (10**start_t - 1.0) if log_scale else start_t
        end = (10**end_t - 1.0) if log_scale else end_t
        if index == 0:
            start = min(clean_values)
        if index == bins - 1:
            end = max(clean_values)
        points.append(
            DatasetChartPoint(
                label=_range_label(start, end, percent=percent),
                value=float(count),
                display_value=str(count),
                percentage=(count / total * 100) if total else None,
                color=DASHBOARD_COLORS[index % len(DASHBOARD_COLORS)],
            )
        )
    return points


def _missing_field(
    *,
    field_name: str,
    label: str,
    missing_count: int,
    total_count: int,
) -> DatasetMissingField:
    present_count = max(0, total_count - missing_count)
    missing_percentage = (missing_count / total_count * 100) if total_count else 0.0
    completeness_percentage = (present_count / total_count * 100) if total_count else 0.0
    return DatasetMissingField(
        field_name=field_name,
        label=label,
        missing_count=missing_count,
        present_count=present_count,
        total_count=total_count,
        missing_percentage=missing_percentage,
        completeness_percentage=completeness_percentage,
    )


class DagflowRepository:
    def __init__(self, database: Database) -> None:
        self.database = database
        self.db_registry: DatabaseRegistry | None = None

    def _control_db(self) -> Database:
        if self.db_registry is not None:
            return self.db_registry.control
        return self.database

    def _workflow_db(self, pipeline_code: str) -> Database:
        if self.db_registry is not None:
            return self.db_registry.for_workflow(pipeline_code)
        return self.database  # single-workflow mode: app.state.database IS the workflow DB

    def _sync_pipeline_state(
        self,
        pipeline_code: str,
        approval_state: str,
        run_id: str | None,
        business_date: str | None,
        actor: str,
    ) -> None:
        with self._control_db().connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE control.pipeline_state
                SET approval_state = %s,
                    last_run_id = %s::uuid,
                    last_business_date = %s::date,
                    last_transition_by = %s,
                    updated_at = timezone('utc', now())
                WHERE pipeline_code = %s
                """,
                (approval_state, run_id, business_date, actor, pipeline_code),
            )

    def log_action(
        self,
        *,
        action_name: str,
        action_status: str,
        actor: str,
        pipeline_code: str = "",
        dataset_code: str = "",
        run_id: UUID | None = None,
        business_date: date | None = None,
        notes: str | None = None,
        event_payload: dict[str, Any] | None = None,
    ) -> None:
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT is_wipe_protected FROM control.action_registry "
                "WHERE action_name = %s AND is_active = true",
                (action_name,),
            )
            row = cursor.fetchone()
            is_wipe_protected = row["is_wipe_protected"] if row else False

        wf_pc = pipeline_code or (resolve_pipeline_code(dataset_code) if dataset_code else "")
        target_db = self._workflow_db(wf_pc) if wf_pc else self.database
        with target_db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO audit.workflow_events (
                    pipeline_code, dataset_code, run_id, business_date,
                    action_name, action_status, actor, notes, event_payload,
                    is_wipe_protected
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    pipeline_code,
                    dataset_code,
                    run_id,
                    business_date,
                    action_name,
                    action_status,
                    actor,
                    notes,
                    Jsonb(event_payload or {}),
                    is_wipe_protected,
                ),
            )
            connection.commit()

    def list_pipelines(self, pipeline_code: str = "") -> list[PipelineView]:
        where_clause = "WHERE pr.pipeline_code = %s" if pipeline_code else ""
        query = f"""
        select
            pr.pipeline_code,
            pr.pipeline_name,
            pr.dataset_code,
            pr.source_type,
            pr.adapter_type,
            pr.is_enabled,
            pr.is_schedulable,
            pr.default_schedule,
            pr.review_required,
            pr.review_table_name,
            pr.export_contract_code,
            pr.calc_package_code,
            pr.approval_workflow_code,
            pr.storage_prefix,
            pr.owner_team,
            coalesce(ps.is_active, pr.is_enabled) as is_active,
            coalesce(ps.approval_state, 'pending_review') as approval_state,
            ps.last_run_id,
            ps.last_business_date,
            coalesce(ps.universe_code, 'default') as universe_code
        from control.pipeline_registry pr
        left join lateral (
            select * from control.pipeline_state ps2
            where ps2.pipeline_code = pr.pipeline_code
            order by ps2.last_business_date desc nulls last
            limit 1
        ) ps on true
        {where_clause}
        order by pr.pipeline_code
        """
        params = (pipeline_code,) if pipeline_code else ()
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, params)
            rows = cursor.fetchall()
        return [PipelineView.model_validate(row) for row in rows]

    def set_pipeline_enabled(
        self, pipeline_code: str, is_enabled: bool, changed_by: str
    ) -> dict[str, Any]:
        query = "select workflow.set_pipeline_enabled(%s, %s, %s) as payload"
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (pipeline_code, is_enabled, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def get_issue_status_registry(self) -> list[dict[str, Any]]:
        query = "SELECT * FROM control.issue_status_registry ORDER BY sort_order"
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query)
            return [dict(r) for r in cursor.fetchall()]

    def resolve_review_table(self, dataset_code: str) -> str:
        query = """
        select review_table_name
        from control.dataset_registry
        where dataset_code = %s
        """
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (dataset_code,))
            row = cursor.fetchone()
        if row is None:
            raise KeyError(f"Unknown dataset code: {dataset_code}")
        return row["review_table_name"]

    def _resolve_review_order(self, dataset_code: str) -> SQL:
        return SQL(review_order_for_dataset(dataset_code))

    def _current_review_selection(self, dataset_code: str) -> dict[str, Any] | None:
        query = """
        select pipeline_code, dataset_code, last_run_id, last_business_date, approval_state
        from control.pipeline_state
        where dataset_code = %s
        order by updated_at desc, pipeline_code
        limit 1
        """
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (dataset_code,))
            row = cursor.fetchone()
        if row is None or row["last_run_id"] is None or row["last_business_date"] is None:
            parent = requires_approval_of(dataset_code)
            if parent:
                return self._current_review_selection(parent)
            return None
        return row

    def _relation_exists(self, relation_name: str, db: Database | None = None) -> bool:
        query = "select to_regclass(%s) is not null as exists"
        target = db or self.database
        with target.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (relation_name,))
            row = cursor.fetchone()
        return bool(row and row["exists"])

    def _get_review_calculation_affected_columns(
        self,
        dataset_code: str,
        review_row_ids: list[int],
    ) -> dict[int, list[str]]:
        if not review_row_ids:
            return {}

        if dataset_code == "security_master":
            query = """
            with holding_baseline as (
                select
                    h.security_review_row_id,
                    case
                        when coalesce(h.edited_cells, '{}'::jsonb) ? 'shares_held_raw' then
                            coalesce(
                                nullif(
                                    h.edited_cells -> 'shares_held_raw' ->> 'old',
                                    ''
                                )::numeric,
                                0
                            )
                        else coalesce(h.shares_held_raw, 0)
                    end as baseline_shares_held,
                    coalesce(h.edited_cells, '{}'::jsonb) ? 'shares_held_raw'
                        as has_manual_holding_edit
                from review.shareholder_holdings_daily h
                where h.security_review_row_id = any(%s)
            ),
            holding_rollup as (
                select
                    h.security_review_row_id,
                    count(*) filter (
                        where h.baseline_shares_held > 0
                    )::numeric as baseline_holder_count,
                    coalesce(sum(h.baseline_shares_held), 0)::numeric
                        as baseline_total_held_shares,
                    coalesce(max(h.baseline_shares_held), 0)::numeric
                        as baseline_top_holder_shares,
                    bool_or(h.has_manual_holding_edit) as has_manual_holding_edit
                from holding_baseline h
                group by h.security_review_row_id
            ),
            baseline_input as (
                select
                    s.review_row_id,
                    s.free_float_shares,
                    s.investable_shares,
                    s.review_materiality_score,
                    coalesce(s.shares_outstanding_raw, 0)::numeric
                        as current_outstanding_shares,
                    case
                        when s.shares_outstanding_raw is not null then
                            s.shares_outstanding_raw::numeric
                        when coalesce(s.edited_cells, '{}'::jsonb) ? 'shares_outstanding_raw' then
                            coalesce(
                                nullif(
                                    s.edited_cells -> 'shares_outstanding_raw' ->> 'old',
                                    ''
                                )::numeric,
                                0
                            )
                        else coalesce(s.shares_outstanding_raw, 0)
                    end as baseline_outstanding_shares,
                    coalesce(h.baseline_holder_count, 0)::numeric as holder_count,
                    coalesce(h.baseline_total_held_shares, 0)::numeric as total_held_shares,
                    coalesce(h.baseline_top_holder_shares, 0)::numeric as top_holder_shares,
                    coalesce(h.has_manual_holding_edit, false) as has_manual_holding_edit,
                    coalesce(s.edited_cells, '{}'::jsonb) ? 'shares_outstanding_raw'
                        as has_manual_security_edit,
                    s.free_float_pct_raw,
                    s.investability_factor_raw
                from review.security_master_daily s
                left join holding_rollup h
                    on h.security_review_row_id = s.review_row_id
                where s.review_row_id = any(%s)
            ),
            baseline_metrics as (
                select
                    review_row_id,
                    free_float_pct_raw,
                    investability_factor_raw,
                    free_float_shares,
                    investable_shares,
                    review_materiality_score,
                    current_outstanding_shares,
                    baseline_outstanding_shares,
                    has_manual_holding_edit,
                    has_manual_security_edit,
                    case
                        when (has_manual_holding_edit or has_manual_security_edit)
                            and baseline_outstanding_shares <= 0
                        then 1::numeric
                        when has_manual_holding_edit or has_manual_security_edit then greatest(
                            0::numeric,
                            least(
                                1::numeric,
                                1::numeric
                                - least(
                                    total_held_shares / nullif(baseline_outstanding_shares, 0),
                                    1::numeric
                                )
                            )
                        )
                        else coalesce(free_float_pct_raw, 1)
                    end as baseline_free_float_pct,
                    case
                        when (has_manual_holding_edit or has_manual_security_edit)
                            and baseline_outstanding_shares <= 0
                        then 0.70::numeric
                        when has_manual_holding_edit or has_manual_security_edit then greatest(
                            0.35::numeric,
                            least(
                                1::numeric,
                                0.45::numeric
                                + (least(holder_count, 100::numeric) / 250::numeric)
                                + (
                                    greatest(
                                        0::numeric,
                                        least(
                                            1::numeric,
                                            1::numeric
                                            - least(
                                                total_held_shares
                                                / nullif(baseline_outstanding_shares, 0),
                                                1::numeric
                                            )
                                        )
                                    ) * 0.25::numeric
                                )
                                - (
                                    least(
                                        top_holder_shares / nullif(baseline_outstanding_shares, 0),
                                        1::numeric
                                    )
                                    * 0.50::numeric
                                )
                            )
                        )
                        else coalesce(investability_factor_raw, 1)
                    end as baseline_investability_factor
                from baseline_input
            )
            select
                m.review_row_id,
                array_remove(array[
                    case
                        when (m.has_manual_holding_edit or m.has_manual_security_edit)
                         and m.free_float_pct_raw is distinct from round(
                            m.baseline_free_float_pct,
                            6
                         )
                        then 'free_float_pct_raw'
                    end,
                    case
                        when (m.has_manual_holding_edit or m.has_manual_security_edit)
                         and m.investability_factor_raw is distinct from round(
                            m.baseline_investability_factor,
                            6
                         )
                        then 'investability_factor_raw'
                    end,
                    case
                        when (m.has_manual_holding_edit or m.has_manual_security_edit)
                         and m.free_float_shares is distinct from round(
                            m.baseline_outstanding_shares
                            * m.baseline_free_float_pct,
                            6
                         )
                        then 'free_float_shares'
                    end,
                    case
                        when (m.has_manual_holding_edit or m.has_manual_security_edit)
                         and m.investable_shares is distinct from round(
                            m.baseline_outstanding_shares
                            * m.baseline_free_float_pct
                            * m.baseline_investability_factor,
                            6
                         )
                        then 'investable_shares'
                    end,
                    case
                        when (m.has_manual_holding_edit or m.has_manual_security_edit)
                         and m.review_materiality_score is distinct from round(
                            (
                                m.baseline_outstanding_shares
                                * m.baseline_free_float_pct
                                * m.baseline_investability_factor
                            ) / 1000000.0,
                            6
                         )
                        then 'review_materiality_score'
                    end
                ], null)::text[] as calculation_affected_columns
            from baseline_metrics m
            where m.review_row_id = any(%s)
            """
        elif dataset_code == "shareholder_holdings":
            pipeline_code = resolve_pipeline_code(dataset_code)
            if not self._relation_exists("marts.holdings", db=self._workflow_db(pipeline_code)):
                return {}
            query = """
            select
                h.review_row_id,
                array_remove(array[
                    case
                        when m.holding_id is not null
                         and h.holding_pct_of_outstanding is distinct from
                             m.holding_pct_of_outstanding
                        then 'holding_pct_of_outstanding'
                    end,
                    case
                        when m.holding_id is not null
                         and h.derived_price_per_share is distinct from m.derived_price_per_share
                        then 'derived_price_per_share'
                    end
                ], null)::text[] as calculation_affected_columns
            from review.shareholder_holdings_daily h
            left join marts.holdings m
                on m.holding_id = h.origin_mart_row_id
            where h.review_row_id = any(%s)
            """
        else:
            return {}

        pipeline_code = resolve_pipeline_code(dataset_code)
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            if dataset_code == "security_master":
                cursor.execute(query, (review_row_ids, review_row_ids, review_row_ids))
            else:
                cursor.execute(query, (review_row_ids,))
            rows = cursor.fetchall()
        return {
            int(row["review_row_id"]): list(row["calculation_affected_columns"] or [])
            for row in rows
        }

    def _attach_review_calculation_affected_columns(
        self,
        dataset_code: str,
        rows: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        review_row_ids = [
            int(row["review_row_id"]) for row in rows if row.get("review_row_id") is not None
        ]
        affected_columns_by_row_id = self._get_review_calculation_affected_columns(
            dataset_code,
            review_row_ids,
        )
        for row in rows:
            review_row_id = row.get("review_row_id")
            row["calculation_affected_columns"] = affected_columns_by_row_id.get(
                int(review_row_id) if review_row_id is not None else -1,
                [],
            )
        return rows

    def list_review_rows(
        self,
        dataset_code: str,
        run_id: UUID | None,
        business_date: date | None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        if run_id is None and business_date is None:
            selection = self._current_review_selection(dataset_code)
            if selection is None:
                return []
            run_id = selection["last_run_id"]
            business_date = selection["last_business_date"]
        review_table = self.resolve_review_table(dataset_code)
        schema_name, table_name = review_table.split(".", maxsplit=1)
        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = %s")
            params.append(run_id)
        if business_date is not None:
            clauses.append("business_date = %s")
            params.append(business_date)
        where_sql = f"where {' and '.join(clauses)}" if clauses else ""
        query = SQL("select * from {}.{} {} order by {} limit %s").format(
            Identifier(schema_name),
            Identifier(table_name),
            SQL(where_sql),
            self._resolve_review_order(dataset_code),
        )
        params.append(limit)
        pipeline_code = resolve_pipeline_code(dataset_code)
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, params)
            rows = list(cursor.fetchall())
        rows = self._attach_review_calculation_affected_columns(dataset_code, rows)
        rows = self._attach_child_edited_columns(dataset_code, rows)
        return self._attach_pending_approvals(pipeline_code, review_table, rows)

    def _attach_child_edited_columns(
        self,
        dataset_code: str,
        rows: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        from dagflow_dagster.workflow_config import load_config

        cfg = load_config()
        child_ds = None
        for wf in cfg.get("workflows", []):
            for ds in wf.get("datasets", []):
                if ds.get("requires_approval_of") == dataset_code and ds.get("parent_fk_column"):
                    child_ds = ds
                    break
        if not child_ds:
            for row in rows:
                row["child_edited_columns"] = []
                row["has_created_children"] = False
                row["has_deleted_children"] = False
            return rows

        review_row_ids = [
            int(row["review_row_id"]) for row in rows if row.get("review_row_id") is not None
        ]
        if not review_row_ids:
            for row in rows:
                row["child_edited_columns"] = []
                row["has_created_children"] = False
                row["has_deleted_children"] = False
            return rows

        child_table = child_ds["review_table"]
        fk_col = child_ds["parent_fk_column"]
        child_schema, child_tbl = child_table.split(".", maxsplit=1)
        pipeline_code = resolve_pipeline_code(dataset_code)
        query = SQL(
            """
            select
                {fk_col} as parent_row_id,
                array_agg(distinct col_name) as edited_cols
            from {schema}.{tbl},
                 lateral jsonb_object_keys(
                     case when edited_cells <> '{{}}'::jsonb then edited_cells else null end
                 ) as col_name
            where {fk_col} = any(%s)
              and left(col_name, 2) <> '__'
              and accession_number not like 'manual:%%'
            group by {fk_col}
            """
        ).format(
            fk_col=Identifier(fk_col),
            schema=Identifier(child_schema),
            tbl=Identifier(child_tbl),
        )
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (review_row_ids,))
            child_rows = cursor.fetchall()

        child_map: dict[int, list[str]] = {
            int(r["parent_row_id"]): list(r["edited_cols"] or []) for r in child_rows
        }

        created_query = SQL(
            """
            select {fk_col} as parent_row_id
            from {schema}.{tbl}
            where {fk_col} = any(%s)
              and accession_number like 'manual:%%'
            group by {fk_col}
            """
        ).format(
            fk_col=Identifier(fk_col),
            schema=Identifier(child_schema),
            tbl=Identifier(child_tbl),
        )
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(created_query, (review_row_ids,))
            created_parents = {int(r["parent_row_id"]) for r in cursor.fetchall()}

        deleted_query = SQL(
            """
            select {fk_col} as parent_row_id
            from {schema}.{tbl}
            where {fk_col} = any(%s)
              and is_deleted = true
            group by {fk_col}
            """
        ).format(
            fk_col=Identifier(fk_col),
            schema=Identifier(child_schema),
            tbl=Identifier(child_tbl),
        )
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(deleted_query, (review_row_ids,))
            deleted_parents = {int(r["parent_row_id"]) for r in cursor.fetchall()}

        for row in rows:
            rid = int(row["review_row_id"]) if row.get("review_row_id") is not None else -1
            row["child_edited_columns"] = child_map.get(rid, [])
            row["has_created_children"] = rid in created_parents
            row["has_deleted_children"] = rid in deleted_parents
        return rows

    def _attach_pending_approvals(
        self,
        pipeline_code: str,
        review_table: str,
        rows: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        if not rows:
            return rows
        row_ids = [int(r["review_row_id"]) for r in rows if r.get("review_row_id") is not None]
        if not row_ids:
            for row in rows:
                row["pending_approvals"] = {}
            return rows

        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            approval_rows = conn.execute(
                """
                SELECT review_row_id, column_name, approval_type, approval_id
                  FROM audit.approval_requests
                 WHERE review_table = %s
                   AND review_row_id = ANY(%s)
                   AND approval_status = 'pending_approval'
                """,
                (review_table, row_ids),
            ).fetchall()

        by_row: dict[int, dict[str, int]] = {}
        row_level: set[int] = set()
        for ar in approval_rows:
            rid = int(ar["review_row_id"])
            if ar["approval_type"] == "row":
                row_level.add(rid)
            elif ar["column_name"]:
                by_row.setdefault(rid, {})[ar["column_name"]] = int(ar["approval_id"])

        for row in rows:
            rid = int(row["review_row_id"]) if row.get("review_row_id") is not None else -1
            pa: dict[str, Any] = {}
            if rid in row_level:
                pa["__row__"] = True
            pa.update(by_row.get(rid, {}))
            row["pending_approvals"] = pa
        return rows

    def list_review_snapshots(
        self,
        dataset_code: str,
        limit: int = 5000,
    ) -> list[ReviewSnapshotSummary]:
        selection = self._current_review_selection(dataset_code)
        if selection is None:
            return []

        review_table = self.resolve_review_table(dataset_code)
        schema_name, table_name = review_table.split(".", maxsplit=1)
        query = SQL(
            """
            select
                rows.run_id,
                rows.business_date,
                coalesce(review.review_state, runs.status, 'pending_review') as review_state,
                count(*)::bigint as row_count,
                max(rows.updated_at) as updated_at,
                true as is_current
            from {}.{} rows
            left join workflow.dataset_review_state review
              on review.dataset_code = %s
             and review.run_id = rows.run_id
            left join observability.pipeline_runs runs
              on runs.dataset_code = %s
             and runs.run_id = rows.run_id
            where rows.run_id = %s
              and rows.business_date = %s
            group by
                rows.run_id,
                rows.business_date,
                coalesce(review.review_state, runs.status, 'pending_review')
            limit %s
            """
        ).format(Identifier(schema_name), Identifier(table_name))
        pipeline_code = resolve_pipeline_code(dataset_code)
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(
                query,
                (
                    dataset_code,
                    dataset_code,
                    selection["last_run_id"],
                    selection["last_business_date"],
                    limit,
                ),
            )
            rows = cursor.fetchall()
        return [ReviewSnapshotSummary.model_validate(row) for row in rows]

    def list_available_source_dates(self, pipeline_code: str) -> list[dict[str, Any]]:
        resolved = resolve_pipeline_code(pipeline_code)
        return _control_plane().list_available_source_dates(resolved)

    def _review_row_context(self, review_table: str, row_id: int) -> dict[str, Any]:
        schema_name, table_name = review_table.split(".", maxsplit=1)
        pipeline_code = next(
            (
                ds["pipeline_code"]
                for ds in _dataset_index().values()
                if ds.get("review_table") == review_table
            ),
            None,
        )
        query = SQL(
            """
            select
                pipeline_code,
                dataset_code,
                run_id,
                business_date
            from {}.{}
            where review_row_id = %s
            """
        ).format(Identifier(schema_name), Identifier(table_name))
        db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (row_id,))
            row = cursor.fetchone()
        if row is None:
            raise KeyError(f"Review row {row_id} was not found in {review_table}")
        return row

    def ensure_run_not_exported(self, run_id: UUID, pipeline_code: str = "") -> None:
        query = "SELECT status FROM observability.pipeline_runs WHERE run_id = %s"
        db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id,))
            row = cursor.fetchone()
        if row is not None and row["status"] == "exported":
            raise PermissionError("This run has already been exported. Revert is not allowed.")

    def ensure_current_review_snapshot(
        self,
        dataset_code: str,
        run_id: UUID,
    ) -> None:
        query = """
        select run_id, status
        from observability.pipeline_runs
        where run_id = %s
        """
        pipeline_code = resolve_pipeline_code(dataset_code)
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (run_id,))
            row = cursor.fetchone()
        if row is None:
            raise PermissionError(f"No pipeline run found for run_id {run_id}.")
        if row["status"] == "exported":
            raise PermissionError("This run has already been exported.")

    def ensure_holdings_review_unlocked(self, business_date: date, dataset_code: str) -> None:
        dep_dataset = requires_approval_of(dataset_code)
        if not dep_dataset:
            return
        pipeline_code = resolve_pipeline_code(dataset_code)
        security_state = self._get_pipeline_state(pipeline_code)
        if security_state is None or security_state.get("last_run_id") is None:
            raise PermissionError(
                "Shareholder Holdings stays locked until Security Master is "
                "validated for the same business date."
            )
        if security_state.get("last_business_date") != business_date:
            raise PermissionError(
                "Shareholder Holdings stays locked until the current Security Master run for "
                f"{business_date.isoformat()} is validated."
            )
        if security_state.get("approval_state") not in {"approved", "exported"}:
            raise PermissionError(
                "Validate Security Master first. Shareholder Holdings only becomes editable "
                "after Security Master is approved."
            )

    def _check_pending_approval_guard(
        self,
        pipeline_code: str,
        review_table: str,
        row_id: int,
        column_name: str,
    ) -> None:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                """
                SELECT 1 FROM audit.approval_requests
                 WHERE review_table = %s
                   AND review_row_id = %s
                   AND (column_name = %s OR approval_type = 'row')
                   AND approval_status = 'pending_approval'
                 LIMIT 1
                """,
                (review_table, row_id, column_name),
            ).fetchone()
        if row is not None:
            raise PermissionError(
                "Cell is frozen — pending approval on this "
                f"{'row' if column_name is None else 'field'}. "
                "Wait for the approval to be resolved before editing."
            )

    def apply_cell_edit(self, payload: dict[str, Any]) -> dict[str, Any]:
        row_context = self._review_row_context(payload["review_table"], payload["row_id"])
        self.ensure_current_review_snapshot(row_context["dataset_code"], row_context["run_id"])
        pipeline_code = resolve_pipeline_code(row_context["dataset_code"])
        if (
            payload.get("changed_by")
            and payload.get("change_reason") != "Approval rejected — reverting"
        ):
            self._check_pending_approval_guard(
                pipeline_code,
                payload["review_table"],
                payload["row_id"],
                payload["column_name"],
            )
        query = """
        select review.apply_cell_edit(%s::regclass, %s, %s, %s, %s, %s) as payload
        """
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            try:
                cursor.execute(
                    query,
                    (
                        payload["review_table"],
                        payload["row_id"],
                        payload["column_name"],
                        payload["new_value"],
                        payload["changed_by"],
                        payload["change_reason"],
                    ),
                )
                row = cursor.fetchone()
                connection.commit()
            except psycopg.Error as error:
                connection.rollback()
                _raise_permission_for_review_edit(error)
                raise
        return row["payload"]

    def apply_row_edit(self, payload: dict[str, Any]) -> dict[str, Any]:
        row_context = self._review_row_context(payload["review_table"], payload["row_id"])
        self.ensure_current_review_snapshot(row_context["dataset_code"], row_context["run_id"])
        pipeline_code = resolve_pipeline_code(row_context["dataset_code"])
        query = """
        select review.apply_row_edit(%s::regclass, %s, %s::jsonb, %s, %s) as payload
        """
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            try:
                cursor.execute(
                    query,
                    (
                        payload["review_table"],
                        payload["row_id"],
                        Jsonb(payload["updates"]),
                        payload["changed_by"],
                        payload["change_reason"],
                    ),
                )
                row = cursor.fetchone()
                connection.commit()
            except psycopg.Error as error:
                connection.rollback()
                _raise_permission_for_review_edit(error)
                raise
        return row["payload"]

    def get_edited_cells(self, review_table: str, row_id: int) -> dict[str, Any]:
        query = "select review.get_edited_cells(%s::regclass, %s) as payload"
        pc = next(
            (
                ds.get("pipeline_code", "")
                for ds in _dataset_index().values()
                if ds.get("review_table") == review_table
            ),
            "",
        )
        db = self._workflow_db(pc) if pc else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (review_table, row_id))
            row = cursor.fetchone()
        return row["payload"]

    def get_row_diff(self, review_table: str, row_id: int) -> dict[str, Any]:
        query = "select review.get_row_diff(%s::regclass, %s) as payload"
        pc = next(
            (
                ds.get("pipeline_code", "")
                for ds in _dataset_index().values()
                if ds.get("review_table") == review_table
            ),
            "",
        )
        db = self._workflow_db(pc) if pc else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (review_table, row_id))
            row = cursor.fetchone()
        return row["payload"]

    def recalc_security(self, row_id: int, changed_by: str) -> dict[str, Any]:
        row_context = self._review_row_context(review_table_for_dataset("security_master"), row_id)
        self.ensure_current_review_snapshot(row_context["dataset_code"], row_context["run_id"])
        pipeline_code = resolve_pipeline_code("security_master")
        query = "select calc.recalc_security_review_fields(%s, %s) as payload"
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (row_id, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def recalc_holding(self, row_id: int, changed_by: str) -> dict[str, Any]:
        row_context = self._review_row_context(
            review_table_for_dataset("shareholder_holdings"), row_id
        )
        self.ensure_current_review_snapshot(row_context["dataset_code"], row_context["run_id"])
        pipeline_code = resolve_pipeline_code("shareholder_holdings")
        query = "select calc.recalc_holding_review_fields(%s, %s) as payload"
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (row_id, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def add_holding_row(
        self,
        security_review_row_id: int,
        filer_name: str,
        shares_held_raw: float,
        market_value_raw: float,
        changed_by: str,
    ) -> dict[str, Any]:
        row_context = self._review_row_context(
            review_table_for_dataset("security_master"), security_review_row_id
        )
        self.ensure_current_review_snapshot(row_context["dataset_code"], row_context["run_id"])
        pipeline_code = resolve_pipeline_code(row_context["dataset_code"])
        query = (
            "SELECT review.add_holding_row(%s::bigint, %s, %s::numeric, %s::numeric, %s) AS payload"
        )
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(
                query,
                (security_review_row_id, filer_name, shares_held_raw, market_value_raw, changed_by),
            )
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def delete_holding_rows(
        self,
        row_ids: list[int],
        changed_by: str,
    ) -> dict[str, Any]:
        if not row_ids:
            return {"deleted_count": 0, "deleted_row_ids": []}
        row_context = self._review_row_context(
            review_table_for_dataset("shareholder_holdings"), row_ids[0]
        )
        self.ensure_current_review_snapshot(row_context["dataset_code"], row_context["run_id"])
        pipeline_code = resolve_pipeline_code(row_context["dataset_code"])
        query = "SELECT review.delete_holding_rows(%s::bigint[], %s::text) AS payload"
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (row_ids, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def restore_holding_rows(
        self,
        row_ids: list[int],
        changed_by: str,
    ) -> dict[str, Any]:
        if not row_ids:
            return {"restored_count": 0, "restored_row_ids": []}
        row_context = self._review_row_context(
            review_table_for_dataset("shareholder_holdings"), row_ids[0]
        )
        self.ensure_current_review_snapshot(row_context["dataset_code"], row_context["run_id"])
        pipeline_code = resolve_pipeline_code(row_context["dataset_code"])
        query = "SELECT review.restore_holding_rows(%s::bigint[], %s::text) AS payload"
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (row_ids, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def revert_all_edits(
        self, run_id: UUID, changed_by: str = "anonymous", pipeline_code: str = ""
    ) -> dict[str, Any]:
        query = "select review.revert_all_edits(%s, %s) as payload"
        db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def call_workflow_action(self, function_name: str, payload: dict[str, Any]) -> dict[str, Any]:
        if function_name == "validate_dataset":
            self.ensure_current_review_snapshot(payload["dataset_code"], payload["run_id"])
            if requires_approval_of(payload["dataset_code"]):
                self.ensure_holdings_review_unlocked(
                    payload["business_date"], payload["dataset_code"]
                )
        pipeline_code = payload["pipeline_code"]
        query = SQL("select workflow.{}(%s, %s, %s, %s, %s, %s) as payload").format(
            Identifier(function_name)
        )
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(
                query,
                (
                    payload["pipeline_code"],
                    payload["dataset_code"],
                    payload["run_id"],
                    payload["business_date"],
                    payload["actor"],
                    payload["notes"],
                ),
            )
            row = cursor.fetchone()
            connection.commit()
        result = row["payload"]
        next_state = payload.get("next_state") or result.get("review_state")
        if next_state:
            self._sync_pipeline_state(
                pipeline_code=payload["pipeline_code"],
                approval_state=next_state,
                run_id=payload.get("run_id"),
                business_date=payload.get("business_date"),
                actor=payload.get("actor", "system"),
            )
        return result

    def get_pipeline_execution_status(
        self,
        run_ids: list[UUID],
        relations_by_run_id: dict[UUID, str] | None = None,
        pipeline_code: str = "",
    ) -> PipelineExecutionStatusResponse:
        if not run_ids:
            return PipelineExecutionStatusResponse(run_ids=[], is_complete=True, runs=[])

        run_query = """
        select
            run_id,
            pipeline_code,
            dataset_code,
            business_date,
            status,
            started_at,
            ended_at,
            metadata
        from observability.pipeline_runs
        where run_id = any(%s)
        """
        step_query = """
        select
            run_id,
            step_key,
            step_label,
            step_group,
            sort_order,
            status,
            started_at,
            ended_at,
            metadata
        from observability.pipeline_step_runs
        where run_id = any(%s)
        order by run_id, sort_order
        """
        export_registry_query = """
        select
            pipeline_code,
            dataset_code,
            run_id,
            business_date,
            baseline_file_path,
            reviewed_file_path,
            audit_file_path,
            manifest_file_path,
            exported_at,
            metadata
        from control.export_bundle_registry
        where run_id = any(%s)
        """
        wf_db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with wf_db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(run_query, (run_ids,))
            run_rows = cursor.fetchall()
            cursor.execute(step_query, (run_ids,))
            step_rows = cursor.fetchall()
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(export_registry_query, (run_ids,))
            export_registry_rows = cursor.fetchall()

        steps_by_run_id: dict[UUID, list[PipelineExecutionStep]] = {}
        for row in step_rows:
            run_id = row["run_id"]
            steps_by_run_id.setdefault(run_id, []).append(PipelineExecutionStep.model_validate(row))

        run_row_by_id = {row["run_id"]: row for row in run_rows}
        export_registry_row_by_id = {row["run_id"]: row for row in export_registry_rows}
        runs: list[PipelineExecutionRun] = []
        for run_id in run_ids:
            row = run_row_by_id.get(run_id)
            if row is not None:
                steps = steps_by_run_id.get(run_id, [])
                metadata = row["metadata"] or {}
                run_payload = dict(row)
            else:
                export_registry_row = export_registry_row_by_id.get(run_id)
                if export_registry_row is None:
                    continue
                artifact_metadata = _artifact_metadata_from_row(export_registry_row)
                registry_metadata = export_registry_row["metadata"] or {}
                run_snapshot = registry_metadata.get("observability_run") or {}
                raw_steps = registry_metadata.get("steps") or []
                steps = []
                for raw_step in raw_steps:
                    step_payload = dict(raw_step)
                    if step_payload.get("step_key") == export_step_key(
                        str(export_registry_row["pipeline_code"])
                    ):
                        step_payload["metadata"] = {
                            **artifact_metadata,
                            **(step_payload.get("metadata") or {}),
                        }
                    steps.append(PipelineExecutionStep.model_validate(step_payload))
                if not steps:
                    steps = [
                        PipelineExecutionStep.model_validate(
                            {
                                "step_key": export_step_key(
                                    str(export_registry_row["pipeline_code"])
                                ),
                                "step_label": "Write export bundle",
                                "step_group": "validated_export",
                                "sort_order": 80,
                                "status": "succeeded",
                                "started_at": export_registry_row["exported_at"],
                                "ended_at": export_registry_row["exported_at"],
                                "metadata": artifact_metadata,
                            }
                        )
                    ]
                metadata = {
                    **(run_snapshot.get("metadata") or {}),
                    **artifact_metadata,
                }
                run_payload = {
                    "pipeline_code": export_registry_row["pipeline_code"],
                    "dataset_code": export_registry_row["dataset_code"],
                    "run_id": export_registry_row["run_id"],
                    "business_date": export_registry_row["business_date"],
                    "status": run_snapshot.get("status") or "exported",
                    "started_at": run_snapshot.get("started_at"),
                    "ended_at": run_snapshot.get("ended_at") or export_registry_row["exported_at"],
                    "metadata": metadata,
                }

            if any(step.sort_order < 999 for step in steps):
                steps = [step for step in steps if step.sort_order < 999]
            current_step = next((step for step in steps if step.status == "running"), None)
            if current_step is None:
                current_step = next((step for step in steps if step.status == "failed"), None)
            if current_step is None:
                current_step = next((step for step in steps if step.status == "blocked"), None)
            if current_step is None:
                current_step = next((step for step in steps if step.status == "pending"), None)
            completed_step_count = sum(1 for step in steps if step.status == "succeeded")
            runs.append(
                PipelineExecutionRun.model_validate(
                    {
                        **run_payload,
                        "metadata": metadata,
                        "relation": (relations_by_run_id or {}).get(run_id, "primary"),
                        "steps": steps,
                        "current_step_label": current_step.step_label if current_step else None,
                        "completed_step_count": completed_step_count,
                        "total_step_count": len(steps),
                    }
                )
            )

        is_complete = all(
            not any(step.status in ACTIVE_STEP_STATUSES for step in run.steps)
            and run.status not in ACTIVE_EXECUTION_STATUSES
            for run in runs
        )
        return PipelineExecutionStatusResponse(
            run_ids=run_ids,
            is_complete=is_complete,
            runs=runs,
        )

    def get_export_artifact_path(
        self, run_id: UUID, artifact_name: str, pipeline_code: str = ""
    ) -> Path:
        metadata_key = EXPORT_ARTIFACT_PATH_KEYS.get(artifact_name)
        if metadata_key is None:
            raise KeyError(f"Unsupported export artifact: {artifact_name}")

        obs_query = """
        select metadata
        from observability.pipeline_step_runs
        where run_id = %s
          and step_group = 'validated_export'
        order by sort_order desc, step_run_id desc
        limit 1
        """
        registry_query = """
        select
            baseline_file_path,
            reviewed_file_path,
            audit_file_path,
            manifest_file_path
        from control.export_bundle_registry
        where run_id = %s
        """
        obs_db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with obs_db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(obs_query, (run_id,))
            obs_row = cursor.fetchone()

        if obs_row is not None:
            metadata = obs_row["metadata"] or {}
            artifact_path = metadata.get(metadata_key)
        else:
            with self._control_db().connection() as connection, connection.cursor() as cursor:
                cursor.execute(registry_query, (run_id,))
                reg_row = cursor.fetchone()
            if reg_row is None:
                raise FileNotFoundError(f"No export bundle metadata exists for run {run_id}")
            artifact_path = reg_row[metadata_key]
        if not artifact_path:
            raise FileNotFoundError(f"Artifact {artifact_name} is not available for run {run_id}")

        path = Path(str(artifact_path))
        if not path.exists():
            raise FileNotFoundError(f"Artifact path does not exist: {path}")
        return path

    @staticmethod
    def _export_root(pipeline_code: str = "") -> Path:
        settings = get_dagster_settings()
        if pipeline_code:
            return settings.export_root_for_workflow(pipeline_code)
        if settings.export_root_dir:
            return settings.resolved_export_root_dir
        from dagflow_dagster.workflow_config import all_pipeline_codes

        codes = all_pipeline_codes()
        if codes:
            return settings.export_root_for_workflow(codes[0])
        return settings.resolved_export_root_dir

    @staticmethod
    def _all_export_roots() -> list[Path]:
        from dagflow_dagster.workflow_config import all_pipeline_codes

        settings = get_dagster_settings()
        roots: list[Path] = []
        for pc in all_pipeline_codes():
            root = settings.export_root_for_workflow(pc)
            if root not in roots:
                roots.append(root)
        if not roots and settings.export_root_dir:
            roots.append(settings.resolved_export_root_dir)
        return roots

    def list_audit_dates(self, pipeline_code: str = "") -> list[dict[str, Any]]:
        if pipeline_code:
            export_roots = [self._export_root(pipeline_code)]
        else:
            export_roots = self._all_export_roots()
        results: list[dict[str, Any]] = []
        for export_root in export_roots:
            if not export_root.exists():
                continue
            for prefix_dir in sorted(export_root.iterdir()):
                if not prefix_dir.is_dir():
                    continue
                for date_dir in sorted(prefix_dir.iterdir(), reverse=True):
                    if not date_dir.is_dir():
                        continue
                    bundle_count = 0
                    for run_dir in date_dir.iterdir():
                        if run_dir.is_dir() and (run_dir / "manifest.json").exists():
                            bundle_count += 1
                    if bundle_count > 0:
                        results.append(
                            {
                                "business_date": date_dir.name,
                                "storage_prefix": prefix_dir.name,
                                "bundle_count": bundle_count,
                            }
                        )
        return results

    def list_audit_bundles_for_date(
        self, business_date: str, pipeline_code: str = ""
    ) -> list[dict[str, Any]]:
        if pipeline_code:
            export_roots = [self._export_root(pipeline_code)]
        else:
            export_roots = self._all_export_roots()
        results: list[dict[str, Any]] = []
        all_prefix_dirs: list[Path] = []
        for export_root in export_roots:
            if not export_root.exists():
                continue
            all_prefix_dirs.extend(sorted(export_root.iterdir()))
        for prefix_dir in all_prefix_dirs:
            if not prefix_dir.is_dir():
                continue
            date_dir = prefix_dir / business_date
            if not date_dir.is_dir():
                continue
            for run_dir in sorted(date_dir.iterdir(), reverse=True):
                if not run_dir.is_dir():
                    continue
                manifest_path = run_dir / "manifest.json"
                if not manifest_path.exists():
                    continue
                manifest = json.loads(manifest_path.read_text())
                artifacts = manifest.get("artifacts") or {}
                files = []
                for f in sorted(run_dir.iterdir()):
                    if f.is_file():
                        stat = f.stat()
                        files.append(
                            {
                                "name": f.name,
                                "size_bytes": stat.st_size,
                                "modified_at": datetime.fromtimestamp(
                                    stat.st_mtime, tz=UTC
                                ).isoformat(timespec="seconds"),
                            }
                        )
                results.append(
                    {
                        "run_id": run_dir.name,
                        "business_date": business_date,
                        "storage_prefix": prefix_dir.name,
                        "pipeline_code": manifest.get("pipeline_code", ""),
                        "generated_at": manifest.get("generated_at"),
                        "artifact_names": list(artifacts.keys()),
                        "row_counts": manifest.get("row_counts") or {},
                        "bundle_path": str(run_dir.relative_to(Path("/workspace")))
                        if str(run_dir).startswith("/workspace")
                        else str(run_dir),
                        "files": files,
                    }
                )
        return results

    def delete_export_files_for_date(self, business_date: str) -> dict[str, Any]:
        deleted_count = 0
        for export_root in self._all_export_roots():
            if not export_root.exists():
                continue
            for prefix_dir in sorted(export_root.iterdir()):
                if not prefix_dir.is_dir():
                    continue
                date_dir = prefix_dir / business_date
                if date_dir.is_dir():
                    deleted_count += sum(1 for _ in date_dir.rglob("*") if _.is_file())
                    shutil.rmtree(date_dir, ignore_errors=True)
        with self._control_db().connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT pipeline_code, last_run_id FROM control.pipeline_state "
                "WHERE last_business_date = %s",
                (business_date,),
            )
            affected_runs = {row["pipeline_code"]: row["last_run_id"] for row in cur.fetchall()}
            cur.execute(
                """
                UPDATE control.pipeline_state
                SET approval_state = 'pending_review',
                    updated_at = timezone('utc', now())
                WHERE last_business_date = %s AND approval_state IN ('exported', 'approved')
                """,
                (business_date,),
            )
            conn.commit()

        affected_run_ids = [rid for rid in affected_runs.values() if rid is not None]
        affected_pipeline_codes = list(affected_runs)

        for pc in affected_pipeline_codes or all_pipeline_codes():
            wf_db = self._workflow_db(pc)
            with wf_db.connection() as conn, conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE workflow.dataset_review_state
                    SET review_state = 'pending_review', last_action = 'export_deleted',
                        review_completed_at = NULL
                    WHERE business_date = %s AND review_state = 'exported'
                    """,
                    (business_date,),
                )
                cur.execute(
                    """
                    UPDATE observability.pipeline_runs
                    SET status = 'pending_review', ended_at = NULL
                    WHERE business_date = %s AND status = 'exported'
                    """,
                    (business_date,),
                )
                if affected_run_ids:
                    cur.execute(
                        """
                        DELETE FROM observability.pipeline_step_runs
                        WHERE run_id = ANY(%s) AND step_group = 'validated_export'
                        """,
                        (affected_run_ids,),
                    )
                for dc in dataset_codes_for_pipeline(pc):
                    for export_table in export_tables_for_dataset(dc):
                        if affected_run_ids:
                            cur.execute(
                                f"DELETE FROM {export_table} WHERE run_id = ANY(%s)",
                                (affected_run_ids,),
                            )
                if affected_run_ids:
                    cur.execute(
                        """
                        UPDATE audit.change_log
                        SET status = NULL
                        WHERE run_id = ANY(%s) AND status IS NOT NULL
                        """,
                        (affected_run_ids,),
                    )
                for dc in dataset_codes_for_pipeline(pc):
                    rtbl = review_table_for_dataset(dc)
                    if affected_run_ids:
                        cur.execute(
                            f"""
                            UPDATE {rtbl}
                            SET approval_state = 'in_review'
                            WHERE approval_state IN ('approved', 'exported')
                              AND run_id = ANY(%s)
                            """,
                            (affected_run_ids,),
                        )
                conn.commit()
        try:
            from dagster import DagsterInstance

            with DagsterInstance.get() as instance:
                export_suffixes = ("_export", "__csv_export")
                export_keys = [
                    k
                    for k in instance.all_asset_keys()
                    if any(k.to_user_string().endswith(s) for s in export_suffixes)
                ]
                if export_keys:
                    instance.wipe_assets(export_keys)
        except Exception as exc:
            import logging

            logging.getLogger("dagflow.repository").warning(
                "Dagster export asset wipe failed: %s",
                exc,
            )
        return {"business_date": business_date, "deleted_files": deleted_count}

    def _get_audit_manifest_with_dir(self, run_id: str) -> tuple[dict[str, Any], Path]:
        for export_root in self._all_export_roots():
            if not export_root.exists():
                continue
            for manifest_path in export_root.rglob(f"{run_id}/manifest.json"):
                manifest = json.loads(manifest_path.read_text())
                if manifest:
                    return manifest, manifest_path.parent
        raise FileNotFoundError(f"No manifest found for run {run_id}")

    def _correction_exists_filter(self) -> str:
        return (
            "EXISTS (SELECT 1 FROM audit.review_data_issues rdi"
            " WHERE rdi.run_id = cl.run_id"
            " AND rdi.review_row_id::text = cl.row_pk"
            " AND cl.column_name = ANY(rdi.corrected_columns)"
            " AND rdi.issue_status = 'corrected')"
        )

    def _build_created_fields_query(
        self, run_id: str, dataset_code: str | None, ds_cl_filter: str
    ) -> tuple[str, list]:
        from dagflow_api.config import get_settings

        served = get_settings().served_workflow_codes()
        parts: list[str] = []
        params: list = []
        for ds_code, ds_cfg in _dataset_index().items():
            if served and ds_cfg.get("pipeline_code") not in served:
                continue
            review_table = ds_cfg.get("review_table")
            label_col = ds_cfg.get("label_column")
            if not review_table:
                continue
            schema_name, table_name = review_table.split(".", 1)
            field_cols = self._get_created_row_columns(
                schema_name, table_name, label_col, pipeline_code=resolve_pipeline_code(ds_code)
            )
            if not field_cols:
                continue
            values_rows = ", ".join(f"('{col}'::text, r.\"{col}\"::text)" for col in field_cols)
            parts.append(f"""
            SELECT
                cl.row_pk as review_row_id,
                f.col_name as column_name,
                'row_created'::text as issue_code,
                'created'::text as issue_status,
                coalesce(
                    (SELECT e.old_value FROM audit.change_log e
                     WHERE e.run_id = cl.run_id AND e.row_pk = cl.row_pk
                       AND e.column_name = f.col_name
                     ORDER BY e.changed_at ASC LIMIT 1),
                    f.col_value
                ) as column_value,
                CASE WHEN EXISTS (
                    SELECT 1 FROM audit.change_log e
                    WHERE e.run_id = cl.run_id AND e.row_pk = cl.row_pk
                      AND e.column_name = f.col_name
                ) THEN 'invalid' ELSE 'valid' END as status,
                cl.changed_by, cl.changed_at::text,
                cl.review_table, cl.business_date::text,
                cl.pipeline_code, cl.dataset_code, cl.run_id::text,
                cl.change_reason
            FROM audit.change_log cl
            JOIN "{schema_name}"."{table_name}" r
              ON r.review_row_id = cl.row_pk::bigint
            CROSS JOIN LATERAL (VALUES {values_rows}) AS f(col_name, col_value)
            WHERE cl.run_id = %s::uuid
              AND cl.column_name = '__row_created__'
              AND cl.review_table = '{review_table}'
              {ds_cl_filter}
            """)
            params.append(run_id)
            if dataset_code:
                params.append(dataset_code)
        return " UNION ALL ".join(parts) if parts else "", params

    @staticmethod
    def _build_row_created_at_case() -> str:
        from dagflow_api.config import get_settings

        served = get_settings().served_workflow_codes()
        branches = []
        for ds_cfg in _dataset_index().values():
            if served and ds_cfg.get("pipeline_code") not in served:
                continue
            review_table = ds_cfg.get("review_table")
            if not review_table:
                continue
            schema, table = review_table.split(".", 1)
            branches.append(
                f"WHEN '{review_table}' THEN"
                f' (SELECT r.created_at FROM "{schema}"."{table}" r'
                f" WHERE r.review_row_id = cl.row_pk::bigint)"
            )
        if not branches:
            return "cl.changed_at"
        return "CASE cl.review_table " + " ".join(branches) + " ELSE cl.changed_at END"

    def _get_created_row_columns(
        self, schema_name: str, table_name: str, label_col: str | None, pipeline_code: str = ""
    ) -> list[str]:
        query = """
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
          AND (column_name LIKE '%%_raw' OR column_name = %s)
        ORDER BY ordinal_position
        """
        db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (schema_name, table_name, label_col or ""))
            return [r["column_name"] for r in cursor.fetchall()]

    def get_review_actions_page(
        self,
        run_id: str,
        pipeline_code: str,
        status_filter: str = "all",
        limit: int = 500,
        offset: int = 0,
        dataset_code: str | None = None,
    ) -> dict[str, Any]:
        include_pending_issues = True
        include_edits = True
        include_originals = True
        include_sentinels = True
        extra_cl_filter = ""
        corrections_only = False

        if status_filter == "issues":
            include_sentinels = False
            corrections_only = True
        elif status_filter == "corrected":
            include_pending_issues = False
            include_sentinels = False
            corrections_only = True
        elif status_filter == "superseded":
            include_pending_issues = False
            include_sentinels = False
            extra_cl_filter = f"AND NOT {self._correction_exists_filter()}"
        elif status_filter == "created":
            include_pending_issues = False
            include_originals = False
            extra_cl_filter = (
                "AND EXISTS (SELECT 1 FROM audit.change_log cr WHERE cr.run_id = cl.run_id "
                "AND cr.row_pk = cl.row_pk AND cr.column_name = '__row_created__')"
            )
        elif status_filter == "deleted":
            include_pending_issues = False
            include_edits = False
            include_originals = False
            include_sentinels = True
            extra_cl_filter = "AND column_name = '__row_deleted__'"
        elif status_filter == "valid":
            include_pending_issues = False
            include_originals = False
            include_sentinels = False
            extra_cl_filter = "AND status = 'valid'"
        elif status_filter == "invalid":
            include_pending_issues = False
            include_originals = False
            include_sentinels = False
            extra_cl_filter = "AND status = 'invalid'"

        corr_filter = f"AND {self._correction_exists_filter()}" if corrections_only else ""
        ds_cl_filter = "AND cl.dataset_code = %s" if dataset_code else ""
        ds_rdi_filter = "AND rdi.dataset_code = %s" if dataset_code else ""

        parts: list[str] = []
        params: list[Any] = []

        if include_pending_issues:
            parts.append(f"""
            SELECT
                rdi.review_row_id::text,
                coalesce(rdi.offending_columns[1], rdi.corrected_columns[1]) as column_name,
                rdi.issue_code, rdi.issue_status,
                rdi.row_snapshot ->> coalesce(
                    rdi.offending_columns[1], rdi.corrected_columns[1], ''
                ) as column_value,
                NULL::text as status,
                rdi.created_by as changed_by, rdi.created_at::text as changed_at,
                rdi.review_table, rdi.business_date::text,
                rdi.pipeline_code, rdi.dataset_code, rdi.run_id::text,
                NULL::text as change_reason
            FROM audit.review_data_issues rdi
            WHERE rdi.run_id = %s::uuid AND rdi.issue_status = 'pending_correction' {ds_rdi_filter}
            """)
            params.append(run_id)
            if dataset_code:
                params.append(dataset_code)

        if include_originals:
            row_created_at = self._build_row_created_at_case()
            parts.append(f"""
            SELECT review_row_id, column_name,
                   issue_code, issue_status, column_value, status,
                   changed_by, changed_at,
                   review_table, business_date, pipeline_code, dataset_code, run_id,
                   change_reason
            FROM (
                SELECT DISTINCT ON (cl.review_table, cl.row_pk, cl.column_name)
                    cl.row_pk as review_row_id,
                    cl.column_name,
                    'original'::text as issue_code,
                    'original'::text as issue_status,
                    cl.old_value as column_value,
                    NULL::text as status,
                    'system'::text as changed_by,
                    ({row_created_at})::text as changed_at,
                    cl.review_table, cl.business_date::text,
                    cl.pipeline_code, cl.dataset_code, cl.run_id::text,
                    NULL::text as change_reason
                FROM audit.change_log cl
                WHERE cl.run_id = %s::uuid AND left(cl.column_name, 2) <> '__'
                  AND NOT EXISTS (
                      SELECT 1 FROM audit.change_log cr
                      WHERE cr.run_id = cl.run_id AND cr.row_pk = cl.row_pk
                        AND cr.column_name = '__row_created__'
                  )
                  {extra_cl_filter} {corr_filter} {ds_cl_filter}
                ORDER BY cl.review_table, cl.row_pk, cl.column_name, cl.changed_at ASC
            ) _originals
            """)
            params.append(run_id)
            if dataset_code:
                params.append(dataset_code)

        if include_edits:
            corr_check = self._correction_exists_filter()
            created_check = (
                "EXISTS (SELECT 1 FROM audit.change_log cr"
                " WHERE cr.run_id = cl.run_id AND cr.row_pk = cl.row_pk"
                " AND cr.column_name = '__row_created__')"
            )
            parts.append(f"""
            SELECT
                cl.row_pk as review_row_id,
                cl.column_name,
                CASE
                    WHEN {created_check} THEN 'row_created'
                    WHEN {corr_check} THEN 'correction'
                    ELSE 'manual_edit'
                END as issue_code,
                CASE
                    WHEN {created_check} THEN 'created'
                    WHEN {corr_check} THEN 'corrected'
                    ELSE 'superseded'
                END as issue_status,
                cl.new_value as column_value,
                cl.status,
                cl.changed_by, cl.changed_at::text,
                cl.review_table, cl.business_date::text,
                cl.pipeline_code, cl.dataset_code, cl.run_id::text,
                cl.change_reason
            FROM audit.change_log cl
            WHERE cl.run_id = %s::uuid AND left(cl.column_name, 2) <> '__'
              {extra_cl_filter} {corr_filter} {ds_cl_filter}
            """)
            params.append(run_id)
            if dataset_code:
                params.append(dataset_code)

        if include_sentinels:
            if status_filter == "created":
                created_q, created_p = self._build_created_fields_query(
                    run_id, dataset_code, ds_cl_filter
                )
                if created_q:
                    parts.append(created_q)
                    params.extend(created_p)
            else:
                sentinel_filter = extra_cl_filter if status_filter == "deleted" else ""
                parts.append(f"""
                SELECT
                    cl.row_pk as review_row_id,
                    NULL as column_name,
                    CASE cl.column_name
                        WHEN '__row_created__' THEN 'row_created'
                        WHEN '__row_deleted__' THEN 'row_deleted'
                        WHEN '__row_restored__' THEN 'row_restored'
                    END as issue_code,
                    CASE cl.column_name
                        WHEN '__row_created__' THEN 'created'
                        WHEN '__row_deleted__' THEN 'deleted'
                        WHEN '__row_restored__' THEN 'restored'
                    END as issue_status,
                    coalesce(cl.new_value, cl.old_value) as column_value,
                    cl.status,
                    cl.changed_by, cl.changed_at::text,
                    cl.review_table, cl.business_date::text,
                    cl.pipeline_code, cl.dataset_code, cl.run_id::text,
                    cl.change_reason
                FROM audit.change_log cl
                WHERE cl.run_id = %s::uuid AND left(cl.column_name, 2) = '__'
                  {sentinel_filter} {ds_cl_filter}
                """)
                params.append(run_id)
                if dataset_code:
                    params.append(dataset_code)

        if not parts:
            return {
                "run_id": run_id,
                "artifact_key": f"review_actions_{status_filter}",
                "columns": [],
                "rows": [],
                "total_row_count": 0,
                "offset": offset,
                "limit": limit,
            }

        base_query = (
            f"SELECT * FROM ({' UNION ALL '.join(parts)}) unified "
            "ORDER BY review_row_id ASC, changed_at ASC"
        )

        count_query = f"SELECT count(*) AS cnt FROM ({base_query}) _c"
        data_query = f"{base_query} LIMIT %s OFFSET %s"
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(count_query, params)
            total = cursor.fetchone()["cnt"]
            cursor.execute(data_query, params + [limit, offset])
            rows_raw = cursor.fetchall()

        columns = [
            "review_row_id",
            "column_name",
            "issue_code",
            "issue_status",
            "column_value",
            "status",
            "changed_by",
            "changed_at",
            "review_table",
            "business_date",
            "pipeline_code",
            "dataset_code",
            "run_id",
            "change_reason",
        ]

        def _fmt(v: Any) -> str | None:
            if v is None:
                return None
            s = str(v)
            if "." in s:
                try:
                    return s.rstrip("0").rstrip(".")
                except Exception:
                    pass
            return s

        rows = [[_fmt(r[c]) for c in columns] for r in rows_raw]

        return {
            "run_id": run_id,
            "artifact_key": f"review_actions_{status_filter}",
            "columns": columns,
            "rows": rows,
            "total_row_count": total,
            "offset": offset,
            "limit": limit,
        }

    def get_pipeline_metrics(self, run_id: str, pipeline_code: str) -> list[dict[str, Any]]:
        query = """
        SELECT asset_group, asset_name, metric_name, metric_value,
               row_count, measured_at, metadata
        FROM observability.pipeline_asset_metrics
        WHERE run_id = %s::uuid
        ORDER BY measured_at
        """
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (run_id,))
            rows = cursor.fetchall()
        return [
            {
                "asset_group": r["asset_group"],
                "asset_name": r["asset_name"],
                "metric_name": r["metric_name"],
                "metric_value": float(r["metric_value"]) if r["metric_value"] is not None else None,
                "row_count": r["row_count"],
                "measured_at": r["measured_at"].isoformat() if r["measured_at"] else None,
                "metadata": r["metadata"] or {},
            }
            for r in rows
        ]

    def get_pipeline_steps(self, run_id: str, pipeline_code: str) -> list[dict[str, Any]]:
        query = """
        SELECT step_key, step_label, step_group, sort_order,
               status, started_at, ended_at, metadata
        FROM observability.pipeline_step_runs
        WHERE run_id = %s::uuid
        ORDER BY sort_order, started_at
        """
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (run_id,))
            rows = cursor.fetchall()
        max_review_order = (
            max((r["sort_order"] or 0) for r in rows if r["step_group"] == "review")
            if any(r["step_group"] == "review" for r in rows)
            else -1
        )
        export_started_at = None
        for r in rows:
            if (r["sort_order"] or 0) > max_review_order and r["started_at"]:
                if export_started_at is None or r["started_at"] < export_started_at:
                    export_started_at = r["started_at"]

        results: list[dict[str, Any]] = []
        for r in rows:
            meta = r["metadata"] or {}
            row_count = None
            if isinstance(meta.get("row_counts"), dict):
                row_count = sum(meta["row_counts"].values())
            elif meta.get("row_count") is not None:
                row_count = int(meta["row_count"])
            elif meta.get("review_row_count") is not None:
                row_count = int(meta["review_row_count"])
            elif meta.get("export_row_count") is not None:
                row_count = int(meta["export_row_count"])
            duration = None
            if r["step_group"] == "review" and r["ended_at"] and export_started_at:
                duration = round((export_started_at - r["ended_at"]).total_seconds(), 2)
            elif r["started_at"] and r["ended_at"]:
                duration = round((r["ended_at"] - r["started_at"]).total_seconds(), 2)
            results.append(
                {
                    "step_key": r["step_key"],
                    "step_label": r["step_label"],
                    "step_group": r["step_group"],
                    "sort_order": r["sort_order"],
                    "status": r["status"],
                    "started_at": r["started_at"].isoformat() if r["started_at"] else None,
                    "ended_at": r["ended_at"].isoformat() if r["ended_at"] else None,
                    "duration_seconds": duration,
                    "row_count": row_count,
                    "metadata": meta,
                }
            )
        return results

    def assemble_run_context(self, run_id: str, pipeline_code: str = "") -> dict[str, Any]:
        run_query = """
        SELECT pipeline_code, dataset_code, business_date, status,
               started_at, ended_at, metadata
        FROM observability.pipeline_runs WHERE run_id = %s::uuid
        """
        steps_query = """
        SELECT step_key, step_label, step_group, sort_order,
               status, started_at, ended_at, metadata
        FROM observability.pipeline_step_runs
        WHERE run_id = %s::uuid ORDER BY sort_order
        """
        issues_query = """
        SELECT issue_code, issue_status, count(*) as count,
               min(issue_message) as message
        FROM audit.review_data_issues
        WHERE run_id = %s::uuid
        GROUP BY issue_code, issue_status ORDER BY issue_code, issue_status
        """
        metrics_query = """
        SELECT asset_group, asset_name, metric_name, row_count
        FROM observability.pipeline_asset_metrics
        WHERE run_id = %s::uuid ORDER BY measured_at
        """
        _pc = pipeline_code
        if not _pc:
            for _wf_code in all_pipeline_codes():
                try:
                    with (
                        self._workflow_db(_wf_code).connection() as _pre_conn,
                        _pre_conn.cursor() as _pre_cur,
                    ):
                        _pre_cur.execute(run_query, (run_id,))
                        _pre_row = _pre_cur.fetchone()
                        if _pre_row:
                            _pc = _pre_row["pipeline_code"] or _wf_code
                            break
                except Exception:
                    continue
        db = self._workflow_db(_pc) if _pc else self.database
        with db.connection() as conn, conn.cursor() as cur:
            cur.execute(run_query, (run_id,))
            run_row = cur.fetchone()
            pipeline_code = run_row["pipeline_code"] if run_row else None

            join_clauses = []
            coalesce_entity: list[str] = []
            coalesce_detail: list[str] = []
            if pipeline_code:
                for idx, ds in enumerate(datasets_for_pipeline(pipeline_code)):
                    tbl = review_table_for_dataset(ds["dataset_code"])
                    alias = f"d{idx}"
                    join_clauses.append(
                        f"LEFT JOIN {tbl} {alias}"
                        f" ON i.review_row_id = {alias}.review_row_id"
                        f" AND i.review_table = '{tbl}'"
                    )
                    coalesce_entity.append(f"{alias}.{ds.get('display_column', 'review_row_id')}")
                    coalesce_detail.append(f"{alias}.{ds.get('label_column', 'review_row_id')}")
            entity_expr = (
                "coalesce(" + ", ".join(coalesce_entity) + ")"
                if coalesce_entity
                else "i.review_row_id::text"
            )
            detail_expr = (
                "coalesce(" + ", ".join(coalesce_detail) + ", '')" if coalesce_detail else "''"
            )
            joins_sql = "\n        ".join(join_clauses)
            issue_entities_query = f"""
            SELECT i.issue_code, i.issue_status, i.review_table,
                   {entity_expr} as entity_name,
                   {detail_expr} as entity_detail,
                   i.issue_message
            FROM audit.review_data_issues i
            {joins_sql}
            WHERE i.run_id = %s::uuid
            ORDER BY i.issue_code, {entity_expr}
            """

            cur.execute(steps_query, (run_id,))
            step_rows = [dict(r) for r in cur.fetchall()]
            cur.execute(issues_query, (run_id,))
            issue_rows = [dict(r) for r in cur.fetchall()]
            cur.execute(issue_entities_query, (run_id,))
            issue_entity_rows = [dict(r) for r in cur.fetchall()]
            cur.execute(metrics_query, (run_id,))
            metric_rows = [dict(r) for r in cur.fetchall()]

            dataset_rows: dict[str, list[dict]] = {}
            if pipeline_code:
                for ds in datasets_for_pipeline(pipeline_code):
                    tbl = review_table_for_dataset(ds["dataset_code"])
                    ctx_cols = ds.get("context_columns", [])
                    if ctx_cols:
                        col_list = ", ".join(ctx_cols)
                        try:
                            cur.execute(
                                f"SELECT {col_list} FROM {tbl} WHERE run_id = %s::uuid "
                                f"ORDER BY {ds.get('display_column', 'review_row_id')}",
                                (run_id,),
                            )
                            dataset_rows[ds["dataset_code"]] = [dict(r) for r in cur.fetchall()]
                        except Exception:
                            dataset_rows[ds["dataset_code"]] = []

        run_data = None
        if run_row:
            run_data = {
                "pipeline_code": run_row["pipeline_code"],
                "business_date": str(run_row["business_date"])
                if run_row["business_date"]
                else None,
                "status": run_row["status"],
                "started_at": run_row["started_at"].isoformat() if run_row["started_at"] else None,
                "ended_at": run_row["ended_at"].isoformat() if run_row["ended_at"] else None,
            }

        steps = []
        for r in step_rows:
            meta = r.get("metadata") or {}
            rc = None
            if isinstance(meta.get("row_counts"), dict):
                rc = sum(meta["row_counts"].values())
            elif meta.get("row_count") is not None:
                rc = int(meta["row_count"])
            elif meta.get("review_row_count") is not None:
                rc = int(meta["review_row_count"])
            dur = None
            if r["started_at"] and r["ended_at"]:
                dur = round((r["ended_at"] - r["started_at"]).total_seconds(), 2)
            steps.append(
                {
                    "step_key": r["step_key"],
                    "step_label": r["step_label"],
                    "step_group": r["step_group"],
                    "status": r["status"],
                    "duration_seconds": dur,
                    "row_count": rc,
                    "metadata": meta,
                }
            )

        lineage = self.get_run_lineage_summary(run_id)

        context: dict[str, Any] = {
            "run": run_data,
            "pipeline_code": pipeline_code,
            "steps": steps,
            "issues": issue_rows,
            "issue_entities": issue_entity_rows,
            "metrics": metric_rows,
            "lineage": lineage,
            "dataset_rows": dataset_rows,
        }
        return context

    def get_active_capture_date(self, pipeline_code: str) -> date | None:
        query = """
        SELECT active_capture_date
        FROM control.pipeline_state
        WHERE pipeline_code = %s
        """
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (pipeline_code,))
            row = cursor.fetchone()
        if row is None:
            return None
        return row["active_capture_date"]

    def set_active_capture_date(self, pipeline_code: str, business_date: date | None) -> None:
        query = """
        UPDATE control.pipeline_state
        SET active_capture_date = %s,
            updated_at = timezone('utc', now())
        WHERE pipeline_code = %s
        """
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (business_date, pipeline_code))
            connection.commit()

    def get_workflow_events(self, run_id: str, pipeline_code: str) -> list[dict[str, Any]]:
        query = """
        SELECT pipeline_code, dataset_code, run_id, business_date,
               action_name, action_status, actor, notes,
               event_payload, created_at, is_wipe_protected
        FROM audit.workflow_events
        WHERE run_id = %s::uuid
           OR (run_id IS NULL AND business_date = (
               SELECT business_date FROM audit.workflow_events
               WHERE run_id = %s::uuid LIMIT 1
           ))
        ORDER BY created_at
        """
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (run_id, run_id))
            rows = cursor.fetchall()
        return [
            {
                "pipeline_code": r["pipeline_code"],
                "dataset_code": r["dataset_code"],
                "run_id": str(r["run_id"]) if r["run_id"] else None,
                "business_date": str(r["business_date"]) if r["business_date"] else None,
                "action_name": r["action_name"],
                "action_status": r["action_status"],
                "actor": r["actor"],
                "notes": r["notes"],
                "event_payload": r["event_payload"] or {},
                "created_at": r["created_at"].isoformat() if r["created_at"] else None,
                "is_wipe_protected": r["is_wipe_protected"],
            }
            for r in rows
        ]

    def get_row_action_counts(
        self, run_id: str, dataset_code: str | None = None, pipeline_code: str = ""
    ) -> dict[str, int]:
        ds_filter = "AND dataset_code = %s" if dataset_code else ""
        query = f"""
        SELECT
            count(distinct review_row_id) filter (where issue_status = 'corrected') as corrected,
            count(distinct review_row_id)
              filter (where issue_status = 'pending_correction') as pending
        FROM audit.review_data_issues
        WHERE run_id = %s::uuid {ds_filter}
        """
        cl_query = f"""
        SELECT
            count(distinct row_pk) filter (where column_name = '__row_created__') as created,
            count(distinct row_pk) filter (where column_name = '__row_deleted__') as deleted,
            count(distinct row_pk) filter (where column_name = '__row_restored__') as restored,
            count(distinct row_pk) filter (
                where left(column_name, 2) <> '__'
                  and not exists (
                      select 1
                      from audit.change_log cr
                      where cr.run_id = audit.change_log.run_id
                        and cr.row_pk = audit.change_log.row_pk
                        and cr.column_name = '__row_created__'
                  )
                  and not exists (
                      select 1
                      from audit.review_data_issues rdi
                      where rdi.run_id = audit.change_log.run_id
                        and rdi.review_row_id::text = audit.change_log.row_pk
                        and audit.change_log.column_name = any(rdi.corrected_columns)
                        and rdi.issue_status = 'corrected'
                  )
            ) as superseded,
            count(*) filter (where status = 'valid') as valid,
            count(*) filter (where status = 'invalid') as invalid
        FROM audit.change_log
        WHERE run_id = %s::uuid {ds_filter}
        """
        issue_params: tuple = (run_id, dataset_code) if dataset_code else (run_id,)
        cl_params: tuple = (run_id, dataset_code) if dataset_code else (run_id,)
        _pc = pipeline_code or (resolve_pipeline_code(dataset_code) if dataset_code else "")
        db = self._workflow_db(_pc) if _pc else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, issue_params)
            issue_row = cursor.fetchone()
            cursor.execute(cl_query, cl_params)
            cl_row = cursor.fetchone()
        return {
            "pending": issue_row["pending"] if issue_row else 0,
            "corrected": issue_row["corrected"] if issue_row else 0,
            "superseded": cl_row["superseded"] if cl_row else 0,
            "created": cl_row["created"] if cl_row else 0,
            "deleted": cl_row["deleted"] if cl_row else 0,
            "restored": cl_row["restored"] if cl_row else 0,
            "valid": cl_row["valid"] if cl_row else 0,
            "invalid": cl_row["invalid"] if cl_row else 0,
        }

    def get_review_change_report(
        self,
        run_id: str,
        status_filter: str = "all",
        limit: int = 10,
        offset: int = 0,
        dataset_code: str | None = None,
        pipeline_code: str = "",
    ) -> dict[str, Any]:
        ds_issue_filter = "AND rdi.dataset_code = %s" if dataset_code else ""
        ds_change_filter = "AND cl.dataset_code = %s" if dataset_code else ""
        status_clause = ""
        if status_filter == "corrected":
            status_clause = "AND has_corrected"
        elif status_filter == "superseded":
            status_clause = "AND has_superseded"
        elif status_filter == "created":
            status_clause = "AND has_created"
        elif status_filter == "deleted":
            status_clause = "AND has_deleted"
        elif status_filter == "restored":
            status_clause = "AND has_restored"

        audit_joins = []
        audit_label_primary: list[str] = []
        audit_label_secondary: list[str] = []
        audit_hash_parts: list[str] = []
        audit_approval_parts: list[str] = []
        _pc_for_report = (
            pipeline_code
            or (resolve_pipeline_code(dataset_code) if dataset_code else "")
            or all_pipeline_codes()[0]
        )
        for idx, ds in enumerate(datasets_for_pipeline(_pc_for_report)):
            tbl = review_table_for_dataset(ds["dataset_code"])
            a = f"_r{idx}"
            audit_joins.append(
                f"LEFT JOIN {tbl} {a}"
                f"\n              ON b.review_table = '{tbl}'"
                f"\n             AND {a}.run_id = b.run_id"
                f"\n             AND {a}.review_row_id = b.review_row_id"
            )
            audit_label_primary.append(f"{a}.{ds.get('display_column', 'review_row_id')}")
            audit_label_secondary.append(f"{a}.{ds.get('label_column', 'review_row_id')}")
            audit_hash_parts.append(f"{a}.current_row_hash")
            audit_approval_parts.append(f"{a}.approval_state")
        audit_joins_sql = "\n            ".join(audit_joins)
        label_primary_expr = (
            "coalesce(" + ", ".join(audit_label_primary + ["b.review_row_id::text"]) + ")"
            if audit_label_primary
            else "b.review_row_id::text"
        )
        label_secondary_expr = (
            "coalesce(" + ", ".join(audit_label_secondary + ["''"]) + ")"
            if audit_label_secondary
            else "''"
        )
        hash_expr = "coalesce(" + ", ".join(audit_hash_parts) + ")" if audit_hash_parts else "NULL"
        origin_hash_expr = hash_expr.replace("current_row_hash", "origin_mart_row_hash")
        approval_expr = (
            "coalesce(" + ", ".join(audit_approval_parts + ["'unknown'"]) + ")"
            if audit_approval_parts
            else "'unknown'"
        )

        query = f"""
        WITH corrected_cells AS (
            SELECT
                rdi.run_id,
                rdi.dataset_code,
                rdi.review_table,
                rdi.review_row_id::bigint as review_row_id,
                unnest(coalesce(rdi.corrected_columns, rdi.offending_columns)) as column_name,
                rdi.created_at,
                rdi.created_by
            FROM audit.review_data_issues rdi
            WHERE rdi.run_id = %s::uuid
              AND rdi.issue_status = 'corrected'
              {ds_issue_filter}
        ),
        corrected_rows AS (
            SELECT
                run_id,
                dataset_code,
                review_table,
                review_row_id,
                array_remove(array_agg(DISTINCT column_name), NULL) as corrected_columns,
                max(created_at) as corrected_at,
                (array_agg(created_by ORDER BY created_at DESC NULLS LAST))[1] as corrected_by
            FROM corrected_cells
            GROUP BY 1, 2, 3, 4
        ),
        change_rows AS (
            SELECT
                cl.run_id,
                cl.dataset_code,
                cl.review_table,
                cl.row_pk::bigint as review_row_id,
                bool_or(cl.column_name = '__row_created__') as has_created,
                bool_or(cl.column_name = '__row_deleted__') as has_deleted,
                bool_or(cl.column_name = '__row_restored__') as has_restored,
                bool_or(
                    left(cl.column_name, 2) <> '__' AND cc.column_name IS NULL
                ) as has_superseded,
                array_remove(
                    array_agg(
                        DISTINCT CASE
                            WHEN left(cl.column_name, 2) <> '__' AND cc.column_name IS NULL
                              THEN cl.column_name
                            ELSE NULL
                        END
                    ),
                    NULL
                ) as superseded_columns,
                max(cl.changed_at) as changed_at,
                (array_agg(cl.changed_by ORDER BY cl.changed_at DESC NULLS LAST))[1] as changed_by,
                (array_agg(cl.change_reason ORDER BY cl.changed_at DESC NULLS LAST))[1]
                    as change_reason,
                (array_agg(cl.changed_by ORDER BY cl.changed_at)
                    FILTER (WHERE cl.column_name = '__row_created__'))[1] as created_by,
                min(cl.changed_at) FILTER (WHERE cl.column_name = '__row_created__') as created_at,
                (array_agg(cl.changed_by ORDER BY cl.changed_at DESC)
                    FILTER (WHERE cl.column_name = '__row_deleted__'))[1] as deleted_by,
                max(cl.changed_at) FILTER (WHERE cl.column_name = '__row_deleted__') as deleted_at,
                (array_agg(cl.changed_by ORDER BY cl.changed_at DESC)
                    FILTER (WHERE cl.column_name = '__row_restored__'))[1] as restored_by,
                max(cl.changed_at) FILTER (WHERE cl.column_name = '__row_restored__') as restored_at
            FROM audit.change_log cl
            LEFT JOIN corrected_cells cc
              ON cc.run_id = cl.run_id
             AND cc.dataset_code = cl.dataset_code
             AND cc.review_table = cl.review_table
             AND cc.review_row_id = cl.row_pk::bigint
             AND cc.column_name = cl.column_name
            WHERE cl.run_id = %s::uuid
              {ds_change_filter}
            GROUP BY 1, 2, 3, 4
        ),
        base_rows AS (
            SELECT run_id, dataset_code, review_table, review_row_id FROM corrected_rows
            UNION
            SELECT run_id, dataset_code, review_table, review_row_id FROM change_rows
        ),
        enriched AS (
            SELECT
                b.dataset_code,
                b.review_table,
                b.review_row_id,
                coalesce(cr.corrected_columns, '{{}}'::text[]) as corrected_columns,
                CASE
                    WHEN coalesce(ch.has_created, false) THEN '{{}}'::text[]
                    ELSE coalesce(ch.superseded_columns, '{{}}'::text[])
                END as superseded_columns,
                (cr.review_row_id IS NOT NULL) as has_corrected,
                coalesce(ch.has_created, false) as has_created,
                CASE
                    WHEN coalesce(ch.has_created, false) THEN false
                    ELSE coalesce(ch.has_superseded, false)
                END as has_superseded,
                coalesce(ch.has_deleted, false) as has_deleted,
                coalesce(ch.has_restored, false) as has_restored,
                ch.created_by,
                ch.created_at,
                ch.deleted_by,
                ch.deleted_at,
                ch.restored_by,
                ch.restored_at,
                CASE
                    WHEN cr.corrected_at IS NOT NULL
                     AND (ch.changed_at IS NULL OR cr.corrected_at >= ch.changed_at)
                    THEN cr.corrected_at
                    ELSE ch.changed_at
                END as changed_at,
                CASE
                    WHEN cr.corrected_at IS NOT NULL
                     AND (ch.changed_at IS NULL OR cr.corrected_at >= ch.changed_at)
                    THEN cr.corrected_by
                    ELSE ch.changed_by
                END as changed_by,
                CASE
                    WHEN cr.corrected_at IS NOT NULL
                     AND (ch.changed_at IS NULL OR cr.corrected_at >= ch.changed_at) THEN NULL::text
                    ELSE ch.change_reason
                END as change_reason,
                {label_primary_expr} as label_primary,
                {label_secondary_expr} as label_secondary,
                {hash_expr} as current_row_hash,
                {origin_hash_expr} as origin_row_hash,
                {approval_expr} as approval_state
            FROM base_rows b
            LEFT JOIN corrected_rows cr
              ON cr.run_id = b.run_id
             AND cr.dataset_code = b.dataset_code
             AND cr.review_table = b.review_table
             AND cr.review_row_id = b.review_row_id
            LEFT JOIN change_rows ch
              ON ch.run_id = b.run_id
             AND ch.dataset_code = b.dataset_code
             AND ch.review_table = b.review_table
             AND ch.review_row_id = b.review_row_id
            {audit_joins_sql}
        ),
        filtered AS (
            SELECT
                *,
                count(*) OVER() as total_count
            FROM enriched
            WHERE (has_corrected OR has_superseded OR has_created OR has_deleted OR has_restored)
              {status_clause}
        )
        SELECT
            dataset_code,
            review_table,
            review_row_id,
            label_primary,
            label_secondary,
            corrected_columns,
            superseded_columns,
            has_corrected,
            has_superseded,
            has_created,
            has_deleted,
            has_restored,
            changed_at::text as changed_at,
            changed_by,
            change_reason,
            created_by,
            created_at::text as created_at,
            deleted_by,
            deleted_at::text as deleted_at,
            restored_by,
            restored_at::text as restored_at,
            current_row_hash,
            origin_row_hash,
            approval_state,
            total_count
        FROM filtered
        ORDER BY changed_at DESC NULLS LAST, review_row_id DESC
        LIMIT %s OFFSET %s
        """
        params: list[Any] = [run_id]
        if dataset_code:
            params.append(dataset_code)
        params.append(run_id)
        if dataset_code:
            params.append(dataset_code)
        params.extend([limit, offset])
        with (
            self._workflow_db(_pc_for_report).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, tuple(params))
            rows = [dict(r) for r in cursor.fetchall()]
        total = int(rows[0]["total_count"]) if rows else 0
        for row in rows:
            row.pop("total_count", None)
        return {
            "run_id": run_id,
            "status_filter": status_filter,
            "dataset_code": dataset_code,
            "offset": offset,
            "limit": limit,
            "total_row_count": total,
            "rows": rows,
        }

    def get_row_action_history(
        self,
        run_id: str,
        review_table: str,
        row_id: int,
        pipeline_code: str = "",
    ) -> list[dict[str, Any]]:
        row_created_at = self._build_row_created_at_case()
        corr_check = self._correction_exists_filter()
        row_pk = str(row_id)

        parts: list[str] = []
        params: list[Any] = []

        parts.append("""
            SELECT
                rdi.review_row_id::text as review_row_id,
                coalesce(rdi.offending_columns[1], rdi.corrected_columns[1]) as column_name,
                rdi.issue_code,
                rdi.issue_status as action,
                rdi.row_snapshot ->> coalesce(
                    rdi.offending_columns[1], rdi.corrected_columns[1]
                ) as column_value,
                NULL::text as old_value,
                NULL::text as status,
                rdi.created_by as changed_by,
                rdi.created_at::text as changed_at,
                NULL::text as change_reason
            FROM audit.review_data_issues rdi
            WHERE rdi.run_id = %s::uuid
              AND rdi.review_table = %s
              AND rdi.review_row_id::bigint = %s
              AND rdi.issue_status = 'pending_correction'
        """)
        params.extend([run_id, review_table, row_id])

        parts.append(f"""
            SELECT x.review_row_id, x.column_name, x.issue_code, x.action,
                   x.column_value, x.old_value, x.status, x.changed_by,
                   x.changed_at, x.change_reason
            FROM (
                SELECT DISTINCT ON (cl.column_name)
                    cl.row_pk as review_row_id,
                    cl.column_name,
                    'original'::text as issue_code,
                    'original'::text as action,
                    cl.old_value as column_value,
                    NULL::text as old_value,
                    NULL::text as status,
                    'system'::text as changed_by,
                    ({row_created_at})::text as changed_at,
                    NULL::text as change_reason
                FROM audit.change_log cl
                WHERE cl.run_id = %s::uuid
                  AND cl.review_table = %s
                  AND cl.row_pk = %s
                  AND left(cl.column_name, 2) <> '__'
                  AND NOT EXISTS (
                      SELECT 1 FROM audit.change_log cr
                      WHERE cr.run_id = cl.run_id AND cr.row_pk = cl.row_pk
                        AND cr.column_name = '__row_created__'
                  )
                ORDER BY cl.column_name, cl.changed_at ASC
            ) x
        """)
        params.extend([run_id, review_table, row_pk])

        parts.append(f"""
            SELECT
                cl.row_pk as review_row_id,
                cl.column_name,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM audit.change_log cr
                        WHERE cr.run_id = cl.run_id AND cr.row_pk = cl.row_pk
                          AND cr.column_name = '__row_created__'
                    ) THEN 'row_created'
                    WHEN {corr_check} THEN 'correction'
                    ELSE 'manual_edit'
                END as issue_code,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM audit.change_log cr
                        WHERE cr.run_id = cl.run_id AND cr.row_pk = cl.row_pk
                          AND cr.column_name = '__row_created__'
                    ) THEN 'created'
                    WHEN {corr_check} THEN 'corrected'
                    ELSE 'superseded'
                END as action,
                cl.new_value as column_value,
                cl.old_value,
                cl.status,
                cl.changed_by,
                cl.changed_at::text,
                cl.change_reason
            FROM audit.change_log cl
            WHERE cl.run_id = %s::uuid
              AND cl.review_table = %s
              AND cl.row_pk = %s
              AND left(cl.column_name, 2) <> '__'
        """)
        params.extend([run_id, review_table, row_pk])

        parts.append("""
            SELECT
                cl.row_pk as review_row_id,
                NULL as column_name,
                CASE cl.column_name
                    WHEN '__row_created__' THEN 'row_created'
                    WHEN '__row_deleted__' THEN 'row_deleted'
                    WHEN '__row_restored__' THEN 'row_restored'
                END as issue_code,
                CASE cl.column_name
                    WHEN '__row_created__' THEN 'created'
                    WHEN '__row_deleted__' THEN 'deleted'
                    WHEN '__row_restored__' THEN 'restored'
                END as action,
                coalesce(cl.new_value, cl.old_value) as column_value,
                cl.old_value,
                cl.status,
                cl.changed_by,
                cl.changed_at::text,
                cl.change_reason
            FROM audit.change_log cl
            WHERE cl.run_id = %s::uuid
              AND cl.review_table = %s
              AND cl.row_pk = %s
              AND left(cl.column_name, 2) = '__'
        """)
        params.extend([run_id, review_table, row_pk])

        query = f"SELECT * FROM ({' UNION ALL '.join(parts)}) unified ORDER BY changed_at ASC"
        _db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with _db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, tuple(params))
            rows = cursor.fetchall()
        return [
            {
                "action": r["action"],
                "issue_code": r["issue_code"],
                "column_name": r["column_name"],
                "column_value": r["column_value"],
                "old_value": r["old_value"],
                "status": r["status"],
                "changed_by": r["changed_by"],
                "changed_at": r["changed_at"],
                "change_reason": r["change_reason"],
            }
            for r in rows
        ]

    def get_audit_manifest(self, run_id: str) -> dict[str, Any]:
        manifest, _ = self._get_audit_manifest_with_dir(run_id)
        return manifest

    def _resolve_artifact_path(self, raw_path: str, manifest_dir: Path | None = None) -> Path:
        p = Path(raw_path)
        if p.is_absolute() and p.exists():
            return p
        if p.exists():
            return p
        if manifest_dir:
            local = manifest_dir / p.name
            if local.exists():
                return local
        raise FileNotFoundError(f"Artifact file not found: {raw_path}")

    def get_audit_artifact_page(
        self,
        run_id: str,
        artifact_key: str,
        limit: int = 500,
        offset: int = 0,
    ) -> dict[str, Any]:
        manifest, manifest_dir = self._get_audit_manifest_with_dir(run_id)
        artifacts = manifest.get("artifacts") or {}
        if artifact_key not in artifacts:
            raise KeyError(
                f"Artifact '{artifact_key}' not in manifest for run {run_id}. "
                f"Available: {list(artifacts.keys())}"
            )
        artifact_path = self._resolve_artifact_path(artifacts[artifact_key]["path"], manifest_dir)

        suffix = artifact_path.suffix.lower()
        if suffix == ".parquet":
            columns, rows, total = self._read_parquet_page(artifact_path, limit, offset)
        elif suffix == ".csv":
            columns, rows, total = self._read_csv_page(artifact_path, limit, offset)
        else:
            raise KeyError(f"Unsupported artifact format: {suffix}")

        return {
            "run_id": str(run_id),
            "artifact_key": artifact_key,
            "columns": columns,
            "rows": rows,
            "total_row_count": total,
            "offset": offset,
            "limit": limit,
        }

    @staticmethod
    def _read_parquet_page(
        path: Path, limit: int, offset: int
    ) -> tuple[list[str], list[list[Any]], int]:
        import pyarrow.parquet as pq

        table = pq.read_table(path)
        columns = table.schema.names
        total = table.num_rows
        sliced = table.slice(offset=offset, length=limit)
        rows = []
        for i in range(sliced.num_rows):
            rows.append([_to_json_safe(sliced.column(c)[i].as_py()) for c in range(len(columns))])
        return columns, rows, total

    @staticmethod
    def _read_csv_page(
        path: Path, limit: int, offset: int
    ) -> tuple[list[str], list[list[Any]], int]:
        import csv

        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if header is None:
                return [], [], 0
            all_rows = list(reader)
        total = len(all_rows)
        page = all_rows[offset : offset + limit]
        return header, page, total

    def get_calendar_days(self, calendar_code: str, year: int) -> list[dict[str, Any]]:
        query = """
        select cal_date, is_business_day, day_type, holiday_name
        from control.calendar_days
        where calendar_code = %s
          and extract(year from cal_date) = %s
        order by cal_date
        """
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (calendar_code, year))
            return [
                {
                    "date": str(row["cal_date"]),
                    "is_business_day": row["is_business_day"],
                    "day_type": row["day_type"],
                    "holiday_name": row["holiday_name"],
                }
                for row in cursor.fetchall()
            ]

    def get_all_calendar_days(self, calendar_code: str) -> list[dict[str, Any]]:
        query = """
        select cal_date, is_business_day, day_type, holiday_name
        from control.calendar_days
        where calendar_code = %s
        order by cal_date
        """
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (calendar_code,))
            return [
                {
                    "date": str(row["cal_date"]),
                    "is_business_day": row["is_business_day"],
                    "day_type": row["day_type"],
                    "holiday_name": row["holiday_name"],
                }
                for row in cursor.fetchall()
            ]

    def reset_legacy_runs(
        self, actor: str, notes: str | None, pipeline_code: str = ""
    ) -> dict[str, Any]:
        query = "select workflow.reset_demo_runs(%s, %s) as payload"
        db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (actor, notes))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def _get_pipeline_state(self, pipeline_code: str) -> dict[str, Any] | None:
        query = """
        select pipeline_code, dataset_code, approval_state, last_run_id, last_business_date
        from control.pipeline_state
        where pipeline_code = %s
        """
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (pipeline_code,))
            return cursor.fetchone()

    def _list_focus_securities(self, dataset_code: str) -> list[DatasetFocusSecurity]:
        parent_dataset = requires_approval_of(dataset_code)
        if parent_dataset is None:
            return []
        holdings_state = self._get_pipeline_state(resolve_pipeline_code(dataset_code))
        if not holdings_state or holdings_state["last_run_id"] is None:
            return []

        child_table = review_table_for_dataset(dataset_code)
        parent_table = review_table_for_dataset(parent_dataset)
        child_ds = get_dataset(dataset_code)
        parent_ds = get_dataset(parent_dataset)
        parent_fk = child_ds.get("parent_fk_column", "security_review_row_id")
        child_display = child_ds.get("display_column", "review_row_id")
        parent_label = parent_ds.get("label_column", "review_row_id")

        query = f"""
        select
            h.{parent_fk} as review_row_id,
            h.{child_display} as ticker,
            max(coalesce(s.{parent_label}, h.{child_display})) as issuer_name,
            count(*)::int as holder_count
        from {child_table} h
        left join {parent_table} s
            on s.review_row_id = h.{parent_fk}
        where h.run_id = %s
          and h.{parent_fk} is not null
        group by h.{parent_fk}, h.{child_display}
        order by count(*) desc, h.{child_display}
        """
        _pc = resolve_pipeline_code(dataset_code)
        with self._workflow_db(_pc).connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (holdings_state["last_run_id"],))
            rows = cursor.fetchall()
        return [
            DatasetFocusSecurity(
                review_row_id=int(row["review_row_id"]),
                ticker=str(row["ticker"]),
                issuer_name=str(row["issuer_name"]),
                holder_count=int(row["holder_count"]),
            )
            for row in rows
        ]

    def get_dataset_snapshot(self, dataset_code: str) -> DatasetSnapshot:
        focus_securities = self._list_focus_securities(dataset_code)
        default_focus_security_review_row_id = (
            focus_securities[0].review_row_id if focus_securities else None
        )

        _SNAPSHOT_HANDLERS: dict[str, str] = {
            "security_master": "_get_security_snapshot",
            "shareholder_holdings": "_get_holdings_snapshot",
        }
        handler_name = _SNAPSHOT_HANDLERS.get(dataset_code)
        if handler_name is None:
            raise ValueError(f"Unsupported dataset: {dataset_code}")
        return getattr(self, handler_name)(
            focus_securities=focus_securities,
            default_focus_security_review_row_id=default_focus_security_review_row_id,
        )

    def _get_security_snapshot(
        self,
        *,
        focus_securities: list[DatasetFocusSecurity],
        default_focus_security_review_row_id: int | None,
    ) -> DatasetSnapshot:
        state = self._get_pipeline_state(resolve_pipeline_code("security_master"))
        if not state or state["last_run_id"] is None:
            return DatasetSnapshot(
                dataset_code="security_master",
                dataset_label="Security master",
                business_date=state["last_business_date"] if state else None,
                run_id=state["last_run_id"] if state else None,
                distribution_title="Exchange mix",
                distribution_subtitle=(
                    "Distribution is available once the current security dataset is loaded."
                ),
                shares_histogram_title="Shares outstanding",
                shares_histogram_subtitle=(
                    "Outstanding-share spread is available once the current security dataset "
                    "is loaded."
                ),
                value_histogram_title="Investable shares",
                value_histogram_subtitle=(
                    "Investable-share spread is available once the current security dataset is "
                    "loaded."
                ),
                focus_security_options=focus_securities,
                default_focus_security_review_row_id=default_focus_security_review_row_id,
            )

        query = """
        select
            ticker,
            issuer_name,
            exchange,
            shares_outstanding_raw::double precision as shares_outstanding_raw,
            free_float_pct_raw::double precision as free_float_pct_raw,
            investability_factor_raw::double precision as investability_factor_raw,
            investable_shares::double precision as investable_shares,
            review_materiality_score::double precision as review_materiality_score,
            approval_state,
            coalesce(manual_edit_count, 0) as manual_edit_count
        from review.security_master_daily
        where run_id = %s
        """
        with (
            self._workflow_db(resolve_pipeline_code("security_master")).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (state["last_run_id"],))
            rows = list(cursor.fetchall())

        total_rows = len(rows)
        exchange_counter = Counter((row["exchange"] or "Unknown") for row in rows)

        missing_shares = sum(1 for row in rows if row["shares_outstanding_raw"] in (None, 0))
        missing_free_float = sum(1 for row in rows if row["free_float_pct_raw"] in (None, 0))
        missing_investability = sum(
            1 for row in rows if row["investability_factor_raw"] in (None, 0)
        )
        rows_with_any_missing = sum(
            1
            for row in rows
            if row["shares_outstanding_raw"] in (None, 0)
            or row["free_float_pct_raw"] in (None, 0)
            or row["investability_factor_raw"] in (None, 0)
        )
        materiality_scores = [_to_float(row["review_materiality_score"]) for row in rows]
        sorted_scores = sorted(materiality_scores)

        metrics = [
            _metric("Security rows", float(total_rows)),
            _metric("Rows with missing inputs", float(rows_with_any_missing)),
            _metric(
                "Edited rows",
                float(sum(1 for row in rows if int(row["manual_edit_count"]) > 0)),
            ),
            _metric("Distinct exchanges", float(len(exchange_counter))),
            _metric(
                "Total investable shares",
                sum(_to_float(row["investable_shares"]) for row in rows),
            ),
            _metric(
                "Median materiality",
                sorted_scores[len(sorted_scores) // 2] if sorted_scores else 0.0,
            ),
        ]

        missing_fields = [
            _missing_field(
                field_name="shares_outstanding_raw",
                label="Missing outstanding shares",
                missing_count=missing_shares,
                total_count=total_rows,
            ),
            _missing_field(
                field_name="free_float_pct_raw",
                label="Missing estimated free float %",
                missing_count=missing_free_float,
                total_count=total_rows,
            ),
            _missing_field(
                field_name="investability_factor_raw",
                label="Missing estimated investability factor",
                missing_count=missing_investability,
                total_count=total_rows,
            ),
        ]

        return DatasetSnapshot(
            dataset_code="security_master",
            dataset_label="Security master",
            business_date=state["last_business_date"],
            run_id=state["last_run_id"],
            metrics=metrics,
            missing_fields=missing_fields,
            distribution_title="Exchange mix",
            distribution_subtitle=(
                "How the currently loaded security dataset is distributed across exchanges."
            ),
            distribution_points=_distribution_points(exchange_counter),
            shares_histogram_title="Shares outstanding",
            shares_histogram_subtitle=(
                "Histogram of the raw outstanding-share values currently under review."
            ),
            shares_histogram_points=_histogram_points(
                [_to_float(row["shares_outstanding_raw"]) for row in rows],
                bins=8,
                log_scale=True,
            ),
            value_histogram_title="Investable shares",
            value_histogram_subtitle=(
                "Histogram of the calculated investable-share outputs for the current dataset."
            ),
            value_histogram_points=_histogram_points(
                [_to_float(row["investable_shares"]) for row in rows],
                bins=8,
                log_scale=True,
            ),
            focus_security_options=focus_securities,
            default_focus_security_review_row_id=default_focus_security_review_row_id,
        )

    def _get_holdings_snapshot(
        self,
        *,
        focus_securities: list[DatasetFocusSecurity],
        default_focus_security_review_row_id: int | None,
    ) -> DatasetSnapshot:
        state = self._get_pipeline_state(resolve_pipeline_code("shareholder_holdings"))
        if not state or state["last_run_id"] is None:
            return DatasetSnapshot(
                dataset_code="shareholder_holdings",
                dataset_label="Shareholder holdings",
                business_date=state["last_business_date"] if state else None,
                run_id=state["last_run_id"] if state else None,
                distribution_title="Security mix",
                distribution_subtitle=(
                    "Distribution is available once the current holdings dataset is loaded."
                ),
                shares_histogram_title="Shares held",
                shares_histogram_subtitle=(
                    "Shares-held spread is available once the current holdings dataset is loaded."
                ),
                value_histogram_title="Price per share",
                value_histogram_subtitle=(
                    "Price-per-share spread is available once the current holdings dataset is "
                    "loaded."
                ),
                focus_security_options=focus_securities,
                default_focus_security_review_row_id=default_focus_security_review_row_id,
            )

        query = """
        select
            filer_name,
            security_identifier,
            security_review_row_id,
            shares_held_raw::double precision as shares_held,
            coalesce(
                
                reviewed_market_value_raw
            )::double precision as market_value,
            derived_price_per_share::double precision as derived_price_per_share,
            holding_pct_of_outstanding::double precision as holding_pct_of_outstanding,
            portfolio_weight::double precision as portfolio_weight,
            approval_state,
            coalesce(manual_edit_count, 0) as manual_edit_count
        from review.shareholder_holdings_daily
        where run_id = %s
        """
        with (
            self._workflow_db(
                resolve_pipeline_code("shareholder_holdings")
            ).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (state["last_run_id"],))
            rows = list(cursor.fetchall())

        total_rows = len(rows)
        securities = {row["security_identifier"] for row in rows if row["security_identifier"]}
        filers = {row["filer_name"] for row in rows if row["filer_name"]}
        security_counter = Counter((row["security_identifier"] or "Unknown") for row in rows)

        missing_shares = sum(1 for row in rows if row["shares_held"] in (None, 0))
        missing_market_value = sum(1 for row in rows if row["market_value"] in (None, 0))
        missing_price = sum(1 for row in rows if row["derived_price_per_share"] in (None, 0))
        rows_with_any_missing = sum(
            1
            for row in rows
            if row["shares_held"] in (None, 0)
            or row["market_value"] in (None, 0)
            or row["derived_price_per_share"] in (None, 0)
        )

        metrics = [
            _metric("Holding rows", float(total_rows)),
            _metric("Distinct securities", float(len(securities))),
            _metric("Distinct filers", float(len(filers))),
            _metric("Rows with missing inputs", float(rows_with_any_missing)),
            _metric(
                "Edited rows",
                float(sum(1 for row in rows if int(row["manual_edit_count"]) > 0)),
            ),
            _metric(
                "Total market value",
                sum(_to_float(row["market_value"]) for row in rows),
            ),
        ]

        missing_fields = [
            _missing_field(
                field_name="shares_held",
                label="Missing reported shares held",
                missing_count=missing_shares,
                total_count=total_rows,
            ),
            _missing_field(
                field_name="derived_price_per_share",
                label="Missing implied price per share",
                missing_count=missing_price,
                total_count=total_rows,
            ),
            _missing_field(
                field_name="market_value",
                label="Missing reported market value",
                missing_count=missing_market_value,
                total_count=total_rows,
            ),
        ]

        return DatasetSnapshot(
            dataset_code="shareholder_holdings",
            dataset_label="Shareholder holdings",
            business_date=state["last_business_date"],
            run_id=state["last_run_id"],
            metrics=metrics,
            missing_fields=missing_fields,
            distribution_title="Security mix",
            distribution_subtitle="Where the current holdings rows concentrate by security ticker.",
            distribution_points=_top_distribution_points(
                security_counter,
                limit=6,
                other_label="Other securities",
            ),
            shares_histogram_title="Shares held",
            shares_histogram_subtitle="Histogram of the currently reviewed holder position sizes.",
            shares_histogram_points=_histogram_points(
                [_to_float(row["shares_held"]) for row in rows],
                bins=8,
                log_scale=True,
            ),
            value_histogram_title="Price per share",
            value_histogram_subtitle="Histogram of the current derived price-per-share values.",
            value_histogram_points=_histogram_points(
                [_to_float(row["derived_price_per_share"]) for row in rows],
                bins=8,
                log_scale=True,
            ),
            focus_security_options=focus_securities,
            default_focus_security_review_row_id=default_focus_security_review_row_id,
        )

    def get_failure_rows(self, run_id: UUID, pipeline_code: str = "") -> list[dict[str, Any]]:
        query = "select * from query_api.fn_run_failure_rows(%s)"
        db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id,))
            return list(cursor.fetchall())

    def get_run_lineage_summary(
        self, run_id: str, dataset_code: str | None = None
    ) -> dict[str, Any]:
        ds_filter = "AND dataset_code = %s" if dataset_code else ""
        base_params: tuple = (run_id, dataset_code) if dataset_code else (run_id,)
        entity_label_sql = """
                nullif(
                    btrim(
                        coalesce(
                            h.filer_name,
                            s.issuer_name,
                            l.metadata->>'entity_name',
                            l.metadata->>'filer_name',
                            l.metadata->>'shareholder_name',
                            l.metadata->>'issuer_name',
                            l.metadata->>'company_name',
                            l.metadata->>'security_name',
                            l.metadata->>'entity_label',
                            l.metadata->>'ticker',
                            l.metadata->>'security_identifier',
                            l.metadata->>'cik',
                            l.metadata->>'accession_number'
                        )
                    ),
                    ''
                )
        """
        summary_query = f"""
        WITH filtered AS (
            SELECT
                l.dataset_code,
                l.from_layer,
                l.from_table,
                l.to_layer,
                l.to_table,
                l.relationship_type,
                l.from_row_hash,
                l.to_row_hash,
                {entity_label_sql} as entity_label
            FROM lineage.row_lineage_edges l
            LEFT JOIN review.security_master_daily s
              ON s.run_id = l.run_id
             AND l.dataset_code = 'security_master'
             AND l.to_table = 'review.security_master_daily'
             AND s.current_row_hash = l.to_row_hash
            LEFT JOIN review.shareholder_holdings_daily h
              ON h.run_id = l.run_id
             AND l.dataset_code = 'shareholder_holdings'
             AND l.to_table = 'review.shareholder_holdings_daily'
             AND h.current_row_hash = l.to_row_hash
            WHERE l.run_id = %s::uuid {ds_filter}
        ),
        source_map AS (
            SELECT
                dataset_code,
                from_layer,
                from_table,
                to_layer,
                to_table,
                relationship_type,
                from_row_hash,
                count(DISTINCT to_row_hash) as target_count
            FROM filtered
            GROUP BY 1, 2, 3, 4, 5, 6, 7
        ),
        target_map AS (
            SELECT
                dataset_code,
                from_layer,
                from_table,
                to_layer,
                to_table,
                relationship_type,
                to_row_hash,
                count(DISTINCT from_row_hash) as source_count
            FROM filtered
            GROUP BY 1, 2, 3, 4, 5, 6, 7
        ),
        path_entities AS (
            SELECT
                dataset_code,
                from_layer,
                from_table,
                to_layer,
                to_table,
                relationship_type,
                array_remove(array_agg(DISTINCT entity_label), NULL) as entity_labels
            FROM filtered
            GROUP BY 1, 2, 3, 4, 5, 6
        ),
        path_base AS (
            SELECT
                f.dataset_code,
                f.from_layer,
                f.from_table,
                f.to_layer,
                f.to_table,
                f.relationship_type,
                count(*) as edge_count,
                count(DISTINCT f.from_row_hash) as source_row_count,
                count(DISTINCT f.to_row_hash) as target_row_count,
                count(*) FILTER (WHERE f.entity_label IS NULL) as unlabeled_edge_count
            FROM filtered f
            GROUP BY 1, 2, 3, 4, 5, 6
        ),
        branched AS (
            SELECT
                dataset_code,
                from_layer,
                from_table,
                to_layer,
                to_table,
                relationship_type,
                count(*) FILTER (WHERE target_count > 1) as branched_source_count
            FROM source_map
            GROUP BY 1, 2, 3, 4, 5, 6
        ),
        merged AS (
            SELECT
                dataset_code,
                from_layer,
                from_table,
                to_layer,
                to_table,
                relationship_type,
                count(*) FILTER (WHERE source_count > 1) as merged_target_count
            FROM target_map
            GROUP BY 1, 2, 3, 4, 5, 6
        )
        SELECT
            p.dataset_code,
            p.from_layer,
            p.from_table,
            p.to_layer,
            p.to_table,
            p.relationship_type,
            p.edge_count,
            p.source_row_count,
            p.target_row_count,
            p.unlabeled_edge_count,
            coalesce(b.branched_source_count, 0) as branched_source_count,
            coalesce(m.merged_target_count, 0) as merged_target_count,
            coalesce(pe.entity_labels, '{{}}'::text[]) as entity_labels
        FROM path_base p
        LEFT JOIN branched b USING (
            dataset_code,
            from_layer,
            from_table,
            to_layer,
            to_table,
            relationship_type
        )
        LEFT JOIN merged m USING (
            dataset_code,
            from_layer,
            from_table,
            to_layer,
            to_table,
            relationship_type
        )
        LEFT JOIN path_entities pe USING (
            dataset_code,
            from_layer,
            from_table,
            to_layer,
            to_table,
            relationship_type
        )
        ORDER BY p.dataset_code, p.from_layer, p.from_table, p.to_layer, p.to_table
        """
        edges_query = f"""
        WITH filtered AS (
            SELECT
                l.dataset_code,
                l.from_layer,
                l.from_table,
                l.to_layer,
                l.to_table,
                l.relationship_type,
                l.from_row_hash,
                l.to_row_hash,
                l.metadata,
                {entity_label_sql} as entity_label
            FROM lineage.row_lineage_edges l
            LEFT JOIN review.security_master_daily s
              ON s.run_id = l.run_id
             AND l.dataset_code = 'security_master'
             AND l.to_table = 'review.security_master_daily'
             AND s.current_row_hash = l.to_row_hash
            LEFT JOIN review.shareholder_holdings_daily h
              ON h.run_id = l.run_id
             AND l.dataset_code = 'shareholder_holdings'
             AND l.to_table = 'review.shareholder_holdings_daily'
             AND h.current_row_hash = l.to_row_hash
            WHERE l.run_id = %s::uuid {ds_filter}
        ),
        source_map AS (
            SELECT
                dataset_code,
                from_layer,
                from_table,
                to_layer,
                to_table,
                relationship_type,
                from_row_hash,
                count(DISTINCT to_row_hash) as target_count
            FROM filtered
            GROUP BY 1, 2, 3, 4, 5, 6, 7
        ),
        target_map AS (
            SELECT
                dataset_code,
                from_layer,
                from_table,
                to_layer,
                to_table,
                relationship_type,
                to_row_hash,
                count(DISTINCT from_row_hash) as source_count
            FROM filtered
            GROUP BY 1, 2, 3, 4, 5, 6, 7
        )
        SELECT
            f.dataset_code,
            f.from_layer,
            f.from_table,
            f.to_layer,
            f.to_table,
            f.relationship_type,
            f.from_row_hash,
            f.to_row_hash,
            f.metadata,
            f.entity_label,
            coalesce(s.target_count, 1) as target_count,
            coalesce(t.source_count, 1) as source_count
        FROM filtered f
        LEFT JOIN source_map s
          ON s.dataset_code = f.dataset_code
         AND s.from_layer = f.from_layer
         AND s.from_table = f.from_table
         AND s.to_layer = f.to_layer
         AND s.to_table = f.to_table
         AND s.relationship_type = f.relationship_type
         AND s.from_row_hash = f.from_row_hash
        LEFT JOIN target_map t
          ON t.dataset_code = f.dataset_code
         AND t.from_layer = f.from_layer
         AND t.from_table = f.from_table
         AND t.to_layer = f.to_layer
         AND t.to_table = f.to_table
         AND t.relationship_type = f.relationship_type
         AND t.to_row_hash = f.to_row_hash
        ORDER BY
            CASE
                WHEN f.entity_label IS NULL THEN 0
                WHEN coalesce(s.target_count, 1) > 1 AND coalesce(t.source_count, 1) > 1 THEN 1
                WHEN coalesce(s.target_count, 1) > 1 THEN 2
                WHEN coalesce(t.source_count, 1) > 1 THEN 3
                ELSE 4
            END,
            f.dataset_code,
            f.from_layer,
            f.from_table,
            coalesce(f.entity_label, f.from_row_hash)
        """
        _pc = resolve_pipeline_code(dataset_code) if dataset_code else ""
        _db = self._workflow_db(_pc) if _pc else self.database
        with _db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(summary_query, base_params)
            summary_rows = [dict(r) for r in cursor.fetchall()]
            cursor.execute(edges_query, base_params)
            edge_rows = [dict(r) for r in cursor.fetchall()]
        summary: list[dict[str, Any]] = []
        review_path_count = 0
        branched_source_count = 0
        merged_target_count = 0
        unlabeled_edge_count = 0

        for row in summary_rows:
            branched_count = int(row["branched_source_count"] or 0)
            merged_count = int(row["merged_target_count"] or 0)
            unlabeled_count = int(row["unlabeled_edge_count"] or 0)
            if branched_count > 0 and merged_count > 0:
                review_state = "complex"
            elif branched_count > 0:
                review_state = "branched"
            elif merged_count > 0:
                review_state = "merged"
            elif unlabeled_count > 0:
                review_state = "review"
            else:
                review_state = "direct"

            review_path_count += 1 if review_state != "direct" else 0
            branched_source_count += branched_count
            merged_target_count += merged_count
            unlabeled_edge_count += unlabeled_count

            path_key = "|".join(
                [
                    str(row["dataset_code"]),
                    str(row["from_layer"]),
                    str(row["from_table"]),
                    str(row["to_layer"]),
                    str(row["to_table"]),
                    str(row["relationship_type"]),
                ]
            )
            summary.append(
                {
                    "path_key": path_key,
                    "dataset_code": row["dataset_code"],
                    "from_layer": row["from_layer"],
                    "from_table": row["from_table"],
                    "to_layer": row["to_layer"],
                    "to_table": row["to_table"],
                    "relationship_type": row["relationship_type"],
                    "edge_count": int(row["edge_count"] or 0),
                    "source_row_count": int(row["source_row_count"] or 0),
                    "target_row_count": int(row["target_row_count"] or 0),
                    "branched_source_count": branched_count,
                    "merged_target_count": merged_count,
                    "unlabeled_edge_count": unlabeled_count,
                    "sample_entities": list(row.get("entity_labels") or [])[:4],
                    "review_state": review_state,
                }
            )

        edges: list[dict[str, Any]] = []
        for row in edge_rows:
            target_count = int(row["target_count"] or 0)
            source_count = int(row["source_count"] or 0)
            entity_label = row["entity_label"] or str(row["from_row_hash"])[:8]
            if row["entity_label"] is None:
                trace_state = "unlabeled"
            elif target_count > 1 and source_count > 1:
                trace_state = "complex"
            elif target_count > 1:
                trace_state = "branched"
            elif source_count > 1:
                trace_state = "merged"
            else:
                trace_state = "direct"

            path_key = "|".join(
                [
                    str(row["dataset_code"]),
                    str(row["from_layer"]),
                    str(row["from_table"]),
                    str(row["to_layer"]),
                    str(row["to_table"]),
                    str(row["relationship_type"]),
                ]
            )
            edges.append(
                {
                    "path_key": path_key,
                    "dataset_code": row["dataset_code"],
                    "from_layer": row["from_layer"],
                    "from_table": row["from_table"],
                    "to_layer": row["to_layer"],
                    "to_table": row["to_table"],
                    "relationship_type": row["relationship_type"],
                    "from_row_hash": row["from_row_hash"],
                    "to_row_hash": row["to_row_hash"],
                    "entity_label": entity_label,
                    "metadata": row["metadata"] or {},
                    "target_link_count": target_count,
                    "source_link_count": source_count,
                    "trace_state": trace_state,
                }
            )

        total_edges = sum(row["edge_count"] for row in summary)
        return {
            "total_edges": total_edges,
            "total_paths": len(summary),
            "dataset_count": len({str(row["dataset_code"]) for row in summary}),
            "review_path_count": review_path_count,
            "branched_source_count": branched_source_count,
            "merged_target_count": merged_target_count,
            "unlabeled_edge_count": unlabeled_edge_count,
            "summary": summary,
            "edges": edges,
        }

    def list_chat_conversations(
        self, user_name: str, pipeline_code: str = ""
    ) -> list[dict[str, Any]]:
        if pipeline_code:
            query = """
            SELECT c.conversation_id, c.run_id, c.pipeline_code, c.business_date,
                   c.title, c.created_at, c.updated_at,
                   count(m.message_id) as message_count
            FROM ai.chat_conversations c
            LEFT JOIN ai.chat_messages m ON m.conversation_id = c.conversation_id
            WHERE c.user_name = %s AND c.pipeline_code = %s
            GROUP BY c.conversation_id ORDER BY c.updated_at DESC LIMIT 50
            """
            params: tuple = (user_name, pipeline_code)
        else:
            query = """
            SELECT c.conversation_id, c.run_id, c.pipeline_code, c.business_date,
                   c.title, c.created_at, c.updated_at,
                   count(m.message_id) as message_count
            FROM ai.chat_conversations c
            LEFT JOIN ai.chat_messages m ON m.conversation_id = c.conversation_id
            WHERE c.user_name = %s
            GROUP BY c.conversation_id ORDER BY c.updated_at DESC LIMIT 50
            """
            params = (user_name,)
        with self._control_db().connection() as conn, conn.cursor() as cur:
            cur.execute(query, params)
            return [
                {
                    **dict(r),
                    "conversation_id": str(r["conversation_id"]),
                    "run_id": str(r["run_id"]),
                    "business_date": str(r["business_date"]) if r["business_date"] else None,
                    "created_at": r["created_at"].isoformat() if r["created_at"] else None,
                    "updated_at": r["updated_at"].isoformat() if r["updated_at"] else None,
                }
                for r in cur.fetchall()
            ]

    def get_chat_messages(self, conversation_id: str) -> list[dict[str, Any]]:
        query = (
            "SELECT message_id, role, content, model, input_tokens, output_tokens, cost_usd, "
            "created_at FROM ai.chat_messages WHERE conversation_id = %s::uuid "
            "ORDER BY created_at"
        )
        with self._control_db().connection() as conn, conn.cursor() as cur:
            cur.execute(query, (conversation_id,))
            return [
                {
                    **dict(r),
                    "cost_usd": float(r["cost_usd"]) if r["cost_usd"] else None,
                    "created_at": r["created_at"].isoformat() if r["created_at"] else None,
                }
                for r in cur.fetchall()
            ]

    def create_chat_conversation(
        self,
        run_id: str,
        pipeline_code: str,
        business_date: str | None,
        user_name: str,
        title: str | None,
    ) -> str:
        query = (
            "INSERT INTO ai.chat_conversations (run_id, pipeline_code, business_date, user_name, "
            "title) VALUES (%s::uuid, %s, %s::date, %s, %s) RETURNING conversation_id"
        )
        with self._control_db().connection() as conn, conn.cursor() as cur:
            cur.execute(query, (run_id, pipeline_code, business_date, user_name, title))
            row = cur.fetchone()
            conn.commit()
        return str(row["conversation_id"])

    def save_chat_message(
        self,
        conversation_id: str,
        role: str,
        content: str,
        model: str | None = None,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
        cost_usd: float | None = None,
    ) -> None:
        msg_q = (
            "INSERT INTO ai.chat_messages (conversation_id, role, content, model, input_tokens, "
            "output_tokens, cost_usd) VALUES (%s::uuid, %s, %s, %s, %s, %s, %s)"
        )
        upd_q = (
            "UPDATE ai.chat_conversations SET updated_at = timezone('utc', now()) "
            "WHERE conversation_id = %s::uuid"
        )
        with self._control_db().connection() as conn, conn.cursor() as cur:
            cur.execute(
                msg_q,
                (conversation_id, role, content, model, input_tokens, output_tokens, cost_usd),
            )
            cur.execute(upd_q, (conversation_id,))
            conn.commit()

    def delete_chat_conversation(self, conversation_id: str) -> None:
        with self._control_db().connection() as conn, conn.cursor() as cur:
            cur.execute(
                "DELETE FROM ai.chat_conversations WHERE conversation_id = %s::uuid",
                (conversation_id,),
            )
            conn.commit()

    def update_chat_title(self, conversation_id: str, title: str) -> None:
        with self._control_db().connection() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE ai.chat_conversations SET title = %s WHERE conversation_id = %s::uuid",
                (title, conversation_id),
            )
            conn.commit()

    def get_lineage_trace(
        self, row_hash: str, run_id: str | None = None, pipeline_code: str = ""
    ) -> list[dict[str, Any]]:
        run_filter = "and run_id = %s::uuid" if run_id else ""
        query = f"""
        with ranked as (
            select
                pipeline_code,
                dataset_code,
                run_id,
                from_layer,
                from_table,
                from_row_hash,
                to_layer,
                to_table,
                to_row_hash,
                relationship_type,
                metadata,
                recorded_at,
                row_number() over (
                    partition by
                        run_id,
                        dataset_code,
                        from_layer,
                        from_table,
                        from_row_hash,
                        to_layer,
                        to_table,
                        to_row_hash,
                        relationship_type
                    order by recorded_at desc, pipeline_code desc
                ) as row_rank
            from query_api.fn_row_lineage_trace(%s)
            where 1 = 1
              {run_filter}
        )
        select
            pipeline_code,
            dataset_code,
            run_id,
            from_layer,
            from_table,
            from_row_hash,
            to_layer,
            to_table,
            to_row_hash,
            relationship_type,
            metadata,
            recorded_at
        from ranked
        where row_rank = 1
        order by recorded_at
        """
        params: tuple[Any, ...] = (row_hash, run_id) if run_id else (row_hash,)
        db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        with db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, params)
            return list(cursor.fetchall())

    def get_review_data_issues(
        self,
        dataset_code: str,
        run_id: UUID,
    ) -> list[dict[str, Any]]:
        query = "select * from query_api.fn_review_data_issues(%s, %s)"
        pipeline_code = resolve_pipeline_code(dataset_code)
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (dataset_code, run_id))
            return list(cursor.fetchall())

    def get_review_edited_cells(
        self,
        dataset_code: str,
        run_id: UUID,
    ) -> list[dict[str, Any]]:
        if dataset_code == "security_master":
            query = """
            select
                concat(s.review_row_id::text, ':', edit.key) as edit_key,
                s.review_row_id,
                'security_master' as source_table,
                s.ticker,
                s.issuer_name as entity_name,
                edit.key as column_name,
                edit.value ->> 'old' as old_value,
                edit.value ->> 'new' as new_value,
                edit.value ->> 'changed_by' as changed_by,
                edit.value ->> 'changed_at' as changed_at,
                edit.value ->> 'reason' as reason
            from review.security_master_daily s
            cross join lateral jsonb_each(coalesce(s.edited_cells, '{}'::jsonb)) as edit(key, value)
            where s.run_id = %s

            union all

            select
                concat('h', h.review_row_id::text, ':', edit.key) as edit_key,
                h.review_row_id,
                'shareholder_holdings' as source_table,
                h.security_identifier as ticker,
                h.filer_name as entity_name,
                edit.key as column_name,
                edit.value ->> 'old' as old_value,
                edit.value ->> 'new' as new_value,
                edit.value ->> 'changed_by' as changed_by,
                edit.value ->> 'changed_at' as changed_at,
                edit.value ->> 'reason' as reason
            from review.shareholder_holdings_daily h
            join review.security_master_daily s
              on s.review_row_id = h.security_review_row_id
             and s.run_id = %s
            cross join lateral jsonb_each(coalesce(h.edited_cells, '{}'::jsonb)) as edit(key, value)

            order by
                changed_at desc nulls last,
                ticker asc,
                review_row_id asc,
                column_name asc
            """
        elif dataset_code == "shareholder_holdings":
            query = """
            select
                concat(h.review_row_id::text, ':', edit.key) as edit_key,
                h.review_row_id,
                h.security_identifier,
                h.security_name,
                h.filer_name,
                edit.key as column_name,
                edit.value ->> 'old' as old_value,
                edit.value ->> 'new' as new_value,
                edit.value ->> 'changed_by' as changed_by,
                edit.value ->> 'changed_at' as changed_at,
                edit.value ->> 'reason' as reason
            from review.shareholder_holdings_daily h
            cross join lateral jsonb_each(coalesce(h.edited_cells, '{}'::jsonb)) as edit(key, value)
            where h.run_id = %s
            order by
                nullif(edit.value ->> 'changed_at', '')::timestamptz desc nulls last,
                h.security_identifier asc,
                h.filer_name asc,
                h.review_row_id asc,
                edit.key asc
            """
        else:
            raise KeyError(f"Unknown dataset code: {dataset_code}")

        params: tuple[UUID, ...] = (
            (run_id, run_id) if dataset_code == "security_master" else (run_id,)
        )
        pipeline_code = resolve_pipeline_code(dataset_code)
        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, params)
            return list(cursor.fetchall())

    def get_security_shareholder_breakdown(
        self, security_review_row_id: int, pipeline_code: str = ""
    ) -> list[dict[str, Any]]:
        _db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        if not self._relation_exists("marts.holdings", db=_db):
            query = "select * from query_api.fn_security_shareholder_breakdown(%s)"
            with _db.connection() as connection, connection.cursor() as cursor:
                cursor.execute(query, (security_review_row_id,))
                rows = list(cursor.fetchall())
            for row in rows:
                row["calculation_affected_columns"] = []
            return rows

        query = """
        select
            h.review_row_id as holding_review_row_id,
            h.filer_name,
            h.shares_held_raw as shares_held,
            h.holding_pct_of_outstanding,
            h.portfolio_weight,
            h.approval_state,
            coalesce(h.edited_cells ? 'shares_held_raw', false) as shares_held_manually_edited,
            array_remove(array[
                case
                    when m.holding_id is not null
                     and h.holding_pct_of_outstanding is distinct from m.holding_pct_of_outstanding
                    then 'holding_pct_of_outstanding'
                end
            ], null)::text[] as calculation_affected_columns
        from review.shareholder_holdings_daily h
        left join marts.holdings m
            on m.holding_id = h.origin_mart_row_id
        where h.security_review_row_id = %s
        order by
            h.filer_name asc,
            h.shares_held_raw desc nulls last
        """
        with _db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (security_review_row_id,))
            return list(cursor.fetchall())

    def get_security_holder_valuations(
        self, security_review_row_id: int, pipeline_code: str = ""
    ) -> list[dict[str, Any]]:
        _db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        if not self._relation_exists("marts.holdings", db=_db):
            query = """
            select
                h.review_row_id as holding_review_row_id,
                h.filer_name,
                h.shares_held_raw as shares_held,
                h.reviewed_market_value_raw as market_value,
                h.holding_pct_of_outstanding,
                h.derived_price_per_share,
                h.portfolio_weight,
                h.approval_state,
                coalesce(h.edited_cells ? 'shares_held_raw', false) as shares_held_manually_edited,
                array[]::text[] as calculation_affected_columns
            from review.shareholder_holdings_daily h
            where h.security_review_row_id = %s
            order by
                h.reviewed_market_value_raw desc nulls last,
                h.filer_name
            """
            with _db.connection() as connection, connection.cursor() as cursor:
                cursor.execute(query, (security_review_row_id,))
                return list(cursor.fetchall())

        query = """
        select
            h.review_row_id as holding_review_row_id,
            h.filer_name,
            h.shares_held_raw as shares_held,
            h.reviewed_market_value_raw as market_value,
            h.holding_pct_of_outstanding,
            h.derived_price_per_share,
            h.portfolio_weight,
            h.approval_state,
            coalesce(h.edited_cells ? 'shares_held_raw', false) as shares_held_manually_edited,
            array_remove(array[
                case
                    when m.holding_id is not null
                     and h.holding_pct_of_outstanding is distinct from m.holding_pct_of_outstanding
                    then 'holding_pct_of_outstanding'
                end,
                case
                    when m.holding_id is not null
                     and h.derived_price_per_share is distinct from m.derived_price_per_share
                    then 'derived_price_per_share'
                end
            ], null)::text[] as calculation_affected_columns
        from review.shareholder_holdings_daily h
        left join marts.holdings m
            on m.holding_id = h.origin_mart_row_id
        where h.security_review_row_id = %s
        order by
            h.reviewed_market_value_raw desc nulls last,
            h.filer_name
        """
        with _db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (security_review_row_id,))
            return list(cursor.fetchall())

    def get_security_holdings_unified(
        self, security_review_row_id: int, pipeline_code: str = "security_shareholder"
    ) -> list[dict[str, Any]]:
        wf_db = self._workflow_db(pipeline_code)
        if not self._relation_exists("marts.holdings", db=wf_db):
            query = """
            select
                h.review_row_id as holding_review_row_id,
                h.filer_name,
                h.shares_held_raw as shares_held,
                h.reviewed_market_value_raw as market_value,
                h.holding_pct_of_outstanding,
                h.derived_price_per_share,
                h.portfolio_weight,
                h.approval_state,
                h.accession_number,
                h.security_identifier,
                h.security_name,
                h.edited_cells,
                h.is_deleted,
                coalesce(h.edited_cells ? 'shares_held_raw', false) as shares_held_manually_edited,
                array[]::text[] as calculation_affected_columns
            from review.shareholder_holdings_daily h
            where h.security_review_row_id = %s
            order by
                h.is_deleted,
                h.reviewed_market_value_raw desc nulls last,
                h.filer_name
            """
            with wf_db.connection() as connection, connection.cursor() as cursor:
                cursor.execute(query, (security_review_row_id,))
                return list(cursor.fetchall())

        query = """
        select
            h.review_row_id as holding_review_row_id,
            h.filer_name,
            h.shares_held_raw as shares_held,
            h.reviewed_market_value_raw as market_value,
            h.holding_pct_of_outstanding,
            h.derived_price_per_share,
            h.portfolio_weight,
            h.approval_state,
            h.accession_number,
            h.security_identifier,
            h.security_name,
            h.edited_cells,
            h.is_deleted,
            coalesce(h.edited_cells ? 'shares_held_raw', false) as shares_held_manually_edited,
            array_remove(array[
                case
                    when m.holding_id is not null
                     and h.holding_pct_of_outstanding is distinct from m.holding_pct_of_outstanding
                    then 'holding_pct_of_outstanding'
                end,
                case
                    when m.holding_id is not null
                     and h.derived_price_per_share is distinct from m.derived_price_per_share
                    then 'derived_price_per_share'
                end
            ], null)::text[] as calculation_affected_columns
        from review.shareholder_holdings_daily h
        left join marts.holdings m
            on m.holding_id = h.origin_mart_row_id
        where h.security_review_row_id = %s
        order by
            h.is_deleted,
            h.reviewed_market_value_raw desc nulls last,
            h.filer_name
        """
        with wf_db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (security_review_row_id,))
            return list(cursor.fetchall())

    def get_current_pipeline_run(self, pipeline_code: str) -> dict[str, Any]:
        query = """
        SELECT last_run_id, last_business_date
        FROM control.pipeline_state
        WHERE pipeline_code = %s
        """
        with self._control_db().connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (pipeline_code,))
            row = cursor.fetchone()
        if row is None:
            raise KeyError(f"No pipeline state found for pipeline_code={pipeline_code!r}")
        return dict(row)

    def get_holding_peer_holders(
        self, holding_review_row_id: int, pipeline_code: str = ""
    ) -> list[dict[str, Any]]:
        _db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        if not self._relation_exists("marts.holdings", db=_db):
            query = "select * from query_api.fn_holding_peer_holders(%s)"
            with _db.connection() as connection, connection.cursor() as cursor:
                cursor.execute(query, (holding_review_row_id,))
                rows = list(cursor.fetchall())
            for row in rows:
                row["calculation_affected_columns"] = []
            return rows

        query = """
        with selected_holding as (
            select security_review_row_id
            from review.shareholder_holdings_daily
            where review_row_id = %s
        )
        select
            h.review_row_id as holding_review_row_id,
            h.filer_name,
            h.shares_held_raw as shares_held,
            h.holding_pct_of_outstanding,
            h.portfolio_weight,
            h.approval_state,
            array_remove(array[
                case
                    when m.holding_id is not null
                     and h.holding_pct_of_outstanding is distinct from m.holding_pct_of_outstanding
                    then 'holding_pct_of_outstanding'
                end
            ], null)::text[] as calculation_affected_columns
        from review.shareholder_holdings_daily h
        join selected_holding selected
            on selected.security_review_row_id = h.security_review_row_id
        left join marts.holdings m
            on m.holding_id = h.origin_mart_row_id
        order by h.shares_held_raw desc nulls last, h.filer_name
        """
        with _db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (holding_review_row_id,))
            return list(cursor.fetchall())

    def get_filer_portfolio_snapshot(
        self, holding_review_row_id: int, pipeline_code: str = ""
    ) -> list[dict[str, Any]]:
        _db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        if not self._relation_exists("marts.holdings", db=_db):
            query = "select * from query_api.fn_filer_portfolio_snapshot(%s)"
            with _db.connection() as connection, connection.cursor() as cursor:
                cursor.execute(query, (holding_review_row_id,))
                rows = list(cursor.fetchall())
            for row in rows:
                row["calculation_affected_columns"] = []
            return rows

        query = """
        with selected_holding as (
            select run_id, filer_cik
            from review.shareholder_holdings_daily
            where review_row_id = %s
        )
        select
            h.review_row_id as holding_review_row_id,
            h.security_identifier,
            h.security_name,
            h.shares_held_raw as shares_held,
            coalesce(h. h.reviewed_market_value_raw) as market_value,
            h.portfolio_weight,
            h.holding_pct_of_outstanding,
            h.approval_state,
            array_remove(array[
                case
                    when m.holding_id is not null
                     and h.holding_pct_of_outstanding is distinct from m.holding_pct_of_outstanding
                    then 'holding_pct_of_outstanding'
                end
            ], null)::text[] as calculation_affected_columns
        from review.shareholder_holdings_daily h
        join selected_holding selected
            on selected.run_id = h.run_id
           and selected.filer_cik = h.filer_cik
        left join marts.holdings m
            on m.holding_id = h.origin_mart_row_id
        order by h.portfolio_weight desc nulls last, h.security_identifier
        """
        with _db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (holding_review_row_id,))
            return list(cursor.fetchall())

    def get_filer_weight_bands(
        self, holding_review_row_id: int, pipeline_code: str = ""
    ) -> list[dict[str, Any]]:
        _db = self._workflow_db(pipeline_code) if pipeline_code else self.database
        if not self._relation_exists("marts.holdings", db=_db):
            query = "select * from query_api.fn_filer_weight_bands(%s)"
            with _db.connection() as connection, connection.cursor() as cursor:
                cursor.execute(query, (holding_review_row_id,))
                rows = list(cursor.fetchall())
            for row in rows:
                row["calculation_affected_columns"] = []
            return rows

        query = """
        with selected_holding as (
            select run_id, filer_cik
            from review.shareholder_holdings_daily
            where review_row_id = %s
        ),
        review_bucketed as (
            select
                case
                    when coalesce(h.portfolio_weight, 0) >= 0.15 then 'Core positions'
                    when coalesce(h.portfolio_weight, 0) >= 0.05 then 'Conviction positions'
                    else 'Satellite positions'
                end as weight_band,
                coalesce(h.reviewed_market_value_raw, 0) as market_value,
                h.portfolio_weight,
                case
                    when coalesce(h.portfolio_weight, 0) >= 0.15 then 1
                    when coalesce(h.portfolio_weight, 0) >= 0.05 then 2
                    else 3
                end as band_rank
            from review.shareholder_holdings_daily h
            join selected_holding selected
                on selected.run_id = h.run_id
               and selected.filer_cik = h.filer_cik
        ),
        review_agg as (
            select
                b.weight_band,
                b.band_rank,
                count(*)::bigint as positions,
                round(sum(b.market_value), 6) as total_market_value,
                round(avg(b.portfolio_weight), 6) as avg_weight
            from review_bucketed b
            group by b.weight_band, b.band_rank
        ),
        mart_bucketed as (
            select
                case
                    when coalesce(h.portfolio_weight, 0) >= 0.15 then 'Core positions'
                    when coalesce(h.portfolio_weight, 0) >= 0.05 then 'Conviction positions'
                    else 'Satellite positions'
                end as weight_band,
                coalesce(h.reviewed_market_value_raw, 0) as market_value,
                h.portfolio_weight
            from marts.holdings h
            join selected_holding selected
                on selected.run_id = h.run_id
               and selected.filer_cik = h.filer_cik
        ),
        mart_agg as (
            select
                b.weight_band,
                count(*)::bigint as positions,
                round(sum(b.market_value), 6) as total_market_value,
                round(avg(b.portfolio_weight), 6) as avg_weight
            from mart_bucketed b
            group by b.weight_band
        )
        select
            r.weight_band,
            r.positions,
            r.total_market_value,
            r.avg_weight,
            array_remove(array[
                case
                    when m.weight_band is not null and r.positions is distinct from m.positions
                    then 'positions'
                end,
                case
                    when m.weight_band is not null
                     and r.total_market_value is distinct from m.total_market_value
                    then 'total_market_value'
                end,
                case
                    when m.weight_band is not null and r.avg_weight is distinct from m.avg_weight
                    then 'avg_weight'
                end
            ], null)::text[] as calculation_affected_columns
        from review_agg r
        left join mart_agg m
            on m.weight_band = r.weight_band
        order by r.band_rank
        """
        with _db.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (holding_review_row_id,))
            return list(cursor.fetchall())

    def get_dataset_profile(self, dataset_code: str) -> DatasetProfile:
        ISSUE_COLORS = {
            "validity": "#ef6b6b",
            "anomaly": "#e8a23e",
            "confidence": "#4f8ff7",
            "concentration": "#a77bf5",
        }

        state = self._current_review_selection(dataset_code)
        dataset_label = dataset_code.replace("_", " ").title()

        if not state:
            return DatasetProfile(
                dataset_code=dataset_code,
                dataset_label=dataset_label,
            )

        run_id = state["last_run_id"]
        review_table = review_table_for_dataset(dataset_code)
        schema_name, table_name = (
            review_table.split(".", 1) if "." in review_table else ("public", review_table)
        )
        pipeline_code = resolve_pipeline_code(dataset_code)

        with (
            self._workflow_db(pipeline_code).connection() as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(
                """
                select column_name, data_type
                from information_schema.columns
                where table_schema = %s and table_name = %s
                order by ordinal_position
                """,
                (schema_name, table_name),
            )
            col_meta = list(cursor.fetchall())

            if not col_meta:
                return DatasetProfile(
                    dataset_code=dataset_code,
                    dataset_label=dataset_label,
                    business_date=state["last_business_date"],
                    run_id=run_id,
                )

            col_names = [c["column_name"] for c in col_meta]
            col_types = {c["column_name"]: c["data_type"] for c in col_meta}

            from psycopg import sql as psql

            table_id = psql.Identifier(schema_name, table_name)

            agg_parts = []
            for col in col_names:
                ci = psql.Identifier(col)
                agg_parts.append(
                    psql.SQL(
                        "sum(case when {c} is null then 1 else 0 end) as {null_alias}, "
                        "count(distinct {c}) as {dist_alias}"
                    ).format(
                        c=ci,
                        null_alias=psql.Identifier(f"null_{col}"),
                        dist_alias=psql.Identifier(f"dist_{col}"),
                    )
                )

            agg_query = psql.SQL(
                "select count(*) as total_rows, {aggs} from {tbl} where run_id = %s"
            ).format(
                aggs=psql.SQL(", ").join(agg_parts),
                tbl=table_id,
            )
            cursor.execute(agg_query, (run_id,))
            agg_row = cursor.fetchone()
            total_rows = int(agg_row["total_rows"]) if agg_row else 0

            sample_query = psql.SQL("select * from {tbl} where run_id = %s limit 1").format(
                tbl=table_id
            )
            cursor.execute(sample_query, (run_id,))
            sample_row = cursor.fetchone()

            cursor.execute(
                """
                select kcu.column_name
                from information_schema.table_constraints tc
                join information_schema.key_column_usage kcu
                  on tc.constraint_name = kcu.constraint_name
                  and tc.table_schema = kcu.table_schema
                where tc.table_schema = %s and tc.table_name = %s
                  and tc.constraint_type = 'PRIMARY KEY'
                """,
                (schema_name, table_name),
            )
            pk_cols = {r["column_name"] for r in cursor.fetchall()}

            cursor.execute(
                """
                select kcu.column_name
                from information_schema.table_constraints tc
                join information_schema.key_column_usage kcu
                  on tc.constraint_name = kcu.constraint_name
                  and tc.table_schema = kcu.table_schema
                where tc.table_schema = %s and tc.table_name = %s
                  and tc.constraint_type = 'FOREIGN KEY'
                """,
                (schema_name, table_name),
            )
            fk_cols = {r["column_name"] for r in cursor.fetchall()}

            cursor.execute(
                """
                select a.attname as column_name
                from pg_index ix
                join pg_class t on t.oid = ix.indrelid
                join pg_namespace n on n.oid = t.relnamespace
                join pg_attribute a on a.attrelid = t.oid and a.attnum = any(ix.indkey)
                where n.nspname = %s and t.relname = %s
                  and not ix.indisprimary and not ix.indisunique
                """,
                (schema_name, table_name),
            )
            idx_cols = {r["column_name"] for r in cursor.fetchall()}

            columns: list[DatasetColumnProfile] = []
            for col in col_names:
                null_count = int(agg_row[f"null_{col}"]) if agg_row else 0
                distinct_count = int(agg_row[f"dist_{col}"]) if agg_row else 0
                completeness = (
                    ((total_rows - null_count) / total_rows * 100) if total_rows > 0 else 0.0
                )
                sample_val = None
                if sample_row and sample_row.get(col) is not None:
                    sample_val = str(sample_row[col])[:120]

                columns.append(
                    DatasetColumnProfile(
                        name=col,
                        display_name=col.replace("_", " ").title(),
                        data_type=col_types.get(col, "unknown"),
                        null_count=null_count,
                        total_count=total_rows,
                        completeness_pct=round(completeness, 1),
                        distinct_count=distinct_count,
                        sample_value=sample_val,
                        is_pk=col in pk_cols,
                        is_fk=col in fk_cols,
                        is_indexed=col in idx_cols,
                    )
                )

            approval_query = psql.SQL(
                "select coalesce(approval_state, 'unknown') as state, count(*)::int as cnt "
                "from {tbl} where run_id = %s group by approval_state order by cnt desc"
            ).format(tbl=table_id)
            cursor.execute(approval_query, (run_id,))
            approval_rows = list(cursor.fetchall())
            approval_breakdown = [
                DatasetApprovalBreakdown(state=r["state"], count=r["cnt"]) for r in approval_rows
            ]

            edited_query = psql.SQL(
                "select count(*)::int as cnt from {tbl} "
                "where run_id = %s and coalesce(manual_edit_count, 0) > 0"
            ).format(tbl=table_id)
            cursor.execute(edited_query, (run_id,))
            edited_row = cursor.fetchone()
            edited_row_count = int(edited_row["cnt"]) if edited_row else 0

            cursor.execute(
                "select * from query_api.fn_review_data_issues(%s, %s)",
                (dataset_code, str(run_id)),
            )
            issue_rows = list(cursor.fetchall())

        from dagflow_api.issue_status import ACTIVE_STATUSES

        open_issues = [r for r in issue_rows if r.get("issue_status") in ACTIVE_STATUSES]
        category_counts: dict[str, int] = {}
        for issue in open_issues:
            cat = str(issue.get("issue_category", "unknown"))
            category_counts[cat] = category_counts.get(cat, 0) + 1

        issue_summary = DatasetIssueSummary(
            total=len(open_issues),
            by_category=[
                DatasetIssueCategoryCount(
                    category=cat,
                    count=cnt,
                    color=ISSUE_COLORS.get(cat, "#94a3b8"),
                )
                for cat, cnt in sorted(category_counts.items(), key=lambda x: -x[1])
            ],
        )

        return DatasetProfile(
            dataset_code=dataset_code,
            dataset_label=dataset_label,
            business_date=state["last_business_date"],
            run_id=run_id,
            row_count=total_rows,
            column_count=len(col_names),
            columns=columns,
            issue_summary=issue_summary,
            approval_breakdown=approval_breakdown,
            edited_row_count=edited_row_count,
        )

    # ── Asset state (Dagster event log) ─────────────────────

    def get_pipeline_asset_state(self, pipeline_code: str) -> PipelineAssetState:

        now = datetime.now(UTC)
        empty = PipelineAssetState(pipeline_code=pipeline_code, fetched_at=now)

        check_specs_by_asset = asset_check_specs_for_pipeline(pipeline_code)

        try:
            from dagster import AssetCheckKey, DagsterInstance
            from dagster._core.storage.asset_check_execution_record import (
                AssetCheckExecutionRecordStatus,
            )

            prefix = f"{pipeline_code}__"

            with DagsterInstance.get() as instance:
                all_keys = instance.all_asset_keys()
                asset_keys = sorted(
                    [k for k in all_keys if k.to_user_string().startswith(prefix)],
                    key=lambda k: k.to_user_string(),
                )

                if not asset_keys:
                    return empty

                mat_events = instance.get_latest_materialization_events(asset_keys)

                all_check_keys: list[AssetCheckKey] = []
                for ak in asset_keys:
                    ak_str = ak.to_user_string()
                    for cn in check_specs_by_asset.get(ak_str, []):
                        all_check_keys.append(AssetCheckKey(asset_key=ak, name=cn))

                check_records: dict = {}
                if all_check_keys:
                    check_records = (
                        instance.event_log_storage.get_latest_asset_check_execution_by_key(
                            all_check_keys
                        )
                    )

            def _coerce_metadata(mapping: Any) -> dict[str, Any]:
                if not mapping:
                    return {}
                result: dict[str, Any] = {}
                for k, v in mapping.items():
                    raw = getattr(v, "value", None)
                    if raw is not None:
                        result[k] = raw
                    else:
                        result[k] = str(v)
                return result

            assets: list[AssetMaterializationState] = []
            for ak in asset_keys:
                ak_str = ak.to_user_string()
                entry = mat_events.get(ak)
                mat_at = None
                run_id = None
                metadata: dict[str, Any] = {}

                if entry is not None:
                    mat_at = datetime.fromtimestamp(entry.timestamp, tz=UTC)
                    run_id = entry.run_id
                    if entry.dagster_event:
                        mat_data = entry.dagster_event.step_materialization_data
                        if mat_data and mat_data.materialization:
                            metadata = _coerce_metadata(mat_data.materialization.metadata)

                checks: list[AssetCheckState] = []
                for cn in check_specs_by_asset.get(ak_str, []):
                    ck = AssetCheckKey(asset_key=ak, name=cn)
                    record = check_records.get(ck)
                    passed = None
                    check_meta: dict[str, Any] = {}
                    if record is not None:
                        if record.status == AssetCheckExecutionRecordStatus.SUCCEEDED:
                            passed = True
                        elif record.status == AssetCheckExecutionRecordStatus.FAILED:
                            passed = False
                        if record.evaluation and record.evaluation.metadata:
                            check_meta = _coerce_metadata(record.evaluation.metadata)
                    checks.append(
                        AssetCheckState(
                            check_name=cn,
                            passed=passed,
                            metadata=check_meta,
                        )
                    )

                assets.append(
                    AssetMaterializationState(
                        asset_key=ak_str,
                        last_materialized_at=mat_at,
                        dagster_run_id=run_id,
                        metadata=metadata,
                        checks=checks,
                    )
                )

            return PipelineAssetState(
                pipeline_code=pipeline_code,
                fetched_at=now,
                assets=assets,
            )
        except Exception:
            import logging

            logging.getLogger("dagflow.repository").warning(
                "Failed to collect asset state for pipeline %s",
                pipeline_code,
                exc_info=True,
            )
            return empty

    # ── Workbench (ad-hoc SQL) ──────────────────────────────

    def workbench_list_schemas(self) -> list[dict[str, Any]]:
        query = """
        select
            n.nspname as schema_name,
            count(c.relname)::int as table_count
        from pg_catalog.pg_namespace n
        join pg_catalog.pg_class c
            on c.relnamespace = n.oid
           and c.relkind in ('r', 'v', 'm', 'p')
        where n.nspname not in ('pg_catalog', 'information_schema', 'pg_toast')
          and n.nspname not like 'pg_temp_%'
          and n.nspname not like 'pg_toast_temp_%'
          and has_schema_privilege(current_user, n.nspname, 'USAGE')
        group by n.nspname
        order by n.nspname
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query)
            return [dict(row) for row in cursor.fetchall()]

    def workbench_list_tables(self, schema_name: str) -> list[dict[str, Any]]:
        query = """
        select
            c.relname as table_name,
            count(a.attnum)::int as column_count,
            case when c.relkind in ('r','p') then greatest(c.reltuples::bigint, 0) else null end
                as estimated_row_count
        from pg_catalog.pg_class c
        join pg_catalog.pg_namespace n on n.oid = c.relnamespace
        left join pg_catalog.pg_attribute a
            on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
        where n.nspname = %s
          and c.relkind in ('r', 'v', 'm', 'p')
          and has_table_privilege(current_user, c.oid, 'SELECT')
        group by c.relname, c.relkind, c.reltuples
        order by c.relname
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (schema_name,))
            return [dict(row) for row in cursor.fetchall()]

    def workbench_list_columns(self, schema_name: str, table_name: str) -> list[dict[str, Any]]:
        query = """
        select
            column_name,
            data_type,
            (is_nullable = 'YES') as is_nullable,
            column_default
        from information_schema.columns
        where table_schema = %s and table_name = %s
        order by ordinal_position
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (schema_name, table_name))
            return [dict(row) for row in cursor.fetchall()]

    # ── Approval mechanism ────────────────────────────────────────────

    def get_pending_approvals(self, run_id: str, pipeline_code: str) -> list[dict[str, Any]]:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            rows = conn.execute(
                """
                SELECT ar.*,
                       coalesce(
                           (SELECT json_agg(json_build_object(
                               'decision_id', ad.decision_id,
                               'level_number', ad.level_number,
                               'decided_by', ad.decided_by,
                               'decided_at', ad.decided_at,
                               'decision', ad.decision
                           ) ORDER BY ad.level_number)
                           FROM audit.approval_decisions ad
                           WHERE ad.approval_id = ar.approval_id),
                           '[]'::json
                       ) AS decisions
                  FROM audit.approval_requests ar
                 WHERE ar.run_id = %s::uuid
                   AND ar.pipeline_code = %s
                   AND ar.approval_status = 'pending_approval'
                 ORDER BY ar.requested_at DESC
                """,
                (run_id, pipeline_code),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_approval_history(self, run_id: str, pipeline_code: str) -> list[dict[str, Any]]:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            rows = conn.execute(
                """
                SELECT ar.*,
                       coalesce(
                           (SELECT json_agg(json_build_object(
                               'decision_id', ad.decision_id,
                               'level_number', ad.level_number,
                               'decided_by', ad.decided_by,
                               'decided_at', ad.decided_at,
                               'decision', ad.decision
                           ) ORDER BY ad.level_number)
                           FROM audit.approval_decisions ad
                           WHERE ad.approval_id = ar.approval_id),
                           '[]'::json
                       ) AS decisions
                  FROM audit.approval_requests ar
                 WHERE ar.run_id = %s::uuid
                   AND ar.pipeline_code = %s
                 ORDER BY ar.requested_at DESC
                """,
                (run_id, pipeline_code),
            ).fetchall()
        return [dict(r) for r in rows]

    def create_field_approval(
        self,
        pipeline_code: str,
        run_id: str,
        dataset_code: str,
        review_table: str,
        review_row_id: int,
        column_name: str,
        operation: str,
        old_value: str | None,
        new_value: str | None,
        reason: str | None,
        requested_by: str,
        levels_required: int,
        change_log_id: int | None = None,
    ) -> int:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                """
                SELECT audit.create_field_approval_request(
                    %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                ) AS approval_id
                """,
                (
                    run_id,
                    pipeline_code,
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
                    change_log_id,
                ),
            ).fetchone()
            conn.commit()
        return row["approval_id"]

    def create_row_approval(
        self,
        pipeline_code: str,
        run_id: str,
        dataset_code: str,
        review_table: str,
        review_row_id: int,
        operation: str,
        row_snapshot: dict[str, Any],
        reason: str | None,
        requested_by: str,
        levels_required: int,
    ) -> int:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                """
                SELECT audit.create_row_approval_request(
                    %s::uuid, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s
                ) AS approval_id
                """,
                (
                    run_id,
                    pipeline_code,
                    dataset_code,
                    review_table,
                    review_row_id,
                    operation,
                    Jsonb(row_snapshot),
                    reason,
                    requested_by,
                    levels_required,
                ),
            ).fetchone()
            conn.commit()
        return row["approval_id"]

    def update_row_approval_snapshot(
        self,
        pipeline_code: str,
        review_table: str,
        review_row_id: int,
        row_snapshot: dict[str, Any],
        requested_by: str,
    ) -> int | None:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                """
                SELECT audit.update_row_approval_snapshot(%s, %s, %s::jsonb, %s) AS approval_id
                """,
                (review_table, review_row_id, Jsonb(row_snapshot), requested_by),
            ).fetchone()
            conn.commit()
        return row["approval_id"]

    def invalidate_row_approvals(
        self, pipeline_code: str, review_table: str, review_row_id: int
    ) -> int:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                "SELECT audit.invalidate_row_approvals(%s, %s) AS cnt",
                (review_table, review_row_id),
            ).fetchone()
            conn.commit()
        return row["cnt"]

    def has_row_approval(
        self, pipeline_code: str, review_table: str, review_row_id: int
    ) -> int | None:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                "SELECT audit.has_row_approval(%s, %s) AS approval_id",
                (review_table, review_row_id),
            ).fetchone()
        return row["approval_id"]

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
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                """
                SELECT audit.create_action_approval_request(
                    %s::uuid, %s, %s, %s, %s, %s, %s
                ) AS approval_id
                """,
                (
                    run_id,
                    pipeline_code,
                    dataset_code,
                    operation,
                    reason,
                    requested_by,
                    levels_required,
                ),
            ).fetchone()
            conn.commit()
        return row["approval_id"]

    def get_approval_request_with_date(
        self, pipeline_code: str, approval_id: int
    ) -> dict[str, Any]:
        """One approval request, with the business date of the run it belongs to."""
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                """
                SELECT ar.approval_id, ar.run_id, ar.pipeline_code, ar.dataset_code,
                       ar.approval_type, ar.operation, ar.reason, ar.requested_by,
                       ar.approval_status, pr.business_date
                FROM audit.approval_requests ar
                LEFT JOIN observability.pipeline_runs pr ON pr.run_id = ar.run_id
                WHERE ar.approval_id = %s
                """,
                (approval_id,),
            ).fetchone()
        if row is None:
            raise LookupError(f"Approval request {approval_id} not found")
        return dict(row)

    def record_approval_decision(
        self, pipeline_code: str, approval_id: int, decided_by: str
    ) -> dict[str, Any]:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                "SELECT audit.record_approval_decision(%s, %s) AS result",
                (approval_id, decided_by),
            ).fetchone()
            conn.commit()
        import json as _json

        return _json.loads(row["result"]) if isinstance(row["result"], str) else dict(row["result"])

    def record_rejection_decision(
        self, pipeline_code: str, approval_id: int, decided_by: str, reason: str | None = None
    ) -> dict[str, Any]:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                "SELECT audit.record_rejection_decision(%s, %s, %s) AS result",
                (approval_id, decided_by, reason),
            ).fetchone()
            conn.commit()
        import json as _json

        return _json.loads(row["result"]) if isinstance(row["result"], str) else dict(row["result"])

    def revert_field_edit(
        self,
        review_table: str,
        row_id: int,
        column_name: str,
        old_value: str | None,
        reverted_by: str,
    ) -> None:
        if old_value is None:
            return
        self.apply_cell_edit(
            {
                "review_table": review_table,
                "row_id": row_id,
                "column_name": column_name,
                "new_value": old_value,
                "changed_by": reverted_by,
                "change_reason": "Approval rejected — reverting",
            }
        )

    def count_pending_approvals(self, run_id: str, pipeline_code: str) -> int:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                """
                SELECT count(*) AS cnt
                  FROM audit.approval_requests
                 WHERE run_id = %s::uuid
                   AND pipeline_code = %s
                   AND approval_status = 'pending_approval'
                """,
                (run_id, pipeline_code),
            ).fetchone()
        return int(row["cnt"])

    def get_row_editable_snapshot(
        self, pipeline_code: str, review_table: str, review_row_id: int, columns: list[str]
    ) -> dict[str, Any]:
        schema_name, table_name = review_table.split(".", maxsplit=1)
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            existing = conn.execute(
                "SELECT attname FROM pg_attribute "
                "WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped",
                (review_table,),
            ).fetchall()
        existing_names = {r["attname"] for r in existing}
        valid_cols = [c for c in columns if c in existing_names]
        if not valid_cols:
            return {}
        col_list = ", ".join(Identifier(c).as_string(None) for c in valid_cols)
        with db.connection() as conn:
            row = conn.execute(
                SQL("SELECT {} FROM {}.{} WHERE review_row_id = %s").format(
                    SQL(col_list),
                    Identifier(schema_name),
                    Identifier(table_name),
                ),
                (review_row_id,),
            ).fetchone()
        if row is None:
            return {}
        return {k: _to_json_safe(v) for k, v in dict(row).items()}

    def get_approval_request(self, pipeline_code: str, approval_id: int) -> dict[str, Any] | None:
        db = self._workflow_db(pipeline_code)
        with db.connection() as conn:
            row = conn.execute(
                "SELECT * FROM audit.approval_requests WHERE approval_id = %s",
                (approval_id,),
            ).fetchone()
        return dict(row) if row else None

    def workbench_execute(self, sql: str, limit: int) -> dict[str, Any]:
        import time as _time

        cleaned = sql.strip().rstrip(";").strip()
        wrapped = SQL("SELECT * FROM ({inner}) AS _wb LIMIT {cap}").format(
            inner=SQL(cleaned), cap=SQL(str(limit))
        )

        t0 = _time.monotonic()
        with self.database.connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SET TRANSACTION READ ONLY")
                cursor.execute(wrapped)
                rows = cursor.fetchall()
                col_names = [desc.name for desc in cursor.description] if cursor.description else []
            connection.rollback()
        elapsed_ms = round((_time.monotonic() - t0) * 1000)

        row_list = [[_to_json_safe(v) for v in row.values()] for row in rows]

        return {
            "columns": col_names,
            "rows": row_list,
            "row_count": len(rows),
            "truncated": len(rows) == limit,
            "execution_ms": elapsed_ms,
        }
