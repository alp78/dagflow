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
    resolve_pipeline_code,
    review_table_for_dataset,
    review_order_for_dataset,
    dataset_codes_for_pipeline,
    requires_approval_of,
)
from psycopg.sql import SQL, Identifier
from psycopg.types.json import Jsonb

from dagflow_api.db import Database
from dagflow_api.schemas import (
    DatasetApprovalBreakdown,
    DatasetChartPoint,
    DatasetColumnProfile,
    DatasetProfile,
    DatasetSnapshot,
    DatasetFocusSecurity,
    DatasetIssueCategoryCount,
    DatasetIssueSummary,
    DatasetMetric,
    DatasetMissingField,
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
    return {
        "baseline_file_path": str(row["baseline_file_path"]),
        "reviewed_file_path": str(row["reviewed_file_path"]),
        "audit_file_path": str(row["audit_file_path"]),
        "manifest_file_path": str(row["manifest_file_path"]),
    }

def _control_plane() -> ControlPlaneResource:
    settings = get_dagster_settings()
    return ControlPlaneResource(
        direct_database_url=settings.direct_database_url,
        export_root_dir=settings.export_root_dir,
        landing_root_dir=str(settings.resolved_landing_root_dir),
        edgar_identity=settings.edgar_identity,
        sec_13f_lookback_days=settings.sec_13f_lookback_days,
        sec_13f_filing_limit=settings.sec_13f_filing_limit,
        sec_security_focus_limit=settings.sec_security_focus_limit,
        openfigi_api_key=settings.openfigi_api_key,
        finnhub_api_key=settings.finnhub_api_key,
    )

def _to_float(value: Any) -> float:
    if value is None:
        return 0.0
    return float(value)

def _to_json_safe(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (int, float, bool, str)):
        return value
    from datetime import date as date_type, datetime as datetime_type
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT is_wipe_protected FROM control.action_registry WHERE action_name = %s AND is_active = true",
                (action_name,),
            )
            row = cursor.fetchone()
            is_wipe_protected = row["is_wipe_protected"] if row else False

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

    def list_pipelines(self) -> list[PipelineView]:
        query = """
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
            ps.last_business_date
        from control.pipeline_registry pr
        left join control.pipeline_state ps
            on ps.pipeline_code = pr.pipeline_code
        order by pr.pipeline_code
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()
        return [PipelineView.model_validate(row) for row in rows]

    def set_pipeline_enabled(
        self, pipeline_code: str, is_enabled: bool, changed_by: str
    ) -> dict[str, Any]:
        query = "select workflow.set_pipeline_enabled(%s, %s, %s) as payload"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (pipeline_code, is_enabled, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def get_issue_status_registry(self) -> list[dict[str, Any]]:
        query = "SELECT * FROM control.issue_status_registry ORDER BY sort_order"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query)
            return [dict(r) for r in cursor.fetchall()]

    def resolve_review_table(self, dataset_code: str) -> str:
        query = """
        select review_table_name
        from control.dataset_registry
        where dataset_code = %s
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (dataset_code,))
            row = cursor.fetchone()
        if row is None or row["last_run_id"] is None or row["last_business_date"] is None:
            parent = requires_approval_of(dataset_code)
            if parent:
                return self._current_review_selection(parent)
            return None
        return row

    def _relation_exists(self, relation_name: str) -> bool:
        query = "select to_regclass(%s) is not null as exists"
        with self.database.connection() as connection, connection.cursor() as cursor:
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
            if not self._relation_exists("marts.holdings"):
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

        with self.database.connection() as connection, connection.cursor() as cursor:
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
            int(row["review_row_id"])
            for row in rows
            if row.get("review_row_id") is not None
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, params)
            rows = list(cursor.fetchall())
        rows = self._attach_review_calculation_affected_columns(dataset_code, rows)
        return self._attach_child_edited_columns(dataset_code, rows)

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
            int(row["review_row_id"])
            for row in rows
            if row.get("review_row_id") is not None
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
            group by {fk_col}
            """
        ).format(
            fk_col=Identifier(fk_col),
            schema=Identifier(child_schema),
            tbl=Identifier(child_tbl),
        )
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (review_row_ids,))
            child_rows = cursor.fetchall()

        child_map: dict[int, list[str]] = {
            int(r["parent_row_id"]): list(r["edited_cols"] or [])
            for r in child_rows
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(created_query, (review_row_ids,))
            created_parents = {int(r["parent_row_id"]) for r in cursor.fetchall()}

        run_ids = list({row["run_id"] for row in rows if row.get("run_id") is not None})
        deleted_parents: set[int] = set()
        if run_ids:
            deleted_query = """
                select distinct new_value as parent_row_id
                from audit.change_log
                where column_name = '__row_deleted__'
                  and review_table = %s
                  and run_id = any(%s)
                  and new_value is not null
            """
            with self.database.connection() as connection, connection.cursor() as cursor:
                cursor.execute(deleted_query, (f"{child_schema}.{child_tbl}", run_ids))
                deleted_parents = {int(r["parent_row_id"]) for r in cursor.fetchall()}

        for row in rows:
            rid = int(row["review_row_id"]) if row.get("review_row_id") is not None else -1
            row["child_edited_columns"] = child_map.get(rid, [])
            row["has_created_children"] = rid in created_parents
            row["has_deleted_children"] = rid in deleted_parents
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
        with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (row_id,))
            row = cursor.fetchone()
        if row is None:
            raise KeyError(f"Review row {row_id} was not found in {review_table}")
        return row

    def ensure_run_not_exported(self, run_id: UUID) -> None:
        query = "SELECT status FROM observability.pipeline_runs WHERE run_id = %s"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id,))
            row = cursor.fetchone()
        if row is not None and row["status"] == "exported":
            raise PermissionError("This run has already been exported. Revert is not allowed.")

    def ensure_current_review_snapshot(
        self,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
    ) -> None:
        query = """
        select run_id, status
        from observability.pipeline_runs
        where run_id = %s
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id,))
            row = cursor.fetchone()
        if row is None:
            raise PermissionError(f"No pipeline run found for run_id {run_id}.")
        if row["status"] == "exported":
            raise PermissionError("This run has already been exported.")

    def ensure_holdings_review_unlocked(self, business_date: date, dataset_code: str = "shareholder_holdings") -> None:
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

    def apply_cell_edit(self, payload: dict[str, Any]) -> dict[str, Any]:
        row_context = self._review_row_context(payload["review_table"], payload["row_id"])
        self.ensure_current_review_snapshot(
            row_context["dataset_code"],
            row_context["run_id"],
            row_context["business_date"],
        )
        query = """
        select review.apply_cell_edit(%s::regclass, %s, %s, %s, %s, %s) as payload
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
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
        self.ensure_current_review_snapshot(
            row_context["dataset_code"],
            row_context["run_id"],
            row_context["business_date"],
        )
        query = """
        select review.apply_row_edit(%s::regclass, %s, %s::jsonb, %s, %s) as payload
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (review_table, row_id))
            row = cursor.fetchone()
        return row["payload"]

    def get_row_diff(self, review_table: str, row_id: int) -> dict[str, Any]:
        query = "select review.get_row_diff(%s::regclass, %s) as payload"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (review_table, row_id))
            row = cursor.fetchone()
        return row["payload"]

    def recalc_security(self, row_id: int, changed_by: str) -> dict[str, Any]:
        row_context = self._review_row_context("review.security_master_daily", row_id)
        self.ensure_current_review_snapshot(
            row_context["dataset_code"],
            row_context["run_id"],
            row_context["business_date"],
        )
        query = "select calc.recalc_security_review_fields(%s, %s) as payload"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (row_id, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def recalc_holding(self, row_id: int, changed_by: str) -> dict[str, Any]:
        row_context = self._review_row_context("review.shareholder_holdings_daily", row_id)
        self.ensure_current_review_snapshot(
            row_context["dataset_code"],
            row_context["run_id"],
            row_context["business_date"],
        )
        query = "select calc.recalc_holding_review_fields(%s, %s) as payload"
        with self.database.connection() as connection, connection.cursor() as cursor:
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
            "review.security_master_daily", security_review_row_id
        )
        self.ensure_current_review_snapshot(
            row_context["dataset_code"],
            row_context["run_id"],
            row_context["business_date"],
        )
        query = "SELECT review.add_holding_row(%s::bigint, %s, %s::numeric, %s::numeric, %s) AS payload"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (security_review_row_id, filer_name, shares_held_raw, market_value_raw, changed_by))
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
            "review.shareholder_holdings_daily", row_ids[0]
        )
        self.ensure_current_review_snapshot(
            row_context["dataset_code"],
            row_context["run_id"],
            row_context["business_date"],
        )
        query = "SELECT review.delete_holding_rows(%s::bigint[], %s::text) AS payload"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (row_ids, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def revert_all_edits(self, run_id: UUID, changed_by: str = "anonymous") -> dict[str, Any]:
        query = "select review.revert_all_edits(%s, %s) as payload"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id, changed_by))
            row = cursor.fetchone()
            connection.commit()
        return row["payload"]

    def call_workflow_action(self, function_name: str, payload: dict[str, Any]) -> dict[str, Any]:
        if function_name == "validate_dataset":
            self.ensure_current_review_snapshot(
                payload["dataset_code"],
                payload["run_id"],
                payload["business_date"],
            )
            if requires_approval_of(payload["dataset_code"]):
                self.ensure_holdings_review_unlocked(payload["business_date"], payload["dataset_code"])
        query = SQL("select workflow.{}(%s, %s, %s, %s, %s, %s) as payload").format(
            Identifier(function_name)
        )
        with self.database.connection() as connection, connection.cursor() as cursor:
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
        return row["payload"]

    def get_pipeline_execution_status(
        self,
        run_ids: list[UUID],
        relations_by_run_id: dict[UUID, str] | None = None,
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(run_query, (run_ids,))
            run_rows = cursor.fetchall()
            cursor.execute(step_query, (run_ids,))
            step_rows = cursor.fetchall()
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
                    "ended_at": run_snapshot.get("ended_at")
                    or export_registry_row["exported_at"],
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

    def get_export_artifact_path(self, run_id: UUID, artifact_name: str) -> Path:
        metadata_key = EXPORT_ARTIFACT_PATH_KEYS.get(artifact_name)
        if metadata_key is None:
            raise KeyError(f"Unsupported export artifact: {artifact_name}")

        query = """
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id,))
            row = cursor.fetchone()
            if row is None:
                cursor.execute(registry_query, (run_id,))
                row = cursor.fetchone()
                if row is None:
                    raise FileNotFoundError(
                        f"No export bundle metadata exists for run {run_id}"
                    )
                artifact_path = row[metadata_key]
            else:
                metadata = row["metadata"] or {}
                artifact_path = metadata.get(metadata_key)
        if not artifact_path:
            raise FileNotFoundError(
                f"Artifact {artifact_name} is not available for run {run_id}"
            )

        path = Path(str(artifact_path))
        if not path.exists():
            raise FileNotFoundError(f"Artifact path does not exist: {path}")
        return path

    @staticmethod
    def _export_root() -> Path:
        settings = get_dagster_settings()
        return settings.resolved_export_root_dir

    def list_audit_dates(self) -> list[dict[str, Any]]:
        export_root = self._export_root()
        if not export_root.exists():
            return []
        results: list[dict[str, Any]] = []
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
                    results.append({
                        "business_date": date_dir.name,
                        "storage_prefix": prefix_dir.name,
                        "bundle_count": bundle_count,
                    })
        return results

    def list_audit_bundles_for_date(
        self, business_date: str
    ) -> list[dict[str, Any]]:
        export_root = self._export_root()
        if not export_root.exists():
            return []
        results: list[dict[str, Any]] = []
        for prefix_dir in sorted(export_root.iterdir()):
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
                        files.append({
                            "name": f.name,
                            "size_bytes": stat.st_size,
                            "modified_at": datetime.fromtimestamp(stat.st_mtime, tz=UTC).isoformat(timespec="seconds"),
                        })
                results.append({
                    "run_id": run_dir.name,
                    "business_date": business_date,
                    "storage_prefix": prefix_dir.name,
                    "pipeline_code": manifest.get("pipeline_code", ""),
                    "generated_at": manifest.get("generated_at"),
                    "artifact_names": list(artifacts.keys()),
                    "row_counts": manifest.get("row_counts") or {},
                    "bundle_path": str(run_dir.relative_to(Path("/workspace"))) if str(run_dir).startswith("/workspace") else str(run_dir),
                    "files": files,
                })
        return results

    def delete_export_files_for_date(self, business_date: str) -> dict[str, Any]:
        export_root = self._export_root()
        deleted_count = 0
        for prefix_dir in sorted(export_root.iterdir()) if export_root.exists() else []:
            if not prefix_dir.is_dir():
                continue
            date_dir = prefix_dir / business_date
            if date_dir.is_dir():
                deleted_count += sum(1 for _ in date_dir.rglob("*") if _.is_file())
                shutil.rmtree(date_dir, ignore_errors=True)
        with self.database.connection() as conn, conn.cursor() as cur:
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
            cur.execute(
                """
                DELETE FROM observability.pipeline_step_runs
                WHERE run_id IN (
                    SELECT run_id FROM observability.pipeline_runs
                    WHERE business_date = %s
                ) AND step_group = 'validated_export'
                """,
                (business_date,),
            )
            conn.commit()
        try:
            from dagster import DagsterInstance
            with DagsterInstance.get() as instance:
                export_suffixes = ("_export", "__csv_export")
                export_keys = [
                    k for k in instance.all_asset_keys()
                    if any(k.to_user_string().endswith(s) for s in export_suffixes)
                ]
                if export_keys:
                    instance.wipe_assets(export_keys)
        except Exception as exc:
            import logging
            logging.getLogger("dagflow.repository").warning(
                "Dagster export asset wipe failed: %s", exc,
            )
        return {"business_date": business_date, "deleted_files": deleted_count}

    def _get_audit_manifest_with_dir(self, run_id: str) -> tuple[dict[str, Any], Path]:
        export_root = self._export_root()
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

    def get_review_actions_page(
        self,
        run_id: str,
        status_filter: str = "all",
        limit: int = 500,
        offset: int = 0,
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
        elif status_filter == "created":
            include_pending_issues = False
            include_originals = False
            extra_cl_filter = "AND EXISTS (SELECT 1 FROM audit.change_log cr WHERE cr.run_id = cl.run_id AND cr.row_pk = cl.row_pk AND cr.column_name = '__row_created__')"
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

        parts: list[str] = []
        params: list[Any] = []

        if include_pending_issues:
            parts.append("""
            SELECT
                rdi.review_row_id::text,
                coalesce(rdi.offending_columns[1], rdi.corrected_columns[1]) as column_name,
                rdi.issue_code, rdi.issue_status,
                rdi.row_snapshot ->> coalesce(rdi.offending_columns[1], rdi.corrected_columns[1], '') as column_value,
                NULL::text as status,
                rdi.created_by as changed_by, rdi.created_at::text as changed_at,
                rdi.review_table, rdi.business_date::text,
                rdi.pipeline_code, rdi.dataset_code, rdi.run_id::text,
                NULL::text as change_reason
            FROM audit.review_data_issues rdi
            WHERE rdi.run_id = %s::uuid AND rdi.issue_status = 'pending_correction'
            """)
            params.append(run_id)

        if include_originals:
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
                    coalesce(
                        CASE cl.review_table
                            WHEN 'review.security_master_daily' THEN
                                (SELECT s.created_at FROM review.security_master_daily s WHERE s.review_row_id = cl.row_pk::bigint)
                            WHEN 'review.shareholder_holdings_daily' THEN
                                (SELECT h.created_at FROM review.shareholder_holdings_daily h WHERE h.review_row_id = cl.row_pk::bigint)
                        END,
                        cl.changed_at
                    )::text as changed_at,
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
                  {extra_cl_filter} {corr_filter}
                ORDER BY cl.review_table, cl.row_pk, cl.column_name, cl.changed_at ASC
            ) _originals
            """)
            params.append(run_id)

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
            WHERE cl.run_id = %s::uuid AND left(cl.column_name, 2) <> '__' {extra_cl_filter} {corr_filter}
            """)
            params.append(run_id)

        if include_sentinels:
            sentinel_filter = extra_cl_filter if status_filter == "deleted" else ""
            if status_filter == "created":
                sentinel_filter = "AND column_name = '__row_created__'"
            parts.append(f"""
            SELECT
                cl.row_pk as review_row_id,
                NULL as column_name,
                CASE cl.column_name
                    WHEN '__row_created__' THEN 'row_created'
                    WHEN '__row_deleted__' THEN 'row_deleted'
                END as issue_code,
                CASE cl.column_name
                    WHEN '__row_created__' THEN 'created'
                    WHEN '__row_deleted__' THEN 'deleted'
                END as issue_status,
                coalesce(cl.new_value, cl.old_value) as column_value,
                cl.status,
                cl.changed_by, cl.changed_at::text,
                cl.review_table, cl.business_date::text,
                cl.pipeline_code, cl.dataset_code, cl.run_id::text,
                cl.change_reason
            FROM audit.change_log cl
            WHERE cl.run_id = %s::uuid AND left(cl.column_name, 2) = '__' {sentinel_filter}
            """)
            params.append(run_id)

        if not parts:
            return {"run_id": run_id, "artifact_key": f"review_actions_{status_filter}",
                    "columns": [], "rows": [], "total_row_count": 0, "offset": offset, "limit": limit}

        base_query = f"SELECT * FROM ({' UNION ALL '.join(parts)}) unified ORDER BY review_row_id ASC, changed_at ASC"

        count_query = f"SELECT count(*) AS cnt FROM ({base_query}) _c"
        data_query = f"{base_query} LIMIT %s OFFSET %s"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(count_query, params)
            total = cursor.fetchone()["cnt"]
            cursor.execute(data_query, params + [limit, offset])
            rows_raw = cursor.fetchall()

        columns = [
            "review_row_id", "column_name", "issue_code", "issue_status",
            "column_value", "status", "changed_by", "changed_at",
            "review_table", "business_date",
            "pipeline_code", "dataset_code", "run_id",
            "change_reason",
        ]
        rows = [[str(r[c]) if r[c] is not None else None for c in columns] for r in rows_raw]

        return {
            "run_id": run_id,
            "artifact_key": f"review_actions_{status_filter}",
            "columns": columns,
            "rows": rows,
            "total_row_count": total,
            "offset": offset,
            "limit": limit,
        }

    def get_pipeline_metrics(self, run_id: str) -> list[dict[str, Any]]:
        query = """
        SELECT asset_group, asset_name, metric_name, metric_value,
               row_count, measured_at, metadata
        FROM observability.pipeline_asset_metrics
        WHERE run_id = %s::uuid
        ORDER BY measured_at
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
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

    def get_pipeline_steps(self, run_id: str) -> list[dict[str, Any]]:
        query = """
        SELECT step_key, step_label, step_group, sort_order,
               status, started_at, ended_at, metadata
        FROM observability.pipeline_step_runs
        WHERE run_id = %s::uuid
        ORDER BY sort_order, started_at
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id,))
            rows = cursor.fetchall()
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
            if r["started_at"] and r["ended_at"]:
                duration = round((r["ended_at"] - r["started_at"]).total_seconds(), 2)
            results.append({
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
            })
        return results

    def get_workflow_events(self, run_id: str) -> list[dict[str, Any]]:
        query = """
        SELECT pipeline_code, dataset_code, run_id, business_date,
               action_name, action_status, actor, notes,
               event_payload, created_at, is_wipe_protected
        FROM audit.workflow_events
        WHERE run_id = %s::uuid
        ORDER BY created_at
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id,))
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

    def get_row_action_counts(self, run_id: str) -> dict[str, int]:
        query = """
        SELECT
            count(distinct review_row_id) filter (where issue_status = 'corrected') as corrected,
            count(distinct review_row_id) filter (where issue_status = 'pending_correction') as pending
        FROM audit.review_data_issues
        WHERE run_id = %s::uuid
        """
        cl_query = """
        SELECT
            count(distinct row_pk) filter (where column_name = '__row_created__') as created,
            count(distinct row_pk) filter (where column_name = '__row_deleted__') as deleted,
            count(distinct row_pk) filter (where left(column_name, 2) <> '__') as superseded,
            count(*) filter (where status = 'valid') as valid,
            count(*) filter (where status = 'invalid') as invalid
        FROM audit.change_log
        WHERE run_id = %s::uuid
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id,))
            issue_row = cursor.fetchone()
            cursor.execute(cl_query, (run_id,))
            cl_row = cursor.fetchone()
        return {
            "pending": issue_row["pending"] if issue_row else 0,
            "corrected": issue_row["corrected"] if issue_row else 0,
            "superseded": cl_row["superseded"] if cl_row else 0,
            "created": cl_row["created"] if cl_row else 0,
            "deleted": cl_row["deleted"] if cl_row else 0,
            "valid": cl_row["valid"] if cl_row else 0,
            "invalid": cl_row["invalid"] if cl_row else 0,
        }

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
        artifact_path = self._resolve_artifact_path(
            artifacts[artifact_key]["path"], manifest_dir
        )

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
            rows.append(
                [_to_json_safe(sliced.column(c)[i].as_py()) for c in range(len(columns))]
            )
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
        with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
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

    def reset_legacy_runs(self, actor: str, notes: str | None) -> dict[str, Any]:
        query = "select workflow.reset_demo_runs(%s, %s) as payload"
        with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (pipeline_code,))
            return cursor.fetchone()

    def _list_focus_securities(self, dataset_code: str) -> list[DatasetFocusSecurity]:
        holdings_state = self._get_pipeline_state(resolve_pipeline_code(dataset_code))
        if not holdings_state or holdings_state["last_run_id"] is None:
            return []

        query = """
        select
            h.security_review_row_id as review_row_id,
            h.security_identifier as ticker,
            max(coalesce(s.issuer_name, h.security_name, h.security_identifier)) as issuer_name,
            count(*)::int as holder_count
        from review.shareholder_holdings_daily h
        left join review.security_master_daily s
            on s.review_row_id = h.security_review_row_id
        where h.run_id = %s
          and h.security_review_row_id is not null
        group by h.security_review_row_id, h.security_identifier
        order by count(*) desc, h.security_identifier
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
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

        if dataset_code == "security_master":
            return self._get_security_snapshot(
                focus_securities=focus_securities,
                default_focus_security_review_row_id=default_focus_security_review_row_id,
            )
        if dataset_code == "shareholder_holdings":
            return self._get_holdings_snapshot(
                focus_securities=focus_securities,
                default_focus_security_review_row_id=default_focus_security_review_row_id,
            )
        raise ValueError(f"Unsupported dataset: {dataset_code}")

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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (state["last_run_id"],))
            rows = list(cursor.fetchall())

        total_rows = len(rows)
        exchange_counter = Counter((row["exchange"] or "Unknown") for row in rows)

        missing_shares = sum(
            1
            for row in rows
            if row["shares_outstanding_raw"] in (None, 0)
        )
        missing_free_float = sum(
            1
            for row in rows
            if row["free_float_pct_raw"] in (None, 0)
        )
        missing_investability = sum(
            1
            for row in rows
            if row["investability_factor_raw"] in (None, 0)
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (state["last_run_id"],))
            rows = list(cursor.fetchall())

        total_rows = len(rows)
        securities = {row["security_identifier"] for row in rows if row["security_identifier"]}
        filers = {row["filer_name"] for row in rows if row["filer_name"]}
        security_counter = Counter(
            (row["security_identifier"] or "Unknown") for row in rows
        )

        missing_shares = sum(
            1
            for row in rows
            if row["shares_held"] in (None, 0)
        )
        missing_market_value = sum(
            1
            for row in rows
            if row["market_value"] in (None, 0)
        )
        missing_price = sum(
            1
            for row in rows
            if row["derived_price_per_share"] in (None, 0)
        )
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

    def get_failure_rows(self, run_id: UUID) -> list[dict[str, Any]]:
        query = "select * from query_api.fn_run_failure_rows(%s)"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (run_id,))
            return list(cursor.fetchall())

    def get_lineage_trace(self, row_hash: str) -> list[dict[str, Any]]:
        query = "select * from query_api.fn_row_lineage_trace(%s)"
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (row_hash,))
            return list(cursor.fetchall())

    def get_review_data_issues(
        self,
        dataset_code: str,
        run_id: UUID,
    ) -> list[dict[str, Any]]:
        query = "select * from query_api.fn_review_data_issues(%s, %s)"
        with self.database.connection() as connection, connection.cursor() as cursor:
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

        params: tuple[UUID, ...] = (run_id, run_id) if dataset_code == "security_master" else (run_id,)
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, params)
            return list(cursor.fetchall())

    def get_security_shareholder_breakdown(
        self, security_review_row_id: int
    ) -> list[dict[str, Any]]:
        if not self._relation_exists("marts.holdings"):
            query = "select * from query_api.fn_security_shareholder_breakdown(%s)"
            with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (security_review_row_id,))
            return list(cursor.fetchall())

    def get_security_holder_valuations(
        self, security_review_row_id: int
    ) -> list[dict[str, Any]]:
        if not self._relation_exists("marts.holdings"):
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
            with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (security_review_row_id,))
            return list(cursor.fetchall())

    def get_security_holdings_unified(
        self, security_review_row_id: int
    ) -> list[dict[str, Any]]:
        if not self._relation_exists("marts.holdings"):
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
                coalesce(h.edited_cells ? 'shares_held_raw', false) as shares_held_manually_edited,
                array[]::text[] as calculation_affected_columns
            from review.shareholder_holdings_daily h
            where h.security_review_row_id = %s
            order by
                h.reviewed_market_value_raw desc nulls last,
                h.filer_name
            """
            with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (security_review_row_id,))
            return list(cursor.fetchall())

    def get_current_pipeline_run(self, pipeline_code: str) -> dict[str, Any]:
        query = """
        SELECT last_run_id, last_business_date
        FROM control.pipeline_state
        WHERE pipeline_code = %s
        """
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (pipeline_code,))
            row = cursor.fetchone()
        if row is None:
            raise KeyError(f"No pipeline state found for pipeline_code={pipeline_code!r}")
        return dict(row)

    def get_holding_peer_holders(self, holding_review_row_id: int) -> list[dict[str, Any]]:
        if not self._relation_exists("marts.holdings"):
            query = "select * from query_api.fn_holding_peer_holders(%s)"
            with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (holding_review_row_id,))
            return list(cursor.fetchall())

    def get_filer_portfolio_snapshot(self, holding_review_row_id: int) -> list[dict[str, Any]]:
        if not self._relation_exists("marts.holdings"):
            query = "select * from query_api.fn_filer_portfolio_snapshot(%s)"
            with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
            cursor.execute(query, (holding_review_row_id,))
            return list(cursor.fetchall())

    def get_filer_weight_bands(self, holding_review_row_id: int) -> list[dict[str, Any]]:
        if not self._relation_exists("marts.holdings"):
            query = "select * from query_api.fn_filer_weight_bands(%s)"
            with self.database.connection() as connection, connection.cursor() as cursor:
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
        with self.database.connection() as connection, connection.cursor() as cursor:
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
        schema_name, table_name = review_table.split(".", 1) if "." in review_table else ("public", review_table)

        with self.database.connection() as connection, connection.cursor() as cursor:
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
                agg_parts.append(psql.SQL(
                    "sum(case when {c} is null then 1 else 0 end) as {null_alias}, "
                    "count(distinct {c}) as {dist_alias}"
                ).format(
                    c=ci,
                    null_alias=psql.Identifier(f"null_{col}"),
                    dist_alias=psql.Identifier(f"dist_{col}"),
                ))

            agg_query = psql.SQL(
                "select count(*) as total_rows, {aggs} from {tbl} where run_id = %s"
            ).format(
                aggs=psql.SQL(", ").join(agg_parts),
                tbl=table_id,
            )
            cursor.execute(agg_query, (run_id,))
            agg_row = cursor.fetchone()
            total_rows = int(agg_row["total_rows"]) if agg_row else 0

            sample_query = psql.SQL("select * from {tbl} where run_id = %s limit 1").format(tbl=table_id)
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
                completeness = ((total_rows - null_count) / total_rows * 100) if total_rows > 0 else 0.0
                sample_val = None
                if sample_row and sample_row.get(col) is not None:
                    sample_val = str(sample_row[col])[:120]

                columns.append(DatasetColumnProfile(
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
                ))

            approval_query = psql.SQL(
                "select coalesce(approval_state, 'unknown') as state, count(*)::int as cnt "
                "from {tbl} where run_id = %s group by approval_state order by cnt desc"
            ).format(tbl=table_id)
            cursor.execute(approval_query, (run_id,))
            approval_rows = list(cursor.fetchall())
            approval_breakdown = [
                DatasetApprovalBreakdown(state=r["state"], count=r["cnt"])
                for r in approval_rows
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

    def get_pipeline_asset_state(self, pipeline_code: str) -> "PipelineAssetState":
        from dagflow_api.schemas import (
            AssetCheckState,
            AssetMaterializationState,
            PipelineAssetState,
        )

        now = datetime.now(UTC)
        empty = PipelineAssetState(pipeline_code=pipeline_code, fetched_at=now)

        check_specs_by_asset: dict[str, list[str]] = {
            "security_shareholder__source_capture": ["rows_loaded"],
            "security_shareholder__review_snapshot": [
                "review_rows_published",
                "review_data_issues_scanned",
            ],
            "security_shareholder__csv_export": ["csv_written"],
        }

        try:
            from dagster import AssetCheckKey, AssetKey, DagsterInstance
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
                    check_records = instance.event_log_storage.get_latest_asset_check_execution_by_key(
                        all_check_keys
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
                    checks.append(AssetCheckState(
                        check_name=cn,
                        passed=passed,
                        metadata=check_meta,
                    ))

                assets.append(AssetMaterializationState(
                    asset_key=ak_str,
                    last_materialized_at=mat_at,
                    dagster_run_id=run_id,
                    metadata=metadata,
                    checks=checks,
                ))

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
        left join pg_catalog.pg_class c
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

    def workbench_execute(self, sql: str, limit: int) -> dict[str, Any]:
        import time as _time

        cleaned = sql.strip().rstrip(";").strip()
        wrapped = SQL(
            "SELECT * FROM ({inner}) AS _wb LIMIT {cap}"
        ).format(inner=SQL(cleaned), cap=SQL(str(limit)))

        t0 = _time.monotonic()
        with self.database.connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SET TRANSACTION READ ONLY")
                cursor.execute(wrapped)
                rows = cursor.fetchall()
                col_names = [desc.name for desc in cursor.description] if cursor.description else []
            connection.rollback()
        elapsed_ms = round((_time.monotonic() - t0) * 1000)

        row_list = [
            [_to_json_safe(v) for v in row.values()]
            for row in rows
        ]

        return {
            "columns": col_names,
            "rows": row_list,
            "row_count": len(rows),
            "truncated": len(rows) == limit,
            "execution_ms": elapsed_ms,
        }
