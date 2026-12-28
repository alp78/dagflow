from __future__ import annotations

import logging
import re
from collections.abc import Iterable
from datetime import date
from decimal import Decimal
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query

if TYPE_CHECKING:
    import pymssql
    from dagflow_dagster.resources import ControlPlaneResource
    from dagflow_dagster.warehouse import WarehouseClient

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/warehouse", tags=["warehouse"])

IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


DOMAIN_TABLES: dict[str, dict[str, Any]] = {
    "securities": {
        "label": "Securities",
        "table": "securities",
        "dataset_code": "security_master",
        "business_key": "ticker",
        "match_columns": ["business_date", "universe_code", "cik"],
        "search_columns": ["ticker", "cik", "issuer_name", "exchange", "source_record_id"],
        "compare_columns": [
            "ticker",
            "issuer_name",
            "exchange",
            "shares_outstanding_raw",
            "free_float_pct_raw",
            "investability_factor_raw",
            "free_float_shares",
            "investable_shares",
            "review_materiality_score",
            "source_record_id",
        ],
        "summary_columns": ["ticker", "cik", "issuer_name", "exchange"],
        "sort_columns": [
            "business_date",
            "ticker",
            "cik",
            "issuer_name",
            "exchange",
            "shares_outstanding_raw",
            "free_float_pct_raw",
            "investability_factor_raw",
            "free_float_shares",
            "investable_shares",
            "review_materiality_score",
            "version_source",
            "approval_state",
            "manual_edit_count",
            "valid_from",
            "is_current",
        ],
        "default_sort": "ticker",
    },
    "holdings": {
        "label": "Holdings",
        "table": "holdings",
        "dataset_code": "shareholder_holdings",
        "business_key": "security_identifier",
        "match_columns": ["business_date", "universe_code", "holding_id"],
        "search_columns": [
            "security_identifier",
            "security_name",
            "cusip",
            "filer_cik",
            "filer_name",
            "accession_number",
            "source_record_id",
        ],
        "compare_columns": [
            "accession_number",
            "filer_cik",
            "filer_name",
            "security_identifier",
            "security_name",
            "cusip",
            "shares_held_raw",
            "reviewed_market_value_raw",
            "shares_outstanding_raw",
            "derived_price_per_share",
            "holding_pct_of_outstanding",
            "portfolio_weight",
            "is_deleted",
            "source_record_id",
        ],
        "summary_columns": [
            "security_identifier",
            "security_name",
            "filer_name",
            "filer_cik",
            "accession_number",
        ],
        "sort_columns": [
            "business_date",
            "security_identifier",
            "security_name",
            "filer_name",
            "filer_cik",
            "shares_held_raw",
            "reviewed_market_value_raw",
            "holding_pct_of_outstanding",
            "portfolio_weight",
            "is_deleted",
            "version_source",
            "approval_state",
            "manual_edit_count",
            "valid_from",
            "is_current",
        ],
        "default_sort": "security_identifier",
    },
}

AUDIT_ARTIFACTS: dict[str, dict[str, Any]] = {
    "pipeline_runs": {
        "label": "Pipeline Runs",
        "default_sort": "recorded_at",
        "search_columns": ["run_id", "universe_code", "status", "metadata"],
    },
    "pipeline_steps": {
        "label": "Pipeline Steps",
        "default_sort": "recorded_at",
        "search_columns": ["run_id", "step_key", "step_label", "status", "metadata"],
    },
    "change_log": {
        "label": "Change Log",
        "default_sort": "changed_at",
        "search_columns": [
            "run_id",
            "universe_code",
            "review_table",
            "column_name",
            "old_value",
            "new_value",
            "changed_by",
        ],
    },
    "approval_requests": {
        "label": "Approval Requests",
        "default_sort": "recorded_at",
        "search_columns": [
            "approval_id",
            "run_id",
            "universe_code",
            "approval_type",
            "column_name",
            "operation",
            "old_value",
            "new_value",
            "requested_by",
            "approval_status",
        ],
    },
    "approval_decisions": {
        "label": "Approval Decisions",
        "default_sort": "decided_at",
        "search_columns": ["approval_id", "decided_by", "decision", "reason"],
    },
    "data_quality_issues": {
        "label": "Data Quality Issues",
        "default_sort": "detected_at",
        "search_columns": [
            "run_id",
            "review_table",
            "column_name",
            "issue_type",
            "severity",
            "status",
        ],
    },
    "export_bundles": {
        "label": "Export Bundles",
        "default_sort": "exported_at",
        "search_columns": ["run_id", "universe_code", "bundle_path", "row_counts", "exported_by"],
    },
}


def _wh() -> WarehouseClient:
    from dagflow_dagster.resources import build_resources

    control_plane = cast("ControlPlaneResource", build_resources()["control_plane"])
    wh = control_plane._warehouse_client
    if wh is None:
        raise HTTPException(503, detail="Warehouse not configured")
    return wh


def _connect_warehouse() -> pymssql.Connection[pymssql.DictRow]:
    import pymssql

    wh = _wh()
    return pymssql.connect(
        server=wh._host,
        port=str(wh._port),
        user=wh._user,
        password=wh._password,
        database=wh._database,
        as_dict=True,
    )


def _ident(name: str) -> str:
    if not IDENTIFIER_RE.match(name):
        raise HTTPException(400, detail=f"Invalid warehouse identifier: {name!r}")
    return f"[{name}]"


def _clean_value(value: Any) -> Any:
    from datetime import date as date_type
    from datetime import datetime

    if isinstance(value, (datetime, date_type)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, list):
        return [_clean_value(item) for item in value]
    if isinstance(value, dict):
        return {k: _clean_value(v) for k, v in value.items()}
    return value


def _clean_row(row: dict[str, Any]) -> dict[str, Any]:
    return {k: _clean_value(v) for k, v in row.items()}


def _table_exists(conn: Any, schema: str, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT 1 AS found FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
            (schema, table),
        )
        return cur.fetchone() is not None


def _schema_exists(conn: Any, schema: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 AS found FROM sys.schemas WHERE name = %s", (schema,))
        return cur.fetchone() is not None


def _columns_for(conn: Any, schema: str, table: str) -> list[str]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COLUMN_NAME AS column_name FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s ORDER BY ORDINAL_POSITION",
            (schema, table),
        )
        return [str(row["column_name"]) for row in cur.fetchall()]


def _audit_tables(conn: Any) -> list[dict[str, Any]]:
    tables: list[dict[str, Any]] = []
    for key, cfg in AUDIT_ARTIFACTS.items():
        if _table_exists(conn, "audit", key):
            tables.append(
                {
                    "artifact": key,
                    "label": cfg["label"],
                    "columns": _columns_for(conn, "audit", key),
                }
            )
    return tables


def _split_pipeline_codes(raw: str | None) -> list[str]:
    if not raw:
        return []
    return [part.strip() for part in raw.split(",") if part.strip()]


def _sort_dir(value: str) -> str:
    return "DESC" if value.lower() == "desc" else "ASC"


def _order_clause(sort_by: str, sort_dir: str, allowed: Iterable[str], fallback: str) -> str:
    allowed_set = set(allowed)
    selected = sort_by if sort_by in allowed_set else fallback
    direction = _sort_dir(sort_dir)
    return f"{_ident(selected)} {direction}"


def _where_for_domain(
    cfg: dict[str, Any],
    business_date: date | None,
    version_source: str,
    universe_code: str,
    search: str,
) -> tuple[list[str], list[Any]]:
    conditions = ["pipeline_code = %s"]
    params: list[Any] = []
    if business_date:
        conditions.append("business_date = %s")
        params.append(business_date)
    if version_source:
        conditions.append("version_source = %s")
        params.append(version_source)
    if universe_code:
        conditions.append("universe_code = %s")
        params.append(universe_code)
    if search:
        search_conditions = [f"{_ident(col)} LIKE %s" for col in cfg["search_columns"]]
        conditions.append("(" + " OR ".join(search_conditions) + ")")
        params.extend([f"%{search}%"] * len(search_conditions))
    return conditions, params


def _available_dates(conn: Any, pipeline_code: str) -> list[dict[str, Any]]:
    if not IDENTIFIER_RE.match(pipeline_code) or not _schema_exists(conn, pipeline_code):
        return []

    table_type = "securities" if _table_exists(conn, pipeline_code, "securities") else ""
    if not table_type and _table_exists(conn, pipeline_code, "holdings"):
        table_type = "holdings"
    if not table_type:
        return []

    table = DOMAIN_TABLES[table_type]["table"]
    distinct_col = "cik" if table_type == "securities" else "holding_id"
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT business_date, "
            f"  COUNT(*) AS version_row_count, "
            f"  COUNT(DISTINCT {_ident(distinct_col)}) AS security_count, "
            f"  COUNT(DISTINCT universe_code) AS universe_count, "
            f"  1 AS is_ready "
            f"FROM {_ident(pipeline_code)}.{_ident(table)} "
            f"WHERE pipeline_code = %s AND is_current = 1 "
            f"GROUP BY business_date "
            f"ORDER BY business_date DESC",
            (pipeline_code,),
        )
        return [_clean_row(dict(r)) for r in cur.fetchall()]


@router.get("/catalog")
def warehouse_catalog(pipeline_code: str | None = Query(default=None)) -> dict[str, Any]:
    requested_codes = _split_pipeline_codes(pipeline_code)
    conn = _connect_warehouse()
    try:
        if not requested_codes:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT name FROM sys.schemas "
                    "WHERE name NOT IN ('dbo','guest','INFORMATION_SCHEMA','sys','audit') "
                    "ORDER BY name"
                )
                requested_codes = [str(row["name"]) for row in cur.fetchall()]

        pipelines: list[dict[str, Any]] = []
        for code in requested_codes:
            entry: dict[str, Any] = {
                "pipeline_code": code,
                "supported": False,
                "tables": [],
                "available_dates": [],
                "warnings": [],
            }
            if not IDENTIFIER_RE.match(code):
                entry["warnings"].append("Invalid warehouse schema identifier.")
                pipelines.append(entry)
                continue
            if not _schema_exists(conn, code):
                entry["warnings"].append("Warehouse schema not found.")
                pipelines.append(entry)
                continue

            for table_type, cfg in DOMAIN_TABLES.items():
                table_name = str(cfg["table"])
                if _table_exists(conn, code, table_name):
                    cols = _columns_for(conn, code, table_name)
                    with conn.cursor() as cur:
                        relation = f"{_ident(code)}.{_ident(table_name)}"
                        cur.execute(
                            f"SELECT COUNT(*) AS row_count FROM {relation} "
                            "WHERE pipeline_code = %s",
                            (code,),
                        )
                        count_row = cur.fetchone() or {"row_count": 0}
                    entry["tables"].append(
                        {
                            "table_type": table_type,
                            "table_name": table_name,
                            "label": cfg["label"],
                            "dataset_code": cfg["dataset_code"],
                            "row_count": int(cast("int | None", count_row["row_count"]) or 0),
                            "columns": cols,
                        }
                    )

            entry["supported"] = len(entry["tables"]) > 0
            if entry["supported"]:
                entry["available_dates"] = _available_dates(conn, code)
            else:
                entry["warnings"].append("No supported warehouse domain tables found.")
            pipelines.append(entry)

        return {"pipelines": pipelines, "audit_tables": _audit_tables(conn)}
    finally:
        conn.close()


@router.get("/dates")
def list_dates(pipeline_code: str = Query(...)) -> list[dict[str, Any]]:
    conn = _connect_warehouse()
    try:
        return _available_dates(conn, pipeline_code)
    finally:
        conn.close()


def _list_domain_rows(
    table_type: str,
    pipeline_code: str,
    business_date: date | None,
    version_source: str,
    universe_code: str,
    search: str,
    limit: int,
    offset: int,
    sort_by: str,
    sort_dir: str,
) -> dict[str, Any]:
    if table_type not in DOMAIN_TABLES:
        raise HTTPException(400, detail=f"Unknown warehouse table type: {table_type}")
    cfg = DOMAIN_TABLES[table_type]
    table = str(cfg["table"])
    conn = _connect_warehouse()
    try:
        if not _table_exists(conn, pipeline_code, table):
            return {"rows": [], "total": 0, "limit": limit, "offset": offset, "columns": []}

        conditions, params = _where_for_domain(
            cfg, business_date, version_source, universe_code, search
        )
        where = " AND ".join(conditions)
        order_by = _order_clause(sort_by, sort_dir, cfg["sort_columns"], cfg["default_sort"])

        query_params = [pipeline_code, *params, offset, limit]
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT * FROM {_ident(pipeline_code)}.{_ident(table)} "
                f"WHERE {where} "
                f"ORDER BY {order_by} "
                f"OFFSET %s ROWS FETCH NEXT %s ROWS ONLY",
                tuple(query_params),
            )
            rows = [_clean_row(dict(r)) for r in cur.fetchall()]

            cur.execute(
                f"SELECT COUNT(*) AS cnt FROM {_ident(pipeline_code)}.{_ident(table)} "
                f"WHERE {where}",
                (pipeline_code, *params),
            )
            total = int(cast("int | None", (cur.fetchone() or {"cnt": 0})["cnt"]) or 0)

        return {
            "rows": rows,
            "total": total,
            "limit": limit,
            "offset": offset,
            "sort_by": sort_by if sort_by in cfg["sort_columns"] else cfg["default_sort"],
            "sort_dir": _sort_dir(sort_dir).lower(),
            "columns": _columns_for(conn, pipeline_code, table),
        }
    finally:
        conn.close()


@router.get("/securities")
def list_securities(
    pipeline_code: str = Query(...),
    business_date: date | None = Query(default=None),
    version_source: str = Query(default=""),
    universe_code: str = Query(default=""),
    ticker: str = Query(default=""),
    limit: int = Query(default=500, ge=1, le=5000),
    offset: int = Query(default=0, ge=0),
    sort_by: str = Query(default="ticker"),
    sort_dir: str = Query(default="asc"),
) -> dict[str, Any]:
    return _list_domain_rows(
        "securities",
        pipeline_code,
        business_date,
        version_source,
        universe_code,
        ticker,
        limit,
        offset,
        sort_by,
        sort_dir,
    )


@router.get("/holdings")
def list_holdings(
    pipeline_code: str = Query(...),
    business_date: date | None = Query(default=None),
    version_source: str = Query(default=""),
    universe_code: str = Query(default=""),
    security_identifier: str = Query(default=""),
    limit: int = Query(default=500, ge=1, le=5000),
    offset: int = Query(default=0, ge=0),
    sort_by: str = Query(default="security_identifier"),
    sort_dir: str = Query(default="asc"),
) -> dict[str, Any]:
    return _list_domain_rows(
        "holdings",
        pipeline_code,
        business_date,
        version_source,
        universe_code,
        security_identifier,
        limit,
        offset,
        sort_by,
        sort_dir,
    )


@router.get("/history/{ticker}")
def security_history(
    ticker: str,
    pipeline_code: str = Query(...),
    business_date: date | None = Query(default=None),
) -> list[dict[str, Any]]:
    conn = _connect_warehouse()
    try:
        if not _table_exists(conn, pipeline_code, "securities"):
            return []
        conditions = ["ticker = %s", "pipeline_code = %s"]
        params: list[Any] = [ticker, pipeline_code]
        if business_date:
            conditions.append("business_date = %s")
            params.append(business_date)

        where = " AND ".join(conditions)
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT * FROM {_ident(pipeline_code)}.[securities] WHERE {where} "
                "ORDER BY business_date, version_source, valid_from",
                tuple(params),
            )
            return [_clean_row(dict(r)) for r in cur.fetchall()]
    finally:
        conn.close()


def _values_differ(left: Any, right: Any) -> bool:
    return left != right


def _change_operation(row: dict[str, Any], cfg: dict[str, Any]) -> str:
    ingestion_present = row.get("i__present") is not None
    review_present = row.get("r__present") is not None
    if not ingestion_present and review_present:
        return "created"
    if ingestion_present and not review_present:
        return "missing_review"
    if cfg["table"] == "holdings" and not row.get("i_is_deleted") and row.get("r_is_deleted"):
        return "deleted"
    return "modified"


def _diff_row(row: dict[str, Any], table_type: str, cfg: dict[str, Any]) -> dict[str, Any] | None:
    operation = _change_operation(row, cfg)
    if operation == "missing_review":
        return None

    changed_fields: list[dict[str, Any]] = []
    for col in cfg["compare_columns"]:
        ingestion = row.get(f"i_{col}")
        review = row.get(f"r_{col}")
        if operation in {"created", "missing_review"} or _values_differ(ingestion, review):
            changed_fields.append(
                {
                    "column": col,
                    "ingestion": _clean_value(ingestion),
                    "review": _clean_value(review),
                }
            )

    if operation == "modified" and not changed_fields:
        return None

    business_key = next(
        (
            row.get(f"r_{col}") if row.get(f"r_{col}") is not None else row.get(f"i_{col}")
            for col in [cfg["business_key"]]
        ),
        None,
    )
    summary = {
        col: _clean_value(
            row.get(f"r_{col}") if row.get(f"r_{col}") is not None else row.get(f"i_{col}")
        )
        for col in cfg["summary_columns"]
    }
    changed_summary = ", ".join(field["column"] for field in changed_fields)

    return {
        "table_name": cfg["table"],
        "table_type": table_type,
        "dataset_code": cfg["dataset_code"],
        "operation": operation,
        "business_date": _clean_value(row.get("business_date")),
        "universe_code": row.get("universe_code"),
        "business_key": _clean_value(business_key),
        **summary,
        "changed_field_count": len(changed_fields),
        "changed_fields_summary": changed_summary,
        "changed_fields": changed_fields,
        "approval_state": row.get("approval_state"),
        "manual_edit_count": _clean_value(row.get("manual_edit_count")),
        "review_run_id": _clean_value(row.get("review_run_id")),
        "reviewed_at": _clean_value(row.get("reviewed_at")),
    }


def _sort_value(value: Any) -> tuple[int, str]:
    if value is None:
        return (1, "")
    return (0, str(value).lower())


@router.get("/changes")
def list_changes(
    pipeline_code: str = Query(...),
    table_type: str = Query(default="securities"),
    business_date: date | None = Query(default=None),
    universe_code: str = Query(default=""),
    search: str = Query(default=""),
    ticker: str = Query(default=""),
    limit: int = Query(default=200, ge=1, le=5000),
    offset: int = Query(default=0, ge=0),
    sort_by: str = Query(default="business_date"),
    sort_dir: str = Query(default="desc"),
) -> dict[str, Any]:
    """Null-safe ingestion-vs-review diff for all comparable fields."""
    if table_type not in DOMAIN_TABLES:
        raise HTTPException(400, detail=f"Unknown warehouse table type: {table_type}")
    cfg = DOMAIN_TABLES[table_type]
    table = str(cfg["table"])
    search_value = search or ticker

    conn = _connect_warehouse()
    try:
        if not _table_exists(conn, pipeline_code, table):
            return {"rows": [], "total": 0, "limit": limit, "offset": offset, "columns": []}

        match_expr = " AND ".join(
            f"i.{_ident(col)} = r.{_ident(col)}" for col in cfg["match_columns"]
        )
        select_bits = [
            "COALESCE(i.business_date, r.business_date) AS business_date",
            "COALESCE(i.universe_code, r.universe_code) AS universe_code",
            "i.pipeline_code AS i__present",
            "r.pipeline_code AS r__present",
            "r.approval_state AS approval_state",
            "r.manual_edit_count AS manual_edit_count",
            "r.run_id AS review_run_id",
            "r.valid_from AS reviewed_at",
        ]
        for col in sorted(
            set(cfg["compare_columns"]) | set(cfg["summary_columns"]) | set(cfg["match_columns"])
        ):
            select_bits.append(f"i.{_ident(col)} AS i_{col}")
            select_bits.append(f"r.{_ident(col)} AS r_{col}")

        conditions: list[str] = []
        params: list[Any] = [pipeline_code, pipeline_code]
        if business_date:
            conditions.append("COALESCE(i.business_date, r.business_date) = %s")
            params.append(business_date)
        if universe_code:
            conditions.append("COALESCE(i.universe_code, r.universe_code) = %s")
            params.append(universe_code)
        if search_value:
            search_conditions = [
                f"COALESCE(i.{_ident(col)}, r.{_ident(col)}) LIKE %s"
                for col in cfg["search_columns"]
            ]
            conditions.append("(" + " OR ".join(search_conditions) + ")")
            params.extend([f"%{search_value}%"] * len(search_conditions))
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""

        with conn.cursor() as cur:
            ingestion_subquery = (
                f"FROM (SELECT * FROM {_ident(pipeline_code)}.{_ident(table)} "
                "WHERE pipeline_code = %s AND version_source = 'ingestion' "
                "AND is_current = 1) i "
            )
            review_join = (
                f"FULL OUTER JOIN (SELECT * FROM {_ident(pipeline_code)}.{_ident(table)} "
                "WHERE pipeline_code = %s AND version_source = 'review' "
                "AND is_current = 1) r "
            )
            cur.execute(
                f"SELECT {', '.join(select_bits)} "
                f"{ingestion_subquery}"
                f"{review_join}"
                f"ON {match_expr} "
                f"{where}",
                tuple(params),
            )
            paired_rows = [dict(r) for r in cur.fetchall()]

        diff_rows = [_diff_row(row, table_type, cfg) for row in paired_rows]
        rows = [row for row in diff_rows if row is not None]

        sort_columns = {
            "table_name",
            "operation",
            "business_date",
            "universe_code",
            "business_key",
            "changed_field_count",
            "approval_state",
            "manual_edit_count",
            "reviewed_at",
            *cfg["summary_columns"],
        }
        selected_sort = sort_by if sort_by in sort_columns else "business_date"
        reverse = _sort_dir(sort_dir) == "DESC"
        rows.sort(key=lambda r: _sort_value(r.get(selected_sort)), reverse=reverse)
        page = rows[offset : offset + limit]

        return {
            "rows": page,
            "total": len(rows),
            "limit": limit,
            "offset": offset,
            "sort_by": selected_sort,
            "sort_dir": _sort_dir(sort_dir).lower(),
            "columns": [
                "table_name",
                "operation",
                "business_date",
                "universe_code",
                "business_key",
                *cfg["summary_columns"],
                "changed_field_count",
                "changed_fields_summary",
                "approval_state",
                "manual_edit_count",
                "review_run_id",
                "reviewed_at",
            ],
        }
    finally:
        conn.close()


@router.get("/evidence")
def list_audit_evidence(
    pipeline_code: str = Query(...),
    artifact: str = Query(default="change_log"),
    business_date: date | None = Query(default=None),
    run_id: str = Query(default=""),
    search: str = Query(default=""),
    limit: int = Query(default=200, ge=1, le=5000),
    offset: int = Query(default=0, ge=0),
    sort_by: str = Query(default=""),
    sort_dir: str = Query(default="desc"),
) -> dict[str, Any]:
    if artifact not in AUDIT_ARTIFACTS:
        raise HTTPException(400, detail=f"Unknown audit evidence artifact: {artifact}")
    cfg = AUDIT_ARTIFACTS[artifact]

    conn = _connect_warehouse()
    try:
        if not _table_exists(conn, "audit", artifact):
            return {"rows": [], "total": 0, "limit": limit, "offset": offset, "columns": []}

        columns = _columns_for(conn, "audit", artifact)
        column_set = set(columns)
        selected_sort = sort_by if sort_by in column_set else str(cfg["default_sort"])
        if selected_sort not in column_set:
            selected_sort = columns[0]

        conditions: list[str] = []
        params: list[Any] = []
        if "pipeline_code" in column_set:
            conditions.append("pipeline_code = %s")
            params.append(pipeline_code)
        if business_date and "business_date" in column_set:
            conditions.append("business_date = %s")
            params.append(business_date)
        if run_id and "run_id" in column_set:
            conditions.append("run_id = %s")
            params.append(run_id)
        if search:
            searchable = [col for col in cfg["search_columns"] if col in column_set]
            if searchable:
                conditions.append(
                    "("
                    + " OR ".join(
                        f"CONVERT(nvarchar(max), {_ident(col)}) LIKE %s" for col in searchable
                    )
                    + ")"
                )
                params.extend([f"%{search}%"] * len(searchable))
        where = "WHERE " + " AND ".join(conditions) if conditions else ""

        select_cols = ", ".join(_ident(col) for col in columns)
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT {select_cols} FROM [audit].{_ident(artifact)} "
                f"{where} ORDER BY {_ident(selected_sort)} {_sort_dir(sort_dir)} "
                "OFFSET %s ROWS FETCH NEXT %s ROWS ONLY",
                (*params, offset, limit),
            )
            rows = [_clean_row(dict(r)) for r in cur.fetchall()]

            cur.execute(
                f"SELECT COUNT(*) AS cnt FROM [audit].{_ident(artifact)} {where}",
                tuple(params),
            )
            total = int(cast("int | None", (cur.fetchone() or {"cnt": 0})["cnt"]) or 0)

        return {
            "rows": rows,
            "total": total,
            "limit": limit,
            "offset": offset,
            "sort_by": selected_sort,
            "sort_dir": _sort_dir(sort_dir).lower(),
            "columns": columns,
            "artifact": artifact,
        }
    finally:
        conn.close()


@router.get("/timeseries/{ticker}")
def security_timeseries(
    ticker: str,
    pipeline_code: str = Query(...),
    column: str = Query(default="shares_outstanding_raw"),
) -> dict[str, Any]:
    """Time series of a column across all business dates (original + reviewed)."""
    allowed_cols = set(DOMAIN_TABLES["securities"]["compare_columns"]) | {
        "free_float_shares",
        "investable_shares",
    }
    if column not in allowed_cols:
        raise HTTPException(
            400, detail=f"Column not allowed. Must be one of: {', '.join(sorted(allowed_cols))}"
        )

    conn = _connect_warehouse()
    try:
        if not _table_exists(conn, pipeline_code, "securities"):
            return {"ticker": ticker, "column": column, "points": []}

        with conn.cursor() as cur:
            cur.execute(
                f"SELECT business_date, version_source, {_ident(column)} AS value "
                f"FROM {_ident(pipeline_code)}.[securities] "
                f"WHERE ticker = %s AND pipeline_code = %s AND is_current = 1 "
                f"ORDER BY business_date, version_source",
                (ticker, pipeline_code),
            )
            points = [_clean_row(dict(r)) for r in cur.fetchall()]

        return {"ticker": ticker, "column": column, "points": points}
    finally:
        conn.close()
