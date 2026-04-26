from __future__ import annotations

import logging
from datetime import date

from fastapi import APIRouter, HTTPException, Query

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/warehouse", tags=["warehouse"])


def _wh():
    from dagflow_dagster.resources import build_resources
    wh = build_resources()["control_plane"]._warehouse_client
    if wh is None:
        raise HTTPException(503, detail="Warehouse not configured")
    return wh


@router.get("/dates")
def list_dates(pipeline_code: str = Query(...)) -> list[dict]:
    return _wh().available_dates(pipeline_code)


@router.get("/securities")
def list_securities(
    pipeline_code: str = Query(...),
    business_date: date = Query(...),
    version_source: str = Query(default=""),
    universe_code: str = Query(default=""),
    ticker: str = Query(default=""),
    limit: int = Query(default=500, ge=1, le=5000),
) -> dict:
    import pymssql
    wh = _wh()
    conn = pymssql.connect(
        server=wh._host, port=wh._port, user=wh._user,
        password=wh._password, database=wh._database, as_dict=True,
    )
    try:
        schema = pipeline_code
        conditions = ["pipeline_code = %s", "business_date = %s"]
        params: list = [pipeline_code, business_date]

        if version_source:
            conditions.append("version_source = %s")
            params.append(version_source)
        if universe_code:
            conditions.append("universe_code = %s")
            params.append(universe_code)
        if ticker:
            conditions.append("ticker LIKE %s")
            params.append(f"%{ticker}%")

        where = " AND ".join(conditions)
        params.append(limit)

        with conn.cursor() as cur:
            cur.execute(
                f"SELECT *, ROW_NUMBER() OVER (ORDER BY ticker, valid_from) AS row_num "
                f"FROM {schema}.securities WHERE {where} ORDER BY ticker, valid_from "
                f"OFFSET 0 ROWS FETCH NEXT %s ROWS ONLY",
                tuple(params),
            )
            rows = [_clean_row(r) for r in cur.fetchall()]

            cur.execute(f"SELECT COUNT(*) AS cnt FROM {schema}.securities WHERE {where}", tuple(params[:-1]))
            total = cur.fetchone()["cnt"]

        return {"rows": rows, "total": total}
    finally:
        conn.close()


@router.get("/holdings")
def list_holdings(
    pipeline_code: str = Query(...),
    business_date: date = Query(...),
    version_source: str = Query(default=""),
    universe_code: str = Query(default=""),
    security_identifier: str = Query(default=""),
    limit: int = Query(default=500, ge=1, le=5000),
) -> dict:
    import pymssql
    wh = _wh()
    conn = pymssql.connect(
        server=wh._host, port=wh._port, user=wh._user,
        password=wh._password, database=wh._database, as_dict=True,
    )
    try:
        schema = pipeline_code
        conditions = ["pipeline_code = %s", "business_date = %s"]
        params: list = [pipeline_code, business_date]

        if version_source:
            conditions.append("version_source = %s")
            params.append(version_source)
        if universe_code:
            conditions.append("universe_code = %s")
            params.append(universe_code)
        if security_identifier:
            conditions.append("security_identifier LIKE %s")
            params.append(f"%{security_identifier}%")

        where = " AND ".join(conditions)
        params.append(limit)

        with conn.cursor() as cur:
            cur.execute(
                f"SELECT * FROM {schema}.holdings WHERE {where} "
                f"ORDER BY security_identifier, filer_name, valid_from "
                f"OFFSET 0 ROWS FETCH NEXT %s ROWS ONLY",
                tuple(params),
            )
            rows = [_clean_row(r) for r in cur.fetchall()]

            cur.execute(f"SELECT COUNT(*) AS cnt FROM {schema}.holdings WHERE {where}", tuple(params[:-1]))
            total = cur.fetchone()["cnt"]

        return {"rows": rows, "total": total}
    finally:
        conn.close()


@router.get("/history/{ticker}")
def security_history(
    ticker: str,
    pipeline_code: str = Query(...),
    business_date: date | None = Query(default=None),
) -> list[dict]:
    import pymssql
    wh = _wh()
    conn = pymssql.connect(
        server=wh._host, port=wh._port, user=wh._user,
        password=wh._password, database=wh._database, as_dict=True,
    )
    try:
        schema = pipeline_code
        conditions = ["ticker = %s", "pipeline_code = %s"]
        params: list = [ticker, pipeline_code]
        if business_date:
            conditions.append("business_date = %s")
            params.append(business_date)

        where = " AND ".join(conditions)
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT * FROM {schema}.securities WHERE {where} ORDER BY business_date, valid_from",
                tuple(params),
            )
            return [_clean_row(r) for r in cur.fetchall()]
    finally:
        conn.close()


@router.get("/changes")
def list_changes(
    pipeline_code: str = Query(...),
    business_date: date | None = Query(default=None),
    ticker: str = Query(default=""),
    limit: int = Query(default=200, ge=1, le=2000),
) -> dict:
    """Compare ingestion vs review to find all edits."""
    import pymssql
    wh = _wh()
    conn = pymssql.connect(
        server=wh._host, port=wh._port, user=wh._user,
        password=wh._password, database=wh._database, as_dict=True,
    )
    try:
        schema = pipeline_code
        date_filter = "AND i.business_date = %s" if business_date else ""
        ticker_filter = "AND i.ticker LIKE %s" if ticker else ""
        params: list = [pipeline_code]
        if business_date:
            params.append(business_date)
        if ticker:
            params.append(f"%{ticker}%")
        params.append(limit)

        with conn.cursor() as cur:
            cur.execute(
                f"SELECT i.business_date, i.ticker, i.cik, "
                f"  i.shares_outstanding_raw AS original_shares, "
                f"  r.shares_outstanding_raw AS reviewed_shares, "
                f"  i.free_float_pct_raw AS original_ff, "
                f"  r.free_float_pct_raw AS reviewed_ff, "
                f"  i.investability_factor_raw AS original_if, "
                f"  r.investability_factor_raw AS reviewed_if, "
                f"  r.approval_state, r.manual_edit_count, r.version_source AS review_source, "
                f"  r.run_id AS review_run_id, r.valid_from AS reviewed_at "
                f"FROM {schema}.securities i "
                f"JOIN {schema}.securities r "
                f"  ON i.cik = r.cik AND i.business_date = r.business_date "
                f"WHERE i.pipeline_code = %s "
                f"  AND i.version_source = 'ingestion' AND i.is_current = 1 "
                f"  AND r.version_source = 'review' AND r.is_current = 1 "
                f"  AND (i.shares_outstanding_raw <> r.shares_outstanding_raw "
                f"       OR i.free_float_pct_raw <> r.free_float_pct_raw "
                f"       OR i.investability_factor_raw <> r.investability_factor_raw) "
                f"  {date_filter} {ticker_filter} "
                f"ORDER BY i.business_date DESC, i.ticker "
                f"OFFSET 0 ROWS FETCH NEXT %s ROWS ONLY",
                tuple(params),
            )
            rows = [_clean_row(r) for r in cur.fetchall()]
        return {"rows": rows, "total": len(rows)}
    finally:
        conn.close()


@router.get("/timeseries/{ticker}")
def security_timeseries(
    ticker: str,
    pipeline_code: str = Query(...),
    column: str = Query(default="shares_outstanding_raw"),
) -> dict:
    """Time series of a column across all business dates (original + reviewed)."""
    import pymssql
    wh = _wh()
    conn = pymssql.connect(
        server=wh._host, port=wh._port, user=wh._user,
        password=wh._password, database=wh._database, as_dict=True,
    )
    try:
        schema = pipeline_code
        allowed_cols = {
            "shares_outstanding_raw", "free_float_pct_raw", "investability_factor_raw",
            "free_float_shares", "investable_shares", "review_materiality_score",
        }
        if column not in allowed_cols:
            raise HTTPException(400, detail=f"Column not allowed. Must be one of: {', '.join(sorted(allowed_cols))}")

        with conn.cursor() as cur:
            cur.execute(
                f"SELECT business_date, version_source, {column} AS value "
                f"FROM {schema}.securities "
                f"WHERE ticker = %s AND pipeline_code = %s AND is_current = 1 "
                f"ORDER BY business_date, version_source",
                (ticker, pipeline_code),
            )
            points = [_clean_row(r) for r in cur.fetchall()]

        return {"ticker": ticker, "column": column, "points": points}
    finally:
        conn.close()


def _clean_row(row: dict) -> dict:
    from datetime import datetime, date as date_type
    from decimal import Decimal
    from uuid import UUID
    cleaned = {}
    for k, v in row.items():
        if isinstance(v, (datetime, date_type)):
            cleaned[k] = v.isoformat()
        elif isinstance(v, Decimal):
            cleaned[k] = float(v)
        elif isinstance(v, UUID):
            cleaned[k] = str(v)
        elif isinstance(v, bytes):
            cleaned[k] = v.decode("utf-8", errors="replace")
        else:
            cleaned[k] = v
    return cleaned
