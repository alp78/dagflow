"""SQL Server data warehouse client.

Manages connections to the SQL Server DW for:
- Ingesting mart-quality data after source capture + dbt transform
- Loading universe-filtered slices into Postgres for review
- Writing back reviewed data with SCD2 versioning after export
"""
from __future__ import annotations

import json
import logging
from datetime import date, datetime
from typing import Any
from uuid import UUID

import pymssql

logger = logging.getLogger(__name__)


class WarehouseClient:
    def __init__(
        self,
        host: str = "sqlserver",
        port: int = 1433,
        user: str = "sa",
        password: str = "Dagflow1!Strong",
        database: str = "dagflow_warehouse",
    ) -> None:
        self._host = host
        self._port = port
        self._user = user
        self._password = password
        self._database = database

    def _connect(self) -> pymssql.Connection:
        return pymssql.connect(
            server=self._host,
            port=self._port,
            user=self._user,
            password=self._password,
            database=self._database,
            as_dict=True,
        )

    def ensure_database(self) -> None:
        conn = pymssql.connect(
            server=self._host,
            port=self._port,
            user=self._user,
            password=self._password,
            database="master",
        )
        try:
            conn.autocommit(True)
            with conn.cursor() as cur:
                cur.execute(
                    "IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = %s) "
                    "CREATE DATABASE [dagflow_warehouse]",
                    (self._database,),
                )
        finally:
            conn.close()

    def run_schema(self, sql_path: str) -> None:
        with open(sql_path, encoding="utf-8") as f:
            sql = f.read()
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                for batch in sql.split("\nGO\n"):
                    batch = batch.strip()
                    if batch:
                        cur.execute(batch)
            conn.commit()
        finally:
            conn.close()

    # ── Ingest from Postgres marts ──────────────────────────────────────────

    def ingest_securities(
        self,
        pipeline_code: str,
        business_date: date,
        run_id: UUID,
        rows: list[dict[str, Any]],
    ) -> int:
        if not rows:
            return 0
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.callproc("dw.upsert_securities", (pipeline_code, datetime.combine(business_date, datetime.min.time()), str(run_id)))

                for row in rows:
                    cur.execute(
                        "INSERT INTO dw.securities "
                        "(security_id, pipeline_code, business_date, cik, ticker, issuer_name, "
                        "exchange, shares_outstanding_raw, free_float_pct_raw, investability_factor_raw, "
                        "free_float_shares, investable_shares, review_materiality_score, "
                        "source_record_id, row_hash, run_id) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                        (
                            row.get("security_id"),
                            pipeline_code,
                            business_date,
                            row.get("cik"),
                            row.get("ticker"),
                            row.get("issuer_name"),
                            row.get("exchange"),
                            row.get("shares_outstanding_raw"),
                            row.get("free_float_pct_raw"),
                            row.get("investability_factor_raw"),
                            row.get("free_float_shares"),
                            row.get("investable_shares"),
                            row.get("review_materiality_score"),
                            row.get("source_record_id"),
                            row.get("row_hash"),
                            str(run_id),
                        ),
                    )
            conn.commit()
            logger.info("Ingested %d securities for %s/%s", len(rows), pipeline_code, business_date)
            return len(rows)
        finally:
            conn.close()

    def ingest_holdings(
        self,
        pipeline_code: str,
        business_date: date,
        run_id: UUID,
        rows: list[dict[str, Any]],
    ) -> int:
        if not rows:
            return 0
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.callproc("dw.upsert_holdings", (pipeline_code, datetime.combine(business_date, datetime.min.time()), str(run_id)))

                for row in rows:
                    cur.execute(
                        "INSERT INTO dw.holdings "
                        "(holding_id, pipeline_code, business_date, accession_number, filer_cik, "
                        "filer_name, security_identifier, security_name, cusip, "
                        "shares_held_raw, reviewed_market_value_raw, shares_outstanding_raw, "
                        "derived_price_per_share, holding_pct_of_outstanding, portfolio_weight, "
                        "source_record_id, row_hash, run_id) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                        (
                            row.get("holding_id"),
                            pipeline_code,
                            business_date,
                            row.get("accession_number"),
                            row.get("filer_cik"),
                            row.get("filer_name"),
                            row.get("security_identifier"),
                            row.get("security_name"),
                            row.get("cusip"),
                            row.get("shares_held_raw"),
                            row.get("reviewed_market_value_raw"),
                            row.get("shares_outstanding_raw"),
                            row.get("derived_price_per_share"),
                            row.get("holding_pct_of_outstanding"),
                            row.get("portfolio_weight"),
                            row.get("source_record_id"),
                            row.get("row_hash"),
                            str(run_id),
                        ),
                    )
            conn.commit()
            logger.info("Ingested %d holdings for %s/%s", len(rows), pipeline_code, business_date)
            return len(rows)
        finally:
            conn.close()

    # ── Load universe-filtered slice for review ─────────────────────────────

    def load_securities_for_universe(
        self,
        pipeline_code: str,
        universe_code: str,
        business_date: date,
        member_keys: list[str],
    ) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                if not member_keys:
                    cur.execute(
                        "SELECT * FROM dw.securities "
                        "WHERE pipeline_code = %s AND business_date = %s AND is_current = 1",
                        (pipeline_code, business_date),
                    )
                else:
                    placeholders = ",".join(["%s"] * len(member_keys))
                    cur.execute(
                        f"SELECT * FROM dw.securities "
                        f"WHERE pipeline_code = %s AND business_date = %s AND is_current = 1 "
                        f"AND cik IN ({placeholders})",
                        (pipeline_code, business_date, *member_keys),
                    )
                rows = cur.fetchall()
            logger.info(
                "Loaded %d securities for %s/%s/%s",
                len(rows), pipeline_code, universe_code, business_date,
            )
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def load_holdings_for_universe(
        self,
        pipeline_code: str,
        universe_code: str,
        business_date: date,
        member_keys: list[str],
    ) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                if not member_keys:
                    cur.execute(
                        "SELECT h.* FROM dw.holdings h "
                        "WHERE h.pipeline_code = %s AND h.business_date = %s AND h.is_current = 1",
                        (pipeline_code, business_date),
                    )
                else:
                    placeholders = ",".join(["%s"] * len(member_keys))
                    cur.execute(
                        f"SELECT h.* FROM dw.holdings h "
                        f"INNER JOIN dw.securities s "
                        f"  ON s.ticker = h.security_identifier AND s.business_date = h.business_date AND s.is_current = 1 "
                        f"WHERE h.pipeline_code = %s AND h.business_date = %s AND h.is_current = 1 "
                        f"AND s.cik IN ({placeholders})",
                        (pipeline_code, business_date, *member_keys),
                    )
                rows = cur.fetchall()
            logger.info(
                "Loaded %d holdings for %s/%s/%s",
                len(rows), pipeline_code, universe_code, business_date,
            )
            return [dict(r) for r in rows]
        finally:
            conn.close()

    # ── SCD2 writeback of reviewed data ─────────────────────────────────────

    def writeback_reviewed_securities(
        self,
        pipeline_code: str,
        universe_code: str,
        business_date: date,
        run_id: UUID,
        rows: list[dict[str, Any]],
    ) -> int:
        if not rows:
            return 0
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.callproc(
                    "dw.upsert_reviewed_securities",
                    (pipeline_code, universe_code, datetime.combine(business_date, datetime.min.time()), str(run_id)),
                )
                for row in rows:
                    edited_cells = row.get("edited_cells")
                    if isinstance(edited_cells, dict):
                        edited_cells = json.dumps(edited_cells)
                    cur.execute(
                        "INSERT INTO dw.reviewed_securities "
                        "(security_id, pipeline_code, universe_code, business_date, cik, ticker, "
                        "issuer_name, exchange, shares_outstanding_raw, free_float_pct_raw, "
                        "investability_factor_raw, free_float_shares, investable_shares, "
                        "review_materiality_score, approval_state, manual_edit_count, edited_cells, "
                        "source_record_id, row_hash, run_id) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        (
                            row.get("origin_mart_row_id") or row.get("security_id"),
                            pipeline_code, universe_code, business_date,
                            row.get("cik"), row.get("ticker"), row.get("issuer_name"),
                            row.get("exchange"), row.get("shares_outstanding_raw"),
                            row.get("free_float_pct_raw"), row.get("investability_factor_raw"),
                            row.get("free_float_shares"), row.get("investable_shares"),
                            row.get("review_materiality_score"), row.get("approval_state"),
                            row.get("manual_edit_count", 0), edited_cells,
                            row.get("source_record_id"), row.get("current_row_hash"),
                            str(run_id),
                        ),
                    )
            conn.commit()
            logger.info(
                "Wrote back %d reviewed securities for %s/%s/%s",
                len(rows), pipeline_code, universe_code, business_date,
            )
            return len(rows)
        finally:
            conn.close()

    def writeback_reviewed_holdings(
        self,
        pipeline_code: str,
        universe_code: str,
        business_date: date,
        run_id: UUID,
        rows: list[dict[str, Any]],
    ) -> int:
        if not rows:
            return 0
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.callproc(
                    "dw.upsert_reviewed_holdings",
                    (pipeline_code, universe_code, datetime.combine(business_date, datetime.min.time()), str(run_id)),
                )
                for row in rows:
                    edited_cells = row.get("edited_cells")
                    if isinstance(edited_cells, dict):
                        edited_cells = json.dumps(edited_cells)
                    cur.execute(
                        "INSERT INTO dw.reviewed_holdings "
                        "(holding_id, pipeline_code, universe_code, business_date, "
                        "accession_number, filer_cik, filer_name, security_identifier, "
                        "security_name, cusip, shares_held_raw, reviewed_market_value_raw, "
                        "holding_pct_of_outstanding, derived_price_per_share, portfolio_weight, "
                        "is_deleted, approval_state, manual_edit_count, edited_cells, "
                        "source_record_id, row_hash, run_id) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        (
                            row.get("origin_mart_row_id") or row.get("holding_id"),
                            pipeline_code, universe_code, business_date,
                            row.get("accession_number"), row.get("filer_cik"),
                            row.get("filer_name"), row.get("security_identifier"),
                            row.get("security_name"), row.get("cusip"),
                            row.get("shares_held_raw"), row.get("reviewed_market_value_raw"),
                            row.get("holding_pct_of_outstanding"),
                            row.get("derived_price_per_share"), row.get("portfolio_weight"),
                            1 if row.get("is_deleted") else 0,
                            row.get("approval_state"), row.get("manual_edit_count", 0),
                            edited_cells, row.get("source_record_id"),
                            row.get("current_row_hash"), str(run_id),
                        ),
                    )
            conn.commit()
            logger.info(
                "Wrote back %d reviewed holdings for %s/%s/%s",
                len(rows), pipeline_code, universe_code, business_date,
            )
            return len(rows)
        finally:
            conn.close()

    # ── Query helpers ───────────────────────────────────────────────────────

    def available_dates(self, pipeline_code: str) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT business_date, "
                    "  COUNT(DISTINCT CASE WHEN is_current = 1 THEN security_sk END) AS security_count, "
                    "  1 AS is_ready "
                    "FROM dw.securities "
                    "WHERE pipeline_code = %s AND is_current = 1 "
                    "GROUP BY business_date "
                    "ORDER BY business_date DESC",
                    (pipeline_code,),
                )
                return [dict(r) for r in cur.fetchall()]
        finally:
            conn.close()
