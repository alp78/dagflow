"""SQL Server data warehouse client.

Schema layout:
  audit.*                    — centralized append-only (pipeline_runs, change_log, approvals, etc.)
  {pipeline_code}.*          — per-workflow domain tables with SCD2 (securities, holdings, etc.)

Domain tables hold BOTH ingestion baseline and reviewed data.
The `version_source` column distinguishes: 'ingestion' vs 'review'.
SCD2 tracks the full lifecycle.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID

import pymssql

logger = logging.getLogger(__name__)


def _utc_naive(value: datetime | None) -> datetime | None:
    """A time as SQL Server stores it in datetime2: in UTC, without an offset."""
    if value is None or value.tzinfo is None:
        return value
    return value.astimezone(UTC).replace(tzinfo=None)


def _to_ms(value: object) -> datetime | None:
    """A time cut to the millisecond, the precision the audit tables keep.

    Two times are compared in Python, cut the same way on both sides: the time
    read back from the warehouse, which the driver may give as text, and the
    time about to be written.
    """
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value[:26])
    if not isinstance(value, datetime):
        raise TypeError(f"Not a time: {value!r}")
    return value.replace(microsecond=value.microsecond // 1000 * 1000)


def _json_text(value: Any) -> str | None:
    """A metadata mapping as the text of a nvarchar column. Nothing when empty."""
    if not value:
        return None
    return json.dumps(value, default=str)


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

    def _connect(self) -> pymssql.Connection[pymssql.DictRow]:
        return pymssql.connect(
            server=self._host,
            port=str(self._port),
            user=self._user,
            password=self._password,
            database=self._database,
            as_dict=True,
        )

    def ensure_database(self) -> bool:
        """Create the warehouse database when the server does not hold it.

        Returns True when the database was created by this call.
        """
        conn = pymssql.connect(
            server=self._host,
            port=str(self._port),
            user=self._user,
            password=self._password,
            database="master",
        )
        try:
            conn.autocommit(True)
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM sys.databases WHERE name = %s", (self._database,))
                if cur.fetchone() is not None:
                    return False
                # A database name cannot be passed as a parameter. Brackets, with
                # a closing bracket doubled, make any configured name a literal.
                quoted = "[" + self._database.replace("]", "]]") + "]"
                cur.execute(f"CREATE DATABASE {quoted}")
                return True
        finally:
            conn.close()

    def has_schema(self) -> bool:
        """Tell whether the warehouse tables are already in the database."""
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT OBJECT_ID('audit.pipeline_runs') AS table_id")
                row = cur.fetchone()
        finally:
            conn.close()
        return row is not None and row["table_id"] is not None

    def initialise(self, schema_path: str) -> str:
        """Create the database and its tables where they are missing.

        The schema file creates its tables without testing for them, so it is
        run once, on a database that does not hold them yet. Returns a sentence
        that says which of the two was done.
        """
        created = self.ensure_database()
        if self.has_schema():
            return f"Warehouse {self._database}: database and tables already in place."
        self.run_schema(schema_path)
        if created:
            return f"Warehouse {self._database}: database created, tables created."
        return f"Warehouse {self._database}: tables created in the existing database."

    def ensure_workflow_schema(self, pipeline_code: str) -> None:
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = %s) "
                    "EXEC('CREATE SCHEMA [' + %s + ']')",
                    (pipeline_code, pipeline_code),
                )
            conn.commit()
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

    # ── Domain table writes (SCD2) ──────────────────────────────────────────

    @staticmethod
    def _close_current_versions(
        cur: Any,
        table: str,
        pipeline_code: str,
        universe_code: str,
        business_date: date,
    ) -> None:
        """Close every current version of one business date before a new ingestion.

        An ingestion is the new baseline of its pipeline, universe and business
        date: whatever is current there, ingested or reviewed, by this run or by
        another, is superseded. The identifier of the run is not a criterion: a
        run takes it from the pipeline, the universe and the date, so a second
        load of the same date carries the identifier of the first.
        """
        cur.execute(
            f"UPDATE {table} "
            "SET valid_to = SYSUTCDATETIME(), is_current = 0 "
            "WHERE pipeline_code = %s AND universe_code = %s "
            "AND business_date = %s AND is_current = 1",
            (pipeline_code, universe_code, business_date),
        )

    def ingest_securities(
        self,
        pipeline_code: str,
        business_date: date,
        run_id: UUID,
        rows: list[dict[str, Any]],
        universe_code: str = "default",
        version_source: str = "ingestion",
    ) -> int:
        if not rows:
            return 0
        schema = pipeline_code
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                if version_source == "ingestion":
                    self._close_current_versions(
                        cur, f"{schema}.securities", pipeline_code, universe_code, business_date
                    )
                else:
                    ciks = [r.get("cik") for r in rows if r.get("cik")]
                    if ciks:
                        placeholders = ",".join(["%s"] * len(ciks))
                        cur.execute(
                            f"UPDATE {schema}.securities "
                            "SET valid_to = SYSUTCDATETIME(), is_current = 0 "
                            f"WHERE pipeline_code = %s AND business_date = %s AND is_current = 1 "
                            f"AND cik IN ({placeholders})",
                            (pipeline_code, business_date, *ciks),
                        )
                for row in rows:
                    edited_cells = row.get("edited_cells")
                    if isinstance(edited_cells, dict):
                        edited_cells = json.dumps(edited_cells)
                    cur.execute(
                        f"INSERT INTO {schema}.securities "
                        "(security_id, pipeline_code, universe_code, business_date, "
                        "version_source, "
                        "cik, ticker, issuer_name, exchange, shares_outstanding_raw, "
                        "free_float_pct_raw, investability_factor_raw, free_float_shares, "
                        "investable_shares, review_materiality_score, approval_state, "
                        "manual_edit_count, edited_cells, source_record_id, row_hash, run_id, "
                        "review_row_id) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,"
                        "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        (
                            row.get("security_id")
                            or row.get("origin_mart_row_id")
                            or row.get("review_row_id")
                            or 0,
                            pipeline_code,
                            universe_code,
                            business_date,
                            version_source,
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
                            row.get("approval_state"),
                            row.get("manual_edit_count", 0),
                            edited_cells,
                            row.get("source_record_id"),
                            row.get("row_hash") or row.get("current_row_hash"),
                            str(run_id),
                            row.get("review_row_id"),
                        ),
                    )
            conn.commit()
            logger.info(
                "Wrote %d %s securities for %s/%s/%s",
                len(rows),
                version_source,
                pipeline_code,
                universe_code,
                business_date,
            )
            return len(rows)
        finally:
            conn.close()

    def ingest_holdings(
        self,
        pipeline_code: str,
        business_date: date,
        run_id: UUID,
        rows: list[dict[str, Any]],
        universe_code: str = "default",
        version_source: str = "ingestion",
    ) -> int:
        if not rows:
            return 0
        schema = pipeline_code
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                if version_source == "ingestion":
                    self._close_current_versions(
                        cur, f"{schema}.holdings", pipeline_code, universe_code, business_date
                    )
                else:
                    ids = [r.get("holding_id") or r.get("origin_mart_row_id") for r in rows]
                    ids = [i for i in ids if i is not None]
                    if ids:
                        placeholders = ",".join(["%s"] * len(ids))
                        cur.execute(
                            f"UPDATE {schema}.holdings "
                            "SET valid_to = SYSUTCDATETIME(), is_current = 0 "
                            f"WHERE pipeline_code = %s AND business_date = %s AND is_current = 1 "
                            f"AND holding_id IN ({placeholders})",
                            (pipeline_code, business_date, *ids),
                        )
                for row in rows:
                    edited_cells = row.get("edited_cells")
                    if isinstance(edited_cells, dict):
                        edited_cells = json.dumps(edited_cells)
                    cur.execute(
                        f"INSERT INTO {schema}.holdings "
                        "(holding_id, pipeline_code, universe_code, business_date, version_source, "
                        "accession_number, filer_cik, filer_name, security_identifier, "
                        "security_name, cusip, shares_held_raw, reviewed_market_value_raw, "
                        "shares_outstanding_raw, derived_price_per_share, "
                        "holding_pct_of_outstanding, portfolio_weight, is_deleted, "
                        "approval_state, manual_edit_count, edited_cells, "
                        "source_record_id, row_hash, run_id, review_row_id) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,"
                        "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        (
                            row.get("holding_id")
                            or row.get("origin_mart_row_id")
                            or row.get("holding_review_row_id")
                            or row.get("review_row_id")
                            or 0,
                            pipeline_code,
                            universe_code,
                            business_date,
                            version_source,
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
                            1 if row.get("is_deleted") else 0,
                            row.get("approval_state"),
                            row.get("manual_edit_count", 0),
                            edited_cells,
                            row.get("source_record_id"),
                            row.get("row_hash") or row.get("current_row_hash"),
                            str(run_id),
                            row.get("holding_review_row_id") or row.get("review_row_id"),
                        ),
                    )
            conn.commit()
            logger.info(
                "Wrote %d %s holdings for %s/%s/%s",
                len(rows),
                version_source,
                pipeline_code,
                universe_code,
                business_date,
            )
            return len(rows)
        finally:
            conn.close()

    # ── Load universe-filtered slice for review ─────────────────────────────

    def load_securities_for_universe(
        self,
        pipeline_code: str,
        universe_code: str,  # noqa: ARG002  member_keys carry the universe
        business_date: date,
        member_keys: list[str],
    ) -> list[dict[str, Any]]:
        schema = pipeline_code
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                if not member_keys:
                    cur.execute(
                        f"SELECT * FROM {schema}.securities "
                        "WHERE pipeline_code = %s AND business_date = %s AND is_current = 1",
                        (pipeline_code, business_date),
                    )
                else:
                    placeholders = ",".join(["%s"] * len(member_keys))
                    cur.execute(
                        f"SELECT * FROM {schema}.securities "
                        f"WHERE pipeline_code = %s AND business_date = %s AND is_current = 1 "
                        f"AND cik IN ({placeholders})",
                        (pipeline_code, business_date, *member_keys),
                    )
                rows = cur.fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def load_holdings_for_universe(
        self,
        pipeline_code: str,
        universe_code: str,  # noqa: ARG002  member_keys carry the universe
        business_date: date,
        member_keys: list[str],
    ) -> list[dict[str, Any]]:
        schema = pipeline_code
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                if not member_keys:
                    cur.execute(
                        f"SELECT * FROM {schema}.holdings "
                        "WHERE pipeline_code = %s AND business_date = %s AND is_current = 1",
                        (pipeline_code, business_date),
                    )
                else:
                    placeholders = ",".join(["%s"] * len(member_keys))
                    cur.execute(
                        f"SELECT h.* FROM {schema}.holdings h "
                        f"INNER JOIN {schema}.securities s "
                        f"  ON s.ticker = h.security_identifier "
                        f"  AND s.business_date = h.business_date "
                        f"  AND s.is_current = 1 "
                        f"WHERE h.pipeline_code = %s AND h.business_date = %s AND h.is_current = 1 "
                        f"AND s.cik IN ({placeholders})",
                        (pipeline_code, business_date, *member_keys),
                    )
                rows = cur.fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    # ── Audit writes (append-only) ──────────────────────────────────────────

    def record_pipeline_run(
        self,
        pipeline_code: str,
        universe_code: str,
        run_id: UUID,
        business_date: date,
        status: str,
        started_at: datetime | None = None,
        ended_at: datetime | None = None,
        metadata: dict | None = None,
        steps: list[dict[str, Any]] | None = None,
    ) -> dict[str, int]:
        """Record the state of a run and the steps it has run, in one transaction.

        A run is recorded when it is loaded and again when it is exported. Both
        tables are append-only, and nothing is written twice: the run gets a row
        for each state it is recorded in, and a step gets one row, the first
        time it is given. A state or a step is told from an earlier one by its
        start, so a second load of the same date, which carries the identifier
        of the first, is recorded as the new pass it is. A step is a mapping
        with step_key, step_label, status, started_at, ended_at and metadata.
        """
        steps = steps or []
        run_started = _utc_naive(started_at)
        run_ended = _utc_naive(ended_at)
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT status, started_at, ended_at FROM audit.pipeline_runs "
                    "WHERE run_id = %s",
                    (str(run_id),),
                )
                known_states = {
                    (row["status"], _to_ms(row["started_at"]), _to_ms(row["ended_at"]))
                    for row in cur.fetchall()
                }
                cur.execute(
                    "SELECT step_key, started_at FROM audit.pipeline_steps WHERE run_id = %s",
                    (str(run_id),),
                )
                known_steps = {
                    (row["step_key"], _to_ms(row["started_at"])) for row in cur.fetchall()
                }

                runs_written = 0
                if (status, _to_ms(run_started), _to_ms(run_ended)) not in known_states:
                    cur.execute(
                        "INSERT INTO audit.pipeline_runs "
                        "(run_id, pipeline_code, universe_code, business_date, status, "
                        "started_at, ended_at, metadata) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                        (
                            str(run_id),
                            pipeline_code,
                            universe_code,
                            business_date,
                            status,
                            run_started,
                            run_ended,
                            _json_text(metadata),
                        ),
                    )
                    runs_written = 1

                steps_written = 0
                for step in steps:
                    step_started = _utc_naive(step.get("started_at"))
                    if (step["step_key"], _to_ms(step_started)) in known_steps:
                        continue
                    cur.execute(
                        "INSERT INTO audit.pipeline_steps "
                        "(run_id, pipeline_code, step_key, step_label, status, "
                        "started_at, ended_at, metadata) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                        (
                            str(run_id),
                            pipeline_code,
                            step["step_key"],
                            step.get("step_label"),
                            step["status"],
                            step_started,
                            _utc_naive(step.get("ended_at")),
                            _json_text(step.get("metadata")),
                        ),
                    )
                    steps_written += 1
            conn.commit()
            return {"pipeline_runs": runs_written, "pipeline_steps": steps_written}
        finally:
            conn.close()

    def record_export_bundle(
        self,
        pipeline_code: str,
        universe_code: str,
        run_id: UUID,
        business_date: date,
        bundle_path: str,
        row_counts: dict | None = None,
        exported_by: str = "dagster",
    ) -> None:
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO audit.export_bundles "
                    "(pipeline_code, universe_code, run_id, business_date, "
                    "bundle_path, row_counts, exported_by) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    (
                        pipeline_code,
                        universe_code,
                        str(run_id),
                        business_date,
                        bundle_path,
                        json.dumps(row_counts) if row_counts else None,
                        exported_by,
                    ),
                )
            conn.commit()
        finally:
            conn.close()

    def writeback_audit(
        self,
        pipeline_code: str,
        universe_code: str,
        run_id: UUID,
        business_date: date,
        change_log: list[dict[str, Any]],
        approval_requests: list[dict[str, Any]],
        approval_decisions: list[dict[str, Any]],
        data_quality_issues: list[dict[str, Any]] | None = None,
    ) -> dict[str, int]:
        data_quality_issues = data_quality_issues or []
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                for row in change_log:
                    cur.execute(
                        "INSERT INTO audit.change_log "
                        "(pipeline_code, universe_code, run_id, business_date, "
                        "review_table, review_row_id, column_name, old_value, new_value, "
                        "changed_by, changed_at) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        (
                            pipeline_code,
                            universe_code,
                            str(run_id),
                            business_date,
                            row.get("review_table"),
                            row.get("review_row_id"),
                            row.get("column_name"),
                            str(row["old_value"]) if row.get("old_value") is not None else None,
                            str(row["new_value"]) if row.get("new_value") is not None else None,
                            row.get("changed_by"),
                            row.get("changed_at"),
                        ),
                    )
                for row in approval_requests:
                    cur.execute(
                        "INSERT INTO audit.approval_requests "
                        "(approval_id, pipeline_code, universe_code, run_id, business_date, "
                        "approval_type, review_row_id, column_name, operation, "
                        "old_value, new_value, requested_by, approval_status, "
                        "levels_required, levels_completed) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        (
                            row.get("approval_id"),
                            pipeline_code,
                            universe_code,
                            str(run_id),
                            business_date,
                            row.get("approval_type"),
                            row.get("review_row_id"),
                            row.get("column_name"),
                            row.get("operation"),
                            str(row["old_value"]) if row.get("old_value") is not None else None,
                            str(row["new_value"]) if row.get("new_value") is not None else None,
                            row.get("requested_by"),
                            row.get("approval_status"),
                            row.get("levels_required"),
                            row.get("levels_completed"),
                        ),
                    )
                for row in approval_decisions:
                    cur.execute(
                        "INSERT INTO audit.approval_decisions "
                        "(approval_id, pipeline_code, level_number, decided_by, decision, "
                        "decided_at) "
                        "VALUES (%s,%s,%s,%s,%s,%s)",
                        (
                            row.get("approval_id"),
                            pipeline_code,
                            row.get("level_number"),
                            row.get("decided_by"),
                            row.get("decision"),
                            row.get("decided_at"),
                        ),
                    )
                for row in data_quality_issues:
                    cur.execute(
                        "INSERT INTO audit.data_quality_issues "
                        "(pipeline_code, run_id, business_date, review_table, review_row_id, "
                        "column_name, issue_type, severity, status, detected_at) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        (
                            pipeline_code,
                            str(run_id),
                            business_date,
                            row.get("review_table"),
                            row.get("review_row_id"),
                            row.get("column_name"),
                            row.get("issue_type"),
                            row.get("severity"),
                            row.get("status"),
                            _utc_naive(row.get("detected_at")),
                        ),
                    )
            conn.commit()
            return {
                "change_log": len(change_log),
                "approval_requests": len(approval_requests),
                "approval_decisions": len(approval_decisions),
                "data_quality_issues": len(data_quality_issues),
            }
        finally:
            conn.close()

    # ── Query helpers ───────────────────────────────────────────────────────

    def available_dates(self, pipeline_code: str) -> list[dict[str, Any]]:
        schema = pipeline_code
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT business_date, "
                    f"  COUNT(DISTINCT CASE WHEN is_current = 1 THEN cik END) AS security_count, "
                    f"  COUNT(CASE WHEN is_current = 1 THEN 1 END) AS version_row_count, "
                    f"  1 AS is_ready "
                    f"FROM {schema}.securities "
                    f"WHERE pipeline_code = %s AND is_current = 1 "
                    f"GROUP BY business_date "
                    f"ORDER BY business_date DESC",
                    (pipeline_code,),
                )
                return [dict(r) for r in cur.fetchall()]
        finally:
            conn.close()
