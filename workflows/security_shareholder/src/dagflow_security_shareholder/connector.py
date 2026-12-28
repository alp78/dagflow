from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from functools import cached_property
from typing import TYPE_CHECKING, Any
from uuid import UUID

import psycopg
from dagflow_source_adapters.contracts import SourceDescriptor
from psycopg.types.json import Jsonb

from dagflow_security_shareholder.adapters.sec import SecJsonAdapter
from dagflow_security_shareholder.adapters.thirteenf import Sec13FBulkAdapter

if TYPE_CHECKING:
    from dagflow_security_shareholder.ingestion import EdgarIngestionService

_DERIVED: dict[str, str] = {
    "sec_company_facts": "sec_company_tickers",
    "holdings_13f_filers": "holdings_13f",
}

_FIELDNAMES: dict[str, list[str]] = {
    "sec_company_tickers": [
        "source_record_id",
        "cik",
        "ticker",
        "company_name",
        "exchange",
        "holder_count_recent_window",
        "reported_shares_recent_window",
        "top_holder_shares_recent_window",
        "source_payload_hash",
        "row_hash",
    ],
    "sec_company_facts": [
        "source_record_id",
        "cik",
        "fact_name",
        "fact_value",
        "unit",
        "retrieval_status",
        "source_payload_hash",
        "row_hash",
    ],
    "holdings_13f_filers": [
        "source_record_id",
        "accession_number",
        "filer_cik",
        "filer_name",
        "report_period",
        "filing_date",
        "focus_holdings_count",
        "source_payload_hash",
        "row_hash",
    ],
    "holdings_13f": [
        "source_record_id",
        "accession_number",
        "filer_cik",
        "filer_name",
        "report_period",
        "issuer_name",
        "resolved_ticker",
        "ticker_source",
        "ticker_sources",
        "cusip",
        "shares_held",
        "market_value",
        "holder_count_recent_window",
        "top_holder_shares_recent_window",
        "reported_shares_recent_window",
        "aggregated_rows",
        "source_payload_hash",
        "row_hash",
    ],
}

_LOAD_QUERIES: dict[str, tuple[str, str]] = {
    "sec_company_tickers": (
        "raw.sec_company_tickers",
        """insert into raw.sec_company_tickers (
            run_id, business_date, source_file_id, source_record_id,
            source_payload, source_payload_hash, source_file_name,
            source_file_row_number, cik, ticker, company_name, exchange, row_hash
        ) values (
            %(run_id)s, %(business_date)s, %(source_file_id)s, %(source_record_id)s,
            %(source_payload)s, %(source_payload_hash)s, %(source_file_name)s,
            %(source_file_row_number)s, %(cik)s, %(ticker)s, %(company_name)s,
            %(exchange)s, %(row_hash)s
        )""",
    ),
    "sec_company_facts": (
        "raw.sec_company_facts",
        """insert into raw.sec_company_facts (
            run_id, business_date, source_file_id, source_record_id,
            source_payload, source_payload_hash, source_file_name,
            source_file_row_number, cik, fact_name, fact_value, unit, row_hash
        ) values (
            %(run_id)s, %(business_date)s, %(source_file_id)s, %(source_record_id)s,
            %(source_payload)s, %(source_payload_hash)s, %(source_file_name)s,
            %(source_file_row_number)s, %(cik)s, %(fact_name)s, %(fact_value)s,
            %(unit)s, %(row_hash)s
        )""",
    ),
    "holdings_13f_filers": (
        "raw.holdings_13f_filers",
        """insert into raw.holdings_13f_filers (
            run_id, business_date, source_file_id, source_record_id,
            source_payload, source_payload_hash, source_file_name,
            source_file_row_number, accession_number, filer_cik, filer_name,
            report_period, row_hash
        ) values (
            %(run_id)s, %(business_date)s, %(source_file_id)s, %(source_record_id)s,
            %(source_payload)s, %(source_payload_hash)s, %(source_file_name)s,
            %(source_file_row_number)s, %(accession_number)s, %(filer_cik)s,
            %(filer_name)s, %(report_period)s, %(row_hash)s
        )""",
    ),
    "holdings_13f": (
        "raw.holdings_13f",
        """insert into raw.holdings_13f (
            run_id, business_date, source_file_id, source_record_id,
            source_payload, source_payload_hash, source_file_name,
            source_file_row_number, accession_number, filer_cik,
            security_identifier, cusip, shares_held, market_value, row_hash
        ) values (
            %(run_id)s, %(business_date)s, %(source_file_id)s, %(source_record_id)s,
            %(source_payload)s, %(source_payload_hash)s, %(source_file_name)s,
            %(source_file_row_number)s, %(accession_number)s, %(filer_cik)s,
            %(security_identifier)s, %(cusip)s, %(shares_held)s, %(market_value)s,
            %(row_hash)s
        )""",
    ),
}


def _csv_float(value: str | None) -> float | None:
    if value is None:
        return None
    stripped = value.strip()
    return float(stripped) if stripped else None


def _csv_int(value: str | None) -> int | None:
    if value is None:
        return None
    stripped = value.strip()
    return int(stripped) if stripped else None


def _csv_date(value: str | None) -> date | None:
    if value is None:
        return None
    stripped = value.strip()
    return date.fromisoformat(stripped) if stripped else None


@dataclass
class SecurityShareholderConnector:
    workflow_code: str = "security_shareholder"
    source_names: list[str] = field(
        default_factory=lambda: [
            "sec_company_tickers",
            "sec_company_facts",
            "holdings_13f",
            "holdings_13f_filers",
        ]
    )
    edgar_identity: str = ""
    sec_13f_lookback_days: int = 90
    sec_13f_filing_limit: int = 200
    sec_security_focus_limit: int = 500
    openfigi_api_key: str | None = None
    finnhub_api_key: str | None = None

    @cached_property
    def _sec_adapter(self) -> SecJsonAdapter:
        return SecJsonAdapter()

    @cached_property
    def _thirteenf_adapter(self) -> Sec13FBulkAdapter:
        return Sec13FBulkAdapter()

    @cached_property
    def ingestion(self) -> EdgarIngestionService:
        from dagflow_security_shareholder.ingestion import EdgarIngestionService

        return EdgarIngestionService(
            edgar_identity=self.edgar_identity,
            sec_13f_lookback_days=self.sec_13f_lookback_days,
            sec_13f_filing_limit=self.sec_13f_filing_limit,
            sec_security_focus_limit=self.sec_security_focus_limit,
            openfigi_api_key=self.openfigi_api_key,
            finnhub_api_key=self.finnhub_api_key,
        )

    def source_descriptor(self, source_name: str, business_date: date) -> SourceDescriptor:
        if source_name in ("sec_company_tickers", "sec_company_facts"):
            sources = self._sec_adapter.build_sources(business_date)
            index = 0 if source_name == "sec_company_tickers" else 1
            return sources[index]
        if source_name in ("holdings_13f", "holdings_13f_filers"):
            sources = self._thirteenf_adapter.build_sources(business_date)
            index = 0 if source_name == "holdings_13f" else 1
            return sources[index]
        raise KeyError(f"Unknown source: {source_name}")

    def fetch_rows(self, source_name: str, business_date: date) -> list[dict[str, Any]]:
        if source_name in _DERIVED:
            raise NotImplementedError(
                f"Source '{source_name}' is derived from '{_DERIVED[source_name]}'. "
                "Use fetch_derived_rows() instead."
            )
        if source_name == "sec_company_tickers":
            return self.ingestion.build_security_master_tickers(business_date)
        if source_name == "holdings_13f":
            return self.ingestion.build_shareholder_holdings(business_date)
        raise KeyError(f"Unsupported source capture: {source_name}")

    def is_derived_source(self, source_name: str) -> bool:
        return source_name in _DERIVED

    def derived_source_parent(self, source_name: str) -> str:
        if source_name not in _DERIVED:
            raise KeyError(f"Source '{source_name}' is not a derived source")
        return _DERIVED[source_name]

    def fetch_derived_rows(
        self, source_name: str, business_date: date, parent_rows: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        if source_name == "sec_company_facts":
            return self.ingestion.build_security_master_facts_from_ticker_rows(
                business_date, parent_rows
            )
        if source_name == "holdings_13f_filers":
            return self.ingestion.build_shareholder_filers_from_holding_rows(parent_rows)
        raise KeyError(f"Unsupported derived source: {source_name}")

    def project_csv_row(self, source_name: str, row: dict[str, Any]) -> dict[str, Any]:
        if source_name == "sec_company_tickers":
            return {
                "source_record_id": row["source_record_id"],
                "cik": row["cik"],
                "ticker": row["ticker"],
                "company_name": row["company_name"],
                "exchange": row["exchange"],
                "holder_count_recent_window": row["source_payload"].get(
                    "holder_count_recent_window"
                ),
                "reported_shares_recent_window": row["source_payload"].get(
                    "reported_shares_recent_window"
                ),
                "top_holder_shares_recent_window": row["source_payload"].get(
                    "top_holder_shares_recent_window"
                ),
                "source_payload_hash": row["source_payload_hash"],
                "row_hash": row["row_hash"],
            }
        if source_name == "sec_company_facts":
            return {
                "source_record_id": row["source_record_id"],
                "cik": row["cik"],
                "fact_name": row["fact_name"],
                "fact_value": row["fact_value"],
                "unit": row["unit"],
                "retrieval_status": row["source_payload"].get("retrieval_status"),
                "source_payload_hash": row["source_payload_hash"],
                "row_hash": row["row_hash"],
            }
        if source_name == "holdings_13f_filers":
            return {
                "source_record_id": row["source_record_id"],
                "accession_number": row["accession_number"],
                "filer_cik": row["filer_cik"],
                "filer_name": row["filer_name"],
                "report_period": row["report_period"],
                "filing_date": row["source_payload"].get("filing_date"),
                "focus_holdings_count": row["source_payload"].get("focus_holdings_count"),
                "source_payload_hash": row["source_payload_hash"],
                "row_hash": row["row_hash"],
            }
        if source_name == "holdings_13f":
            return {
                "source_record_id": row["source_record_id"],
                "accession_number": row["accession_number"],
                "filer_cik": row["filer_cik"],
                "filer_name": row["source_payload"].get("filer_name"),
                "report_period": row["source_payload"].get("report_period"),
                "issuer_name": row["source_payload"].get("issuer_name"),
                "resolved_ticker": row["security_identifier"],
                "ticker_source": row["source_payload"].get("ticker_source"),
                "ticker_sources": "|".join(row["source_payload"].get("ticker_sources", [])),
                "cusip": row["cusip"],
                "shares_held": row["shares_held"],
                "market_value": row["market_value"],
                "holder_count_recent_window": row["source_payload"].get(
                    "holder_count_recent_window"
                ),
                "top_holder_shares_recent_window": row["source_payload"].get(
                    "top_holder_shares_recent_window"
                ),
                "reported_shares_recent_window": row["source_payload"].get(
                    "reported_shares_recent_window"
                ),
                "aggregated_rows": row["source_payload"].get("aggregated_rows"),
                "source_payload_hash": row["source_payload_hash"],
                "row_hash": row["row_hash"],
            }
        raise KeyError(f"Unsupported source: {source_name}")

    def csv_fieldnames(self, source_name: str) -> list[str]:
        if source_name not in _FIELDNAMES:
            raise KeyError(f"No fieldnames for source: {source_name}")
        return _FIELDNAMES[source_name]

    def deserialize_csv_row(
        self,
        source_name: str,
        row: dict[str, str],
        source_file_id: Any,
        source_file_name: str,
        row_number: int,
    ) -> dict[str, Any]:
        if source_name == "sec_company_tickers":
            payload: dict[str, Any] = {
                "cik": row["cik"],
                "ticker": row["ticker"],
                "company_name": row["company_name"],
                "exchange": row["exchange"] or None,
                "holder_count_recent_window": _csv_int(row.get("holder_count_recent_window")),
                "reported_shares_recent_window": _csv_float(
                    row.get("reported_shares_recent_window")
                ),
                "top_holder_shares_recent_window": _csv_float(
                    row.get("top_holder_shares_recent_window")
                ),
            }
            return {
                "source_file_id": source_file_id,
                "source_record_id": row["source_record_id"],
                "source_payload": payload,
                "source_payload_hash": row["source_payload_hash"],
                "source_file_name": source_file_name,
                "source_file_row_number": row_number,
                "cik": row["cik"],
                "ticker": row["ticker"],
                "company_name": row["company_name"],
                "exchange": row["exchange"] or None,
                "row_hash": row["row_hash"],
            }
        if source_name == "sec_company_facts":
            payload = {
                "cik": row["cik"],
                "fact_name": row["fact_name"],
                "fact_value": _csv_float(row.get("fact_value")),
                "unit": row["unit"] or None,
                "retrieval_status": row["retrieval_status"] or None,
            }
            return {
                "source_file_id": source_file_id,
                "source_record_id": row["source_record_id"],
                "source_payload": payload,
                "source_payload_hash": row["source_payload_hash"],
                "source_file_name": source_file_name,
                "source_file_row_number": row_number,
                "cik": row["cik"],
                "fact_name": row["fact_name"],
                "fact_value": _csv_float(row.get("fact_value")),
                "unit": row["unit"] or None,
                "row_hash": row["row_hash"],
            }
        if source_name == "holdings_13f_filers":
            report_period = _csv_date(row.get("report_period"))
            payload = {
                "accession_number": row["accession_number"],
                "filer_cik": row["filer_cik"],
                "filer_name": row["filer_name"],
                "report_period": report_period.isoformat() if report_period else None,
                "filing_date": row.get("filing_date") or None,
                "focus_holdings_count": _csv_int(row.get("focus_holdings_count")),
            }
            return {
                "source_file_id": source_file_id,
                "source_record_id": row["source_record_id"],
                "source_payload": payload,
                "source_payload_hash": row["source_payload_hash"],
                "source_file_name": source_file_name,
                "source_file_row_number": row_number,
                "accession_number": row["accession_number"],
                "filer_cik": row["filer_cik"],
                "filer_name": row["filer_name"],
                "report_period": report_period,
                "row_hash": row["row_hash"],
            }
        if source_name == "holdings_13f":
            ticker_sources = [item for item in (row.get("ticker_sources") or "").split("|") if item]
            report_period = _csv_date(row.get("report_period"))
            payload = {
                "accession_number": row["accession_number"],
                "filer_cik": row["filer_cik"],
                "filer_name": row["filer_name"] or None,
                "report_period": report_period.isoformat() if report_period else None,
                "issuer_name": row["issuer_name"] or None,
                "resolved_ticker": row["resolved_ticker"],
                "ticker_source": row["ticker_source"] or None,
                "ticker_sources": ticker_sources,
                "cusip": row["cusip"] or None,
                "shares_held": _csv_float(row.get("shares_held")),
                "market_value_usd": _csv_float(row.get("market_value")),
                "holder_count_recent_window": _csv_int(row.get("holder_count_recent_window")),
                "top_holder_shares_recent_window": _csv_float(
                    row.get("top_holder_shares_recent_window")
                ),
                "reported_shares_recent_window": _csv_float(
                    row.get("reported_shares_recent_window")
                ),
                "aggregated_rows": _csv_int(row.get("aggregated_rows")),
            }
            return {
                "source_file_id": source_file_id,
                "source_record_id": row["source_record_id"],
                "source_payload": payload,
                "source_payload_hash": row["source_payload_hash"],
                "source_file_name": source_file_name,
                "source_file_row_number": row_number,
                "accession_number": row["accession_number"],
                "filer_cik": row["filer_cik"],
                "security_identifier": row["resolved_ticker"],
                "cusip": row["cusip"] or None,
                "shares_held": _csv_float(row.get("shares_held")),
                "market_value": _csv_float(row.get("market_value")),
                "row_hash": row["row_hash"],
            }
        raise KeyError(f"Unsupported source: {source_name}")

    def load_source(
        self,
        source_name: str,
        run_id: UUID,
        business_date: date,
        rows: list[dict[str, Any]],
        db_url: str,
    ) -> int:
        if source_name not in _LOAD_QUERIES:
            raise KeyError(f"No load query for source: {source_name}")
        table_name, query = _LOAD_QUERIES[source_name]
        payload = [
            {
                **row,
                "source_file_id": row.get("source_file_id"),
                "source_payload": Jsonb(row["source_payload"]),
            }
            for row in rows
        ]
        with psycopg.connect(db_url, autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(f"delete from {table_name} where run_id = %s", (run_id,))
                cursor.executemany(
                    query,
                    [{"run_id": run_id, "business_date": business_date, **row} for row in payload],
                )
            connection.commit()
        return len(rows)

    def review_lineage_query(self, dataset_code: str) -> str | None:
        queries: dict[str, str] = {
            "security_master": """
                insert into lineage.row_lineage_edges (
                    pipeline_code, dataset_code, run_id, business_date,
                    from_layer, from_table, from_row_hash,
                    to_layer, to_table, to_row_hash,
                    relationship_type, metadata
                )
                select %s, 'security_master', %s, %s,
                    'raw', 'raw.sec_company_tickers', r.row_hash,
                    'review', 'review.security_master_daily', s.current_row_hash,
                    'published_to_review',
                    jsonb_build_object('cik', s.cik, 'ticker', s.ticker)
                from review.security_master_daily s
                join raw.sec_company_tickers r
                  on r.run_id = s.run_id and r.cik = s.cik and r.ticker = s.ticker
                where s.run_id = %s
            """,
            "shareholder_holdings": """
                insert into lineage.row_lineage_edges (
                    pipeline_code, dataset_code, run_id, business_date,
                    from_layer, from_table, from_row_hash,
                    to_layer, to_table, to_row_hash,
                    relationship_type, metadata
                )
                select %s, 'shareholder_holdings', %s, %s,
                    'raw', 'raw.holdings_13f', r.row_hash,
                    'review', 'review.shareholder_holdings_daily', h.current_row_hash,
                    'published_to_review',
                    jsonb_build_object(
                        'accession_number', h.accession_number,
                        'security_identifier', h.security_identifier
                    )
                from review.shareholder_holdings_daily h
                join raw.holdings_13f r
                  on r.run_id = h.run_id
                 and r.accession_number = h.accession_number
                 and r.filer_cik = h.filer_cik
                 and r.security_identifier = h.security_identifier
                where h.run_id = %s
            """,
        }
        return queries.get(dataset_code)

    def export_query_details(
        self, dataset_code: str
    ) -> tuple[str, str, list[str], list[str]] | None:
        details: dict[str, tuple[str, str, list[str], list[str]]] = {
            "security_master": (
                """
                select security_id as _row_export_key, business_date,
                    ticker, issuer_name, investable_shares, review_materiality_score
                from marts.securities where run_id = %s order by ticker
                """,
                """
                select origin_mart_row_id as _row_export_key, business_date,
                    ticker, issuer_name, investable_shares, review_materiality_score
                from review.security_master_daily
                where run_id = %s and approval_state in ('approved', 'exported')
                order by ticker
                """,
                [
                    "business_date",
                    "ticker",
                    "issuer_name",
                    "investable_shares",
                    "review_materiality_score",
                ],
                ["_row_export_key"],
            ),
            "shareholder_holdings": (
                """
                select holding_id as _row_export_key, business_date,
                    filer_name, security_name, shares_held_raw as shares_held,
                    holding_pct_of_outstanding
                from marts.holdings where run_id = %s order by filer_name, security_name
                """,
                """
                select origin_mart_row_id as _row_export_key, business_date,
                    filer_name, security_name, shares_held_raw as shares_held,
                    holding_pct_of_outstanding
                from review.shareholder_holdings_daily
                where run_id = %s and approval_state in ('approved', 'exported')
                  and coalesce(is_deleted, false) = false
                order by filer_name, security_name
                """,
                [
                    "business_date",
                    "filer_name",
                    "security_name",
                    "shares_held",
                    "holding_pct_of_outstanding",
                ],
                ["_row_export_key"],
            ),
        }
        return details.get(dataset_code)
