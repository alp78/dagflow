from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest
from dagflow_api.routers import warehouse
from fastapi import HTTPException


def test_ident_rejects_unsafe_schema_names() -> None:
    with pytest.raises(HTTPException):
        warehouse._ident("security_shareholder;drop table audit.change_log")


def test_diff_row_detects_null_safe_field_changes() -> None:
    row = {
        "business_date": date(2026, 4, 22),
        "universe_code": "default",
        "i__present": "security_shareholder",
        "r__present": "security_shareholder",
        "approval_state": "exported",
        "manual_edit_count": 1,
        "review_run_id": "run-001",
        "reviewed_at": "2026-04-22T12:00:00",
        "i_cik": "0000320193",
        "r_cik": "0000320193",
        "i_ticker": "AAPL",
        "r_ticker": "AAPL",
        "i_issuer_name": "Apple Inc.",
        "r_issuer_name": "Apple Inc.",
        "i_exchange": "Nasdaq",
        "r_exchange": "Nasdaq",
        "i_shares_outstanding_raw": None,
        "r_shares_outstanding_raw": Decimal("14681140000"),
    }

    diff = warehouse._diff_row(row, "securities", warehouse.DOMAIN_TABLES["securities"])

    assert diff is not None
    assert diff["operation"] == "modified"
    assert diff["business_key"] == "AAPL"
    assert diff["changed_field_count"] == 1
    assert diff["changed_fields"] == [
        {
            "column": "shares_outstanding_raw",
            "ingestion": None,
            "review": 14681140000.0,
        }
    ]


def test_diff_row_skips_unchanged_pairs() -> None:
    row = {
        "business_date": date(2026, 4, 22),
        "universe_code": "default",
        "i__present": "security_shareholder",
        "r__present": "security_shareholder",
        "i_cik": "0000320193",
        "r_cik": "0000320193",
        "i_ticker": "AAPL",
        "r_ticker": "AAPL",
        "i_issuer_name": "Apple Inc.",
        "r_issuer_name": "Apple Inc.",
        "i_exchange": "Nasdaq",
        "r_exchange": "Nasdaq",
    }

    diff = warehouse._diff_row(row, "securities", warehouse.DOMAIN_TABLES["securities"])

    assert diff is None


def test_diff_row_skips_ingestion_only_baseline_rows() -> None:
    row = {
        "business_date": date(2026, 4, 22),
        "universe_code": "default",
        "i__present": "security_shareholder",
        "r__present": None,
        "i_cik": "0000320193",
        "i_ticker": "AAPL",
        "i_issuer_name": "Apple Inc.",
        "i_exchange": "Nasdaq",
        "i_shares_outstanding_raw": Decimal("14681140000"),
    }

    diff = warehouse._diff_row(row, "securities", warehouse.DOMAIN_TABLES["securities"])

    assert diff is None


def test_diff_row_marks_review_only_rows_as_created() -> None:
    row = {
        "business_date": date(2026, 4, 22),
        "universe_code": "default",
        "i__present": None,
        "r__present": "security_shareholder",
        "r_security_identifier": "AAPL",
        "r_security_name": "Apple Inc.",
        "r_filer_name": "Sample Capital",
        "r_filer_cik": "0001234567",
        "r_accession_number": "0001234567-26-000001",
        "r_shares_held_raw": Decimal("1000"),
        "r_is_deleted": False,
    }

    diff = warehouse._diff_row(row, "holdings", warehouse.DOMAIN_TABLES["holdings"])

    assert diff is not None
    assert diff["operation"] == "created"
    assert diff["business_key"] == "AAPL"
    assert diff["changed_field_count"] > 0
