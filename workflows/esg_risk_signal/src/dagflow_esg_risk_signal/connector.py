from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any
from uuid import UUID

from dagflow_source_adapters.contracts import SourceDescriptor


@dataclass
class EsgRiskSignalConnector:
    workflow_code: str = "esg_risk_signal"
    source_names: list[str] = field(
        default_factory=lambda: [
            "epa_ghgrp_emissions",
            "osha_violations",
            "sec_10k_risk_factors",
            "sec_def14a_proxy",
        ]
    )
    """Stub connector for the ESG Risk Signal Pipeline.

    Implements the WorkflowConnector protocol with stub methods.
    Real implementation will add EPA REST, OSHA bulk CSV, and SEC
    EDGAR full-text adapters for ESG data ingestion and AI scoring.
    """

    def source_descriptor(self, source_name: str, business_date: date) -> SourceDescriptor:
        raise NotImplementedError("ESG connector not yet implemented")

    def fetch_rows(self, source_name: str, business_date: date) -> list[dict[str, Any]]:
        raise NotImplementedError("ESG connector not yet implemented")

    def is_derived_source(self, source_name: str) -> bool:  # noqa: ARG002
        return False

    def derived_source_parent(self, source_name: str) -> str:
        raise NotImplementedError("ESG connector not yet implemented")

    def fetch_derived_rows(
        self,
        source_name: str,
        business_date: date,
        parent_rows: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        raise NotImplementedError("ESG connector not yet implemented")

    def project_csv_row(self, source_name: str, row: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError("ESG connector not yet implemented")

    def csv_fieldnames(self, source_name: str) -> list[str]:
        raise NotImplementedError("ESG connector not yet implemented")

    def deserialize_csv_row(
        self,
        source_name: str,
        row: dict[str, str],
        source_file_id: Any,
        source_file_name: str,
        row_number: int,
    ) -> dict[str, Any]:
        raise NotImplementedError("ESG connector not yet implemented")

    def load_source(
        self,
        source_name: str,
        run_id: UUID,
        business_date: date,
        rows: list[dict[str, Any]],
        db_url: str,
    ) -> int:
        raise NotImplementedError("ESG connector not yet implemented")

    def review_lineage_query(self, dataset_code: str) -> str | None:  # noqa: ARG002
        return None

    def export_query_details(
        self,
        dataset_code: str,  # noqa: ARG002
    ) -> tuple[str, str, list[str], list[str]] | None:
        return None
