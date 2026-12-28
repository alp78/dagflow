from __future__ import annotations

from datetime import date
from typing import Any, Protocol
from uuid import UUID

from dagflow_source_adapters.contracts import SourceDescriptor


class SourceAdapter(Protocol):
    adapter_type: str

    def build_sources(self, business_date: date) -> list[SourceDescriptor]: ...


class WorkflowConnector(Protocol):
    workflow_code: str
    source_names: list[str]

    def source_descriptor(self, source_name: str, business_date: date) -> SourceDescriptor: ...

    def fetch_rows(self, source_name: str, business_date: date) -> list[dict[str, Any]]: ...

    def is_derived_source(self, source_name: str) -> bool: ...

    def derived_source_parent(self, source_name: str) -> str: ...

    def fetch_derived_rows(
        self, source_name: str, business_date: date, parent_rows: list[dict[str, Any]]
    ) -> list[dict[str, Any]]: ...

    def project_csv_row(self, source_name: str, row: dict[str, Any]) -> dict[str, Any]: ...

    def csv_fieldnames(self, source_name: str) -> list[str]: ...

    def deserialize_csv_row(
        self,
        source_name: str,
        row: dict[str, str],
        source_file_id: Any,
        source_file_name: str,
        row_number: int,
    ) -> dict[str, Any]: ...

    def load_source(
        self,
        source_name: str,
        run_id: UUID,
        business_date: date,
        rows: list[dict[str, Any]],
        db_url: str,
    ) -> int: ...

    def review_lineage_query(self, dataset_code: str) -> str | None:  # noqa: ARG002
        return None

    def export_query_details(
        self,
        dataset_code: str,  # noqa: ARG002
    ) -> tuple[str, str, list[str], list[str]] | None:
        return None
