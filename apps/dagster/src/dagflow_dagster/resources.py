from __future__ import annotations

import csv
import hashlib
import json
import logging
import os
import shutil
import sys
import threading
from collections.abc import Mapping
from datetime import UTC, date, datetime
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID

import psycopg
from dagflow_pipeline_framework.contracts import PipelineRegistration
from dagflow_pipeline_framework.registry import PipelineRegistryRepository
from dagflow_source_adapters.registry import get_adapter
from dagster import ConfigurableResource
from dagster_dbt import DbtCliResource
from psycopg.sql import SQL, Identifier
from psycopg.types.json import Jsonb

from dagflow_dagster.config import get_settings
from dagflow_dagster.dbt_topology import get_dbt_project
from dagflow_dagster.execution import (
    export_step_key,
    pipeline_step_definition,
    pipeline_step_definitions,
)
from dagflow_dagster.workflow_config import (
    dataset_codes_for_pipeline,
    datasets_for_pipeline,
    requires_approval_of,
    resolve_pipeline_code,
    review_table_for_dataset,
    sources_for_pipeline,
)
from dagflow_dagster.workflow_config import (
    workspace_relations_for_pipeline as _config_workspace_relations,
)

if TYPE_CHECKING:
    from dagflow_dagster.warehouse import WarehouseClient

ISSUE_STATUS_PENDING = "pending_correction"
ISSUE_STATUS_CORRECTED = "corrected"
ISSUE_STATUS_ORIGINAL = "original"
ISSUE_STATUS_SUPERSEDED = "superseded"


class ControlPlaneResource(ConfigurableResource):
    direct_database_url: str
    control_direct_url: str = ""
    workflow_direct_url: str = ""
    workflow_direct_urls: dict[str, str] = {}
    export_root_dir: str = ""
    landing_root_dir: str = ""
    workflow_landing_dirs: dict[str, str] = {}
    workflow_export_dirs: dict[str, str] = {}
    anthropic_api_key: str | None = None
    warehouse_host: str = ""
    warehouse_port: int = 1433
    warehouse_user: str = "sa"
    warehouse_password: str = ""
    warehouse_database: str = "dagflow_warehouse"
    connector_kwargs: dict[str, Any] = {}

    @property
    def _control_url(self) -> str:
        return self.control_direct_url or self.direct_database_url

    @property
    def _workflow_url(self) -> str:
        return self.workflow_direct_url or self.direct_database_url

    def _workflow_url_for(self, pipeline_code: str) -> str:
        if self.workflow_direct_urls:
            url = self.workflow_direct_urls.get(pipeline_code)
            if url:
                return url
        return self._workflow_url

    @cached_property
    def _warehouse_client(self) -> WarehouseClient | None:
        if not self.warehouse_host:
            return None
        from dagflow_dagster.warehouse import WarehouseClient

        return WarehouseClient(
            host=self.warehouse_host,
            port=self.warehouse_port,
            user=self.warehouse_user,
            password=self.warehouse_password,
            database=self.warehouse_database,
        )

    @cached_property
    def _workflow_connectors(self) -> dict[str, Any]:
        from importlib import import_module

        from dagflow_dagster.workflow_config import load_config

        connectors: dict[str, Any] = {}
        for wf in load_config()["workflows"]:
            connector_class_path = wf.get("connector_class")
            if not connector_class_path:
                continue
            module_path, class_name = connector_class_path.rsplit(":", 1)
            module = import_module(module_path)
            cls = getattr(module, class_name)
            import dataclasses

            accepted = {f.name for f in dataclasses.fields(cls)}
            kwargs = {k: v for k, v in (self.connector_kwargs or {}).items() if k in accepted}
            instance = cls(**kwargs)
            connectors[wf["name"]] = instance
        return connectors

    def _connector_for_pipeline(self, pipeline_code: str) -> Any | None:
        return self._workflow_connectors.get(pipeline_code)

    @cached_property
    def _anthropic_client(self) -> Any | None:
        if not self.anthropic_api_key:
            return None
        try:
            import anthropic

            return anthropic.Anthropic(api_key=self.anthropic_api_key)
        except ImportError:
            logging.getLogger("dagflow.ai_context").warning(
                "anthropic package not installed; AI context generation disabled"
            )
            return None

    def _connector_for_source(self, source_name: str) -> Any:
        from dagflow_source_adapters.registry import connector_workflow_code_for_source

        wf_code = connector_workflow_code_for_source(source_name)
        if wf_code is None:
            from dagflow_dagster.workflow_config import get_source

            wf_code = get_source(source_name)["pipeline_code"]
        return self._workflow_connectors[wf_code]

    @staticmethod
    def _json_ready(value: Any) -> Any:
        if isinstance(value, dict):
            return {str(key): ControlPlaneResource._json_ready(item) for key, item in value.items()}
        if isinstance(value, list | tuple):
            return [ControlPlaneResource._json_ready(item) for item in value]
        if isinstance(value, datetime | date):
            return value.isoformat()
        if isinstance(value, UUID):
            return str(value)
        if isinstance(value, Path):
            return str(value)
        return value

    def enabled_pipelines(self) -> list[PipelineRegistration]:
        repository = PipelineRegistryRepository()
        pipelines = repository.list_pipelines(self._control_url)
        return [
            pipeline for pipeline in pipelines if pipeline.is_enabled and pipeline.is_schedulable
        ]

    def pipeline_registration(self, pipeline_code: str) -> PipelineRegistration:
        repository = PipelineRegistryRepository()
        pipelines = repository.list_pipelines(self._control_url)
        for pipeline in pipelines:
            if pipeline.pipeline_code == pipeline_code:
                return pipeline
        raise KeyError(f"Unknown pipeline code: {pipeline_code}")

    def source_descriptors_for_pipeline(self, pipeline_code: str, business_date: date) -> list[Any]:
        _ = self._workflow_connectors
        sources = sources_for_pipeline(pipeline_code)
        if sources:
            adapter_types = list(dict.fromkeys(s["adapter_type"] for s in sources))
            descriptors: list[Any] = []
            for adapter_type in adapter_types:
                try:
                    descriptors.extend(get_adapter(adapter_type).build_sources(business_date))
                except KeyError:
                    pass
            return descriptors
        try:
            registration = self.pipeline_registration(pipeline_code)
            adapter = get_adapter(registration.adapter_type)
        except KeyError:
            return []
        return [
            descriptor
            for descriptor in adapter.build_sources(business_date)
            if descriptor.pipeline_code == pipeline_code
        ]

    def pipeline_enabled(self, pipeline_code: str) -> bool:
        with psycopg.connect(self._control_url) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    select is_enabled
                    from control.pipeline_registry
                    where pipeline_code = %s
                    """,
                    (pipeline_code,),
                )
                row = cursor.fetchone()
        if row is None:
            return False
        return bool(row[0])

    def current_business_date(self) -> date:
        with psycopg.connect(self._workflow_url) as connection:
            with connection.cursor() as cursor:
                cursor.execute("select current_date")
                row = cursor.fetchone()
        if row is None:
            raise RuntimeError("Unable to resolve current business date from the database")
        return row[0]

    @staticmethod
    def _normalize_csv_value(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, float):
            return f"{value:.12g}"
        if isinstance(value, (UUID, date, datetime)):
            return str(value)
        return str(value)

    def _source_descriptor(self, source_name: str, business_date: date) -> Any:
        return self._connector_for_source(source_name).source_descriptor(source_name, business_date)

    def _landing_root_path(self, pipeline_code: str = "") -> Path:
        if pipeline_code and self.workflow_landing_dirs:
            wf_path = self.workflow_landing_dirs.get(pipeline_code)
            if wf_path:
                p = Path(wf_path)
                p.mkdir(parents=True, exist_ok=True)
                return p
        if self.landing_root_dir:
            landing_root = Path(self.landing_root_dir)
            landing_root.mkdir(parents=True, exist_ok=True)
            return landing_root
        return Path(".")

    def _export_root_for_pipeline(self, pipeline_code: str = "") -> Path:
        if pipeline_code and self.workflow_export_dirs:
            wf_path = self.workflow_export_dirs.get(pipeline_code)
            if wf_path:
                return Path(wf_path)
        if self.export_root_dir:
            return Path(self.export_root_dir)
        return Path(".")

    def _resolve_workflow_code(self, code: str) -> str:
        if code in self.workflow_landing_dirs:
            return code
        resolved = resolve_pipeline_code(code)
        if resolved in self.workflow_landing_dirs:
            return resolved
        return code

    def _resolve_storage_path(self, file_record: dict[str, Any]) -> Path:
        configured_path = Path(str(file_record["storage_path"]))
        if configured_path.exists():
            return configured_path
        pc = self._resolve_workflow_code(str(file_record.get("pipeline_code", "")))
        return self._landing_root_path(pc) / str(file_record["object_key"])

    def _raw_storage_path(self, descriptor: Any) -> Path:
        pc = self._resolve_workflow_code(getattr(descriptor, "pipeline_code", ""))
        return self._landing_root_path(pc) / str(descriptor.object_key)

    def _canonical_storage_path(self, descriptor: Any) -> Path:
        pc = self._resolve_workflow_code(getattr(descriptor, "pipeline_code", ""))
        if descriptor.canonical_object_key:
            return self._landing_root_path(pc) / str(descriptor.canonical_object_key)
        raw_path = self._raw_storage_path(descriptor)
        return raw_path.with_suffix(f".{descriptor.canonical_format}")

    def _manifest_storage_path(self, descriptor: Any) -> Path:
        pc = self._resolve_workflow_code(getattr(descriptor, "pipeline_code", ""))
        if descriptor.manifest_object_key:
            return self._landing_root_path(pc) / str(descriptor.manifest_object_key)
        raw_path = self._raw_storage_path(descriptor)
        return raw_path.with_name("manifest.json")

    def _source_root_path(self, descriptor: Any) -> Path:
        return self._raw_storage_path(descriptor).parent.parent

    @staticmethod
    def _read_json_file(file_path: Path) -> dict[str, Any] | None:
        if not file_path.exists():
            return None
        payload = json.loads(file_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            return None
        return payload

    @staticmethod
    def _row_count_from_csv(file_path: Path) -> int:
        with file_path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            return sum(1 for _ in reader)

    @staticmethod
    def _synthetic_source_file_id(source_name: str, business_date: date) -> str:
        digest = hashlib.sha1(f"{source_name}:{business_date.isoformat()}".encode()).hexdigest()
        return digest

    @staticmethod
    def _json_ready_value(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, dict):
            return {
                str(key): ControlPlaneResource._json_ready_value(inner_value)
                for key, inner_value in value.items()
            }
        if isinstance(value, list):
            return [ControlPlaneResource._json_ready_value(item) for item in value]
        if isinstance(value, (UUID, date, datetime)):
            return str(value)
        if isinstance(value, float):
            return float(value)
        if isinstance(value, int | str | bool):
            return value
        return str(value)

    def _write_canonical_parquet(
        self,
        descriptor: Any,
        rows: list[dict[str, Any]],
        capture_rows: list[dict[str, Any]],
        raw_storage_path: Path,
    ) -> dict[str, Any]:
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ModuleNotFoundError as error:
            raise RuntimeError(
                "pyarrow is required to write canonical parquet source artifacts."
            ) from error

        canonical_path = self._canonical_storage_path(descriptor)
        canonical_path.parent.mkdir(parents=True, exist_ok=True)

        payload_rows: list[dict[str, Any]] = []
        for row, capture_row in zip(rows, capture_rows, strict=False):
            record_id = row.get("source_record_id") or capture_row.get("source_record_id") or ""
            row_hash = row.get("row_hash") or capture_row.get("row_hash") or ""
            payload_rows.append(
                {
                    "_pipeline_code": descriptor.pipeline_code,
                    "_dataset_code": descriptor.dataset_code,
                    "_source_name": descriptor.source_name,
                    "_business_date": descriptor.business_date.isoformat(),
                    "_extracted_at": datetime.now(UTC).isoformat(timespec="seconds"),
                    "_record_id": str(record_id),
                    "_row_hash": str(row_hash),
                    "_source_uri": descriptor.source_url,
                    "_schema_version": descriptor.schema_version,
                    **{key: self._json_ready_value(value) for key, value in row.items()},
                }
            )

        table = pa.Table.from_pylist(payload_rows)
        pq.write_table(table, canonical_path)
        return {
            "canonical_storage_path": str(canonical_path),
            "canonical_object_key": str(
                descriptor.canonical_object_key
                or canonical_path.relative_to(
                    self._landing_root_path(
                        self._resolve_workflow_code(getattr(descriptor, "pipeline_code", ""))
                    )
                )
            ),
            "canonical_format": descriptor.canonical_format,
            "canonical_checksum": self._file_checksum(canonical_path),
            "canonical_row_count": len(payload_rows),
            "raw_storage_path": str(raw_storage_path),
            "raw_object_key": str(descriptor.object_key),
            "schema_version": descriptor.schema_version,
        }

    def _write_source_manifest(
        self,
        descriptor: Any,
        *,
        row_count: int,
        raw_storage_path: Path,
        raw_checksum: str,
        raw_file_size_bytes: int,
        artifact_metadata: dict[str, Any],
        extra_metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        manifest_path = self._manifest_storage_path(descriptor)
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest = {
            "pipeline_code": descriptor.pipeline_code,
            "dataset_code": descriptor.dataset_code,
            "source_name": descriptor.source_name,
            "business_date": descriptor.business_date.isoformat(),
            "source_url": descriptor.source_url,
            "capture_mode": descriptor.ingestion_mode,
            "raw_format": descriptor.expected_format,
            "canonical_format": descriptor.canonical_format,
            "schema_version": descriptor.schema_version,
            "row_count": row_count,
            "raw_storage_path": str(raw_storage_path),
            "raw_object_key": str(descriptor.object_key),
            "raw_checksum": raw_checksum,
            "raw_file_size_bytes": raw_file_size_bytes,
            "captured_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "availability_status": "ready",
            "artifacts": artifact_metadata,
            "metadata": extra_metadata or {},
        }
        manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
        return {
            "manifest_storage_path": str(manifest_path),
            "manifest_object_key": str(
                descriptor.manifest_object_key
                or manifest_path.relative_to(
                    self._landing_root_path(
                        self._resolve_workflow_code(getattr(descriptor, "pipeline_code", ""))
                    )
                )
            ),
            "manifest_checksum": self._file_checksum(manifest_path),
        }

    @staticmethod
    def _file_checksum(file_path: Path) -> str:
        digest = hashlib.sha256()
        with file_path.open("rb") as handle:
            while True:
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
        return digest.hexdigest()

    def _existing_source_file(
        self,
        pipeline_code: str,
        source_name: str,
        business_date: date,
    ) -> dict[str, Any] | None:
        resolved_pc = resolve_pipeline_code(pipeline_code)
        query = """
        select
            source_file_id,
            pipeline_code,
            dataset_code,
            source_name,
            business_date,
            storage_backend,
            storage_path,
            object_key,
            source_url,
            source_format,
            capture_mode,
            content_checksum,
            row_count,
            file_size_bytes,
            metadata,
            captured_at
        from control.source_file_registry
        where pipeline_code = %s
          and source_name = %s
          and business_date = %s
        """
        with psycopg.connect(self._control_url) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(query, (resolved_pc, source_name, business_date))
                row = cursor.fetchone()
        return dict(row) if row is not None else None

    def _register_source_file(
        self,
        *,
        descriptor: Any,
        storage_path: Path,
        checksum: str,
        row_count: int,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        query = """
        insert into control.source_file_registry (
            pipeline_code,
            dataset_code,
            source_name,
            business_date,
            storage_backend,
            storage_path,
            object_key,
            source_url,
            source_format,
            capture_mode,
            content_checksum,
            row_count,
            file_size_bytes,
            metadata
        )
        values (%s, %s, %s, %s, 'filesystem', %s, %s, %s, %s, %s, %s, %s, %s, %s)
        on conflict (pipeline_code, source_name, business_date) do update
        set storage_path = excluded.storage_path,
            object_key = excluded.object_key,
            source_url = excluded.source_url,
            source_format = excluded.source_format,
            capture_mode = excluded.capture_mode,
            content_checksum = excluded.content_checksum,
            row_count = excluded.row_count,
            file_size_bytes = excluded.file_size_bytes,
            metadata = control.source_file_registry.metadata || excluded.metadata
        returning
            source_file_id,
            pipeline_code,
            dataset_code,
            source_name,
            business_date,
            storage_backend,
            storage_path,
            object_key,
            source_url,
            source_format,
            capture_mode,
            content_checksum,
            row_count,
            file_size_bytes,
            metadata,
            captured_at
        """
        with psycopg.connect(self._control_url, autocommit=False) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(
                    query,
                    (
                        resolve_pipeline_code(descriptor.pipeline_code),
                        descriptor.dataset_code,
                        descriptor.source_name,
                        descriptor.business_date,
                        str(storage_path),
                        descriptor.object_key,
                        descriptor.source_url,
                        descriptor.expected_format,
                        descriptor.ingestion_mode,
                        checksum,
                        row_count,
                        storage_path.stat().st_size,
                        Jsonb(metadata or {}),
                    ),
                )
                row = cursor.fetchone()
            connection.commit()
        if row is None:
            raise RuntimeError(
                f"Unable to register landed source file for {descriptor.source_name}"
            )
        return dict(row)

    def _register_landed_source_file(
        self,
        source_name: str,
        business_date: date,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        descriptor = self._source_descriptor(source_name, business_date)
        raw_storage_path = self._raw_storage_path(descriptor)
        if not raw_storage_path.exists():
            return None

        raw_checksum = self._file_checksum(raw_storage_path)
        manifest_path = self._manifest_storage_path(descriptor)
        manifest_payload = self._read_json_file(manifest_path) or {}
        manifest_artifacts = manifest_payload.get("artifacts")
        if not isinstance(manifest_artifacts, dict):
            manifest_artifacts = {}
        extra_metadata = manifest_payload.get("metadata")
        if not isinstance(extra_metadata, dict):
            extra_metadata = {}
        if metadata:
            extra_metadata.update(metadata)

        row_count = int(
            manifest_payload.get("row_count") or self._row_count_from_csv(raw_storage_path)
        )
        canonical_path = self._canonical_storage_path(descriptor)
        _descriptor_landing_root = self._landing_root_path(
            self._resolve_workflow_code(getattr(descriptor, "pipeline_code", ""))
        )
        artifact_metadata: dict[str, Any] = {}
        if canonical_path.exists():
            artifact_metadata = {
                "canonical_storage_path": str(canonical_path),
                "canonical_object_key": str(
                    descriptor.canonical_object_key
                    or canonical_path.relative_to(_descriptor_landing_root)
                ),
                "canonical_format": descriptor.canonical_format,
                "canonical_checksum": self._file_checksum(canonical_path),
                "canonical_row_count": int(
                    manifest_artifacts.get("canonical_row_count") or row_count
                ),
                "raw_storage_path": str(raw_storage_path),
                "raw_object_key": str(descriptor.object_key),
                "schema_version": descriptor.schema_version,
            }

        manifest_metadata: dict[str, Any] = {}
        if manifest_path.exists():
            manifest_metadata = {
                "manifest_storage_path": str(manifest_path),
                "manifest_object_key": str(
                    descriptor.manifest_object_key
                    or manifest_path.relative_to(_descriptor_landing_root)
                ),
                "manifest_checksum": self._file_checksum(manifest_path),
            }

        file_record = self._register_source_file(
            descriptor=descriptor,
            storage_path=raw_storage_path,
            checksum=raw_checksum,
            row_count=row_count,
            metadata={
                "landing_table": descriptor.landing_table,
                "fieldnames": self._connector_for_source(source_name).csv_fieldnames(source_name),
                "file_name": descriptor.file_name,
                **artifact_metadata,
                **manifest_metadata,
                **extra_metadata,
            },
        )

        rebuilt_rows: list[dict[str, Any]] | None = None
        if not canonical_path.exists():
            rebuilt_rows = self._rows_from_landed_file(source_name, file_record)
            artifact_metadata = self._write_canonical_parquet(
                descriptor,
                rebuilt_rows,
                self._capture_csv_rows(source_name, rebuilt_rows),
                raw_storage_path,
            )

        if not manifest_path.exists() or rebuilt_rows is not None or metadata:
            if rebuilt_rows is None:
                rebuilt_rows = self._rows_from_landed_file(source_name, file_record)
            manifest_metadata = self._write_source_manifest(
                descriptor,
                row_count=row_count,
                raw_storage_path=raw_storage_path,
                raw_checksum=raw_checksum,
                raw_file_size_bytes=raw_storage_path.stat().st_size,
                artifact_metadata=artifact_metadata,
                extra_metadata=extra_metadata,
            )

        return self._register_source_file(
            descriptor=descriptor,
            storage_path=raw_storage_path,
            checksum=raw_checksum,
            row_count=row_count,
            metadata={
                "landing_table": descriptor.landing_table,
                "fieldnames": self._connector_for_source(source_name).csv_fieldnames(source_name),
                "file_name": descriptor.file_name,
                **artifact_metadata,
                **manifest_metadata,
                **extra_metadata,
            },
        )

    def _capture_rows_for_source(
        self, source_name: str, business_date: date
    ) -> list[dict[str, Any]]:
        return self._connector_for_source(source_name).fetch_rows(source_name, business_date)

    def _capture_csv_rows(
        self, source_name: str, rows: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        connector = self._connector_for_source(source_name)
        return [connector.project_csv_row(source_name, row) for row in rows]

    def _capture_derived_source(self, source_name: str, business_date: date) -> dict[str, Any]:
        existing = self._register_landed_source_file(source_name, business_date)
        if existing is not None:
            return existing
        connector = self._connector_for_source(source_name)
        parent_source_name = connector.derived_source_parent(source_name)
        parent_source_file = self.latest_source_file(parent_source_name, business_date)
        parent_rows = self._rows_from_source_file(parent_source_name, parent_source_file)
        derived_rows = connector.fetch_derived_rows(source_name, business_date, parent_rows)
        return self.capture_source_file(
            source_name,
            business_date,
            rows=derived_rows,
            metadata={
                "derived_from_source_name": parent_source_name,
                "derived_from_source_file_id": str(parent_source_file["source_file_id"]),
                "derived_from_storage_path": str(parent_source_file["storage_path"]),
            },
        )

    def load_source(self, source_name: str, run_id: UUID, business_date: date) -> int:
        from dagflow_dagster.workflow_config import resolve_pipeline_code as _rpc

        source_file = self.latest_source_file(source_name, business_date)
        rows = self._rows_from_source_file(source_name, source_file)
        connector = self._connector_for_source(source_name)
        pc = _rpc(str(source_file.get("pipeline_code", "")))
        return connector.load_source(
            source_name, run_id, business_date, rows, self._workflow_url_for(pc)
        )

    def capture_source_file(
        self,
        source_name: str,
        business_date: date,
        *,
        rows: list[dict[str, Any]] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        connector = self._connector_for_source(source_name)
        if rows is None and connector.is_derived_source(source_name):
            return self._capture_derived_source(source_name, business_date)

        descriptor = self._source_descriptor(source_name, business_date)
        landed_record = self._register_landed_source_file(
            source_name,
            business_date,
            metadata=metadata,
        )
        if landed_record is not None:
            return landed_record

        existing = self._existing_source_file(
            descriptor.pipeline_code,
            descriptor.source_name,
            descriptor.business_date,
        )
        if existing is not None and self._resolve_storage_path(existing).exists():
            return existing

        captured_rows = (
            rows if rows is not None else self._capture_rows_for_source(source_name, business_date)
        )
        capture_rows = self._capture_csv_rows(source_name, captured_rows)
        fieldnames = connector.csv_fieldnames(source_name)
        landing_path = (
            self._landing_root_path(
                self._resolve_workflow_code(getattr(descriptor, "pipeline_code", ""))
            )
            / descriptor.object_key
        )
        landing_path.parent.mkdir(parents=True, exist_ok=True)
        with landing_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            for row in capture_rows:
                writer.writerow(
                    {
                        fieldname: self._normalize_csv_value(row.get(fieldname))
                        for fieldname in fieldnames
                    }
                )
        checksum = self._file_checksum(landing_path)
        artifact_metadata = self._write_canonical_parquet(
            descriptor,
            captured_rows,
            capture_rows,
            landing_path,
        )
        manifest_metadata = self._write_source_manifest(
            descriptor,
            row_count=len(capture_rows),
            raw_storage_path=landing_path,
            raw_checksum=checksum,
            raw_file_size_bytes=landing_path.stat().st_size,
            artifact_metadata=artifact_metadata,
            extra_metadata=metadata,
        )
        return self._register_source_file(
            descriptor=descriptor,
            storage_path=landing_path,
            checksum=checksum,
            row_count=len(capture_rows),
            metadata={
                "landing_table": descriptor.landing_table,
                "fieldnames": fieldnames,
                "file_name": descriptor.file_name,
                **artifact_metadata,
                **manifest_metadata,
                **(metadata or {}),
            },
        )

    def capture_security_master_facts_from_landed_tickers(
        self, business_date: date
    ) -> dict[str, Any]:
        return self._capture_derived_source("sec_company_facts", business_date)

    def capture_shareholder_filers_from_landed_holdings(
        self, business_date: date
    ) -> dict[str, Any]:
        return self._capture_derived_source("holdings_13f_filers", business_date)

    def _rows_from_canonical_file(self, file_record: dict[str, Any]) -> list[dict[str, Any]] | None:
        metadata = file_record.get("metadata") or {}
        canonical_storage_path = metadata.get("canonical_storage_path")
        if canonical_storage_path is None:
            return None

        canonical_path = Path(str(canonical_storage_path))
        if not canonical_path.exists():
            canonical_object_key = metadata.get("canonical_object_key")
            if canonical_object_key is None:
                return None
            pc = self._resolve_workflow_code(str(file_record.get("pipeline_code", "")))
            canonical_path = self._landing_root_path(pc) / str(canonical_object_key)
        if not canonical_path.exists():
            return None

        try:
            import pyarrow.parquet as pq
        except ModuleNotFoundError:
            return None

        table = pq.read_table(canonical_path)
        rows: list[dict[str, Any]] = []
        for row in table.to_pylist():
            rows.append({key: value for key, value in row.items() if not key.startswith("_")})
        return rows

    def _rows_from_source_file(
        self,
        source_name: str,
        file_record: dict[str, Any],
    ) -> list[dict[str, Any]]:
        canonical_rows = self._rows_from_canonical_file(file_record)
        rows = (
            canonical_rows
            if canonical_rows is not None
            else self._rows_from_landed_file(source_name, file_record)
        )
        current_source_file_id = file_record["source_file_id"]
        return [
            {
                **row,
                "source_file_id": current_source_file_id,
            }
            for row in rows
        ]

    def _rows_from_landed_file(
        self,
        source_name: str,
        file_record: dict[str, Any],
    ) -> list[dict[str, Any]]:
        file_path = self._resolve_storage_path(file_record)
        with file_path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            rows = list(reader)

        source_file_id = file_record["source_file_id"]
        source_file_name = file_path.name
        connector = self._connector_for_source(source_name)
        return [
            connector.deserialize_csv_row(source_name, row, source_file_id, source_file_name, index)
            for index, row in enumerate(rows, start=1)
        ]

    def latest_source_file(self, source_name: str, business_date: date) -> dict[str, Any]:
        descriptor = self._source_descriptor(source_name, business_date)
        landed_record = self._register_landed_source_file(source_name, business_date)
        if landed_record is not None:
            return landed_record

        record = self._existing_source_file(
            descriptor.pipeline_code,
            descriptor.source_name,
            descriptor.business_date,
        )
        if record is None:
            raise RuntimeError(
                "No landed source file is registered for "
                f"{source_name} on {business_date.isoformat()}"
            )
        return record

    def list_available_source_dates(self, pipeline_code: str) -> list[dict[str, Any]]:
        descriptors = self.source_descriptors_for_pipeline(pipeline_code, date.today())
        if not descriptors:
            return []

        source_names = [str(descriptor.source_name) for descriptor in descriptors]
        grouped: dict[date, dict[str, Any]] = {}
        for descriptor in descriptors:
            source_root = self._source_root_path(descriptor)
            if not source_root.exists():
                continue
            for business_date_dir in source_root.iterdir():
                if not business_date_dir.is_dir():
                    continue
                try:
                    business_date = date.fromisoformat(business_date_dir.name)
                except ValueError:
                    continue

                raw_path = business_date_dir / descriptor.file_name
                canonical_path = (
                    business_date_dir / descriptor.canonical_file_name
                    if descriptor.canonical_file_name
                    else self._canonical_storage_path(
                        self._source_descriptor(descriptor.source_name, business_date)
                    )
                )
                manifest_path = (
                    business_date_dir / descriptor.manifest_file_name
                    if descriptor.manifest_file_name
                    else business_date_dir / "manifest.json"
                )
                if (
                    not raw_path.exists()
                    and not canonical_path.exists()
                    and not manifest_path.exists()
                ):
                    continue

                manifest_payload = self._read_json_file(manifest_path) or {}
                row_count = int(
                    manifest_payload.get("row_count")
                    or (self._row_count_from_csv(raw_path) if raw_path.exists() else 0)
                )
                captured_at = manifest_payload.get("captured_at")
                if not isinstance(captured_at, str):
                    timestamp_source = manifest_path if manifest_path.exists() else raw_path
                    captured_at = datetime.fromtimestamp(
                        timestamp_source.stat().st_mtime
                    ).isoformat(timespec="seconds")

                grouped.setdefault(
                    business_date,
                    {
                        "pipeline_code": pipeline_code,
                        "business_date": business_date.isoformat(),
                        "sources": [],
                    },
                )["sources"].append(
                    {
                        "source_name": descriptor.source_name,
                        "source_file_id": self._synthetic_source_file_id(
                            descriptor.source_name,
                            business_date,
                        ),
                        "row_count": row_count,
                        "captured_at": captured_at,
                        "raw_exists": raw_path.exists(),
                        "canonical_exists": canonical_path.exists(),
                        "manifest_exists": manifest_path.exists(),
                    }
                )

        results: list[dict[str, Any]] = []
        expected = len(descriptors)
        for business_date in sorted(grouped.keys(), reverse=True):
            payload = grouped[business_date]
            available_sources = list(payload["sources"])
            ready_source_names = {
                str(source["source_name"])
                for source in available_sources
                if bool(source.get("raw_exists"))
                or bool(source.get("canonical_exists"))
                or bool(source.get("manifest_exists"))
            }
            results.append(
                {
                    "pipeline_code": pipeline_code,
                    "business_date": payload["business_date"],
                    "available_source_count": len(ready_source_names),
                    "expected_source_count": expected,
                    "is_ready": len(ready_source_names) == expected,
                    "missing_sources": [
                        source_name
                        for source_name in source_names
                        if source_name not in ready_source_names
                    ],
                    "sources": available_sources,
                }
            )
        return results

    def delete_source_files_for_date(
        self, pipeline_code: str, business_date: date
    ) -> dict[str, Any]:
        descriptors = self.source_descriptors_for_pipeline(pipeline_code, business_date)
        deleted_files: list[str] = []
        for descriptor in descriptors:
            source_root = self._source_root_path(descriptor)
            date_dir = source_root / business_date.isoformat()
            if date_dir.exists() and date_dir.is_dir():
                import shutil

                for f in date_dir.iterdir():
                    deleted_files.append(str(f))
                shutil.rmtree(date_dir)

        deleted_rows = 0
        with psycopg.connect(self._workflow_url_for(pipeline_code)) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "delete from observability.pipeline_step_runs "
                    "where pipeline_code = %s and business_date = %s",
                    (pipeline_code, business_date),
                )
                cursor.execute(
                    "delete from observability.pipeline_runs "
                    "where pipeline_code = %s and business_date = %s",
                    (pipeline_code, business_date),
                )
                cursor.execute("SET LOCAL dagflow.allow_audit_delete = 'true'")
                cursor.execute(
                    "delete from audit.change_log where business_date = %s",
                    (business_date,),
                )
                cursor.execute(
                    "delete from audit.review_data_issues where business_date = %s",
                    (business_date,),
                )
                cursor.execute(
                    "delete from audit.workflow_events "
                    "where pipeline_code = %s and business_date = %s"
                    " and action_name not in ('reset_workbench', 'delete_source_files')",
                    (pipeline_code, business_date),
                )
                cursor.execute(
                    "delete from workflow.dataset_review_state "
                    "where pipeline_code = %s and business_date = %s",
                    (pipeline_code, business_date),
                )
            connection.commit()

        with psycopg.connect(self._control_url) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "delete from control.source_file_registry "
                    "where pipeline_code = %s and business_date = %s",
                    (pipeline_code, business_date),
                )
                deleted_rows = cursor.rowcount
            connection.commit()

        cache_cleanup = self.clear_ingestion_caches()

        return {
            "pipeline_code": pipeline_code,
            "business_date": business_date.isoformat(),
            "deleted_files": len(deleted_files),
            "deleted_registry_rows": deleted_rows,
            "cache_cleanup": cache_cleanup,
        }

    def last_pipeline_run_id(self, pipeline_code: str) -> UUID | None:
        with psycopg.connect(self._control_url) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    select last_run_id
                    from control.pipeline_state
                    where pipeline_code = %s
                    """,
                    (pipeline_code,),
                )
                row = cursor.fetchone()
        if row is None or row[0] is None:
            return None
        return row[0]

    def current_pipeline_state(self, pipeline_code: str) -> dict[str, Any] | None:
        query = """
        select pipeline_code, dataset_code, approval_state, last_run_id, last_business_date
        from control.pipeline_state
        where pipeline_code = %s
        """
        with psycopg.connect(self._control_url) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(query, (pipeline_code,))
                row = cursor.fetchone()
        return dict(row) if row is not None else None

    def pipeline_run_status(self, run_id: UUID, pipeline_code: str = "") -> str | None:
        query = """
        select status
        from observability.pipeline_runs
        where run_id = %s
        """
        with psycopg.connect(
            self._workflow_url_for(pipeline_code) if pipeline_code else self._workflow_url
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, (run_id,))
                row = cursor.fetchone()
        if row is None:
            return None
        return row[0]

    def export_ready_runs(self, pipeline_code: str) -> list[dict[str, Any]]:
        with psycopg.connect(self._control_url) as conn:
            with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
                cur.execute(
                    "select storage_prefix, export_contract_code from control.pipeline_registry "
                    "where pipeline_code = %s",
                    (pipeline_code,),
                )
                reg = cur.fetchone()
        if not reg:
            return []

        query = """
        select
            review.pipeline_code,
            review.dataset_code,
            review.run_id,
            review.business_date,
            coalesce(review.review_completed_at, review.updated_at) as validated_at
        from workflow.dataset_review_state as review
        where review.pipeline_code = %s
          and review.review_state = 'approved'
          and not exists (
              select 1
              from observability.pipeline_step_runs as steps
              where steps.run_id = review.run_id
                and steps.step_key = %s
                and steps.status in ('running', 'succeeded')
          )
        order by coalesce(review.review_completed_at, review.updated_at), review.business_date
        """
        with psycopg.connect(self._workflow_url_for(pipeline_code)) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(query, (pipeline_code, export_step_key(pipeline_code)))
                rows = list(cursor.fetchall())
        for row in rows:
            row["storage_prefix"] = reg["storage_prefix"]
            row["export_contract_code"] = reg["export_contract_code"]
        return rows

    def finalize_export(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        actor: str = "dagster",
        notes: str | None = None,
    ) -> dict[str, Any]:
        query = """
        select workflow.finalize_export(%s, %s, %s, %s, %s, %s) as payload
        """
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    query,
                    (
                        pipeline_code,
                        dataset_code,
                        run_id,
                        business_date,
                        actor,
                        notes,
                    ),
                )
                row = cursor.fetchone()
            connection.commit()
        if row is None:
            raise RuntimeError(
                f"workflow.finalize_export returned no payload for {pipeline_code} run {run_id}"
            )
        return row[0]

    def _execution_snapshot(self, run_id: UUID, pipeline_code: str = "") -> dict[str, Any]:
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
        where run_id = %s
        """
        step_query = """
        select
            step_key,
            step_label,
            step_group,
            sort_order,
            status,
            started_at,
            ended_at,
            metadata
        from observability.pipeline_step_runs
        where run_id = %s
        order by sort_order, step_run_id
        """
        with psycopg.connect(
            self._workflow_url_for(pipeline_code) if pipeline_code else self._workflow_url
        ) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(run_query, (run_id,))
                run_row = cursor.fetchone()
                cursor.execute(step_query, (run_id,))
                step_rows = cursor.fetchall()
        return {
            "run": self._json_ready(dict(run_row)) if run_row is not None else None,
            "steps": [self._json_ready(dict(step_row)) for step_row in step_rows],
        }

    def record_export_bundle_registry(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        artifact_payload: dict[str, Any],
        row_counts: dict[str, int] | None = None,
    ) -> dict[str, Any]:
        """Record where the export of a run was written.

        artifact_payload names the files of the bundle by path. The reviewed
        file, the audit file and the manifest have a column each. A baseline
        file and the directory of the bundle are recorded when they are given.
        Every path given is kept in the metadata, under "artifacts".
        """
        execution_snapshot = self._execution_snapshot(run_id, pipeline_code)
        artifacts = {
            key: str(value) for key, value in artifact_payload.items() if value is not None
        }
        baseline_file_path = artifacts.get("baseline_file_path")
        reviewed_file_path = artifacts["reviewed_file_path"]
        audit_file_path = artifacts["audit_file_path"]
        manifest_file_path = artifacts["manifest_file_path"]
        bundle_dir = artifacts.get("bundle_dir")
        metadata = self._json_ready(
            {
                "artifacts": artifacts,
                "row_counts": dict(row_counts or {}),
                "observability_run": execution_snapshot["run"],
                "steps": execution_snapshot["steps"],
            }
        )
        query = """
        insert into control.export_bundle_registry (
            pipeline_code,
            dataset_code,
            run_id,
            business_date,
            bundle_dir,
            baseline_file_path,
            reviewed_file_path,
            audit_file_path,
            manifest_file_path,
            metadata
        )
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        on conflict (run_id) do update
        set pipeline_code = excluded.pipeline_code,
            dataset_code = excluded.dataset_code,
            business_date = excluded.business_date,
            bundle_dir = excluded.bundle_dir,
            baseline_file_path = excluded.baseline_file_path,
            reviewed_file_path = excluded.reviewed_file_path,
            audit_file_path = excluded.audit_file_path,
            manifest_file_path = excluded.manifest_file_path,
            metadata = excluded.metadata,
            exported_at = timezone('utc', now())
        returning
            pipeline_code,
            dataset_code,
            run_id,
            business_date,
            bundle_dir,
            baseline_file_path,
            reviewed_file_path,
            audit_file_path,
            manifest_file_path,
            exported_at
        """
        with psycopg.connect(self._control_url, autocommit=False) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(
                    query,
                    (
                        pipeline_code,
                        dataset_code,
                        run_id,
                        business_date,
                        bundle_dir,
                        baseline_file_path,
                        reviewed_file_path,
                        audit_file_path,
                        manifest_file_path,
                        Jsonb(metadata),
                    ),
                )
                row = cursor.fetchone()
            connection.commit()
        return dict(row) if row is not None else {}

    def record_unified_export_bundle(
        self,
        pipeline_code: str,
        run_id: UUID,
        business_date: date,
        bundle: dict[str, Any],
        universe_code: str = "default",
    ) -> dict[str, Any]:
        """Record the Parquet bundle of a run, in the registry and in the warehouse.

        bundle is what write_unified_export_bundle returned. The registry of the
        control database is cleared by a workbench reset, like the rest of the
        workspace. The warehouse keeps one row for each export.
        """
        paths = {
            key.removesuffix("_path"): str(value)
            for key, value in bundle.items()
            if key.endswith("_path")
        }
        row_counts = {
            key.removesuffix("_rows"): int(value)
            for key, value in bundle.items()
            if key.endswith("_rows")
        }
        registry_row = self.record_export_bundle_registry(
            pipeline_code=pipeline_code,
            # One bundle holds every dataset of the pipeline.
            dataset_code=pipeline_code,
            run_id=run_id,
            business_date=business_date,
            artifact_payload={
                **{f"{name}_file_path": path for name, path in paths.items()},
                "bundle_dir": bundle["bundle_dir"],
                "reviewed_file_path": paths["holdings_enriched"],
                "audit_file_path": paths["workflow_events"],
            },
            row_counts=row_counts,
        )
        wh = self._warehouse_client
        if wh is not None:
            wh.record_export_bundle(
                pipeline_code,
                universe_code,
                run_id,
                business_date,
                bundle_path=str(bundle["bundle_dir"]),
                row_counts=row_counts,
            )
        return registry_row

    def record_asset_metric(
        self,
        run_id: UUID,
        pipeline_code: str,
        dataset_code: str,
        asset_group: str,
        asset_name: str,
        metric_name: str,
        metric_value: float | None = None,
        row_count: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        query = """
        INSERT INTO observability.pipeline_asset_metrics
            (run_id, pipeline_code, dataset_code, asset_group, asset_name,
             metric_name, metric_value, row_count, metadata)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (run_id, asset_group, asset_name, metric_name) DO UPDATE SET
            metric_value = excluded.metric_value,
            row_count    = excluded.row_count,
            measured_at  = timezone('utc', now()),
            metadata     = excluded.metadata
        """
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    query,
                    (
                        run_id,
                        pipeline_code,
                        dataset_code,
                        asset_group,
                        asset_name,
                        metric_name,
                        metric_value,
                        row_count,
                        Jsonb(metadata or {}),
                    ),
                )
            conn.commit()

    def count_dbt_output_rows(self, stage: str, pipeline_code: str = "") -> dict[str, int]:
        schema = "marts" if stage == "dbt_build" else "export"
        query = """
        SELECT tablename
        FROM pg_tables
        WHERE schemaname = %s
        """
        counts: dict[str, int] = {}
        with psycopg.connect(
            self._workflow_url_for(pipeline_code) if pipeline_code else self._workflow_url
        ) as conn:
            with conn.cursor() as cur:
                cur.execute(query, (schema,))
                tables = [r[0] for r in cur.fetchall()]
                for tbl in tables:
                    cur.execute(
                        SQL("SELECT count(*) FROM {}.{}").format(
                            Identifier(schema), Identifier(tbl)
                        )
                    )
                    count_row = cur.fetchone()
                    counts[tbl] = count_row[0] if count_row is not None else 0
        return counts

    def _export_query_details(self, dataset_code: str) -> tuple[str, str, list[str], list[str]]:
        pc = resolve_pipeline_code(dataset_code)
        connector = self._connector_for_pipeline(pc)
        if connector is not None:
            details = connector.export_query_details(dataset_code)
            if details is not None:
                return details
        raise KeyError(f"No export_query_details for dataset: {dataset_code}")

    def _query_dict_rows(
        self,
        query: str,
        params: tuple[Any, ...],
    ) -> list[dict[str, Any]]:
        with psycopg.connect(self._workflow_url) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(query, params)
                return [dict(row) for row in cursor.fetchall()]

    def _write_csv_rows(
        self,
        file_path: Path,
        *,
        fieldnames: list[str],
        rows: list[dict[str, Any]],
    ) -> dict[str, Any]:
        with file_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            for row in rows:
                writer.writerow(
                    {
                        fieldname: self._normalize_csv_value(row.get(fieldname))
                        for fieldname in fieldnames
                    }
                )
        return {
            "path": str(file_path),
            "checksum": self._file_checksum(file_path),
            "row_count": len(rows),
        }

    def _write_audit_parquet(self, file_path: Path, rows: list[dict[str, Any]]) -> dict[str, Any]:
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ModuleNotFoundError as error:
            raise RuntimeError(
                "pyarrow is required to write audit parquet export artifacts."
            ) from error

        normalized_rows = [
            {key: self._json_ready_value(value) for key, value in row.items()} for row in rows
        ]
        table = pa.Table.from_pylist(normalized_rows)
        pq.write_table(table, file_path)
        return {
            "path": str(file_path),
            "checksum": self._file_checksum(file_path),
            "row_count": len(rows),
        }

    def _write_bundle_manifest(self, file_path: Path, payload: dict[str, Any]) -> dict[str, Any]:
        file_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
        return {"path": str(file_path), "checksum": self._file_checksum(file_path)}

    def _collect_asset_provenance(self, run_id: UUID, pipeline_code: str) -> list[dict[str, Any]]:
        from dagflow_dagster.workflow_config import asset_catalog_for_pipeline

        catalog = asset_catalog_for_pipeline(pipeline_code)
        _ASSET_CATALOG: list[tuple[str, str, str, list[str], list[str]]] = [
            (e["asset_key"], e["label"], e["group"], e.get("checks", []), e.get("upstream", []))
            for e in catalog
        ]

        try:
            from dagster import AssetCheckKey, AssetKey, DagsterInstance
            from dagster._core.storage.asset_check_execution_record import (
                AssetCheckExecutionRecordStatus,
            )

            asset_keys = [AssetKey.from_user_string(t[0]) for t in _ASSET_CATALOG]
            all_check_keys: list[AssetCheckKey] = []
            for ak_str, _, _, catalog_checks, _ in _ASSET_CATALOG:
                ak = AssetKey.from_user_string(ak_str)
                for cn in catalog_checks:
                    all_check_keys.append(AssetCheckKey(asset_key=ak, name=cn))

            with DagsterInstance.get() as instance:
                mat_events = instance.get_latest_materialization_events(asset_keys)
                check_records: Mapping[AssetCheckKey, Any] = {}
                if all_check_keys:
                    check_records = (
                        instance.event_log_storage.get_latest_asset_check_execution_by_key(
                            all_check_keys
                        )
                    )

            def _coerce(mapping: Any) -> dict[str, Any]:
                if not mapping:
                    return {}
                return {
                    k: (v.value if hasattr(v, "value") else str(v))
                    for k, v in mapping.items()
                    if v is not None
                }

            provenance: list[dict[str, Any]] = []
            for (ak_str, label, group, check_names, upstream), ak in zip(
                _ASSET_CATALOG, asset_keys, strict=True
            ):
                entry = mat_events.get(ak)
                mat_at = None
                d_run_id = None
                metadata: dict[str, Any] = {}

                if entry is not None:
                    mat_at = datetime.fromtimestamp(entry.timestamp, tz=UTC).isoformat(
                        timespec="seconds"
                    )
                    d_run_id = entry.run_id
                    if entry.dagster_event:
                        mat_data = entry.dagster_event.step_materialization_data
                        if mat_data and mat_data.materialization:
                            metadata = _coerce(mat_data.materialization.metadata)

                checks: list[dict[str, Any]] = []
                for cn in check_names:
                    ck = AssetCheckKey(asset_key=ak, name=cn)
                    record = check_records.get(ck)
                    passed = None
                    check_meta: dict[str, Any] = {}
                    if record is not None:
                        if record.status == AssetCheckExecutionRecordStatus.SUCCEEDED:
                            passed = True
                        elif record.status == AssetCheckExecutionRecordStatus.FAILED:
                            passed = False
                        if (
                            record.evaluation
                            and hasattr(record.evaluation, "metadata")
                            and record.evaluation.metadata
                        ):
                            check_meta = _coerce(record.evaluation.metadata)
                    checks.append({"check_name": cn, "passed": passed, "metadata": check_meta})

                provenance.append(
                    {
                        "asset_key": ak_str,
                        "asset_label": label,
                        "group_name": group,
                        "materialized_at": mat_at,
                        "dagster_run_id": d_run_id,
                        "metadata": metadata,
                        "upstream_asset_keys": upstream,
                        "checks": checks,
                    }
                )

            return provenance
        except Exception:
            logging.getLogger("dagflow.provenance").warning(
                "Failed to collect asset provenance for run %s",
                run_id,
                exc_info=True,
            )
            return []

    def restore_pipeline_state_from_history(
        self,
        pipeline_code: str,
        actor: str = "system",
    ) -> dict[str, Any]:
        query = "select workflow.restore_pipeline_state_from_history(%s, %s) as payload"
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, (pipeline_code, actor))
                row = cursor.fetchone()
            connection.commit()
        return row[0] if row is not None else {}

    def clear_pipeline_state(
        self,
        pipeline_code: str,
        actor: str = "system",
    ) -> dict[str, Any]:
        query = """
        update control.pipeline_state
        set approval_state = 'pending_review',
            last_run_id = null,
            last_business_date = null,
            paused_at = null,
            pause_reason = null,
            last_transition_by = %s,
            updated_at = timezone('utc', now())
        where pipeline_code = %s
        returning pipeline_code, dataset_code, approval_state, last_run_id, last_business_date
        """
        with psycopg.connect(self._control_url, autocommit=False) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(query, (actor, pipeline_code))
                row = cursor.fetchone()
            connection.commit()
        return dict(row) if row is not None else {}

    @staticmethod
    def _workspace_relations_for_pipeline(pipeline_code: str) -> list[str]:
        return _config_workspace_relations(pipeline_code)

    def clear_source_file_registry(
        self,
        pipeline_code: str,
        business_date: date | None = None,
    ) -> dict[str, Any]:
        if business_date is None:
            query = """
            delete from control.source_file_registry
            where pipeline_code = %s
            """
            params: tuple[object, ...] = (pipeline_code,)
        else:
            query = """
            delete from control.source_file_registry
            where pipeline_code = %s
              and business_date = %s
            """
            params = (pipeline_code, business_date)
        with psycopg.connect(self._control_url, autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, params)
                deleted_count = cursor.rowcount
            connection.commit()
        return {
            "pipeline_code": pipeline_code,
            "business_date": business_date.isoformat() if business_date is not None else None,
            "deleted_source_file_count": deleted_count,
        }

    def purge_run_residual_history(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
    ) -> dict[str, Any]:
        query = """
        delete from audit.workflow_events
        where pipeline_code = %s
          and dataset_code = %s
          and run_id = %s
        """
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, (pipeline_code, dataset_code, run_id))
                deleted_count = cursor.rowcount
            connection.commit()
        return {
            "pipeline_code": pipeline_code,
            "dataset_code": dataset_code,
            "run_id": str(run_id),
            "deleted_workflow_event_count": deleted_count,
        }

    def wipe_pipeline_workspace_for_load(
        self,
        pipeline_code: str,
        dataset_code: str,
        actor: str = "runner",
        notes: str | None = None,
    ) -> dict[str, Any]:
        deleted_relations: dict[str, int] = {}
        deleted_metadata: dict[str, int] = {}
        metadata_statements: list[tuple[str, str, tuple[object, ...]]] = [
            (
                "workflow.dataset_review_state",
                """
                delete from workflow.dataset_review_state
                where pipeline_code = %s
                  and dataset_code = %s
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "audit.review_data_issues",
                """
                delete from audit.review_data_issues
                where pipeline_code = %s
                  and dataset_code = %s
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "audit.change_log",
                """
                delete from audit.change_log
                where pipeline_code = %s
                  and dataset_code = %s
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "audit.workflow_events",
                """
                delete from audit.workflow_events
                where (pipeline_code = %s or pipeline_code = '' or pipeline_code is null)
                  and is_wipe_protected = false
                """,
                (pipeline_code,),
            ),
            (
                "lineage.row_lineage_edges",
                """
                delete from lineage.row_lineage_edges
                where pipeline_code = %s
                  and dataset_code = %s
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "lineage.entity_lineage_summary",
                """
                delete from lineage.entity_lineage_summary
                where pipeline_code = %s
                  and dataset_code = %s
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "lineage.export_file_lineage",
                """
                delete from lineage.export_file_lineage
                where pipeline_code = %s
                  and dataset_code = %s
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "observability.data_quality_results",
                """
                delete from observability.data_quality_results
                where (
                        pipeline_code = %s
                    and dataset_code = %s
                )
                   or (
                        run_id is null
                    and coalesce(nullif(trim(pipeline_code), ''), '') = ''
                    and coalesce(nullif(trim(dataset_code), ''), '') = ''
                )
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "observability.pipeline_failures",
                """
                delete from observability.pipeline_failures
                where pipeline_code = %s
                  and dataset_code = %s
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "observability.pipeline_runs",
                """
                delete from observability.pipeline_runs
                where pipeline_code = %s
                  and dataset_code = %s
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "control.export_bundle_registry",
                """
                delete from control.export_bundle_registry
                where pipeline_code = %s
                  and dataset_code = %s
                """,
                (pipeline_code, dataset_code),
            ),
            (
                "control.source_file_registry",
                """
                delete from control.source_file_registry
                where pipeline_code = %s
                """,
                (pipeline_code,),
            ),
        ]
        control_stmts = [(n, q, p) for n, q, p in metadata_statements if n.startswith("control.")]
        workflow_stmts = [
            (n, q, p) for n, q, p in metadata_statements if not n.startswith("control.")
        ]

        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                for ds in datasets_for_pipeline(pipeline_code):
                    rt = ds["review_table"]
                    schema_name, table_name = rt.split(".", 1)
                    cursor.execute(
                        "select 1 from information_schema.columns "
                        "where table_schema = %s and table_name = %s "
                        "and column_name = 'security_review_row_id'",
                        (schema_name, table_name),
                    )
                    if cursor.fetchone() is not None:
                        cursor.execute(
                            f"update {rt} set security_review_row_id = null, "
                            f"updated_at = timezone('utc', now()) "
                            f"where security_review_row_id is not null"
                        )
                        if cursor.rowcount > 0:
                            deleted_metadata[f"{rt}.security_review_row_id_reset"] = cursor.rowcount

                for relation_name in self._workspace_relations_for_pipeline(pipeline_code):
                    cursor.execute("select to_regclass(%s)", (relation_name,))
                    row = cursor.fetchone()
                    if row is None or row[0] is None:
                        continue
                    cursor.execute(f"delete from {relation_name}")
                    deleted_relations[relation_name] = cursor.rowcount

                cursor.execute("SET LOCAL dagflow.allow_audit_delete = 'true'")
                for relation_name, query, params in workflow_stmts:
                    cursor.execute(query, params)
                    deleted_metadata[relation_name] = cursor.rowcount
            connection.commit()

        with psycopg.connect(self._control_url, autocommit=False) as connection:
            with connection.cursor() as cursor:
                for relation_name, query, params in control_stmts:
                    cursor.execute(query, params)
                    deleted_metadata[relation_name] = cursor.rowcount
            connection.commit()

        cleared_state = self.clear_pipeline_state(pipeline_code, actor)
        vacuum_payload = self.vacuum_pipeline_workspace(pipeline_code)
        return {
            "pipeline_code": pipeline_code,
            "dataset_code": dataset_code,
            "actor": actor,
            "notes": notes,
            "deleted_relations": deleted_relations,
            "deleted_metadata": deleted_metadata,
            "cleared_state": cleared_state,
            "maintenance": vacuum_payload,
        }

    @staticmethod
    def _vacuum_relations_for_pipeline(pipeline_code: str) -> list[str]:
        shared_relations = [
            "control.source_file_registry",
            "control.export_bundle_registry",
            "workflow.dataset_review_state",
            "audit.change_log",
            "audit.review_data_issues",
            "audit.workflow_events",
            "observability.pipeline_runs",
            "observability.pipeline_step_runs",
            "observability.pipeline_asset_metrics",
            "observability.data_quality_results",
            "observability.pipeline_failures",
            "observability.pipeline_failure_rows",
            "lineage.row_lineage_edges",
            "lineage.entity_lineage_summary",
            "lineage.export_file_lineage",
        ]
        return shared_relations + ControlPlaneResource._workspace_relations_for_pipeline(
            pipeline_code
        )

    def vacuum_pipeline_workspace(self, pipeline_code: str) -> dict[str, Any]:
        vacuumed_relations: list[str] = []
        skipped_relations: list[str] = []
        all_relations = self._vacuum_relations_for_pipeline(pipeline_code)
        control_rels = [r for r in all_relations if r.startswith("control.")]
        workflow_rels = [r for r in all_relations if not r.startswith("control.")]

        for url, rels in (
            (self._control_url, control_rels),
            (self._workflow_url_for(pipeline_code), workflow_rels),
        ):
            if not rels:
                continue
            with psycopg.connect(url, autocommit=True) as connection:
                with connection.cursor() as cursor:
                    cursor.execute("SET lock_timeout = '5s'")
                    for relation_name in rels:
                        cursor.execute("select to_regclass(%s)", (relation_name,))
                        row = cursor.fetchone()
                        if row is None or row[0] is None:
                            continue
                        try:
                            cursor.execute(f"vacuum analyze {relation_name}")
                            vacuumed_relations.append(relation_name)
                        except Exception:
                            skipped_relations.append(relation_name)
        return {
            "pipeline_code": pipeline_code,
            "vacuumed_relations": vacuumed_relations,
            "skipped_relations": skipped_relations,
        }

    def cleanup_operational_run(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        actor: str = "dagster",
        notes: str | None = None,
    ) -> dict[str, Any]:
        cleanup_payload = self.reset_pipeline_run_data(
            pipeline_code=pipeline_code,
            dataset_code=dataset_code,
            run_id=run_id,
            business_date=business_date,
            actor=actor,
            notes=notes,
        )
        residual_cleanup = self.purge_run_residual_history(pipeline_code, dataset_code, run_id)
        source_cleanup = self.clear_source_file_registry(pipeline_code, business_date)
        cleared_state = self.clear_pipeline_state(pipeline_code, actor)

        # Full DB cleanup: audit, issues, review state, pipeline runs/steps
        all_codes = [pipeline_code] + dataset_codes_for_pipeline(pipeline_code)
        placeholders = ",".join(["%s"] * len(all_codes))
        with psycopg.connect(self._workflow_url_for(pipeline_code)) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    f"delete from audit.change_log where pipeline_code in ({placeholders})",
                    all_codes,
                )
                cursor.execute(
                    f"delete from audit.review_data_issues where pipeline_code in ({placeholders})",
                    all_codes,
                )
                cursor.execute(
                    "delete from workflow.dataset_review_state "
                    f"where pipeline_code in ({placeholders})",
                    all_codes,
                )
                cursor.execute(
                    "delete from observability.pipeline_step_runs "
                    f"where pipeline_code in ({placeholders})",
                    all_codes,
                )
                cursor.execute(
                    "delete from observability.pipeline_runs "
                    f"where pipeline_code in ({placeholders})",
                    all_codes,
                )
            connection.commit()

        vacuum_payload = self.vacuum_pipeline_workspace(pipeline_code)
        cache_cleanup = self.clear_ingestion_caches()
        return {
            "cleanup": cleanup_payload,
            "residual_cleanup": residual_cleanup,
            "source_cleanup": source_cleanup,
            "cleared_state": cleared_state,
            "maintenance": vacuum_payload,
            "cache_cleanup": cache_cleanup,
        }

    def clear_ingestion_caches(self) -> dict[str, Any]:
        import shutil

        # Find workspace root: walk up from landing_root_dir until we find config.json
        workspace_root = Path(self.landing_root_dir).resolve()
        for parent in [workspace_root] + list(workspace_root.parents):
            if (parent / "config.json").exists():
                workspace_root = parent
                break

        deleted = []

        # dbt target (compiled SQL, run results — one subdir per run)
        dbt_target = workspace_root / "dbt" / "target"
        if dbt_target.exists():
            dbt_count = sum(1 for f in dbt_target.iterdir() if f.is_dir())
            shutil.rmtree(dbt_target, ignore_errors=True)
            deleted.append(f"dbt/target ({dbt_count} runs)")

        # Export bundles are preserved across resets — each export overwrites its own date dir

        # Dagster run history (one SQLite DB per run)
        dagster_home = Path("/opt/dagster/dagster_home")
        for cleanup_dir in ("history/runs", "compute_logs"):
            target = dagster_home / cleanup_dir
            if target.exists():
                count = sum(1 for _ in target.iterdir())
                shutil.rmtree(target, ignore_errors=True)
                target.mkdir(parents=True, exist_ok=True)
                deleted.append(f"dagster/{cleanup_dir} ({count} files)")

        return {"deleted": deleted}

    def relink_current_holdings_security_reviews(
        self,
        business_date: date,
        *,
        child_dataset_code: str = "shareholder_holdings",
    ) -> dict[str, Any]:
        from dagflow_dagster.workflow_config import (
            get_dataset,
            resolve_pipeline_code,
            review_table_for_dataset,
        )

        parent_dataset = requires_approval_of(child_dataset_code)
        if parent_dataset is None:
            return {"business_date": business_date.isoformat(), "updated_link_count": 0}
        child_table = review_table_for_dataset(child_dataset_code)
        parent_table = review_table_for_dataset(parent_dataset)
        child_ds = get_dataset(child_dataset_code)
        parent_ds = get_dataset(parent_dataset)
        parent_fk = child_ds.get("parent_fk_column", "security_review_row_id")
        parent_display = parent_ds.get("display_column", "ticker")
        child_display = child_ds.get("display_column", "security_identifier")
        child_pipeline = resolve_pipeline_code(child_dataset_code)
        parent_pipeline = resolve_pipeline_code(parent_dataset)

        with psycopg.connect(self._control_url) as conn:
            with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
                cur.execute(
                    "select pipeline_code, last_run_id from control.pipeline_state "
                    "where pipeline_code in (%s, %s)",
                    (child_pipeline, parent_pipeline),
                )
                state_rows = {r["pipeline_code"]: r["last_run_id"] for r in cur.fetchall()}
        child_run_id = state_rows.get(child_pipeline)
        parent_run_id = state_rows.get(parent_pipeline)
        if not child_run_id or not parent_run_id:
            return {"business_date": business_date.isoformat(), "updated_link_count": 0}

        query = f"""
        update {child_table} as holdings
        set {parent_fk} = security.review_row_id,
            updated_at = timezone('utc', now())
        from {parent_table} as security
        where security.run_id = %s
          and security.business_date = %s
          and holdings.run_id = %s
          and holdings.business_date = %s
          and security.{parent_display} = holdings.{child_display}
          and holdings.{parent_fk} is distinct from security.review_row_id
        """
        with psycopg.connect(
            self._workflow_url_for(child_pipeline), autocommit=False
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, (parent_run_id, business_date, child_run_id, business_date))
                updated_count = cursor.rowcount
            connection.commit()
        return {
            "business_date": business_date.isoformat(),
            "updated_link_count": updated_count,
        }

    def prepare_pipeline_run(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        universe_code: str = "default",
        orchestrator_run_id: str | None = None,
        *,
        status: str = "queued",
        metadata: dict[str, Any] | None = None,
    ) -> None:
        query = """
        insert into observability.pipeline_runs (
            run_id,
            pipeline_code,
            dataset_code,
            business_date,
            universe_code,
            status,
            triggered_by,
            started_at,
            orchestrator_run_id,
            metadata
        )
        values (%s, %s, %s, %s, %s, %s, 'dagster', %s, %s, %s)
        on conflict (run_id) do update
        set pipeline_code = excluded.pipeline_code,
            dataset_code = excluded.dataset_code,
            business_date = excluded.business_date,
            universe_code = excluded.universe_code,
            status = excluded.status,
            started_at = excluded.started_at,
            ended_at = null,
            orchestrator_run_id = excluded.orchestrator_run_id,
            metadata = excluded.metadata
        """
        step_query = """
        insert into observability.pipeline_step_runs (
            run_id,
            pipeline_code,
            dataset_code,
            business_date,
            step_key,
            step_label,
            step_group,
            sort_order,
            status
        )
        values (%s, %s, %s, %s, %s, %s, %s, %s, 'pending')
        on conflict (run_id, step_key) do update
        set step_label = excluded.step_label,
            step_group = excluded.step_group,
            sort_order = excluded.sort_order,
            status = 'pending',
            started_at = null,
            ended_at = null,
            metadata = '{}'::jsonb
        """
        from dagflow_dagster.workflow_config import pipeline_run_metadata

        merged_metadata = {
            **pipeline_run_metadata(pipeline_code),
            "orchestrator": "dagster",
        }
        if orchestrator_run_id:
            merged_metadata["orchestrator_run_id"] = orchestrator_run_id
        if metadata:
            merged_metadata.update(metadata)
        started_at = datetime.now(UTC)
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    query,
                    (
                        run_id,
                        pipeline_code,
                        dataset_code,
                        business_date,
                        universe_code,
                        status,
                        started_at,
                        orchestrator_run_id,
                        Jsonb(merged_metadata),
                    ),
                )
                for step in pipeline_step_definitions(pipeline_code):
                    if not step.seed_on_prepare:
                        continue
                    cursor.execute(
                        step_query,
                        (
                            run_id,
                            pipeline_code,
                            dataset_code,
                            business_date,
                            step.step_key,
                            step.label,
                            step.group,
                            step.sort_order,
                        ),
                    )
            connection.commit()

        with psycopg.connect(self._control_url) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    insert into control.pipeline_state (
                        pipeline_code, universe_code, dataset_code,
                        last_run_id, last_business_date, last_transition_by
                    )
                    values (%s, %s, %s, %s, %s, 'dagster')
                    on conflict (pipeline_code, universe_code) do update
                    set last_run_id = excluded.last_run_id,
                        last_business_date = excluded.last_business_date,
                        last_transition_by = excluded.last_transition_by
                    """,
                    (pipeline_code, universe_code, dataset_code, run_id, business_date),
                )
            connection.commit()

    def ensure_pipeline_run(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        orchestrator_run_id: str,
    ) -> None:
        query = """
        insert into observability.pipeline_runs (
            run_id,
            pipeline_code,
            dataset_code,
            business_date,
            status,
            triggered_by,
            started_at,
            orchestrator_run_id,
            metadata
        )
        values (%s, %s, %s, %s, 'running', 'dagster', %s, %s, %s)
        on conflict (run_id) do update
        set pipeline_code = excluded.pipeline_code,
            dataset_code = excluded.dataset_code,
            business_date = excluded.business_date,
            status = 'running',
            started_at = coalesce(observability.pipeline_runs.started_at, excluded.started_at),
            ended_at = null,
            orchestrator_run_id = coalesce(
                excluded.orchestrator_run_id,
                observability.pipeline_runs.orchestrator_run_id
            ),
            metadata = observability.pipeline_runs.metadata || excluded.metadata
        """
        step_query = """
        insert into observability.pipeline_step_runs (
            run_id,
            pipeline_code,
            dataset_code,
            business_date,
            step_key,
            step_label,
            step_group,
            sort_order,
            status
        )
        values (%s, %s, %s, %s, %s, %s, %s, %s, 'pending')
        on conflict (run_id, step_key) do update
        set pipeline_code = excluded.pipeline_code,
            dataset_code = excluded.dataset_code,
            business_date = excluded.business_date,
            step_label = excluded.step_label,
            step_group = excluded.step_group,
            sort_order = excluded.sort_order
        """
        from dagflow_dagster.workflow_config import pipeline_run_metadata

        started_at = datetime.now(UTC)
        metadata = {
            **pipeline_run_metadata(pipeline_code),
            "orchestrator": "dagster",
            "orchestrator_run_id": orchestrator_run_id,
        }
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    query,
                    (
                        run_id,
                        pipeline_code,
                        dataset_code,
                        business_date,
                        started_at,
                        orchestrator_run_id,
                        Jsonb(metadata),
                    ),
                )
                for step in pipeline_step_definitions(pipeline_code):
                    if not step.seed_on_prepare:
                        continue
                    cursor.execute(
                        step_query,
                        (
                            run_id,
                            pipeline_code,
                            dataset_code,
                            business_date,
                            step.step_key,
                            step.label,
                            step.group,
                            step.sort_order,
                        ),
                    )
            connection.commit()

    def _default_pipeline_step(self, pipeline_code: str, step_key: str) -> tuple[str, str, int]:
        definition = pipeline_step_definition(pipeline_code, step_key)
        if definition is not None:
            return definition.label, definition.group, definition.sort_order
        return step_key.replace("_", " "), "dagster", 999

    def _notify_realtime(self, event_payload: dict) -> None:
        import json as _json

        try:
            with psycopg.connect(self._control_url) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT pg_notify('dagflow_realtime', %s)",
                        (_json.dumps({"review_table": "__all__", "inline": event_payload}),),
                    )
                conn.commit()
        except Exception:
            pass

    def start_pipeline_step(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        step_key: str,
        metadata: dict[str, Any] | None = None,
        *,
        mark_run_running: bool = True,
    ) -> None:
        step_label, step_group, sort_order = self._default_pipeline_step(pipeline_code, step_key)
        query = """
        insert into observability.pipeline_step_runs (
            run_id,
            pipeline_code,
            dataset_code,
            business_date,
            step_key,
            step_label,
            step_group,
            sort_order,
            status,
            started_at,
            ended_at,
            metadata
        )
        values (%s, %s, %s, %s, %s, %s, %s, %s, 'running', timezone('utc', now()), null, %s)
        on conflict (run_id, step_key) do update
        set status = 'running',
            started_at = timezone('utc', now()),
            ended_at = null,
            metadata = excluded.metadata
        """
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    query,
                    (
                        run_id,
                        pipeline_code,
                        dataset_code,
                        business_date,
                        step_key,
                        step_label,
                        step_group,
                        sort_order,
                        Jsonb(metadata or {}),
                    ),
                )
                if mark_run_running:
                    cursor.execute(
                        """
                        insert into observability.pipeline_runs
                            (run_id, pipeline_code, dataset_code, business_date, status, started_at)
                        values (%s, %s, %s, %s, 'running', timezone('utc', now()))
                        on conflict (run_id) do update
                        set status = 'running',
                            started_at = coalesce(
                                observability.pipeline_runs.started_at, timezone('utc', now())
                            ),
                            ended_at = null
                        """,
                        (run_id, pipeline_code, dataset_code, business_date),
                    )
            connection.commit()
        self._notify_realtime(
            {
                "type": "pipeline-step-update",
                "pipeline_code": pipeline_code,
                "run_id": str(run_id),
                "step_key": step_key,
                "step_label": step_label,
                "status": "running",
            }
        )

    def complete_pipeline_step(
        self,
        run_id: UUID,
        step_key: str,
        metadata: dict[str, Any] | None = None,
        pipeline_code: str = "",
    ) -> None:
        query = """
        update observability.pipeline_step_runs
        set status = 'succeeded',
            started_at = coalesce(started_at, timezone('utc', now())),
            ended_at = timezone('utc', now()),
            metadata = (metadata - array['failed_stage', 'error_class', 'error_message']) || %s
        where run_id = %s
          and step_key = %s
        returning pipeline_code
        """
        with psycopg.connect(
            self._workflow_url_for(pipeline_code) if pipeline_code else self._workflow_url,
            autocommit=False,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, (Jsonb(metadata or {}), run_id, step_key))
                updated = cursor.fetchone()
            connection.commit()
        # No caller passes the pipeline, and the event then went out with an
        # empty code and a label made from the step key: the UI takes an event
        # without a code as meant for every workflow. The step row knows.
        if not pipeline_code and updated:
            pipeline_code = str(updated[0] or "")
        step_label, _, _ = self._default_pipeline_step(pipeline_code, step_key)
        self._notify_realtime(
            {
                "type": "pipeline-step-update",
                "pipeline_code": pipeline_code,
                "run_id": str(run_id),
                "step_key": step_key,
                "step_label": step_label,
                "status": "succeeded",
            }
        )

    def generate_ai_context(
        self,
        run_id: UUID,
        pipeline_code: str,
        step_key: str,
        step_label: str,
        step_narrative_purpose: str,
        step_narrative_significance: str,
        step_metadata: dict[str, Any],
        business_context_parts: list[str],
        model: str = "claude-sonnet-4-6",
        business_description: str = "",
    ) -> dict[str, Any] | None:
        client = self._anthropic_client
        if client is None:
            return None
        _logger = logging.getLogger("dagflow.ai_context")
        try:
            from dagflow_dagster.ai_context import fetch_prior_contexts, generate_step_context

            prior = fetch_prior_contexts(run_id, self._workflow_url_for(pipeline_code))
            ai_ctx = generate_step_context(
                client,
                step_key=step_key,
                step_label=step_label,
                step_narrative_purpose=step_narrative_purpose,
                step_narrative_significance=step_narrative_significance,
                step_metadata=step_metadata,
                prior_contexts=prior,
                business_context_parts=business_context_parts,
                model=model,
                business_description=business_description,
            )
            self._update_step_ai_context(run_id, step_key, ai_ctx, pipeline_code)
            return ai_ctx
        except Exception:
            _logger.warning(
                "AI context generation failed for step %s in run %s",
                step_key,
                run_id,
                exc_info=True,
            )
            return None

    def _update_step_ai_context(
        self,
        run_id: UUID,
        step_key: str,
        ai_context: dict[str, Any],
        pipeline_code: str = "",
    ) -> None:
        query = """
        update observability.pipeline_step_runs
        set metadata = metadata || jsonb_build_object('ai_context', %s::jsonb)
        where run_id = %s
          and step_key = %s
        """
        with psycopg.connect(
            self._workflow_url_for(pipeline_code) if pipeline_code else self._workflow_url,
            autocommit=False,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, (Jsonb(ai_context), run_id, step_key))
            connection.commit()

    def block_pipeline_run(
        self,
        run_id: UUID,
        status: str,
        metadata: dict[str, Any] | None = None,
        pipeline_code: str = "",
    ) -> None:
        query = """
        update observability.pipeline_runs
        set status = %s,
            ended_at = timezone('utc', now()),
            metadata = metadata || %s
        where run_id = %s
        """
        step_query = """
        update observability.pipeline_step_runs
        set status = 'blocked',
            ended_at = timezone('utc', now()),
            metadata = metadata || %s
        where run_id = %s
          and status in ('pending', 'running')
        """
        with psycopg.connect(
            self._workflow_url_for(pipeline_code) if pipeline_code else self._workflow_url,
            autocommit=False,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, (status, Jsonb(metadata or {}), run_id))
                cursor.execute(step_query, (Jsonb(metadata or {}), run_id))
            connection.commit()

    def load_security_master_tickers(self, run_id: UUID, business_date: date) -> int:
        return self.load_source("sec_company_tickers", run_id, business_date)

    def load_security_master_facts(self, run_id: UUID, business_date: date) -> int:
        return self.load_source("sec_company_facts", run_id, business_date)

    def load_shareholder_filers(self, run_id: UUID, business_date: date) -> int:
        return self.load_source("holdings_13f_filers", run_id, business_date)

    def load_shareholder_holdings(self, run_id: UUID, business_date: date) -> int:
        return self.load_source("holdings_13f", run_id, business_date)

    def reset_pipeline_run_data(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        actor: str = "system",
        notes: str | None = None,
    ) -> dict[str, Any]:
        query = """
        select workflow.reset_pipeline_run_data(%s, %s, %s, %s, %s, %s) as payload
        """
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    query,
                    (pipeline_code, dataset_code, run_id, business_date, actor, notes),
                )
                row = cursor.fetchone()
            connection.commit()
        if row is None:
            return {}
        return row[0]

    def publish_review_snapshot(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        actor: str = "dagster",
        notes: str | None = None,
    ) -> dict[str, Any]:
        query = """
        select workflow.publish_review_snapshot(%s, %s, %s, %s, %s, %s) as payload
        """
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    query,
                    (
                        pipeline_code,
                        dataset_code,
                        run_id,
                        business_date,
                        actor,
                        notes,
                    ),
                )
                row = cursor.fetchone()
            connection.commit()
        review_count = self._review_row_count(dataset_code, run_id, pipeline_code=pipeline_code)
        if review_count == 0:
            raise RuntimeError(
                "workflow.publish_review_snapshot produced no review rows for "
                f"{dataset_code} run {run_id}"
            )
        if row is None:
            raise RuntimeError(
                "workflow.publish_review_snapshot returned no payload for "
                f"{dataset_code} run {run_id}"
            )
        self._record_review_lineage(pipeline_code, dataset_code, run_id, business_date)
        return row[0]

    def scan_review_data_issues(
        self,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        actor: str = "pipeline_scan",
    ) -> dict[str, Any]:
        pc = resolve_pipeline_code(dataset_code)
        query = """
        select audit.refresh_review_data_issues_for_run(%s, %s, %s, %s) as payload
        """
        with psycopg.connect(self._workflow_url_for(pc), autocommit=False) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(query, (dataset_code, run_id, business_date, actor))
                row = cursor.fetchone()
            connection.commit()
        if row is None:
            raise RuntimeError(
                "audit.refresh_review_data_issues_for_run returned no payload for "
                f"{dataset_code} run {run_id}"
            )
        return dict(row["payload"])

    def publish_historical_review_snapshot(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
        *,
        security_run_id: UUID | None = None,
        approval_state: str = "approved",
    ) -> int:
        queries = {
            "security_master": """
                insert into review.security_master_daily (
                    run_id,
                    business_date,
                    origin_mart_row_id,
                    origin_mart_row_hash,
                    current_row_hash,
                    row_version,
                    source_record_id,
                    cik,
                    ticker,
                    issuer_name,
                    exchange,
                    shares_outstanding_raw,
                    free_float_pct_raw,
                    investability_factor_raw,
                    free_float_shares,
                    investable_shares,
                    review_materiality_score,
                    approval_state,
                    edited_cells,
                    manual_edit_count,
                    review_notes
                )
                select
                    %(run_id)s,
                    %(business_date)s,
                    security_id,
                    row_hash,
                    row_hash,
                    1,
                    source_record_id,
                    cik,
                    ticker,
                    issuer_name,
                    exchange,
                    shares_outstanding_raw,
                    free_float_pct_raw,
                    investability_factor_raw,
                    null,
                    null,
                    null,
                    free_float_shares,
                    investable_shares,
                    review_materiality_score,
                    %(approval_state)s,
                    '{}'::jsonb,
                    0,
                    'Historical backfill snapshot'
                from marts.securities
                where run_id = %(run_id)s
            """,
            "shareholder_holdings": """
                insert into review.shareholder_holdings_daily (
                    run_id,
                    business_date,
                    origin_mart_row_id,
                    origin_mart_row_hash,
                    current_row_hash,
                    row_version,
                    source_record_id,
                    accession_number,
                    filer_cik,
                    filer_name,
                    security_identifier,
                    security_name,
                    security_review_row_id,
                    shares_held_raw,
                    reviewed_market_value_raw,
                    holding_pct_of_outstanding,
                    derived_price_per_share,
                    portfolio_weight,
                    approval_state,
                    edited_cells,
                    manual_edit_count,
                    review_notes
                )
                select
                    %(run_id)s,
                    %(business_date)s,
                    h.holding_id,
                    h.row_hash,
                    h.row_hash,
                    1,
                    h.source_record_id,
                    h.accession_number,
                    h.filer_cik,
                    h.filer_name,
                    h.security_identifier,
                    h.security_name,
                    s.review_row_id,
                    h.shares_held_raw,
                    h.reviewed_market_value_raw,
                    h.holding_pct_of_outstanding,
                    h.derived_price_per_share,
                    h.portfolio_weight,
                    %(approval_state)s,
                    '{}'::jsonb,
                    0,
                    'Historical backfill snapshot'
                from marts.holdings h
                left join review.security_master_daily s
                  on s.run_id = %(security_run_id)s
                 and s.ticker = h.security_identifier
                where h.run_id = %(run_id)s
            """,
        }
        query = queries.get(dataset_code)
        if query is None:
            raise KeyError(f"Unsupported review snapshot dataset: {dataset_code}")
        delete_query = f"delete from {review_table_for_dataset(dataset_code)} where run_id = %s"

        payload = {
            "run_id": run_id,
            "business_date": business_date,
            "security_run_id": security_run_id,
            "approval_state": approval_state,
        }
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(delete_query, (run_id,))
                cursor.execute(query, payload)
            connection.commit()
        self._record_review_lineage(pipeline_code, dataset_code, run_id, business_date)
        return self._review_row_count(dataset_code, run_id, pipeline_code=pipeline_code)

    def clone_historical_review_snapshot(
        self,
        dataset_code: str,
        source_run_id: UUID,
        target_run_id: UUID,
        business_date: date,
        *,
        security_target_run_id: UUID | None = None,
        approval_state: str = "approved",
    ) -> int:
        queries = {
            "security_master": """
                insert into review.security_master_daily (
                    run_id,
                    business_date,
                    origin_mart_row_id,
                    origin_mart_row_hash,
                    current_row_hash,
                    row_version,
                    source_record_id,
                    cik,
                    ticker,
                    issuer_name,
                    exchange,
                    shares_outstanding_raw,
                    free_float_pct_raw,
                    investability_factor_raw,
                    free_float_shares,
                    investable_shares,
                    review_materiality_score,
                    approval_state,
                    edited_cells,
                    manual_edit_count,
                    review_notes
                )
                select
                    %(target_run_id)s,
                    %(business_date)s,
                    origin_mart_row_id,
                    origin_mart_row_hash,
                    current_row_hash,
                    1,
                    source_record_id,
                    cik,
                    ticker,
                    issuer_name,
                    exchange,
                    shares_outstanding_raw,
                    free_float_pct_raw,
                    investability_factor_raw,
                    free_float_shares,
                    investable_shares,
                    review_materiality_score,
                    %(approval_state)s,
                    '{}'::jsonb,
                    0,
                    'Historical backfill carried forward'
                from review.security_master_daily
                where run_id = %(source_run_id)s
            """,
            "shareholder_holdings": """
                insert into review.shareholder_holdings_daily (
                    run_id,
                    business_date,
                    origin_mart_row_id,
                    origin_mart_row_hash,
                    current_row_hash,
                    row_version,
                    source_record_id,
                    accession_number,
                    filer_cik,
                    filer_name,
                    security_identifier,
                    security_name,
                    security_review_row_id,
                    shares_held_raw,
                    reviewed_market_value_raw,
                    holding_pct_of_outstanding,
                    derived_price_per_share,
                    portfolio_weight,
                    approval_state,
                    edited_cells,
                    manual_edit_count,
                    review_notes
                )
                select
                    %(target_run_id)s,
                    %(business_date)s,
                    h.origin_mart_row_id,
                    h.origin_mart_row_hash,
                    h.current_row_hash,
                    1,
                    h.source_record_id,
                    h.accession_number,
                    h.filer_cik,
                    h.filer_name,
                    h.security_identifier,
                    h.security_name,
                    s.review_row_id,
                    h.shares_held_raw,
                    h.reviewed_market_value_raw,
                    h.holding_pct_of_outstanding,
                    h.derived_price_per_share,
                    h.portfolio_weight,
                    %(approval_state)s,
                    '{}'::jsonb,
                    0,
                    'Historical backfill carried forward'
                from review.shareholder_holdings_daily h
                left join review.security_master_daily s
                  on s.run_id = %(security_target_run_id)s
                 and s.ticker = h.security_identifier
                where h.run_id = %(source_run_id)s
            """,
        }
        query = queries.get(dataset_code)
        if query is None:
            raise KeyError(f"Unsupported review snapshot dataset: {dataset_code}")
        delete_query = f"delete from {review_table_for_dataset(dataset_code)} where run_id = %s"

        payload = {
            "source_run_id": source_run_id,
            "target_run_id": target_run_id,
            "business_date": business_date,
            "security_target_run_id": security_target_run_id,
            "approval_state": approval_state,
        }
        pc = resolve_pipeline_code(dataset_code)
        with psycopg.connect(self._workflow_url_for(pc), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(delete_query, (target_run_id,))
                cursor.execute(query, payload)
            connection.commit()
        return self._review_row_count(dataset_code, target_run_id, pipeline_code=pc)

    def complete_pipeline_run(
        self,
        run_id: UUID,
        status: str,
        metadata: dict[str, Any] | None = None,
        pipeline_code: str = "",
    ) -> None:
        query = """
        update observability.pipeline_runs
        set status = %s,
            ended_at = timezone('utc', now()),
            metadata = (
                metadata - array[
                    'failed_step',
                    'failed_stage',
                    'error_class',
                    'error_message'
                ]
            ) || %s
        where run_id = %s
        """
        with psycopg.connect(
            self._workflow_url_for(pipeline_code) if pipeline_code else self._workflow_url,
            autocommit=False,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, (status, Jsonb(metadata or {}), run_id))
            connection.commit()
        if pipeline_code and status in ("exported", "pending_review"):
            with psycopg.connect(self._control_url) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE control.pipeline_state "
                        "SET approval_state = %s, updated_at = timezone('utc', now()) "
                        "WHERE pipeline_code = %s",
                        (status, pipeline_code),
                    )
                conn.commit()
        if pipeline_code and status in ("exported", "pending_review", "failed", "blocked"):
            self._notify_realtime(
                {
                    "type": "pipeline-complete",
                    "pipeline_code": pipeline_code,
                    "status": status,
                    "run_id": str(run_id),
                }
            )

    def capture_failure(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        step_name: str,
        stage: str,
        business_date: date,
        error: Exception,
        source_context: dict[str, Any] | None = None,
        diagnostic_metadata: dict[str, Any] | None = None,
    ) -> None:
        query = """
        select observability.capture_failure(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        with psycopg.connect(self._workflow_url_for(pipeline_code), autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    query,
                    (
                        pipeline_code,
                        dataset_code,
                        run_id,
                        step_name,
                        stage,
                        business_date,
                        Jsonb(source_context or {}),
                        error.__class__.__name__,
                        str(error),
                        Jsonb(diagnostic_metadata or {}),
                        Jsonb([]),
                    ),
                )
                cursor.execute(
                    """
                    update observability.pipeline_runs
                    set status = 'failed',
                        ended_at = timezone('utc', now()),
                        metadata = metadata || %s
                    where run_id = %s
                    """,
                    (
                        Jsonb(
                            {
                                "failed_step": step_name,
                                "failed_stage": stage,
                                "error_class": error.__class__.__name__,
                            }
                        ),
                        run_id,
                    ),
                )
                cursor.execute(
                    """
                    update observability.pipeline_step_runs
                    set status = case
                            when step_key = %s then 'failed'
                            else 'blocked'
                        end,
                        started_at = case
                            when step_key = %s then coalesce(started_at, timezone('utc', now()))
                            else started_at
                        end,
                        ended_at = timezone('utc', now()),
                        metadata = metadata || %s
                    where run_id = %s
                      and (
                          step_key = %s
                          or status in ('pending', 'running')
                      )
                    """,
                    (
                        step_name,
                        step_name,
                        Jsonb(
                            {
                                "failed_stage": stage,
                                "error_class": error.__class__.__name__,
                                "error_message": str(error),
                            }
                        ),
                        run_id,
                        step_name,
                    ),
                )
            connection.commit()

    def _record_review_lineage(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
    ) -> None:
        thread = threading.Thread(
            target=self._record_review_lineage_sync,
            args=(pipeline_code, dataset_code, run_id, business_date),
            daemon=True,
        )
        thread.start()

    def _record_review_lineage_sync(
        self,
        pipeline_code: str,
        dataset_code: str,
        run_id: UUID,
        business_date: date,
    ) -> None:
        logger = logging.getLogger("dagflow.lineage")
        connector = self._connector_for_pipeline(pipeline_code)
        query = connector.review_lineage_query(dataset_code) if connector else None
        if query is None:
            return
        try:
            with psycopg.connect(
                self._workflow_url_for(pipeline_code), autocommit=False
            ) as connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        delete from lineage.row_lineage_edges
                        where pipeline_code = %s
                          and dataset_code = %s
                          and run_id = %s
                          and relationship_type = 'published_to_review'
                        """,
                        (pipeline_code, dataset_code, run_id),
                    )
                    cursor.execute(query, (pipeline_code, run_id, business_date, run_id))
                connection.commit()
            logger.info("Recorded %s review lineage for run %s", pipeline_code, run_id)
        except Exception:
            logger.warning(
                "Failed to record %s review lineage for run %s",
                pipeline_code,
                run_id,
                exc_info=True,
            )
            raise

    def _review_row_count(self, dataset_code: str, run_id: UUID, pipeline_code: str = "") -> int:
        from dagflow_dagster.workflow_config import review_table_for_dataset

        try:
            tbl = review_table_for_dataset(dataset_code)
        except KeyError:
            return 0
        query = f"select count(*) from {tbl} where run_id = %s"
        with psycopg.connect(
            self._workflow_url_for(pipeline_code) if pipeline_code else self._workflow_url
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, (run_id,))
                row = cursor.fetchone()
        if row is None:
            return 0
        return int(row[0])

    def review_row_count(self, dataset_code: str, run_id: UUID) -> int:
        return self._review_row_count(dataset_code, run_id)

    def ingest_marts_to_warehouse(
        self,
        pipeline_code: str,
        business_date: date,
        run_id: UUID,
        universe_code: str = "default",
    ) -> dict[str, int]:
        wh = self._warehouse_client
        if wh is None:
            return {"securities": 0, "holdings": 0}
        from dagflow_dagster.workflow_config import datasets_for_pipeline

        datasets = datasets_for_pipeline(pipeline_code)
        result: dict[str, int] = {}
        for ds in datasets:
            mart_table = ds["mart_table"]
            db_url = self._workflow_url_for(pipeline_code)
            with psycopg.connect(db_url, row_factory=psycopg.rows.dict_row) as conn:
                row_dicts = conn.execute(
                    f"SELECT * FROM {mart_table} WHERE run_id = %s", (run_id,)
                ).fetchall()
            dc = ds["dataset_code"]
            if "security" in dc:
                result["securities"] = wh.ingest_securities(
                    pipeline_code,
                    business_date,
                    run_id,
                    row_dicts,
                    universe_code=universe_code,
                    version_source="ingestion",
                )
            elif "holding" in dc or "shareholder" in dc:
                result["holdings"] = wh.ingest_holdings(
                    pipeline_code,
                    business_date,
                    run_id,
                    row_dicts,
                    universe_code=universe_code,
                    version_source="ingestion",
                )
        return result

    def writeback_review_to_warehouse(
        self,
        pipeline_code: str,
        universe_code: str,
        business_date: date,
        run_id: UUID,
    ) -> dict[str, Any]:
        wh = self._warehouse_client
        if wh is None:
            return {"securities": 0, "holdings": 0}
        from dagflow_dagster.workflow_config import datasets_for_pipeline

        datasets = datasets_for_pipeline(pipeline_code)
        result: dict[str, Any] = {}
        for ds in datasets:
            review_table = ds["review_table"]
            db_url = self._workflow_url_for(pipeline_code)
            with psycopg.connect(db_url, row_factory=psycopg.rows.dict_row) as conn:
                has_is_deleted = (
                    conn.execute(
                        "SELECT 1 FROM information_schema.columns "
                        "WHERE table_schema || '.' || table_name = %s "
                        "AND column_name = 'is_deleted'",
                        (review_table,),
                    ).fetchone()
                    is not None
                )
                delete_clause = " OR is_deleted = true" if has_is_deleted else ""
                changed_rows = conn.execute(
                    f"SELECT * FROM {review_table} WHERE run_id = %s "
                    f"AND (manual_edit_count > 0 "
                    f"     OR current_row_hash IS DISTINCT FROM origin_mart_row_hash "
                    f"     OR origin_mart_row_id IS NULL"
                    f"     {delete_clause})",
                    (run_id,),
                ).fetchall()
            if not changed_rows:
                continue
            dc = ds["dataset_code"]
            if "security" in dc:
                result["securities"] = wh.ingest_securities(
                    pipeline_code,
                    business_date,
                    run_id,
                    changed_rows,
                    universe_code=universe_code,
                    version_source="review",
                )
            elif "holding" in dc or "shareholder" in dc:
                result["holdings"] = wh.ingest_holdings(
                    pipeline_code,
                    business_date,
                    run_id,
                    changed_rows,
                    universe_code=universe_code,
                    version_source="review",
                )
        db_url = self._workflow_url_for(pipeline_code)
        with psycopg.connect(db_url, row_factory=psycopg.rows.dict_row) as conn:
            change_log_rows = conn.execute(
                "SELECT review_table, row_pk, column_name, old_value, new_value, "
                "changed_by, changed_at FROM audit.change_log "
                "WHERE run_id = %s",
                (run_id,),
            ).fetchall()
            approval_req_rows = conn.execute(
                "SELECT approval_id, approval_type, review_row_id, column_name, "
                "operation, old_value, new_value, requested_by, approval_status, "
                "levels_required, levels_completed FROM audit.approval_requests "
                "WHERE run_id = %s AND pipeline_code = %s",
                (run_id, pipeline_code),
            ).fetchall()
            approval_dec_rows = conn.execute(
                "SELECT ad.approval_id, ad.level_number, ad.decided_by, "
                "ad.decision, ad.decided_at "
                "FROM audit.approval_decisions ad "
                "JOIN audit.approval_requests ar ON ar.approval_id = ad.approval_id "
                "WHERE ar.run_id = %s AND ar.pipeline_code = %s",
                (run_id, pipeline_code),
            ).fetchall()
            # The rows the export bundle writes to data_issues: an issue still
            # to correct, an issue as it was before its correction, and the
            # correction. A detection replaced by a later scan is left out.
            issue_rows = conn.execute(
                "SELECT review_table, review_row_id, issue_code, issue_status, "
                "issue_severity, offending_columns, corrected_columns, created_at "
                "FROM audit.review_data_issues "
                "WHERE run_id = %s AND issue_status = ANY(%s) "
                "ORDER BY review_row_id, created_at, issue_audit_id",
                (
                    run_id,
                    [ISSUE_STATUS_PENDING, ISSUE_STATUS_ORIGINAL, ISSUE_STATUS_CORRECTED],
                ),
            ).fetchall()

        cl = []
        for r in change_log_rows:
            review_row_id = None
            try:
                review_row_id = int(r["row_pk"])
            except (ValueError, TypeError):
                pass
            cl.append(
                {
                    "review_table": r["review_table"],
                    "review_row_id": review_row_id,
                    "column_name": r["column_name"],
                    "old_value": r["old_value"],
                    "new_value": r["new_value"],
                    "changed_by": r["changed_by"],
                    "changed_at": r["changed_at"],
                }
            )

        audit_result = wh.writeback_audit(
            pipeline_code,
            universe_code,
            run_id,
            business_date,
            cl,
            [dict(r) for r in approval_req_rows],
            [dict(r) for r in approval_dec_rows],
            data_quality_issues=issues_per_offending_column([dict(r) for r in issue_rows]),
        )
        result["audit"] = audit_result

        return result

    def record_run_in_warehouse(
        self,
        pipeline_code: str,
        universe_code: str,
        business_date: date,
        run_id: UUID,
    ) -> dict[str, int]:
        """Write a run and its steps, as they stand, to the audit of the warehouse.

        The observability tables of the workflow database are cleared by a
        workbench reset. The warehouse keeps the run: its state, its times and
        each of its steps, next to the versions that carry its identifier. It is
        called when a run is loaded and when it is exported. The second call
        adds the new state of the run and the steps that ran since the first.
        """
        nothing = {"pipeline_runs": 0, "pipeline_steps": 0}
        wh = self._warehouse_client
        if wh is None:
            return nothing
        run_query = """
        select status, started_at, ended_at, metadata
        from observability.pipeline_runs
        where run_id = %s
        """
        step_query = """
        select step_key, step_label, status, started_at, ended_at, metadata
        from observability.pipeline_step_runs
        where run_id = %s
        order by sort_order, step_run_id
        """
        db_url = self._workflow_url_for(pipeline_code)
        with psycopg.connect(db_url, row_factory=psycopg.rows.dict_row) as conn:
            run = conn.execute(run_query, (run_id,)).fetchone()
            steps = conn.execute(step_query, (run_id,)).fetchall()
        if run is None:
            return nothing
        return wh.record_pipeline_run(
            pipeline_code,
            universe_code,
            run_id,
            business_date,
            status=str(run["status"]),
            started_at=run["started_at"],
            ended_at=run["ended_at"],
            metadata=run["metadata"],
            steps=[dict(step) for step in steps],
        )

    def load_from_warehouse(
        self,
        pipeline_code: str,
        universe_code: str,
        business_date: date,
    ) -> dict[str, list[dict]]:
        wh = self._warehouse_client
        if wh is None:
            return {}
        member_keys = self._universe_member_keys(pipeline_code, universe_code)
        securities = wh.load_securities_for_universe(
            pipeline_code, universe_code, business_date, member_keys
        )
        holdings = wh.load_holdings_for_universe(
            pipeline_code, universe_code, business_date, member_keys
        )
        return {"securities": securities, "holdings": holdings}

    def _universe_member_keys(self, pipeline_code: str, universe_code: str) -> list[str]:
        with psycopg.connect(self._control_url, row_factory=psycopg.rows.dict_row) as conn:
            rows = conn.execute(
                "SELECT member_key FROM control.universe_members "
                "WHERE pipeline_code = %s AND universe_code = %s",
                (pipeline_code, universe_code),
            ).fetchall()
        return [r["member_key"] for r in rows]

    def write_unified_export_bundle(
        self,
        pipeline_code: str,
        run_id: UUID,
        business_date: date,
    ) -> dict[str, Any]:
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ModuleNotFoundError as error:
            raise RuntimeError("pyarrow is required for Parquet exports.") from error

        holdings_query = """
        select
            h.review_row_id as holding_row_id,
            h.business_date,
            h.filer_name,
            s.ticker,
            coalesce(s.issuer_name, h.security_identifier) as issuer_name,
            h.shares_held_raw as shares_held,
            h.holding_pct_of_outstanding,
            h.derived_price_per_share,
            h.reviewed_market_value_raw as market_value,
            h.portfolio_weight,
            s.shares_outstanding_raw,
            s.free_float_pct_raw,
            s.investability_factor_raw,
            s.investable_shares,
            s.review_materiality_score,
            h.is_deleted
        from review.shareholder_holdings_daily h
        left join review.security_master_daily s
            on s.run_id = h.run_id and s.ticker = h.security_identifier
        where h.run_id = %s and h.approval_state in ('approved', 'exported')
        order by h.is_deleted, h.filer_name, s.ticker
        """
        securities_query = """
        select
            review_row_id as security_row_id,
            business_date,
            ticker,
            issuer_name,
            exchange,
            shares_outstanding_raw,
            free_float_pct_raw,
            investability_factor_raw,
            free_float_shares,
            investable_shares,
            review_materiality_score
        from review.security_master_daily
        where run_id = %s and approval_state in ('approved', 'exported')
        order by ticker
        """
        edits_query = """
        select
            pipeline_code, dataset_code, run_id, business_date,
            review_table, row_pk, column_name,
            old_value, new_value, change_reason,
            changed_by, changed_at,
            origin_mart_row_hash, current_row_hash,
            status
        from audit.change_log
        where run_id = %s
          and (pipeline_code = %s OR dataset_code = %s
               OR pipeline_code = ANY(%s))
        order by changed_at, change_id
        """
        events_query = """
        select
            pipeline_code, dataset_code, run_id, business_date,
            action_name, action_status, actor, notes,
            event_payload, created_at
        from audit.workflow_events
        where run_id = %s
          and (pipeline_code = %s OR dataset_code = %s
               OR pipeline_code = ANY(%s))
        order by created_at
        """
        issues_query = """
        select
            pipeline_code, dataset_code, run_id, business_date,
            review_table, review_row_id, current_row_hash,
            issue_code, issue_status, issue_severity, issue_message,
            offending_columns, corrected_columns, row_snapshot,
            created_by, created_at
        from audit.review_data_issues
        where run_id = %s
          and issue_status in ('pending_correction', 'original', 'corrected')
        order by review_row_id, created_at,
            case issue_status when 'pending_correction' then 0 when 'original' then 0 else 1 end
        """
        run_meta_query = """
        select
            run_id, pipeline_code, dataset_code, business_date,
            status, triggered_by, started_at, ended_at,
            orchestrator_run_id, metadata
        from observability.pipeline_runs
        where run_id = %s
        """
        steps_query = """
        select
            step_key, step_label, step_group, sort_order,
            status, started_at, ended_at, metadata
        from observability.pipeline_step_runs
        where run_id = %s
        order by sort_order
        """
        failures_query = """
        select
            failure_id, run_id, pipeline_code, dataset_code,
            step_name, stage, business_date, error_class, error_message,
            diagnostic_metadata, created_at
        from observability.pipeline_failures
        where run_id = %s
        order by created_at
        """
        dq_results_query = """
        select
            run_id, pipeline_code, dataset_code, test_name,
            status, severity, failures, invocation_id,
            details, tested_at
        from observability.data_quality_results
        where run_id = %s
        order by tested_at
        """
        asset_metrics_query = """
        select
            run_id, pipeline_code, dataset_code,
            asset_group, asset_name, metric_name,
            metric_value, row_count, measured_at, metadata
        from observability.pipeline_asset_metrics
        where run_id = %s
        order by measured_at
        """
        lineage_query = """
        select
            pipeline_code, dataset_code, run_id, business_date,
            from_layer, from_table, from_row_hash,
            to_layer, to_table, to_row_hash,
            relationship_type, metadata, recorded_at
        from lineage.row_lineage_edges
        where run_id = %s
        order by recorded_at
        """
        source_query = """
        select source_name, source_file_id, storage_path, object_key,
               metadata, row_count, content_checksum
        from control.source_file_registry
        where pipeline_code = %s and business_date = %s
        order by source_name
        """
        config_query = """
        select storage_prefix, export_contract_code
        from control.pipeline_registry
        where pipeline_code = %s
        """

        with psycopg.connect(self._control_url) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(config_query, (pipeline_code,))
                config = cursor.fetchone()
                cursor.execute(source_query, (pipeline_code, business_date))
                source_rows = [dict(r) for r in cursor.fetchall()]

        all_codes = dataset_codes_for_pipeline(pipeline_code)
        with psycopg.connect(self._workflow_url_for(pipeline_code)) as connection:
            with connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                cursor.execute(holdings_query, (run_id,))
                holdings_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(securities_query, (run_id,))
                securities_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(edits_query, (run_id, pipeline_code, pipeline_code, all_codes))
                edit_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(events_query, (run_id, pipeline_code, pipeline_code, all_codes))
                event_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(issues_query, (run_id,))
                issue_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(run_meta_query, (run_id,))
                run_meta_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(steps_query, (run_id,))
                step_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(failures_query, (run_id,))
                failure_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(dq_results_query, (run_id,))
                dq_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(asset_metrics_query, (run_id,))
                metric_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(lineage_query, (run_id,))
                lineage_rows = [dict(r) for r in cursor.fetchall()]
                cursor.execute(
                    """
                    select actor, created_at
                    from audit.workflow_events
                    where run_id = %s and action_status = 'approved'
                    order by created_at desc limit 1
                    """,
                    (run_id,),
                )
                approver_row = cursor.fetchone()

        if config is None:
            raise RuntimeError(f"Missing pipeline registry config for {pipeline_code}")
        if not holdings_rows and not securities_rows:
            raise RuntimeError(f"No reviewed rows for {pipeline_code} run {run_id}")

        SHARED_COLUMNS = [
            "pipeline_code",
            "dataset_code",
            "run_id",
            "business_date",
            "review_table",
            "review_row_id",
            "issue_code",
            "issue_status",
            "column_name",
            "column_value",
            "changed_by",
            "changed_at",
        ]

        def _normalize_issue(row: dict[str, Any]) -> dict[str, Any]:
            snapshot = row.get("row_snapshot") or {}
            if isinstance(snapshot, str):
                try:
                    snapshot = json.loads(snapshot)
                except (json.JSONDecodeError, TypeError):
                    snapshot = {}
            cols = list(row.get("offending_columns") or row.get("corrected_columns") or [])
            col_name = cols[0] if len(cols) == 1 else ", ".join(cols) if cols else ""
            if len(cols) == 1 and isinstance(snapshot, dict):
                col_val = str(snapshot.get(cols[0], ""))
            elif isinstance(snapshot, dict) and cols:
                col_val = ", ".join(f"{c}={snapshot.get(c, '')}" for c in cols)
            else:
                col_val = ""
            return {
                "pipeline_code": row.get("pipeline_code", ""),
                "dataset_code": row.get("dataset_code", ""),
                "run_id": str(row.get("run_id", "")),
                "business_date": str(row.get("business_date", "")),
                "review_table": row.get("review_table", ""),
                "review_row_id": int(row.get("review_row_id", 0)),
                "issue_code": row.get("issue_code", ""),
                "issue_status": row.get("issue_status", ""),
                "column_name": col_name,
                "column_value": col_val,
                "changed_by": row.get("created_by", ""),
                "changed_at": str(row.get("created_at", "")),
            }

        data_issue_rows = [
            _normalize_issue(r)
            for r in issue_rows
            if r.get("issue_status")
            in (ISSUE_STATUS_PENDING, ISSUE_STATUS_ORIGINAL, ISSUE_STATUS_CORRECTED)
        ]

        issue_columns: set[tuple[int, str]] = set()
        for row in issue_rows:
            rid = int(row.get("review_row_id", 0))
            for col in row.get("offending_columns") or []:
                issue_columns.add((rid, col))
            for col in row.get("corrected_columns") or []:
                issue_columns.add((rid, col))

        def _edit_row(
            edit: dict[str, Any], row_pk: int, col: str, status: str, val: str
        ) -> dict[str, Any]:
            values = [
                edit.get("pipeline_code", pipeline_code),
                edit.get("dataset_code", ""),
                str(run_id),
                str(business_date),
                edit.get("review_table", ""),
                row_pk,
                "manual_edit",
                status,
                col,
                val,
                edit.get("changed_by", ""),
                str(edit.get("changed_at", "")),
            ]
            return dict(zip(SHARED_COLUMNS, values, strict=True))

        superseded_rows: list[dict[str, Any]] = []
        for edit in edit_rows:
            row_pk = int(edit.get("row_pk", 0))
            col = edit.get("column_name", "")
            if (row_pk, col) in issue_columns:
                continue
            superseded_rows.append(
                _edit_row(edit, row_pk, col, ISSUE_STATUS_ORIGINAL, str(edit.get("old_value", "")))
            )
            superseded_rows.append(
                _edit_row(
                    edit, row_pk, col, ISSUE_STATUS_SUPERSEDED, str(edit.get("new_value", ""))
                )
            )

        def _flatten_jsonb(rows: list[dict[str, Any]], key: str) -> None:
            for row in rows:
                blob = row.pop(key, None)
                if isinstance(blob, dict):
                    for k, v in blob.items():
                        row[k] = (
                            str(v) if not isinstance(v, (str, int, float, bool, type(None))) else v
                        )

        ai_context_rows: list[dict[str, Any]] = []
        for _sr in step_rows:
            _meta = _sr.get("metadata") or {}
            if isinstance(_meta, dict):
                _ai = _meta.get("ai_context")
                if isinstance(_ai, dict) and _ai.get("narrative"):
                    ai_context_rows.append(
                        {
                            "step_key": str(_sr.get("step_key", "")),
                            "step_label": str(_sr.get("step_label", "")),
                            "sort_order": int(_sr.get("sort_order", 0)),
                            "narrative": str(_ai["narrative"]),
                            "model": str(_ai.get("model", "")),
                            "generated_at": str(_ai.get("generated_at", "")),
                        }
                    )

        _flatten_jsonb(run_meta_rows, "metadata")
        _flatten_jsonb(step_rows, "metadata")
        _flatten_jsonb(event_rows, "event_payload")

        issue_columns = set()
        for row in issue_rows:
            rid = int(row["review_row_id"])
            for col in row.get("offending_columns") or []:
                issue_columns.add((rid, col))
            for col in row.get("corrected_columns") or []:
                issue_columns.add((rid, col))

        for edit in edit_rows:
            row_pk = int(edit.get("row_pk", 0))
            col = edit.get("column_name", "")
            if (row_pk, col) in issue_columns:
                continue
            base = {
                "pipeline_code": edit.get("pipeline_code", pipeline_code),
                "dataset_code": edit.get("dataset_code", ""),
                "run_id": str(run_id),
                "business_date": str(business_date),
                "review_table": edit.get("review_table", ""),
                "review_row_id": row_pk,
                "current_row_hash": edit.get("origin_mart_row_hash", ""),
                "issue_code": "manual_edit",
                "issue_severity": "info",
                "offending_columns": [col],
                "corrected_columns": [],
                "column_name": col,
                "created_by": edit.get("changed_by", ""),
            }
            issue_rows.append(
                {
                    **base,
                    "issue_status": ISSUE_STATUS_ORIGINAL,
                    "issue_message": f"Original value: {edit.get('old_value', '')}",
                    "column_value": str(edit.get("old_value", "")),
                }
            )
            issue_rows.append(
                {
                    **base,
                    "issue_status": ISSUE_STATUS_SUPERSEDED,
                    "issue_message": f"Edited to: {edit.get('new_value', '')}",
                    "current_row_hash": edit.get("current_row_hash", ""),
                    "column_value": str(edit.get("new_value", "")),
                    "created_by": edit.get("changed_by", ""),
                }
            )

        storage_prefix = str(config["storage_prefix"]).strip("/")
        date_dir = (
            self._export_root_for_pipeline(pipeline_code)
            / storage_prefix
            / business_date.isoformat()
        )
        if date_dir.exists():
            shutil.rmtree(date_dir, ignore_errors=True)
        export_dir = date_dir / str(run_id)
        export_dir.mkdir(parents=True, exist_ok=True)

        def _to_parquet(rows: list[dict[str, Any]], path: Path) -> dict[str, Any]:
            normalized = [{k: self._json_ready_value(v) for k, v in row.items()} for row in rows]
            table = pa.Table.from_pylist(normalized) if normalized else pa.table({})
            pq.write_table(table, path)
            return {
                "path": str(path),
                "checksum": self._file_checksum(path),
                "row_count": len(rows),
            }

        # Data files
        holdings_meta = _to_parquet(holdings_rows, export_dir / "holdings_enriched.parquet")
        securities_meta = _to_parquet(securities_rows, export_dir / "securities.parquet")

        # Audit files
        superseded_rows.sort(key=lambda r: (r.get("review_row_id", 0), r.get("changed_at", "")))
        superseded_meta = _to_parquet(superseded_rows, export_dir / "superseded.parquet")
        events_meta = _to_parquet(event_rows, export_dir / "workflow_events.parquet")
        issues_meta = _to_parquet(data_issue_rows, export_dir / "data_issues.parquet")

        # Run lineage
        run_lineage_meta = _to_parquet(run_meta_rows, export_dir / "run_metadata.parquet")
        steps_meta = _to_parquet(step_rows, export_dir / "pipeline_steps.parquet")

        # Observability
        _flatten_jsonb(failure_rows, "diagnostic_metadata")
        failures_meta = _to_parquet(failure_rows, export_dir / "pipeline_failures.parquet")
        _flatten_jsonb(dq_rows, "details")
        dq_meta = _to_parquet(dq_rows, export_dir / "data_quality_results.parquet")
        _flatten_jsonb(metric_rows, "metadata")
        metrics_meta = _to_parquet(metric_rows, export_dir / "asset_metrics.parquet")

        # Lineage
        _flatten_jsonb(lineage_rows, "metadata")
        lineage_meta = _to_parquet(lineage_rows, export_dir / "row_lineage.parquet")

        # AI context chain
        context_meta = _to_parquet(ai_context_rows, export_dir / "pipeline_context.parquet")

        manifest_payload = {
            "pipeline_code": pipeline_code,
            "run_id": str(run_id),
            "business_date": business_date.isoformat(),
            "export_contract_code": str(config["export_contract_code"]),
            "storage_prefix": storage_prefix,
            "artifacts": {
                "holdings_enriched": holdings_meta,
                "securities": securities_meta,
                "data_issues": issues_meta,
                "superseded": superseded_meta,
                "workflow_events": events_meta,
                "run_metadata": run_lineage_meta,
                "pipeline_steps": steps_meta,
                "pipeline_failures": failures_meta,
                "data_quality_results": dq_meta,
                "asset_metrics": metrics_meta,
                "row_lineage": lineage_meta,
                "pipeline_context": context_meta,
            },
            "row_counts": {
                "holdings_enriched": len(holdings_rows),
                "securities": len(securities_rows),
                "data_issues": len(data_issue_rows),
                "superseded": len(superseded_rows),
                "workflow_events": len(event_rows),
                "pipeline_steps": len(step_rows),
                "pipeline_failures": len(failure_rows),
                "data_quality_results": len(dq_rows),
                "asset_metrics": len(metric_rows),
                "row_lineage": len(lineage_rows),
                "pipeline_context": len(ai_context_rows),
            },
            "source_artifacts": [
                {
                    "source_name": str(row["source_name"]),
                    "source_file_id": str(row["source_file_id"]),
                    "storage_path": str(row["storage_path"]),
                    "content_checksum": str(row["content_checksum"]),
                    "row_count": int(row["row_count"]),
                }
                for row in source_rows
            ],
            "approved_by": approver_row["actor"] if approver_row else None,
            "approved_at": approver_row["created_at"].isoformat()
            if approver_row and approver_row["created_at"]
            else None,
            "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "asset_provenance": self._collect_asset_provenance(run_id, pipeline_code),
        }
        manifest_meta = self._write_bundle_manifest(export_dir / "manifest.json", manifest_payload)

        return {
            "bundle_dir": str(export_dir),
            "storage_prefix": storage_prefix,
            "holdings_enriched_path": holdings_meta["path"],
            "holdings_enriched_rows": holdings_meta["row_count"],
            "securities_path": securities_meta["path"],
            "securities_rows": securities_meta["row_count"],
            "superseded_path": superseded_meta["path"],
            "superseded_rows": superseded_meta["row_count"],
            "workflow_events_path": events_meta["path"],
            "workflow_events_rows": events_meta["row_count"],
            "data_issues_path": issues_meta["path"],
            "data_issues_rows": issues_meta["row_count"],
            "run_metadata_path": run_lineage_meta["path"],
            "pipeline_steps_path": steps_meta["path"],
            "pipeline_steps_rows": steps_meta["row_count"],
            "pipeline_failures_path": failures_meta["path"],
            "pipeline_failures_rows": failures_meta["row_count"],
            "data_quality_results_path": dq_meta["path"],
            "data_quality_results_rows": dq_meta["row_count"],
            "asset_metrics_path": metrics_meta["path"],
            "asset_metrics_rows": metrics_meta["row_count"],
            "row_lineage_path": lineage_meta["path"],
            "row_lineage_rows": lineage_meta["row_count"],
            "pipeline_context_path": context_meta["path"],
            "pipeline_context_rows": context_meta["row_count"],
            "manifest_path": manifest_meta["path"],
            "export_row_count": holdings_meta["row_count"] + securities_meta["row_count"],
        }


def issues_per_offending_column(issues: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The data issues of a run as the warehouse keeps them: one row for each column.

    An issue names its offending columns in a list, and the warehouse table has
    one column name to a row. The record of a correction carries the columns of
    the issue it corrected under corrected_columns. An issue that names no
    column keeps one row, without a column name.
    """
    rows: list[dict[str, Any]] = []
    for issue in issues:
        columns = list(issue.get("offending_columns") or issue.get("corrected_columns") or [])
        for column in columns or [None]:
            rows.append(
                {
                    "review_table": issue.get("review_table"),
                    "review_row_id": issue.get("review_row_id"),
                    "column_name": column,
                    "issue_type": issue.get("issue_code"),
                    "severity": issue.get("issue_severity"),
                    "status": issue.get("issue_status"),
                    "detected_at": issue.get("created_at"),
                }
            )
    return rows


def build_resources() -> dict[str, ConfigurableResource | DbtCliResource]:
    settings = get_settings()
    dbt_executable = Path(sys.executable).with_name("dbt")
    dbt_project = get_dbt_project()
    dbt_log_path = Path(dbt_project.target_path) / "logs"
    dbt_log_path.mkdir(parents=True, exist_ok=True)
    shared_partial_parse_path = Path(dbt_project.target_path) / "partial_parse.msgpack"
    shared_partial_parse_path.unlink(missing_ok=True)
    # dagster-dbt copies `partial_parse.msgpack` from the process-level DBT target path
    # into each per-invocation target directory. Clearing these avoids poisoning fresh
    # runtime builds with a stale shared parser cache.
    os.environ.pop("DBT_TARGET_PATH", None)
    os.environ.pop("DBT_LOG_PATH", None)
    from dagflow_dagster.workflow_config import load_config as _load_config

    wf_landing = {}
    wf_export = {}
    for wf in _load_config().get("workflows", []):
        pc = wf["name"]
        wf_landing[pc] = str(settings.landing_root_for_workflow(pc))
        wf_export[pc] = str(settings.export_root_for_workflow(pc))

    return {
        "control_plane": ControlPlaneResource(
            direct_database_url=settings.control_direct_database_url,
            control_direct_url=settings.control_direct_database_url,
            workflow_direct_url=settings.workflow_direct_database_url,
            workflow_direct_urls=settings.parsed_workflow_direct_urls(),
            export_root_dir=str(settings.resolved_export_root_dir)
            if settings.export_root_dir
            else "",
            landing_root_dir=str(settings.resolved_landing_root_dir)
            if settings.landing_root_dir
            else "",
            workflow_landing_dirs=wf_landing,
            workflow_export_dirs=wf_export,
            anthropic_api_key=settings.anthropic_api_key,
            warehouse_host=os.environ.get("WAREHOUSE_HOST", ""),
            warehouse_port=int(os.environ.get("WAREHOUSE_PORT", "1433")),
            warehouse_user=os.environ.get("WAREHOUSE_USER", "sa"),
            warehouse_password=os.environ.get("WAREHOUSE_PASSWORD", ""),
            warehouse_database=os.environ.get("WAREHOUSE_DATABASE", "dagflow_warehouse"),
            connector_kwargs={
                "edgar_identity": settings.edgar_identity,
                "sec_13f_lookback_days": settings.sec_13f_lookback_days,
                "sec_13f_filing_limit": settings.sec_13f_filing_limit,
                "sec_security_focus_limit": settings.sec_security_focus_limit,
                "openfigi_api_key": settings.openfigi_api_key,
                "finnhub_api_key": settings.finnhub_api_key,
            },
        ),
        "dbt": DbtCliResource(
            project_dir=dbt_project,
            dbt_executable=str(dbt_executable),
            global_config_flags=["--no-partial-parse"],
        ),
    }
