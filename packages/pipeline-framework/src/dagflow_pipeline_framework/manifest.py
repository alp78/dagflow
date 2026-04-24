from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class SourceConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_name: str
    adapter_type: str
    adapter_index: int
    dataset_code: str
    derived_from: str | None = None


class DatasetRelation(BaseModel):
    model_config = ConfigDict(extra="forbid")

    from_dataset: str
    to_dataset: str
    fk_column: str


class DatasetConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset_code: str
    review_table: str
    mart_table: str
    raw_tables: list[str] = Field(default_factory=list)
    export_tables: list[str] = Field(default_factory=list)
    review_order_by: str = "review_row_id"
    row_id_column: str = "review_row_id"
    display_column: str
    label_column: str
    dbt_model_names: list[str] = Field(default_factory=list)
    context_columns: list[str] = Field(default_factory=list)
    supports_soft_delete: bool = False


class PipelineStepConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    step_key: str
    label: str
    group: str
    sort_order: int
    seed_on_prepare: bool = True


class AssetCatalogEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    asset_key: str
    label: str
    group: str
    checks: list[str] = Field(default_factory=list)
    upstream: list[str] = Field(default_factory=list)


class AiContextConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    model: str = "claude-sonnet-4-6"


class WorkflowManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    package: str
    path: str
    connector_class: str
    calendar_code: str

    business_description: str = ""
    display_label: str = ""
    db_name: str = ""

    datasets: list[DatasetConfig]
    dataset_relations: list[DatasetRelation] = Field(default_factory=list)

    sources: list[SourceConfig]

    pipeline_steps: list[PipelineStepConfig]

    extra_workspace_relations: list[str] = Field(default_factory=list)

    ai_context: AiContextConfig = Field(default_factory=AiContextConfig)

    run_metadata: dict[str, Any] = Field(default_factory=dict)
    asset_check_specs: dict[str, list[str]] = Field(default_factory=dict)
    asset_catalog: list[AssetCatalogEntry] = Field(default_factory=list)

    uses_capture_date_locking: bool = True

    connector_env_vars: dict[str, str] = Field(default_factory=dict)

    ui_tabs: list[str] = Field(
        default_factory=lambda: [
            "pipeline", "swagger", "datasets", "review",
            "queries", "audit", "observability", "ai",
        ]
    )
    ui_tabs_require_export: list[str] = Field(
        default_factory=lambda: ["queries", "audit", "observability", "ai"]
    )
