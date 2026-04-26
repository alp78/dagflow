from __future__ import annotations

from datetime import date, datetime
from typing import Any
from uuid import UUID

from dagflow_pipeline_framework.contracts import PipelineRegistration
from pydantic import BaseModel, Field


class PipelineView(PipelineRegistration):
    is_active: bool
    approval_state: str
    last_run_id: UUID | None = None
    last_business_date: date | None = None
    universe_code: str = "default"


class PipelineToggleRequest(BaseModel):
    pass


class CellEditRequest(BaseModel):
    review_table: str
    row_id: int
    column_name: str
    new_value: str | None = None
    changed_by: str | None = None
    change_reason: str | None = None


class RowEditRequest(BaseModel):
    review_table: str
    row_id: int
    updates: dict[str, str]
    changed_by: str | None = None
    change_reason: str | None = None


class RecalcRequest(BaseModel):
    row_id: int
    changed_by: str | None = None


class AddHoldingRowRequest(BaseModel):
    security_review_row_id: int
    filer_name: str
    shares_held_raw: float
    market_value_raw: float
    changed_by: str | None = None


class DeleteHoldingRowsRequest(BaseModel):
    row_ids: list[int]
    security_review_row_id: int
    changed_by: str | None = None


class RestoreHoldingRowsRequest(BaseModel):
    row_ids: list[int]
    security_review_row_id: int
    changed_by: str | None = None


class ReviewRowsResponse(BaseModel):
    dataset_code: str
    review_table: str
    rows: list[dict[str, Any]]


class ReviewSnapshotSummary(BaseModel):
    run_id: UUID
    business_date: date
    review_state: str
    row_count: int
    updated_at: datetime | None = None
    is_current: bool = False


class AvailableSourceFile(BaseModel):
    source_name: str
    source_file_id: str
    row_count: int
    captured_at: str
    raw_exists: bool
    manifest_exists: bool


class AvailableSourceDate(BaseModel):
    pipeline_code: str
    business_date: date
    available_source_count: int
    expected_source_count: int
    is_ready: bool
    missing_sources: list[str] = Field(default_factory=list)
    sources: list[AvailableSourceFile] = Field(default_factory=list)


class WorkflowActionRequest(BaseModel):
    pipeline_code: str
    dataset_code: str
    run_id: UUID
    business_date: date
    actor: str | None = None
    notes: str | None = None


class WorkspaceApprovalRequest(BaseModel):
    pipeline_code: str
    business_date: date
    universe_code: str = "default"
    run_id: str | None = None
    actor: str | None = None
    notes: str | None = None


class LegacyResetRequest(BaseModel):
    actor: str | None = None
    notes: str | None = None


class WorkbenchResetRequest(BaseModel):
    pipeline_code: str | None = None
    actor: str | None = None
    notes: str | None = None


class LoadDateRequest(BaseModel):
    pipeline_code: str
    dataset_code: str
    business_date: date
    universe_code: str = "default"
    actor: str | None = None


class PipelineExecutionStep(BaseModel):
    step_key: str
    step_label: str
    step_group: str
    sort_order: int
    status: str
    started_at: datetime | None = None
    ended_at: datetime | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class PipelineExecutionRun(BaseModel):
    pipeline_code: str
    dataset_code: str
    run_id: UUID
    business_date: date
    status: str
    started_at: datetime | None = None
    ended_at: datetime | None = None
    relation: str = "primary"
    metadata: dict[str, Any] = Field(default_factory=dict)
    current_step_label: str | None = None
    completed_step_count: int = 0
    total_step_count: int = 0
    steps: list[PipelineExecutionStep] = Field(default_factory=list)


class PipelineExecutionStatusResponse(BaseModel):
    run_ids: list[UUID] = Field(default_factory=list)
    is_complete: bool
    runs: list[PipelineExecutionRun] = Field(default_factory=list)


class LoadDateLaunchResponse(BaseModel):
    requested_pipeline_code: str
    dataset_code: str
    business_date: date
    requested_run_id: UUID
    run_ids: list[UUID] = Field(default_factory=list)
    runs: list[PipelineExecutionRun] = Field(default_factory=list)
    already_running: bool = False


class WorkflowValidationResponse(BaseModel):
    workflow: dict[str, Any]
    export_launch: LoadDateLaunchResponse | None = None
    export_error: str | None = None


class AuditDateEntry(BaseModel):
    business_date: str
    storage_prefix: str
    bundle_count: int


class AuditBundleSummary(BaseModel):
    run_id: str
    business_date: str
    storage_prefix: str
    pipeline_code: str
    generated_at: str | None = None
    artifact_names: list[str] = Field(default_factory=list)
    row_counts: dict[str, int] = Field(default_factory=dict)
    bundle_path: str = ""
    files: list[dict[str, Any]] = Field(default_factory=list)


class AuditArtifactPage(BaseModel):
    run_id: str
    artifact_key: str
    columns: list[str]
    rows: list[list[Any]]
    total_row_count: int
    offset: int
    limit: int


class DatasetMetric(BaseModel):
    label: str
    value: float
    display_value: str
    note: str | None = None


class DatasetChartPoint(BaseModel):
    label: str
    value: float
    display_value: str
    percentage: float | None = None
    color: str | None = None


class DatasetMissingField(BaseModel):
    field_name: str
    label: str
    missing_count: int
    present_count: int
    total_count: int
    missing_percentage: float
    completeness_percentage: float


class DatasetFocusSecurity(BaseModel):
    review_row_id: int
    ticker: str
    issuer_name: str
    holder_count: int


class DatasetColumnProfile(BaseModel):
    name: str
    display_name: str
    data_type: str
    null_count: int
    total_count: int
    completeness_pct: float
    distinct_count: int
    sample_value: str | None = None
    is_pk: bool = False
    is_fk: bool = False
    is_indexed: bool = False


class DatasetIssueCategoryCount(BaseModel):
    category: str
    count: int
    color: str


class DatasetIssueSummary(BaseModel):
    total: int
    by_category: list[DatasetIssueCategoryCount] = Field(default_factory=list)


class DatasetApprovalBreakdown(BaseModel):
    state: str
    count: int


class DatasetProfile(BaseModel):
    dataset_code: str
    dataset_label: str
    business_date: date | None = None
    run_id: UUID | None = None
    row_count: int = 0
    column_count: int = 0
    columns: list[DatasetColumnProfile] = Field(default_factory=list)
    issue_summary: DatasetIssueSummary = Field(default_factory=lambda: DatasetIssueSummary(total=0))
    approval_breakdown: list[DatasetApprovalBreakdown] = Field(default_factory=list)
    edited_row_count: int = 0


class DatasetSnapshot(BaseModel):
    dataset_code: str
    dataset_label: str
    business_date: date | None = None
    run_id: UUID | None = None
    metrics: list[DatasetMetric] = Field(default_factory=list)
    missing_fields: list[DatasetMissingField] = Field(default_factory=list)
    distribution_title: str
    distribution_subtitle: str
    distribution_points: list[DatasetChartPoint] = Field(default_factory=list)
    shares_histogram_title: str
    shares_histogram_subtitle: str
    shares_histogram_points: list[DatasetChartPoint] = Field(default_factory=list)
    value_histogram_title: str
    value_histogram_subtitle: str
    value_histogram_points: list[DatasetChartPoint] = Field(default_factory=list)
    focus_security_options: list[DatasetFocusSecurity] = Field(default_factory=list)
    default_focus_security_review_row_id: int | None = None


class AssetCheckState(BaseModel):
    check_name: str
    passed: bool | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class AssetMaterializationState(BaseModel):
    asset_key: str
    last_materialized_at: datetime | None = None
    dagster_run_id: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    checks: list[AssetCheckState] = Field(default_factory=list)


class PipelineAssetState(BaseModel):
    pipeline_code: str
    fetched_at: datetime
    assets: list[AssetMaterializationState] = Field(default_factory=list)


class ApproveRequest(BaseModel):
    approval_id: int


class RejectRequest(BaseModel):
    approval_id: int
    reason: str | None = None


class ApprovalDecisionView(BaseModel):
    decision_id: int
    level_number: int
    decided_by: str
    decided_at: datetime
    decision: str = "approved"


class ApprovalRequestView(BaseModel):
    approval_id: int
    run_id: UUID
    pipeline_code: str
    dataset_code: str
    approval_type: str = "field"
    review_table: str | None = None
    review_row_id: int | None = None
    column_name: str | None = None
    operation: str
    old_value: str | None = None
    new_value: str | None = None
    row_snapshot: dict[str, Any] | None = None
    reason: str | None = None
    requested_by: str
    requested_at: datetime
    levels_required: int
    levels_completed: int
    approval_status: str
    change_log_id: int | None = None
    decisions: list[ApprovalDecisionView] = Field(default_factory=list)
