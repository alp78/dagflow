export type ReviewState =
  | "pending_review"
  | "in_review"
  | "approved"
  | "rejected"
  | "reopened"
  | "exported";

export const ISSUE_STATUS = {
  PENDING_CORRECTION: "pending_correction",
  CORRECTED: "corrected",
  ORIGINAL: "original",
  SUPERSEDED: "superseded",
} as const;

export type IssueStatus = (typeof ISSUE_STATUS)[keyof typeof ISSUE_STATUS];

export const ACTIVE_ISSUE_STATUSES = new Set<string>([ISSUE_STATUS.PENDING_CORRECTION]);

export interface IssueStatusRegistryEntry {
  status_code: string;
  label: string;
  description: string;
  css_class: string;
  sort_order: number;
  is_active: boolean;
}

export interface PipelineView {
  pipeline_code: string;
  pipeline_name: string;
  dataset_code: string;
  source_type: string;
  adapter_type: string;
  is_enabled: boolean;
  is_schedulable: boolean;
  default_schedule: string;
  review_required: boolean;
  review_table_name: string;
  export_contract_code: string;
  calc_package_code: string;
  approval_workflow_code: string;
  storage_prefix: string;
  owner_team: string;
  is_active: boolean;
  approval_state: ReviewState;
  last_run_id: string | null;
  last_business_date: string | null;
}

export interface ReviewRowsResponse {
  dataset_code: string;
  review_table: string;
  rows: Array<Record<string, unknown>>;
}

export interface ReviewSnapshotSummary {
  run_id: string;
  business_date: string;
  review_state: string;
  row_count: number;
  updated_at: string | null;
  is_current: boolean;
}

export interface AvailableSourceFile {
  source_name: string;
  source_file_id: string;
  row_count: number;
  captured_at: string;
  raw_exists: boolean;
  manifest_exists: boolean;
}

export interface AvailableSourceDate {
  pipeline_code: string;
  business_date: string;
  available_source_count: number;
  expected_source_count: number;
  is_ready: boolean;
  missing_sources: string[];
  sources: AvailableSourceFile[];
}

export interface DashboardMetric {
  label: string;
  value: number;
  display_value: string;
  note?: string | null;
}

export interface DashboardChartPoint {
  label: string;
  value: number;
  display_value: string;
  percentage?: number | null;
  color?: string | null;
}

export interface DashboardMissingField {
  field_name: string;
  label: string;
  missing_count: number;
  present_count: number;
  total_count: number;
  missing_percentage: number;
  completeness_percentage: number;
}

export interface DashboardFocusSecurity {
  review_row_id: number;
  ticker: string;
  issuer_name: string;
  holder_count: number;
}

export interface DashboardDatasetSnapshot {
  dataset_code: string;
  dataset_label: string;
  business_date: string | null;
  run_id: string | null;
  metrics: DashboardMetric[];
  missing_fields: DashboardMissingField[];
  distribution_title: string;
  distribution_subtitle: string;
  distribution_points: DashboardChartPoint[];
  shares_histogram_title: string;
  shares_histogram_subtitle: string;
  shares_histogram_points: DashboardChartPoint[];
  value_histogram_title: string;
  value_histogram_subtitle: string;
  value_histogram_points: DashboardChartPoint[];
  focus_security_options: DashboardFocusSecurity[];
  default_focus_security_review_row_id: number | null;
}

export interface WorkflowActionRequest {
  pipeline_code: string;
  dataset_code: string;
  run_id: string;
  business_date: string;
  actor?: string | null;
  notes?: string | null;
}

export interface LoadDateRequest {
  pipeline_code: string;
  dataset_code: string;
  business_date: string;
  actor?: string | null;
}

export interface PipelineExecutionStep {
  step_key: string;
  step_label: string;
  step_group: string;
  sort_order: number;
  status: string;
  started_at: string | null;
  ended_at: string | null;
  metadata: Record<string, unknown>;
}

export interface PipelineExecutionRun {
  pipeline_code: string;
  dataset_code: string;
  run_id: string;
  business_date: string;
  status: string;
  started_at: string | null;
  ended_at: string | null;
  relation: string;
  metadata: Record<string, unknown>;
  current_step_label: string | null;
  completed_step_count: number;
  total_step_count: number;
  steps: PipelineExecutionStep[];
}

export interface PipelineExecutionStatusResponse {
  run_ids: string[];
  is_complete: boolean;
  runs: PipelineExecutionRun[];
}

export interface LoadDateLaunchResponse {
  requested_pipeline_code: string;
  dataset_code: string;
  business_date: string;
  requested_run_id: string;
  run_ids: string[];
  runs: PipelineExecutionRun[];
  already_running: boolean;
}

export interface DashboardColumnProfile {
  name: string;
  display_name: string;
  data_type: string;
  null_count: number;
  total_count: number;
  completeness_pct: number;
  distinct_count: number;
  sample_value: string | null;
}

export interface DashboardIssueSummary {
  total: number;
  by_category: Array<{ category: string; count: number; color: string }>;
}

export interface DashboardApprovalBreakdown {
  state: string;
  count: number;
}

export interface DashboardDataProfile {
  dataset_code: string;
  dataset_label: string;
  business_date: string | null;
  run_id: string | null;
  row_count: number;
  column_count: number;
  columns: DashboardColumnProfile[];
  issue_summary: DashboardIssueSummary;
  approval_breakdown: DashboardApprovalBreakdown[];
  edited_row_count: number;
}

export interface WorkflowValidationResponse {
  workflow: Record<string, unknown>;
  export_launch?: LoadDateLaunchResponse | null;
  export_error?: string | null;
}

export interface DatasetConfig {
  dataset_code: string;
  label: string;
  pipeline_code: string;
  review_table: string;
  row_id_column: string;
  display_column: string;
  label_column: string;
  requires_approval_of: string | null;
  parent_fk_column: string | null;
  calendar_code: string;
}

export interface AuditDateEntry {
  business_date: string;
  storage_prefix: string;
  bundle_count: number;
}

export interface AuditBundleSummary {
  run_id: string;
  business_date: string;
  storage_prefix: string;
  pipeline_code: string;
  generated_at: string | null;
  artifact_names: string[];
  row_counts: Record<string, number>;
  bundle_path: string;
  files: Array<{ name: string; size_bytes: number; modified_at: string }>;
}

export interface WorkbenchSchema {
  schema_name: string;
  table_count: number;
}

export interface WorkbenchTable {
  table_name: string;
  column_count: number;
  estimated_row_count: number | null;
}

export interface WorkbenchColumn {
  column_name: string;
  data_type: string;
  is_nullable: boolean;
  column_default: string | null;
}

export interface WorkbenchQueryResult {
  columns: string[];
  rows: unknown[][];
  row_count: number;
  truncated: boolean;
  execution_ms: number;
}

export interface AuditArtifactPage {
  run_id: string;
  artifact_key: string;
  columns: string[];
  rows: unknown[][];
  total_row_count: number;
  offset: number;
  limit: number;
}

export interface AssetCheckState {
  check_name: string;
  passed: boolean | null;
  metadata: Record<string, unknown>;
}

export interface AssetMaterializationState {
  asset_key: string;
  last_materialized_at: string | null;
  dagster_run_id: string | null;
  metadata: Record<string, unknown>;
  checks: AssetCheckState[];
}

export interface PipelineAssetState {
  pipeline_code: string;
  fetched_at: string;
  assets: AssetMaterializationState[];
}

export interface AssetProvenanceCheck {
  check_name: string;
  passed: boolean | null;
  metadata: Record<string, unknown>;
}

export interface AssetProvenanceEntry {
  asset_key: string;
  asset_label: string;
  group_name: string;
  materialized_at: string | null;
  dagster_run_id: string | null;
  metadata: Record<string, unknown>;
  upstream_asset_keys: string[];
  checks: AssetProvenanceCheck[];
}
