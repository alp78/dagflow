import type {
  ApprovalRequestView,
  ApprovalRulesConfig,
  AuditArtifactPage,
  AuditBundleSummary,
  AuditDateEntry,
  AvailableSourceDate,
  DatasetProfile,
  DatasetConfig,
  LoadDateLaunchResponse,
  LoadDateRequest,
  PipelineAssetState,
  PipelineStepRun,
  PipelineView,
  PipelineExecutionStatusResponse,
  ReviewRowsResponse,
  ReviewSnapshotSummary,
  WorkbenchColumn,
  WorkbenchQueryResult,
  WorkbenchSchema,
  WorkbenchTable,
  WorkflowValidationResponse,
  WorkflowActionRequest,
  UniverseConfig,
  WorkflowManifest,
} from "@dagflow/shared-types";

export const EXPORT_STATE_EVENT = "dagflow:export-state";

export type WarehouseTableType = "securities" | "holdings";

export interface WarehouseCatalogTable {
  table_type: WarehouseTableType;
  table_name: string;
  label: string;
  dataset_code: string;
  row_count: number;
  columns: string[];
}

export interface WarehouseDateEntry {
  business_date: string;
  security_count: number;
  version_row_count?: number;
  universe_count?: number;
  is_ready?: number | boolean;
}

export interface WarehouseCatalogPipeline {
  pipeline_code: string;
  supported: boolean;
  tables: WarehouseCatalogTable[];
  available_dates: WarehouseDateEntry[];
  warnings: string[];
}

export interface WarehouseCatalogResponse {
  pipelines: WarehouseCatalogPipeline[];
  audit_tables: Array<{ artifact: string; label: string; columns: string[] }>;
}

export interface WarehousePageResponse {
  rows: Array<Record<string, unknown>>;
  total: number;
  limit: number;
  offset: number;
  sort_by?: string;
  sort_dir?: string;
  columns?: string[];
  artifact?: string;
}

const API_BASE_URL = import.meta.env.VITE_API_BASE_URL ?? "";
export const apiBaseUrl = API_BASE_URL;
export const SESSION_ID = crypto.randomUUID();
type RequestOptions = Pick<RequestInit, "signal">;

let _activePipelineCode = "";
export function setActivePipelineCode(code: string) { _activePipelineCode = code; }
export function getActivePipelineCode(): string { return _activePipelineCode; }

function wpath(path: string): string {
  return _activePipelineCode ? `/w/${_activePipelineCode}${path}` : path;
}

function getStoredUsername(): string {
  try { return localStorage.getItem("dagflow.username") || ""; } catch { return ""; }
}

export type ApiError = Error & {
  severity?: string;
  fixable?: boolean;
  status?: number;
  errorCode?: string;
};

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const username = getStoredUsername();
  let response: Response;
  try {
    response = await fetch(`${API_BASE_URL}${path}`, {
      credentials: "include",
      headers: {
        "Content-Type": "application/json",
        "X-Dagflow-Session": SESSION_ID,
        ...(username ? { "X-Dagflow-User": username } : {}),
      },
      ...init,
    });
  } catch {
    const err = new Error(
      "Unable to reach the server. Check your network connection or the server may be restarting.",
    ) as ApiError;
    err.severity = "fatal";
    err.fixable = true;
    err.status = 0;
    err.errorCode = "network_error";
    throw err;
  }

  if (!response.ok) {
    let message = `API request failed: ${response.status} ${response.statusText}`;
    let severity: string = response.status >= 500 ? "fatal" : "warning";
    let fixable = false;
    let errorCode = `http_${response.status}`;

    try {
      const payload = await response.json();
      if (typeof payload.message === "string") {
        message = payload.message;
      } else if (typeof payload.detail === "string") {
        message = payload.detail;
      } else if (Array.isArray(payload.detail) && payload.detail.length > 0) {
        const first = payload.detail[0];
        message = first.msg || message;
        const loc = (first.loc || []).filter((x: string) => x !== "body").join(" → ");
        if (loc) message += ` (field: ${loc})`;
      }
      if (typeof payload.severity === "string") severity = payload.severity;
      if (typeof payload.fixable === "boolean") fixable = payload.fixable;
      if (typeof payload.error_code === "string") errorCode = payload.error_code;
    } catch {
      // Non-JSON response body
    }

    const err = new Error(message) as ApiError;
    err.severity = severity;
    err.fixable = fixable;
    err.status = response.status;
    err.errorCode = errorCode;
    throw err;
  }

  return (await response.json()) as T;
}

export const api = {
  // ---- Global routes (no /w/ prefix) ----
  getWorkflows: () => request<WorkflowManifest[]>("/workflows"),
  getWorkflowPipelineStatus: async (pipelineCode: string): Promise<PipelineView | null> => {
    const pipelines = await request<PipelineView[]>(`/pipelines?pipeline_code=${encodeURIComponent(pipelineCode)}`);
    return pipelines.find((p) => p.pipeline_code === pipelineCode) ?? null;
  },
  login: (username: string) =>
    request<{ token: string; username: string; display_name: string }>("/auth/login", {
      method: "POST",
      body: JSON.stringify({ username }),
    }),
  logout: () =>
    request<Record<string, unknown>>("/auth/logout", { method: "POST" }),
  me: () =>
    request<{ username: string; display_name: string }>("/auth/me"),

  // ---- Workflow-scoped routes (prefixed with /w/{pipelineCode}) ----
  getPipelines: (pipelineCode?: string) =>
    request<PipelineView[]>(wpath(`/pipelines${pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : ""}`)),
  togglePipeline: (pipelineCode: string, activate: boolean) =>
    request<Record<string, unknown>>(wpath(`/pipelines/${pipelineCode}/${activate ? "activate" : "deactivate"}`), {
      method: "POST",
      body: JSON.stringify({}),
    }),
  getReviewRows: (
    datasetCode: string,
    runId?: string,
    businessDate?: string,
    limit = 1000,
    options?: RequestOptions,
  ) => {
    const params = new URLSearchParams();
    if (runId) {
      params.set("run_id", runId);
    }
    if (businessDate) {
      params.set("business_date", businessDate);
    }
    params.set("limit", String(limit));
    return request<ReviewRowsResponse>(wpath(`/review/${datasetCode}/rows?${params.toString()}`), options);
  },
  getReviewSnapshots: (datasetCode: string, limit = 5000, options?: RequestOptions) =>
    request<ReviewSnapshotSummary[]>(wpath(`/review/${datasetCode}/snapshots?limit=${limit}`), options),
  getAvailableSourceDates: (datasetCode: string, options?: RequestOptions) =>
    request<AvailableSourceDate[]>(wpath(`/review/${datasetCode}/available-dates`), options),
  applyCellEdit: (payload: Record<string, unknown>) =>
    request<Record<string, unknown>>(wpath("/review/cell-edit"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  recalcSecurity: (rowId: number) =>
    request<Record<string, unknown>>(wpath("/review/recalculate/security"), {
      method: "POST",
      body: JSON.stringify({ row_id: rowId }),
    }),
  recalcHolding: (rowId: number) =>
    request<Record<string, unknown>>(wpath("/review/recalculate/holding"), {
      method: "POST",
      body: JSON.stringify({ row_id: rowId }),
    }),
  revertEdits: (runId: string, pipelineCode?: string) =>
    request<Record<string, unknown>>(wpath("/review/revert-edits"), {
      method: "POST",
      body: JSON.stringify({ run_id: runId, ...(pipelineCode ? { pipeline_code: pipelineCode } : {}) }),
    }),
  addHoldingRow: (payload: { security_review_row_id: number; filer_name: string; shares_held_raw: number; market_value_raw: number }) =>
    request<Record<string, unknown>>(wpath("/review/holding/add-row"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  deleteHoldingRows: (payload: { row_ids: number[]; security_review_row_id: number }) =>
    request<Record<string, unknown>>(wpath("/review/holding/delete-rows"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  restoreHoldingRows: (payload: { row_ids: number[]; security_review_row_id: number }) =>
    request<Record<string, unknown>>(wpath("/review/holding/restore-rows"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  lockCells: (reviewTable: string, cells: Array<{ row_id: number; column: string }>) =>
    request<{ locked: Array<{ row_id: number; column: string }>; denied: Array<{ row_id: number; column: string; locked_by: string }> }>(wpath("/review/lock-cells"), {
      method: "POST",
      body: JSON.stringify({ review_table: reviewTable, cells }),
    }),
  unlockCells: (reviewTable: string, cells: Array<{ row_id: number; column: string }>) =>
    request<{ released: Array<{ row_id: number; column: string }> }>(wpath("/review/unlock-cells"), {
      method: "POST",
      body: JSON.stringify({ review_table: reviewTable, cells }),
    }),
  getCellLocks: (reviewTable: string) =>
    request<Record<string, string>>(
      wpath(`/review/locks?review_table=${encodeURIComponent(reviewTable)}`),
    ),
  getEditedCells: (reviewTable: string, rowId: number, options?: RequestOptions) =>
    request<Record<string, unknown>>(
      wpath(`/review/edited-cells?review_table=${encodeURIComponent(reviewTable)}&row_id=${rowId}`),
      options,
    ),
  getRowDiff: (reviewTable: string, rowId: number, options?: RequestOptions) =>
    request<Record<string, unknown>>(
      wpath(`/review/row-diff?review_table=${encodeURIComponent(reviewTable)}&row_id=${rowId}`),
      options,
    ),
  validateDataset: (payload: WorkflowActionRequest) =>
    request<WorkflowValidationResponse>(wpath("/workflow/validate"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  resetWorkbench: (pipelineCode?: string) =>
    request<Record<string, unknown>>(wpath("/workflow/reset-workbench"), {
      method: "POST",
      body: JSON.stringify({ pipeline_code: pipelineCode ?? "", notes: "Reset reviewer workbench from UI" }),
    }),
  launchPipelineForDate: (payload: LoadDateRequest) =>
    request<LoadDateLaunchResponse>(wpath("/workflow/load-date/launch"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  loadPipelineForDate: (payload: LoadDateRequest) =>
    request<Record<string, unknown>>(wpath("/workflow/load-date"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getPipelineExecutionStatus: (
    runIds: string[],
    relations?: Array<{ runId: string; relation: string }>,
    pipelineCode?: string,
    options?: RequestOptions,
  ) => {
    const params = new URLSearchParams();
    params.set("run_ids", runIds.join(","));
    if (relations && relations.length > 0) {
      params.set(
        "relations",
        relations.map((entry) => `${entry.runId}:${entry.relation}`).join(","),
      );
    }
    if (pipelineCode) params.set("pipeline_code", pipelineCode);
    return request<PipelineExecutionStatusResponse>(wpath(`/workflow/execution-status?${params.toString()}`), options);
  },
  healDagsterState: () =>
    request<{ healed: boolean; error: string | null }>(wpath("/workflow/heal-dagster-state"), {
      method: "POST",
    }),
  resetLegacy: () =>
    request<Record<string, unknown>>(wpath("/workflow/reset-legacy"), {
      method: "POST",
      body: JSON.stringify({ notes: "Reset legacy runs from UI" }),
    }),
  getActiveDate: (pipelineCode?: string) =>
    request<{ active_capture_date: string | null }>(wpath(`/workflow/active-date${pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : ""}`)),
  getDataProfile: (datasetCode: string) =>
    request<DatasetProfile>(wpath(`/datasets/data-profile/${datasetCode}`)),
  getDatasetList: (pipelineCode?: string) =>
    request<DatasetConfig[]>(wpath(`/datasets/datasets${pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : ""}`)),
  getUniverses: (pipelineCode?: string) =>
    request<UniverseConfig[]>(wpath(`/datasets/universes${pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : ""}`)),
  getAssetState: (pipelineCode: string, options?: RequestOptions) =>
    request<PipelineAssetState>(wpath(`/datasets/asset-state/${encodeURIComponent(pipelineCode)}`), options),
  getDbtModels: (pipelineCode: string) =>
    request<Array<{ name: string; sql: string }>>(wpath(`/datasets/dbt-models/${pipelineCode}`)),
  getDbtTests: (pipelineCode: string) =>
    request<Array<{ name: string; model: string; column: string; test_type: string; severity: string; sql: string }>>(wpath(`/datasets/dbt-tests/${pipelineCode}`)),
  getFailures: (runId: string, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(wpath(`/failures/runs/${runId}${pcParam}`), options);
  },
  getLineage: (rowHash: string, runId?: string, pipelineCode?: string, options?: RequestOptions) => {
    let url = `/lineage/${rowHash}`;
    if (runId) url += `?run_id=${encodeURIComponent(runId)}`;
    const pcParam = pipelineCode ? `${url.includes("?") ? "&" : "?"}pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(wpath(`${url}${pcParam}`), options);
  },
  getReviewDataIssues: (datasetCode: string, runId: string, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(wpath(`/queries/review/${datasetCode}/${runId}/bad-data-rows`), options),
  getReviewEditedCells: (datasetCode: string, runId: string, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(wpath(`/queries/review/${datasetCode}/${runId}/edited-cells`), options),
  getShareholderBreakdown: (securityReviewRowId: number, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(
      wpath(`/queries/security/${securityReviewRowId}/shareholder-breakdown${pcParam}`),
      options,
    );
  },
  getSecurityHolderValuations: (securityReviewRowId: number, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(
      wpath(`/queries/security/${securityReviewRowId}/holder-valuations${pcParam}`),
      options,
    );
  },
  getHoldingPeerHolders: (holdingReviewRowId: number, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(
      wpath(`/queries/holding/${holdingReviewRowId}/peer-holders${pcParam}`),
      options,
    );
  },
  getFilerPortfolioSnapshot: (holdingReviewRowId: number, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(
      wpath(`/queries/holding/${holdingReviewRowId}/filer-portfolio${pcParam}`),
      options,
    );
  },
  getFilerWeightBands: (holdingReviewRowId: number, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(
      wpath(`/queries/holding/${holdingReviewRowId}/filer-weight-bands${pcParam}`),
      options,
    );
  },
  getSecurityHoldings: (securityReviewRowId: number, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(
      wpath(`/queries/security/${securityReviewRowId}/holdings${pcParam}`),
      options,
    );
  },
  getRowMeta: (reviewTable: string, rowId: number, rowHash?: string, options?: RequestOptions) => {
    const params = new URLSearchParams({ review_table: reviewTable, row_id: String(rowId) });
    if (rowHash) params.set("row_hash", rowHash);
    return request<{ diff: Record<string, unknown>; lineage: Array<Record<string, unknown>> }>(
      wpath(`/review/row-meta?${params.toString()}`),
      options,
    );
  },
  validateWorkspace: (payload: { business_date: string; run_id?: string; actor?: string; notes?: string }) =>
    request<Record<string, unknown>>(wpath("/workflow/validate-workspace"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getCalendarDays: (calendarCode: string, year?: number, options?: RequestOptions) => {
    const params = new URLSearchParams();
    if (year) params.set("year", String(year));
    return request<Array<{ date: string; is_business_day: boolean; day_type: string; holiday_name: string | null }>>(
      wpath(`/workflow/calendar/${calendarCode}?${params.toString()}`), options,
    );
  },
  captureSources: (payload: { pipeline_code: string; dataset_code: string; business_date: string; actor: string }) =>
    request<Record<string, unknown>>(wpath("/workflow/capture-sources"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  deleteSourceFiles: (payload: { pipeline_code: string; dataset_code: string; business_date: string; actor: string }) =>
    request<Record<string, unknown>>(wpath("/workflow/delete-source-files"), {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getAuditDates: (pipelineCode?: string, options?: RequestOptions) =>
    request<AuditDateEntry[]>(wpath(`/audit/dates${pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : ""}`), options),
  getAuditBundles: (businessDate: string, pipelineCode?: string, options?: RequestOptions) => {
    const pc = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<AuditBundleSummary[]>(wpath(`/audit/bundles/${businessDate}${pc}`), options);
  },
  deleteExportFiles: (businessDate: string) =>
    request<{ business_date: string; deleted_files: number }>(wpath(`/audit/bundles/${businessDate}`), { method: "DELETE" }),
  getAuditManifest: (businessDate: string, runId: string, options?: RequestOptions) =>
    request<Record<string, unknown>>(wpath(`/audit/bundles/${businessDate}/${runId}/manifest`), options),
  getPipelineMetrics: (runId: string, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(wpath(`/audit/pipeline-metrics/${runId}${pcParam}`), options);
  },
  getPipelineSteps: (runId: string, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<PipelineStepRun[]>(wpath(`/audit/pipeline-steps/${runId}${pcParam}`), options);
  },
  getWorkflowEvents: (runId: string, pipelineCode?: string, options?: RequestOptions) => {
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(wpath(`/audit/workflow-events/${runId}${pcParam}`), options);
  },
  getRunLineage: (runId: string, datasetCode?: string, options?: RequestOptions) =>
    request<{
      total_edges: number;
      total_paths: number;
      dataset_count: number;
      review_path_count: number;
      branched_source_count: number;
      merged_target_count: number;
      unlabeled_edge_count: number;
      summary: Array<Record<string, unknown>>;
      edges: Array<Record<string, unknown>>;
    }>(wpath(`/audit/run-lineage/${runId}${datasetCode ? `?dataset_code=${encodeURIComponent(datasetCode)}` : ""}`), options),
  askRunStream: (runId: string, question: string, pipelineCode?: string, conversationId?: string) => {
    return fetch(`${API_BASE_URL}${wpath("/ai/ask")}`, {
      method: "POST",
      credentials: "include",
      headers: { "Content-Type": "application/json", "X-Dagflow-Session": SESSION_ID },
      body: JSON.stringify({ run_id: runId, question, pipeline_code: pipelineCode, conversation_id: conversationId }),
    });
  },
  getAiConversations: () =>
    request<Array<Record<string, unknown>>>(wpath("/ai/conversations")),
  getAiMessages: (conversationId: string) =>
    request<Array<Record<string, unknown>>>(wpath(`/ai/conversations/${conversationId}/messages`)),
  deleteAiConversation: (conversationId: string) =>
    request<Record<string, unknown>>(wpath(`/ai/conversations/${conversationId}`), { method: "DELETE" }),
  renameAiConversation: (conversationId: string, title: string) =>
    request<Record<string, unknown>>(wpath(`/ai/conversations/${conversationId}/title`), { method: "POST", body: JSON.stringify({ title }) }),
  getApprovalsPending: (runId: string, pipelineCode: string, options?: RequestOptions) =>
    request<ApprovalRequestView[]>(
      wpath(`/approvals/pending?run_id=${encodeURIComponent(runId)}&pipeline_code=${encodeURIComponent(pipelineCode)}`),
      options,
    ),
  getApprovalsHistory: (runId: string, pipelineCode: string, options?: RequestOptions) =>
    request<ApprovalRequestView[]>(
      wpath(`/approvals/history?run_id=${encodeURIComponent(runId)}&pipeline_code=${encodeURIComponent(pipelineCode)}`),
      options,
    ),
  submitApproval: (approvalId: number, pipelineCode: string) =>
    request<Record<string, unknown>>(
      wpath(`/approvals/approve?pipeline_code=${encodeURIComponent(pipelineCode)}`),
      { method: "POST", body: JSON.stringify({ approval_id: approvalId }) },
    ),
  rejectApproval: (approvalId: number, pipelineCode: string, reason?: string) =>
    request<Record<string, unknown>>(
      wpath(`/approvals/reject?pipeline_code=${encodeURIComponent(pipelineCode)}`),
      { method: "POST", body: JSON.stringify({ approval_id: approvalId, reason: reason || null }) },
    ),
  getApprovalConfig: (pipelineCode: string, options?: RequestOptions) =>
    request<ApprovalRulesConfig>(
      wpath(`/approvals/config?pipeline_code=${encodeURIComponent(pipelineCode)}`),
      options,
    ),
  getRowActionCounts: (runId: string, datasetCode?: string, pipelineCode?: string, options?: RequestOptions) => {
    let url = `/audit/row-action-counts/${runId}`;
    if (datasetCode) url += `?dataset_code=${encodeURIComponent(datasetCode)}`;
    const pcParam = pipelineCode ? `${url.includes("?") ? "&" : "?"}pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<{ pending: number; corrected: number; superseded: number; created: number; deleted: number; restored: number; valid: number; invalid: number }>(wpath(`${url}${pcParam}`), options);
  },
  getRowActionHistory: (runId: string, reviewTable: string, rowId: number, pipelineCode?: string, options?: RequestOptions) => {
    const url = `/audit/row-action-history/${runId}/${encodeURIComponent(reviewTable)}/${rowId}`;
    const pcParam = pipelineCode ? `?pipeline_code=${encodeURIComponent(pipelineCode)}` : "";
    return request<Array<Record<string, unknown>>>(wpath(`${url}${pcParam}`), options);
  },
  getReviewActionsPage: (runId: string, status: string, limit = 500, offset = 0, datasetCode?: string, pipelineCode?: string, options?: RequestOptions) => {
    let url = `/audit/review-actions/${runId}?status=${encodeURIComponent(status)}&limit=${limit}&offset=${offset}`;
    if (datasetCode) url += `&dataset_code=${encodeURIComponent(datasetCode)}`;
    if (pipelineCode) url += `&pipeline_code=${encodeURIComponent(pipelineCode)}`;
    return request<AuditArtifactPage>(wpath(url), options);
  },
  getReviewChangeReport: (runId: string, status = "all", limit = 10, offset = 0, datasetCode?: string, pipelineCode?: string, options?: RequestOptions) => {
    let url = `/audit/review-change-report/${runId}?status=${encodeURIComponent(status)}&limit=${limit}&offset=${offset}`;
    if (datasetCode) url += `&dataset_code=${encodeURIComponent(datasetCode)}`;
    if (pipelineCode) url += `&pipeline_code=${encodeURIComponent(pipelineCode)}`;
    return request<{
      run_id: string;
      status_filter: string;
      dataset_code?: string | null;
      offset: number;
      limit: number;
      total_row_count: number;
      rows: Array<Record<string, unknown>>;
    }>(wpath(url), options);
  },
  getAuditArtifactPage: (
    businessDate: string,
    runId: string,
    artifactKey: string,
    limit = 500,
    offset = 0,
    options?: RequestOptions,
  ) => {
    const params = new URLSearchParams({ limit: String(limit), offset: String(offset) });
    return request<AuditArtifactPage>(
      wpath(`/audit/bundles/${businessDate}/${runId}/artifact/${encodeURIComponent(artifactKey)}?${params.toString()}`),
      options,
    );
  },
  listWorkbenchSchemas: (options?: RequestOptions) =>
    request<WorkbenchSchema[]>(wpath("/workbench/schemas"), options),
  listWorkbenchTables: (schema: string, options?: RequestOptions) =>
    request<WorkbenchTable[]>(wpath(`/workbench/tables?schema=${encodeURIComponent(schema)}`), options),
  listWorkbenchColumns: (schema: string, table: string, options?: RequestOptions) =>
    request<WorkbenchColumn[]>(
      wpath(`/workbench/columns?schema=${encodeURIComponent(schema)}&table=${encodeURIComponent(table)}`),
      options,
    ),
  executeWorkbenchQuery: (sql: string, limit = 500, options?: RequestOptions) =>
    request<WorkbenchQueryResult>(wpath("/workbench/execute"), {
      method: "POST",
      body: JSON.stringify({ sql, limit }),
      ...options,
    }),

  // Warehouse
  getWarehouseCatalog: (pipelineCodes?: string[]) => {
    const p = new URLSearchParams();
    if (pipelineCodes?.length) p.set("pipeline_code", pipelineCodes.join(","));
    const suffix = p.toString();
    return request<WarehouseCatalogResponse>(`/warehouse/catalog${suffix ? `?${suffix}` : ""}`);
  },
  getWarehouseDates: (pipelineCode: string) =>
    request<WarehouseDateEntry[]>(
      `/warehouse/dates?pipeline_code=${encodeURIComponent(pipelineCode)}`,
    ),
  getWarehouseSecurities: (params: { pipeline_code: string; business_date?: string; version_source?: string; universe_code?: string; ticker?: string; limit?: number; offset?: number; sort_by?: string; sort_dir?: string }) => {
    const p = new URLSearchParams({ pipeline_code: params.pipeline_code });
    if (params.business_date) p.set("business_date", params.business_date);
    if (params.version_source) p.set("version_source", params.version_source);
    if (params.universe_code) p.set("universe_code", params.universe_code);
    if (params.ticker) p.set("ticker", params.ticker);
    if (params.limit) p.set("limit", String(params.limit));
    if (params.offset) p.set("offset", String(params.offset));
    if (params.sort_by) p.set("sort_by", params.sort_by);
    if (params.sort_dir) p.set("sort_dir", params.sort_dir);
    return request<WarehousePageResponse>(`/warehouse/securities?${p}`);
  },
  getWarehouseHoldings: (params: { pipeline_code: string; business_date?: string; version_source?: string; universe_code?: string; security_identifier?: string; limit?: number; offset?: number; sort_by?: string; sort_dir?: string }) => {
    const p = new URLSearchParams({ pipeline_code: params.pipeline_code });
    if (params.business_date) p.set("business_date", params.business_date);
    if (params.version_source) p.set("version_source", params.version_source);
    if (params.universe_code) p.set("universe_code", params.universe_code);
    if (params.security_identifier) p.set("security_identifier", params.security_identifier);
    if (params.limit) p.set("limit", String(params.limit));
    if (params.offset) p.set("offset", String(params.offset));
    if (params.sort_by) p.set("sort_by", params.sort_by);
    if (params.sort_dir) p.set("sort_dir", params.sort_dir);
    return request<WarehousePageResponse>(`/warehouse/holdings?${p}`);
  },
  getWarehouseChanges: (params: { pipeline_code: string; table_type?: WarehouseTableType; business_date?: string; universe_code?: string; search?: string; ticker?: string; limit?: number; offset?: number; sort_by?: string; sort_dir?: string }) => {
    const p = new URLSearchParams({ pipeline_code: params.pipeline_code });
    if (params.table_type) p.set("table_type", params.table_type);
    if (params.business_date) p.set("business_date", params.business_date);
    if (params.universe_code) p.set("universe_code", params.universe_code);
    if (params.search) p.set("search", params.search);
    if (params.ticker) p.set("ticker", params.ticker);
    if (params.limit) p.set("limit", String(params.limit));
    if (params.offset) p.set("offset", String(params.offset));
    if (params.sort_by) p.set("sort_by", params.sort_by);
    if (params.sort_dir) p.set("sort_dir", params.sort_dir);
    return request<WarehousePageResponse>(`/warehouse/changes?${p}`);
  },
  getWarehouseEvidence: (params: { pipeline_code: string; artifact?: string; business_date?: string; run_id?: string; search?: string; limit?: number; offset?: number; sort_by?: string; sort_dir?: string }) => {
    const p = new URLSearchParams({ pipeline_code: params.pipeline_code });
    if (params.artifact) p.set("artifact", params.artifact);
    if (params.business_date) p.set("business_date", params.business_date);
    if (params.run_id) p.set("run_id", params.run_id);
    if (params.search) p.set("search", params.search);
    if (params.limit) p.set("limit", String(params.limit));
    if (params.offset) p.set("offset", String(params.offset));
    if (params.sort_by) p.set("sort_by", params.sort_by);
    if (params.sort_dir) p.set("sort_dir", params.sort_dir);
    return request<WarehousePageResponse>(`/warehouse/evidence?${p}`);
  },
  getWarehouseTimeseries: (ticker: string, pipelineCode: string, column?: string) => {
    const p = new URLSearchParams({ pipeline_code: pipelineCode });
    if (column) p.set("column", column);
    return request<{ ticker: string; column: string; points: Array<{ business_date: string; version_source: string; value: number | null }> }>(
      `/warehouse/timeseries/${encodeURIComponent(ticker)}?${p}`,
    );
  },
  getWarehouseHistory: (ticker: string, pipelineCode: string, businessDate?: string) => {
    const p = new URLSearchParams({ pipeline_code: pipelineCode });
    if (businessDate) p.set("business_date", businessDate);
    return request<Array<Record<string, unknown>>>(`/warehouse/history/${encodeURIComponent(ticker)}?${p}`);
  },
};

export const dagsterBaseUrl =
  import.meta.env.VITE_DAGSTER_BASE_URL ?? "http://localhost:3001";
