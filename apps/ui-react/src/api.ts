import type {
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
  WorkflowManifest,
} from "@dagflow/shared-types";

export const DATA_CHANGED_EVENT = "dagflow:data-changed";
export const EXPORT_STATE_EVENT = "dagflow:export-state";

function notifyDataChanged() {
  window.dispatchEvent(new CustomEvent(DATA_CHANGED_EVENT));
}

const API_BASE_URL = import.meta.env.VITE_API_BASE_URL ?? "";
export const apiBaseUrl = API_BASE_URL;
export const SESSION_ID = crypto.randomUUID();
type RequestOptions = Pick<RequestInit, "signal">;

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE_URL}${path}`, {
    credentials: "include",
    headers: {
      "Content-Type": "application/json",
      "X-Dagflow-Session": SESSION_ID,
    },
    ...init,
  });

  if (!response.ok) {
    let message = `API request failed: ${response.status} ${response.statusText}`;
    try {
      const payload = (await response.json()) as { detail?: string };
      if (payload.detail) {
        message = payload.detail;
      }
    } catch {
      // Ignore response bodies that are not JSON.
    }
    throw new Error(message);
  }

  return (await response.json()) as T;
}

export const api = {
  getPipelines: () => request<PipelineView[]>("/pipelines"),
  getWorkflows: () => request<WorkflowManifest[]>("/workflows"),
  togglePipeline: (pipelineCode: string, activate: boolean) =>
    request<Record<string, unknown>>(`/pipelines/${pipelineCode}/${activate ? "activate" : "deactivate"}`, {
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
    return request<ReviewRowsResponse>(`/review/${datasetCode}/rows?${params.toString()}`, options);
  },
  getReviewSnapshots: (datasetCode: string, limit = 5000, options?: RequestOptions) =>
    request<ReviewSnapshotSummary[]>(`/review/${datasetCode}/snapshots?limit=${limit}`, options),
  getAvailableSourceDates: (datasetCode: string, options?: RequestOptions) =>
    request<AvailableSourceDate[]>(`/review/${datasetCode}/available-dates`, options),
  applyCellEdit: (payload: Record<string, unknown>) =>
    request<Record<string, unknown>>("/review/cell-edit", {
      method: "POST",
      body: JSON.stringify(payload),
    }).then((r) => { notifyDataChanged(); return r; }),
  recalcSecurity: (rowId: number) =>
    request<Record<string, unknown>>("/review/recalculate/security", {
      method: "POST",
      body: JSON.stringify({ row_id: rowId }),
    }).then((r) => { notifyDataChanged(); return r; }),
  recalcHolding: (rowId: number) =>
    request<Record<string, unknown>>("/review/recalculate/holding", {
      method: "POST",
      body: JSON.stringify({ row_id: rowId }),
    }).then((r) => { notifyDataChanged(); return r; }),
  revertEdits: (runId: string) =>
    request<Record<string, unknown>>("/review/revert-edits", {
      method: "POST",
      body: JSON.stringify({ run_id: runId }),
    }).then((r) => { notifyDataChanged(); return r; }),
  addHoldingRow: (payload: { security_review_row_id: number; filer_name: string; shares_held_raw: number; market_value_raw: number }) =>
    request<Record<string, unknown>>("/review/holding/add-row", {
      method: "POST",
      body: JSON.stringify(payload),
    }).then((r) => { notifyDataChanged(); return r; }),
  deleteHoldingRows: (payload: { row_ids: number[]; security_review_row_id: number }) =>
    request<Record<string, unknown>>("/review/holding/delete-rows", {
      method: "POST",
      body: JSON.stringify(payload),
    }).then((r) => { notifyDataChanged(); return r; }),
  restoreHoldingRows: (payload: { row_ids: number[]; security_review_row_id: number }) =>
    request<Record<string, unknown>>("/review/holding/restore-rows", {
      method: "POST",
      body: JSON.stringify(payload),
    }).then((r) => { notifyDataChanged(); return r; }),
  lockCells: (reviewTable: string, cells: Array<{ row_id: number; column: string }>) =>
    request<{ locked: Array<{ row_id: number; column: string }>; denied: Array<{ row_id: number; column: string; locked_by: string }> }>("/review/lock-cells", {
      method: "POST",
      body: JSON.stringify({ review_table: reviewTable, cells }),
    }),
  unlockCells: (reviewTable: string, cells: Array<{ row_id: number; column: string }>) =>
    request<{ released: Array<{ row_id: number; column: string }> }>("/review/unlock-cells", {
      method: "POST",
      body: JSON.stringify({ review_table: reviewTable, cells }),
    }),
  getCellLocks: (reviewTable: string) =>
    request<Record<string, string>>(
      `/review/locks?review_table=${encodeURIComponent(reviewTable)}`,
    ),
  getEditedCells: (reviewTable: string, rowId: number, options?: RequestOptions) =>
    request<Record<string, unknown>>(
      `/review/edited-cells?review_table=${encodeURIComponent(reviewTable)}&row_id=${rowId}`,
      options,
    ),
  getRowDiff: (reviewTable: string, rowId: number, options?: RequestOptions) =>
    request<Record<string, unknown>>(
      `/review/row-diff?review_table=${encodeURIComponent(reviewTable)}&row_id=${rowId}`,
      options,
    ),
  validateDataset: (payload: WorkflowActionRequest) =>
    request<WorkflowValidationResponse>("/workflow/validate", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  resetWorkbench: () =>
    request<Record<string, unknown>>("/workflow/reset-workbench", {
      method: "POST",
      body: JSON.stringify({ notes: "Reset reviewer workbench from UI" }),
    }),
  launchPipelineForDate: (payload: LoadDateRequest) =>
    request<LoadDateLaunchResponse>("/workflow/load-date/launch", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  loadPipelineForDate: (payload: LoadDateRequest) =>
    request<Record<string, unknown>>("/workflow/load-date", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getPipelineExecutionStatus: (
    runIds: string[],
    relations?: Array<{ runId: string; relation: string }>,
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
    return request<PipelineExecutionStatusResponse>(`/workflow/execution-status?${params.toString()}`, options);
  },
  resetLegacy: () =>
    request<Record<string, unknown>>("/workflow/reset-legacy", {
      method: "POST",
      body: JSON.stringify({ notes: "Reset legacy runs from UI" }),
    }),
  getActiveDate: () =>
    request<{ active_capture_date: string | null }>("/workflow/active-date"),
  getDataProfile: (datasetCode: string) =>
    request<DatasetProfile>(`/datasets/data-profile/${datasetCode}`),
  getDatasetList: () =>
    request<DatasetConfig[]>("/datasets/datasets"),
  getAssetState: (pipelineCode: string, options?: RequestOptions) =>
    request<PipelineAssetState>(`/datasets/asset-state/${encodeURIComponent(pipelineCode)}`, options),
  getDbtModels: (pipelineCode: string) =>
    request<Array<{ name: string; sql: string }>>(`/datasets/dbt-models/${pipelineCode}`),
  getDbtTests: (pipelineCode: string) =>
    request<Array<{ name: string; model: string; column: string; test_type: string; severity: string; sql: string }>>(`/datasets/dbt-tests/${pipelineCode}`),
  getFailures: (runId: string) => request<Array<Record<string, unknown>>>(`/failures/runs/${runId}`),
  getLineage: (rowHash: string, runId?: string, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(
      `/lineage/${rowHash}${runId ? `?run_id=${encodeURIComponent(runId)}` : ""}`,
      options,
    ),
  getReviewDataIssues: (datasetCode: string, runId: string, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(`/queries/review/${datasetCode}/${runId}/bad-data-rows`, options),
  getReviewEditedCells: (datasetCode: string, runId: string, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(`/queries/review/${datasetCode}/${runId}/edited-cells`, options),
  getShareholderBreakdown: (securityReviewRowId: number, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(
      `/queries/security/${securityReviewRowId}/shareholder-breakdown`,
      options,
    ),
  getSecurityHolderValuations: (securityReviewRowId: number, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(
      `/queries/security/${securityReviewRowId}/holder-valuations`,
      options,
    ),
  getHoldingPeerHolders: (holdingReviewRowId: number, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(
      `/queries/holding/${holdingReviewRowId}/peer-holders`,
      options,
    ),
  getFilerPortfolioSnapshot: (holdingReviewRowId: number, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(
      `/queries/holding/${holdingReviewRowId}/filer-portfolio`,
      options,
    ),
  getFilerWeightBands: (holdingReviewRowId: number, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(
      `/queries/holding/${holdingReviewRowId}/filer-weight-bands`,
      options,
    ),
  getSecurityHoldings: (securityReviewRowId: number, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(
      `/queries/security/${securityReviewRowId}/holdings`,
      options,
    ),
  getRowMeta: (reviewTable: string, rowId: number, rowHash?: string, options?: RequestOptions) => {
    const params = new URLSearchParams({ review_table: reviewTable, row_id: String(rowId) });
    if (rowHash) params.set("row_hash", rowHash);
    return request<{ diff: Record<string, unknown>; lineage: Array<Record<string, unknown>> }>(
      `/review/row-meta?${params.toString()}`,
      options,
    );
  },
  validateWorkspace: (payload: { business_date: string; run_id?: string; actor?: string; notes?: string }) =>
    request<Record<string, unknown>>("/workflow/validate-workspace", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getCalendarDays: (calendarCode: string, year?: number, options?: RequestOptions) => {
    const params = new URLSearchParams();
    if (year) params.set("year", String(year));
    return request<Array<{ date: string; is_business_day: boolean; day_type: string; holiday_name: string | null }>>(
      `/workflow/calendar/${calendarCode}?${params.toString()}`, options,
    );
  },
  captureSources: (payload: { pipeline_code: string; dataset_code: string; business_date: string; actor: string }) =>
    request<Record<string, unknown>>("/workflow/capture-sources", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  deleteSourceFiles: (payload: { pipeline_code: string; dataset_code: string; business_date: string; actor: string }) =>
    request<Record<string, unknown>>("/workflow/delete-source-files", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getAuditDates: (options?: RequestOptions) =>
    request<AuditDateEntry[]>("/audit/dates", options),
  getAuditBundles: (businessDate: string, options?: RequestOptions) =>
    request<AuditBundleSummary[]>(`/audit/bundles/${businessDate}`, options),
  deleteExportFiles: (businessDate: string) =>
    request<{ business_date: string; deleted_files: number }>(`/audit/bundles/${businessDate}`, { method: "DELETE" }).then((r) => { notifyDataChanged(); return r; }),
  getAuditManifest: (businessDate: string, runId: string, options?: RequestOptions) =>
    request<Record<string, unknown>>(`/audit/bundles/${businessDate}/${runId}/manifest`, options),
  getPipelineMetrics: (runId: string, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(`/audit/pipeline-metrics/${runId}`, options),
  getPipelineSteps: (runId: string, options?: RequestOptions) =>
    request<PipelineStepRun[]>(`/audit/pipeline-steps/${runId}`, options),
  getWorkflowEvents: (runId: string, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(`/audit/workflow-events/${runId}`, options),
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
    }>(`/audit/run-lineage/${runId}${datasetCode ? `?dataset_code=${encodeURIComponent(datasetCode)}` : ""}`, options),
  askRunStream: (runId: string, question: string, pipelineCode?: string, conversationId?: string) => {
    return fetch(`${API_BASE_URL}/ai/ask`, {
      method: "POST",
      credentials: "include",
      headers: { "Content-Type": "application/json", "X-Dagflow-Session": SESSION_ID },
      body: JSON.stringify({ run_id: runId, question, pipeline_code: pipelineCode, conversation_id: conversationId }),
    });
  },
  getAiConversations: () =>
    request<Array<Record<string, unknown>>>("/ai/conversations"),
  getAiMessages: (conversationId: string) =>
    request<Array<Record<string, unknown>>>(`/ai/conversations/${conversationId}/messages`),
  deleteAiConversation: (conversationId: string) =>
    request<Record<string, unknown>>(`/ai/conversations/${conversationId}`, { method: "DELETE" }),
  renameAiConversation: (conversationId: string, title: string) =>
    request<Record<string, unknown>>(`/ai/conversations/${conversationId}/title`, { method: "POST", body: JSON.stringify({ title }) }),
  getRowActionCounts: (runId: string, datasetCode?: string, options?: RequestOptions) =>
    request<{ pending: number; corrected: number; superseded: number; created: number; deleted: number; restored: number; valid: number; invalid: number }>(`/audit/row-action-counts/${runId}${datasetCode ? `?dataset_code=${encodeURIComponent(datasetCode)}` : ""}`, options),
  getRowActionHistory: (runId: string, reviewTable: string, rowId: number, options?: RequestOptions) =>
    request<Array<Record<string, unknown>>>(`/audit/row-action-history/${runId}/${encodeURIComponent(reviewTable)}/${rowId}`, options),
  getReviewActionsPage: (runId: string, status: string, limit = 500, offset = 0, datasetCode?: string, options?: RequestOptions) =>
    request<AuditArtifactPage>(`/audit/review-actions/${runId}?status=${encodeURIComponent(status)}&limit=${limit}&offset=${offset}${datasetCode ? `&dataset_code=${encodeURIComponent(datasetCode)}` : ""}`, options),
  getReviewChangeReport: (runId: string, status = "all", limit = 10, offset = 0, datasetCode?: string, options?: RequestOptions) =>
    request<{
      run_id: string;
      status_filter: string;
      dataset_code?: string | null;
      offset: number;
      limit: number;
      total_row_count: number;
      rows: Array<Record<string, unknown>>;
    }>(`/audit/review-change-report/${runId}?status=${encodeURIComponent(status)}&limit=${limit}&offset=${offset}${datasetCode ? `&dataset_code=${encodeURIComponent(datasetCode)}` : ""}`, options),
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
      `/audit/bundles/${businessDate}/${runId}/artifact/${encodeURIComponent(artifactKey)}?${params.toString()}`,
      options,
    );
  },
  listWorkbenchSchemas: (options?: RequestOptions) =>
    request<WorkbenchSchema[]>("/workbench/schemas", options),
  listWorkbenchTables: (schema: string, options?: RequestOptions) =>
    request<WorkbenchTable[]>(`/workbench/tables?schema=${encodeURIComponent(schema)}`, options),
  listWorkbenchColumns: (schema: string, table: string, options?: RequestOptions) =>
    request<WorkbenchColumn[]>(
      `/workbench/columns?schema=${encodeURIComponent(schema)}&table=${encodeURIComponent(table)}`,
      options,
    ),
  executeWorkbenchQuery: (sql: string, limit = 500, options?: RequestOptions) =>
    request<WorkbenchQueryResult>("/workbench/execute", {
      method: "POST",
      body: JSON.stringify({ sql, limit }),
      ...options,
    }),
  login: (username: string) =>
    request<{ token: string; username: string; display_name: string }>("/auth/login", {
      method: "POST",
      body: JSON.stringify({ username }),
    }),
  logout: () =>
    request<Record<string, unknown>>("/auth/logout", { method: "POST" }),
  me: () =>
    request<{ username: string; display_name: string }>("/auth/me"),
};

export const dagsterBaseUrl =
  import.meta.env.VITE_DAGSTER_BASE_URL ?? "http://localhost:3001";
