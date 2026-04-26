export type WarehouseView = "securities" | "holdings" | "changes" | "evidence" | "timeseries" | "history";
export type WarehouseSortDir = "asc" | "desc";

export interface WarehouseState {
  pipelineCode: string;
  view: WarehouseView;
  selectedDate: string;
  versionFilter: string;
  searchText: string;
  pageSize: number;
  offset: number;
  sortBy: string;
  sortDir: WarehouseSortDir;
  changeTable: "securities" | "holdings";
  evidenceArtifact: string;
  evidenceRunId: string;
  tsTicker: string;
  tsColumn: string;
  histTicker: string;
}

const VIEWS = new Set<WarehouseView>(["securities", "holdings", "changes", "evidence", "timeseries", "history"]);
const SORT_DIRS = new Set<WarehouseSortDir>(["asc", "desc"]);

export function defaultWarehouseState(pipelineCode = ""): WarehouseState {
  return {
    pipelineCode,
    view: "securities",
    selectedDate: "",
    versionFilter: "",
    searchText: "",
    pageSize: 100,
    offset: 0,
    sortBy: "ticker",
    sortDir: "asc",
    changeTable: "securities",
    evidenceArtifact: "change_log",
    evidenceRunId: "",
    tsTicker: "",
    tsColumn: "shares_outstanding_raw",
    histTicker: "",
  };
}

function intParam(value: string | null, fallback: number, min: number, max: number): number {
  const parsed = Number.parseInt(value ?? "", 10);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.min(max, Math.max(min, parsed));
}

export function parseWarehouseState(search: string, fallbackPipelineCode = ""): WarehouseState {
  const params = new URLSearchParams(search);
  const state = defaultWarehouseState(fallbackPipelineCode);
  const view = params.get("wh_view") as WarehouseView | null;
  const sortDir = params.get("wh_sort_dir") as WarehouseSortDir | null;
  const changeTable = params.get("wh_change_table");

  return {
    ...state,
    pipelineCode: params.get("wh_pipeline") || state.pipelineCode,
    view: view && VIEWS.has(view) ? view : state.view,
    selectedDate: params.get("wh_date") || state.selectedDate,
    versionFilter: params.get("wh_version") || state.versionFilter,
    searchText: params.get("wh_search") || state.searchText,
    pageSize: intParam(params.get("wh_limit"), state.pageSize, 25, 5000),
    offset: intParam(params.get("wh_offset"), state.offset, 0, 1_000_000_000),
    sortBy: params.get("wh_sort") || state.sortBy,
    sortDir: sortDir && SORT_DIRS.has(sortDir) ? sortDir : state.sortDir,
    changeTable: changeTable === "holdings" ? "holdings" : state.changeTable,
    evidenceArtifact: params.get("wh_artifact") || state.evidenceArtifact,
    evidenceRunId: params.get("wh_run") || state.evidenceRunId,
    tsTicker: params.get("wh_ts_ticker") || state.tsTicker,
    tsColumn: params.get("wh_ts_column") || state.tsColumn,
    histTicker: params.get("wh_hist_ticker") || state.histTicker,
  };
}

export function warehouseStateToSearch(state: WarehouseState): string {
  const params = new URLSearchParams();
  params.set("page", "warehouse");
  if (state.pipelineCode) params.set("wh_pipeline", state.pipelineCode);
  params.set("wh_view", state.view);
  if (state.selectedDate) params.set("wh_date", state.selectedDate);
  if (state.versionFilter) params.set("wh_version", state.versionFilter);
  if (state.searchText) params.set("wh_search", state.searchText);
  if (state.pageSize !== 100) params.set("wh_limit", String(state.pageSize));
  if (state.offset > 0) params.set("wh_offset", String(state.offset));
  if (state.sortBy) params.set("wh_sort", state.sortBy);
  if (state.sortDir !== "asc") params.set("wh_sort_dir", state.sortDir);
  if (state.changeTable !== "securities") params.set("wh_change_table", state.changeTable);
  if (state.evidenceArtifact !== "change_log") params.set("wh_artifact", state.evidenceArtifact);
  if (state.evidenceRunId) params.set("wh_run", state.evidenceRunId);
  if (state.tsTicker) params.set("wh_ts_ticker", state.tsTicker);
  if (state.tsColumn !== "shares_outstanding_raw") params.set("wh_ts_column", state.tsColumn);
  if (state.histTicker) params.set("wh_hist_ticker", state.histTicker);
  return params.toString();
}

export function formatCellValue(value: unknown): string {
  if (value === null || value === undefined) return "";
  if (typeof value === "number") return String(value);
  if (typeof value === "boolean") return value ? "true" : "false";
  if (Array.isArray(value) || typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function csvEscape(value: unknown): string {
  const text = formatCellValue(value);
  if (/[",\n\r]/.test(text)) return `"${text.replace(/"/g, '""')}"`;
  return text;
}

export function rowsToCsv(rows: Array<Record<string, unknown>>, columns?: string[]): string {
  const header = columns?.length ? columns : Array.from(new Set(rows.flatMap((row) => Object.keys(row))));
  const lines = [header.map(csvEscape).join(",")];
  for (const row of rows) {
    lines.push(header.map((column) => csvEscape(row[column])).join(","));
  }
  return lines.join("\n");
}

export function downloadCsv(filename: string, csv: string): void {
  const blob = new Blob([csv], { type: "text/csv;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = filename;
  anchor.click();
  URL.revokeObjectURL(url);
}
