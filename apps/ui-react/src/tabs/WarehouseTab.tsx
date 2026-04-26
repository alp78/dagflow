import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { WorkflowManifest } from "@dagflow/shared-types";
import { api, type WarehouseCatalogResponse, type WarehouseDateEntry, type WarehouseTableType } from "../api";
import {
  defaultWarehouseState,
  downloadCsv,
  parseWarehouseState,
  rowsToCsv,
  warehouseStateToSearch,
  type WarehouseState,
  type WarehouseView,
} from "./warehouseUtils";

const NUM_COLS = new Set([
  "shares_outstanding_raw", "free_float_pct_raw", "investability_factor_raw",
  "free_float_shares", "investable_shares", "review_materiality_score",
  "shares_held_raw", "reviewed_market_value_raw", "holding_pct_of_outstanding",
  "derived_price_per_share", "portfolio_weight", "security_count", "version_row_count",
  "original_shares", "reviewed_shares", "original_ff", "reviewed_ff",
  "manual_edit_count", "changed_field_count", "value", "row_count", "levels_required",
  "levels_completed", "level_number",
]);

const TS_COLUMNS = [
  { value: "shares_outstanding_raw", label: "Shares Outstanding" },
  { value: "free_float_pct_raw", label: "Free Float %" },
  { value: "investability_factor_raw", label: "Investability Factor" },
  { value: "free_float_shares", label: "Free Float Shares" },
  { value: "investable_shares", label: "Investable Shares" },
  { value: "review_materiality_score", label: "Materiality Score" },
];

const EVIDENCE_LABELS: Record<string, string> = {
  pipeline_runs: "Pipeline Runs",
  pipeline_steps: "Pipeline Steps",
  change_log: "Change Log",
  approval_requests: "Approval Requests",
  approval_decisions: "Approval Decisions",
  data_quality_issues: "Data Quality Issues",
  export_bundles: "Export Bundles",
};

const EVIDENCE_DEFAULT_SORT: Record<string, string> = {
  pipeline_runs: "recorded_at",
  pipeline_steps: "recorded_at",
  change_log: "changed_at",
  approval_requests: "recorded_at",
  approval_decisions: "decided_at",
  data_quality_issues: "detected_at",
  export_bundles: "exported_at",
};

type SavedFilter = {
  id: string;
  name: string;
  state: WarehouseState;
};

function fmt(v: unknown): string {
  if (v === null || v === undefined || v === "") return "-";
  if (typeof v === "number") {
    if (Math.abs(v) >= 1e6) return v.toLocaleString(undefined, { maximumFractionDigits: 0 });
    if (Math.abs(v) >= 1) return v.toLocaleString(undefined, { maximumFractionDigits: 4 });
    return v.toLocaleString(undefined, { maximumFractionDigits: 6 });
  }
  if (typeof v === "boolean") return v ? "Yes" : "No";
  if (Array.isArray(v)) return `${v.length} items`;
  if (typeof v === "object") return JSON.stringify(v).slice(0, 60);
  const s = String(v);
  if (s.length > 40) return s.slice(0, 38) + "...";
  return s;
}

function pctDelta(orig: number | null, rev: number | null): string {
  if (!orig || !rev || orig === rev) return "";
  const d = ((rev - orig) / Math.abs(orig)) * 100;
  return d > 0 ? `+${d.toFixed(2)}%` : `${d.toFixed(2)}%`;
}

function labelForColumn(column: string): string {
  return column.replace(/_/g, " ");
}

function VersionBadge({ src }: { src: string }) {
  return <span className={`wh-badge wh-badge--${src}`}>{src}</span>;
}

function defaultSort(view: WarehouseView, changeTable: WarehouseTableType, artifact: string): Pick<WarehouseState, "sortBy" | "sortDir"> {
  if (view === "securities") return { sortBy: "ticker", sortDir: "asc" };
  if (view === "holdings") return { sortBy: "security_identifier", sortDir: "asc" };
  if (view === "changes") return { sortBy: "business_date", sortDir: "desc" };
  if (view === "evidence") return { sortBy: EVIDENCE_DEFAULT_SORT[artifact] ?? "id", sortDir: "desc" };
  if (changeTable === "holdings") return { sortBy: "security_identifier", sortDir: "asc" };
  return { sortBy: "business_date", sortDir: "asc" };
}

function loadSavedFilters(): SavedFilter[] {
  try {
    const raw = localStorage.getItem("dagflow.warehouse.savedFilters");
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

function storeSavedFilters(filters: SavedFilter[]) {
  try {
    localStorage.setItem("dagflow.warehouse.savedFilters", JSON.stringify(filters));
  } catch {
    // localStorage can be unavailable in private or locked-down contexts.
  }
}

function renderDetailValue(value: unknown) {
  if (Array.isArray(value)) {
    return (
      <pre className="wh-detail-json">
        {JSON.stringify(value, null, 2)}
      </pre>
    );
  }
  if (value && typeof value === "object") {
    return (
      <pre className="wh-detail-json">
        {JSON.stringify(value, null, 2)}
      </pre>
    );
  }
  return fmt(value);
}

export function WarehouseTab({ workflows }: { workflows: WorkflowManifest[] }) {
  const pipelineCodes = useMemo(() => workflows.map((w) => w.pipeline_codes[0]).filter(Boolean), [workflows]);
  const pipelineKey = pipelineCodes.join(",");
  const [state, setState] = useState<WarehouseState>(() =>
    parseWarehouseState(typeof window === "undefined" ? "" : window.location.search, pipelineCodes[0] ?? ""),
  );
  const [catalog, setCatalog] = useState<WarehouseCatalogResponse | null>(null);
  const [catalogError, setCatalogError] = useState("");
  const [rows, setRows] = useState<Array<Record<string, unknown>>>([]);
  const [columns, setColumns] = useState<string[]>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [savedFilters, setSavedFilters] = useState<SavedFilter[]>(loadSavedFilters);

  const [tsData, setTsData] = useState<Array<{ business_date: string; version_source: string; value: number | null }>>([]);
  const [histRows, setHistRows] = useState<Array<Record<string, unknown>>>([]);
  const [detailRow, setDetailRow] = useState<Record<string, unknown> | null>(null);

  const searchRef = useRef<HTMLInputElement>(null);

  const selectedPipeline = catalog?.pipelines.find((p) => p.pipeline_code === state.pipelineCode);
  const supportedPipelines = catalog?.pipelines.filter((p) => p.supported) ?? [];
  const dates: WarehouseDateEntry[] = selectedPipeline?.available_dates ?? [];
  const auditArtifacts = catalog?.audit_tables.map((table) => table.artifact) ?? Object.keys(EVIDENCE_LABELS);

  const hasTable = useCallback((tableType: WarehouseTableType) => {
    return Boolean(selectedPipeline?.tables.some((table) => table.table_type === tableType));
  }, [selectedPipeline]);

  const patchState = useCallback((patch: Partial<WarehouseState>, resetPage = true) => {
    setState((prev) => ({
      ...prev,
      ...patch,
      offset: resetPage ? 0 : (patch.offset ?? prev.offset),
    }));
  }, []);

  useEffect(() => {
    let cancelled = false;
    setCatalogError("");
    api.getWarehouseCatalog(pipelineCodes).then((nextCatalog) => {
      if (cancelled) return;
      setCatalog(nextCatalog);
      setState((prev) => {
        const current = nextCatalog.pipelines.find((p) => p.pipeline_code === prev.pipelineCode);
        const fallback = nextCatalog.pipelines.find((p) => p.supported);
        const chosen = current?.supported ? current : fallback;
        if (!chosen) return prev;
        return {
          ...prev,
          pipelineCode: chosen.pipeline_code,
          selectedDate: prev.selectedDate || chosen.available_dates[0]?.business_date || "",
        };
      });
    }).catch((err) => {
      if (!cancelled) setCatalogError(err instanceof Error ? err.message : "Failed to load warehouse catalog");
    });
    return () => {
      cancelled = true;
    };
  }, [pipelineKey]);

  useEffect(() => {
    if (typeof window === "undefined") return;
    const search = warehouseStateToSearch(state);
    const nextUrl = `${window.location.pathname}?${search}${window.location.hash}`;
    window.history.replaceState(null, "", nextUrl);
  }, [state]);

  const fetchPage = useCallback(async () => {
    if (!state.pipelineCode || state.view === "timeseries" || state.view === "history") return;
    if (selectedPipeline && !selectedPipeline.supported && state.view !== "evidence") {
      setRows([]);
      setColumns([]);
      setTotal(0);
      setError(selectedPipeline.warnings[0] ?? "No supported warehouse tables for this workflow.");
      return;
    }

    setLoading(true);
    setError("");
    try {
      let res;
      if (state.view === "securities") {
        res = await api.getWarehouseSecurities({
          pipeline_code: state.pipelineCode,
          business_date: state.selectedDate || undefined,
          version_source: state.versionFilter,
          ticker: state.searchText,
          limit: state.pageSize,
          offset: state.offset,
          sort_by: state.sortBy,
          sort_dir: state.sortDir,
        });
      } else if (state.view === "holdings") {
        res = await api.getWarehouseHoldings({
          pipeline_code: state.pipelineCode,
          business_date: state.selectedDate || undefined,
          version_source: state.versionFilter,
          security_identifier: state.searchText,
          limit: state.pageSize,
          offset: state.offset,
          sort_by: state.sortBy,
          sort_dir: state.sortDir,
        });
      } else if (state.view === "changes") {
        res = await api.getWarehouseChanges({
          pipeline_code: state.pipelineCode,
          table_type: state.changeTable,
          business_date: state.selectedDate || undefined,
          search: state.searchText,
          limit: state.pageSize,
          offset: state.offset,
          sort_by: state.sortBy,
          sort_dir: state.sortDir,
        });
      } else {
        res = await api.getWarehouseEvidence({
          pipeline_code: state.pipelineCode,
          artifact: state.evidenceArtifact,
          business_date: state.selectedDate || undefined,
          run_id: state.evidenceRunId,
          search: state.searchText,
          limit: state.pageSize,
          offset: state.offset,
          sort_by: state.sortBy,
          sort_dir: state.sortDir,
        });
      }
      setRows(res.rows);
      setTotal(res.total);
      setColumns(res.columns ?? []);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Query failed");
      setRows([]);
      setColumns([]);
      setTotal(0);
    } finally {
      setLoading(false);
    }
  }, [selectedPipeline, state]);

  useEffect(() => {
    void fetchPage();
  }, [fetchPage]);

  const fetchTimeseries = useCallback(async (ticker = state.tsTicker, column = state.tsColumn) => {
    if (!ticker || !state.pipelineCode) return;
    setLoading(true);
    setError("");
    try {
      const res = await api.getWarehouseTimeseries(ticker, state.pipelineCode, column);
      setTsData(res.points);
    } catch (e) {
      setTsData([]);
      setError(e instanceof Error ? e.message : "Time series query failed");
    } finally {
      setLoading(false);
    }
  }, [state.pipelineCode, state.tsColumn, state.tsTicker]);

  const fetchHistory = useCallback(async (ticker = state.histTicker) => {
    if (!ticker || !state.pipelineCode) return;
    setLoading(true);
    setError("");
    try {
      const res = await api.getWarehouseHistory(ticker, state.pipelineCode);
      setHistRows(res);
    } catch (e) {
      setHistRows([]);
      setError(e instanceof Error ? e.message : "History query failed");
    } finally {
      setLoading(false);
    }
  }, [state.histTicker, state.pipelineCode]);

  function changeView(nextView: WarehouseView) {
    const nextSort = defaultSort(nextView, state.changeTable, state.evidenceArtifact);
    patchState({ view: nextView, ...nextSort });
  }

  function changePipeline(nextPipeline: string) {
    const nextEntry = catalog?.pipelines.find((p) => p.pipeline_code === nextPipeline);
    const nextSort = defaultSort(state.view, state.changeTable, state.evidenceArtifact);
    patchState({
      pipelineCode: nextPipeline,
      selectedDate: nextEntry?.available_dates[0]?.business_date ?? "",
      ...nextSort,
    });
    setRows([]);
    setHistRows([]);
    setTsData([]);
  }

  function changeEvidenceArtifact(artifact: string) {
    patchState({
      evidenceArtifact: artifact,
      sortBy: EVIDENCE_DEFAULT_SORT[artifact] ?? "id",
      sortDir: "desc",
    });
  }

  function changeChangeTable(table: WarehouseTableType) {
    patchState({
      changeTable: table,
      sortBy: "business_date",
      sortDir: "desc",
    });
  }

  function sortByColumn(column: string) {
    const nextDir = state.sortBy === column && state.sortDir === "asc" ? "desc" : "asc";
    patchState({ sortBy: column, sortDir: nextDir });
  }

  function openTickerHistory(ticker: string) {
    patchState({ view: "history", histTicker: ticker }, false);
    void fetchHistory(ticker);
  }

  function openTickerTimeseries(ticker: string) {
    patchState({ view: "timeseries", tsTicker: ticker }, false);
    void fetchTimeseries(ticker, state.tsColumn);
  }

  function saveCurrentFilter() {
    const name = window.prompt("Filter name", `${state.view} ${state.selectedDate || "all dates"}`);
    if (!name) return;
    const next = [
      ...savedFilters.filter((filter) => filter.name !== name),
      { id: crypto.randomUUID(), name, state },
    ];
    setSavedFilters(next);
    storeSavedFilters(next);
  }

  function applySavedFilter(id: string) {
    const filter = savedFilters.find((item) => item.id === id);
    if (filter) setState({ ...filter.state, offset: 0 });
  }

  function deleteSavedFilter() {
    const name = window.prompt("Delete saved filter");
    if (!name) return;
    const next = savedFilters.filter((filter) => filter.name !== name);
    setSavedFilters(next);
    storeSavedFilters(next);
  }

  function exportCurrentRows() {
    const csv = rowsToCsv(state.view === "history" ? histRows : rows, activeColumns);
    const stamp = new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-");
    downloadCsv(`warehouse-${state.view}-${stamp}.csv`, csv);
  }

  const secCols = ["business_date", "ticker", "cik", "issuer_name", "exchange", "shares_outstanding_raw",
    "free_float_pct_raw", "investability_factor_raw", "free_float_shares",
    "investable_shares", "version_source", "is_current", "approval_state"];
  const hldCols = ["business_date", "security_identifier", "filer_name", "filer_cik", "shares_held_raw",
    "reviewed_market_value_raw", "holding_pct_of_outstanding", "portfolio_weight",
    "is_deleted", "version_source", "is_current", "approval_state"];
  const histCols = ["business_date", "version_source", "shares_outstanding_raw",
    "free_float_pct_raw", "investability_factor_raw", "free_float_shares",
    "approval_state", "is_current", "valid_from", "valid_to", "run_id"];
  const fallbackChangeCols = ["table_name", "operation", "business_date", "business_key", "changed_field_count",
    "changed_fields_summary", "approval_state", "manual_edit_count", "review_run_id", "reviewed_at"];

  const activeColumns = state.view === "securities" ? secCols
    : state.view === "holdings" ? hldCols
      : state.view === "changes" ? (columns.length ? columns : fallbackChangeCols)
        : state.view === "evidence" ? columns
          : state.view === "history" ? histCols
            : [];

  const displayRows = state.view === "history" ? histRows : rows;
  const pageEnd = Math.min(state.offset + state.pageSize, total);
  const canPrev = state.offset > 0;
  const canNext = pageEnd < total;
  const selectedWorkflowLabel = workflows.find((w) => w.pipeline_codes[0] === state.pipelineCode)?.display_label ?? state.pipelineCode;

  return (
    <div className="wh-tab">
      <div className="wh-header">
        <h2 className="wh-title">Data Warehouse</h2>
        <select className="wh-pipeline-select" value={state.pipelineCode} onChange={(e) => changePipeline(e.target.value)}>
          {(catalog?.pipelines ?? pipelineCodes.map((code) => ({ pipeline_code: code, supported: true, tables: [], warnings: [] }))).map((pipeline) => {
            const label = workflows.find((w) => w.pipeline_codes[0] === pipeline.pipeline_code)?.display_label ?? pipeline.pipeline_code;
            return (
              <option key={pipeline.pipeline_code} value={pipeline.pipeline_code}>
                {label}{pipeline.supported ? "" : " (no warehouse tables)"}
              </option>
            );
          })}
        </select>
        <span className="wh-subtitle">
          {selectedPipeline?.supported
            ? `${dates.length} business dates - ${selectedWorkflowLabel}`
            : state.view === "evidence" ? `Audit evidence - ${selectedWorkflowLabel}` : "No warehouse data"}
        </span>
      </div>

      <div className="wh-toolbar">
        <div className="wh-view-tabs">
          {([
            ["securities", "Securities"],
            ["holdings", "Holdings"],
            ["changes", "Changes"],
            ["evidence", "Audit Evidence"],
            ["timeseries", "Time Series"],
            ["history", "Version History"],
          ] as [WarehouseView, string][]).map(([v, label]) => (
            <button
              key={v}
              className={`wh-view-tab${state.view === v ? " wh-view-tab--active" : ""}`}
              onClick={() => changeView(v)}
              disabled={(v === "securities" && !hasTable("securities")) || (v === "holdings" && !hasTable("holdings"))}
              type="button"
            >{label}</button>
          ))}
        </div>

        <div className="wh-saved-row">
          <select className="wh-filter-select" defaultValue="" onChange={(e) => { applySavedFilter(e.target.value); e.currentTarget.value = ""; }}>
            <option value="">Saved filters</option>
            {savedFilters.map((filter) => <option key={filter.id} value={filter.id}>{filter.name}</option>)}
          </select>
          <button className="wh-filter-btn wh-filter-btn--secondary" onClick={saveCurrentFilter} type="button">Save Filter</button>
          {savedFilters.length > 0 && (
            <button className="wh-filter-btn wh-filter-btn--secondary" onClick={deleteSavedFilter} type="button">Delete</button>
          )}
        </div>

        {(state.view === "securities" || state.view === "holdings" || state.view === "changes" || state.view === "evidence") && (
          <div className="wh-filters">
            <div className="wh-filter-group">
              <label className="wh-filter-label">Date</label>
              <select className="wh-filter-select" value={state.selectedDate} onChange={(e) => patchState({ selectedDate: e.target.value })}>
                <option value="">All dates</option>
                {dates.map((d) => (
                  <option key={d.business_date} value={d.business_date}>
                    {d.business_date} ({d.security_count})
                  </option>
                ))}
              </select>
            </div>

            {(state.view === "securities" || state.view === "holdings") && (
              <div className="wh-filter-group">
                <label className="wh-filter-label">Version</label>
                <select className="wh-filter-select" value={state.versionFilter} onChange={(e) => patchState({ versionFilter: e.target.value })}>
                  <option value="">All</option>
                  <option value="ingestion">Ingestion</option>
                  <option value="review">Review</option>
                </select>
              </div>
            )}

            {state.view === "changes" && (
              <div className="wh-filter-group">
                <label className="wh-filter-label">Table</label>
                <select className="wh-filter-select" value={state.changeTable} onChange={(e) => changeChangeTable(e.target.value as WarehouseTableType)}>
                  <option value="securities" disabled={!hasTable("securities")}>Securities</option>
                  <option value="holdings" disabled={!hasTable("holdings")}>Holdings</option>
                </select>
              </div>
            )}

            {state.view === "evidence" && (
              <>
                <div className="wh-filter-group">
                  <label className="wh-filter-label">Artifact</label>
                  <select className="wh-filter-select" value={state.evidenceArtifact} onChange={(e) => changeEvidenceArtifact(e.target.value)}>
                    {auditArtifacts.map((artifact) => (
                      <option key={artifact} value={artifact}>{EVIDENCE_LABELS[artifact] ?? artifact}</option>
                    ))}
                  </select>
                </div>
                <div className="wh-filter-group">
                  <label className="wh-filter-label">Run ID</label>
                  <input
                    className="wh-filter-input wh-filter-input--wide"
                    value={state.evidenceRunId}
                    onChange={(e) => patchState({ evidenceRunId: e.target.value })}
                    onKeyDown={(e) => e.key === "Enter" && fetchPage()}
                  />
                </div>
              </>
            )}

            <div className="wh-filter-group">
              <label className="wh-filter-label">Search</label>
              <input
                ref={searchRef}
                className="wh-filter-input"
                placeholder={state.view === "holdings" ? "Security, filer..." : state.view === "evidence" ? "Evidence..." : "Ticker..."}
                value={state.searchText}
                onChange={(e) => patchState({ searchText: e.target.value })}
                onKeyDown={(e) => e.key === "Enter" && fetchPage()}
              />
            </div>

            <div className="wh-filter-group">
              <label className="wh-filter-label">Page Size</label>
              <select className="wh-filter-select" value={state.pageSize} onChange={(e) => patchState({ pageSize: Number(e.target.value) })}>
                {[50, 100, 250, 500, 1000].map((size) => <option key={size} value={size}>{size}</option>)}
              </select>
            </div>

            <button className="wh-filter-btn" onClick={fetchPage} type="button">Query</button>
            <button className="wh-filter-btn wh-filter-btn--secondary" onClick={exportCurrentRows} disabled={displayRows.length === 0} type="button">Export CSV</button>
            <span className="wh-filter-count">{total.toLocaleString()} rows</span>
          </div>
        )}

        {state.view === "timeseries" && (
          <div className="wh-filters">
            <div className="wh-filter-group">
              <label className="wh-filter-label">Ticker</label>
              <input className="wh-filter-input" value={state.tsTicker}
                onChange={(e) => patchState({ tsTicker: e.target.value.toUpperCase() }, false)}
                onKeyDown={(e) => e.key === "Enter" && fetchTimeseries()}
                placeholder="e.g. AAPL" />
            </div>
            <div className="wh-filter-group">
              <label className="wh-filter-label">Column</label>
              <select className="wh-filter-select" value={state.tsColumn} onChange={(e) => patchState({ tsColumn: e.target.value }, false)}>
                {TS_COLUMNS.map((c) => <option key={c.value} value={c.value}>{c.label}</option>)}
              </select>
            </div>
            <button className="wh-filter-btn" onClick={() => fetchTimeseries()} type="button">Load</button>
          </div>
        )}

        {state.view === "history" && (
          <div className="wh-filters">
            <div className="wh-filter-group">
              <label className="wh-filter-label">Ticker</label>
              <input className="wh-filter-input" value={state.histTicker}
                onChange={(e) => patchState({ histTicker: e.target.value.toUpperCase() }, false)}
                onKeyDown={(e) => e.key === "Enter" && fetchHistory()}
                placeholder="e.g. NVDA" />
            </div>
            <button className="wh-filter-btn" onClick={() => fetchHistory()} type="button">Load</button>
            <button className="wh-filter-btn wh-filter-btn--secondary" onClick={exportCurrentRows} disabled={histRows.length === 0} type="button">Export CSV</button>
          </div>
        )}
      </div>

      {catalogError && <div className="wh-error">{catalogError}</div>}
      {error && <div className="wh-error">{error}</div>}
      {!catalogError && state.view !== "evidence" && !selectedPipeline?.supported && supportedPipelines.length === 0 && (
        <div className="wh-empty">No workflows currently expose supported warehouse domain tables.</div>
      )}
      {state.view !== "evidence" && selectedPipeline && !selectedPipeline.supported && (
        <div className="wh-empty">{selectedPipeline.warnings[0] ?? "No supported warehouse tables for this workflow."}</div>
      )}
      {loading && <div className="wh-loading">Loading...</div>}

      {state.view === "timeseries" && !loading && (
        <div className="wh-ts-container">
          {tsData.length === 0 ? (
            <div className="wh-empty">Enter a ticker and click Load to see values across all business dates.</div>
          ) : (
            <>
              <div className="wh-ts-header">
                <span className="wh-ts-ticker">{state.tsTicker}</span>
                <span className="wh-ts-col">{TS_COLUMNS.find((c) => c.value === state.tsColumn)?.label ?? state.tsColumn}</span>
              </div>
              <div className="wh-ts-chart">
                {(() => {
                  const ingestion = tsData.filter((p) => p.version_source === "ingestion" && p.value != null);
                  const review = tsData.filter((p) => p.version_source === "review" && p.value != null);
                  const allVals = tsData.map((p) => p.value).filter((v): v is number => v != null);
                  if (allVals.length === 0) return null;
                  const minV = Math.min(...allVals);
                  const maxV = Math.max(...allVals);
                  const range = maxV - minV || 1;
                  const barH = 120;
                  const barW = Math.max(30, Math.min(60, 600 / Math.max(ingestion.length, 1)));

                  return (
                    <div className="wh-ts-bars">
                      {ingestion.map((p, i) => {
                        const rev = review.find((r) => r.business_date === p.business_date);
                        const iH = ((p.value! - minV) / range) * barH + 4;
                        const rH = rev && rev.value != null ? ((rev.value - minV) / range) * barH + 4 : 0;
                        const changed = rev && rev.value != null && rev.value !== p.value;
                        return (
                          <div key={`${p.business_date}-${i}`} className="wh-ts-bar-group" style={{ width: barW }}>
                            <div className="wh-ts-bar-pair">
                              <div className="wh-ts-bar wh-ts-bar--ingestion" style={{ height: iH }}
                                title={`Ingestion: ${fmt(p.value)}`} />
                              {rH > 0 && (
                                <div className={`wh-ts-bar wh-ts-bar--review${changed ? " wh-ts-bar--changed" : ""}`}
                                  style={{ height: rH }}
                                  title={`Review: ${fmt(rev?.value)}`} />
                              )}
                            </div>
                            <span className="wh-ts-bar-label">{p.business_date.slice(5)}</span>
                          </div>
                        );
                      })}
                    </div>
                  );
                })()}
              </div>
              <div className="wh-ts-legend">
                <span className="wh-ts-legend-item"><span className="wh-ts-dot wh-ts-dot--ingestion" /> Ingestion</span>
                <span className="wh-ts-legend-item"><span className="wh-ts-dot wh-ts-dot--review" /> Review</span>
                <span className="wh-ts-legend-item"><span className="wh-ts-dot wh-ts-dot--changed" /> Changed</span>
              </div>
              <table className="wh-table">
                <thead>
                  <tr>
                    <th>Date</th>
                    <th>Ingestion</th>
                    <th>Review</th>
                    <th>Delta</th>
                  </tr>
                </thead>
                <tbody>
                  {(() => {
                    const byDate: Record<string, { ingestion?: number | null; review?: number | null }> = {};
                    for (const p of tsData) {
                      if (!byDate[p.business_date]) byDate[p.business_date] = {};
                      byDate[p.business_date][p.version_source as "ingestion" | "review"] = p.value;
                    }
                    return Object.entries(byDate).sort().map(([d, vals]) => {
                      const delta = pctDelta(vals.ingestion ?? null, vals.review ?? null);
                      return (
                        <tr key={d} className={delta ? "wh-row-review" : ""}>
                          <td>{d}</td>
                          <td className="wh-num">{fmt(vals.ingestion)}</td>
                          <td className="wh-num">{fmt(vals.review)}</td>
                          <td className={`wh-num${delta.startsWith("+") ? " wh-delta-up" : delta.startsWith("-") ? " wh-delta-down" : ""}`}>
                            {delta || "-"}
                          </td>
                        </tr>
                      );
                    });
                  })()}
                </tbody>
              </table>
            </>
          )}
        </div>
      )}

      {(state.view === "securities" || state.view === "holdings" || state.view === "changes" || state.view === "evidence" || state.view === "history") && !loading && (selectedPipeline?.supported || state.view === "evidence") && (
        <>
          {(state.view !== "history") && (
            <div className="wh-pagination">
              <span>{total === 0 ? "0" : `${state.offset + 1}-${pageEnd}`} of {total.toLocaleString()}</span>
              <button className="wh-action-btn" onClick={() => patchState({ offset: Math.max(0, state.offset - state.pageSize) }, false)} disabled={!canPrev} type="button">Prev</button>
              <button className="wh-action-btn" onClick={() => patchState({ offset: state.offset + state.pageSize }, false)} disabled={!canNext} type="button">Next</button>
            </div>
          )}
          <div className="wh-table-wrap">
            {displayRows.length === 0 && !loading && (
              <div className="wh-empty">{state.view === "history" ? "Enter a ticker to see its SCD2 version history." : "No data for the selected filters."}</div>
            )}
            {displayRows.length > 0 && (
              <table className="wh-table">
                <thead>
                  <tr>
                    {activeColumns.map((c) => (
                      <th key={c}>
                        {state.view === "history" ? labelForColumn(c) : (
                          <button className="wh-sort-header" onClick={() => sortByColumn(c)} type="button">
                            {labelForColumn(c)}
                            {state.sortBy === c ? <span>{state.sortDir === "asc" ? " ▲" : " ▼"}</span> : null}
                          </button>
                        )}
                      </th>
                    ))}
                    {(state.view === "securities" || state.view === "changes") && <th>Actions</th>}
                  </tr>
                </thead>
                <tbody>
                  {displayRows.map((row, i) => (
                    <tr key={String(row.security_sk ?? row.holding_sk ?? row.id ?? `${state.offset}-${i}`)}
                      className={`${row.version_source === "review" || row.review_source === "review" ? "wh-row-review" : ""}${row.is_current === false || row.is_current === 0 ? " wh-row-closed" : ""}`}
                      onClick={() => setDetailRow(row)}
                    >
                      {activeColumns.map((c) => (
                        <td key={c} className={NUM_COLS.has(c) ? "wh-num" : ""}>
                          {c === "version_source" || c === "review_source" ? <VersionBadge src={String(row[c] ?? "")} /> : fmt(row[c])}
                        </td>
                      ))}
                      {(state.view === "securities" || state.view === "changes") && (
                        <td className="wh-actions">
                          <button className="wh-action-btn" onClick={(e) => { e.stopPropagation(); openTickerTimeseries(String(row.ticker ?? row.business_key ?? "")); }} title="Time series" type="button">TS</button>
                          <button className="wh-action-btn" onClick={(e) => { e.stopPropagation(); openTickerHistory(String(row.ticker ?? row.business_key ?? "")); }} title="History" type="button">H</button>
                        </td>
                      )}
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        </>
      )}

      {detailRow && (
        <div className="wh-detail-overlay" onClick={() => setDetailRow(null)}>
          <div className="wh-detail-panel" onClick={(e) => e.stopPropagation()}>
            <div className="wh-detail-header">
              <span className="wh-detail-title">
                {String(detailRow.ticker ?? detailRow.security_identifier ?? detailRow.business_key ?? detailRow.artifact ?? "Row")} - {String(detailRow.business_date ?? "")}
              </span>
              <button className="wh-detail-close" onClick={() => setDetailRow(null)}>&times;</button>
            </div>
            <dl className="wh-detail-fields">
              {Object.entries(detailRow).filter(([k]) => !k.startsWith("row_num")).map(([k, v]) => (
                <div key={k} className="wh-detail-field">
                  <dt>{labelForColumn(k)}</dt>
                  <dd className={NUM_COLS.has(k) ? "wh-num" : ""}>{renderDetailValue(v)}</dd>
                </div>
              ))}
            </dl>
          </div>
        </div>
      )}
    </div>
  );
}
