import { useCallback, useEffect, useRef, useState } from "react";
import type { AuditArtifactPage, AuditBundleSummary, AuditDateEntry, PipelineAssetState, PipelineStepRun } from "@dagflow/shared-types";
import { api, apiBaseUrl, dagsterBaseUrl, DATA_CHANGED_EVENT, SESSION_ID } from "../api";
import {
  parseIsoDate,
  toIsoDate,
  startOfMonth,
  addMonths,
  mondayWeekdayIndex,
} from "./review/utils";
import { WEEKDAY_LABELS, MONTH_NAMES, CALENDAR_YEAR_SPAN } from "./review/constants";

const PAGE_SIZE = 500;

function truncateId(id: string): string {
  return id.length > 12 ? `${id.slice(0, 8)}…` : id;
}

function formatTimestamp(iso: string | null): string {
  if (!iso) return "—";
  const d = new Date(iso);
  return d.toLocaleString(undefined, {
    year: "numeric",
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function formatChecksum(checksum: string | undefined): string {
  if (!checksum) return "—";
  return checksum.slice(0, 12);
}

function humanKey(key: string): string {
  return key.replace(/_/g, " ").replace(/\b[a-z]/g, (c) => c.toUpperCase());
}

/* ── Calendar ── */

function AuditCalendar({
  exportDateSet,
  businessDaySet,
  holidayMap,
  selectedDate,
  onSelect,
}: {
  exportDateSet: Set<string>;
  businessDaySet: Set<string>;
  holidayMap: Record<string, string>;
  selectedDate: string | null;
  onSelect: (date: string) => void;
}) {
  const [calendarMonth, setCalendarMonth] = useState(() =>
    selectedDate ? startOfMonth(parseIsoDate(selectedDate)) : startOfMonth(new Date()),
  );

  const prevSelected = useRef(selectedDate);
  if (selectedDate && selectedDate !== prevSelected.current) {
    const target = startOfMonth(parseIsoDate(selectedDate));
    if (target.getTime() !== calendarMonth.getTime()) {
      setCalendarMonth(target);
    }
    prevSelected.current = selectedDate;
  }

  const first = startOfMonth(calendarMonth);
  const offset = mondayWeekdayIndex(first);
  const daysInMonth = new Date(first.getFullYear(), first.getMonth() + 1, 0).getDate();
  const today = toIsoDate(new Date());

  const cells: React.ReactNode[] = [];
  for (let i = 0; i < offset; i++) cells.push(<span key={`pad-${i}`} />);

  for (let d = 1; d <= daysInMonth; d++) {
    const iso = toIsoDate(new Date(first.getFullYear(), first.getMonth(), d));
    const hasExport = exportDateSet.has(iso);
    const isSelected = iso === selectedDate;
    const isFuture = iso > today;
    const isBusinessDay = businessDaySet.size === 0 || businessDaySet.has(iso);
    const isNonBusinessDay = !isBusinessDay && !isFuture;
    const isDisabled = isFuture || (isNonBusinessDay && !hasExport);
    const holiday = holidayMap[iso];

    const cls = isSelected
      ? "cal-day selected"
      : hasExport
        ? "cal-day available"
        : isFuture || isNonBusinessDay
          ? "cal-day future"
          : "cal-day inactive";

    cells.push(
      <button
        key={iso}
        type="button"
        className={cls}
        disabled={isDisabled}
        title={holiday || (isNonBusinessDay && !hasExport ? "Non-business day" : "")}
        onClick={() => onSelect(iso)}
      >
        {d}
      </button>,
    );
  }

  return (
    <div className="inline-calendar">
      <div className="inline-calendar__header">
        <button type="button" onClick={() => setCalendarMonth((m) => addMonths(m, -1))}>
          &lsaquo;
        </button>
        <select
          className="calendar-month-select"
          value={calendarMonth.getMonth()}
          onChange={(e) => setCalendarMonth((m) => new Date(m.getFullYear(), Number(e.target.value), 1))}
        >
          {MONTH_NAMES.map((name, i) => <option key={i} value={i}>{name}</option>)}
        </select>
        <select
          className="calendar-year-select"
          value={calendarMonth.getFullYear()}
          onChange={(e) => setCalendarMonth((m) => new Date(Number(e.target.value), m.getMonth(), 1))}
        >
          {Array.from({ length: CALENDAR_YEAR_SPAN + 1 }, (_, i) => new Date().getFullYear() - CALENDAR_YEAR_SPAN + i).map((y) => (
            <option key={y} value={y}>{y}</option>
          ))}
        </select>
        <button type="button" onClick={() => setCalendarMonth((m) => addMonths(m, 1))}>
          &rsaquo;
        </button>
      </div>
      <div className="inline-calendar__weekdays">
        {WEEKDAY_LABELS.map((d) => (
          <span key={d}>{d}</span>
        ))}
      </div>
      <div className="inline-calendar__days">{cells}</div>
    </div>
  );
}

/* ── Bundle List ── */

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

function BundleDetailPanels({
  bundles,
  selectedRunId,
  onSelect,
}: {
  bundles: AuditBundleSummary[];
  selectedRunId: string | null;
  onSelect: (runId: string) => void;
}) {
  if (bundles.length === 0) return null;
  const selected = bundles.find((b) => b.run_id === selectedRunId) ?? bundles[0];

  return (
    <>
      {bundles.length > 1 && (
        <div className="panel wide-panel">
          <div className="panel-header">
            <div className="panel-title">Bundles for {bundles[0].business_date}</div>
          </div>
          <div className="audit-artifact-selector">
            {bundles.map((b) => (
              <button
                key={b.run_id}
                className={`ghost-button ${selectedRunId === b.run_id ? "active" : ""}`}
                onClick={() => onSelect(b.run_id)}
                type="button"
              >
                {b.pipeline_code}
                <span className="audit-artifact-count">{b.artifact_names.length}</span>
              </button>
            ))}
          </div>
        </div>
      )}

      <div className="panel wide-panel">
        <div className="panel-header">
          <div className="panel-title">Bundle</div>
        </div>
        <dl className="audit-metadata-grid">
          <dt>Pipeline</dt><dd>{selected.pipeline_code}</dd>
          <dt>Run ID</dt><dd>{selected.run_id}</dd>
          <dt>Business Date</dt><dd>{selected.business_date}</dd>
          <dt>Generated</dt><dd>{formatTimestamp(selected.generated_at)}</dd>
          <dt>Artifacts</dt><dd>{selected.artifact_names.length}</dd>
          <dt>Path</dt><dd>{selected.bundle_path}</dd>
        </dl>
      </div>

    </>
  );
}

const ARTIFACT_LINEAGE: Record<string, string[][]> = {
  holdings_enriched: [
    ["holdings_13f", "holdings_13f_filers"],
    ["raw load"],
    ["dbt transform"],
    ["review"],
    ["export"],
  ],
  securities: [
    ["sec_company_tickers", "sec_company_facts"],
    ["raw load"],
    ["dbt transform"],
    ["review"],
    ["export"],
  ],
  superseded: [["review edits"], ["export"]],
  data_issues: [["issue checks"], ["export"]],
  workflow_events: [["pipeline events"], ["export"]],
  run_metadata: [["pipeline run"], ["export"]],
  pipeline_steps: [["pipeline steps"], ["export"]],
  pipeline_failures: [["step failures"], ["export"]],
  data_quality_results: [["dbt tests"], ["export"]],
  asset_metrics: [["asset metrics"], ["export"]],
  row_lineage: [["source rows"], ["review rows"], ["export"]],
};

function LineageChain({ steps }: { steps: string[][] }) {
  return (
    <span className="lineage-chain">
      {steps.map((group, i) => (
        <span key={i}>
          {i > 0 && <span className="lineage-arrow">{"\u00a0\u00a0\u2192\u00a0\u00a0"}</span>}
          <span className="lineage-step">{group.length > 1 ? `[${group.join(", ")}]` : group[0]}</span>
        </span>
      ))}
    </span>
  );
}

function BundleFilesPanel({
  bundle,
  manifest,
}: {
  bundle: AuditBundleSummary;
  manifest: Record<string, unknown> | null;
}) {
  const rowCounts = (manifest?.row_counts ?? {}) as Record<string, number>;
  const artifacts = (manifest?.artifacts ?? {}) as Record<
    string,
    { row_count?: number }
  >;

  return (
    <div className="panel wide-panel">
      <div className="panel-header">
        <div className="panel-title">Files</div>
      </div>
      <table className="audit-manifest-table">
        <thead>
          <tr>
            <th>Name</th>
            <th>Rows</th>
            <th>Size</th>
            <th>Modified</th>
            <th>Lineage</th>
          </tr>
        </thead>
        <tbody>
          {bundle.files.map((f) => {
            const stem = f.name.replace(/\.[^.]+$/, "");
            const chain = ARTIFACT_LINEAGE[stem];
            const rows = rowCounts[stem] ?? artifacts[stem]?.row_count;
            return (
              <tr key={f.name}>
                <td>{f.name}</td>
                <td>{rows != null ? rows.toLocaleString() : ""}</td>
                <td>{formatBytes(f.size_bytes)}</td>
                <td>{formatTimestamp(f.modified_at)}</td>
                <td>{chain ? <LineageChain steps={chain} /> : (f.name === "manifest.json" ? "bundle manifest" : "")}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

/* ── Manifest Panel ── */

function ManifestPanel({
  manifest,
}: {
  manifest: Record<string, unknown>;
}) {
  const artifacts = (manifest.artifacts ?? {}) as Record<
    string,
    { path?: string; checksum?: string; row_count?: number }
  >;
  const artifactKeys = Object.keys(artifacts);
  const rowCounts = (manifest.row_counts ?? {}) as Record<string, number>;
  const sourceArtifacts = (manifest.source_artifacts ?? []) as Array<
    Record<string, unknown>
  >;

  return (
    <div className="panel wide-panel">
      <div className="panel-header">
        <div className="panel-title">Manifest</div>
      </div>

      <div className="dash-context-strip">
        {"pipeline_code" in manifest && (
          <span className="dash-pill">Pipeline: {String(manifest.pipeline_code)}</span>
        )}
        {"business_date" in manifest && (
          <span className="dash-pill">Date: {String(manifest.business_date)}</span>
        )}
        {"export_contract_code" in manifest && (
          <span className="dash-pill">Contract: {String(manifest.export_contract_code)}</span>
        )}
        {"generated_at" in manifest && (
          <span className="dash-pill">Generated: {formatTimestamp(String(manifest.generated_at))}</span>
        )}
      </div>

      {artifactKeys.length > 0 && (
        <>
          <div className="audit-section-label">Artifacts</div>
          <table className="audit-manifest-table">
            <thead>
              <tr>
                <th>Artifact</th>
                <th>Rows</th>
                <th>Checksum</th>
              </tr>
            </thead>
            <tbody>
              {artifactKeys.map((key) => (
                <tr key={key}>
                  <td>{humanKey(key)}</td>
                  <td>{rowCounts[key] ?? artifacts[key]?.row_count ?? 0}</td>
                  <td className="mono">{formatChecksum(artifacts[key]?.checksum)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}

      {sourceArtifacts.length > 0 && (
        <>
          <div className="audit-section-label">Source Lineage</div>
          <table className="audit-manifest-table">
            <thead>
              <tr>
                <th>Source</th>
                <th>File ID</th>
                <th>Rows</th>
                <th>Checksum</th>
              </tr>
            </thead>
            <tbody>
              {sourceArtifacts.map((sa, i) => (
                <tr key={i}>
                  <td>{String(sa.source_name ?? "")}</td>
                  <td>{String(sa.source_file_id ?? "")}</td>
                  <td>{Number(sa.row_count ?? 0)}</td>
                  <td className="mono">{formatChecksum(String(sa.content_checksum ?? ""))}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </div>
  );
}

/* ── Summary Cards ── */

function IssueSummaryPanels({
  counts,
}: {
  counts: { pending: number; corrected: number; superseded: number; created: number; deleted: number; valid: number; invalid: number };
}) {
  return (
    <div className="audit-summary-panels wide-panel">
      <div className="audit-summary-card audit-summary-remaining">
        <span className="audit-summary-count">{counts.pending}</span>
        <span className="audit-summary-label">Pending Issues</span>
      </div>
      <div className="audit-summary-card audit-summary-corrected">
        <span className="audit-summary-count">{counts.corrected}</span>
        <span className="audit-summary-label">Corrected</span>
      </div>
      <div className="audit-summary-card audit-summary-superseded">
        <span className="audit-summary-count">{counts.superseded}</span>
        <span className="audit-summary-label">Superseded</span>
      </div>
      <div className="audit-summary-card audit-summary-created">
        <span className="audit-summary-count">{counts.created}</span>
        <span className="audit-summary-label">Created</span>
      </div>
      <div className="audit-summary-card audit-summary-deleted">
        <span className="audit-summary-count">{counts.deleted}</span>
        <span className="audit-summary-label">Deleted</span>
      </div>
    </div>
  );
}

/* ── Artifact Viewer ── */

const NO_FILTER_COLUMNS = new Set(["column_value", "changed_at"]);

function ArtifactViewerPanel({
  page,
  loading,
  onPrev,
  onNext,
}: {
  page: AuditArtifactPage;
  loading: boolean;
  onPrev: () => void;
  onNext: () => void;
}) {
  const [columnFilters, setColumnFilters] = useState<Record<string, string>>({});

  const prevArtifact = useRef(page.artifact_key);
  if (page.artifact_key !== prevArtifact.current) {
    prevArtifact.current = page.artifact_key;
    if (Object.keys(columnFilters).length > 0) setColumnFilters({});
  }

  const filteredRows = page.rows.filter((row) => {
    for (const [col, filterVal] of Object.entries(columnFilters)) {
      if (!filterVal) continue;
      const ci = page.columns.indexOf(col);
      if (ci < 0) continue;
      const cell = row[ci];
      const cellStr = cell == null ? "" : String(cell);
      if (cellStr !== filterVal) return false;
    }
    return true;
  });

  const distinctValues: Record<string, string[]> = {};
  for (let ci = 0; ci < page.columns.length; ci++) {
    const col = page.columns[ci];
    if (NO_FILTER_COLUMNS.has(col)) continue;
    const seen = new Set<string>();
    for (const row of page.rows) {
      const v = row[ci] == null ? "" : String(row[ci]);
      seen.add(v);
    }
    const sorted = Array.from(seen).sort();
    if (sorted.length > 1) distinctValues[col] = sorted;
  }

  const activeFilterCount = Object.values(columnFilters).filter(Boolean).length;
  const pageEnd = Math.min(page.offset + page.limit, page.total_row_count);
  const hasPrev = page.offset > 0;
  const hasNext = pageEnd < page.total_row_count;

  return (
    <div className="panel wide-panel">
      <div className="panel-header">
        <div>
          <div className="panel-title">{humanKey(page.artifact_key)}</div>
          <div className="panel-subtitle">
            {activeFilterCount > 0
              ? `${filteredRows.length.toLocaleString()} of ${page.rows.length.toLocaleString()} rows (${activeFilterCount} filter${activeFilterCount > 1 ? "s" : ""})`
              : `${page.total_row_count.toLocaleString()} rows`}
            {" "}&middot; {page.columns.length} columns
          </div>
        </div>
        <div className="audit-pagination">
          {activeFilterCount > 0 && (
            <button className="ghost-button" onClick={() => setColumnFilters({})} type="button">
              Clear filters
            </button>
          )}
          <button className="ghost-button" onClick={onPrev} disabled={!hasPrev || loading} type="button">
            Prev
          </button>
          <span className="audit-pagination-info">
            {page.total_row_count > 0
              ? `${page.offset + 1}–${pageEnd} of ${page.total_row_count.toLocaleString()}`
              : "0 rows"}
          </span>
          <button className="ghost-button" onClick={onNext} disabled={!hasNext || loading} type="button">
            Next
          </button>
        </div>
      </div>

      <div className="audit-data-wrap">
        <table className="audit-data-table">
          <thead>
            <tr>
              {page.columns.map((col) => (
                <th key={col}>
                  <div className="audit-col-header">
                    <span>{col}</span>
                    {distinctValues[col] && (
                      <select
                        className="audit-col-filter"
                        value={columnFilters[col] ?? ""}
                        onChange={(e) =>
                          setColumnFilters((prev) => {
                            const next = { ...prev };
                            if (e.target.value) next[col] = e.target.value;
                            else delete next[col];
                            return next;
                          })
                        }
                      >
                        <option value="">All</option>
                        {distinctValues[col].map((v) => (
                          <option key={v} value={v}>
                            {v || "(empty)"}
                          </option>
                        ))}
                      </select>
                    )}
                  </div>
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {filteredRows.map((row, ri) => (
              <tr key={ri}>
                {row.map((cell, ci) => (
                  <td key={ci}>{cell == null ? "" : typeof cell === "object" ? JSON.stringify(cell) : String(cell)}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

/* ── Main component ── */

export function AuditTab() {
  const [exportDates, setExportDates] = useState<AuditDateEntry[]>([]);
  const [businessDaySet, setBusinessDaySet] = useState<Set<string>>(new Set());
  const [holidayMap, setHolidayMap] = useState<Record<string, string>>({});
  const [selectedDate, setSelectedDate] = useState<string | null>(null);
  const [bundles, setBundles] = useState<AuditBundleSummary[]>([]);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [manifest, setManifest] = useState<Record<string, unknown> | null>(null);
  const [selectedArtifact, setSelectedArtifact] = useState<string | null>(null);
  const [artifactPage, setArtifactPage] = useState<AuditArtifactPage | null>(null);
  const [pageOffset, setPageOffset] = useState(0);
  const [loading, setLoading] = useState(false);
  const [artifactLoading, setArtifactLoading] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const [error, setError] = useState("");
  const [reviewActionCounts, setReviewActionCounts] = useState<{ pending: number; corrected: number; superseded: number; created: number; deleted: number; valid: number; invalid: number }>({ pending: 0, corrected: 0, superseded: 0, created: 0, deleted: 0, valid: 0, invalid: 0 });
  const [pipelineSteps, setPipelineSteps] = useState<PipelineStepRun[]>([]);
  const [assetState, setAssetState] = useState<PipelineAssetState | null>(null);
  const [pipelineCode, setPipelineCode] = useState("");
  const artifactSelectorRef = useRef<HTMLDivElement>(null);
  const selectedDateRef = useRef(selectedDate);
  selectedDateRef.current = selectedDate;

  const exportDateSet = new Set(exportDates.map((d) => d.business_date));

  const loadDates = useCallback(async () => {
    setLoading(true);
    setError("");
    try {
      const [dates, calDays] = await Promise.all([
        api.getAuditDates(),
        api.getCalendarDays("us_sec"),
      ]);
      setExportDates(dates);
      setBusinessDaySet(
        new Set(calDays.filter((d) => d.is_business_day).map((d) => d.date)),
      );
      setHolidayMap(
        Object.fromEntries(
          calDays
            .filter((d) => d.holiday_name)
            .map((d) => [d.date, d.holiday_name as string]),
        ),
      );
      setSelectedDate((prev) => {
        if (prev && dates.some((d) => d.business_date === prev)) return prev;
        return dates.length > 0 ? dates[0].business_date : null;
      });
      api.getDatasetList().then((datasets) => {
        if (datasets.length > 0) {
          setPipelineCode(datasets[0].pipeline_code);
        }
      }).catch(() => {});
    } catch (e) {
      setError(e instanceof Error ? e.message : "Failed to load export dates");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    loadDates();
  }, [loadDates]);

  const refreshAll = useCallback(async () => {
    await loadDates();
    const date = selectedDateRef.current;
    if (!date) return;
    try {
      const data = await api.getAuditBundles(date);
      setBundles(data);
      const rid = data.length > 0 ? data[0].run_id : null;
      setSelectedRunId(rid);
      if (rid) {
        const m = await api.getAuditManifest(date, rid);
        setManifest(m);
        const artifacts = (m.artifacts ?? {}) as Record<string, unknown>;
        const keys = Object.keys(artifacts);
        const art = keys.length > 0 ? keys[0] : null;
        setSelectedArtifact(art);
        setPageOffset(0);
        if (art) {
          setArtifactLoading(true);
          const page = await api.getAuditArtifactPage(date, rid, art, PAGE_SIZE, 0);
          setArtifactPage(page);
          setArtifactLoading(false);
        } else {
          setArtifactPage(null);
        }
      } else {
        setManifest(null);
        setSelectedArtifact(null);
        setArtifactPage(null);
      }
    } catch { /* ignore */ }
  }, [loadDates]);

  const refreshAssetState = useCallback(() => {
    if (pipelineCode) {
      api.getAssetState(pipelineCode).then(setAssetState).catch(() => setAssetState(null));
    }
  }, [pipelineCode]);

  useEffect(() => {
    const handler = () => { void refreshAll(); refreshAssetState(); };
    window.addEventListener(DATA_CHANGED_EVENT, handler);
    return () => window.removeEventListener(DATA_CHANGED_EVENT, handler);
  }, [refreshAll, refreshAssetState]);

  useEffect(() => {
    let es: EventSource | null = null;
    let active = true;
    void api.getDatasetList().then((configs) => {
      if (!active) return;
      const primary = configs.find((d) => d.requires_approval_of === null) ?? configs[0];
      if (!primary) return;
      const url = `${apiBaseUrl}/review/events?review_table=${encodeURIComponent(primary.review_table)}&session_id=${encodeURIComponent(SESSION_ID)}`;
      es = new EventSource(url);
      es.onmessage = (evt) => {
        try {
          const data = JSON.parse(evt.data) as Record<string, unknown>;
          if (data._sid === SESSION_ID) return;
          const eventType = data.type as string;
          if (["exports-deleted", "workbench-reset", "workspace-approved", "capture-complete", "recalc"].includes(eventType)) {
            void refreshAll();
            refreshAssetState();
          }
        } catch { /* ignore */ }
      };
    }).catch(() => {});
    return () => { active = false; es?.close(); };
  }, [refreshAll, refreshAssetState]);

  useEffect(() => {
    if (!selectedDate) {
      setBundles([]);
      setSelectedRunId(null);
      return;
    }
    let cancelled = false;
    (async () => {
      try {
        const data = await api.getAuditBundles(selectedDate);
        if (cancelled) return;
        setBundles(data);
        setSelectedRunId(data.length > 0 ? data[0].run_id : null);
        setManifest(null);
        setSelectedArtifact(null);
        setArtifactPage(null);
      } catch (e) {
        if (!cancelled) setError(e instanceof Error ? e.message : "Failed to load bundles");
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [selectedDate]);

  useEffect(() => {
    if (!selectedRunId || !selectedDate) {
      setManifest(null);
      setSelectedArtifact(null);
      setArtifactPage(null);
      return;
    }
    let cancelled = false;
    (async () => {
      try {
        const [m, rc, ps] = await Promise.all([
          api.getAuditManifest(selectedDate, selectedRunId),
          api.getRowActionCounts(selectedRunId).catch(() => ({ pending: 0, corrected: 0, superseded: 0, created: 0, deleted: 0, valid: 0, invalid: 0 })),
          api.getPipelineSteps(selectedRunId).catch(() => []),
        ]);
        if (cancelled) return;
        setManifest(m);
        setReviewActionCounts(rc);
        setPipelineSteps(ps);
        if (pipelineCode) {
          api.getAssetState(pipelineCode).then(setAssetState).catch(() => setAssetState(null));
        }
        const artifacts = (m.artifacts ?? {}) as Record<string, unknown>;
        const keys = Object.keys(artifacts);
        setSelectedArtifact(keys.length > 0 ? keys[0] : null);
        setPageOffset(0);
        setArtifactPage(null);
      } catch (e) {
        if (!cancelled) setError(e instanceof Error ? e.message : "Failed to load manifest");
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [selectedRunId, selectedDate]);

  const REVIEW_ACTION_KEYS: Record<string, string> = {
    _ra_all: "all", _ra_issues: "issues", _ra_superseded: "superseded",
    _ra_created: "created", _ra_deleted: "deleted",
  };

  useEffect(() => {
    if (!selectedRunId || !selectedArtifact || !selectedDate) {
      setArtifactPage(null);
      return;
    }
    let cancelled = false;
    (async () => {
      setArtifactLoading(true);
      try {
        const raStatus = REVIEW_ACTION_KEYS[selectedArtifact];
        const page = raStatus
          ? await api.getReviewActionsPage(selectedRunId, raStatus, PAGE_SIZE, pageOffset)
          : await api.getAuditArtifactPage(selectedDate, selectedRunId, selectedArtifact, PAGE_SIZE, pageOffset);
        if (!cancelled) setArtifactPage(page);
      } catch (e) {
        if (!cancelled) setError(e instanceof Error ? e.message : "Failed to load artifact");
      } finally {
        if (!cancelled) setArtifactLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [selectedRunId, selectedArtifact, pageOffset, selectedDate]);

  function handleSelectArtifact(key: string) {
    setSelectedArtifact(key);
    setPageOffset(0);
    requestAnimationFrame(() => {
      artifactSelectorRef.current?.scrollIntoView({ block: "nearest" });
    });
  }

  return (
    <section className="tab-grid audit-layout">
      <div className="panel-header wide-panel">
        <div>
          <h2>Audit</h2>
        </div>
        <div className="button-row">
          <button className="ghost-button" onClick={() => void refreshAll()} type="button">
            Refresh
          </button>
        </div>
      </div>

      {error && (
        <div className="panel wide-panel" style={{ color: "var(--accent-red)" }}>
          {error}
        </div>
      )}

      <div className="panel wide-panel audit-top-row">
        <div className="audit-calendar-col">
          <button
            className="danger-button"
            disabled={!selectedDate || !exportDateSet.has(selectedDate) || deleting}
            style={{ marginBottom: 8, width: "100%" }}
            onClick={async () => {
              if (!selectedDate) return;
              if (!confirm(`Reset validation & export data for ${selectedDate}? This cannot be undone.`)) return;
              setDeleting(true);
              setError("");
              try {
                await api.deleteExportFiles(selectedDate);
                await loadDates();
                setBundles([]);
                setSelectedRunId(null);
                setManifest(null);
                setSelectedArtifact(null);
                setArtifactPage(null);
              } catch (e) {
                setError(e instanceof Error ? e.message : "Failed to reset validation & export");
              } finally {
                setDeleting(false);
              }
            }}
          >
            {deleting ? "Resetting..." : "Reset Validation & Export"}
          </button>
          <AuditCalendar
            exportDateSet={exportDateSet}
            businessDaySet={businessDaySet}
            holidayMap={holidayMap}
            selectedDate={selectedDate}
            onSelect={setSelectedDate}
          />
        </div>
        <div className="audit-bundles-col">
          <BundleDetailPanels
            bundles={bundles}
            selectedRunId={selectedRunId}
            onSelect={setSelectedRunId}
          />
        </div>
      </div>

      {selectedRunId && <IssueSummaryPanels counts={reviewActionCounts} />}

      {manifest && (() => {
        const artifacts = (manifest.artifacts ?? {}) as Record<string, { row_count?: number }>;
        const rowCounts = (manifest.row_counts ?? {}) as Record<string, number>;
        const operationalKeys = new Set(["run_metadata", "pipeline_steps", "workflow_events"]);
        const skipKeys = new Set(["data_issues", "superseded"]);

        type ArtifactEntry = { key: string; label: string; cls: string; count?: number };
        const dataGroup: ArtifactEntry[] = [];
        const reviewGroup: ArtifactEntry[] = [];
        const opsGroup: ArtifactEntry[] = [];

        for (const key of Object.keys(artifacts)) {
          if (skipKeys.has(key)) continue;
          const count = rowCounts[key] ?? artifacts[key]?.row_count;
          if (operationalKeys.has(key)) {
            opsGroup.push({ key, label: humanKey(key), cls: "artifact-btn-grey", count });
          } else {
            dataGroup.push({ key, label: humanKey(key), cls: "artifact-btn-blue", count });
          }
        }

        const issuesCount = reviewActionCounts.pending + reviewActionCounts.corrected;
        const raTotal = issuesCount + reviewActionCounts.superseded + reviewActionCounts.created + reviewActionCounts.deleted;
        reviewGroup.push({ key: "_ra_all", label: "All Actions", cls: "artifact-btn-grey", count: raTotal });
        reviewGroup.push({ key: "_ra_issues", label: "Issues", cls: "artifact-btn-red", count: issuesCount });
        reviewGroup.push({ key: "_ra_superseded", label: "Superseded", cls: "artifact-btn-yellow", count: reviewActionCounts.superseded });
        reviewGroup.push({ key: "_ra_created", label: "Created", cls: "artifact-btn-blue", count: reviewActionCounts.created });
        reviewGroup.push({ key: "_ra_deleted", label: "Deleted", cls: "artifact-btn-black", count: reviewActionCounts.deleted });

        const renderGroup = (entries: ArtifactEntry[]) => entries.map(({ key, label, cls, count }) => (
          <button
            key={key}
            className={`ghost-button ${cls} ${selectedArtifact === key ? "active" : ""}`}
            onClick={() => handleSelectArtifact(key)}
            type="button"
          >
            {label}
            {count != null && <span className="audit-artifact-count">{count ?? 0}</span>}
          </button>
        ));

        return (
          <div className="audit-artifact-selector" ref={artifactSelectorRef}>
            {dataGroup.length > 0 && <div className="audit-artifact-group">{renderGroup(dataGroup)}</div>}
            {reviewGroup.length > 0 && <div className="audit-artifact-group">{renderGroup(reviewGroup)}</div>}
            {opsGroup.length > 0 && <div className="audit-artifact-group">{renderGroup(opsGroup)}</div>}
          </div>
        );
      })()}

      {artifactPage && (
        <ArtifactViewerPanel
          page={artifactPage}
          loading={artifactLoading}
          onPrev={() => setPageOffset((o) => Math.max(0, o - PAGE_SIZE))}
          onNext={() => setPageOffset((o) => o + PAGE_SIZE)}
        />
      )}

      {bundles.length > 0 && (
        <BundleFilesPanel
          bundle={bundles.find((b) => b.run_id === selectedRunId) ?? bundles[0]}
          manifest={manifest}
        />
      )}

      {manifest && (
        <ManifestPanel manifest={manifest} />
      )}

      {pipelineSteps.length > 0 && (
        <div className="panel wide-panel">
          <div className="panel-header">
            <div className="panel-title">Pipeline Steps</div>
          </div>
          <div className="audit-data-wrap">
            <table className="audit-data-table">
              <thead>
                <tr>
                  <th>Step</th>
                  <th>Stage</th>
                  <th>Status</th>
                  <th>Duration</th>
                  <th>Rows</th>
                  <th>Started</th>
                </tr>
              </thead>
              <tbody>
                {pipelineSteps.map((s) => {
                  const statusColor =
                    s.status === "succeeded" ? "var(--accent-green)" :
                    s.status === "failed" ? "var(--accent-red)" :
                    s.status === "running" ? "var(--accent-yellow)" :
                    "var(--text-muted)";
                  const duration =
                    s.duration_seconds != null
                      ? s.duration_seconds >= 60
                        ? `${Math.floor(s.duration_seconds / 60)}m ${Math.round(s.duration_seconds % 60)}s`
                        : `${s.duration_seconds.toFixed(1)}s`
                      : "—";
                  return (
                    <tr key={s.step_key}>
                      <td>{s.step_label}</td>
                      <td>{humanKey(s.step_group)}</td>
                      <td>
                        <span style={{ display: "inline-block", width: 7, height: 7, borderRadius: "50%", backgroundColor: statusColor, marginRight: 6, verticalAlign: "middle" }} />
                        {s.status}
                      </td>
                      <td>{duration}</td>
                      <td>{s.row_count != null ? s.row_count.toLocaleString() : "—"}</td>
                      <td>{s.started_at ? formatTimestamp(s.started_at) : "—"}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {assetState && assetState.assets.length > 0 && (
        <div className="panel wide-panel">
          <div className="panel-header">
            <div className="panel-title">Asset Materialization State</div>
            <span style={{ color: "var(--text-muted)", fontSize: "0.75rem" }}>
              Fetched {formatTimestamp(assetState.fetched_at)}
            </span>
          </div>
          <div className="audit-data-wrap">
            <table className="audit-data-table">
              <thead>
                <tr>
                  <th>Asset</th>
                  <th>Group</th>
                  <th>State</th>
                  <th>Last Materialized</th>
                  <th>Run</th>
                </tr>
              </thead>
              <tbody>
                {assetState.assets.filter((a) => a.last_materialized_at || a.dagster_run_id).map((a) => {
                  const materialized = Boolean(a.last_materialized_at);
                  const group = a.asset_key.split("__")[1] ?? "";
                  return (
                    <tr key={a.asset_key}>
                      <td><a className="dag-link" href={`${dagsterBaseUrl}/assets/${encodeURIComponent(a.asset_key)}`} target="_blank" rel="noopener noreferrer">{humanKey(a.asset_key.replace(/^[^_]+__/, ""))}</a></td>
                      <td><a className="dag-link" href={`${dagsterBaseUrl}/assets/${encodeURIComponent(a.asset_key)}?view=lineage`} target="_blank" rel="noopener noreferrer">{humanKey(group)}</a></td>
                      <td style={{ color: materialized ? "var(--accent-green)" : "var(--accent-red)" }}>
                        {materialized ? "Materialized" : "Not Materialized"}
                      </td>
                      <td>{materialized ? formatTimestamp(a.last_materialized_at!) : "—"}</td>
                      <td>
                        {a.dagster_run_id ? (
                          <a className="dag-link" href={`${dagsterBaseUrl}/runs/${a.dagster_run_id}`} target="_blank" rel="noopener noreferrer">
                            {a.dagster_run_id.slice(0, 8)}
                          </a>
                        ) : "—"}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </section>
  );
}
