import { useCallback, useEffect, useRef, useState } from "react";
import type { AssetProvenanceEntry, AuditArtifactPage, AuditBundleSummary, AuditDateEntry } from "@dagflow/shared-types";
import { api, DATA_CHANGED_EVENT } from "../api";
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
  edits: [["review edits"], ["export"]],
  data_issues: [["issue checks"], ["export"]],
  workflow_events: [["pipeline events"], ["export"]],
  run_metadata: [["pipeline run"], ["export"]],
  pipeline_steps: [["pipeline steps"], ["export"]],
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

/* ── Data Issues Breakdown ── */

const ISSUE_STATUS_META: Record<string, { label: string; cls: string; description: string }> = {
  open: {
    label: "Open",
    cls: "audit-issue-open",
    description:
      "Warnings accepted as-is before approval. A single row can trigger multiple checks, so the record count may exceed the number of affected rows.",
  },
  corrected: {
    label: "Corrected",
    cls: "audit-issue-corrected",
    description:
      "A reviewer manually edited the underlying data to fix the issue. The correction is recorded in the edits artifact.",
  },
  superseded: {
    label: "Superseded",
    cls: "audit-issue-superseded",
    description:
      "Replaced by a newer validation pass. These are historical records from an earlier check that was re-run.",
  },
};

function parseOffendingColumns(raw: unknown): string[] {
  if (Array.isArray(raw)) return raw.map(String);
  if (typeof raw === "string") {
    const trimmed = raw.replace(/^\{|\}$/g, "").trim();
    return trimmed ? trimmed.split(",").map((s) => s.trim()) : [];
  }
  return [];
}

function isRawColumn(col: string): boolean {
  if (col.endsWith("_raw")) return true;
  if (["ticker", "issuer_name", "filer_name", "security_identifier", "exchange"].includes(col)) return true;
  return false;
}

function classifyIssueOrigin(offendingCols: string[]): "raw" | "derived" {
  if (offendingCols.length === 0) return "raw";
  return offendingCols.some(isRawColumn) ? "raw" : "derived";
}

function DataIssuesBreakdown({ page }: { page: AuditArtifactPage }) {
  const statusIdx = page.columns.indexOf("issue_status");
  const codeIdx = page.columns.indexOf("issue_code");
  const rowIdIdx = page.columns.indexOf("review_row_id");
  const colsIdx = page.columns.indexOf("offending_columns");
  if (statusIdx === -1) return null;

  const rawRows = page.rows.filter((row) => {
    const offCols = colsIdx !== -1 ? parseOffendingColumns(row[colsIdx]) : [];
    return classifyIssueOrigin(offCols) === "raw";
  });

  type IssueGroup = { total: number; rows: Set<string>; codes: Record<string, number> };
  const groups: Record<string, IssueGroup> = {};

  for (const row of rawRows) {
    const status = String(row[statusIdx] ?? "unknown");
    if (!groups[status]) groups[status] = { total: 0, rows: new Set(), codes: {} };
    const g = groups[status];
    g.total += 1;
    if (rowIdIdx !== -1) g.rows.add(String(row[rowIdIdx]));
    if (codeIdx !== -1) {
      const code = String(row[codeIdx] ?? "unknown");
      g.codes[code] = (g.codes[code] ?? 0) + 1;
    }
  }

  const total = rawRows.length;
  const derivedCount = page.rows.length - rawRows.length;
  const statusOrder = ["open", "corrected", "superseded"];
  const sortedStatuses = Object.keys(groups).sort(
    (a, b) => (statusOrder.indexOf(a) === -1 ? 99 : statusOrder.indexOf(a))
         - (statusOrder.indexOf(b) === -1 ? 99 : statusOrder.indexOf(b)),
  );

  return (
    <div className="audit-issues-breakdown">
      <div className="audit-issues-header">
        <span className="audit-issues-total">{total} issue {total === 1 ? "record" : "records"} on raw input fields</span>
        <span className="audit-issues-note">
          Only issues on raw input columns are shown. {derivedCount > 0 && (
            <>{derivedCount} additional {derivedCount === 1 ? "record" : "records"} on derived/calculated columns {derivedCount === 1 ? "is" : "are"} excluded.</>
          )}
        </span>
      </div>
      <div className="audit-issues-groups">
        {sortedStatuses.map((status) => {
          const meta = ISSUE_STATUS_META[status] ?? {
            label: humanKey(status),
            cls: "",
            description: "",
          };
          const g = groups[status];
          return (
            <div key={status} className={`audit-issue-group ${meta.cls}`}>
              <div className="audit-issue-group-header">
                <span className="audit-issue-group-label">{meta.label}</span>
                <span className="audit-issue-group-count">
                  {g.total} {g.total === 1 ? "record" : "records"}
                  {g.rows.size > 0 && g.rows.size !== g.total && (
                    <> on {g.rows.size} {g.rows.size === 1 ? "row" : "rows"}</>
                  )}
                </span>
              </div>
              {meta.description && (
                <p className="audit-issue-group-desc">{meta.description}</p>
              )}
              {Object.keys(g.codes).length > 0 && (
                <div className="audit-issue-codes">
                  {Object.entries(g.codes)
                    .sort(([, a], [, b]) => b - a)
                    .map(([code, count]) => (
                      <span key={code} className="audit-issue-code-chip">
                        {humanKey(code)} <strong>{count}</strong>
                      </span>
                    ))}
                </div>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );
}

/* ── Artifact Viewer ── */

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
  const pageEnd = Math.min(page.offset + page.limit, page.total_row_count);
  const hasPrev = page.offset > 0;
  const hasNext = pageEnd < page.total_row_count;
  const isDataIssues = page.artifact_key === "data_issues";

  return (
    <div className="panel wide-panel">
      {isDataIssues && <DataIssuesBreakdown page={page} />}
      <div className="panel-header">
        <div>
          <div className="panel-title">{humanKey(page.artifact_key)}</div>
          <div className="panel-subtitle">
            {page.total_row_count.toLocaleString()} rows &middot; {page.columns.length} columns
          </div>
        </div>
        <div className="audit-pagination">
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
                <th key={col}>{col}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {page.rows.map((row, ri) => (
              <tr key={ri}>
                {row.map((cell, ci) => (
                  <td key={ci}>{cell == null ? "" : String(cell)}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

/* ── Asset Provenance ── */

const PROVENANCE_GROUP_COLORS: Record<string, string> = {
  source_capture: "var(--accent-blue)",
  dbt_build: "var(--accent-purple)",
  review: "var(--accent-amber)",
  validated_export: "var(--accent-green)",
};

function ProvenanceCheckBadge({ passed }: { passed: boolean | null }) {
  if (passed === true) return <span style={{ color: "var(--accent-green)" }} title="Passed">{"\u2713"}</span>;
  if (passed === false) return <span style={{ color: "var(--accent-red)" }} title="Failed">{"\u2717"}</span>;
  return <span style={{ color: "var(--text-muted)" }} title="Not run">{"\u2014"}</span>;
}

function AssetProvenanceCard({ entry }: { entry: AssetProvenanceEntry }) {
  const metaEntries = Object.entries(entry.metadata).filter(
    ([, v]) => v !== null && v !== undefined && v !== "",
  ).slice(0, 4);

  return (
    <div className="audit-provenance-card">
      <div className="audit-provenance-card-header">
        <strong>{entry.asset_label}</strong>
        <span
          className="dash-badge"
          style={{ color: PROVENANCE_GROUP_COLORS[entry.group_name] ?? "var(--text-muted)", fontSize: "0.65rem" }}
        >
          {entry.group_name.replace(/_/g, " ")}
        </span>
      </div>
      <div className="audit-provenance-card-ts">
        {formatTimestamp(entry.materialized_at)}
      </div>
      {metaEntries.length > 0 && (
        <div className="dash-context-strip" style={{ flexWrap: "wrap", gap: "0.25rem", marginTop: "0.25rem" }}>
          {metaEntries.map(([k, v]) => (
            <span className="dash-pill" key={k}>
              <span>{k.replace(/_/g, " ")}</span>
              <strong>{typeof v === "number" ? v.toLocaleString() : String(v).slice(0, 30)}</strong>
            </span>
          ))}
        </div>
      )}
      {entry.checks.length > 0 && (
        <div style={{ marginTop: "0.25rem", display: "flex", gap: "0.5rem" }}>
          {entry.checks.map((c) => (
            <span key={c.check_name} title={c.check_name} style={{ fontSize: "0.75rem" }}>
              {c.check_name.replace(/_/g, " ")} <ProvenanceCheckBadge passed={c.passed} />
            </span>
          ))}
        </div>
      )}
    </div>
  );
}

function AssetProvenancePanel({ provenance }: { provenance: AssetProvenanceEntry[] }) {
  if (provenance.length === 0) return null;

  return (
    <div className="panel wide-panel">
      <div className="panel-header">
        <div className="panel-title">Asset provenance</div>
      </div>
      <p className="panel-subtitle" style={{ margin: "0 0 0.75rem", color: "var(--text-muted)", fontSize: "0.8rem" }}>
        Dagster asset materializations captured at export time.
      </p>
      <div className="audit-provenance-chain">
        {provenance.map((entry, i) => (
          <div key={entry.asset_key} style={{ display: "contents" }}>
            {i > 0 && <span className="audit-provenance-arrow">{"\u2192"}</span>}
            <AssetProvenanceCard entry={entry} />
          </div>
        ))}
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
  const [error, setError] = useState("");
  const artifactSelectorRef = useRef<HTMLDivElement>(null);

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
    } catch (e) {
      setError(e instanceof Error ? e.message : "Failed to load export dates");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    loadDates();
  }, [loadDates]);

  useEffect(() => {
    window.addEventListener(DATA_CHANGED_EVENT, loadDates);
    return () => window.removeEventListener(DATA_CHANGED_EVENT, loadDates);
  }, [loadDates]);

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
        const m = await api.getAuditManifest(selectedDate, selectedRunId);
        if (cancelled) return;
        setManifest(m);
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

  useEffect(() => {
    if (!selectedRunId || !selectedArtifact || !selectedDate) {
      setArtifactPage(null);
      return;
    }
    let cancelled = false;
    (async () => {
      setArtifactLoading(true);
      try {
        const page = await api.getAuditArtifactPage(
          selectedDate,
          selectedRunId,
          selectedArtifact,
          PAGE_SIZE,
          pageOffset,
        );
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
          <button className="ghost-button" onClick={() => void loadDates()} type="button">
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

      {bundles.length > 0 && (
        <BundleFilesPanel
          bundle={bundles.find((b) => b.run_id === selectedRunId) ?? bundles[0]}
          manifest={manifest}
        />
      )}

      {manifest && (() => {
        const artifacts = (manifest.artifacts ?? {}) as Record<string, { row_count?: number }>;
        const rowCounts = (manifest.row_counts ?? {}) as Record<string, number>;
        const keys = Object.keys(artifacts);
        return keys.length > 0 ? (
          <div className="audit-artifact-selector" ref={artifactSelectorRef}>
            {keys.map((key) => (
              <button
                key={key}
                className={`ghost-button ${selectedArtifact === key ? "active" : ""}`}
                onClick={() => handleSelectArtifact(key)}
                type="button"
              >
                {humanKey(key)}
                <span className="audit-artifact-count">
                  {rowCounts[key] ?? artifacts[key]?.row_count ?? 0}
                </span>
              </button>
            ))}
          </div>
        ) : null;
      })()}

      {artifactPage && (
        <ArtifactViewerPanel
          page={artifactPage}
          loading={artifactLoading}
          onPrev={() => setPageOffset((o) => Math.max(0, o - PAGE_SIZE))}
          onNext={() => setPageOffset((o) => o + PAGE_SIZE)}
        />
      )}

      {manifest && (
        <ManifestPanel manifest={manifest} />
      )}

      {manifest && (
        <AssetProvenancePanel
          provenance={(manifest.asset_provenance ?? []) as AssetProvenanceEntry[]}
        />
      )}
    </section>
  );
}
