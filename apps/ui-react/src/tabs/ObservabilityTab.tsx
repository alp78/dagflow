import React, { useCallback, useEffect, useMemo, useState } from "react";

import type {
  AuditBundleSummary,
  AuditDateEntry,
  PipelineAssetState,
  PipelineStepRun,
} from "@dagflow/shared-types";

import { api, dagsterBaseUrl } from "../api";
import { formatCellValue } from "./review/utils";

type ObsPanel = "steps" | "metrics" | "assets" | "failures" | "lineage" | "files" | "events" | "run" | "manifest";

function fmtDuration(s: number | null): string {
  if (s == null) return "—";
  if (s < 0.01) return "<0.01s";
  if (s < 60) return `${s.toFixed(s < 1 ? 2 : 1)}s`;
  const m = Math.floor(s / 60);
  const rem = Math.round(s % 60);
  return rem > 0 ? `${m}m ${rem}s` : `${m}m`;
}

function fmtTs(iso: string | null): string {
  if (!iso) return "—";
  return new Date(iso).toLocaleString(undefined, {
    month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit",
  });
}

function humanKey(k: string): string {
  return k.replace(/_/g, " ").replace(/\b\w/g, (c) => c.toUpperCase());
}

const STATUS_DOT: Record<string, string> = {
  succeeded: "var(--accent-green)",
  failed: "var(--accent-red)",
  running: "var(--accent-blue)",
  pending: "var(--text-dim)",
  blocked: "var(--accent-amber)",
};

// ── Steps Panel ──────────────────────────────────────────────────────────────

function StepsPanel({ steps }: { steps: PipelineStepRun[] }) {
  const [expanded, setExpanded] = useState<string | null>(null);
  if (!steps.length) return <p className="obs-empty">No pipeline steps recorded.</p>;
  return (
    <div className="obs-step-list">
      {steps.map((step) => {
        const meta = (step.metadata ?? {}) as Record<string, unknown>;
        const aiCtx = meta.ai_context as { narrative?: string } | undefined;
        const isOpen = expanded === step.step_key;
        return (
          <div key={step.step_key} className={`obs-step-item ${isOpen ? "open" : ""}`}>
            <button
              type="button"
              className="obs-step-header"
              onClick={() => setExpanded(isOpen ? null : step.step_key)}
            >
              <span className="obs-step-dot" style={{ background: STATUS_DOT[step.status] ?? "var(--text-dim)" }} />
              <span className="obs-step-label">{step.step_label}</span>
              <span className="obs-step-group">{humanKey(step.step_group)}</span>
              <span className="obs-step-duration">{fmtDuration(step.duration_seconds)}</span>
              {step.row_count != null && (
                <span className="obs-step-rows">{step.row_count.toLocaleString()} rows</span>
              )}
              <span className={`obs-step-status ${step.status}`}>{step.status}</span>
            </button>
            {isOpen && (
              <div className="obs-step-body">
                {aiCtx?.narrative && (
                  <p className="obs-ai-narrative">{aiCtx.narrative}</p>
                )}
                <dl className="obs-kv">
                  <dt>Started</dt><dd>{fmtTs(step.started_at)}</dd>
                  <dt>Ended</dt><dd>{fmtTs(step.ended_at)}</dd>
                  {Object.entries(meta)
                    .filter(([k, v]) => v != null && v !== "" && k !== "ai_context")
                    .map(([k, v]) => {
                      const val = typeof v === "object" ? JSON.stringify(v) : String(v);
                      return (
                        <React.Fragment key={k}>
                          <dt>{humanKey(k)}</dt>
                          <dd>{val}</dd>
                        </React.Fragment>
                      );
                    })}
                </dl>
              </div>
            )}
          </div>
        );
      })}
    </div>
  );
}

// ── Assets Panel ─────────────────────────────────────────────────────────────

function AssetsPanel({ assetState }: { assetState: PipelineAssetState | null }) {
  if (!assetState || !assetState.assets.length) return <p className="obs-empty">No asset state available.</p>;
  const active = assetState.assets.filter((a) => a.last_materialized_at || a.dagster_run_id);
  if (!active.length) return <p className="obs-empty">No materialized assets.</p>;
  return (
    <div className="obs-asset-grid">
      {active.map((a) => {
        const group = a.asset_key.split("__")[1] ?? "";
        return (
          <div key={a.asset_key} className="obs-asset-card">
            <div className="obs-asset-header">
              <a className="obs-asset-name" href={`${dagsterBaseUrl}/assets/${encodeURIComponent(a.asset_key)}`} target="_blank" rel="noopener noreferrer">
                {a.asset_key.split("__").pop() ?? a.asset_key}
              </a>
              <span className={`obs-asset-state ${a.last_materialized_at ? "materialized" : "pending"}`}>
                {a.last_materialized_at ? "Materialized" : "Pending"}
              </span>
            </div>
            <div className="obs-asset-meta">
              {group && <span className="obs-badge">{humanKey(group)}</span>}
              {a.last_materialized_at && <span className="obs-asset-time">{fmtTs(a.last_materialized_at)}</span>}
              {a.dagster_run_id && (
                <a className="obs-asset-run" href={`${dagsterBaseUrl}/runs/${a.dagster_run_id}`} target="_blank" rel="noopener noreferrer">
                  Run {a.dagster_run_id.slice(0, 8)}
                </a>
              )}
            </div>
          </div>
        );
      })}
    </div>
  );
}

// ── Files Panel ──────────────────────────────────────────────────────────────

function FilesPanel({ manifest }: { manifest: Record<string, unknown> | null }) {
  if (!manifest) return <p className="obs-empty">No manifest loaded.</p>;
  const artifacts = (manifest.artifacts ?? {}) as Record<string, { path?: string; row_count?: number; checksum?: string }>;
  const entries = Object.entries(artifacts);
  if (!entries.length) return <p className="obs-empty">No artifacts in manifest.</p>;
  const rowCounts = (manifest.row_counts ?? {}) as Record<string, number>;
  return (
    <div className="obs-file-list">
      {entries.map(([name, info]) => (
        <div key={name} className="obs-file-row">
          <span className="obs-file-icon">{name.endsWith(".json") || name === "manifest" ? "{}" : "P"}</span>
          <span className="obs-file-name">{name.includes("/") ? name.split("/").pop() : `${name}.parquet`}</span>
          <span className="obs-file-rows">{(info?.row_count ?? rowCounts[name] ?? 0).toLocaleString()} rows</span>
          {info?.checksum && <span className="obs-file-checksum" title={info.checksum}>{info.checksum.slice(0, 12)}</span>}
        </div>
      ))}
    </div>
  );
}

// ── Events Panel ─────────────────────────────────────────────────────────────

function EventsPanel({ events }: { events: Array<Record<string, unknown>> }) {
  if (!events.length) return <p className="obs-empty">No workflow events recorded.</p>;
  const actionColor: Record<string, string> = {
    capture_sources: "var(--accent-blue)",
    launch_pipeline_load: "var(--accent-blue)",
    set_review_state: "var(--accent-green)",
    reset_workbench: "var(--accent-red)",
    delete_source_files: "var(--accent-red)",
    set_pipeline_enabled: "var(--accent-amber)",
  };
  type GroupedEvent = { action_name: string; action_status: string; actor: string; notes: string; created_at: string; datasets: string[] };
  const grouped: GroupedEvent[] = [];
  for (const e of events) {
    const ts = String(e.created_at ?? "");
    const key = `${e.action_name}|${e.action_status}|${e.actor}`;
    const prev = grouped.length > 0 ? grouped[grouped.length - 1] : null;
    const prevKey = prev ? `${prev.action_name}|${prev.action_status}|${prev.actor}` : "";
    const sameWindow = prev && prevKey === key && Math.abs(new Date(ts).getTime() - new Date(prev.created_at).getTime()) < 2000;
    if (sameWindow && prev) {
      const ds = String(e.dataset_code ?? "");
      if (ds && !prev.datasets.includes(ds)) prev.datasets.push(ds);
    } else {
      const ds = String(e.dataset_code ?? "");
      grouped.push({
        action_name: String(e.action_name ?? ""),
        action_status: String(e.action_status ?? ""),
        actor: String(e.actor ?? ""),
        notes: String(e.notes ?? ""),
        created_at: ts,
        datasets: ds ? [ds] : [],
      });
    }
  }
  return (
    <div className="obs-event-feed">
      {grouped.map((e, i) => (
        <div key={i} className="obs-event-entry">
          <span className="obs-event-time">{fmtTs(e.created_at)}</span>
          <span className="obs-event-dot" style={{ background: actionColor[e.action_name] ?? "var(--text-dim)" }} />
          <div className="obs-event-body">
            <span className="obs-event-label">{humanKey(e.action_name)}</span>
            {e.actor && <span className="obs-event-actor">{e.actor}</span>}
            {e.notes && <span className="obs-event-detail">{e.notes}</span>}
            {e.datasets.length > 0 && <span className="obs-event-detail">{e.datasets.map(humanKey).join(", ")}</span>}
          </div>
        </div>
      ))}
    </div>
  );
}

// ── Run Panel ────────────────────────────────────────────────────────────────

function RunPanel({ runMeta }: { runMeta: Array<Record<string, unknown>> }) {
  if (!runMeta.length) return <p className="obs-empty">No run metadata available.</p>;
  const run = runMeta[0];
  return (
    <dl className="obs-kv obs-run-panel">
      {Object.entries(run)
        .filter(([, v]) => v != null && v !== "")
        .map(([k, v]) => {
          const val = typeof v === "object" ? JSON.stringify(v) : String(v);
          return (
            <React.Fragment key={k}>
              <dt>{humanKey(k)}</dt>
              <dd>{val}</dd>
            </React.Fragment>
          );
        })}
    </dl>
  );
}

// ── Manifest Panel ───────────────────────────────────────────────────────────

function ManifestPanel2({ manifest }: { manifest: Record<string, unknown> | null }) {
  if (!manifest) return <p className="obs-empty">No manifest loaded.</p>;
  const pills = ["pipeline_code", "business_date", "export_contract_code", "generated_at", "approved_by", "approved_at"];
  const sources = (manifest.source_artifacts ?? []) as Array<Record<string, unknown>>;
  return (
    <div>
      <div className="obs-manifest-pills">
        {pills.map((k) => manifest[k] != null && (
          <span key={k} className="obs-manifest-pill">
            <span className="obs-manifest-pill-label">{humanKey(k)}</span>
            <span className="obs-manifest-pill-value">{String(manifest[k])}</span>
          </span>
        ))}
      </div>
      {sources.length > 0 && (
        <>
          <div className="obs-section-label">Source Lineage</div>
          <div className="obs-file-list">
            {sources.map((s, i) => (
              <div key={i} className="obs-file-row">
                <span className="obs-file-icon">S</span>
                <span className="obs-file-name">{String(s.source_name ?? "")}</span>
                <span className="obs-file-rows">{Number(s.row_count ?? 0).toLocaleString()} rows</span>
                {s.content_checksum != null && <span className="obs-file-checksum" title={String(s.content_checksum)}>{String(s.content_checksum).slice(0, 12)}</span>}
              </div>
            ))}
          </div>
        </>
      )}
    </div>
  );
}

// ── Metrics Panel ────────────────────────────────────────────────────────────

type MetricRow = { asset_group: string; asset_name: string; metric_name: string; metric_value: number | null; row_count: number | null; measured_at: string | null; metadata: Record<string, unknown> };

function MetricsPanel({ metrics }: { metrics: MetricRow[] }) {
  if (!metrics.length) return <p className="obs-empty">No asset metrics recorded for this run.</p>;
  const groups = new Map<string, MetricRow[]>();
  for (const m of metrics) {
    const g = m.asset_group || "other";
    if (!groups.has(g)) groups.set(g, []);
    groups.get(g)!.push(m);
  }
  return (
    <div className="obs-metrics">
      {Array.from(groups.entries()).map(([group, items]) => (
        <div key={group} className="obs-metrics-group">
          <div className="obs-metrics-group-label">{humanKey(group)}</div>
          <div className="obs-metrics-cards">
            {items.map((m, i) => (
              <div key={i} className="obs-metric-card">
                <div className="obs-metric-value">{m.row_count != null ? m.row_count.toLocaleString() : "—"}</div>
                <div className="obs-metric-name">{humanKey(m.metric_name)}</div>
                <div className="obs-metric-asset">{m.asset_name.replace(/_/g, " ")}</div>
                {m.measured_at && <div className="obs-metric-time">{fmtTs(m.measured_at)}</div>}
              </div>
            ))}
          </div>
        </div>
      ))}
    </div>
  );
}

// ── Failures Panel ───────────────────────────────────────────────────────────

function FailuresPanel({ failures }: { failures: Array<Record<string, unknown>> }) {
  if (!failures.length) return (
    <div className="obs-no-failures">
      <span className="obs-no-failures-icon">&#10003;</span>
      <span>No pipeline failures recorded for this run.</span>
    </div>
  );
  return (
    <div className="obs-failure-list">
      {failures.map((f, i) => {
        const severity = String(f.severity ?? f.error_class ?? "error");
        return (
          <div key={i} className={`obs-failure-card ${severity === "warning" ? "warn" : "error"}`}>
            <div className="obs-failure-header">
              <span className="obs-failure-step">{String(f.step_name ?? f.failed_step ?? "Unknown step")}</span>
              <span className="obs-failure-stage">{String(f.stage ?? f.failed_stage ?? "")}</span>
            </div>
            <div className="obs-failure-message">{String(f.error_message ?? f.message ?? "No error message")}</div>
            {f.error_class != null && <div className="obs-failure-class">{String(f.error_class)}</div>}
            {f.created_at != null && <div className="obs-failure-time">{fmtTs(String(f.created_at))}</div>}
          </div>
        );
      })}
    </div>
  );
}

// ── Lineage Panel ────────────────────────────────────────────────────────────

type LineageChangeStatus = "all" | "corrected" | "superseded" | "created" | "deleted";

type LineageCounts = {
  pending: number;
  corrected: number;
  superseded: number;
  created: number;
  deleted: number;
  valid: number;
  invalid: number;
};

type LineageChangeRow = {
  dataset_code: string;
  review_table: string;
  review_row_id: number;
  label_primary: string;
  label_secondary: string;
  corrected_columns: string[];
  superseded_columns: string[];
  has_corrected: boolean;
  has_superseded: boolean;
  has_created: boolean;
  has_deleted: boolean;
  changed_at: string | null;
  changed_by: string | null;
  change_reason: string | null;
  current_row_hash: string | null;
  origin_row_hash: string | null;
  approval_state: string | null;
};

type LineageChangeReport = {
  run_id: string;
  status_filter: string;
  dataset_code?: string | null;
  offset: number;
  limit: number;
  total_row_count: number;
  rows: LineageChangeRow[];
};

type LineageTraceRow = {
  dataset_code: string;
  from_layer: string;
  from_table: string;
  from_row_hash: string;
  to_layer: string;
  to_table: string;
  to_row_hash: string;
  relationship_type: string;
  recorded_at?: string | null;
};

const LINEAGE_FILTERS: Array<{ key: LineageChangeStatus; label: string }> = [
  { key: "all", label: "All" },
  { key: "corrected", label: "Corrected" },
  { key: "superseded", label: "Superseded" },
  { key: "created", label: "Created" },
  { key: "deleted", label: "Deleted" },
];
const LINEAGE_ROWS_PER_PAGE = 10;
const EMPTY_LINEAGE_COUNTS: LineageCounts = {
  pending: 0,
  corrected: 0,
  superseded: 0,
  created: 0,
  deleted: 0,
  valid: 0,
  invalid: 0,
};

function shortHash(hash: string | null | undefined): string {
  return hash ? hash.slice(0, 8) : "—";
}

function changeRowKey(row: Pick<LineageChangeRow, "review_table" | "review_row_id">): string {
  return `${row.review_table}:${row.review_row_id}`;
}

function readStringArray(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value
    .map((entry) => (entry == null ? "" : String(entry).trim()))
    .filter(Boolean);
}

function normalizeLineageChangeRow(row: Record<string, unknown>): LineageChangeRow {
  return {
    dataset_code: String(row.dataset_code ?? ""),
    review_table: String(row.review_table ?? ""),
    review_row_id: Number(row.review_row_id ?? 0),
    label_primary: String(row.label_primary ?? row.review_row_id ?? ""),
    label_secondary: String(row.label_secondary ?? ""),
    corrected_columns: readStringArray(row.corrected_columns),
    superseded_columns: readStringArray(row.superseded_columns),
    has_corrected: Boolean(row.has_corrected),
    has_superseded: Boolean(row.has_superseded),
    has_created: Boolean(row.has_created),
    has_deleted: Boolean(row.has_deleted),
    changed_at: row.changed_at == null ? null : String(row.changed_at),
    changed_by: row.changed_by == null ? null : String(row.changed_by),
    change_reason: row.change_reason == null ? null : String(row.change_reason),
    current_row_hash: row.current_row_hash == null ? null : String(row.current_row_hash),
    origin_row_hash: row.origin_row_hash == null ? null : String(row.origin_row_hash),
    approval_state: row.approval_state == null ? null : String(row.approval_state),
  };
}

function lineageBadgeTone(row: LineageChangeRow): string[] {
  const tones: string[] = [];
  if (row.has_corrected) tones.push("corrected");
  if (row.has_superseded) tones.push("superseded");
  if (row.has_created) tones.push("created");
  if (row.has_deleted) tones.push("deleted");
  return tones;
}

function lineageBadgeLabel(tone: string): string {
  switch (tone) {
    case "corrected":
      return "Corrected";
    case "superseded":
      return "Superseded";
    case "created":
      return "Created";
    case "deleted":
      return "Deleted";
    default:
      return humanKey(tone);
  }
}

function lineageFieldSummary(row: LineageChangeRow): string {
  const fields = Array.from(new Set([...row.corrected_columns, ...row.superseded_columns])).map(humanKey);
  if (row.has_created && fields.length === 0) return "Row created";
  if (row.has_deleted && fields.length === 0) return "Row deleted";
  if (fields.length === 0) return "Row-level change";
  if (fields.length === 1) return fields[0];
  if (fields.length === 2) return `${fields[0]}, ${fields[1]}`;
  return `${fields[0]}, ${fields[1]} +${fields.length - 2}`;
}

function diffEditedEntries(diff: Record<string, unknown> | null): Array<{
  column: string;
  oldValue: string;
  newValue: string;
  changedBy: string;
  changedAt: string;
  reason: string;
}> {
  const edited =
    diff?.edited_cells && typeof diff.edited_cells === "object"
      ? (diff.edited_cells as Record<string, unknown>)
      : {};
  return Object.entries(edited)
    .filter(([column]) => !column.startsWith("__"))
    .map(([column, value]) => {
      const payload = value && typeof value === "object" ? (value as Record<string, unknown>) : {};
      return {
        column,
        oldValue: payload.old == null ? "" : formatCellValue(payload.old, column),
        newValue: payload.new == null ? "" : formatCellValue(payload.new, column),
        changedBy: payload.changed_by == null ? "" : String(payload.changed_by),
        changedAt: payload.changed_at == null ? "" : String(payload.changed_at),
        reason: payload.reason == null ? "" : String(payload.reason),
      };
    });
}

function readTraceHash(value: unknown): string | null {
  if (value == null) return null;
  const hash = String(value).trim();
  return hash ? hash : null;
}

function lineageCurrentHash(row: LineageChangeRow, diff: Record<string, unknown> | null): string | null {
  return readTraceHash(diff?.current_row_hash) ?? readTraceHash(row.current_row_hash);
}

function lineageOriginHash(row: LineageChangeRow, diff: Record<string, unknown> | null): string | null {
  return readTraceHash(diff?.origin_mart_row_hash) ?? readTraceHash(row.origin_row_hash);
}

function lineageTraceHashes(row: LineageChangeRow, diff: Record<string, unknown> | null): string[] {
  return Array.from(
    new Set(
      [
        lineageOriginHash(row, diff),
        lineageCurrentHash(row, diff),
      ].filter((hash): hash is string => Boolean(hash)),
    ),
  );
}

function LineagePanel({ runId }: { runId: string | null }) {
  const [datasetOptions, setDatasetOptions] = useState<string[]>([]);
  const [datasetFilter, setDatasetFilter] = useState("all");
  const [statusFilter, setStatusFilter] = useState<LineageChangeStatus>("all");
  const [pageOffset, setPageOffset] = useState(0);
  const [counts, setCounts] = useState<LineageCounts>(EMPTY_LINEAGE_COUNTS);
  const [report, setReport] = useState<LineageChangeReport | null>(null);
  const [reportLoading, setReportLoading] = useState(false);
  const [reportError, setReportError] = useState("");
  const [selectedChangeKey, setSelectedChangeKey] = useState<string | null>(null);
  const [selectedDiff, setSelectedDiff] = useState<Record<string, unknown> | null>(null);
  const [traceRows, setTraceRows] = useState<LineageTraceRow[]>([]);
  const [resolvedTraceHash, setResolvedTraceHash] = useState<string | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState("");

  useEffect(() => {
    api.getDatasetList()
      .then((rows) => {
        setDatasetOptions(Array.from(new Set(rows.map((row) => row.dataset_code))).sort());
      })
      .catch(() => setDatasetOptions([]));
  }, []);

  const availableLineageFilters = useMemo(
    () =>
      datasetFilter === "security_master"
        ? LINEAGE_FILTERS.filter((filter) => filter.key !== "created" && filter.key !== "deleted")
        : LINEAGE_FILTERS,
    [datasetFilter],
  );

  useEffect(() => {
    if (
      datasetFilter === "security_master" &&
      (statusFilter === "created" || statusFilter === "deleted")
    ) {
      setStatusFilter("all");
    }
  }, [datasetFilter, statusFilter]);

  useEffect(() => {
    setPageOffset(0);
    setSelectedChangeKey(null);
  }, [datasetFilter, statusFilter, runId]);

  useEffect(() => {
    if (!runId) {
      setCounts(EMPTY_LINEAGE_COUNTS);
      return;
    }
    const datasetCode = datasetFilter === "all" ? undefined : datasetFilter;
    api.getRowActionCounts(runId, datasetCode)
      .then(setCounts)
      .catch(() => setCounts(EMPTY_LINEAGE_COUNTS));
  }, [datasetFilter, runId]);

  useEffect(() => {
    if (!runId) {
      setReport(null);
      setReportError("");
      return;
    }
    let cancelled = false;
    const datasetCode = datasetFilter === "all" ? undefined : datasetFilter;
    setReportLoading(true);
    setReportError("");
    api.getReviewChangeReport(runId, statusFilter, LINEAGE_ROWS_PER_PAGE, pageOffset, datasetCode)
      .then((payload) => {
        if (cancelled) return;
        setReport({
          ...payload,
          rows: (payload.rows ?? []).map((row) => normalizeLineageChangeRow(row as Record<string, unknown>)),
        });
      })
      .catch((error) => {
        if (cancelled) return;
        setReport(null);
        setReportError(error instanceof Error ? error.message : "Unable to load review changes.");
      })
      .finally(() => {
        if (!cancelled) setReportLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [datasetFilter, pageOffset, runId, statusFilter]);

  useEffect(() => {
    if (!report?.rows.length) {
      setSelectedChangeKey(null);
      return;
    }
    if (!selectedChangeKey || !report.rows.some((row) => changeRowKey(row) === selectedChangeKey)) {
      setSelectedChangeKey(changeRowKey(report.rows[0]));
    }
  }, [report, selectedChangeKey]);

  const selectedRow = useMemo(
    () => report?.rows.find((row) => changeRowKey(row) === selectedChangeKey) ?? report?.rows[0] ?? null,
    [report, selectedChangeKey],
  );

  useEffect(() => {
    if (!selectedRow) {
      setSelectedDiff(null);
      setTraceRows([]);
      setResolvedTraceHash(null);
      setDetailError("");
      return;
    }
    let cancelled = false;
    setDetailLoading(true);
    setDetailError("");
    setSelectedDiff(null);
    setTraceRows([]);
    setResolvedTraceHash(null);
    api.getRowDiff(selectedRow.review_table, selectedRow.review_row_id)
      .then(async (diff) => {
        if (cancelled) return;
        setSelectedDiff(diff);
        const candidates = lineageTraceHashes(selectedRow, diff as Record<string, unknown>);
        if (candidates.length === 0) return;
        for (const traceHash of candidates) {
          const rows = await api.getLineage(traceHash, runId ?? undefined);
          if (cancelled) return;
          if (rows.length > 0) {
            setResolvedTraceHash(traceHash);
            setTraceRows(rows as LineageTraceRow[]);
            return;
          }
        }
        setResolvedTraceHash(candidates[0] ?? null);
      })
      .catch(() => {
        if (!cancelled) setDetailError("Unable to load change detail for the selected review row.");
      })
      .finally(() => {
        if (!cancelled) setDetailLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedRow]);

  const detailEntries = useMemo(() => diffEditedEntries(selectedDiff), [selectedDiff]);
  const selectedCurrentHash = useMemo(
    () => (selectedRow ? lineageCurrentHash(selectedRow, selectedDiff) : null),
    [selectedDiff, selectedRow],
  );
  const selectedOriginHash = useMemo(
    () => (selectedRow ? lineageOriginHash(selectedRow, selectedDiff) : null),
    [selectedDiff, selectedRow],
  );
  const pageNumber = report ? Math.floor(report.offset / report.limit) + 1 : 1;
  const pageCount = report ? Math.max(1, Math.ceil(report.total_row_count / report.limit)) : 1;
  const visibleStart = report && report.total_row_count > 0 ? report.offset + 1 : 0;
  const visibleEnd = report ? Math.min(report.offset + report.limit, report.total_row_count) : 0;

  if (!runId) {
    return <p className="obs-empty">Choose a run to inspect review changes.</p>;
  }

  return (
    <div className="obs-lineage">
      <div className="obs-lineage-summary">
        <div className="obs-lineage-kpi">
          <span className="obs-lineage-kpi-label">Corrected</span>
          <span className="obs-lineage-kpi-value">{counts.corrected.toLocaleString()}</span>
        </div>
        <div className="obs-lineage-kpi">
          <span className="obs-lineage-kpi-label">Superseded</span>
          <span className="obs-lineage-kpi-value">{counts.superseded.toLocaleString()}</span>
        </div>
        <div className="obs-lineage-kpi">
          <span className="obs-lineage-kpi-label">Created</span>
          <span className="obs-lineage-kpi-value">{counts.created.toLocaleString()}</span>
        </div>
        <div className="obs-lineage-kpi">
          <span className="obs-lineage-kpi-label">Deleted</span>
          <span className="obs-lineage-kpi-value">{counts.deleted.toLocaleString()}</span>
        </div>
      </div>

      <div className="obs-lineage-toolbar">
        <div className="obs-lineage-filter-group">
          <label className="obs-lineage-filter-label" htmlFor="obs-lineage-dataset">
            Dataset
          </label>
          <select
            id="obs-lineage-dataset"
            className="obs-select obs-lineage-filter-select"
            value={datasetFilter}
            onChange={(e) => setDatasetFilter(e.target.value)}
          >
            <option value="all">All datasets</option>
            {datasetOptions.map((dataset) => (
              <option key={dataset} value={dataset}>
                {humanKey(dataset)}
              </option>
            ))}
          </select>
        </div>

        <div className="obs-lineage-filter-group obs-lineage-filter-group--search">
          <label className="obs-lineage-filter-label">Report</label>
          <div className="obs-lineage-ledger-subtitle">
            Only changed review rows are shown in this panel.
          </div>
        </div>
      </div>

      <div className="obs-lineage-state-strip">
        {availableLineageFilters.map((filter) => (
          <button
            key={filter.key}
            type="button"
            className={`obs-lineage-state-filter${statusFilter === filter.key ? " active" : ""}`}
            onClick={() => setStatusFilter(filter.key)}
          >
            {filter.label}
          </button>
        ))}
      </div>

      {reportError && <p className="obs-empty">{reportError}</p>}

      <div className="obs-lineage-detail-grid">
        <div className="obs-lineage-trace-panel">
          {selectedRow ? (
            <>
              <div className="obs-lineage-trace-panel-header">
                <div>
                  <div className="obs-section-label">Change Detail</div>
                  <div className="obs-lineage-trace-panel-title">{selectedRow.label_primary}</div>
                  <div className="obs-lineage-ledger-subtitle">
                    {selectedRow.label_secondary || humanKey(selectedRow.dataset_code)}
                  </div>
                </div>
                <div className="obs-lineage-chip-list">
                  {lineageBadgeTone(selectedRow).map((tone) => (
                    <span key={tone} className={`obs-lineage-state obs-lineage-state--${tone}`}>
                      {lineageBadgeLabel(tone)}
                    </span>
                  ))}
                </div>
              </div>

              <div className="obs-lineage-stat-grid obs-lineage-stat-grid--trace">
                <div className="obs-lineage-stat">
                  <span className="obs-lineage-stat-label">Review row</span>
                  <span className="obs-lineage-stat-value">{selectedRow.review_row_id.toLocaleString()}</span>
                </div>
                <div className="obs-lineage-stat">
                  <span className="obs-lineage-stat-label">Approval</span>
                  <span className="obs-lineage-stat-value">{humanKey(selectedRow.approval_state ?? "unknown")}</span>
                </div>
                <div className="obs-lineage-stat">
                  <span className="obs-lineage-stat-label">Changed at</span>
                  <span className="obs-lineage-stat-value">{fmtTs(selectedRow.changed_at)}</span>
                </div>
                <div className="obs-lineage-stat">
                  <span className="obs-lineage-stat-label">Changed by</span>
                  <span className="obs-lineage-stat-value">{selectedRow.changed_by || "system"}</span>
                </div>
              </div>

              {selectedRow.change_reason && (
                <>
                  <div className="obs-section-label">Reason</div>
                  <div className="obs-lineage-metadata">
                    <div className="obs-lineage-metadata-row">
                      <span className="obs-lineage-metadata-key">Change reason</span>
                      <span className="obs-lineage-full-hash">{selectedRow.change_reason}</span>
                    </div>
                  </div>
                </>
              )}

              <div className="obs-section-label">Fields of interest</div>
              <div className="obs-lineage-chip-list obs-lineage-chip-list--fields">
                {selectedRow.has_created && <span className="obs-lineage-chip obs-lineage-chip--created">Row created</span>}
                {selectedRow.has_deleted && <span className="obs-lineage-chip obs-lineage-chip--deleted">Row deleted</span>}
                {selectedRow.corrected_columns.map((column) => (
                  <span key={`corrected:${column}`} className="obs-lineage-chip obs-lineage-chip--corrected">
                    {humanKey(column)}
                  </span>
                ))}
                {selectedRow.superseded_columns.map((column) => (
                  <span key={`superseded:${column}`} className="obs-lineage-chip obs-lineage-chip--superseded">
                    {humanKey(column)}
                  </span>
                ))}
                {!selectedRow.has_created &&
                  !selectedRow.has_deleted &&
                  selectedRow.corrected_columns.length === 0 &&
                  selectedRow.superseded_columns.length === 0 && (
                    <span className="obs-lineage-chip">Row-level audit event</span>
                  )}
              </div>

              {detailEntries.length > 0 && (
                <>
                  <div className="obs-section-label">Edited values</div>
                  <div className="obs-lineage-change-stack">
                    {detailEntries.map((entry) => (
                      <div key={entry.column} className="obs-lineage-change-entry">
                        <div className="obs-lineage-change-name">{humanKey(entry.column)}</div>
                        <div className="obs-lineage-change-values">
                          <span className="obs-lineage-change-old">{entry.oldValue || "—"}</span>
                          <span className="obs-lineage-arrow">&#8594;</span>
                          <span className="obs-lineage-change-new">{entry.newValue || "—"}</span>
                        </div>
                        {(entry.reason || entry.changedBy || entry.changedAt) && (
                          <div className="obs-lineage-change-meta">
                            {entry.changedBy && <span>{entry.changedBy}</span>}
                            {entry.changedAt && <span>{fmtTs(entry.changedAt)}</span>}
                            {entry.reason && <span>{entry.reason}</span>}
                          </div>
                        )}
                      </div>
                    ))}
                  </div>
                </>
              )}

              <div className="obs-section-label">Row hashes</div>
              <div className="obs-lineage-metadata">
                <div className="obs-lineage-metadata-row">
                  <span className="obs-lineage-metadata-key">Current</span>
                  <code className="obs-lineage-full-hash">{selectedCurrentHash || "—"}</code>
                </div>
                <div className="obs-lineage-metadata-row">
                  <span className="obs-lineage-metadata-key">Origin</span>
                  <code className="obs-lineage-full-hash">{selectedOriginHash || "—"}</code>
                </div>
                {resolvedTraceHash && (
                  <div className="obs-lineage-metadata-row">
                    <span className="obs-lineage-metadata-key">Trace lookup</span>
                    <code className="obs-lineage-full-hash">{resolvedTraceHash}</code>
                  </div>
                )}
              </div>

              <div className="obs-section-label">Row trace</div>
              {detailLoading ? (
                <p className="obs-empty">Loading change detail…</p>
              ) : detailError ? (
                <p className="obs-empty">{detailError}</p>
              ) : traceRows.length > 0 ? (
                <div className="obs-lineage-trace">
                  {traceRows.map((row, index) => (
                    <div key={`${row.from_row_hash}:${row.to_row_hash}:${index}`} className="obs-lineage-trace-row">
                      <div className="obs-lineage-pair obs-lineage-pair--trace">
                        <span className="obs-lineage-layer">{String(row.from_layer ?? "")}</span>
                        <span className="obs-lineage-table">{String(row.from_table ?? "")}</span>
                        <span className="obs-lineage-hash">{shortHash(String(row.from_row_hash ?? ""))}</span>
                        <span className="obs-lineage-arrow">&#8594;</span>
                        <span className="obs-lineage-layer">{String(row.to_layer ?? "")}</span>
                        <span className="obs-lineage-table">{String(row.to_table ?? "")}</span>
                        <span className="obs-lineage-hash">{shortHash(String(row.to_row_hash ?? ""))}</span>
                      </div>
                      <div className="obs-lineage-trace-meta">
                        <span>{humanKey(String(row.relationship_type ?? ""))}</span>
                        {row.recorded_at && <span>{fmtTs(String(row.recorded_at))}</span>}
                      </div>
                    </div>
                  ))}
                </div>
              ) : selectedRow.has_created && !selectedOriginHash ? (
                <p className="obs-empty">This row was created in review, so there is no upstream source lineage for it yet.</p>
              ) : (
                <p className="obs-empty">No row lineage trace was found for this row in the selected run.</p>
              )}
            </>
          ) : (
            <div className="obs-context-empty">
              <div className="obs-context-empty-title">No changed row selected</div>
              <p>Select a changed review row to inspect its fields and lineage trace.</p>
            </div>
          )}
        </div>

        <div className="obs-lineage-inspector">
          <div className="obs-lineage-inspector-header">
            <div>
              <div className="obs-lineage-inspector-overline">Review Change Report</div>
              <h3 className="obs-lineage-inspector-title">
                {statusFilter === "all" ? "All changed rows" : `${humanKey(statusFilter)} rows`}
              </h3>
            </div>
            {report && (
              <div className="obs-lineage-ledger-subtitle">
                {visibleStart.toLocaleString()}-{visibleEnd.toLocaleString()} of {report.total_row_count.toLocaleString()}
              </div>
            )}
          </div>

          <div className="obs-lineage-rows-header">
            <div className="obs-lineage-ledger-subtitle">
              Only review rows with corrections, supersessions, creations, or deletions are shown.
            </div>
            {report && report.total_row_count > report.limit && (
              <div className="obs-lineage-pagination">
                <button
                  type="button"
                  className="ghost-button obs-lineage-pagination-button"
                  disabled={pageOffset <= 0 || reportLoading}
                  onClick={() => setPageOffset((current) => Math.max(0, current - LINEAGE_ROWS_PER_PAGE))}
                >
                  Previous
                </button>
                <span className="obs-lineage-pagination-info">
                  Page {pageNumber.toLocaleString()} of {pageCount.toLocaleString()}
                </span>
                <button
                  type="button"
                  className="ghost-button obs-lineage-pagination-button"
                  disabled={pageOffset + LINEAGE_ROWS_PER_PAGE >= report.total_row_count || reportLoading}
                  onClick={() => setPageOffset((current) => current + LINEAGE_ROWS_PER_PAGE)}
                >
                  Next
                </button>
              </div>
            )}
          </div>

          {reportLoading ? (
            <p className="obs-empty">Loading changed rows…</p>
          ) : report && report.rows.length > 0 ? (
            <div className="obs-lineage-row-table">
              <div className="obs-lineage-row-head">
                <span>Row</span>
                <span>Change</span>
                <span>Fields</span>
                <span>When</span>
              </div>
              {report.rows.map((row) => {
                const isActive = selectedRow ? changeRowKey(row) === changeRowKey(selectedRow) : false;
                return (
                  <button
                    key={changeRowKey(row)}
                    type="button"
                    className={`obs-lineage-row${isActive ? " active" : ""}`}
                    onClick={() => setSelectedChangeKey(changeRowKey(row))}
                  >
                    <div className="obs-lineage-exception-entity">
                      <span className="obs-lineage-entity-name">{row.label_primary}</span>
                      {row.label_secondary && <span className="obs-lineage-entity-detail">{row.label_secondary}</span>}
                    </div>
                    <div className="obs-lineage-chip-list">
                      {lineageBadgeTone(row).map((tone) => (
                        <span key={tone} className={`obs-lineage-state obs-lineage-state--${tone}`}>
                          {lineageBadgeLabel(tone)}
                        </span>
                      ))}
                    </div>
                    <div className="obs-lineage-row-fields">{lineageFieldSummary(row)}</div>
                    <div className="obs-lineage-row-meta">
                      <span>{fmtTs(row.changed_at)}</span>
                      <span>{row.changed_by || "system"}</span>
                    </div>
                  </button>
                );
              })}
            </div>
          ) : (
            <p className="obs-empty">No review changes recorded for the current run and filters.</p>
          )}
        </div>
      </div>
    </div>
  );
}

// ── Main Component ───────────────────────────────────────────────────────────

export function ObservabilityTab() {
  const [dates, setDates] = useState<AuditDateEntry[]>([]);
  const [bundles, setBundles] = useState<AuditBundleSummary[]>([]);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [selectedDate, setSelectedDate] = useState<string | null>(null);
  const [pipelineCode, setPipelineCode] = useState("");

  const [activePanel, setActivePanel] = useState<ObsPanel>("steps");
  const [steps, setSteps] = useState<PipelineStepRun[]>([]);
  const [assetState, setAssetState] = useState<PipelineAssetState | null>(null);
  const [manifest, setManifest] = useState<Record<string, unknown> | null>(null);
  const [events, setEvents] = useState<Array<Record<string, unknown>>>([]);
  const [runMeta, setRunMeta] = useState<Array<Record<string, unknown>>>([]);
  const [metrics, setMetrics] = useState<MetricRow[]>([]);
  const [failures, setFailures] = useState<Array<Record<string, unknown>>>([]);
  const [loading, setLoading] = useState(false);

  const loadDates = useCallback(async () => {
    try {
      const d = await api.getAuditDates();
      setDates(d);
      if (d.length > 0) {
        const latest = d[0];
        setSelectedDate(latest.business_date);
        const b = await api.getAuditBundles(latest.business_date);
        setBundles(b);
        if (b.length > 0) setSelectedRunId(b[0].run_id);
      }
      const ds = await api.getDatasetList();
      if (ds.length > 0) setPipelineCode(ds[0].pipeline_code);
    } catch { /* ignore */ }
  }, []);

  useEffect(() => { void loadDates(); }, [loadDates]);

  const loadRunData = useCallback(async () => {
    if (!selectedRunId || !selectedDate) return;
    setLoading(true);
    try {
      const [ps, m] = await Promise.all([
        api.getPipelineSteps(selectedRunId).catch(() => []),
        api.getAuditManifest(selectedDate, selectedRunId).catch(() => null),
      ]);
      setSteps(ps);
      setManifest(m as Record<string, unknown> | null);
      if (pipelineCode) {
        api.getAssetState(pipelineCode).then(setAssetState).catch(() => setAssetState(null));
      }
      api.getWorkflowEvents(selectedRunId)
        .then(setEvents)
        .catch(() => setEvents([]));
      api.getAuditArtifactPage(selectedDate, selectedRunId, "run_metadata", 500, 0)
        .then((p) => {
          const cols = p.columns ?? [];
          setRunMeta((p.rows ?? []).map((row) => Object.fromEntries(cols.map((c, i) => [c, row[i]]))));
        })
        .catch(() => setRunMeta([]));
      api.getPipelineMetrics(selectedRunId)
        .then((m) => setMetrics(m as MetricRow[]))
        .catch(() => setMetrics([]));
      api.getFailures(selectedRunId)
        .then(setFailures)
        .catch(() => setFailures([]));
    } catch { /* ignore */ } finally {
      setLoading(false);
    }
  }, [selectedRunId, selectedDate, pipelineCode]);

  useEffect(() => { void loadRunData(); }, [loadRunData]);

  const handleRunChange = (e: React.ChangeEvent<HTMLSelectElement>) => {
    const rid = e.target.value;
    setSelectedRunId(rid);
    const bundle = bundles.find((b) => b.run_id === rid);
    if (bundle) setSelectedDate(bundle.business_date);
  };

  const handleDateChange = async (e: React.ChangeEvent<HTMLSelectElement>) => {
    const d = e.target.value;
    setSelectedDate(d);
    try {
      const b = await api.getAuditBundles(d);
      setBundles(b);
      if (b.length > 0) setSelectedRunId(b[0].run_id);
    } catch { /* ignore */ }
  };

  const panels: Array<{ key: ObsPanel; label: string }> = [
    { key: "steps", label: "Steps" },
    { key: "metrics", label: "Metrics" },
    { key: "assets", label: "Assets" },
    { key: "failures", label: "Failures" },
    { key: "lineage", label: "Lineage" },
    { key: "files", label: "Files" },
    { key: "events", label: "Events" },
    { key: "run", label: "Run" },
    { key: "manifest", label: "Manifest" },
  ];

  return (
    <section className="tab-grid obs-layout">
      <div className="panel wide-panel">
        <div className="panel-header">
          <h2>Observability</h2>
          <div className="obs-run-selector">
            {dates.length > 0 && (
              <select value={selectedDate ?? ""} onChange={(e) => void handleDateChange(e)} className="obs-select">
                {dates.map((d) => (
                  <option key={d.business_date} value={d.business_date}>{d.business_date}</option>
                ))}
              </select>
            )}
            {bundles.length > 0 && (
              <select value={selectedRunId ?? ""} onChange={handleRunChange} className="obs-select">
                {bundles.map((b) => (
                  <option key={b.run_id} value={b.run_id}>
                    {b.pipeline_code} — {b.run_id.slice(0, 8)}
                  </option>
                ))}
              </select>
            )}
            <button className="ghost-button" onClick={() => void loadRunData()} type="button">Refresh</button>
          </div>
        </div>

        {loading && <p className="muted">Loading…</p>}

        <div className="obs-content">
          <nav className="obs-tab-strip">
            {panels.map((p) => (
              <button
                key={p.key}
                type="button"
                className={`obs-tab ${activePanel === p.key ? "active" : ""}`}
                onClick={() => setActivePanel(p.key)}
              >
                {p.label}
              </button>
            ))}
          </nav>

          <div className="obs-panel-body">
            {activePanel === "steps" && <StepsPanel steps={steps} />}
            {activePanel === "metrics" && <MetricsPanel metrics={metrics} />}
            {activePanel === "assets" && <AssetsPanel assetState={assetState} />}
            {activePanel === "failures" && <FailuresPanel failures={failures} />}
            {activePanel === "lineage" && <LineagePanel runId={selectedRunId} />}
            {activePanel === "files" && <FilesPanel manifest={manifest} />}
            {activePanel === "events" && <EventsPanel events={events} />}
            {activePanel === "run" && <RunPanel runMeta={runMeta} />}
            {activePanel === "manifest" && <ManifestPanel2 manifest={manifest} />}
          </div>
        </div>

      </div>
    </section>
  );
}
