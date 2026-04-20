import { useEffect, useRef, useState } from "react";

import type {
  AssetMaterializationState,
  DashboardApprovalBreakdown,
  DashboardColumnProfile,
  DashboardDataProfile,
  PipelineAssetState,
} from "@dagflow/shared-types";

import { api, apiBaseUrl, DATA_CHANGED_EVENT } from "../api";
import { highlightSql } from "../sqlHighlight";
import dagTopology from "../generated/dag_topology.json";

function SqlHighlight({ sql }: { sql: string }) {
  const tokens = highlightSql(sql);
  return (
    <pre className="dash-sql-pre">
      <code>
        {tokens.map((t, i) =>
          t.cls ? <span key={i} className={t.cls}>{t.text}</span> : t.text,
        )}
      </code>
    </pre>
  );
}

type DagNode = {
  id: string;
  label: string;
  groupName: string;
  metadata: Record<string, string | undefined>;
  assetKeys?: string[];
};

type DagWorkflow = {
  workflow: string;
  nodes: DagNode[];
  edges: [string, string][];
};

type DbtModelCard = {
  name: string;
  relation: string;
  materialization: string;
  purpose: string;
  significance: string;
  tool: string;
  inputs: string[];
};

const INTERNAL_COLUMNS = new Set([
  "run_id", "review_row_id", "row_hash", "source_payload_hash",
  "source_file_id", "row_version", "origin_mart_row_id",
  "origin_mart_row_hash", "current_row_hash", "pipeline_code",
  "dataset_code", "created_at", "updated_at", "edited_cells",
  "manual_edit_count", "review_notes", "source_record_id",
]);

function isInternalColumn(name: string): boolean {
  if (INTERNAL_COLUMNS.has(name)) return true;
  if (name.endsWith("_override")) return true;
  return false;
}

function shortRunId(runId: string | null | undefined) {
  return runId ? `${runId.slice(0, 8)}\u2026` : "\u2014";
}

function colLabel(name: string) {
  return name.replace(/_/g, " ");
}

function buildDonutGradient(slices: Array<{ value: number; color: string }>) {
  const total = slices.reduce((s, p) => s + p.value, 0);
  if (total <= 0) return undefined;
  let current = 0;
  const stops = slices.map((slice) => {
    const start = current;
    current += (slice.value / total) * 100;
    return `${slice.color} ${start}% ${current}%`;
  });
  return `conic-gradient(${stops.join(", ")})`;
}

function completenessColor(pct: number) {
  if (pct >= 95) return "var(--accent-green)";
  if (pct >= 80) return "var(--accent-amber)";
  return "var(--accent-red)";
}

function getWorkflowTopology(): DagWorkflow | null {
  const workflows = dagTopology as unknown as Record<string, DagWorkflow>;
  const keys = Object.keys(workflows);
  return keys.length > 0 ? workflows[keys[0]] : null;
}

function extractDbtModels(): DbtModelCard[] {
  const topology = getWorkflowTopology();
  if (!topology) return [];
  const models: DbtModelCard[] = [];
  const edgeMap = new Map<string, string[]>();
  for (const [from, to] of topology.edges) {
    if (!edgeMap.has(to)) edgeMap.set(to, []);
    edgeMap.get(to)!.push(from);
  }
  for (const node of topology.nodes) {
    if (node.metadata?.dagflow_tool !== "dbt") continue;
    const inputNodeIds = edgeMap.get(node.id) ?? [];
    const inputs = inputNodeIds.map((id) => {
      const src = topology.nodes.find((n) => n.id === id);
      return src ? src.label.replace(/\n/g, " ") : id;
    });
    models.push({
      name: node.label.replace(/\n/g, " "),
      relation: node.metadata?.dagflow_relation ?? "",
      materialization: node.metadata?.dagflow_materialization ?? "view",
      purpose: node.metadata?.dagflow_business_purpose ?? "",
      significance: node.metadata?.dagflow_business_significance ?? "",
      tool: "dbt",
      inputs,
    });
  }
  return models;
}


function OverviewStrip({ profile }: { profile: DashboardDataProfile }) {
  return (
    <div className="dash-context-strip">
      <div className="dash-pill">
        <span>Business date</span>
        <strong>{profile.business_date ?? "\u2014"}</strong>
      </div>
      <div className="dash-pill">
        <span>Run</span>
        <strong>{shortRunId(profile.run_id)}</strong>
      </div>
      <div className="dash-pill">
        <span>Rows</span>
        <strong>{profile.row_count.toLocaleString()}</strong>
      </div>
      <div className="dash-pill">
        <span>Columns</span>
        <strong>{profile.column_count}</strong>
      </div>
      <div className="dash-pill">
        <span>Edited</span>
        <strong>{profile.edited_row_count}</strong>
      </div>
      {profile.approval_breakdown.length > 0 ? (
        <div className="dash-pill">
          <span>Status</span>
          <strong>{profile.approval_breakdown[0].state.replace(/_/g, " ")}</strong>
        </div>
      ) : null}
    </div>
  );
}


function CompletenessHistogram({ columns }: { columns: DashboardColumnProfile[] }) {
  const incomplete = columns.filter(
    (c) => !isInternalColumn(c.name) && c.completeness_pct > 0 && c.completeness_pct < 100,
  );

  if (!incomplete.length) {
    return (
      <div className="dash-check-box">
        <svg className="dash-check-icon" viewBox="0 0 48 48" fill="none">
          <circle cx="24" cy="24" r="22" fill="var(--accent-green)" opacity="0.12" />
          <circle cx="24" cy="24" r="22" stroke="var(--accent-green)" strokeWidth="2" opacity="0.3" />
          <path d="M14 24.5L21 31.5L34 17.5" stroke="var(--accent-green)" strokeWidth="3.5" strokeLinecap="round" strokeLinejoin="round" />
        </svg>
      </div>
    );
  }

  const sorted = [...incomplete].sort((a, b) => a.completeness_pct - b.completeness_pct);

  return (
    <div className="dash-histogram">
      {sorted.map((col) => {
        const height = Math.max(6, col.completeness_pct);
        return (
          <div
            className="dash-bar-col"
            key={col.name}
            title={`${colLabel(col.name)}: ${col.completeness_pct}% complete\n${col.null_count} nulls of ${col.total_count}`}
          >
            <span className="dash-bar-val">{col.completeness_pct}%</span>
            <div className="dash-bar-track">
              <div
                className="dash-bar-fill"
                style={{
                  height: `${height}%`,
                  backgroundColor: completenessColor(col.completeness_pct),
                }}
              />
            </div>
            <span className="dash-bar-label">{colLabel(col.name)}</span>
          </div>
        );
      })}
    </div>
  );
}


function IssueDonut({ profile }: { profile: DashboardDataProfile }) {
  const cats = profile.issue_summary.by_category;
  const total = profile.issue_summary.total;

  if (!cats.length) {
    return (
      <div className="dash-check-box">
        <svg className="dash-check-icon" viewBox="0 0 48 48" fill="none">
          <circle cx="24" cy="24" r="22" fill="var(--accent-green)" opacity="0.12" />
          <circle cx="24" cy="24" r="22" stroke="var(--accent-green)" strokeWidth="2" opacity="0.3" />
          <path d="M14 24.5L21 31.5L34 17.5" stroke="var(--accent-green)" strokeWidth="3.5" strokeLinecap="round" strokeLinejoin="round" />
        </svg>
      </div>
    );
  }

  const gradient = buildDonutGradient(
    cats.map((c) => ({ value: c.count, color: c.color })),
  );

  return (
    <div className="dash-donut-wrap">
      <div
        className="dash-donut"
        style={gradient ? { backgroundImage: gradient } : undefined}
      >
        <div className="dash-donut-hole">
          <strong>{total}</strong>
          <span>issues</span>
        </div>
      </div>
      <div className="dash-legend">
        {cats.map((c) => (
          <div className="dash-legend-row" key={c.category}>
            <span className="dash-legend-swatch" style={{ backgroundColor: c.color }} />
            <span className="dash-legend-label">{c.category}</span>
            <span className="dash-legend-value">{c.count}</span>
          </div>
        ))}
      </div>
    </div>
  );
}


function ApprovalBreakdown({ breakdown }: { breakdown: DashboardApprovalBreakdown[] }) {
  if (!breakdown.length) return null;
  const total = breakdown.reduce((s, b) => s + b.count, 0);
  const stateColors: Record<string, string> = {
    pending_review: "var(--accent-amber)",
    in_review: "var(--accent-blue)",
    approved: "var(--accent-green)",
    rejected: "var(--accent-red)",
    exported: "var(--accent-purple)",
  };

  return (
    <div className="dash-approval-bar">
      {breakdown.map((b) => {
        const pct = total > 0 ? (b.count / total) * 100 : 0;
        return (
          <div
            key={b.state}
            className="dash-approval-segment"
            style={{
              width: `${Math.max(2, pct)}%`,
              backgroundColor: stateColors[b.state] ?? "#94a3b8",
            }}
            title={`${b.state.replace(/_/g, " ")}: ${b.count} (${pct.toFixed(1)}%)`}
          />
        );
      })}
    </div>
  );
}


function SchemaTable({ columns }: { columns: DashboardColumnProfile[] }) {
  const visible = columns.filter((c) => !isInternalColumn(c.name));
  if (!visible.length) return <p className="muted">No schema data available.</p>;

  return (
    <div className="dash-schema-wrap">
      <table className="dash-schema-table">
        <thead>
          <tr>
            <th>Column</th>
            <th>Type</th>
            <th>Nulls</th>
            <th>Distinct</th>
            <th>Completeness</th>
            <th>Sample</th>
          </tr>
        </thead>
        <tbody>
          {visible.map((col) => (
            <tr key={col.name}>
              <td className="mono col-name">{col.name}</td>
              <td className="mono type-badge">{col.data_type}</td>
              <td>{col.null_count}</td>
              <td>{col.distinct_count}</td>
              <td>
                <span
                  className="dash-completeness-badge"
                  style={{ color: completenessColor(col.completeness_pct) }}
                >
                  {col.completeness_pct}%
                </span>
              </td>
              <td className="mono sample-cell">{col.sample_value ?? "\u2014"}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}


function hasIncompleteColumns(columns: DashboardColumnProfile[]) {
  return columns.some((c) => !isInternalColumn(c.name) && c.completeness_pct > 0 && c.completeness_pct < 100);
}

function DatasetProfileSection({ profile }: { profile: DashboardDataProfile }) {
  const hasIssues = profile.issue_summary.total > 0;
  const hasGaps = hasIncompleteColumns(profile.columns);

  return (
    <div className="panel wide-panel dash-dataset-panel">
      <div className="panel-header">
        <div>
          <h2>{profile.dataset_label}</h2>
          <p>Data shape, quality, and schema.</p>
        </div>
      </div>

      <OverviewStrip profile={profile} />

      <div className="dash-charts-row">
        <div className="dash-charts-col">
          <div className="dash-section-label">
            Column completeness
            {!hasGaps ? <span className="dash-section-note">All columns complete.</span> : null}
          </div>
          <CompletenessHistogram columns={profile.columns} />
        </div>
        <div className="dash-charts-col">
          <div className="dash-section-label">
            Data quality issues
            {!hasIssues ? <span className="dash-section-note">No issues remaining.</span> : null}
          </div>
          <IssueDonut profile={profile} />
        </div>
      </div>

      <div className="dash-section-label">Schema</div>
      <SchemaTable columns={profile.columns} />
    </div>
  );
}


function DbtModelCards({
  models,
  sqlMap,
}: {
  models: DbtModelCard[];
  sqlMap: Record<string, string>;
}) {
  const [viewingSql, setViewingSql] = useState<{ name: string; sql: string } | null>(null);

  if (!models.length) return <p className="muted">No dbt models found in DAG topology.</p>;

  return (
    <>
      <div className="dash-dbt-grid">
        {models.map((m) => {
          const sqlKey = m.name.toLowerCase().replace(/\s+/g, "_");
          const sql = sqlMap[sqlKey] ?? sqlMap[m.name.toLowerCase()] ?? sqlMap[m.name];
          return (
            <article className="dash-dbt-card" key={m.name}>
              <div className="dash-dbt-header">
                <strong>{m.name}</strong>
                <span className="dash-badge">{m.materialization}</span>
                <span className="dash-badge tool">{m.tool}</span>
                {sql ? (
                  <button
                    className="ghost-button icon-button dash-dbt-view-btn"
                    onClick={() => setViewingSql({ name: m.name, sql })}
                    type="button"
                    title="View SQL"
                  >
                    <FullscreenIcon />
                  </button>
                ) : null}
              </div>
              {m.relation ? <div className="dash-dbt-relation mono">{m.relation}</div> : null}
              {m.purpose ? <p>{m.purpose}</p> : null}
              {m.inputs.length > 0 ? (
                <div className="dash-dbt-inputs">
                  <span>Inputs:</span> {m.inputs.join(" \u2192 ")}
                </div>
              ) : null}
            </article>
          );
        })}
      </div>

      {viewingSql ? (
        <div className="dash-diagram-overlay" onClick={() => setViewingSql(null)}>
          <div className="dash-diagram-viewer" onClick={(e) => e.stopPropagation()}>
            <div className="dash-diagram-toolbar">
              <span className="dash-sql-title">{viewingSql.name}.sql</span>
              <button
                className="ghost-button icon-button"
                onClick={() => setViewingSql(null)}
                type="button"
                title="Close"
              >
                <FullscreenIcon />
              </button>
            </div>
            <div className="dash-sql-viewer">
              <SqlHighlight sql={viewingSql.sql} />
            </div>
          </div>
        </div>
      ) : null}
    </>
  );
}


function FullscreenIcon() {
  return (
    <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round">
      <polyline points="1 5 1 1 5 1" />
      <polyline points="11 1 15 1 15 5" />
      <polyline points="15 11 15 15 11 15" />
      <polyline points="5 15 1 15 1 11" />
    </svg>
  );
}

function SchemaDiagram({ pipelineCode }: { pipelineCode: string }) {
  const [expanded, setExpanded] = useState(false);
  const [zoom, setZoom] = useState(1);
  const [pan, setPan] = useState({ x: 0, y: 0 });
  const canvasRef = useRef<HTMLDivElement>(null);
  const state = useRef({ dragging: false, lastX: 0, lastY: 0, panX: 0, panY: 0 });
  const src = `${apiBaseUrl}/dashboard/schema-diagram/${pipelineCode}`;

  useEffect(() => {
    if (!expanded) return;
    const el = canvasRef.current;
    if (!el) return;

    function onDown(e: MouseEvent) {
      e.preventDefault();
      state.current.dragging = true;
      state.current.lastX = e.clientX;
      state.current.lastY = e.clientY;
    }
    function onMove(e: MouseEvent) {
      if (!state.current.dragging) return;
      const dx = e.clientX - state.current.lastX;
      const dy = e.clientY - state.current.lastY;
      state.current.lastX = e.clientX;
      state.current.lastY = e.clientY;
      state.current.panX += dx;
      state.current.panY += dy;
      setPan({ x: state.current.panX, y: state.current.panY });
    }
    function onUp() {
      state.current.dragging = false;
    }
    function onWheel(e: WheelEvent) {
      e.preventDefault();
      setZoom((z) => Math.max(0.2, Math.min(5, z - e.deltaY * 0.002)));
    }

    el.addEventListener("mousedown", onDown);
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
    el.addEventListener("wheel", onWheel, { passive: false });
    return () => {
      el.removeEventListener("mousedown", onDown);
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
      el.removeEventListener("wheel", onWheel);
    };
  }, [expanded]);

  if (!pipelineCode) return null;

  function openExpanded() {
    setZoom(1);
    setPan({ x: 0, y: 0 });
    setExpanded(true);
  }

  return (
    <>
      <div className="panel wide-panel">
        <div className="panel-header">
          <div>
            <h2>Database schema</h2>
            <p>Tables, columns, primary keys, indexes, and relationships for this workflow.</p>
          </div>
          <button
            className="ghost-button icon-button"
            onClick={openExpanded}
            type="button"
            title="Expand diagram"
          >
            <FullscreenIcon />
          </button>
        </div>
        <div className="dash-diagram">
          <img src={src} alt="Database schema diagram" />
        </div>
      </div>

      {expanded ? (
        <div className="dash-diagram-overlay" onClick={() => setExpanded(false)}>
          <div className="dash-diagram-viewer" onClick={(e) => e.stopPropagation()}>
            <div className="dash-diagram-toolbar">
              <button className="ghost-button" onClick={() => setZoom((z) => Math.min(5, z + 0.25))} type="button">+</button>
              <span className="dash-diagram-zoom">{Math.round(zoom * 100)}%</span>
              <button className="ghost-button" onClick={() => setZoom((z) => Math.max(0.2, z - 0.25))} type="button">&minus;</button>
              <button className="ghost-button" onClick={() => { setZoom(1); setPan({ x: 0, y: 0 }); state.current.panX = 0; state.current.panY = 0; }} type="button">Reset</button>
              <button
                className="ghost-button icon-button"
                onClick={() => setExpanded(false)}
                type="button"
                title="Close"
              >
                <FullscreenIcon />
              </button>
            </div>
            <div
              className="dash-diagram-canvas"
              ref={canvasRef}
            >
              <img
                src={src}
                alt="Database schema diagram"
                draggable={false}
                style={{
                  transform: `translate(calc(-50% + ${pan.x}px), calc(-50% + ${pan.y}px)) scale(${zoom})`,
                  transformOrigin: "0 0",
                }}
              />
            </div>
          </div>
        </div>
      ) : null}
    </>
  );
}


/* ── Asset state helpers ── */

type StalenessMap = Map<string, boolean>;

function nodeToRealKey(nodeId: string, realKeys: Set<string>): string | null {
  if (realKeys.has(nodeId)) return nodeId;
  for (const rk of realKeys) {
    if (nodeId.startsWith(rk + "__")) return rk;
  }
  return null;
}

function buildStalenessMap(
  assetState: PipelineAssetState,
): StalenessMap {
  const result: StalenessMap = new Map();
  const assets = assetState.assets;
  if (assets.length === 0) return result;

  const topology = getWorkflowTopology();
  if (!topology) {
    for (const a of assets) result.set(a.asset_key, false);
    return result;
  }

  const realKeys = new Set(assets.map((a) => a.asset_key));
  const tsMap = new Map<string, number>();
  for (const a of assets) {
    tsMap.set(a.asset_key, a.last_materialized_at ? new Date(a.last_materialized_at).getTime() : 0);
  }

  const upstreamOf = new Map<string, Set<string>>();
  for (const rk of realKeys) upstreamOf.set(rk, new Set());

  for (const [fromId, toId] of topology.edges) {
    const fromKey = nodeToRealKey(fromId, realKeys);
    const toKey = nodeToRealKey(toId, realKeys);
    if (fromKey && toKey && fromKey !== toKey) {
      upstreamOf.get(toKey)!.add(fromKey);
    }
  }

  const runIdMap = new Map<string, string | null>();
  for (const a of assets) {
    runIdMap.set(a.asset_key, a.dagster_run_id);
  }

  function allTransitiveUpstream(ak: string, visited: Set<string>): Set<string> {
    if (visited.has(ak)) return new Set();
    visited.add(ak);
    const all = new Set<string>();
    for (const up of upstreamOf.get(ak) ?? []) {
      all.add(up);
      for (const t of allTransitiveUpstream(up, visited)) all.add(t);
    }
    return all;
  }

  for (const a of assets) {
    const myTs = tsMap.get(a.asset_key) ?? 0;
    const ups = upstreamOf.get(a.asset_key);
    if (!ups || ups.size === 0 || myTs === 0) {
      result.set(a.asset_key, false);
      continue;
    }
    const allUps = allTransitiveUpstream(a.asset_key, new Set());
    let stale = false;
    for (const up of allUps) {
      const upTs = tsMap.get(up) ?? 0;
      if (upTs <= myTs) continue;
      const upRun = runIdMap.get(up);
      const myRun = runIdMap.get(a.asset_key);
      if (upRun && myRun && upRun === myRun) continue;
      stale = true;
      break;
    }
    result.set(a.asset_key, stale);
  }

  return result;
}

function assetLabel(ak: string, topology: DagWorkflow | null) {
  if (topology) {
    const node = topology.nodes.find(
      (n) =>
        n.assetKeys?.includes(ak) ||
        n.id === ak ||
        n.assetKeys?.some((nk) => nk.startsWith(ak + "__")) ||
        n.id.startsWith(ak + "__"),
    );
    if (node) {
      const bname = node.metadata?.dagflow_business_name;
      if (bname) return bname;
      return node.label.replace(/\n/g, " ");
    }
  }
  return ak
    .replace(/^security_shareholder__/, "")
    .replace(/__/g, " \u2022 ")
    .replace(/_/g, " ");
}

function formatAssetTs(iso: string | null) {
  if (!iso) return "\u2014";
  const d = new Date(iso);
  return d.toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function primaryMetricValue(metadata: Record<string, unknown>): string | null {
  for (const key of [
    "row_count",
    "total_rows",
    "review_row_count",
    "export_row_count",
    "holdings_enriched_rows",
    "securities_rows",
    "rows",
  ]) {
    const v = metadata[key];
    if (typeof v === "number") return v.toLocaleString();
  }
  return null;
}

function CheckBadge({ passed }: { passed: boolean | null }) {
  if (passed === true) return <span className="dash-badge" style={{ color: "var(--accent-green)" }} title="Passed">{"\u2713"}</span>;
  if (passed === false) return <span className="dash-badge" style={{ color: "var(--accent-red)" }} title="Failed">{"\u2717"}</span>;
  return <span className="dash-badge" style={{ color: "var(--text-muted)" }} title="Not run">{"\u2014"}</span>;
}

function AssetStateCard({
  asset,
  isStale,
  topology,
}: {
  asset: AssetMaterializationState;
  isStale: boolean;
  topology: DagWorkflow | null;
}) {
  const metric = primaryMetricValue(asset.metadata);
  return (
    <div className="asset-state-card" style={{ opacity: asset.last_materialized_at ? 1 : 0.5 }}>
      <div className="asset-state-card-header">
        <strong>{assetLabel(asset.asset_key, topology)}</strong>
        {isStale && (
          <span className="dash-badge" style={{ color: "var(--accent-amber)", fontSize: "0.7rem" }} title="Upstream changed since last materialization">stale</span>
        )}
      </div>
      <div className="asset-state-card-ts">
        {formatAssetTs(asset.last_materialized_at)}
      </div>
      {metric && (
        <div className="asset-state-card-metric">
          <span className="dash-pill"><span>Rows</span> <strong>{metric}</strong></span>
        </div>
      )}
      {asset.checks.filter((c) => c.check_name !== "review_data_issues_scanned").length > 0 && (
        <div className="asset-state-card-checks">
          {asset.checks
            .filter((c) => c.check_name !== "review_data_issues_scanned")
            .map((c) => (
              <span key={c.check_name} className="asset-check-label">
                <CheckBadge passed={c.passed} />
                {c.check_name.replace(/_/g, " ")}
              </span>
            ))}
        </div>
      )}
    </div>
  );
}

const GROUP_LABELS: Record<string, string> = {
  source_capture: "Source capture",
  contract_load: "Load to raw",
  warehouse_transform: "dbt transform",
  dbt_build: "dbt transform",
  review: "Review",
  validated_export: "Export",
};

const GROUP_ORDER = ["source_capture", "contract_load", "warehouse_transform", "dbt_build", "review", "validated_export"];

const ASSET_GROUP_HINTS: Record<string, string> = {
  review_holdings: "review",
  review_securities: "review",
  review_snapshot: "review",
  source_capture: "source_capture",
};

function findGroupForAsset(ak: string, topology: DagWorkflow | null): string {
  if (topology) {
    const node = topology.nodes.find(
      (n) =>
        n.assetKeys?.includes(ak) ||
        n.id === ak ||
        n.assetKeys?.some((nk) => nk.startsWith(ak + "__")) ||
        n.id.startsWith(ak + "__"),
    );
    if (node) return node.groupName;
  }
  const suffix = ak.replace(/^[^_]+__/, "");
  return ASSET_GROUP_HINTS[suffix] ?? "other";
}

function AssetStatePanel({ assetState }: { assetState: PipelineAssetState | null }) {
  if (!assetState || assetState.assets.length === 0) return null;

  const staleness = buildStalenessMap(assetState);
  const topology = getWorkflowTopology();
  const groupedAssets = new Map<string, AssetMaterializationState[]>();
  for (const a of assetState.assets) {
    const group = findGroupForAsset(a.asset_key, topology);
    if (!groupedAssets.has(group)) groupedAssets.set(group, []);
    groupedAssets.get(group)!.push(a);
  }

  const groups = [...GROUP_ORDER.filter((g) => groupedAssets.has(g)),
    ...Array.from(groupedAssets.keys()).filter((g) => !GROUP_ORDER.includes(g))];

  return (
    <div className="panel wide-panel">
      <div className="panel-header">
        <div>
          <h2>Asset materialization state</h2>
          <p>Last materialization per asset from Dagster's event log.</p>
        </div>
      </div>
      {groups.map((group) => (
        <div key={group} style={{ marginBottom: "1rem" }}>
          <div className="dash-section-label">{GROUP_LABELS[group] ?? group}</div>
          <div className="asset-state-cards">
            {(groupedAssets.get(group) ?? []).map((a) => (
              <AssetStateCard
                key={a.asset_key}
                asset={a}
                isStale={staleness.get(a.asset_key) ?? false}
                topology={topology}
              />
            ))}
          </div>
        </div>
      ))}
    </div>
  );
}


export function DashboardTab({ isActive }: { isActive: boolean }) {
  const [reloadToken, setReloadToken] = useState(1);
  const [profiles, setProfiles] = useState<DashboardDataProfile[]>([]);
  const [pipelineCode, setPipelineCode] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [dbtSqlMap, setDbtSqlMap] = useState<Record<string, string>>({});
  const [assetState, setAssetState] = useState<PipelineAssetState | null>(null);
  const prevActive = useRef(isActive);

  const dbtModels = extractDbtModels();

  useEffect(() => {
    if (isActive && !prevActive.current) {
      setReloadToken((t) => t + 1);
    }
    prevActive.current = isActive;
  }, [isActive]);

  useEffect(() => {
    const handler = () => setReloadToken((t) => t + 1);
    window.addEventListener(DATA_CHANGED_EVENT, handler);
    return () => window.removeEventListener(DATA_CHANGED_EVENT, handler);
  }, []);

  useEffect(() => {
    let active = true;
    setLoading(true);
    setError("");

    api
      .getDatasetList()
      .then((datasets) => {
        if (active && datasets.length > 0) {
          const pc = datasets[0].pipeline_code;
          setPipelineCode(pc);
          api.getDbtModels(pc).then((models) => {
            if (active) {
              const map: Record<string, string> = {};
              for (const m of models) map[m.name] = m.sql;
              setDbtSqlMap(map);
            }
          }).catch(() => {});
          api.getAssetState(pc).then((state) => {
            if (active) setAssetState(state);
          }).catch(() => {
            if (active) setAssetState(null);
          });
        }
        const codes = datasets.map((d) => d.dataset_code);
        return Promise.all(codes.map((code) => api.getDataProfile(code)));
      })
      .then((results) => {
        if (active) setProfiles(results);
      })
      .catch((err) => {
        if (active) {
          setProfiles([]);
          setError(err instanceof Error ? err.message : "Failed to load dashboard.");
        }
      })
      .finally(() => {
        if (active) setLoading(false);
      });

    return () => { active = false; };
  }, [reloadToken]);

  const loadedProfiles = profiles.filter((p) => p.run_id);

  return (
    <section className="tab-grid dash-layout">
      <div className="panel wide-panel">
        <div className="panel-header">
          <div>
            <h2>Data profile</h2>
            <p>Shape, quality, and schema for all datasets in the current workflow.</p>
          </div>
          <button
            className="ghost-button"
            onClick={() => setReloadToken((t) => t + 1)}
            type="button"
          >
            Refresh
          </button>
        </div>
        {loading ? <p className="muted">Loading data profiles\u2026</p> : null}
        {error ? <p className="error-copy">{error}</p> : null}
        {!loading && !error && loadedProfiles.length === 0 ? (
          <p className="muted">
            No active runs loaded. Load a date in the Review tab first.
          </p>
        ) : null}
      </div>

      {loadedProfiles.map((profile) => (
        <DatasetProfileSection key={profile.dataset_code} profile={profile} />
      ))}

      <AssetStatePanel assetState={assetState} />

      <SchemaDiagram pipelineCode={pipelineCode} />

      <div className="panel wide-panel">
        <div className="panel-header">
          <div>
            <h2>dbt transformations</h2>
            <p>Models discovered from the DAG topology.</p>
          </div>
        </div>
        <DbtModelCards models={dbtModels} sqlMap={dbtSqlMap} />
      </div>

    </section>
  );
}
