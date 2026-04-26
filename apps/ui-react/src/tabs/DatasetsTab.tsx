import { useEffect, useRef, useState } from "react";

import type {
  DatasetColumnProfile,
  DatasetProfile,
} from "@dagflow/shared-types";

import { SSE_EVENT_TYPES } from "@dagflow/shared-types";
import { api, apiBaseUrl } from "../api";
import { useSseEvent } from "../SseContext";
import { useNotification } from "../NotificationContext";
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
  return INTERNAL_COLUMNS.has(name);
}

function shortRunId(runId: string | null | undefined) {
  return runId ? `${runId.slice(0, 8)}\u2026` : "\u2014";
}

function colLabel(name: string) {
  return name.replace(/_/g, " ");
}

function getWorkflowTopology(workflowKey: string): DagWorkflow | null {
  const workflows = dagTopology as unknown as Record<string, DagWorkflow>;
  return workflows[workflowKey] ?? null;
}

function extractDbtModels(workflowKey: string): DbtModelCard[] {
  const topology = getWorkflowTopology(workflowKey);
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


function OverviewStrip({ profile }: { profile: DatasetProfile }) {
  return (
    <div className="context-strip">
      <div className="context-pill">
        <span>Business date</span>
        <strong>{profile.business_date ?? "\u2014"}</strong>
      </div>
      <div className="context-pill">
        <span>Run</span>
        <strong>{shortRunId(profile.run_id)}</strong>
      </div>
      <div className="context-pill">
        <span>Rows</span>
        <strong>{profile.row_count.toLocaleString()}</strong>
      </div>
      <div className="context-pill">
        <span>Columns</span>
        <strong>{profile.column_count}</strong>
      </div>
      <div className="context-pill">
        <span>Edited</span>
        <strong>{profile.edited_row_count}</strong>
      </div>
      {profile.approval_breakdown.length > 0 ? (
        <div className="context-pill">
          <span>Status</span>
          <strong>{profile.approval_breakdown[0].state.replace(/_/g, " ")}</strong>
        </div>
      ) : null}
    </div>
  );
}


const CALCULATED_COLUMNS = new Set([
  "holding_pct_of_outstanding", "derived_price_per_share", "portfolio_weight",
  "free_float_pct_raw", "investability_factor_raw", "free_float_shares",
  "investable_shares", "review_materiality_score",
]);

function columnToneClass(name: string): string {
  if (name.endsWith("_raw") && !CALCULATED_COLUMNS.has(name)) return "col-name--editable";
  if (CALCULATED_COLUMNS.has(name)) return "col-name--calculated";
  return "";
}

function SchemaTable({ columns }: { columns: DatasetColumnProfile[] }) {
  const visible = columns.filter((c) => c.is_pk || !isInternalColumn(c.name));
  if (!visible.length) return <p className="muted">No schema data available.</p>;

  return (
    <div className="dash-schema-wrap">
      <table className="ui-table ui-table--dense ui-table--striped dash-schema-table">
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
          {visible.map((col) => {
            const toneClass = columnToneClass(col.name);
            return (
              <tr key={col.name}>
                <td className={`mono col-name${toneClass ? ` ${toneClass}` : ""}`}>
                  {col.name}
                  {col.is_pk && <span className="schema-constraint-pill pk">PK</span>}
                  {col.is_fk && <span className="schema-constraint-pill fk">FK</span>}
                  {col.is_indexed && <span className="schema-constraint-pill idx">IX</span>}
                </td>
                <td className="mono">{col.data_type}</td>
                <td>{col.null_count}</td>
                <td>{col.distinct_count}</td>
                <td>{col.completeness_pct}%</td>
                <td className="mono sample-cell">{col.sample_value ?? "\u2014"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}


function DatasetProfileSection({ profile }: { profile: DatasetProfile }) {
  return (
    <div className="panel wide-panel dash-dataset-panel">
      <div className="panel-header">
        <div>
          <h2>{profile.dataset_label}</h2>
        </div>
      </div>

      <OverviewStrip profile={profile} />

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


type DbtTestEntry = {
  name: string;
  model: string;
  column: string;
  test_type: string;
  severity: string;
  sql: string;
};

function DbtTestCards({ tests }: { tests: DbtTestEntry[] }) {
  const [viewingSql, setViewingSql] = useState<{ name: string; sql: string } | null>(null);

  if (!tests.length) return <p className="muted">No dbt tests found.</p>;

  return (
    <>
      <div className="dash-dbt-grid">
        {tests.map((t) => (
          <article className="dash-dbt-card" key={t.name}>
            <div className="dash-dbt-header">
              <strong>{t.test_type}</strong>
              <span className="dash-badge">{t.model}</span>
              <span className="dash-badge tool">{t.column}</span>
              {t.severity === "warn"
                ? <span className="dash-badge" style={{ background: "var(--accent-yellow, #e5a100)", color: "#000" }}>{t.severity}</span>
                : <span className="dash-badge" style={{ background: "#8b1a1a", color: "#fff" }}>{t.severity}</span>}
              <button
                className="ghost-button icon-button dash-dbt-view-btn"
                onClick={() => setViewingSql({ name: t.name, sql: t.sql })}
                type="button"
                title="View SQL"
              >
                <FullscreenIcon />
              </button>
            </div>
            <div className="dash-dbt-relation mono">{t.model}.{t.column}</div>
          </article>
        ))}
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
  const src = `${apiBaseUrl}/datasets/schema-diagram/${pipelineCode}`;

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


/* ── Main component ── */

export function DatasetsTab({ isActive, pipelineCode: propPipelineCode }: { isActive?: boolean; pipelineCode?: string }) {
  const pipelineCode = propPipelineCode ?? "";
  const { notify } = useNotification();
  const [profiles, setProfiles] = useState<DatasetProfile[]>([]);
  const [dbtSqlMap, setDbtSqlMap] = useState<Record<string, string>>({});
  const [dbtTests, setDbtTests] = useState<DbtTestEntry[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [reloadToken, setReloadToken] = useState(0);
  const prevActive = useRef(isActive);

  const dbtModels = extractDbtModels(pipelineCode);

  useEffect(() => {
    if (isActive && !prevActive.current) {
      setReloadToken((t) => t + 1);
    }
    prevActive.current = isActive;
  }, [isActive]);

  const E = SSE_EVENT_TYPES;
  useSseEvent(
    [E.PIPELINE_COMPLETE, E.EXPORTS_DELETED, E.WORKBENCH_RESET, E.DATASET_VALIDATED, E.CAPTURE_COMPLETE, E.SOURCES_DELETED],
    () => setReloadToken((t) => t + 1),
    [],
    { includeOwnEvents: true },
  );

  useEffect(() => {
    let active = true;
    setLoading(true);
    setError("");

    api
      .getDatasetList(pipelineCode || undefined)
      .then((datasets) => {
        if (active && pipelineCode) {
          api.getDbtModels(pipelineCode).then((models) => {
            if (active) {
              const map: Record<string, string> = {};
              for (const m of models) map[m.name] = m.sql;
              setDbtSqlMap(map);
            }
          }).catch((err: unknown) => { notify({ severity: "warning", message: `Failed to load dbt models: ${err instanceof Error ? err.message : "Unknown error"}` }); });
          api.getDbtTests(pipelineCode).then((tests) => {
            if (active) setDbtTests(tests);
          }).catch((err: unknown) => { notify({ severity: "warning", message: `Failed to load dbt tests: ${err instanceof Error ? err.message : "Unknown error"}` }); });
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
          setError(err instanceof Error ? err.message : "Failed to load datasets.");
        }
      })
      .finally(() => {
        if (active) setLoading(false);
      });

    return () => { active = false; };
  }, [reloadToken]);

  const loadedProfiles = profiles;

  return (
    <section className="tab-grid dash-layout">
      <div className="panel-header wide-panel">
        <div>
          <h2>Datasets</h2>
        </div>
        <div className="button-row">
          <button
            className="ghost-button"
            onClick={() => setReloadToken((t) => t + 1)}
            type="button"
          >
            Refresh
          </button>
        </div>
      </div>
      {loading && <p className="muted" style={{ padding: "0 1rem" }}>Loading\u2026</p>}
      {error && <p className="error-copy" style={{ padding: "0 1rem" }}>{error}</p>}
      {!loading && !error && loadedProfiles.length === 0 && (
        <p className="muted" style={{ padding: "0 1rem" }}>No active runs loaded. Load a date in the Review tab first.</p>
      )}

      {loadedProfiles.map((profile) => (
        <DatasetProfileSection key={profile.dataset_code} profile={profile} />
      ))}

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

      <div className="panel wide-panel">
        <div className="panel-header">
          <div>
            <h2>dbt tests</h2>
            <p>Data quality checks from schema definitions.</p>
          </div>
        </div>
        <DbtTestCards tests={dbtTests} />
      </div>

    </section>
  );
}
