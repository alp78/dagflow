import { useEffect, useState } from "react";

import type { PipelineView } from "@dagflow/shared-types";

import { api, dagsterBaseUrl } from "../api";
import dagTopology from "../generated/dag_topology.json";

type DagNode = {
  id: string;
  label: string;
  groupName: string;
  metadata: Record<string, string | undefined>;
};

type DagWorkflow = {
  workflow: string;
  nodes: DagNode[];
  edges: [string, string][];
};

type LayerSummary = {
  layer: string;
  label: string;
  nodeCount: number;
  tools: string[];
  databases: string[];
};

function getWorkflowTopology(workflowKey: string): DagWorkflow | null {
  const workflows = dagTopology as unknown as Record<string, DagWorkflow>;
  return workflows[workflowKey] ?? null;
}

function extractLayerSummaries(workflowKey: string): LayerSummary[] {
  const topology = getWorkflowTopology(workflowKey);
  if (!topology) return [];
  const layerMap = new Map<string, { nodes: DagNode[] }>();
  for (const node of topology.nodes) {
    const layer = node.groupName;
    if (!layerMap.has(layer)) layerMap.set(layer, { nodes: [] });
    layerMap.get(layer)!.nodes.push(node);
  }
  return Array.from(layerMap.entries()).map(([layer, data]) => {
    const tools = [...new Set(data.nodes.map((n) => n.metadata?.dagflow_tool).filter(Boolean) as string[])];
    const databases = [...new Set(data.nodes.map((n) => n.metadata?.dagflow_database).filter(Boolean) as string[])];
    return {
      layer,
      label: layer.replace(/_/g, " ").replace(/\b\w/g, (c) => c.toUpperCase()),
      nodeCount: data.nodes.length,
      tools,
      databases,
    };
  });
}

function PipelineLayerStrip({ layers }: { layers: LayerSummary[] }) {
  if (!layers.length) return null;
  return (
    <div className="dash-layer-strip">
      {layers.map((l) => (
        <article className="dash-layer-card" key={l.layer}>
          <strong>{l.label}</strong>
          <div className="dash-layer-meta">
            <span>{l.nodeCount} nodes</span>
            {l.tools.map((t) => (
              <span key={t} className="dash-badge tool">{t}</span>
            ))}
            {l.databases.map((d) => (
              <span key={d} className="dash-badge">{d}</span>
            ))}
          </div>
        </article>
      ))}
    </div>
  );
}

export function PipelineTab({ pipelineCode }: { pipelineCode: string }) {
  const [pipelines, setPipelines] = useState<PipelineView[]>([]);
  const [error, setError] = useState<string>("");
  const [loading, setLoading] = useState(true);
  async function loadPipelines() {
    setLoading(true);
    setError("");
    try {
      const all = await api.getPipelines(pipelineCode);
      setPipelines(all.filter((p) => !pipelineCode || p.pipeline_code === pipelineCode));
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load pipelines.");
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    void loadPipelines();
  }, []);

  return (
    <section className="tab-grid pipeline-layout">
      <div className="panel">
        <div className="panel-header">
          <div>
            <h2>Pipeline registry</h2>
            <p>Schedules, adapter bindings, and live workflow state from the control tables.</p>
          </div>
          <div className="button-row">
            <button className="ghost-button" onClick={() => void loadPipelines()} type="button">
              Refresh
            </button>
          </div>
        </div>

        {loading ? <p className="muted">Loading pipelines…</p> : null}
        {error ? <p className="error-copy">{error}</p> : null}

        <div className="card-grid">
          {pipelines.map((pipeline) => (
            <article className="data-card" key={pipeline.pipeline_code}>
              <div className="card-title">
                <div>
                  <h3>{pipeline.pipeline_name}</h3>
                  <p>{pipeline.pipeline_code}</p>
                </div>
                <span className={`status-pill ${pipeline.is_enabled ? "ok" : "muted-pill"}`}>
                  {pipeline.is_enabled ? "Enabled" : "Disabled"}
                </span>
              </div>
              <dl className="meta-grid">
                <div>
                  <dt>Schedule</dt>
                  <dd>{pipeline.default_schedule}</dd>
                </div>
                <div>
                  <dt>Adapter</dt>
                  <dd>{pipeline.adapter_type}</dd>
                </div>
                <div>
                  <dt>Review state</dt>
                  <dd>{pipeline.approval_state}</dd>
                </div>
                <div>
                  <dt>Last business date</dt>
                  <dd>{pipeline.last_business_date ?? "n/a"}</dd>
                </div>
                <div>
                  <dt>Last run ID</dt>
                  <dd>{pipeline.last_run_id ?? "n/a"}</dd>
                </div>
              </dl>
            </article>
          ))}
        </div>
      </div>

      <div className="panel">
        <div className="panel-header">
          <div>
            <h2>Pipeline layers</h2>
            <p>Processing stages from source capture through validated export.</p>
          </div>
        </div>
        <PipelineLayerStrip layers={extractLayerSummaries(pipelineCode)} />
      </div>

      <div className="panel dagster-frame-panel">
        <div className="panel-header">
          <div>
            <h2>Dagster control plane</h2>
          </div>
        </div>
        <iframe src={dagsterBaseUrl} title="Dagster UI" className="dagster-frame" />
      </div>
    </section>
  );
}
