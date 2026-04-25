import { useEffect, useState } from "react";

import type { PipelineView, WorkflowManifest } from "@dagflow/shared-types";

import { api, setActivePipelineCode } from "./api";

function buildHash(workflow: string, tab: string): string {
  return `#/${workflow}/${tab}`;
}

export function WorkflowCard({
  workflow,
  activeAction,
  onAction,
}: {
  workflow: WorkflowManifest;
  activeAction: "dagster" | "datasets" | "swagger" | null;
  onAction: (action: "dagster" | "datasets" | "swagger") => void;
}) {
  const pipelineCode = workflow.pipeline_codes[0] ?? "";
  const [pipeline, setPipeline] = useState<PipelineView | null>(null);

  useEffect(() => {
    if (!pipelineCode) return;
    setActivePipelineCode(pipelineCode);
    api.getPipelines(pipelineCode)
      .then((ps) => setPipeline(ps.find((p) => p.pipeline_code === pipelineCode) ?? null))
      .catch(() => {});
  }, [pipelineCode]);

  const hasData = pipeline != null && pipeline.last_run_id != null;
  const displayStatus = !pipeline
    ? "loading"
    : !hasData
      ? "no data"
      : (pipeline.approval_state ?? "pending_review").replace(/_/g, " ");

  return (
    <article className="wf-card">
      <div className="wf-card-header">
        <span className={`wf-status-dot ${hasData ? "wf-status-dot--active" : ""}`} />
        <h2 className="wf-card-title">{workflow.display_label}</h2>
        <span className="wf-card-state">{displayStatus}</span>
      </div>

      <dl className="wf-card-meta">
        <div><dt>Pipeline</dt><dd>{pipelineCode}</dd></div>
        <div><dt>Business Date</dt><dd>{pipeline?.last_business_date ?? "—"}</dd></div>
      </dl>

      <div className="wf-card-actions">
        <button
          className="wf-btn wf-btn--primary"
          onClick={() => window.open(buildHash(workflow.workflow_key, "review"), "_blank")}
          type="button"
        >
          Open
        </button>
        <button
          className={`wf-btn ${activeAction === "dagster" ? "wf-btn--active" : "wf-btn--secondary"}`}
          onClick={() => onAction("dagster")}
          type="button"
        >
          Dagster
        </button>
        <button
          className={`wf-btn ${activeAction === "datasets" ? "wf-btn--active" : "wf-btn--secondary"}`}
          onClick={() => onAction("datasets")}
          type="button"
        >
          Datasets
        </button>
        <button
          className={`wf-btn ${activeAction === "swagger" ? "wf-btn--active" : "wf-btn--secondary"}`}
          onClick={() => onAction("swagger")}
          type="button"
        >
          Swagger
        </button>
      </div>
    </article>
  );
}
