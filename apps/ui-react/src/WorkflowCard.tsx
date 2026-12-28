import { useEffect, useState } from "react";

import type { PipelineView, WorkflowManifest } from "@dagflow/shared-types";

import { api } from "./api";
import { cardStateLabel } from "./workflowCardState";

function buildHash(workflow: string, tab: string): string {
  return `#/${workflow}/${tab}`;
}

function formatState(state: string): string {
  return state.replace(/_/g, " ");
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
  // The answer can be "no pipeline": a workflow that has never loaded a dataset
  // has none. Whether the request has answered is kept apart from its result.
  const [answered, setAnswered] = useState(false);

  useEffect(() => {
    if (!pipelineCode) {
      setAnswered(true);
      return;
    }
    setAnswered(false);
    api.getWorkflowPipelineStatus(pipelineCode)
      .then((p) => setPipeline(p))
      .catch(() => {})
      .finally(() => setAnswered(true));
  }, [pipelineCode]);

  const hasData = pipeline != null && pipeline.last_run_id != null;
  const isExported = hasData && pipeline.approval_state === "exported";
  const isEmpty = !hasData;

  const universeName = hasData && pipeline.universe_code !== "default"
    ? pipeline.universe_code.replace(/_/g, " ")
    : null;

  return (
    <article className="wf-card">
      <div className="wf-card-header">
        <span className={`wf-status-dot ${hasData ? (isExported ? "wf-status-dot--exported" : "wf-status-dot--active") : ""}`} />
        <h2 className="wf-card-title">{workflow.display_label}</h2>
        <span className={`wf-card-state ${isEmpty ? "wf-card-state--empty" : ""}`}>
          {cardStateLabel(answered, hasData ? formatState(pipeline.approval_state) : null)}
        </span>
      </div>

      {hasData ? (
        <dl className="wf-card-meta">
          <div><dt>Business Date</dt><dd>{pipeline.last_business_date}</dd></div>
          {universeName && <div><dt>Universe</dt><dd>{universeName}</dd></div>}
          <div><dt>Status</dt><dd className={`wf-card-status-${pipeline.approval_state}`}>{formatState(pipeline.approval_state)}</dd></div>
        </dl>
      ) : (
        <div className="wf-card-empty">
          No dataset loaded. Open the workbench to select a universe and business date.
        </div>
      )}

      <div className="wf-card-actions">
        <button
          className="wf-btn wf-btn--primary"
          onClick={() => window.open(`${window.location.pathname}${buildHash(workflow.workflow_key, "review")}`, "_blank")}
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
