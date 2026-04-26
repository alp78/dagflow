import { useState } from "react";

import type { WorkflowManifest } from "@dagflow/shared-types";

import { apiBaseUrl, dagsterBaseUrl, setActivePipelineCode } from "./api";
import { SseProvider } from "./SseContext";
import { DatasetsTab } from "./tabs/DatasetsTab";
import { WorkflowCard } from "./WorkflowCard";

type ContentView = { type: "dagster" | "datasets" | "swagger"; workflowKey: string; pipelineCode: string };

export function HomePage({ workflows }: { workflows: WorkflowManifest[] }) {
  const [contentView, setContentView] = useState<ContentView | null>(null);

  function handleAction(wf: WorkflowManifest, action: "dagster" | "datasets" | "swagger") {
    const pc = wf.pipeline_codes[0] ?? "";
    if (pc) setActivePipelineCode(pc);
    setContentView((prev) =>
      prev?.type === action && prev.workflowKey === wf.workflow_key ? null : { type: action, workflowKey: wf.workflow_key, pipelineCode: pc },
    );
  }

  const activeLabel = contentView
    ? workflows.find((w) => w.workflow_key === contentView.workflowKey)?.display_label ?? ""
    : "";

  return (
    <div className="home-page">
      <div className="home-cards">
        {workflows.map((wf) => (
          <WorkflowCard
            key={wf.workflow_key}
            workflow={wf}
            activeAction={contentView?.workflowKey === wf.workflow_key ? contentView.type : null}
            onAction={(action) => handleAction(wf, action)}
          />
        ))}
      </div>

      {contentView && (
        <div className="home-content">
          <div className="home-content-header">
            <span className="home-content-title">
              {activeLabel} — {contentView.type === "dagster" ? "Dagster" : contentView.type === "datasets" ? "Datasets" : "Swagger"}
            </span>
            <button className="home-content-close" onClick={() => setContentView(null)} type="button">
              &times;
            </button>
          </div>
          <div className="home-content-body">
            {contentView.type === "dagster" && (
              <iframe src={dagsterBaseUrl} title="Dagster UI" className="home-iframe" />
            )}
            {contentView.type === "swagger" && (
              <iframe src={`${apiBaseUrl}/docs`} title="API Docs" className="home-iframe" />
            )}
            {contentView.type === "datasets" && (
              <SseProvider pipelineCode={contentView.pipelineCode}>
                <DatasetsTab isActive pipelineCode={contentView.pipelineCode} />
              </SseProvider>
            )}
          </div>
        </div>
      )}
    </div>
  );
}
