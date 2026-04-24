import { useCallback, useEffect, useMemo, useRef, useState } from "react";

import type { WorkflowManifest } from "@dagflow/shared-types";

import { api, apiBaseUrl, DATA_CHANGED_EVENT, EXPORT_STATE_EVENT } from "./api";
import { useCaptureLock } from "./CaptureLockContext";
import { AiTab } from "./tabs/AiTab";
import { AuditTab } from "./tabs/AuditTab";
import { DatasetsTab } from "./tabs/DatasetsTab";
import { ObservabilityTab } from "./tabs/ObservabilityTab";
import { PipelineTab } from "./tabs/PipelineTab";
import { QueriesTab } from "./tabs/QueriesTab";
import ReviewWorkbench from "./tabs/review";
import { UserBadge } from "./UserBadge";
import { UsernamePrompt } from "./UsernamePrompt";

type TabKey = "pipeline" | "swagger" | "review" | "datasets" | "audit" | "observability" | "ai" | "queries";

const ALL_TABS: Array<{ key: TabKey; label: string }> = [
  { key: "pipeline", label: "Pipeline" },
  { key: "swagger", label: "Swagger" },
  { key: "datasets", label: "Datasets" },
  { key: "review", label: "Review" },
  { key: "queries", label: "Queries" },
  { key: "audit", label: "Audit" },
  { key: "observability", label: "Observability" },
  { key: "ai", label: "AI" },
];

const ACTIVE_TAB_STORAGE_KEY = "dagflow.activeTab";
const ACTIVE_WORKFLOW_STORAGE_KEY = "dagflow.activeWorkflow";

function getStoredTab(): TabKey {
  if (typeof window === "undefined") {
    return "pipeline";
  }

  const hashTab = window.location.hash.replace(/^#/, "");
  if (ALL_TABS.some((tab) => tab.key === hashTab)) {
    return hashTab as TabKey;
  }

  const storedTab = window.localStorage.getItem(ACTIVE_TAB_STORAGE_KEY);
  if (ALL_TABS.some((tab) => tab.key === storedTab)) {
    return storedTab as TabKey;
  }

  return "pipeline";
}

function getStoredWorkflow(): string {
  if (typeof window === "undefined") return "";
  return window.localStorage.getItem(ACTIVE_WORKFLOW_STORAGE_KEY) ?? "";
}

export default function App() {
  const [activeTab, setActiveTab] = useState<TabKey>(getStoredTab);
  const [activeWorkflow, setActiveWorkflow] = useState<string>(getStoredWorkflow);
  const [sidebarOpen, setSidebarOpen] = useState(false);
  const [mountedTabs, setMountedTabs] = useState<Record<TabKey, true>>(
    () => ({ [getStoredTab()]: true }) as Record<TabKey, true>,
  );
  const scrollPositions = useRef<Record<TabKey, number>>({
    pipeline: 0,
    swagger: 0,
    review: 0,
    datasets: 0,
    audit: 0,
    observability: 0,
    ai: 0,
    queries: 0,
  });

  const [workflows, setWorkflows] = useState<WorkflowManifest[]>([]);

  useEffect(() => {
    api.getWorkflows().then((wfs) => {
      setWorkflows(wfs);
      setActiveWorkflow((current) => {
        if (wfs.some((wf) => wf.workflow_key === current)) return current;
        return wfs[0]?.workflow_key ?? "";
      });
    }).catch(() => {});
  }, []);

  const workflow = useMemo(
    () => workflows.find((wf) => wf.workflow_key === activeWorkflow) ?? workflows[0],
    [activeWorkflow, workflows],
  );

  const tabs = useMemo(() => {
    if (!workflow) return ALL_TABS;
    const allowedKeys = new Set(workflow.ui_tabs);
    return ALL_TABS.filter((t) => allowedKeys.has(t.key));
  }, [workflow]);

  const activePipelineCode = workflow?.pipeline_codes[0] ?? "";

  const [dataLoaded, setDataLoaded] = useState(false);
  const [exportCompleted, setExportCompleted] = useState(false);
  const exportPollRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const pipelineStateLoaded = useRef(false);
  const prevExportCompleted = useRef(false);

  const refreshPipelineState = useCallback(() => {
    api.getPipelines().then((pipelines) => {
      const p = pipelines[0];
      if (!p) return;
      setDataLoaded(!!p.last_run_id);
      const exported = p.approval_state === "exported";
      setExportCompleted(exported);
      pipelineStateLoaded.current = true;
      if (p.last_run_id && !exported) {
        if (exportPollRef.current) clearTimeout(exportPollRef.current);
        exportPollRef.current = setTimeout(() => refreshPipelineState(), 2000);
      }
    }).catch(() => {});
  }, []);

  useEffect(() => {
    refreshPipelineState();
    return () => { if (exportPollRef.current) clearTimeout(exportPollRef.current); };
  }, [refreshPipelineState]);

  useEffect(() => {
    const handler = () => refreshPipelineState();
    window.addEventListener(DATA_CHANGED_EVENT, handler);
    return () => window.removeEventListener(DATA_CHANGED_EVENT, handler);
  }, [refreshPipelineState]);

  useEffect(() => {
    const handler = (e: Event) => {
      const detail = (e as CustomEvent).detail as { exported?: boolean } | undefined;
      if (detail?.exported !== undefined) {
        setExportCompleted(detail.exported);
      }
    };
    window.addEventListener(EXPORT_STATE_EVENT, handler);
    return () => window.removeEventListener(EXPORT_STATE_EVENT, handler);
  }, []);

  const disabledTabs = useMemo(() => {
    const disabled = new Set<TabKey>();
    if (!exportCompleted) {
      const requireExport = workflow?.ui_tabs_require_export ?? [
        "queries", "audit", "observability", "ai",
      ];
      for (const key of requireExport) {
        disabled.add(key as TabKey);
      }
    }
    return disabled;
  }, [exportCompleted, workflow]);

  useEffect(() => {
    if (pipelineStateLoaded.current && prevExportCompleted.current && !exportCompleted) {
      if (disabledTabs.has(activeTab as TabKey)) {
        handleTabChange("review");
      }
    }
    prevExportCompleted.current = exportCompleted;
  }, [exportCompleted]);

  const tabContent = {
    pipeline: <PipelineTab pipelineCode={activePipelineCode} />,
    swagger: (
      <section className="tab-grid" style={{ gridColumn: "1 / -1" }}>
        <div className="panel dagster-frame-panel">
          <div className="panel-header"><div><h2>API Documentation</h2></div></div>
          <iframe src={`${apiBaseUrl}/docs`} title="API Docs" className="dagster-frame" />
        </div>
      </section>
    ),
    review: <ReviewWorkbench isActive={activeTab === "review"} />,
    datasets: <DatasetsTab isActive={activeTab === "datasets"} pipelineCode={activePipelineCode} />,
    audit: <AuditTab />,
    observability: <ObservabilityTab />,
    ai: <AiTab />,
    queries: <QueriesTab />,
  };

  useEffect(() => {
    if (typeof window === "undefined") {
      return;
    }
    window.localStorage.setItem(ACTIVE_TAB_STORAGE_KEY, activeTab);
    window.history.replaceState(null, "", `#${activeTab}`);
    window.requestAnimationFrame(() => {
      window.scrollTo({ top: scrollPositions.current[activeTab] ?? 0, behavior: "auto" });
    });
  }, [activeTab]);

  useEffect(() => {
    if (typeof window !== "undefined") {
      window.localStorage.setItem(ACTIVE_WORKFLOW_STORAGE_KEY, activeWorkflow);
    }
  }, [activeWorkflow]);

  function handleTabChange(nextTab: TabKey) {
    if (typeof window !== "undefined") {
      scrollPositions.current[activeTab] = window.scrollY;
    }
    setMountedTabs((current) => ({ ...current, [nextTab]: true }));
    setActiveTab(nextTab);
    setSidebarOpen(false);
  }

  return (
    <div className={`app-layout${sidebarOpen ? " app-layout--nav-open" : ""}`}>
      <UsernamePrompt />
      <aside className="app-sidebar">
        <button
          className="sidebar-close"
          aria-label="Close navigation"
          onClick={() => setSidebarOpen(false)}
          type="button"
        >
          &#x2715;
        </button>
        <div className="sidebar-brand">Dagflow</div>
        <nav className="sidebar-nav" aria-label="Workflows">
          <div className="sidebar-section-label">Workflows</div>
          {workflows.map((wf) => (
            <button
              key={wf.workflow_key}
              className={`sidebar-item ${activeWorkflow === wf.workflow_key ? "active" : ""}`}
              onClick={() => setActiveWorkflow(wf.workflow_key)}
              type="button"
            >
              {wf.display_label}
            </button>
          ))}
        </nav>
        <div className="sidebar-footer">
          <a
            className="sidebar-link"
            href="http://localhost:3001"
            target="_blank"
            rel="noreferrer"
          >
            Dagster UI
          </a>
        </div>
      </aside>

      <div
        className="sidebar-backdrop"
        onClick={() => setSidebarOpen(false)}
        aria-hidden="true"
      />

      <div className="app-main">
        <header className="app-header">
          <button
            className="sidebar-toggle"
            aria-label="Open navigation"
            aria-expanded={sidebarOpen}
            onClick={() => setSidebarOpen(true)}
            type="button"
          >
            &#9776;
          </button>
          <span className="app-header-context">{workflow?.display_label ?? ""}</span>
          <nav className="tab-strip" aria-label="Main navigation">
            {tabs.map((tab) => {
              const isDisabled = disabledTabs.has(tab.key);
              return (
                <button
                  key={tab.key}
                  className={`tab-button ${activeTab === tab.key ? "active" : ""}${isDisabled ? " disabled" : ""}`}
                  onClick={() => !isDisabled && handleTabChange(tab.key)}
                  disabled={isDisabled}
                  type="button"
                >
                  {tab.label}
                </button>
              );
            })}
          </nav>
          <UserBadge />
        </header>

        <main className="tab-panel">
          {tabs.map((tab) =>
            mountedTabs[tab.key] ? (
              <section
                aria-hidden={activeTab !== tab.key}
                className={`tab-panel-section ${activeTab === tab.key ? "active" : "inactive"}`}
                hidden={activeTab !== tab.key}
                key={tab.key}
              >
                {tabContent[tab.key]}
              </section>
            ) : null,
          )}
        </main>
      </div>
    </div>
  );
}
