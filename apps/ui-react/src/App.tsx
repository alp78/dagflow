import { useEffect, useMemo, useRef, useState } from "react";

import type { WorkflowManifest } from "@dagflow/shared-types";

import { api, EXPORT_STATE_EVENT, setActivePipelineCode } from "./api";
import { CaptureLockProvider } from "./CaptureLockContext";
import { SseProvider, useSseEvent } from "./SseContext";
import { HomePage } from "./HomePage";
import { NotificationBanner } from "./NotificationBanner";
import { NotificationProvider } from "./NotificationContext";
import { AiTab } from "./tabs/AiTab";
import { AuditTab } from "./tabs/AuditTab";
import { ObservabilityTab } from "./tabs/ObservabilityTab";
import { QueriesTab } from "./tabs/QueriesTab";
import ReviewWorkbench from "./tabs/review";
import { UserBadge } from "./UserBadge";
import { UsernamePrompt } from "./UsernamePrompt";

type TabKey = "review" | "queries" | "audit" | "observability" | "ai";

const REVIEW_TABS: Array<{ key: TabKey; label: string }> = [
  { key: "review", label: "Review" },
  { key: "queries", label: "Queries" },
  { key: "audit", label: "Audit" },
  { key: "observability", label: "Observability" },
  { key: "ai", label: "AI" },
];

const VALID_TABS = new Set<string>(["review", "queries", "audit", "observability", "ai"]);

function parseHash(): { workflow: string; tab: string } {
  if (typeof window === "undefined") return { workflow: "", tab: "" };
  const raw = window.location.hash.replace(/^#\/?/, "");
  const parts = raw.split("/");
  const wf = parts[0] || "";
  const tab = parts[1] || "";
  return { workflow: wf, tab: VALID_TABS.has(tab) ? tab : "review" };
}

function buildHash(workflow: string, tab: string): string {
  return `#/${workflow}/${tab}`;
}

export default function App() {
  const initial = useRef(parseHash());
  const [activeTab, setActiveTab] = useState<TabKey>(
    REVIEW_TABS.some((t) => t.key === initial.current.tab)
      ? (initial.current.tab as TabKey)
      : "review",
  );
  const [mountedTabs, setMountedTabs] = useState<Record<TabKey, true>>(
    () => ({ [activeTab]: true }) as Record<TabKey, true>,
  );

  const [workflows, setWorkflows] = useState<WorkflowManifest[]>([]);
  const [activeWorkflow, setActiveWorkflow] = useState<string>(initial.current.workflow);
  const [ready, setReady] = useState(false);

  const [exportCompleted, setExportCompleted] = useState(false);
  const pipelineStateLoaded = useRef(false);
  const prevExportCompleted = useRef(false);

  useEffect(() => {
    api.getWorkflows().then((wfs) => {
      setWorkflows(wfs);
      setReady(true);
    }).catch(() => {});
  }, []);

  useEffect(() => {
    function onHashChange() {
      const { workflow, tab } = parseHash();
      setActiveWorkflow(workflow);
      if (REVIEW_TABS.some((t) => t.key === tab)) {
        setActiveTab(tab as TabKey);
        setMountedTabs((prev) => ({ ...prev, [tab]: true }));
      }
    }
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, []);

  const workflow = useMemo(
    () => workflows.find((wf) => wf.workflow_key === activeWorkflow),
    [activeWorkflow, workflows],
  );

  const activePipelineCode = workflow?.pipeline_codes[0] ?? "";
  if (activePipelineCode) setActivePipelineCode(activePipelineCode);

  useEffect(() => {
    if (!activeWorkflow) {
      document.title = "Dagflow — Home";
    } else {
      const label = workflow?.display_label ?? activeWorkflow;
      const tab = REVIEW_TABS.find((t) => t.key === activeTab)?.label ?? "";
      document.title = `Dagflow — ${label} — ${tab}`;
    }
  }, [activeWorkflow, activeTab, workflow]);

  useEffect(() => {
    if (!activePipelineCode) return;
    api.getPipelines(activePipelineCode).then((pipelines) => {
      const p = pipelines.find((pl) => pl.pipeline_code === activePipelineCode) ?? pipelines[0];
      if (!p) return;
      setExportCompleted(p.approval_state === "exported");
      pipelineStateLoaded.current = true;
    }).catch(() => {});
  }, [activePipelineCode]);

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
      if (disabledTabs.has(activeTab)) {
        handleTabChange("review");
      }
    }
    prevExportCompleted.current = exportCompleted;
  }, [exportCompleted, disabledTabs]);

  function handleTabChange(nextTab: TabKey) {
    setMountedTabs((current) => ({ ...current, [nextTab]: true }));
    setActiveTab(nextTab);
    if (typeof window !== "undefined") {
      window.history.replaceState(null, "", buildHash(activeWorkflow, nextTab));
    }
  }

  // ---- Home page (no workflow selected) ----
  if (!activeWorkflow) {
    if (!ready) {
      return (
        <div className="standalone-layout">
          <div className="standalone-content" style={{ display: "flex", alignItems: "center", justifyContent: "center", minHeight: "100vh" }}>
            <p>Loading workflows…</p>
          </div>
        </div>
      );
    }
    return (
      <NotificationProvider>
        <UsernamePrompt />
        <HomePage workflows={workflows} />
        <NotificationBanner />
      </NotificationProvider>
    );
  }

  // ---- Workflow review pages (5 tabs with tab bar) ----
  if (!ready || !activePipelineCode) {
    return (
      <div className="standalone-layout">
        <div className="standalone-content" style={{ display: "flex", alignItems: "center", justifyContent: "center", minHeight: "100vh" }}>
          <p>Loading workflows…</p>
        </div>
      </div>
    );
  }

  const tabContent: Record<TabKey, React.ReactNode> = {
    review: <ReviewWorkbench isActive={activeTab === "review"} pipelineCode={activePipelineCode} />,
    audit: <AuditTab pipelineCode={activePipelineCode} />,
    observability: <ObservabilityTab pipelineCode={activePipelineCode} />,
    ai: <AiTab pipelineCode={activePipelineCode} />,
    queries: <QueriesTab pipelineCode={activePipelineCode} />,
  };

  const visibleTabs = REVIEW_TABS.filter((t) => {
    if (!workflow) return true;
    const allowed = new Set(workflow.ui_tabs);
    return allowed.has(t.key);
  });

  return (
    <NotificationProvider>
      <SseProvider pipelineCode={activePipelineCode}>
      <CaptureLockProvider pipelineCode={activePipelineCode}>
        <div className="app-layout">
          <UsernamePrompt />
          <header className="app-header">
            <button
              className="app-header-home"
              onClick={() => { window.location.href = "/"; }}
              type="button"
            >
              Home
            </button>
            <span className="app-header-context">{workflow?.display_label ?? ""}</span>
            <nav className="tab-strip" aria-label="Main navigation">
              {visibleTabs.map((tab) => {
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

          <NotificationBanner />

          <main className="tab-panel">
            {visibleTabs.map((tab) =>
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
      </CaptureLockProvider>
      </SseProvider>
    </NotificationProvider>
  );
}
