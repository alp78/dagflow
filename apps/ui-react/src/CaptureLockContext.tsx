import { createContext, useContext, useEffect, useState, type ReactNode } from "react";
import { api, apiBaseUrl, DATA_CHANGED_EVENT, SESSION_ID, getActivePipelineCode } from "./api";

type CaptureLockContextValue = {
  activeCaptureDate: string | null;
  setActiveCaptureDate: (date: string | null) => void;
};

const CaptureLockContext = createContext<CaptureLockContextValue>({
  activeCaptureDate: null,
  setActiveCaptureDate: () => {},
});

export function CaptureLockProvider({ pipelineCode, children }: { pipelineCode: string; children: ReactNode }) {
  const [activeCaptureDate, setActiveCaptureDate] = useState<string | null>(null);

  useEffect(() => {
    if (!pipelineCode) return;
    api.getActiveDate(pipelineCode).then((r) => setActiveCaptureDate(r.active_capture_date)).catch(() => {});
  }, [pipelineCode]);

  useEffect(() => {
    if (!pipelineCode) return;
    let es: EventSource | null = null;
    let active = true;
    api.getDatasetList(pipelineCode).then((configs) => {
      if (!active) return;
      const wfConfigs = configs;
      const primary = wfConfigs.find((d) => d.requires_approval_of === null) ?? wfConfigs[0];
      if (!primary) return;
      const pc = getActivePipelineCode();
      const ssePrefix = pc ? `/w/${pc}` : "";
      const url = `${apiBaseUrl}${ssePrefix}/review/events?review_table=${encodeURIComponent(primary.review_table)}&session_id=${encodeURIComponent(SESSION_ID)}`;
      es = new EventSource(url, { withCredentials: true });
      es.onmessage = (evt) => {
        try {
          const data = JSON.parse(evt.data) as Record<string, unknown>;
          const eventType = data.type as string;
          if (eventType === "capture-started" || eventType === "capture-complete") {
            setActiveCaptureDate(String(data.business_date ?? ""));
          } else if (eventType === "sources-deleted" || eventType === "workbench-reset") {
            setActiveCaptureDate(null);
          }
          if (["capture-complete", "sources-deleted", "workbench-reset", "workspace-approved", "exports-deleted"].includes(eventType)) {
            window.dispatchEvent(new CustomEvent(DATA_CHANGED_EVENT));
          }
        } catch { /* ignore */ }
      };
    }).catch(() => {});
    return () => { active = false; es?.close(); };
  }, [pipelineCode]);

  return (
    <CaptureLockContext.Provider value={{ activeCaptureDate, setActiveCaptureDate }}>
      {children}
    </CaptureLockContext.Provider>
  );
}

export const useCaptureLock = () => useContext(CaptureLockContext);
