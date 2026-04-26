import { createContext, useCallback, useContext, useEffect, useState, type ReactNode } from "react";
import { SSE_EVENT_TYPES } from "@dagflow/shared-types";
import type { SseEvent } from "@dagflow/shared-types";
import { api } from "./api";
import { useSseEvent } from "./SseContext";

type CaptureLockContextValue = {
  activeCaptureDate: string | null;
  setActiveCaptureDate: (date: string | null) => void;
};

const CaptureLockContext = createContext<CaptureLockContextValue>({
  activeCaptureDate: null,
  setActiveCaptureDate: () => {},
});

const E = SSE_EVENT_TYPES;

export function CaptureLockProvider({ pipelineCode, children }: { pipelineCode: string; children: ReactNode }) {
  const [activeCaptureDate, setActiveCaptureDate] = useState<string | null>(null);

  useEffect(() => {
    if (!pipelineCode) return;
    api.getActiveDate(pipelineCode).then((r) => setActiveCaptureDate(r.active_capture_date)).catch(() => {});
  }, [pipelineCode]);

  const handleCaptureEvent = useCallback((evt: SseEvent) => {
    const eventType = evt.type;
    if (eventType === E.CAPTURE_STARTED || eventType === E.CAPTURE_COMPLETE) {
      setActiveCaptureDate(String(evt.business_date ?? ""));
    } else if (eventType === E.SOURCES_DELETED || eventType === E.WORKBENCH_RESET) {
      setActiveCaptureDate(null);
    }
  }, []);

  useSseEvent(
    [E.CAPTURE_STARTED, E.CAPTURE_COMPLETE, E.SOURCES_DELETED, E.WORKBENCH_RESET, E.WORKSPACE_APPROVED, E.EXPORTS_DELETED],
    handleCaptureEvent,
    [],
    { includeOwnEvents: true },
  );

  return (
    <CaptureLockContext.Provider value={{ activeCaptureDate, setActiveCaptureDate }}>
      {children}
    </CaptureLockContext.Provider>
  );
}

export const useCaptureLock = () => useContext(CaptureLockContext);
