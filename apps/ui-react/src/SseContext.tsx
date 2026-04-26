import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";
import type { SseEvent, SseEventType } from "@dagflow/shared-types";
import { api, apiBaseUrl, SESSION_ID, getActivePipelineCode } from "./api";
import { useNotification } from "./NotificationContext";

type ConnectionState = "connecting" | "connected" | "disconnected";

type Handler = (event: SseEvent) => void;
type Subscriber = { handler: Handler; includeOwnEvents: boolean };

interface SseContextValue {
  subscribe: (
    eventTypes: SseEventType[],
    handler: Handler,
    options?: { includeOwnEvents?: boolean },
  ) => () => void;
  connectionState: ConnectionState;
}

const SseContext = createContext<SseContextValue | null>(null);

export function SseProvider({
  pipelineCode,
  children,
}: {
  pipelineCode: string;
  children: ReactNode;
}) {
  const { notify } = useNotification();
  const [reviewTable, setReviewTable] = useState("");
  const [connectionState, setConnectionState] =
    useState<ConnectionState>("connecting");

  const subscribersRef = useRef(new Map<string, Set<Subscriber>>());

  useEffect(() => {
    if (!pipelineCode) return;
    let active = true;
    api.getDatasetList(pipelineCode).then((configs) => {
      if (!active) return;
      const primary =
        configs.find((d) => d.requires_approval_of === null) ?? configs[0];
      if (primary) setReviewTable(primary.review_table);
    }).catch(() => {});
    return () => { active = false; };
  }, [pipelineCode]);

  const subscribe = useCallback(
    (
      eventTypes: SseEventType[],
      handler: Handler,
      options?: { includeOwnEvents?: boolean },
    ): (() => void) => {
      const sub: Subscriber = {
        handler,
        includeOwnEvents: options?.includeOwnEvents ?? false,
      };
      for (const t of eventTypes) {
        let set = subscribersRef.current.get(t);
        if (!set) {
          set = new Set();
          subscribersRef.current.set(t, set);
        }
        set.add(sub);
      }
      return () => {
        for (const t of eventTypes) {
          subscribersRef.current.get(t)?.delete(sub);
        }
      };
    },
    [],
  );

  useEffect(() => {
    if (!reviewTable) return;

    const pc = getActivePipelineCode();
    const ssePrefix = pc ? `/w/${pc}` : "";
    const url = `${apiBaseUrl}${ssePrefix}/review/events?review_table=${encodeURIComponent(reviewTable)}&session_id=${encodeURIComponent(SESSION_ID)}`;

    let retryCount = 0;
    const maxRetries = 5;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    let hasConnected = false;
    let activeEs: EventSource | null = null;
    let disposed = false;

    function createEventSource() {
      if (disposed) return;
      setConnectionState("connecting");

      const es = new EventSource(url, { withCredentials: true });

      es.onopen = () => {
        if (disposed) { es.close(); return; }
        if (hasConnected && retryCount > 0) {
          notify({ severity: "resolved", message: "Real-time sync restored." });
        }
        hasConnected = true;
        retryCount = 0;
        setConnectionState("connected");
      };

      es.onerror = () => {
        es.close();
        if (disposed) return;
        retryCount++;
        if (retryCount > maxRetries) {
          setConnectionState("disconnected");
          if (hasConnected) {
            notify({
              severity: "warning",
              message:
                "Real-time sync unavailable. Other users' changes won't appear until you refresh the page.",
              fixable: true,
              onFix: () => {
                retryCount = 0;
                createEventSource();
              },
            });
          }
          return;
        }
        setConnectionState("connecting");
        if (hasConnected && retryCount === 1) {
          notify({
            severity: "info",
            message: "Real-time sync disconnected — reconnecting...",
          });
        }
        const delay = Math.min(1000 * Math.pow(2, retryCount - 1), 30000);
        reconnectTimer = setTimeout(() => createEventSource(), delay);
      };

      es.onmessage = (evt) => {
        try {
          const data = JSON.parse(evt.data) as SseEvent;
          const eventType = data.type;
          const isOwnEvent = data._sid === SESSION_ID;

          const subs = subscribersRef.current.get(eventType);
          if (!subs) return;
          for (const sub of subs) {
            if (isOwnEvent && !sub.includeOwnEvents) continue;
            try {
              sub.handler(data);
            } catch {
              // subscriber error — don't break the dispatch loop
            }
          }
        } catch {
          // malformed JSON — ignore
        }
      };

      activeEs = es;
    }

    createEventSource();

    return () => {
      disposed = true;
      activeEs?.close();
      if (reconnectTimer) clearTimeout(reconnectTimer);
    };
  }, [reviewTable, notify]);

  const value: SseContextValue = { subscribe, connectionState };

  return <SseContext.Provider value={value}>{children}</SseContext.Provider>;
}

export function useSse(): SseContextValue {
  const ctx = useContext(SseContext);
  if (!ctx) throw new Error("useSse must be used within an SseProvider");
  return ctx;
}

export function useSseEvent(
  eventTypes: SseEventType[],
  handler: Handler,
  deps: unknown[] = [],
  options?: { includeOwnEvents?: boolean },
): void {
  const { subscribe } = useSse();
  const handlerRef = useRef(handler);
  handlerRef.current = handler;

  const stableHandler = useCallback(
    (event: SseEvent) => handlerRef.current(event),
    [],
  );

  const includeOwn = options?.includeOwnEvents ?? false;

  useEffect(
    () => subscribe(eventTypes, stableHandler, { includeOwnEvents: includeOwn }),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [subscribe, stableHandler, includeOwn, ...deps],
  );
}
