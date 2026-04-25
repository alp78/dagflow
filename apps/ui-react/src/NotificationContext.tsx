import { createContext, useCallback, useContext, useEffect, useRef, useState } from "react";
import type { ReactNode } from "react";

export type NotificationSeverity = "info" | "warning" | "resolved" | "fatal";

export type Notification = {
  id: string;
  severity: NotificationSeverity;
  message: string;
  fixable?: boolean;
  onFix?: () => void;
};

type NotificationContextValue = {
  notifications: Notification[];
  notify: (n: Omit<Notification, "id">) => void;
  dismiss: (id: string) => void;
  dismissAll: () => void;
};

const NotificationCtx = createContext<NotificationContextValue | null>(null);

const MAX_NOTIFICATIONS = 10;
const RESOLVED_AUTO_DISMISS_MS = 5000;

export function NotificationProvider({ children }: { children: ReactNode }) {
  const [notifications, setNotifications] = useState<Notification[]>([]);
  const timers = useRef<Map<string, ReturnType<typeof setTimeout>>>(new Map());

  const dismiss = useCallback((id: string) => {
    setNotifications((prev) => prev.filter((n) => n.id !== id));
    const timer = timers.current.get(id);
    if (timer) {
      clearTimeout(timer);
      timers.current.delete(id);
    }
  }, []);

  const notify = useCallback(
    (n: Omit<Notification, "id">) => {
      const id = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
      const notification: Notification = { ...n, id };
      setNotifications((prev) => {
        const next = [...prev, notification];
        return next.length > MAX_NOTIFICATIONS ? next.slice(next.length - MAX_NOTIFICATIONS) : next;
      });
      if (n.severity === "resolved") {
        const timer = setTimeout(() => dismiss(id), RESOLVED_AUTO_DISMISS_MS);
        timers.current.set(id, timer);
      }
    },
    [dismiss],
  );

  const dismissAll = useCallback(() => {
    setNotifications([]);
    for (const timer of timers.current.values()) clearTimeout(timer);
    timers.current.clear();
  }, []);

  useEffect(() => {
    return () => {
      for (const timer of timers.current.values()) clearTimeout(timer);
    };
  }, []);

  return (
    <NotificationCtx.Provider value={{ notifications, notify, dismiss, dismissAll }}>
      {children}
    </NotificationCtx.Provider>
  );
}

export function useNotification(): NotificationContextValue {
  const ctx = useContext(NotificationCtx);
  if (!ctx) throw new Error("useNotification must be used inside NotificationProvider");
  return ctx;
}
