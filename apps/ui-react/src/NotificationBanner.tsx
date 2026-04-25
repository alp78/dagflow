import { useNotification } from "./NotificationContext";
import type { NotificationSeverity } from "./NotificationContext";

const LABELS: Record<NotificationSeverity, string> = {
  info: "Info",
  warning: "Warning",
  resolved: "Resolved",
  fatal: "Error",
};

export function NotificationBanner() {
  const { notifications, dismiss } = useNotification();
  if (!notifications.length) return null;
  return (
    <div className="notification-stack" aria-live="polite">
      {notifications.map((n) => (
        <div
          key={n.id}
          className={`notification-banner notification-banner--${n.severity}`}
          role="alert"
        >
          <span className="notification-label">{LABELS[n.severity]}</span>
          <span className="notification-message">{n.message}</span>
          {n.fixable && n.onFix && (
            <button className="notification-fix" type="button" onClick={n.onFix}>
              Retry
            </button>
          )}
          <button
            className="notification-close"
            type="button"
            onClick={() => dismiss(n.id)}
          >
            &#x00D7;
          </button>
        </div>
      ))}
    </div>
  );
}
