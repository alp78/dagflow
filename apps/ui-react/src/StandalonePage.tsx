import type { WorkflowManifest } from "@dagflow/shared-types";

import { NotificationBanner } from "./NotificationBanner";
import { NotificationProvider } from "./NotificationContext";
import { UserBadge } from "./UserBadge";
import { UsernamePrompt } from "./UsernamePrompt";

export function StandalonePage({
  workflow,
  workflows,
  children,
}: {
  workflow: string;
  workflows: WorkflowManifest[];
  children: React.ReactNode;
}) {
  const wf = workflows.find((w) => w.workflow_key === workflow);
  return (
    <NotificationProvider>
      <div className="standalone-layout">
        <UsernamePrompt />
        <header className="standalone-header">
          <button className="standalone-back" onClick={() => { window.location.href = "/"; }} type="button">Home</button>
          <span className="standalone-title">{wf?.display_label ?? workflow}</span>
          <UserBadge />
        </header>
        <NotificationBanner />
        <main className="standalone-content">{children}</main>
      </div>
    </NotificationProvider>
  );
}
