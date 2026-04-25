import { useCallback, useEffect, useRef, useState } from "react";
import type { ApprovalRequestView } from "@dagflow/shared-types";
import { api } from "../../api";
import { useNotification } from "../../NotificationContext";

interface ApprovalPanelProps {
  runId: string | null;
  pipelineCode: string;
  currentUser: string;
  onPendingCountChange?: (count: number) => void;
}

function statusColor(req: ApprovalRequestView): string {
  if (req.approval_status === "approved") return "var(--green-500, #22c55e)";
  if (req.levels_completed > 0) return "var(--yellow-500, #eab308)";
  return "var(--red-500, #ef4444)";
}

function typeLabel(req: ApprovalRequestView): string {
  switch (req.approval_type) {
    case "field": return "Field";
    case "row": return "Row";
    case "action": return "Action";
    default: return req.approval_type;
  }
}

function operationLabel(op: string): string {
  switch (op) {
    case "correction": return "Correction";
    case "supersession": return "Supersession";
    case "creation": return "Row Created";
    case "deletion": return "Row Deleted";
    case "validate_export": return "Validate & Export";
    default: return op;
  }
}

function formatSnapshotValue(v: unknown): string {
  if (v === null || v === undefined) return "—";
  if (typeof v === "number") return v.toLocaleString();
  return String(v);
}

const POLL_MS = 5_000;

export default function ApprovalPanel({
  runId,
  pipelineCode,
  currentUser,
  onPendingCountChange,
}: ApprovalPanelProps) {
  const [pending, setPending] = useState<ApprovalRequestView[]>([]);
  const [showHistory, setShowHistory] = useState(false);
  const [history, setHistory] = useState<ApprovalRequestView[]>([]);
  const [loadingHistory, setLoadingHistory] = useState(false);
  const [submitting, setSubmitting] = useState<number | null>(null);
  const { notify } = useNotification();

  const runIdRef = useRef(runId);
  runIdRef.current = runId;
  const pcRef = useRef(pipelineCode);
  pcRef.current = pipelineCode;

  const onCountRef = useRef(onPendingCountChange);
  onCountRef.current = onPendingCountChange;

  const fetchPending = useCallback(async () => {
    const rid = runIdRef.current;
    const pc = pcRef.current;
    if (!rid || !pc) return;
    try {
      const data = await api.getApprovalsPending(rid, pc);
      setPending(data);
      onCountRef.current?.(data.length);
    } catch {
      // non-critical
    }
  }, []);

  useEffect(() => {
    if (!runId || !pipelineCode) return;
    void fetchPending();
    const timer = setInterval(() => void fetchPending(), POLL_MS);
    return () => clearInterval(timer);
  }, [runId, pipelineCode, fetchPending]);

  useEffect(() => {
    if (showHistory && runId && pipelineCode) {
      setLoadingHistory(true);
      api
        .getApprovalsHistory(runId, pipelineCode)
        .then(setHistory)
        .catch(() => {})
        .finally(() => setLoadingHistory(false));
    }
  }, [showHistory, runId, pipelineCode]);

  async function handleApprove(approvalId: number) {
    setSubmitting(approvalId);
    try {
      await api.submitApproval(approvalId, pipelineCode);
      await fetchPending();
      if (showHistory && runId) {
        api.getApprovalsHistory(runId, pipelineCode).then(setHistory).catch(() => {});
      }
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : "Approval failed";
      notify({ severity: "warning", message: msg });
    } finally {
      setSubmitting(null);
    }
  }

  const displayList = showHistory ? history : pending;

  if (!runId) return null;

  return (
    <div className="approval-panel">
      <div className="approval-panel-header">
        <span className="approval-panel-title">
          Approvals
          {pending.length > 0 && (
            <span className="approval-badge-count">{pending.length}</span>
          )}
        </span>
        <button
          className="approval-toggle-history"
          onClick={() => setShowHistory((v) => !v)}
        >
          {showHistory ? "Show Pending" : "Show History"}
        </button>
      </div>

      {displayList.length === 0 && (
        <div className="approval-empty">
          {showHistory ? "No approval history" : "No pending approvals"}
        </div>
      )}

      {loadingHistory && showHistory && (
        <div className="approval-empty">Loading...</div>
      )}

      <div className="approval-list">
        {displayList.map((req) => {
          const canApprove =
            req.approval_status === "pending_approval" &&
            req.requested_by !== currentUser &&
            !req.decisions.some((d) => d.decided_by === currentUser);

          const snapshot = req.row_snapshot as Record<string, unknown> | null;

          return (
            <div key={req.approval_id} className="approval-card">
              <div className="approval-card-top">
                <span
                  className="approval-status-dot"
                  style={{ background: statusColor(req) }}
                />
                <span className={`approval-type-badge approval-type-${req.approval_type}`}>
                  {typeLabel(req)}
                </span>
                <span className="approval-card-label">
                  {req.approval_type === "field" && req.column_name
                    ? req.column_name
                    : operationLabel(req.operation)}
                </span>
                {req.approval_type === "field" && req.column_name && (
                  <span className="approval-card-op">
                    {operationLabel(req.operation)}
                  </span>
                )}
                {req.review_row_id != null && (
                  <span className="approval-card-row-id">
                    row #{req.review_row_id}
                  </span>
                )}
                <span className="approval-progress">
                  {req.levels_completed}/{req.levels_required}
                </span>
              </div>

              {req.approval_type === "field" && (req.old_value || req.new_value) && (
                <div className="approval-values">
                  <span className="approval-old">{req.old_value ?? "—"}</span>
                  <span className="approval-arrow">&rarr;</span>
                  <span className="approval-new">{req.new_value ?? "—"}</span>
                </div>
              )}

              {req.approval_type === "row" && snapshot && Object.keys(snapshot).length > 0 && (
                <div className="approval-row-snapshot">
                  {Object.entries(snapshot).map(([col, val]) => (
                    <span key={col} className="approval-snapshot-field">
                      <span className="approval-snapshot-col">{col}:</span>{" "}
                      {formatSnapshotValue(val)}
                    </span>
                  ))}
                </div>
              )}

              {req.reason && (
                <div className="approval-reason">Reason: {req.reason}</div>
              )}

              <div className="approval-card-meta">
                <span>by {req.requested_by}</span>
                {req.decisions.length > 0 && (
                  <span className="approval-approvers">
                    Approved by:{" "}
                    {req.decisions.map((d) => d.decided_by).join(", ")}
                  </span>
                )}
              </div>

              {canApprove && (
                <button
                  className="approval-approve-btn"
                  disabled={submitting === req.approval_id}
                  onClick={() => handleApprove(req.approval_id)}
                >
                  {submitting === req.approval_id ? "Approving..." : "Approve"}
                </button>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );
}
