import { useCallback, useEffect, useRef, useState } from "react";
import type { ApprovalRequestView, SseEvent } from "@dagflow/shared-types";
import { SSE_EVENT_TYPES } from "@dagflow/shared-types";
import { api } from "../../api";
import { useNotification } from "../../NotificationContext";
import { useSseEvent } from "../../SseContext";

interface ApprovalPanelProps {
  runId: string | null;
  pipelineCode: string;
  currentUser: string;
  onPendingCountChange?: (count: number) => void;
}

function statusColor(req: ApprovalRequestView): string {
  if (req.approval_status === "approved") return "var(--green-500, #22c55e)";
  if (req.approval_status === "rejected") return "var(--gray-500, #6b7280)";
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
  const [rejecting, setRejecting] = useState<number | null>(null);
  const { notify } = useNotification();

  const runIdRef = useRef(runId);
  runIdRef.current = runId;
  const pcRef = useRef(pipelineCode);
  pcRef.current = pipelineCode;

  const onCountRef = useRef(onPendingCountChange);
  onCountRef.current = onPendingCountChange;

  const showHistoryRef = useRef(showHistory);
  showHistoryRef.current = showHistory;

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

  const refreshHistory = useCallback(() => {
    if (showHistoryRef.current && runIdRef.current && pcRef.current) {
      api.getApprovalsHistory(runIdRef.current, pcRef.current).then(setHistory).catch(() => {});
    }
  }, []);

  useEffect(() => {
    if (!runId || !pipelineCode) return;
    void fetchPending();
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

  const E = SSE_EVENT_TYPES;

  useSseEvent(
    [E.APPROVAL_REQUESTED, E.APPROVAL_DECIDED, E.APPROVAL_COMPLETED, E.APPROVAL_REJECTED],
    (evt: SseEvent) => {
      if (evt.pipeline_code !== pcRef.current) return;
      void fetchPending();
      refreshHistory();
    },
    [pipelineCode],
    // A reviewer's own request has to show here too. Without this the edit or
    // the export they had just asked approval for was missing from their own
    // screen until somebody else acted.
    { includeOwnEvents: true },
  );

  async function handleApprove(approvalId: number) {
    setSubmitting(approvalId);
    try {
      await api.submitApproval(approvalId, pipelineCode);
      await fetchPending();
      refreshHistory();
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : "Approval failed";
      notify({ severity: "warning", message: msg });
    } finally {
      setSubmitting(null);
    }
  }

  async function handleReject(approvalId: number) {
    const reason = prompt("Reason for rejection (optional):");
    if (reason === null) return;
    setRejecting(approvalId);
    try {
      await api.rejectApproval(approvalId, pipelineCode, reason || undefined);
      notify({ severity: "info", message: "Change rejected and reverted." });
      await fetchPending();
      refreshHistory();
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : "Rejection failed";
      notify({ severity: "warning", message: msg });
    } finally {
      setRejecting(null);
    }
  }

  const displayList = showHistory ? history : pending;
  const busy = (id: number) => submitting === id || rejecting === id;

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
          const canAct =
            req.approval_status === "pending_approval" &&
            req.requested_by !== currentUser &&
            !req.decisions.some((d) => d.decided_by === currentUser);

          const snapshot = req.row_snapshot as Record<string, unknown> | null;
          const isRejected = req.approval_status === "rejected";
          const rejector = isRejected
            ? req.decisions.find((d) => d.decision === "rejected")?.decided_by
            : null;

          return (
            <div key={req.approval_id} className={`approval-card${isRejected ? " approval-card--rejected" : ""}`}>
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
                  {isRejected ? "Rejected" : `${req.levels_completed}/${req.levels_required}`}
                </span>
              </div>

              {req.approval_type === "field" && (req.old_value || req.new_value) && (
                <div className="approval-values">
                  <span className={`approval-old${isRejected ? " approval-value--restored" : ""}`}>{req.old_value ?? "—"}</span>
                  <span className="approval-arrow">{isRejected ? "←" : "→"}</span>
                  <span className={`approval-new${isRejected ? " approval-value--struck" : ""}`}>{req.new_value ?? "—"}</span>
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
                {req.decisions.length > 0 && !isRejected && (
                  <span className="approval-approvers">
                    Approved by:{" "}
                    {req.decisions.filter((d) => d.decision === "approved").map((d) => d.decided_by).join(", ")}
                  </span>
                )}
                {isRejected && rejector && (
                  <span className="approval-rejector">Rejected by: {rejector}</span>
                )}
              </div>

              {canAct && (
                <div className="approval-actions">
                  <button
                    className="approval-approve-btn"
                    disabled={busy(req.approval_id)}
                    onClick={() => handleApprove(req.approval_id)}
                  >
                    {submitting === req.approval_id ? "Approving..." : "Approve"}
                  </button>
                  <button
                    className="approval-reject-btn"
                    disabled={busy(req.approval_id)}
                    onClick={() => handleReject(req.approval_id)}
                  >
                    {rejecting === req.approval_id ? "Rejecting..." : "Reject"}
                  </button>
                </div>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );
}
