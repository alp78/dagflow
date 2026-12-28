/** What the Reset Workbench button looks at. */
export type ResetState = {
  hasData: boolean;
  runId: string;
  approving: boolean;
  committing: boolean;
  approvalState: string;
};

/**
 * Whether the reviewer may reset the workbench.
 *
 * An exported run is finished, and every other control of the screen is
 * locked on it: the reset is the only way to the next load, of another date
 * or of the same one. An approved run is being exported, and a reset would
 * wipe the review data under the export job.
 */
export function canResetWorkbench(state: ResetState): boolean {
  if (!state.hasData && !state.runId) return false;
  if (state.approving || state.committing) return false;
  return state.approvalState !== "approved";
}
