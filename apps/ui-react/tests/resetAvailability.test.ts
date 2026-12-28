import { describe, expect, it } from "vitest";

import { canResetWorkbench } from "../src/tabs/review/resetAvailability";

const LOADED = {
  hasData: true,
  runId: "053d41aa-e5af-5d6e-9f62-d0bdee0e6967",
  approving: false,
  committing: false,
  approvalState: "pending_review",
};

describe("canResetWorkbench", () => {
  it("lets the reviewer reset a run under review", () => {
    expect(canResetWorkbench(LOADED)).toBe(true);
  });

  it("lets the reviewer reset an exported run, the only way to the next load", () => {
    expect(canResetWorkbench({ ...LOADED, approvalState: "exported" })).toBe(true);
  });

  it("holds the reset while an approved run is being exported", () => {
    expect(canResetWorkbench({ ...LOADED, approvalState: "approved" })).toBe(false);
  });

  it("holds the reset while an approval or a commit is being sent", () => {
    expect(canResetWorkbench({ ...LOADED, approving: true })).toBe(false);
    expect(canResetWorkbench({ ...LOADED, committing: true })).toBe(false);
  });

  it("has nothing to reset on an empty workbench", () => {
    expect(canResetWorkbench({ ...LOADED, hasData: false, runId: "" })).toBe(false);
  });

  it("resets a run that is known although its rows are not loaded", () => {
    expect(canResetWorkbench({ ...LOADED, hasData: false })).toBe(true);
  });
});
