import { describe, expect, it } from "vitest";

import { cardStateLabel } from "../src/workflowCardState";

describe("cardStateLabel", () => {
  it("waits while the status of the workflow has not answered", () => {
    expect(cardStateLabel(false, null)).toBe("loading");
  });

  it("shows a workflow without a loaded dataset as empty once the answer is in", () => {
    expect(cardStateLabel(true, null)).toBe("Empty");
  });

  it("shows the state of the loaded dataset", () => {
    expect(cardStateLabel(true, "pending review")).toBe("pending review");
    expect(cardStateLabel(true, "exported")).toBe("exported");
  });
});
