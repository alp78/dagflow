import { describe, expect, it } from "vitest";

import { applyWithReason, REASON_REQUIRED } from "../src/tabs/review/reasonedEdit";

const EDIT = { review_table: "review.security_master_daily", row_id: 42, new_value: "1000000" };

function refusal(errorCode: string): Error {
  return Object.assign(new Error("A reason is required to change shares_outstanding_raw."), {
    errorCode,
    status: 422,
  });
}

/** An API that refuses any edit sent without a reason, as the server does. */
function strictApi(sent: Array<Record<string, unknown>>) {
  return async (payload: Record<string, unknown>) => {
    sent.push(payload);
    if (!payload.change_reason) throw refusal(REASON_REQUIRED);
    return { ok: true };
  };
}

describe("applyWithReason", () => {
  it("sends an accepted edit once and asks nothing", async () => {
    const sent: Array<Record<string, unknown>> = [];
    const asked: string[] = [];
    const result = await applyWithReason(
      async (payload) => {
        sent.push(payload);
        return { ok: true };
      },
      EDIT,
      (message) => {
        asked.push(message);
        return "never used";
      },
    );
    expect(result).toEqual({ ok: true });
    expect(sent).toEqual([EDIT]);
    expect(asked).toEqual([]);
  });

  it("asks for the reason the server requires and sends the edit again with it", async () => {
    const sent: Array<Record<string, unknown>> = [];
    const asked: string[] = [];
    const result = await applyWithReason(strictApi(sent), EDIT, (message) => {
      asked.push(message);
      return "  Annual report, page 12  ";
    });
    expect(result).toEqual({ ok: true });
    expect(asked).toEqual(["A reason is required to change shares_outstanding_raw."]);
    expect(sent).toEqual([EDIT, { ...EDIT, change_reason: "Annual report, page 12" }]);
  });

  it("shows the refusal when the reviewer gives no reason", async () => {
    const sent: Array<Record<string, unknown>> = [];
    await expect(applyWithReason(strictApi(sent), EDIT, () => null)).rejects.toThrow(
      "A reason is required",
    );
    await expect(applyWithReason(strictApi(sent), EDIT, () => "   ")).rejects.toThrow(
      "A reason is required",
    );
    expect(sent).toEqual([EDIT, EDIT]);
  });

  it("sends the reason under the field the request reads it from", async () => {
    const sent: Array<Record<string, unknown>> = [];
    const validation = { pipeline_code: "security_shareholder", business_date: "2026-01-08" };
    await applyWithReason(
      async (payload) => {
        sent.push(payload);
        if (!payload.notes) throw refusal(REASON_REQUIRED);
        return { ok: true };
      },
      validation,
      () => "Quarter end",
      "notes",
    );
    expect(sent).toEqual([validation, { ...validation, notes: "Quarter end" }]);
  });

  it("leaves every other refusal alone", async () => {
    const asked: string[] = [];
    await expect(
      applyWithReason(
        async () => {
          throw refusal("http_409");
        },
        EDIT,
        (message) => {
          asked.push(message);
          return "a reason";
        },
      ),
    ).rejects.toThrow();
    expect(asked).toEqual([]);
  });
});
