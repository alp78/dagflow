import type { ApiError } from "../../api";

/** The error code the API answers with when an approval rule wants a reason. */
export const REASON_REQUIRED = "reason_required";

/**
 * Send a request, asking for a reason when the server says a rule requires one.
 *
 * The server refuses before it changes anything, so the same request goes
 * again with the reason, under `field`: `change_reason` for an edit, `notes`
 * for a validation. `ask` returns nothing when the reviewer gives up, and the
 * refusal is then shown as it came.
 */
export async function applyWithReason<T>(
  apply: (payload: Record<string, unknown>) => Promise<T>,
  payload: Record<string, unknown>,
  ask: (message: string) => string | null,
  field = "change_reason",
): Promise<T> {
  try {
    return await apply(payload);
  } catch (err) {
    if ((err as ApiError).errorCode !== REASON_REQUIRED) throw err;
    const reason = (ask((err as Error).message) ?? "").trim();
    if (!reason) throw err;
    return apply({ ...payload, [field]: reason });
  }
}
