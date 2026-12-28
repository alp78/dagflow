import type { ApiError } from "../../api";

/** The error code the API answers with when an approval rule wants a reason. */
export const REASON_REQUIRED = "reason_required";

/**
 * Apply an edit, asking for a reason when the server says a rule requires one.
 *
 * The server refuses before it changes anything, so the same edit goes again
 * with the reason. `ask` returns nothing when the reviewer gives up, and the
 * refusal is then shown as it came.
 */
export async function applyWithReason<T>(
  apply: (payload: Record<string, unknown>) => Promise<T>,
  payload: Record<string, unknown>,
  ask: (message: string) => string | null,
): Promise<T> {
  try {
    return await apply(payload);
  } catch (err) {
    if ((err as ApiError).errorCode !== REASON_REQUIRED) throw err;
    const reason = (ask((err as Error).message) ?? "").trim();
    if (!reason) throw err;
    return apply({ ...payload, change_reason: reason });
  }
}
