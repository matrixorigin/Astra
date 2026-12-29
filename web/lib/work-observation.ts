import type { AstraClient } from "@astra/sdk";
import { requireRuntimeClient } from "@/lib/runtime-client";
import { classifyWorkActionError, type WorkActionError } from "@/lib/work-action-error";

export const WORK_OBSERVATION_TIMEOUT_MS = 15_000;

// Authentication and the SDK read share one budget. Cancelling an observation
// has no effect on the durable operation it describes.
export async function observeWork<T extends object>(
  operation: string,
  read: (sdk: AstraClient, signal: AbortSignal) => Promise<T>,
  caller?: AbortSignal,
): Promise<(T & { ok: true }) | WorkActionError> {
  const deadline = AbortSignal.timeout(WORK_OBSERVATION_TIMEOUT_MS);
  const signal = caller ? AbortSignal.any([caller, deadline]) : deadline;
  try {
    const { sdk } = await requireRuntimeClient({ auth: "required", operation, signal });
    const result = await read(sdk, signal);
    signal.throwIfAborted();
    return { ...result, ok: true };
  } catch (error) {
    const cause = signal.aborted ? signal.reason : error;
    const known = classifyWorkActionError(cause);
    if (!known) throw cause;
    return known;
  }
}
