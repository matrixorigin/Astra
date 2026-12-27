import { requireRuntimeClient } from "@/lib/runtime-client";
import { classifyWorkActionError, WORK_OBSERVATION_TIMEOUT_MS } from "@/lib/work-action-error";
import { canonicalWorkIdentity } from "@/lib/work-overview";

type Params = { workId: string; branchId: string; kind: string; operationId: string };

// An observation must be cancellable without blocking the Server Action queue
// or cancelling the durable operation itself.
export async function GET(request: Request, context: { params: Promise<Params> }) {
  const { workId, branchId, kind, operationId } = await context.params;
  if ((kind !== "fork" && kind !== "deletion") ||
      ![workId, branchId, operationId].every(canonicalWorkIdentity)) {
    return Response.json({
      ok: false, status: 400, code: "invalid_work_branch_operation", retryable: false,
    }, { status: 400 });
  }

  const signal = AbortSignal.any([request.signal, AbortSignal.timeout(WORK_OBSERVATION_TIMEOUT_MS)]);
  try {
    const { sdk } = await requireRuntimeClient({ auth: "required", operation: "observe Work branch operation" });
    signal.throwIfAborted();
    const operation = kind === "fork"
      ? await sdk.getWorkBranchForkOperation(workId, branchId, operationId, { signal })
      : await sdk.getWorkBranchDeletionOperation(workId, branchId, operationId, { signal });
    return Response.json({ ok: true, operation }, { headers: { "Cache-Control": "no-store" } });
  } catch (error) {
    const known = classifyWorkActionError(signal.aborted ? signal.reason : error);
    if (!known) throw error;
    return Response.json(known, { status: known.status });
  }
}
