import { observeWork } from "@/lib/work-observation";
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

  const result = await observeWork("observe Work branch operation", async (sdk, signal) => ({
    operation: kind === "fork"
      ? await sdk.getWorkBranchForkOperation(workId, branchId, operationId, { signal })
      : await sdk.getWorkBranchDeletionOperation(workId, branchId, operationId, { signal }),
  }), request.signal);
  return Response.json(result, {
    status: result.ok ? 200 : result.status,
    headers: { "Cache-Control": "no-store" },
  });
}
