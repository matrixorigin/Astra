import {
  AstraApiError,
  type WorkBranchInteractionPageV1,
} from "@astra/sdk";
import { notFound } from "next/navigation";
import { WorkOverviewPage } from "@/components/app/work-overview-page";
import { requireRuntimeClient } from "@/lib/runtime-client";
import {
  getWorkBranchPresentation,
  RequestedWorkBranchNotFound,
} from "@/lib/work-overview";

export default async function WorkPage({
  params,
  searchParams,
}: {
  params: Promise<{ workId: string }>;
  searchParams?: Promise<{ branch?: string }>;
}) {
  const { workId } = await params;
  const requestedBranchId = (await searchParams)?.branch;
  const runtime = await requireRuntimeClient({
    auth: "required",
    operation: "open Work",
  });

  try {
    const { snapshot: initial, catalog, selectedBranch } =
      await getWorkBranchPresentation(runtime.sdk, workId, requestedBranchId);
    const branchId = selectedBranch.branch_id;
    const [
      activityResult,
      executionResult,
      transcriptResult,
      archivedBranchesResult,
      interactionsResult,
    ] =
      await Promise.allSettled([
      runtime.sdk.getWorkBranchActivity(workId, branchId),
      runtime.sdk.getWorkBranchExecution(workId, branchId),
      runtime.sdk.getWorkBranchTranscript(workId, branchId, { limit: 50 }),
      runtime.sdk.listArchivedWorkBranches(workId, { limit: 20 }),
      runtime.sdk.getWorkBranchInteractions(workId, branchId),
    ]);
    const readOrThrow = <T,>(result: PromiseSettledResult<T>): T | null => {
      if (result.status === "fulfilled") return result.value;
      const error = result.reason;
      if (
        error instanceof AstraApiError &&
        (error.category === "availability" || error.category === "degraded")
      ) {
        return null;
      }
      throw error;
    };
    return (
      <WorkOverviewPage
        key={JSON.stringify([workId, branchId])}
        initial={initial}
        branchCatalog={catalog}
        selectedBranch={selectedBranch}
        initialActivity={readOrThrow(activityResult)}
        initialExecution={readOrThrow(executionResult)}
        transcript={readOrThrow(transcriptResult)}
        archivedBranches={readOrThrow(archivedBranchesResult)}
        initialInteractions={readOrThrow<WorkBranchInteractionPageV1>(interactionsResult)}
      />
    );
  } catch (error) {
    if (error instanceof RequestedWorkBranchNotFound) {
      notFound();
    }
    if (error instanceof AstraApiError && error.status === 404) {
      notFound();
    }
    throw error;
  }
}
