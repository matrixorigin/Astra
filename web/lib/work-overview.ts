import { AstraApiError } from "@astra/sdk";
import type {
  AstraClient,
  WorkBranchCatalogEntryV1,
  WorkBranchCatalogV1,
  WorkEventRecordV1,
  WorkObservationReportV1,
  WorkTaskGraphPageV2,
} from "@astra/sdk";

const WORK_ACTIVITY_WINDOW = 12;

export function canonicalWorkIdentity(value: unknown): value is string {
  return (
    typeof value === "string" &&
    value.length >= 1 &&
    value.length <= 64 &&
    value !== "." &&
    value !== ".." &&
    /^[A-Za-z0-9._-]+$/.test(value)
  );
}

export type WorkOverviewSnapshot = {
  report: WorkObservationReportV1;
  taskGraph: WorkTaskGraphPageV2;
  activity: WorkEventRecordV1[];
};

type WorkOverviewReader = Pick<
  AstraClient,
  | "getWorkOverview"
  | "getWorkTaskGraph"
  | "listWorkEvents"
>;

type WorkBranchPresentationReader = WorkOverviewReader &
  Pick<AstraClient, "listWorkBranches">;

export type WorkBranchPresentation = {
  snapshot: WorkOverviewSnapshot;
  catalog: WorkBranchCatalogV1;
  selectedBranch: WorkBranchCatalogEntryV1;
};

export class RequestedWorkBranchNotFound extends Error {}

class WorkSnapshotDrift extends Error {}

function assertSelectedBranchProjection(
  report: WorkObservationReportV1,
  branch: WorkBranchCatalogEntryV1,
  taskGraph: WorkTaskGraphPageV2,
) {
  const overview = report.overview;
  if (
    taskGraph.basis.work_id !== overview.work_id ||
    taskGraph.basis.work_revision !== overview.work_revision ||
    taskGraph.basis.goal_revision !== overview.goal.revision ||
    taskGraph.basis.branch_id !== branch.branch_id ||
    taskGraph.basis.branch_revision !== branch.branch_revision ||
    taskGraph.basis.branch_goal_revision !== branch.goal_revision_ref ||
    taskGraph.basis.branch_basis_graph_revision !== branch.basis_graph_revision ||
    taskGraph.basis.graph_revision !== branch.current_graph_revision ||
    (branch.is_delivery &&
      taskGraph.basis.graph_manifest_hash !== overview.graph.manifest_hash)
  ) {
    throw new WorkSnapshotDrift("selected branch changed during the bounded read");
  }
}

async function loadSnapshotOnce(
  sdk: WorkOverviewReader,
  workId: string,
  report: WorkObservationReportV1,
  selectedBranch: WorkBranchCatalogEntryV1,
): Promise<WorkOverviewSnapshot> {
  const overview = report.overview;
  const branchId = selectedBranch.branch_id;
  const graphRevision = selectedBranch.current_graph_revision;
  const activityAfter = overview.event_head - WORK_ACTIVITY_WINDOW;
  const [taskGraph, activityPage] = await Promise.all([
    sdk.getWorkTaskGraph(workId, branchId, {
      cursor: {
        graph_revision: graphRevision,
        item_offset: 0,
        dependency_offset: 0,
      },
      itemLimit: 8,
      dependencyLimit: 16,
    }),
    sdk.listWorkEvents(workId, {
      ...(activityAfter > 0 ? { afterEventSeq: activityAfter } : {}),
      limit: WORK_ACTIVITY_WINDOW,
    }),
  ]);

  assertSelectedBranchProjection(report, selectedBranch, taskGraph);
  if (
    activityPage.work_id !== workId ||
    activityPage.requested_after_event_seq !== (activityAfter > 0 ? activityAfter : null) ||
    activityPage.event_head !== overview.event_head ||
    activityPage.has_more
  ) {
    throw new WorkSnapshotDrift("Work events changed during the bounded read");
  }

  return { report, taskGraph, activity: activityPage.events };
}

/**
 * Load only the bounded data needed for the first Work paint. Proposal payloads,
 * task history, transcript, and evidence remain lazy projections.
 */
export async function getWorkBranchPresentation(
  sdk: WorkBranchPresentationReader,
  workId: string,
  requestedBranchId?: string,
): Promise<WorkBranchPresentation> {
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const [report, catalog] = await Promise.all([
        sdk.getWorkOverview(workId),
        sdk.listWorkBranches(workId),
      ]);
      const overview = report.overview;
      if (
        catalog.work_id !== overview.work_id ||
        catalog.work_revision !== overview.work_revision ||
        catalog.delivery_branch_id !== overview.delivery_branch.branch_id
      ) {
        throw new WorkSnapshotDrift("Work branch catalog changed during the bounded read");
      }
      const selectedBranch = catalog.branches.find(
        (branch) => branch.branch_id === (requestedBranchId ?? catalog.delivery_branch_id),
      );
      if (!selectedBranch) {
        throw new RequestedWorkBranchNotFound("requested Work branch is not active");
      }
      return {
        snapshot: await loadSnapshotOnce(sdk, workId, report, selectedBranch),
        catalog,
        selectedBranch,
      };
    } catch (error) {
      if (error instanceof RequestedWorkBranchNotFound) throw error;
      const staleApiRead =
        error instanceof AstraApiError && (error.status === 409 || error.status === 412);
      if (attempt === 0 && (error instanceof WorkSnapshotDrift || staleApiRead)) continue;
      throw error;
    }
  }
  throw new Error("unreachable bounded Work branch presentation retry");
}
