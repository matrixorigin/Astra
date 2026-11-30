import type {
  WorkBranchCatalogV1,
  WorkEventPageV1,
  WorkObservationReportV1,
  WorkTaskGraphPageV2,
} from "@astra/sdk";
import {
  getWorkBranchPresentation,
  RequestedWorkBranchNotFound,
} from "@/lib/work-overview";

const report: WorkObservationReportV1 = {
  schema_version: 1,
  report_id: "work-observation:report-1",
  content_hash: "sha256:report",
  scope: "declared_work",
  as_of: {
    work_revision: 2,
    goal_revision: 1,
    delivery_branch_revision: 1,
    graph_revision: 1,
    event_head: 3,
  },
  source_revisions: [],
  coherence: "coherent",
  coverage_gaps: [],
  finding: {
    fact_code: "subject_unavailable",
    cause_code: "current_subject_missing",
  },
  overview: {
    work_id: "work-1",
    work_revision: 2,
    project_id: null,
    original_intent_ref: "intent-1",
    goal: { revision: 1, goal: "Ship a reliable change" },
    delivery_branch: {
      work_id: "work-1",
      branch_id: "delivery-branch",
      branch_revision: 1,
      origin_branch_id: null,
      fork_cursor: null,
      goal_revision_ref: 1,
      goal_alignment: "current",
      basis_graph_revision: 1,
      current_graph_revision: 1,
      retention_state: "active",
      created_at: "2026-08-01T00:00:00Z",
      archived_at: null,
    },
    graph: { revision: 1, item_count: 1, edge_count: 0, manifest_hash: "sha256:graph" },
    delivery: {
      status: "subject_unavailable",
      subject_revision: null,
    },
    event_head: 3,
    retention_state: "active",
    created_at: "2026-08-01T00:00:00Z",
    archived_at: null,
  },
};

const taskGraph: WorkTaskGraphPageV2 = {
  schema_version: 2,
  scope: "declared_work",
  basis: {
    work_id: "work-1",
    work_revision: 2,
    goal_revision: 1,
    goal: "Ship a reliable change",
    branch_id: "delivery-branch",
    branch_revision: 1,
    branch_goal_revision: 1,
    branch_basis_graph_revision: 1,
    graph_revision: 1,
    graph_item_count: 1,
    graph_edge_count: 0,
    graph_manifest_hash: "sha256:graph",
  },
  cursor: { graph_revision: 1, item_offset: 0, dependency_offset: 0 },
  next_cursor: null,
  items: { offset: 0, limit: 8, total: 0, entries: [] },
  dependencies: { offset: 0, limit: 16, total: 0, entries: [] },
};

const activityPage: WorkEventPageV1 = {
  schema_version: 1,
  work_id: "work-1",
  requested_after_event_seq: null,
  next_after_event_seq: 3,
  event_head: 3,
  retained_from_event_seq: 2,
  coverage: "expired",
  has_more: false,
  events: [
    {
      event_seq: 2,
      branch_id: "delivery-branch",
      kind: "graph_replaced",
      work_revision: 2,
      goal_revision: 1,
      branch_revision: 1,
      graph_revision: 1,
      source_ref: "proposal-1",
      created_at: "2026-08-01T00:01:00Z",
    },
    {
      event_seq: 3,
      branch_id: "delivery-branch",
      kind: "graph_replaced",
      work_revision: 2,
      goal_revision: 1,
      branch_revision: 1,
      graph_revision: 1,
      source_ref: "proposal-2",
      created_at: "2026-08-01T00:02:00Z",
    },
  ],
};

const branchCatalog: WorkBranchCatalogV1 = {
  schema_version: 1,
  work_id: "work-1",
  work_revision: 2,
  delivery_branch_id: "delivery-branch",
  branches: [
    {
      branch_id: "delivery-branch",
      branch_revision: 1,
      is_delivery: true,
      origin_branch_id: null,
      fork_cursor: null,
      goal_revision_ref: 1,
      basis_graph_revision: 1,
      current_graph_revision: 1,
      materialization: null,
      created_at: "2026-08-01T00:00:00Z",
    },
    {
      branch_id: "alternative-branch",
      branch_revision: 1,
      is_delivery: false,
      origin_branch_id: "delivery-branch",
      fork_cursor: `sha256:${"a".repeat(64)}`,
      goal_revision_ref: 1,
      basis_graph_revision: 1,
      current_graph_revision: 1,
      materialization: [
        { dimension: "conversation", disposition: "shared" },
        { dimension: "goal", disposition: "shared" },
        { dimension: "task_graph", disposition: "shared" },
        { dimension: "checkpoint", disposition: "gap" },
        { dimension: "workspace", disposition: "gap" },
        { dimension: "artifacts", disposition: "gap" },
        { dimension: "transient_authority", disposition: "excluded" },
      ],
      created_at: "2026-08-01T00:01:00Z",
    },
  ],
};

function reader() {
  return {
    getWorkOverview: vi.fn().mockResolvedValue(report),
    listWorkBranches: vi.fn().mockResolvedValue(branchCatalog),
    getWorkTaskGraph: vi.fn().mockResolvedValue(taskGraph),
    listWorkEvents: vi.fn().mockResolvedValue(activityPage),
  };
}

test("reads a bounded snapshot of the delivery branch", async () => {
  const sdk = reader();
  const result = await getWorkBranchPresentation(sdk, "work-1");
  expect(result.snapshot).toEqual({ report, taskGraph, activity: activityPage.events });
  expect(sdk.getWorkTaskGraph).toHaveBeenCalledExactlyOnceWith("work-1", "delivery-branch", {
    cursor: { graph_revision: 1, item_offset: 0, dependency_offset: 0 },
    itemLimit: 8,
    dependencyLimit: 16,
  });
  expect(sdk.listWorkEvents).toHaveBeenCalledExactlyOnceWith("work-1", { limit: 12 });
});

test("retries a mixed graph and Work revision once", async () => {
  const sdk = reader();
  const stale = structuredClone(taskGraph);
  stale.basis.work_revision += 1;
  sdk.getWorkTaskGraph.mockResolvedValueOnce(stale);
  const result = await getWorkBranchPresentation(sdk, "work-1");
  expect(result.snapshot.taskGraph).toBe(taskGraph);
  expect(sdk.getWorkOverview).toHaveBeenCalledTimes(2);
});

test("reads the exact requested alternative branch", async () => {
  const sdk = reader();
  const alternative = structuredClone(taskGraph);
  alternative.basis.branch_id = "alternative-branch";
  sdk.getWorkTaskGraph.mockResolvedValue(alternative);
  const result = await getWorkBranchPresentation(sdk, "work-1", "alternative-branch");
  expect(result.selectedBranch.branch_id).toBe("alternative-branch");
  expect(result.snapshot.taskGraph).toBe(alternative);
  expect(sdk.getWorkTaskGraph).toHaveBeenCalledTimes(1);
});

test("rejects an unknown branch before reading its graph", async () => {
  const sdk = reader();
  await expect(getWorkBranchPresentation(sdk, "work-1", "missing")).rejects.toThrow(
    "requested Work branch is not active",
  );
  expect(sdk.getWorkTaskGraph).not.toHaveBeenCalled();
});
