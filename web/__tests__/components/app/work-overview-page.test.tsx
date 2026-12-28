import type {
  WorkBranchAttachmentV1,
  WorkBranchControlOperationV2,
  WorkBranchCreationOperationV1,
  WorkBranchActivityResponseV1,
  WorkBranchComparisonReportV2,
  WorkOverviewV1,
  WorkBranchInteractionPageV1,
  WorkTranscriptPageV1,
} from "@astra/sdk";
import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { Activity, startTransition, Suspense, use, useEffect, useState, type ComponentProps } from "react";
import type { WorkOverviewSnapshot } from "@/lib/work-overview";

const refresh = vi.fn();
const push = vi.fn();
vi.mock("next/navigation", () => ({
  useRouter: () => ({ refresh, push }),
}));

vi.mock("@/app/(workspace)/works/[workId]/actions", () => ({
  attachWorkBranchAction: vi.fn(),
  forceTakeoverWorkBranchAction: vi.fn(),
  getWorkReauthenticationOptionsAction: vi.fn().mockResolvedValue({ method: "password" }),
  createWorkBranchAction: vi.fn(),
  abortWorkBranchCreationAction: vi.fn(),
  compareWorkBranchesAction: vi.fn(),
  selectWorkDeliveryAction: vi.fn(),
  changeWorkBranchRetentionAction: vi.fn(),
  loadArchivedWorkBranchesAction: vi.fn(),
  deleteWorkBranchAction: vi.fn(),
  refreshWorkBranchActivityAction: vi.fn(),
  refreshWorkTaskGraphAction: vi.fn(),
  loadWorkTaskGraphPageAction: vi.fn(),
  refreshWorkBranchInteractionsAction: vi.fn(),
}));

import {
  attachWorkBranchAction,
  forceTakeoverWorkBranchAction,
  abortWorkBranchCreationAction,
  compareWorkBranchesAction,
  changeWorkBranchRetentionAction,
  createWorkBranchAction,
  deleteWorkBranchAction,
  loadArchivedWorkBranchesAction,
  refreshWorkBranchActivityAction,
  refreshWorkTaskGraphAction,
  refreshWorkBranchInteractionsAction,
  selectWorkDeliveryAction,
} from "@/app/(workspace)/works/[workId]/actions";
import { WorkOverviewPage } from "@/components/app/work-overview-page";
import { ToastProvider } from "@/components/ui/toast";

function TestWorkOverviewPage(
  props: Omit<ComponentProps<typeof WorkOverviewPage>, "branchCatalog" | "selectedBranch">,
) {
  const { branchCatalog, selectedBranch } = mainBranchProps(props.initial);
  return (
    <WorkOverviewPage
      {...props}
      selectedBranch={selectedBranch}
      branchCatalog={branchCatalog}
    />
  );
}

function mainBranchProps(initial: WorkOverviewSnapshot) {
  const workOverview = initial.report.overview;
  const selectedBranch = {
    branch_id: workOverview.delivery_branch.branch_id,
    branch_revision: workOverview.delivery_branch.branch_revision,
    is_delivery: true,
    origin_branch_id: null,
    fork_cursor: null,
    goal_revision_ref: workOverview.goal.revision,
    basis_graph_revision: workOverview.delivery_branch.basis_graph_revision,
    current_graph_revision: workOverview.graph.revision,
    materialization: null,
    created_at: workOverview.delivery_branch.created_at,
  } as const;
  return {
    selectedBranch,
    branchCatalog: {
      schema_version: 1 as const,
      work_id: workOverview.work_id,
      work_revision: workOverview.work_revision,
      delivery_branch_id: selectedBranch.branch_id,
      branches: [selectedBranch],
    },
  };
}

function alternativeBranchProps(initial: WorkOverviewSnapshot) {
  const { selectedBranch: deliveryBranch, branchCatalog } = mainBranchProps(initial);
  const selectedBranch = {
    ...deliveryBranch,
    branch_id: "branch-2",
    is_delivery: false,
    origin_branch_id: deliveryBranch.branch_id,
    fork_cursor: `sha256:${"b".repeat(64)}` as const,
    materialization: [
      { dimension: "conversation" as const, disposition: "shared" as const },
      { dimension: "goal" as const, disposition: "shared" as const },
      { dimension: "task_graph" as const, disposition: "shared" as const },
      { dimension: "checkpoint" as const, disposition: "gap" as const },
      { dimension: "workspace" as const, disposition: "gap" as const },
      { dimension: "artifacts" as const, disposition: "gap" as const },
      {
        dimension: "transient_authority" as const,
        disposition: "excluded" as const,
      },
    ],
    created_at: "2026-08-01T00:01:00Z",
  };
  initial.taskGraph.basis.branch_id = selectedBranch.branch_id;
  return {
    selectedBranch,
    branchCatalog: {
      ...branchCatalog,
      branches: [deliveryBranch, selectedBranch],
    },
  };
}

const createBranch = vi.mocked(createWorkBranchAction);
const abortBranch = vi.mocked(abortWorkBranchCreationAction);
const compareBranches = vi.mocked(compareWorkBranchesAction);
const selectDelivery = vi.mocked(selectWorkDeliveryAction);
const changeRetention = vi.mocked(changeWorkBranchRetentionAction);
const loadArchivedBranches = vi.mocked(loadArchivedWorkBranchesAction);
const deleteBranch = vi.mocked(deleteWorkBranchAction);
const observeProgress = vi.fn<typeof fetch>();
const refreshActivity = vi.mocked(refreshWorkBranchActivityAction);
const refreshTaskGraph = vi.mocked(refreshWorkTaskGraphAction);
const refreshInteractions = vi.mocked(refreshWorkBranchInteractionsAction);

const idleActivity: WorkBranchActivityResponseV1 = {
  schema_version: 1,
  work_id: "work-1",
  branch_id: "branch-1",
  branch_revision: 1,
  event_head: 3,
  activity: "idle",
  pause_cursor: null,
  observed_at: "2026-08-01T00:00:00Z",
};

function overview(): WorkOverviewV1 {
  return {
    work_id: "work-1",
    work_revision: 2,
    project_id: null,
    original_intent_ref: "intent-1",
    goal: { revision: 1, goal: "Ship a reliable change" },
    delivery_branch: {
      work_id: "work-1",
      branch_id: "branch-1",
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
    graph: {
      revision: 1,
      item_count: 1,
      edge_count: 0,
      manifest_hash: "sha256:graph",
    },
    delivery: {
      status: "subject_unavailable",
      subject_revision: null,
    },
    event_head: 3,
    retention_state: "active",
    created_at: "2026-08-01T00:00:00Z",
    archived_at: null,
  };
}

function snapshot(): WorkOverviewSnapshot {
  const workOverview = overview();
  return {
    report: {
      schema_version: 1,
      report_id: "work-observation:report-1",
      content_hash: "sha256:report",
      scope: "declared_work",
      as_of: {
        work_revision: workOverview.work_revision,
        goal_revision: workOverview.goal.revision,
        delivery_branch_revision: workOverview.delivery_branch.branch_revision,
        graph_revision: workOverview.graph.revision,
        event_head: workOverview.event_head,
      },
      source_revisions: [],
      coherence: "coherent",
      coverage_gaps: [],
      finding: { fact_code: "subject_unavailable", cause_code: "current_subject_missing" },
      overview: workOverview,
    },
    taskGraph: {
      schema_version: 2,
      scope: "declared_work",
      basis: {
        work_id: "work-1",
        work_revision: workOverview.work_revision,
        goal_revision: workOverview.goal.revision,
        goal: workOverview.goal.goal,
        branch_id: "branch-1",
        branch_revision: workOverview.delivery_branch.branch_revision,
        branch_goal_revision: workOverview.goal.revision,
        branch_basis_graph_revision: workOverview.graph.revision,
        graph_revision: workOverview.graph.revision,
        graph_item_count: 1,
        graph_edge_count: 0,
        graph_manifest_hash: workOverview.graph.manifest_hash,
      },
      cursor: {
        graph_revision: workOverview.graph.revision,
        item_offset: 0,
        dependency_offset: 0,
      },
      next_cursor: null,
      items: {
        offset: 0,
        limit: 8,
        total: 1,
        entries: [
          {
            item_id: "root",
            revision: 1,
            kind: "milestone",
            objective: "Implement the change",
            expected_result: "A reviewable implementation",
            declaration_state: "active",
            execution: { status: "not_started", terminal: false, run: null },
            delivery: {
              status: "unreported",
              summary: null,
              blocker_kind: null,
              unavailable_capabilities: [],
            },
          },
        ],
      },
      dependencies: { offset: 0, limit: 16, total: 0, entries: [] },
    },
    activity: [],
  };
}

function committedAttachment(): WorkBranchAttachmentV1 {
  return {
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-1",
    attachment_id: "attachment-1",
    attachment_epoch: 1,
    branch_revision: 1,
    mode: "read_only",
    sync: "current",
    control_basis: {
      writer_epoch: 1,
      canonical_root_hash: "a".repeat(64),
    },
    head: {
      completed_turn: 2,
      journal_event_seq: 4,
      conversation_seq: 4,
      canonical_root_hash: "a".repeat(64),
      projection_schema: 2,
      compaction_generation: 0,
      config_version_id: null,
    },
    attached_at: "2026-08-01T00:00:00Z",
    expires_at: "2026-08-01T00:15:00Z",
  };
}

function transcriptWithHead(
  head = committedAttachment().head,
): WorkTranscriptPageV1 {
  return {
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-1",
    sync: "current",
    canonical_head: head,
    transcript_cursor: head,
    items: [],
    next_before_item_seq: null,
    has_more: false,
  };
}

function forkOperation(
  overrides: Partial<WorkBranchCreationOperationV1> = {},
): WorkBranchCreationOperationV1 {
  return {
    schema_version: 1 as const,
    operation_id: "fork-1",
    work_id: "work-1",
    origin_branch_id: "branch-1",
    child_branch_id: "branch-2",
    fork_cursor: `sha256:${"a".repeat(64)}` as const,
    state: "succeeded" as const,
    outcome: "created" as const,
    origin_branch_revision: 1,
    created_at: "2026-08-01T00:00:00Z",
    completed_at: "2026-08-01T00:00:01Z",
    ...overrides,
  };
}

function comparison(
  overrides: Partial<WorkBranchComparisonReportV2> = {},
): WorkBranchComparisonReportV2 {
  const basis = {
    goal_revision_ref: 1,
    graph: {
      basis_revision: 1,
      current_revision: 1,
      manifest_hash: `sha256:${"d".repeat(64)}` as const,
      item_count: 3,
      edge_count: 2,
    },
    subject: null,
  };
  return {
    schema_version: 2,
    work_id: "work-1",
    work_revision: 2,
    directly_comparable: true,
    blockers: [],
    graph_relation: "same",
    subject_relation: "unavailable",
    left: {
      branch_id: "branch-2",
      branch_revision: 1,
      is_delivery: false,
      ...basis,
    },
    right: {
      branch_id: "branch-1",
      branch_revision: 1,
      is_delivery: true,
      ...basis,
    },
    coverage_gaps: ["change_details", "risks", "time_cost"],
    ...overrides,
  };
}

afterEach(() => vi.unstubAllGlobals());

beforeEach(() => {
  vi.clearAllMocks();
  createBranch.mockReset();
  abortBranch.mockReset();
  vi.stubGlobal("fetch", observeProgress.mockReset());
  refreshActivity.mockResolvedValue({ ok: true, activity: idleActivity });
  refreshTaskGraph.mockResolvedValue({ ok: true, page: snapshot().taskGraph });
  let sequence = 0;
  Object.defineProperty(globalThis.crypto, "randomUUID", {
    configurable: true,
    value: vi.fn(() => `00000000-0000-4000-8000-${String(++sequence).padStart(12, "0")}`),
  });
});

test("discovers activity started on another surface and refreshes this branch's graph", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  try {
    refreshActivity.mockResolvedValue({
      ok: true,
      activity: { ...idleActivity, activity: "working" },
    });
    render(<TestWorkOverviewPage initial={snapshot()} initialActivity={idleActivity} />);

    expect(screen.getByRole("status")).toHaveTextContent("Ready to continue · Live");
    expect(screen.queryByText("Live", { exact: true })).not.toBeInTheDocument();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(29_999);
    });
    expect(refreshActivity).not.toHaveBeenCalled();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
    });

    expect(refreshActivity).toHaveBeenCalledWith({ workId: "work-1", branchId: "branch-1" });
    expect(screen.getByRole("status")).toHaveTextContent("Astra is working · Live");
    expect(screen.getByText("Live", { exact: true })).toBeVisible();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    expect(refreshActivity).toHaveBeenCalledTimes(2);
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

const pausedActivity: WorkBranchActivityResponseV1 = {
  ...idleActivity,
  activity: "paused",
  pause_cursor: `sha256:${"a".repeat(64)}`,
};

test.each(["working", "idle"] as const)("reconciles a paused task after observing the Run as %s", async (priorActivity) => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  try {
    const initial = snapshot();
    const paused = structuredClone(initial.taskGraph);
    paused.items.entries[0]!.execution = {
      status: "paused",
      terminal: false,
      run: {
        run_id: "run-1",
        attempt_id: "attempt-1",
        graph_revision: 1,
        run_generation: 1,
        last_event_idx: 0,
        updated_at: idleActivity.observed_at,
      },
    };
    if (priorActivity === "working") {
      initial.taskGraph.items.entries[0]!.execution = {
        ...paused.items.entries[0]!.execution,
        status: "running",
      };
    }
    refreshTaskGraph.mockResolvedValue({ ok: true, page: initial.taskGraph });
    refreshActivity.mockResolvedValue({
      ok: true,
      activity: pausedActivity,
    });

    render(
      <TestWorkOverviewPage
        initial={initial}
        initialActivity={{ ...idleActivity, activity: priorActivity }}
      />,
    );
    await act(async () => { await vi.advanceTimersByTimeAsync(2_100); });
    if (priorActivity === "working") {
      expect(screen.getByRole("status")).toHaveTextContent("Run paused");
      expect(screen.getByText("Working", { exact: true })).toBeVisible();
    }

    // The attempt can commit after the root pause without changing event_head.
    const previousGraphReads = refreshTaskGraph.mock.calls.length;
    refreshTaskGraph.mockResolvedValue({ ok: true, page: paused });
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000); });
    expect(screen.getByRole("status")).toHaveTextContent("Run paused");
    expect(screen.getByText("Paused", { exact: true })).toBeVisible();
    expect(refreshTaskGraph).toHaveBeenCalledTimes(previousGraphReads + 1);

    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(refreshTaskGraph).toHaveBeenCalledTimes(previousGraphReads + 1);
    expect(refresh).not.toHaveBeenCalled();
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("does not keep polling a paused branch with no task attempt", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  try {
    refreshActivity.mockResolvedValue({ ok: true, activity: pausedActivity });
    render(<TestWorkOverviewPage initial={snapshot()} initialActivity={pausedActivity} />);

    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(refreshTaskGraph).toHaveBeenCalledTimes(1);
    await act(async () => { document.dispatchEvent(new Event("visibilitychange")); });
    expect(refreshTaskGraph).toHaveBeenCalledTimes(1);
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test.each([false, true])(
  "reconciles a new pause at the same semantic head after an earlier pause with task attempt %s",
  async (hadAttempt) => {
    vi.useFakeTimers();
    vi.spyOn(Math, "random").mockReturnValue(0.5);
    try {
      const initial = snapshot();
      const graph = initial.taskGraph;
      const firstTask = graph.items.entries[0]!;
      const secondTask = { ...firstTask, item_id: "second", objective: "Verify the result" };
      graph.items.entries.push(secondTask);
      graph.items.total = 2;
      graph.basis.graph_item_count = 2;

      const firstPause = structuredClone(graph);
      const attempt = {
        status: "paused" as const,
        terminal: false as const,
        run: {
          run_id: "run-1",
          attempt_id: "attempt-1",
          graph_revision: 1,
          run_generation: 1,
          last_event_idx: 2,
          updated_at: idleActivity.observed_at,
        },
      };
      if (hadAttempt) firstPause.items.entries[0]!.execution = attempt;
      refreshTaskGraph.mockResolvedValue({ ok: true, page: firstPause });
      refreshActivity.mockResolvedValue({ ok: true, activity: pausedActivity });
      render(<TestWorkOverviewPage initial={initial} initialActivity={pausedActivity} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(20_000); });
      expect(refreshTaskGraph).toHaveBeenCalledTimes(1);
      expect(screen.queryAllByText("Paused", { exact: true })).toHaveLength(hadAttempt ? 1 : 0);

      const secondPause = structuredClone(firstPause);
      if (hadAttempt) {
        secondPause.items.entries[0]!.execution = {
          ...attempt,
          status: "completed",
          terminal: true,
        };
      }
      secondPause.items.entries[1]!.execution = {
        ...attempt,
        run: { ...attempt.run, last_event_idx: 6, attempt_id: "attempt-2" },
      };
      refreshTaskGraph.mockResolvedValue({ ok: true, page: secondPause });
      refreshActivity.mockResolvedValue({
        ok: true,
        activity: { ...pausedActivity, pause_cursor: `sha256:${"b".repeat(64)}` },
      });

      await act(async () => { await vi.advanceTimersByTimeAsync(10_000); });
      expect(refreshTaskGraph).toHaveBeenCalledTimes(2);
      expect(screen.getByText("Paused", { exact: true })).toBeVisible();
      expect(refresh).not.toHaveBeenCalled();
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(refreshTaskGraph).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
      vi.restoreAllMocks();
    }
  },
);

test("refreshes the route once when the selected alternative disappears", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  try {
    const initial = snapshot();
    const alternative = alternativeBranchProps(initial);
    refreshActivity
      .mockResolvedValueOnce({ ok: false, status: 503, code: "work_read_unavailable", retryable: true })
      .mockResolvedValueOnce({ ok: false, status: 404, code: "work_not_found", retryable: false });
    const { rerender } = render(
      <WorkOverviewPage initial={initial} {...alternative} initialActivity={{
        ...idleActivity, branch_id: alternative.selectedBranch.branch_id,
      }} />,
    );

    await act(async () => { await vi.advanceTimersByTimeAsync(30_000); });
    expect(screen.getByRole("status")).toHaveTextContent("Connection delayed");
    expect(refresh).not.toHaveBeenCalled();
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(screen.getByRole("status")).toHaveTextContent("Branch unavailable");
    expect(refresh).toHaveBeenCalledTimes(1);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000);
      document.dispatchEvent(new Event("visibilitychange"));
    });
    expect(refreshActivity).toHaveBeenCalledTimes(2);
    expect(refresh).toHaveBeenCalledTimes(1);

    const remaining = snapshot();
    rerender(<WorkOverviewPage initial={remaining} {...mainBranchProps(remaining)} initialActivity={idleActivity} />);
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000); });
    expect(refreshActivity).toHaveBeenLastCalledWith({ workId: "work-1", branchId: "branch-1" });
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("uses only the combined Work observation while the detail page is idle", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  try {
    render(<TestWorkOverviewPage initial={snapshot()} initialActivity={idleActivity} />);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });
    expect(refreshActivity).toHaveBeenCalledTimes(1);
    expect(refreshTaskGraph).not.toHaveBeenCalled();
    expect(refresh).not.toHaveBeenCalled();
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("keeps the latest Work observation when the polling cadence changes", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  let finishOld!: (result: { ok: true; activity: WorkBranchActivityResponseV1 }) => void;
  try {
    refreshActivity.mockImplementationOnce(
      () => new Promise((resolve) => { finishOld = resolve; }),
    );
    const initial = snapshot();
    const rendered = render(
      <TestWorkOverviewPage
        initial={initial}
        initialActivity={{ ...idleActivity, activity: "working" }}
      />,
    );
    await act(async () => { await vi.advanceTimersByTimeAsync(2_000); });
    expect(refreshActivity).toHaveBeenCalledTimes(1);

    rendered.rerender(<TestWorkOverviewPage initial={initial} initialActivity={idleActivity} />);
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000); });
    expect(refreshActivity).toHaveBeenCalledTimes(1);
    await act(async () => {
      finishOld({ ok: true, activity: { ...idleActivity, activity: "working", event_head: 4 } });
    });

    expect(refreshActivity).toHaveBeenCalledTimes(2);
    expect(screen.getByRole("status")).toHaveTextContent("Ready to continue");
    expect(refresh).not.toHaveBeenCalled();
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("coalesces slow route refreshes and retries an unapplied event head", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  const initial = snapshot();
  const route = Promise.withResolvers<WorkOverviewSnapshot>();
  function RoutedWork() {
    const [projection, setProjection] = useState(initial as WorkOverviewSnapshot | Promise<WorkOverviewSnapshot>);
    useEffect(() => {
      // Match Next's void router.refresh that starts a transition and
      // publishes the pending route promise through React state.
      refresh.mockImplementationOnce(() =>
        startTransition(() => setProjection(route.promise)),
      );
    }, []);
    const committed = projection instanceof Promise ? use(projection) : projection;
    return <TestWorkOverviewPage initial={committed} initialActivity={idleActivity} />;
  }
  try {
    refreshActivity.mockResolvedValue({
      ok: true,
      activity: { ...idleActivity, event_head: 4 },
    });
    render(<Suspense fallback={null}><RoutedWork /></Suspense>);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });
    expect(refresh).toHaveBeenCalledTimes(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(refreshActivity).toHaveBeenCalledTimes(2);
    expect(refresh).toHaveBeenCalledTimes(1);

    await act(async () => { route.resolve(initial); });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(refresh).toHaveBeenCalledTimes(2);
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("ignores an old Work observation after navigating to another Work", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  let finishOld!: (result: {
    ok: true;
    activity: WorkBranchActivityResponseV1;
  }) => void;
  refreshActivity.mockImplementation(
    () =>
      new Promise((resolve) => {
        finishOld = resolve;
      }),
  );
  try {
    const first = snapshot();
    const rendered = render(
      <TestWorkOverviewPage initial={first} initialActivity={idleActivity} />,
    );
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });

    const second = snapshot();
    second.report.overview.work_id = "work-2";
    second.report.overview.goal.goal = "A separate Work";
    rendered.rerender(
      <TestWorkOverviewPage initial={second} initialActivity={idleActivity} />,
    );
    await act(async () => {
      await Promise.resolve();
    });
    expect(screen.getByRole("heading", { name: "A separate Work" })).toBeVisible();

    finishOld?.({ ok: true, activity: { ...idleActivity, activity: "working", event_head: 4 } });
    await act(async () => {
      await Promise.resolve();
    });
    expect(refresh).not.toHaveBeenCalled();
    expect(screen.getByRole("heading", { name: "A separate Work" })).toBeVisible();
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("ignores an old Work interaction response after navigating to another branch", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  let finishOld!: (result: {
    ok: true;
    page: WorkBranchInteractionPageV1;
  }) => void;
  refreshInteractions.mockImplementation(
    () =>
      new Promise((resolve) => {
        finishOld = resolve;
      }),
  );
  try {
    const first = snapshot();
    const firstInteractions: WorkBranchInteractionPageV1 = {
      schema_version: 1,
      work_id: "work-1",
      branch_id: "branch-1",
      interactions: [
        {
          schema_version: 1,
          work_id: "work-1",
          branch_id: "branch-1",
          run_id: "run-a",
          request_id: "approval-a",
          kind: "approval",
          display_label: "A approval",
        },
      ],
    };
    const rendered = render(
      <WorkOverviewPage
        initial={first}
        {...mainBranchProps(first)}
        initialActivity={idleActivity}
        initialInteractions={firstInteractions}
      />,
    );
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });

    const second = snapshot();
    const alternative = alternativeBranchProps(second);
    const secondInteractions: WorkBranchInteractionPageV1 = {
      schema_version: 1,
      work_id: "work-1",
      branch_id: "branch-2",
      interactions: [],
    };
    expect(refreshInteractions).toHaveBeenCalledTimes(1);
    rendered.rerender(
      <WorkOverviewPage
        initial={second}
        {...alternative}
        initialInteractions={secondInteractions}
      />,
    );
    await act(async () => {
      await Promise.resolve();
    });

    finishOld({ ok: true, page: firstInteractions });
    await act(async () => {
      await Promise.resolve();
    });
    expect(screen.queryByText("A approval")).not.toBeInTheDocument();
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("does not present execution completion as verified work", () => {
  const value = snapshot();
  value.taskGraph.items.entries[0] = {
    ...value.taskGraph.items.entries[0]!,
    execution: {
      status: "completed",
      terminal: true,
      run: {
        run_id: "run-1",
        attempt_id: "run-1",
        graph_revision: 1,
        run_generation: 1,
        last_event_idx: 4,
        updated_at: "2026-08-01T00:01:00Z",
      },
    },
  };

  render(<TestWorkOverviewPage initial={value} />);

  expect(screen.getByText("Result not reported")).toBeInTheDocument();
  expect(screen.queryByText("Verified")).not.toBeInTheDocument();
});

test("does not borrow Main result readiness for an alternative approach", () => {
  const value = snapshot();
  const branchProps = alternativeBranchProps(value);
  render(<WorkOverviewPage initial={value} {...branchProps} />);

  expect(screen.getByRole("button", { name: /compare with main/i })).toBeVisible();
  expect(screen.queryByText("Review the result")).not.toBeInTheDocument();
});

test("resets the conversation composer when the selected approach changes", () => {
  const first = snapshot();
  const { rerender } = render(
    <TestWorkOverviewPage initial={first} attachment={committedAttachment()} />,
  );
  fireEvent.change(screen.getByRole("textbox", { name: "Guide this Work" }), {
    target: { value: "Only for the first approach" },
  });

  const second = snapshot();
  const branchProps = alternativeBranchProps(second);
  rerender(
    <WorkOverviewPage
      initial={second}
      {...branchProps}
      attachment={{ ...committedAttachment(), branch_id: "branch-2" }}
    />,
  );

  expect(screen.getByRole("textbox", { name: "Guide this Work" })).toHaveValue(
    second.report.overview.goal.goal,
  );
  expect(screen.queryByDisplayValue("Only for the first approach")).not.toBeInTheDocument();
});

test("shows committed continuity in a read-only view", () => {
  render(
    <TestWorkOverviewPage initial={snapshot()} transcript={transcriptWithHead()} />,
  );

  expect(screen.getByText("Synced · 2 committed turns")).toBeVisible();
  expect(screen.getAllByText("Result pending").length).toBeGreaterThan(0);
  expect(screen.queryByText(/^Working$/)).not.toBeInTheDocument();
});

test("uses the control receipt after a conflict and preserves an unconfirmed retry", async () => {
  const oldAttachment = committedAttachment();
  const currentBasis = { writer_epoch: 2, canonical_root_hash: "b".repeat(64) };
  const conflict = {
    schema_version: 2,
    operation_id: "control-1",
    work_id: oldAttachment.work_id,
    branch_id: oldAttachment.branch_id,
    attachment_id: oldAttachment.attachment_id,
    kind: "force_takeover",
    state: "conflict",
    outcome: "branch_revision_conflict",
    branch_revision: 2,
    control_basis: currentBasis,
    created_at: oldAttachment.attached_at,
    completed_at: oldAttachment.attached_at,
  } satisfies WorkBranchControlOperationV2;
  const takeControl = vi.mocked(forceTakeoverWorkBranchAction);
  takeControl
    .mockResolvedValueOnce({ ok: true, operation: conflict })
    .mockResolvedValueOnce({ ok: false, status: 503, code: "unavailable", retryable: true })
    .mockResolvedValueOnce({ ok: false, status: 403, code: "reauthentication_required", retryable: false });
  const attach = vi.mocked(attachWorkBranchAction);
  attach.mockResolvedValueOnce({
    ok: true,
    attachment: { ...oldAttachment, branch_revision: 3, control_basis: {
      writer_epoch: 3, canonical_root_hash: "c".repeat(64),
    } },
  });
  vi.mocked(crypto.randomUUID)
    .mockReturnValueOnce("00000000-0000-4000-8000-000000000001")
    .mockReturnValueOnce("00000000-0000-4000-8000-000000000002")
    .mockReturnValueOnce("00000000-0000-4000-8000-000000000003");
  const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(new Response(
    JSON.stringify({ code: "writer_conflict", retryable: false, action_hints: ["refresh_work"] }),
    { status: 409 },
  ));
  const rendered = render(
    <TestWorkOverviewPage initial={snapshot()} attachment={oldAttachment} />,
  );
  const confirm = async () => {
    fireEvent.change(await screen.findByLabelText("Password"), { target: { value: "test-password" } });
    fireEvent.click(screen.getByRole("button", { name: "Confirm" }));
  };

  try {
    fireEvent.change(screen.getByRole("textbox", { name: "Guide this Work" }), {
      target: { value: "Continue this Work" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Send guidance" }));
    fireEvent.click(await screen.findByRole("button", { name: "Continue here" }));
    await confirm();
    expect(await screen.findByText(/Confirm again to take control/)).toBeVisible();

    await confirm();
    expect(await screen.findByText(/You can safely try again/)).toBeVisible();
    expect(takeControl.mock.calls[1][0]).toMatchObject({
      expectedBranchRevision: 2, expectedControlBasis: currentBasis,
    });
    expect(takeControl.mock.calls[1][0].requestId).not.toBe(takeControl.mock.calls[0][0].requestId);
    expect(attach).not.toHaveBeenCalled();
    expect(refresh).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole("button", { name: "Reconnect to Work" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "Reconnect to Work" })).toBeEnabled());
    await confirm();
    await waitFor(() => expect(takeControl).toHaveBeenCalledTimes(3));
    expect(takeControl.mock.calls[2][0]).toEqual(takeControl.mock.calls[1][0]);
  } finally {
    rendered.unmount();
    fetch.mockRestore();
  }
});

test("forks from a newly committed turn without reconnecting", async () => {
  const attachment = { ...committedAttachment(), head: null };
  const initial = snapshot();
  const { rerender } = render(
    <TestWorkOverviewPage
      initial={initial}
      attachment={attachment}
      transcript={transcriptWithHead(null)}
    />,
  );

  expect(screen.getByText("Synced · no committed turns yet")).toBeVisible();
  expect(screen.getByRole("button", { name: "Start a separate approach" })).toBeDisabled();

  const next = snapshot();
  next.report.overview.delivery_branch.branch_revision = 2;
  const transcript = transcriptWithHead();
  rerender(
    <TestWorkOverviewPage initial={next} attachment={attachment} transcript={transcript} />,
  );

  createBranch.mockResolvedValue({ ok: true, operation: forkOperation() });
  expect(screen.getByText("Synced · 2 committed turns")).toBeVisible();
  fireEvent.click(screen.getByRole("button", { name: "Start a separate approach" }));

  await waitFor(() => expect(createBranch).toHaveBeenCalledTimes(1));
  expect(createBranch).toHaveBeenCalledWith({
    workId: "work-1",
    originBranchId: "branch-1",
    requestId: "work-alternative:00000000-0000-4000-8000-000000000001",
    expectedBranchRevision: 2,
    committedCursor: transcript.canonical_head,
  });
  expect(push).toHaveBeenCalledWith("/works/work-1?branch=branch-2");
});

test("a late fork offers a link without navigating away from another page", async () => {
  const request = Promise.withResolvers<Awaited<ReturnType<typeof createBranch>>>();
  createBranch.mockReturnValueOnce(request.promise);
  const page = render(
    <ToastProvider><TestWorkOverviewPage initial={snapshot()} transcript={transcriptWithHead()} /></ToastProvider>,
  );
  fireEvent.click(screen.getByRole("button", { name: "Start a separate approach" }));
  expect(createBranch).toHaveBeenCalledOnce();
  page.rerender(<ToastProvider>Another page</ToastProvider>);
  await act(async () => request.resolve({ ok: true, operation: forkOperation() }));
  expect(screen.getByRole("link", { name: "Open the new approach" }))
    .toHaveAttribute("href", "/works/work-1?branch=branch-2");
  expect(push).not.toHaveBeenCalled();
  expect(refresh).not.toHaveBeenCalled();
});

test.each([
  [403, null], [404, null], [429, null], [503, null],
  [409, "work_fork_conflict"], [409, "work_fork_cursor_conflict"],
  [400, "invalid_work_fork_request"], [409, "idempotency_mismatch"],
] as const)("retries the same fork after HTTP %i (%s) and a newer committed turn", async (status, code) => {
  const transcript = transcriptWithHead();
  const { rerender } = render(
    <TestWorkOverviewPage initial={snapshot()} transcript={transcript} />,
  );
  createBranch
    .mockResolvedValueOnce({ ok: false, status, code, retryable: status >= 500 })
    .mockResolvedValueOnce({ ok: true, operation: forkOperation() });

  fireEvent.click(screen.getByRole("button", { name: "Start a separate approach" }));
  await screen.findByText(/Retrying uses the same request and saved turn/);

  const next = snapshot();
  next.report.overview.delivery_branch.branch_revision = 2;
  const head = {
    ...transcript.canonical_head!,
    completed_turn: 3,
    journal_event_seq: 6,
    conversation_seq: 6,
  };
  rerender(<TestWorkOverviewPage initial={next} transcript={transcriptWithHead(head)} />);
  expect(screen.getByText("Synced · 3 committed turns")).toBeVisible();

  fireEvent.click(screen.getByRole("button", { name: "Start a separate approach" }));
  await waitFor(() => expect(createBranch).toHaveBeenCalledTimes(2));
  expect(createBranch.mock.calls[1]).toEqual(createBranch.mock.calls[0]);
});

test("does not invent a fork boundary before any turn is committed", () => {
  render(<TestWorkOverviewPage initial={snapshot()} />);

  expect(screen.getByRole("button", { name: "Start a separate approach" })).toBeDisabled();
  expect(createBranch).not.toHaveBeenCalled();
});

test("switches only to an exact active branch identity", () => {
  const value = snapshot();
  const { selectedBranch, branchCatalog } = alternativeBranchProps(value);
  render(
    <WorkOverviewPage
      initial={value}
      selectedBranch={selectedBranch}
      branchCatalog={branchCatalog}
    />,
  );

  fireEvent.change(screen.getByLabelText("Work approach"), {
    target: { value: "branch-1" },
  });

  expect(push).toHaveBeenCalledWith("/works/work-1?branch=branch-1");
  expect(screen.getByRole("option", { name: "Alternative 1" })).toBeInTheDocument();
  expect(screen.getByText("conversation, goal, plan")).toBeVisible();
  expect(screen.getByText("checkpoint, workspace, artifacts")).toBeVisible();
  expect(screen.getByText("active runs and approvals")).toBeVisible();
});

test("archives a non-main approach with its exact aggregate and branch revisions", async () => {
  const value = snapshot();
  const branchProps = alternativeBranchProps(value);
  changeRetention.mockResolvedValue({
    ok: true,
    receipt: {
      schema_version: 1,
      work_id: "work-1",
      branch_id: "branch-2",
      request_id: "work-branch:archive:00000000-0000-4000-8000-000000000001",
      kind: "archive",
      work_revision: 3,
      branch_revision: 2,
      outcome: "applied",
    },
  });
  render(<WorkOverviewPage initial={value} {...branchProps} />);

  fireEvent.click(screen.getByRole("button", { name: "Archive this approach" }));

  await waitFor(() => expect(changeRetention).toHaveBeenCalledTimes(1));
  expect(changeRetention).toHaveBeenCalledWith({
    workId: "work-1",
    branchId: "branch-2",
    requestId: "work-branch:archive:00000000-0000-4000-8000-000000000001",
    expectedWorkRevision: 2,
    expectedBranchRevision: 1,
    kind: "archive",
  });
  expect(push).toHaveBeenCalledWith("/works/work-1?branch=branch-1");
});

test("restores an archived approach from the bounded archive surface", async () => {
  const value = snapshot();
  const branchProps = mainBranchProps(value);
  changeRetention.mockResolvedValue({
    ok: true,
    receipt: {
      schema_version: 1,
      work_id: "work-1",
      branch_id: "branch-2",
      request_id: "work-branch:restore:00000000-0000-4000-8000-000000000001",
      kind: "restore",
      work_revision: 4,
      branch_revision: 3,
      outcome: "applied",
    },
  });
  loadArchivedBranches.mockResolvedValue({
    ok: true,
    page: {
      schema_version: 1,
      work_id: "work-1",
      work_revision: 3,
      branches: [
        {
          branch_id: "branch-3",
          branch_revision: 2,
          origin_branch_id: "branch-1",
          archived_at: "2026-08-01T00:00:00Z",
          created_at: "2026-07-31T00:00:00Z",
        },
      ],
      next_cursor: null,
    },
  });
  render(
    <WorkOverviewPage
      initial={value}
      {...branchProps}
      archivedBranches={{
        schema_version: 1,
        work_id: "work-1",
        work_revision: 3,
        branches: [
          {
            branch_id: "branch-2",
            branch_revision: 2,
            origin_branch_id: "branch-1",
            archived_at: "2026-08-02T00:00:00Z",
            created_at: "2026-08-01T00:00:00Z",
          },
        ],
        next_cursor: {
          archived_at: "2026-08-02T00:00:00Z",
          branch_id: "branch-2",
        },
      }}
    />,
  );

  fireEvent.click(screen.getByRole("button", { name: "Restore" }));

  await waitFor(() => expect(changeRetention).toHaveBeenCalledTimes(1));
  expect(changeRetention).toHaveBeenCalledWith({
    workId: "work-1",
    branchId: "branch-2",
    requestId: "work-branch:restore:00000000-0000-4000-8000-000000000001",
    expectedWorkRevision: 3,
    expectedBranchRevision: 2,
    kind: "restore",
  });
  expect(push).toHaveBeenCalledWith("/works/work-1?branch=branch-2");
  fireEvent.click(screen.getByRole("button", { name: "Show more archived" }));
  expect(await screen.findByText("Archived Aug 1, 2026")).toBeVisible();
  expect(loadArchivedBranches).toHaveBeenCalledWith({
    workId: "work-1",
    before: {
      archived_at: "2026-08-02T00:00:00Z",
      branch_id: "branch-2",
    },
  });
});

test("requires inline confirmation and removes an archived approach only after terminal deletion", async () => {
  const value = snapshot();
  const branchProps = mainBranchProps(value);
  deleteBranch.mockResolvedValue({
    ok: true,
    operation: {
      schema_version: 1,
      operation_id: "deletion-1",
      work_id: "work-1",
      branch_id: "branch-2",
      state: "succeeded",
      phase: "complete",
      outcome: "deleted",
      work_revision: 4,
      branch_revision: 3,
      created_at: "2026-08-02T00:01:00Z",
      completed_at: "2026-08-02T00:01:01Z",
    },
  });
  render(
    <WorkOverviewPage
      initial={value}
      {...branchProps}
      archivedBranches={{
        schema_version: 1,
        work_id: "work-1",
        work_revision: 3,
        branches: [
          {
            branch_id: "branch-2",
            branch_revision: 2,
            origin_branch_id: "branch-1",
            archived_at: "2026-08-02T00:00:00Z",
            created_at: "2026-08-01T00:00:00Z",
          },
        ],
        next_cursor: null,
      }}
    />,
  );

  fireEvent.click(screen.getByRole("button", { name: "Delete" }));
  expect(deleteBranch).not.toHaveBeenCalled();
  expect(screen.getByText(/permanently remove this approach/i)).toBeVisible();
  fireEvent.click(screen.getByRole("button", { name: "Delete permanently" }));

  await waitFor(() => expect(deleteBranch).toHaveBeenCalledTimes(1));
  expect(deleteBranch).toHaveBeenCalledWith({
    workId: "work-1",
    branchId: "branch-2",
    requestId: "work-branch:delete:00000000-0000-4000-8000-000000000001",
    expectedWorkRevision: 3,
    expectedBranchRevision: 2,
  });
  await waitFor(() =>
    expect(screen.queryByText("Archived Aug 2, 2026")).not.toBeInTheDocument(),
  );
  expect(refresh).toHaveBeenCalled();
});

function archiveWindow(revision: number, day: number, more = true) {
  const archived_at = `2026-08-0${day}T00:00:00Z`;
  const branch_id = `archived-${day}`;
  return {
    schema_version: 1 as const,
    work_id: "work-1",
    work_revision: revision,
    branches: [{
      branch_id,
      branch_revision: 2,
      origin_branch_id: "branch-1",
      archived_at,
      created_at: "2026-07-31T00:00:00Z",
    }],
    next_cursor: more ? { archived_at, branch_id } : null,
  };
}

test.each([
  ["Restore", 404, null],
  ["Delete", 404, null],
  ["Delete", 409, "work_branch_deletion_conflict"],
] as const)("retries the original %s request after HTTP %i and archive refresh", async (action, status, code) => {
  const initial = snapshot();
  const view = (revision: number) => <TestWorkOverviewPage
    initial={initial} archivedBranches={archiveWindow(revision, 2, false)}
  />;
  const page = render(view(3));
  const failure = { ok: false, status, code, retryable: false } as const;
  const mutation = action === "Restore" ? changeRetention : deleteBranch;
  mutation.mockResolvedValueOnce(failure).mockResolvedValueOnce(failure);
  const submit = async () => {
    if (action === "Delete" && !screen.queryByRole("button", { name: "Delete permanently" })) {
      await clickApproachAction("Delete");
    }
    await clickApproachAction(action === "Delete" ? "Delete permanently" : "Restore");
  };
  await submit();
  page.rerender(view(5));
  await submit();
  expect(mutation).toHaveBeenCalledTimes(2);
  expect(mutation.mock.calls[0][0].expectedWorkRevision).toBe(3);
  expect(mutation.mock.calls[1]).toEqual(mutation.mock.calls[0]);
});

test.each(["lost", "delayed"])("a %s restore reply cannot apply to a rearchived approach", async timing => {
  const initial = snapshot();
  const view = (revision: number) => {
    const page = archiveWindow(revision + 1, 2, false);
    page.branches[0].branch_revision = revision;
    return <TestWorkOverviewPage initial={initial} archivedBranches={page} />;
  };
  const page = render(view(2));
  const first = Promise.withResolvers<Awaited<ReturnType<typeof changeRetention>>>();
  changeRetention.mockReturnValueOnce(first.promise);
  await clickApproachAction("Restore");
  const original = changeRetention.mock.calls[0][0];
  if (timing === "lost") await act(async () => first.reject(new Error("Response lost after commit")));

  // A restore and a subsequent archive each advanced the branch revision.
  page.rerender(view(4));
  if (timing === "delayed") {
    await act(async () => first.resolve({ ok: true, receipt: {
      schema_version: 1, work_id: original.workId, branch_id: original.branchId,
      kind: "restore", request_id: original.requestId,
      work_revision: 4, branch_revision: 3, outcome: "applied",
    } }));
  }
  expect(push).not.toHaveBeenCalled();
  expect(refresh).not.toHaveBeenCalled();
  changeRetention.mockRejectedValueOnce(new Error("Offline"));
  await clickApproachAction("Restore");
  const retry = changeRetention.mock.calls[1][0];
  expect(retry.requestId).not.toBe(original.requestId);
  expect(retry).toMatchObject({ expectedWorkRevision: 5, expectedBranchRevision: 4 });
});

test("requires confirmation again when the archived branch changes before deletion", async () => {
  const initial = snapshot();
  const page = render(<TestWorkOverviewPage initial={initial} archivedBranches={archiveWindow(3, 2)} />);
  await clickApproachAction("Delete");
  expect(screen.getByRole("button", { name: "Delete permanently" })).toBeVisible();
  const next = archiveWindow(5, 2);
  next.branches[0].branch_revision = 4;
  page.rerender(<TestWorkOverviewPage initial={initial} archivedBranches={next} />);
  expect(screen.queryByRole("button", { name: "Delete permanently" })).not.toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Delete" })).toBeEnabled();
});

test("an archive page requested during deletion cannot restore the deleted row at the same revision", async () => {
  const operation = {
    schema_version: 1 as const,
    operation_id: "deletion-1",
    work_id: "work-1",
    branch_id: "archived-2",
    work_revision: 4,
    branch_revision: 3,
    created_at: "2026-08-02T00:01:00Z",
  };
  deleteBranch.mockResolvedValueOnce({
    ok: true,
    operation: {
      ...operation, state: "pending", phase: "session_cleanup", outcome: "pending", completed_at: null,
    },
  });
  const progress = Promise.withResolvers<Response>();
  observeProgress.mockReturnValueOnce(progress.promise);
  const completed = {
    ok: true,
    operation: {
      ...operation, state: "succeeded", phase: "complete", outcome: "deleted",
      completed_at: "2026-08-02T00:01:01Z",
    },
  } as const;
  const earlier = Promise.withResolvers<Awaited<ReturnType<typeof loadArchivedBranches>>>();
  loadArchivedBranches.mockReturnValueOnce(earlier.promise);
  render(<TestWorkOverviewPage initial={snapshot()} archivedBranches={archiveWindow(3, 2)} />);
  fireEvent.click(screen.getByRole("button", { name: "Delete" }));
  fireEvent.click(screen.getByRole("button", { name: "Delete permanently" }));
  await screen.findByText("Removing session history…");
  fireEvent.click(screen.getByRole("button", { name: "Check progress" }));
  fireEvent.click(screen.getByRole("button", { name: "Show more archived" }));
  expect(loadArchivedBranches).toHaveBeenCalledTimes(1);
  await act(async () => progress.resolve(Response.json(completed)));
  await waitFor(() => expect(refresh).toHaveBeenCalledTimes(1));
  expect(screen.queryByText("Archived Aug 2, 2026")).not.toBeInTheDocument();

  await act(async () => earlier.resolve({ ok: true, page: archiveWindow(4, 1, false) }));
  expect(screen.queryByText("Archived Aug 2, 2026")).not.toBeInTheDocument();
});

test.each(["success", "conflict", "reject"])(
  "a late archive %s cannot replace a refreshed page or end its pending request",
  async (outcome) => {
    const earlier = Promise.withResolvers<Awaited<ReturnType<typeof loadArchivedBranches>>>();
    const latest = Promise.withResolvers<Awaited<ReturnType<typeof loadArchivedBranches>>>();
    loadArchivedBranches.mockReturnValueOnce(earlier.promise).mockReturnValueOnce(latest.promise);
    const initial = snapshot();
    const { rerender } = render(
      <TestWorkOverviewPage initial={initial} archivedBranches={archiveWindow(3, 2)} />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Show more archived" }));
    rerender(<TestWorkOverviewPage initial={initial} archivedBranches={archiveWindow(4, 3)} />);
    expect(screen.getByText("Archived Aug 3, 2026")).toBeVisible();
    fireEvent.click(screen.getByRole("button", { name: "Show more archived" }));
    expect(loadArchivedBranches).toHaveBeenCalledTimes(2);
    await act(async () => {
      if (outcome === "success") earlier.resolve({ ok: true, page: archiveWindow(3, 1, false) });
      else if (outcome === "reject") earlier.reject(new Error("offline"));
      else earlier.resolve({ ok: false, status: 409, code: "stale_archive", retryable: false });
    });
    expect(screen.getByText("Archived Aug 3, 2026")).toBeVisible();
    expect(screen.getByRole("button", { name: "Loading…" })).toBeDisabled();
    expect(screen.queryByText(/Archived approaches (are temporarily unavailable|changed)/)).toBeNull();
    expect(refresh).not.toHaveBeenCalled();
    await act(async () => latest.resolve({ ok: true, page: archiveWindow(4, 1, false) }));
    expect(screen.getByText("Archived Aug 1, 2026")).toBeVisible();
    expect(screen.queryByText("Archived Aug 2, 2026")).toBeNull();
    expect(screen.queryByRole("button", { name: "Show more archived" })).toBeNull();
  },
);

async function startArchivedDeletion() {
  const operation = {
    schema_version: 1 as const,
    operation_id: "deletion-1",
    work_id: "work-1",
    branch_id: "archived-2",
    work_revision: 4,
    branch_revision: 3,
    created_at: "2026-08-02T00:01:00Z",
  };
  deleteBranch.mockResolvedValueOnce({
    ok: true,
    operation: {
      ...operation, state: "pending", phase: "session_cleanup", outcome: "pending", completed_at: null,
    },
  });
  const initial = snapshot();
  const { rerender, unmount } = render(
    <TestWorkOverviewPage initial={initial} archivedBranches={archiveWindow(3, 2, false)} />,
  );
  fireEvent.click(screen.getByRole("button", { name: "Delete" }));
  await act(async () => {
    fireEvent.click(screen.getByRole("button", { name: "Delete permanently" }));
  });
  expect(screen.getByRole("button", { name: "Check progress" })).toBeVisible();
  return { operation, rerender, unmount, initial };
}

test("leaving during a manual check cancels only the read and ignores a late receipt", async () => {
  const { operation, unmount } = await startArchivedDeletion();
  const pending = Promise.withResolvers<Response>();
  observeProgress.mockReturnValueOnce(pending.promise);
  fireEvent.click(screen.getByRole("button", { name: "Check progress" }));
  const signal = observeProgress.mock.calls[0][1]?.signal;
  expect(signal?.aborted).toBe(false);
  unmount();
  expect(signal?.aborted).toBe(true);
  await act(async () => pending.resolve(Response.json({
    ok: true, operation: {
      ...operation, state: "succeeded", phase: "complete", outcome: "deleted",
      completed_at: "2026-08-02T00:01:01Z",
    },
  })));
  expect(refresh).not.toHaveBeenCalled();
  expect(deleteBranch).toHaveBeenCalledOnce();
});

test("a stalled progress read aborts and allows retry without repeating deletion", async () => {
  vi.useFakeTimers();
  const deadline = new AbortController();
  const timeout = vi.spyOn(AbortSignal, "timeout").mockReturnValueOnce(deadline.signal);
  try {
    const { operation } = await startArchivedDeletion();
    observeProgress.mockImplementationOnce((_url, init) => new Promise((_resolve, reject) => {
      const signal = init!.signal!;
      signal.addEventListener("abort", () => reject(signal.reason));
    })).mockResolvedValueOnce(Response.json({
      ok: true,
      operation: {
        ...operation, state: "succeeded", phase: "complete", outcome: "deleted",
        completed_at: "2026-08-02T00:01:01Z",
      },
    }));
    await act(async () => { await vi.advanceTimersByTimeAsync(500); });
    expect(screen.getByRole("button", { name: "Checking…" })).toBeDisabled();
    expect(timeout).toHaveBeenCalledWith(20_000);
    await act(async () => deadline.abort(new DOMException("Deadline exceeded", "TimeoutError")));
    expect(screen.getByText(/safe to check again/)).toBeVisible();
    expect(observeProgress).toHaveBeenCalledOnce();
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Check progress" })); });
    expect(observeProgress).toHaveBeenCalledTimes(2);
    expect(observeProgress.mock.calls[1][0]).toEqual(observeProgress.mock.calls[0][0]);
    expect(deleteBranch).toHaveBeenCalledOnce();
    expect(refresh).toHaveBeenCalledOnce();
    expect(screen.queryByText("Removing session history…")).toBeNull();
  } finally {
    timeout.mockRestore();
    vi.useRealTimers();
  }
});

test("releases archived actions when deletion can no longer be observed", async () => {
  vi.useFakeTimers();
  try {
    const { rerender } = await startArchivedDeletion();
    observeProgress.mockResolvedValueOnce(Response.json({
      ok: false, status: 404, code: "work_branch_deletion_not_found", retryable: false,
    }, { status: 404 }));
    await act(async () => { await vi.advanceTimersByTimeAsync(500); });
    expect(refresh).toHaveBeenCalledOnce();
    rerender(<TestWorkOverviewPage initial={snapshot()} archivedBranches={archiveWindow(5, 3, false)} />);
    await act(async () => { await vi.advanceTimersByTimeAsync(19_000); });
    expect(screen.getByText(/deletion could not be confirmed/i)).toBeVisible();
    expect(screen.queryByRole("button", { name: "Check progress" })).toBeNull();
    expect(screen.getByRole("button", { name: "Restore" })).toBeEnabled();
    expect(screen.getByRole("button", { name: "Delete" })).toBeEnabled();
    expect(observeProgress).toHaveBeenCalledOnce();
    expect(deleteBranch).toHaveBeenCalledOnce();
  } finally {
    vi.useRealTimers();
  }
});

test.each([
  { name: "another row", page: archiveWindow(4, 3, false), status: 403 },
  { name: "an empty archive", page: { ...archiveWindow(4, 3, false), branches: [] }, status: 404 },
  { name: "an unavailable archive", page: null, status: 503 },
])("keeps deletion progress reachable when a refresh returns $name", async ({ page, status }) => {
  vi.useFakeTimers();
  try {
    const { operation, initial, rerender } = await startArchivedDeletion();
    observeProgress.mockResolvedValueOnce(Response.json({
      ok: false, status, code: null, retryable: status >= 500,
    }, { status })).mockResolvedValueOnce(Response.json({
      ok: true,
      operation: {
        ...operation, state: "succeeded", phase: "complete", outcome: "deleted",
        completed_at: "2026-08-02T00:01:01Z",
      },
    }));

    await act(async () => { await vi.advanceTimersByTimeAsync(500); });
    expect(screen.getByText(/safe to check again/)).toBeVisible();

    rerender(<TestWorkOverviewPage initial={initial} archivedBranches={page} />);
    if (page?.branches.length) expect(screen.getByRole("button", { name: "Restore" })).toBeDisabled();
    expect(screen.getByText("Removing session history…")).toBeVisible();
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Check progress" }));
    });
    expect(observeProgress).toHaveBeenLastCalledWith(
      "/api/works/work-1/branches/archived-2/operations/deletion/deletion-1",
      expect.objectContaining({ cache: "no-store" }),
    );
    expect(deleteBranch).toHaveBeenCalledTimes(1);
    expect(refresh).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole("button", { name: "Check progress" })).toBeNull();
    expect(screen.queryByText(/safe to check again/)).toBeNull();
    if (page?.branches.length) expect(screen.getByRole("button", { name: "Restore" })).toBeEnabled();
  } finally {
    vi.useRealTimers();
  }
});

test("keeps a converging deletion visible as typed operation progress", async () => {
  const value = snapshot();
  const branchProps = mainBranchProps(value);
  deleteBranch.mockResolvedValue({
    ok: true,
    operation: {
      schema_version: 1,
      operation_id: "deletion-1",
      work_id: "work-1",
      branch_id: "branch-2",
      state: "pending",
      phase: "session_cleanup",
      outcome: "pending",
      work_revision: 4,
      branch_revision: 3,
      created_at: "2026-08-02T00:01:00Z",
      completed_at: null,
    },
  });
  render(
    <WorkOverviewPage
      initial={value}
      {...branchProps}
      archivedBranches={{
        schema_version: 1,
        work_id: "work-1",
        work_revision: 3,
        branches: [
          {
            branch_id: "branch-2",
            branch_revision: 2,
            origin_branch_id: "branch-1",
            archived_at: "2026-08-02T00:00:00Z",
            created_at: "2026-08-01T00:00:00Z",
          },
        ],
        next_cursor: null,
      }}
    />,
  );

  fireEvent.click(screen.getByRole("button", { name: "Delete" }));
  fireEvent.click(screen.getByRole("button", { name: "Delete permanently" }));

  expect(await screen.findByText("Removing session history…")).toBeVisible();
  expect(screen.getByRole("button", { name: "Check progress" })).toBeVisible();
  expect(screen.queryByRole("button", { name: "Restore" })).not.toBeInTheDocument();
});

test("loads deterministic comparison facts only after explicit user intent", async () => {
  const value = snapshot();
  const branchProps = alternativeBranchProps(value);
  compareBranches.mockResolvedValue({ ok: true, comparison: comparison() });
  render(<WorkOverviewPage initial={value} {...branchProps} />);

  expect(compareBranches).not.toHaveBeenCalled();
  expect(screen.queryByLabelText("Approach comparison")).not.toBeInTheDocument();

  fireEvent.click(
    screen.getByRole("button", { name: "Compare with Main result" }),
  );

  expect(await screen.findByLabelText("Approach comparison")).toBeVisible();
  expect(compareBranches).toHaveBeenCalledWith({
    workId: "work-1",
    leftBranchId: "branch-2",
    rightBranchId: "branch-1",
  });
  expect(screen.getByText("Comparable foundation")).toBeVisible();
  expect(screen.getByText("Same revision")).toBeVisible();
  expect(screen.getByText("Same · 3 vs 3 items")).toBeVisible();
  expect(
    screen.getByText(
      "Not compared yet: change details, risks, time and cost.",
    ),
  ).toBeVisible();
  expect(screen.getByText(/has not chosen a preferred approach/i)).toBeVisible();
  expect(screen.getByRole("button", { name: "Use this result" })).toBeEnabled();
});

test("uses only the exact compared result and refreshes after the sealed receipt", async () => {
  const value = snapshot();
  const branchProps = alternativeBranchProps(value);
  const report = comparison();
  compareBranches.mockResolvedValue({ ok: true, comparison: report });
  selectDelivery.mockResolvedValue({
    ok: true,
    receipt: {
      schema_version: 1,
      work_id: "work-1",
      request_id: "work-delivery:00000000-0000-4000-8000-000000000001",
      delivery_branch_id: "branch-2",
      work_revision: 3,
      branch_revision: 1,
      graph_revision: 1,
      outcome: "selected",
    },
  });
  render(<WorkOverviewPage initial={value} {...branchProps} />);

  fireEvent.click(screen.getByRole("button", { name: "Compare with Main result" }));
  fireEvent.click(await screen.findByRole("button", { name: "Use this result" }));

  await waitFor(() => expect(selectDelivery).toHaveBeenCalledTimes(1));
  expect(selectDelivery).toHaveBeenCalledWith({
    workId: "work-1",
    requestId: "work-delivery:00000000-0000-4000-8000-000000000001",
    comparison: report,
  });
  expect(refresh).toHaveBeenCalledTimes(1);
  expect(screen.queryByLabelText("Approach comparison")).not.toBeInTheDocument();
});

test("invalidates a stale comparison instead of retrying it against changed facts", async () => {
  const value = snapshot();
  const branchProps = alternativeBranchProps(value);
  compareBranches.mockResolvedValue({ ok: true, comparison: comparison() });
  selectDelivery.mockResolvedValue({
    ok: false,
    status: 409,
    code: "work_delivery_selection_conflict",
    retryable: false,
  });
  render(<WorkOverviewPage initial={value} {...branchProps} />);

  fireEvent.click(screen.getByRole("button", { name: "Compare with Main result" }));
  fireEvent.click(await screen.findByRole("button", { name: "Use this result" }));

  expect(await screen.findByText(/changed after it was compared/i)).toBeVisible();
  expect(screen.queryByLabelText("Approach comparison")).not.toBeInTheDocument();
  expect(refresh).toHaveBeenCalledTimes(1);
});

test("retries an unconfirmed selection with the same idempotency identity", async () => {
  const value = snapshot();
  const branchProps = alternativeBranchProps(value);
  const report = comparison();
  compareBranches.mockResolvedValue({ ok: true, comparison: report });
  selectDelivery
    .mockResolvedValueOnce({
      ok: false,
      status: 503,
      code: "work_write_unavailable",
      retryable: true,
    })
    .mockResolvedValueOnce({
      ok: true,
      receipt: {
        schema_version: 1,
        work_id: "work-1",
        request_id: "work-delivery:00000000-0000-4000-8000-000000000001",
        delivery_branch_id: "branch-2",
        work_revision: 3,
        branch_revision: 1,
        graph_revision: 1,
        outcome: "selected",
      },
    });
  render(<WorkOverviewPage initial={value} {...branchProps} />);

  fireEvent.click(screen.getByRole("button", { name: "Compare with Main result" }));
  fireEvent.click(await screen.findByRole("button", { name: "Use this result" }));
  expect(await screen.findByText(/safely try the same request again/i)).toBeVisible();
  fireEvent.click(screen.getByRole("button", { name: "Use this result" }));

  await waitFor(() => expect(selectDelivery).toHaveBeenCalledTimes(2));
  expect(selectDelivery.mock.calls[0]![0].requestId).toBe(
    selectDelivery.mock.calls[1]![0].requestId,
  );
  expect(refresh).toHaveBeenCalledTimes(1);
});

test("shows typed basis incompatibility without ranking either approach", async () => {
  const value = snapshot();
  const branchProps = alternativeBranchProps(value);
  const report = comparison({
    directly_comparable: false,
    blockers: ["goal_revision_differs"],
    left: {
      ...comparison().left,
    },
  });
  compareBranches.mockResolvedValue({ ok: true, comparison: report });
  render(<WorkOverviewPage initial={value} {...branchProps} />);

  fireEvent.click(
    screen.getByRole("button", { name: "Compare with Main result" }),
  );

  expect(await screen.findByText("Not directly comparable")).toBeVisible();
  expect(screen.getByText("Different revision")).toBeVisible();
  expect(screen.queryByText(/winner|recommended/i)).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: "Use this result" })).not.toBeInTheDocument();
});

test("keeps a retryable comparison failure local and retryable", async () => {
  const value = snapshot();
  const branchProps = alternativeBranchProps(value);
  compareBranches.mockResolvedValue({
    ok: false,
    status: 503,
    code: "work_branch_comparison_unavailable",
    retryable: true,
  });
  render(<WorkOverviewPage initial={value} {...branchProps} />);

  fireEvent.click(
    screen.getByRole("button", { name: "Compare with Main result" }),
  );

  expect(
    await screen.findByText(
      "The comparison is temporarily unavailable. You can safely try again.",
    ),
  ).toBeVisible();
  expect(
    screen.getByRole("button", { name: "Compare with Main result" }),
  ).toBeEnabled();
  expect(refresh).not.toHaveBeenCalled();
});

test("discards a comparison response after the selected branch changes", async () => {
  const first = snapshot();
  const alternative = alternativeBranchProps(first);
  let resolveComparison!: (value: {
    ok: true;
    comparison: WorkBranchComparisonReportV2;
  }) => void;
  compareBranches.mockReturnValue(
    new Promise((resolve) => {
      resolveComparison = resolve;
    }),
  );
  const { rerender } = render(
    <WorkOverviewPage initial={first} {...alternative} />,
  );
  fireEvent.click(
    screen.getByRole("button", { name: "Compare with Main result" }),
  );

  const second = snapshot();
  const main = mainBranchProps(second);
  rerender(<WorkOverviewPage initial={second} {...main} />);
  resolveComparison({ ok: true, comparison: comparison() });

  await waitFor(() => expect(compareBranches).toHaveBeenCalledTimes(1));
  expect(screen.queryByLabelText("Approach comparison")).not.toBeInTheDocument();
  expect(
    screen.queryByRole("button", { name: "Compare with Main result" }),
  ).not.toBeInTheDocument();
});

const pendingFork = forkOperation({ state: "pending", outcome: "pending", completed_at: null });

async function clickApproachAction(name: string) {
  await act(async () => { fireEvent.click(screen.getByRole("button", { name })); });
}

async function exhaustForkChecks() {
  for (const delay of [500, 1_000, 2_000, 4_000, 4_000, 4_000, 61_000]) {
    await act(() => vi.advanceTimersByTimeAsync(delay));
  }
}

test("resumes a stalled fork only on request, using the original saved turn and request ID", async () => {
  vi.useFakeTimers();
  try {
    createBranch.mockRejectedValueOnce(new Error("Lost reply"))
      .mockResolvedValueOnce({ ok: true, operation: pendingFork })
      .mockRejectedValueOnce(new Error("Lost resume reply"))
      .mockResolvedValueOnce({ ok: true, operation: forkOperation() });
    observeProgress.mockImplementation(async () => Response.json({ ok: true, operation: pendingFork }));
    const page = render(<TestWorkOverviewPage initial={snapshot()} transcript={transcriptWithHead()} />);
    await clickApproachAction("Start a separate approach");
    await clickApproachAction("Start a separate approach");
    expect(screen.queryByRole("button", { name: "Resume creation" })).toBeNull();
    // Even after the executor lease expires, observation alone cannot restart the writer.
    await exhaustForkChecks();
    expect(observeProgress).toHaveBeenCalledTimes(6);
    expect(createBranch).toHaveBeenCalledTimes(2);
    const advanced = snapshot();
    advanced.report.overview.delivery_branch.branch_revision++;
    page.rerender(<TestWorkOverviewPage initial={advanced} transcript={null} />);
    await clickApproachAction("Resume creation");
    await act(() => vi.advanceTimersByTimeAsync(5_000));
    expect(observeProgress).toHaveBeenCalledTimes(6);
    await clickApproachAction("Check progress");
    expect(observeProgress.mock.calls.at(-1)?.[0]).toBe("/api/works/work-1/branches/branch-1/operations/fork/fork-1");
    expect(createBranch).toHaveBeenCalledTimes(3);
    await clickApproachAction("Resume creation");
    expect(createBranch).toHaveBeenCalledTimes(4);
    for (const call of createBranch.mock.calls.slice(1)) expect(call).toEqual(createBranch.mock.calls[0]);
    expect(push).toHaveBeenCalledExactlyOnceWith("/works/work-1?branch=branch-2");
  } finally {
    vi.useRealTimers();
  }
});

test.each([
  { action: "check", reads: 1, writes: 1 },
  { action: "stop", reads: 0, writes: 1 },
  { action: "resume", reads: 6, writes: 2 },
])("releases the fork after a permanent $action failure", async ({ action, reads, writes }) => {
  vi.useFakeTimers();
  try {
    const gone = { ok: false, status: 404, code: "work_fork_not_found", retryable: false } as const;
    createBranch.mockResolvedValueOnce({ ok: true, operation: pendingFork });
    render(<TestWorkOverviewPage initial={snapshot()} transcript={transcriptWithHead()} />);
    await clickApproachAction("Start a separate approach");
    if (action === "check") {
      observeProgress.mockResolvedValueOnce(Response.json(gone, { status: gone.status }));
    } else if (action === "stop") {
      abortBranch.mockResolvedValueOnce(gone);
      await clickApproachAction("Stop creating");
    } else {
      observeProgress.mockImplementation(async () => Response.json({ ok: true, operation: pendingFork }));
      await exhaustForkChecks();
      createBranch.mockResolvedValueOnce({ ok: false, status: 409, code: "work_archived", retryable: false });
      await clickApproachAction("Resume creation");
    }
    await act(() => vi.advanceTimersByTimeAsync(500));
    expect(screen.getByText(/creation could not be confirmed/i)).toBeVisible();
    expect(screen.getByRole("button", { name: "Start a separate approach" })).toBeEnabled();
    expect(screen.queryByRole("button", { name: "Stop creating" })).toBeNull();
    expect(refresh).toHaveBeenCalledOnce();
    expect(push).not.toHaveBeenCalled();
    expect(createBranch).toHaveBeenCalledTimes(writes);
    expect(observeProgress).toHaveBeenCalledTimes(reads);
  } finally {
    vi.useRealTimers();
  }
});

test("keeps the pending creation and stops the same operation after returning", async () => {
  createBranch.mockResolvedValue({ ok: true, operation: pendingFork });
  abortBranch.mockResolvedValue({ ok: true });
  const view = <TestWorkOverviewPage initial={snapshot()} transcript={transcriptWithHead()} />;
  const page = render(<Activity mode="visible">{view}</Activity>);
  fireEvent.click(screen.getByRole("button", { name: "Start a separate approach" }));
  await screen.findByRole("button", { name: "Stop creating" });
  page.rerender(<Activity mode="hidden">{view}</Activity>);
  page.rerender(<Activity mode="visible">{view}</Activity>);
  expect(screen.queryByRole("button", { name: "Start a separate approach" })).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Stop creating" }));

  await waitFor(() => expect(abortBranch).toHaveBeenCalledTimes(1));
  expect(createBranch).toHaveBeenCalledOnce();
  expect(abortBranch).toHaveBeenCalledWith({
    workId: "work-1",
    originBranchId: "branch-1",
    operationId: "fork-1",
  });
  expect(screen.queryByRole("button", { name: "Stop creating" })).not.toBeInTheDocument();
});

test.each(["failure", "success"])("a late stop %s cannot replace a confirmed abort or affect a new fork", async (reply) => {
  vi.useFakeTimers();
  try {
    const stop = Promise.withResolvers<Awaited<ReturnType<typeof abortBranch>>>();
    abortBranch.mockReturnValueOnce(stop.promise);
    createBranch.mockResolvedValueOnce({ ok: true, operation: pendingFork });
    observeProgress.mockResolvedValueOnce(Response.json({
      ok: true, operation: forkOperation({ state: "aborted", outcome: "aborted" }),
    }));
    render(<TestWorkOverviewPage initial={snapshot()} transcript={transcriptWithHead()} />);
    await clickApproachAction("Start a separate approach");
    fireEvent.click(screen.getByRole("button", { name: "Stop creating" }));
    expect(abortBranch).toHaveBeenCalledOnce();
    await act(() => vi.advanceTimersByTimeAsync(500));
    expect(screen.getByText(/Alternative creation stopped/)).toBeVisible();
    if (reply === "failure") {
      await act(async () => stop.reject(new Error("Lost response")));
      expect(screen.getByText(/Alternative creation stopped/)).toBeVisible();
    } else {
      createBranch.mockResolvedValueOnce({ ok: true, operation: { ...pendingFork, operation_id: "fork-2" } });
      await clickApproachAction("Start a separate approach");
      await act(async () => stop.resolve({ ok: true }));
      expect(screen.getByRole("button", { name: "Stop creating" })).toBeEnabled();
      expect(screen.queryByText(/Alternative creation stopped/)).toBeNull();
    }
  } finally {
    vi.useRealTimers();
  }
});

test.each(["timeout", "exhaustion", 401, 403, 404, 408, 429, 503])(
  "rechecks the same fork after %s without resubmitting", async (reason) => {
  vi.useFakeTimers();
  try {
    createBranch.mockResolvedValue({ ok: true, operation: pendingFork });
    observeProgress.mockImplementation(async () => Response.json({ ok: true, operation: pendingFork }));
    if (reason === "timeout") observeProgress.mockRejectedValueOnce(new DOMException("Timed out", "TimeoutError"));
    if (typeof reason === "number") {
      observeProgress.mockResolvedValueOnce(Response.json({
        ok: false, status: reason, code: null, retryable: reason >= 500,
      }, { status: reason }));
    }
    render(<TestWorkOverviewPage initial={snapshot()} transcript={transcriptWithHead()} />);
    await clickApproachAction("Start a separate approach");
    await exhaustForkChecks();
    const checks = reason === "exhaustion" ? 6 : 1;
    expect(observeProgress).toHaveBeenCalledTimes(checks);
    expect(screen.getByText(reason === "exhaustion" ? /taking longer than expected/i : /could not load creation progress/i)).toBeVisible();
    expect(screen.queryByRole("button", { name: "Start a separate approach" })).toBeNull();

    observeProgress.mockResolvedValueOnce(Response.json({ ok: true, operation: forkOperation() }));
    await clickApproachAction("Check progress");
    expect(observeProgress).toHaveBeenCalledTimes(checks + 1);
    expect(observeProgress.mock.calls.at(-1)?.[0]).toBe("/api/works/work-1/branches/branch-1/operations/fork/fork-1");
    expect(createBranch).toHaveBeenCalledOnce();
    expect(push).toHaveBeenCalledExactlyOnceWith("/works/work-1?branch=branch-2");
  } finally {
    vi.useRealTimers();
  }
});
