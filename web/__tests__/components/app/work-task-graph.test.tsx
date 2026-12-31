import type { WorkTaskGraphItemV2, WorkTaskGraphPageV2 } from "@astra/sdk";
import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";

const refresh = vi.fn();
const loadPage = vi.fn();
const refreshHead = vi.fn();

vi.mock("next/navigation", () => ({
  useRouter: () => ({ refresh }),
}));

vi.mock("@/app/(workspace)/works/[workId]/actions", () => ({
  loadWorkTaskGraphPageAction: (...args: unknown[]) => loadPage(...args),
  refreshWorkTaskGraphAction: (...args: unknown[]) => refreshHead(...args),
}));

import { WorkTaskGraph } from "@/components/app/work-task-graph";

function item(
  itemId: string,
  objective: string,
  execution: WorkTaskGraphItemV2["execution"] = {
    status: "not_started",
    terminal: false,
    run: null,
  },
  delivery: WorkTaskGraphItemV2["delivery"] = {
    status: "unreported",
    summary: null,
    blocker_kind: null,
    unavailable_capabilities: [],
  },
): WorkTaskGraphItemV2 {
  return {
    item_id: itemId,
    revision: 1,
    kind: itemId === "root" ? "milestone" : "task",
    objective,
    expected_result: `${objective} is reviewable`,
    declaration_state: "active",
    execution,
    delivery,
  };
}

function page(overrides: Partial<WorkTaskGraphPageV2> = {}): WorkTaskGraphPageV2 {
  return {
    schema_version: 2,
    scope: "declared_work",
    basis: {
      work_id: "work-1",
      work_revision: 2,
      goal_revision: 1,
      goal: "Ship the change",
      branch_id: "branch-1",
      branch_revision: 2,
      branch_goal_revision: 1,
      branch_basis_graph_revision: 1,
      graph_revision: 2,
      graph_item_count: 2,
      graph_edge_count: 1,
      graph_manifest_hash: `sha256:${"b".repeat(64)}`,
    },
    cursor: { graph_revision: 2, item_offset: 0, dependency_offset: 0 },
    next_cursor: { graph_revision: 2, item_offset: 1, dependency_offset: 1 },
    items: {
      offset: 0,
      limit: 1,
      total: 2,
      entries: [item("root", "Prepare implementation")],
    },
    dependencies: {
      offset: 0,
      limit: 1,
      total: 1,
      entries: [
        {
          predecessor_item_id: "root",
          successor_item_id: "verify",
          kind: "dependency",
        },
      ],
    },
    ...overrides,
  };
}

beforeEach(() => {
  refresh.mockReset();
  loadPage.mockReset();
  refreshHead.mockReset();
});

test("shows a delivered terminal attempt as completed", () => {
  const completed = item("root", "Implement change", {
    status: "completed",
    terminal: true,
    run: {
      run_id: "run-1",
      attempt_id: "run-1",
      graph_revision: 2,
      run_generation: 3,
      last_event_idx: 9,
      updated_at: "2026-08-03T00:00:00Z",
    },
  }, {
    status: "delivered",
    summary: "Implementation delivered.",
    blocker_kind: null,
    unavailable_capabilities: [],
  });
  const initial = page({
    next_cursor: null,
    items: { offset: 0, limit: 8, total: 1, entries: [completed] },
    dependencies: { offset: 0, limit: 128, total: 0, entries: [] },
  });

  render(<WorkTaskGraph initial={initial} />);

  fireEvent.click(screen.getByRole("button", { name: /history/i }));
  expect(screen.getByText("Completed")).toBeInTheDocument();
  expect(screen.queryByText("Verified")).not.toBeInTheDocument();
  expect(
    screen.queryByRole("button", { name: "Needs attention 1" }),
  ).not.toBeInTheDocument();
  expect(refreshHead).not.toHaveBeenCalled();
});

test("does not let a terminal run without typed delivery disappear from Current", () => {
  const terminal = item("root", "Implement change", {
    status: "completed",
    terminal: true,
    run: {
      run_id: "run-1",
      attempt_id: "run-1",
      graph_revision: 2,
      run_generation: 1,
      last_event_idx: 4,
      updated_at: "2026-08-03T00:00:04Z",
    },
  });
  render(
    <WorkTaskGraph
      initial={page({
        next_cursor: null,
        items: { offset: 0, limit: 8, total: 1, entries: [terminal] },
        dependencies: { offset: 0, limit: 128, total: 0, entries: [] },
      })}
    />,
  );

  expect(screen.getByText("Result not reported")).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Current 1" })).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Needs attention 1" })).toBeInTheDocument();
});

test("renders a typed blocked delivery and its actionable capability fact", () => {
  const blocked = item(
    "root",
    "Fetch release metadata",
    {
      status: "completed",
      terminal: true,
      run: {
        run_id: "run-1",
        attempt_id: "run-1",
        graph_revision: 2,
        run_generation: 1,
        last_event_idx: 4,
        updated_at: "2026-08-03T00:00:04Z",
      },
    },
    {
      status: "blocked",
      summary: "The remote fetch capability is unavailable.",
      blocker_kind: "capability_unavailable",
      unavailable_capabilities: ["web_fetch"],
    },
  );
  render(
    <WorkTaskGraph
      initial={page({
        next_cursor: null,
        items: { offset: 0, limit: 8, total: 1, entries: [blocked] },
        dependencies: { offset: 0, limit: 128, total: 0, entries: [] },
      })}
    />,
  );

  expect(screen.getByText("Blocked")).toBeInTheDocument();
  fireEvent.click(screen.getByRole("button", { name: "Details for Fetch release metadata" }));
  expect(screen.getByText(/remote fetch capability is unavailable/i)).toBeInTheDocument();
  expect(screen.getByText(/unavailable: web_fetch/i)).toBeInTheDocument();
});

test("updates execution state while the Work turn is still live", async () => {
  const running = item("root", "Prepare implementation", {
    status: "running",
    terminal: false,
    run: {
      run_id: "run-1",
      attempt_id: "run-1",
      graph_revision: 2,
      run_generation: 1,
      last_event_idx: 3,
      updated_at: "2026-08-03T00:00:03Z",
    },
  });
  refreshHead.mockResolvedValue({
    ok: true,
    page: page({
      items: { offset: 0, limit: 1, total: 2, entries: [running] },
    }),
  });

  render(<WorkTaskGraph initial={page()} live />);

  expect(screen.getByText("Live")).toBeInTheDocument();
  expect(await screen.findByText("Working")).toBeInTheDocument();
  expect(screen.getByText("Updated")).toBeInTheDocument();
  expect(refreshHead).toHaveBeenCalledWith({
    workId: "work-1",
    branchId: "branch-1",
  });
});

test("observes typed delivery settlement without requiring a graph revision change", async () => {
  const basis = { ...page().basis, graph_item_count: 1, graph_edge_count: 0 };
  const terminal = item("root", "Fetch release metadata", {
    status: "completed",
    terminal: true,
    run: {
      run_id: "run-1",
      attempt_id: "run-1",
      graph_revision: 2,
      run_generation: 1,
      last_event_idx: 4,
      updated_at: "2026-08-03T00:00:04Z",
    },
  });
  const blocked = {
    ...terminal,
    delivery: {
      status: "blocked" as const,
      summary: "The remote capability is unavailable.",
      blocker_kind: "capability_unavailable" as const,
      unavailable_capabilities: ["web_fetch"],
    },
  };
  refreshHead.mockResolvedValue({
    ok: true,
    page: page({
      basis,
      next_cursor: null,
      items: { offset: 0, limit: 8, total: 1, entries: [blocked] },
      dependencies: { offset: 0, limit: 128, total: 0, entries: [] },
    }),
  });

  render(
    <WorkTaskGraph
      initial={page({
        basis,
        next_cursor: null,
        items: { offset: 0, limit: 8, total: 1, entries: [terminal] },
        dependencies: { offset: 0, limit: 128, total: 0, entries: [] },
      })}
      live
    />,
  );

  expect(await screen.findByText("Blocked")).toBeInTheDocument();
  expect(screen.getByText("Updated")).toBeInTheDocument();
});

test("observes a read-only Work quietly without duplicating the initial read", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  try {
    refreshHead.mockResolvedValue({ ok: true, page: page() });
    render(<WorkTaskGraph initial={page()} />);

    expect(refreshHead).not.toHaveBeenCalled();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(29_999);
    });
    expect(refreshHead).not.toHaveBeenCalled();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
    });
    expect(refreshHead).toHaveBeenCalledTimes(1);
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("ignores a pending graph refresh after the selected branch changes", async () => {
  let finishOldBranch!: (result: {
    ok: true;
    page: WorkTaskGraphPageV2;
  }) => void;
  const branchA = page();
  const branchB = page({
    basis: { ...page().basis, branch_id: "branch-2" },
    next_cursor: null,
    items: {
      offset: 0,
      limit: 8,
      total: 1,
      entries: [item("root", "Selected branch plan")],
    },
    dependencies: { offset: 0, limit: 128, total: 0, entries: [] },
  });
  const oldBranchUpdate = page({
    basis: {
      ...page().basis,
      graph_revision: 3,
      graph_manifest_hash: `sha256:${"c".repeat(64)}`,
    },
    next_cursor: null,
    items: {
      offset: 0,
      limit: 8,
      total: 1,
      entries: [item("root", "Stale branch plan")],
    },
    dependencies: { offset: 0, limit: 128, total: 0, entries: [] },
  });
  refreshHead.mockImplementation(
    () =>
      new Promise((resolve) => {
        finishOldBranch = resolve;
      }),
  );
  const rendered = render(<WorkTaskGraph initial={branchA} live />);
  await waitFor(() => {
    expect(refreshHead).toHaveBeenCalledWith({ workId: "work-1", branchId: "branch-1" });
  });

  rendered.rerender(<WorkTaskGraph initial={branchB} live />);
  expect(await screen.findByText("Selected branch plan")).toBeInTheDocument();
  await act(async () => {
    finishOldBranch({ ok: true, page: oldBranchUpdate });
    await Promise.resolve();
  });

  expect(screen.getByText("Selected branch plan")).toBeInTheDocument();
  expect(screen.queryByText("Stale branch plan")).not.toBeInTheDocument();
});

test("loads the exact pinned continuation and exposes dependency identities", async () => {
  loadPage.mockResolvedValue({
    ok: true,
    page: page({
      cursor: { graph_revision: 2, item_offset: 1, dependency_offset: 1 },
      next_cursor: null,
      items: {
        offset: 1,
        limit: 1,
        total: 2,
        entries: [item("verify", "Verify behavior")],
      },
      dependencies: { offset: 1, limit: 1, total: 1, entries: [] },
    }),
  });
  render(<WorkTaskGraph initial={page()} />);

  fireEvent.click(screen.getByRole("button", { name: "Show more plan items" }));

  expect(await screen.findByText("Verify behavior")).toBeInTheDocument();
  expect(loadPage).toHaveBeenCalledWith({
    workId: "work-1",
    branchId: "branch-1",
    cursor: { graph_revision: 2, item_offset: 1, dependency_offset: 1 },
  });
  const prepare = screen.getByRole("button", { name: "Details for Prepare implementation" });
  const verify = screen.getByRole("button", { name: "Details for Verify behavior" });
  fireEvent.click(verify);
  expect(verify).toHaveAttribute("aria-expanded", "true");
  expect(prepare).toHaveAttribute("aria-expanded", "false");
  expect(screen.getAllByText("Prepare implementation")).toHaveLength(2);
  expect(screen.getByText("Blocked by")).toBeInTheDocument();
  fireEvent.click(screen.getByRole("button", { name: "Details for Verify behavior" }));
  expect(screen.queryByText("Blocked by")).not.toBeInTheDocument();
});

test.each(["refresh", "continuation"])(
  "keeps a same-revision delivery and the next plan page when %s finishes first",
  async (first) => {
    const refreshResult = Promise.withResolvers();
    const pageResult = Promise.withResolvers();
    refreshHead.mockReturnValueOnce(refreshResult.promise);
    loadPage.mockReturnValueOnce(pageResult.promise);
    const initial = page();
    const delivered = item("root", "Prepare implementation", {
      status: "completed",
      terminal: true,
      run: {
        run_id: "run-1",
        attempt_id: "run-1",
        graph_revision: 2,
        run_generation: 1,
        last_event_idx: 4,
        updated_at: "2026-08-03T00:00:04Z",
      },
    }, { status: "delivered", summary: "Done", blocker_kind: null, unavailable_capabilities: [] });
    const finishRefresh = () => refreshResult.resolve({
      ok: true,
      page: page({ items: { ...initial.items, entries: [delivered] } }),
    });
    const finishPage = () => pageResult.resolve({
      ok: true,
      page: page({
        cursor: initial.next_cursor!,
        next_cursor: null,
        items: { offset: 1, limit: 1, total: 2, entries: [item("verify", "Verify behavior")] },
        dependencies: { offset: 1, limit: 1, total: 1, entries: [] },
      }),
    });

    render(<WorkTaskGraph initial={initial} live />);
    await waitFor(() => expect(refreshHead).toHaveBeenCalledOnce());
    fireEvent.click(screen.getByRole("button", { name: "Show more plan items" }));
    expect(loadPage).toHaveBeenCalledOnce();
    if (first === "refresh") {
      await act(finishRefresh);
      expect(screen.queryByText("Prepare implementation")).not.toBeInTheDocument();
      await act(finishPage);
    } else {
      await act(finishPage);
      expect(screen.getByText("Verify behavior")).toBeInTheDocument();
      await act(finishRefresh);
    }
    expect(screen.getByText("Verify behavior")).toBeInTheDocument();
    expect(screen.queryByText("Prepare implementation")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Current 1" })).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /history/i }));
    expect(screen.getByText("Completed")).toBeInTheDocument();
  },
);

test.each(["success", "conflict", "rejection"])(
  "ignores a late page %s after a fresh initial snapshot takes over the same cursor",
  async (outcome) => {
    const previous = Promise.withResolvers();
    const current = Promise.withResolvers();
    loadPage.mockReturnValueOnce(previous.promise).mockReturnValueOnce(current.promise);
    const result = {
      ok: true,
      page: page({
        cursor: page().next_cursor!,
        next_cursor: null,
        items: { offset: 1, limit: 1, total: 2, entries: [item("verify", "Verify behavior")] },
        dependencies: { offset: 1, limit: 1, total: 1, entries: [] },
      }),
    };
    const { rerender } = render(<WorkTaskGraph initial={page()} />);
    fireEvent.click(screen.getByRole("button", { name: "Show more plan items" }));
    rerender(<WorkTaskGraph initial={page()} />);
    fireEvent.click(screen.getByRole("button", { name: "Show more plan items" }));
    expect(loadPage).toHaveBeenCalledTimes(2);

    await act(async () => {
      if (outcome === "rejection") previous.reject(new Error("Offline"));
      else previous.resolve(outcome === "success" ? result : { ok: false, status: 409 });
    });
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    expect(screen.queryByText("Verify behavior")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Loading/ })).toBeDisabled();

    await act(async () => current.resolve(result));
    expect(screen.getByText("Verify behavior")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  },
);

test("lets a newer live revision paginate before the old continuation settles", async () => {
  const refreshResult = Promise.withResolvers();
  const previous = Promise.withResolvers();
  refreshHead.mockReturnValueOnce(refreshResult.promise);
  loadPage.mockReturnValueOnce(previous.promise);
  const initial = page();
  const next = page({
    basis: { ...initial.basis, graph_revision: 3, graph_manifest_hash: `sha256:${"c".repeat(64)}` },
    cursor: { ...initial.cursor, graph_revision: 3 },
    next_cursor: { ...initial.next_cursor!, graph_revision: 3 },
    items: { ...initial.items, entries: [item("root", "Updated plan")] },
  });
  render(<WorkTaskGraph initial={initial} live />);
  await waitFor(() => expect(refreshHead).toHaveBeenCalledOnce());
  fireEvent.click(screen.getByRole("button", { name: "Show more plan items" }));

  await act(async () => refreshResult.resolve({ ok: true, page: next }));
  expect(screen.getByText("Updated plan")).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Show more plan items" })).toBeEnabled();
  await act(async () => previous.resolve({ ok: false, status: 409 }));
  expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Show more plan items" })).toBeEnabled();
});

test("rejects a continuation from another graph instead of splicing revisions", async () => {
  const drifted = page({
    basis: {
      ...page().basis,
      graph_revision: 3,
      graph_manifest_hash: `sha256:${"c".repeat(64)}`,
    },
    cursor: { graph_revision: 2, item_offset: 1, dependency_offset: 1 },
  });
  loadPage.mockResolvedValue({ ok: true, page: drifted });
  render(<WorkTaskGraph initial={page()} />);

  fireEvent.click(screen.getByRole("button", { name: "Show more plan items" }));

  expect(
    await screen.findByText(/plan changed while this page was open/i),
  ).toBeInTheDocument();
  expect(screen.queryByText("Verify behavior")).not.toBeInTheDocument();
});

test("surfaces an incomplete terminal pagination response as inconsistent", async () => {
  loadPage.mockResolvedValue({
    ok: true,
    page: page({
      basis: { ...page().basis, graph_item_count: 3 },
      cursor: { graph_revision: 2, item_offset: 1, dependency_offset: 1 },
      next_cursor: null,
      items: { offset: 1, limit: 1, total: 3, entries: [item("verify", "Verify")] },
      dependencies: { offset: 1, limit: 1, total: 1, entries: [] },
    }),
  });
  render(
    <WorkTaskGraph
      initial={page({
        basis: { ...page().basis, graph_item_count: 3 },
        items: {
          offset: 0,
          limit: 1,
          total: 3,
          entries: [item("root", "Prepare implementation")],
        },
      })}
    />,
  );

  fireEvent.click(screen.getByRole("button", { name: "Show more plan items" }));

  await waitFor(() =>
    expect(screen.getByRole("alert")).toHaveTextContent(/inconsistent/i),
  );
});

test("keeps the selected attention filter visible when live delivery resolves its final item", async () => {
  const terminal = item("root", "Implement change", {
    status: "completed",
    terminal: true,
    run: {
      run_id: "run-1",
      attempt_id: "run-1",
      graph_revision: 2,
      run_generation: 1,
      last_event_idx: 4,
      updated_at: "2026-08-03T00:00:04Z",
    },
  });
  const planned = item("verify", "Verify behavior");
  const initial = page({
    next_cursor: null,
    items: { offset: 0, limit: 8, total: 2, entries: [terminal, planned] },
  });
  const delivered = {
    ...terminal,
    delivery: {
      status: "delivered" as const,
      summary: "Done",
      blocker_kind: null,
      unavailable_capabilities: [],
    },
  };
  const result = Promise.withResolvers();
  refreshHead.mockReturnValueOnce(result.promise);
  render(<WorkTaskGraph initial={initial} live />);
  await waitFor(() => expect(refreshHead).toHaveBeenCalledOnce());

  fireEvent.click(screen.getByRole("button", { name: "Needs attention 1" }));
  expect(screen.getByText("Implement change")).toBeInTheDocument();
  expect(screen.queryByText("Verify behavior")).not.toBeInTheDocument();

  await act(async () => {
    result.resolve({
      ok: true,
      page: page({
        ...initial,
        items: { ...initial.items, entries: [delivered, planned] },
      }),
    });
  });

  expect(screen.getByRole("button", { name: "Needs attention 0" })).toHaveAttribute("aria-pressed", "true");
  expect(screen.getByText("No plan items currently need attention.")).toBeInTheDocument();
  expect(screen.queryByText("Verify behavior")).not.toBeInTheDocument();

  fireEvent.click(screen.getByRole("button", { name: "Current 1" }));
  expect(screen.getByText("Verify behavior")).toBeInTheDocument();
  expect(screen.queryByRole("button", { name: "Needs attention 0" })).not.toBeInTheDocument();
});
