import type { WorkCatalogPageV1 } from "@astra/sdk";
import { act, render, screen, within } from "@testing-library/react";
import { WorkNowPage } from "@/components/app/work-now-page";

vi.mock("@/app/(workspace)/now/actions", () => ({
  refreshNowWorkAction: vi.fn(),
}));

import { refreshNowWorkAction } from "@/app/(workspace)/now/actions";

const refreshNow = vi.mocked(refreshNowWorkAction);

const page: WorkCatalogPageV1 = {
  schema_version: 1,
  entries: [
    {
      work_id: "work-review",
      goal: "Review the proposed completion contract",
      work_revision: 2,
      delivery_branch_id: "branch-review",
      delivery_branch_revision: 2,
      graph_revision: 2,
      graph_item_count: 3,
      event_head: 4,
      delivery_branch_activity: "waiting",
      created_at: "2026-08-01T02:00:00Z",
      last_activity_at: "2026-08-01T02:01:00Z",
    },
    {
      work_id: "work-updated",
      goal: "Continue the durable implementation",
      work_revision: 1,
      delivery_branch_id: "branch-updated",
      delivery_branch_revision: 1,
      graph_revision: 1,
      graph_item_count: 1,
      event_head: 2,
      delivery_branch_activity: "working",
      created_at: "2026-08-01T01:00:00Z",
      last_activity_at: "2026-08-01T01:01:00Z",
    },
    {
      work_id: "work-current",
      goal: "Keep the current result available",
      work_revision: 1,
      delivery_branch_id: "branch-current",
      delivery_branch_revision: 1,
      graph_revision: 1,
      graph_item_count: 2,
      event_head: 3,
      delivery_branch_activity: "idle",
      created_at: "2026-08-01T00:00:00Z",
      last_activity_at: "2026-08-01T00:01:00Z",
    },
  ],
  next_cursor: {
    created_at: "2026-08-01T00:00:00Z",
    work_id: "work-current",
  },
};

beforeEach(() => {
  vi.clearAllMocks();
  refreshNow.mockResolvedValue({ ok: true, page });
});

test("lists recent Work and activity without exposing runtime identity", () => {
  render(<WorkNowPage page={page} isLatest />);

  const recent = screen.getByRole("region", { name: "Recent work" });
  expect(within(recent).getByText("Review the proposed completion contract")).toBeVisible();
  expect(recent).toHaveTextContent("Working");
  expect(recent).toHaveTextContent("Waiting");
  expect(recent).toHaveTextContent("Idle");
  expect(screen.queryByText(/session-/i)).not.toBeInTheDocument();
  expect(screen.getByRole("link", { name: /older work/i })).toHaveAttribute(
    "href",
    "/now?before_created_at=2026-08-01T00%3A00%3A00Z&before_work_id=work-current",
  );
});

test("renders a useful bounded empty state on the latest page", () => {
  render(
    <WorkNowPage
      page={{ schema_version: 1, entries: [], next_cursor: null }}
      isLatest
    />,
  );

  expect(screen.getByText("No Work yet")).toBeVisible();
  expect(screen.getByRole("link", { name: "Start a new Work" })).toHaveAttribute(
    "href",
    "/works",
  );
  expect(screen.queryByRole("link", { name: /older work/i })).not.toBeInTheDocument();
});

test("latest Now discovers a Work created on another surface", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  try {
    refreshNow.mockResolvedValue({
      ok: true,
      page: {
        ...page,
        entries: page.entries.map((entry) =>
          entry.work_id === "work-updated"
            ? { ...entry, goal: "Work started from TUI" }
            : entry,
        ),
      },
    });
    render(<WorkNowPage page={page} isLatest />);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });

    expect(refreshNow).toHaveBeenCalledTimes(1);
    expect(screen.getByText("Work started from TUI")).toBeVisible();
    expect(screen.getByRole("status")).toHaveTextContent("Auto-refreshing");
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("resumes the latest refresh after an obsolete request settles", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  let finishLatest!: (result: { ok: true; page: WorkCatalogPageV1 }) => void;
  const latestUpdate: WorkCatalogPageV1 = {
    ...page,
    entries: page.entries.map((entry) =>
      entry.work_id === "work-updated"
        ? { ...entry, goal: "Stale latest response" }
        : entry,
    ),
  };
  const historicalPage: WorkCatalogPageV1 = {
    ...page,
    entries: page.entries.map((entry) =>
      entry.work_id === "work-updated"
        ? { ...entry, goal: "Selected historical page" }
        : entry,
    ),
    next_cursor: null,
  };
  refreshNow.mockImplementationOnce(
    () =>
      new Promise((resolve) => {
        finishLatest = resolve;
      }),
  );
  const refreshedPage = {
    ...page,
    entries: [{ ...page.entries[0]!, goal: "Fresh latest response" }],
  };
  refreshNow.mockResolvedValue({ ok: true, page: refreshedPage });
  try {
    const rendered = render(<WorkNowPage page={page} isLatest />);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(refreshNow).toHaveBeenCalledTimes(1);

    rendered.rerender(<WorkNowPage page={historicalPage} isLatest={false} />);
    expect(screen.getByText("Selected historical page")).toBeVisible();
    rendered.rerender(<WorkNowPage page={page} isLatest />);
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000); });
    expect(refreshNow).toHaveBeenCalledTimes(1);

    await act(async () => {
      finishLatest({ ok: true, page: latestUpdate });
      await Promise.resolve();
    });

    expect(refreshNow).toHaveBeenCalledTimes(2);
    expect(screen.getByText("Fresh latest response")).toBeVisible();
    expect(screen.queryByText("Stale latest response")).not.toBeInTheDocument();
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("keeps historical Now pages quiet", async () => {
  vi.useFakeTimers();
  try {
    render(<WorkNowPage page={page} isLatest={false} />);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });
    expect(refreshNow).not.toHaveBeenCalled();
  } finally {
    vi.useRealTimers();
  }
});

test("switches to quiet catalog reads after the last active Work settles", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  refreshNow.mockResolvedValue({
    ok: true,
    page: { ...page, entries: [page.entries[2]!] },
  });
  try {
    render(<WorkNowPage page={page} isLatest />);
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000); });
    expect(refreshNow).toHaveBeenCalledTimes(1);
    await act(async () => { await vi.advanceTimersByTimeAsync(29_999); });
    expect(refreshNow).toHaveBeenCalledTimes(1);
    await act(async () => { await vi.advanceTimersByTimeAsync(1); });
    expect(refreshNow).toHaveBeenCalledTimes(2);
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("pauses catalog refresh in a hidden tab and catches up when visible", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  Object.defineProperty(document, "visibilityState", {
    configurable: true,
    value: "hidden",
  });
  try {
    render(<WorkNowPage page={page} isLatest />);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(20_000);
    });
    expect(refreshNow).not.toHaveBeenCalled();

    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "visible",
    });
    await act(async () => {
      document.dispatchEvent(new Event("visibilitychange"));
    });
    expect(refreshNow).toHaveBeenCalledTimes(1);
  } finally {
    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "visible",
    });
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});

test("does not overlap catalog reads when the server response is slow", async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, "random").mockReturnValue(0.5);
  const finishers: Array<() => void> = [];
  refreshNow.mockImplementation(
    () =>
      new Promise((resolve) => {
        finishers.push(() => resolve({ ok: true, page }));
      }),
  );
  try {
    render(<WorkNowPage page={page} isLatest />);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(refreshNow).toHaveBeenCalledTimes(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000);
    });
    expect(refreshNow).toHaveBeenCalledTimes(1);

    await act(async () => {
      finishers.shift()?.();
      await Promise.resolve();
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(refreshNow).toHaveBeenCalledTimes(2);
    await act(async () => {
      finishers.shift()?.();
      await Promise.resolve();
    });
  } finally {
    vi.useRealTimers();
    vi.restoreAllMocks();
  }
});
