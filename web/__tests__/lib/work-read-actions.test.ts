vi.mock("@/lib/runtime-client", async (importOriginal) => {
  const original = await importOriginal<typeof import("@/lib/runtime-client")>();
  return { ...original, requireRuntimeClient: vi.fn() };
});

import {
  loadWorkTaskGraphPageAction,
  refreshWorkTaskGraphAction,
} from "@/app/(workspace)/works/[workId]/actions";
import { requireRuntimeClient } from "@/lib/runtime-client";

const requireClient = vi.mocked(requireRuntimeClient);

beforeEach(() => vi.clearAllMocks());

test("loads one exact revision-pinned Task Graph continuation", async () => {
  const cursor = { graph_revision: 4, item_offset: 8, dependency_offset: 12 };
  const page = { schema_version: 1, cursor };
  const getWorkTaskGraph = vi.fn().mockResolvedValue(page);
  requireClient.mockResolvedValue({ sdk: { getWorkTaskGraph } } as never);

  await expect(
    loadWorkTaskGraphPageAction({
      workId: "work-1",
      branchId: "branch-1",
      cursor,
    }),
  ).resolves.toEqual({ ok: true, page });
  const signal = requireClient.mock.calls[0][0]?.signal;
  expect(signal).toBeInstanceOf(AbortSignal);
  expect(getWorkTaskGraph).toHaveBeenCalledWith("work-1", "branch-1", {
    cursor,
    itemLimit: 8,
    dependencyLimit: 128,
    signal,
  });
});

test("refreshes only the bounded current Task Graph head", async () => {
  const page = { schema_version: 1, cursor: { graph_revision: 5 } };
  const getWorkTaskGraph = vi.fn().mockResolvedValue(page);
  requireClient.mockResolvedValue({ sdk: { getWorkTaskGraph } } as never);

  await expect(
    refreshWorkTaskGraphAction({ workId: "work-1", branchId: "branch-1" }),
  ).resolves.toEqual({ ok: true, page });
  expect(getWorkTaskGraph).toHaveBeenCalledWith("work-1", "branch-1", {
    itemLimit: 8,
    dependencyLimit: 128,
    signal: expect.any(AbortSignal),
  });
});

test("reports an expired Work observation as a retryable read failure", async () => {
  const timeout = vi.spyOn(AbortSignal, "timeout").mockReturnValue(
    AbortSignal.abort(new DOMException("Deadline exceeded", "TimeoutError")),
  );
  const getWorkTaskGraph = vi.fn(async (_, __, { signal }: { signal: AbortSignal }) => {
    signal.throwIfAborted();
  });
  requireClient.mockResolvedValue({ sdk: { getWorkTaskGraph } } as never);
  try {
    await expect(
      refreshWorkTaskGraphAction({ workId: "work-1", branchId: "branch-1" }),
    ).resolves.toEqual({
      ok: false, status: 504, code: "work_observation_timeout", retryable: true,
    });
    expect(getWorkTaskGraph).toHaveBeenCalledTimes(1);
  } finally {
    timeout.mockRestore();
  }
});

test("rejects an ambiguous live Task Graph identity before I/O", async () => {
  await expect(
    refreshWorkTaskGraphAction({ workId: "work-1", branchId: "../branch" }),
  ).resolves.toMatchObject({ ok: false, status: 400 });
  expect(requireClient).not.toHaveBeenCalled();
});

test("rejects malformed Task Graph cursors before acquiring a runtime", async () => {
  await expect(
    loadWorkTaskGraphPageAction({
      workId: "work-1",
      branchId: "../branch",
      cursor: { graph_revision: 4, item_offset: 8, dependency_offset: 12 },
    }),
  ).resolves.toMatchObject({
    ok: false,
    status: 400,
    code: "invalid_work_task_graph_query",
  });
  await expect(
    loadWorkTaskGraphPageAction({
      workId: "work-1",
      branchId: "branch-1",
      cursor: { graph_revision: 0, item_offset: 8, dependency_offset: 12 },
    }),
  ).resolves.toMatchObject({ ok: false, status: 400 });
  expect(requireClient).not.toHaveBeenCalled();
});
