vi.mock("next/headers", () => ({
  headers: vi.fn().mockResolvedValue(new Headers()),
  cookies: vi.fn().mockResolvedValue({ get: vi.fn().mockReturnValue(undefined) }),
}));

vi.mock("@/lib/runtime-client", async (importOriginal) => {
  const original = await importOriginal<typeof import("@/lib/runtime-client")>();
  return { ...original, requireRuntimeClient: vi.fn() };
});
vi.mock("@/lib/work-overview", async (importOriginal) => {
  const original = await importOriginal<typeof import("@/lib/work-overview")>();
  return { ...original, getWorkBranchPresentation: vi.fn() };
});

import WorkPage from "@/app/(workspace)/works/[workId]/page";
import { AstraApiError } from "@astra/sdk";
import { requireRuntimeClient } from "@/lib/runtime-client";
import { getWorkBranchPresentation } from "@/lib/work-overview";

const requireClient = vi.mocked(requireRuntimeClient);
const loadPresentation = vi.mocked(getWorkBranchPresentation);

beforeEach(() => vi.clearAllMocks());

test("reads the Work detail without opening or renewing an attachment", async () => {
  const snapshot = {
    report: {
      overview: { work_id: "work-1", delivery_branch: { branch_id: "branch-1" } },
    },
  } as never;
  const attachment = { schema_version: 1, attachment_id: "attachment-1" } as never;
  const activity = {
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-1",
    branch_revision: 1,
    activity: "idle",
    observed_at: "2026-08-01T00:00:00Z",
    event_head: 3,
  } as never;
  const execution = {
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-1",
    initialized: true,
    generation: 1,
    state: "ready",
    placement: "server",
  } as never;
  const transcript = { schema_version: 1, items: [] } as never;
  const archivedBranches = { schema_version: 1, branches: [] } as never;
  const selectedBranch = { branch_id: "branch-1", is_delivery: true } as never;
  const catalog = { branches: [selectedBranch] } as never;
  const attachWorkBranch = vi.fn().mockResolvedValue(attachment);
  const getWorkBranchTranscript = vi.fn().mockResolvedValue(transcript);
  const getWorkBranchActivity = vi.fn().mockResolvedValue(activity);
  const getWorkBranchExecution = vi.fn().mockResolvedValue(execution);
  const listArchivedWorkBranches = vi.fn().mockResolvedValue(archivedBranches);
  const getWorkBranchInteractions = vi.fn().mockResolvedValue({
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-1",
    interactions: [],
    next_cursor: null,
  });
  const sdk = {
    attachWorkBranch,
    getWorkBranchActivity,
    getWorkBranchExecution,
    getWorkBranchTranscript,
    listArchivedWorkBranches,
    getWorkBranchInteractions,
  } as never;
  requireClient.mockResolvedValue({ sdk } as never);
  loadPresentation.mockResolvedValue({
    snapshot,
    catalog,
    selectedBranch,
  });

  const element = await WorkPage({ params: Promise.resolve({ workId: "work-1" }) });

  expect(loadPresentation).toHaveBeenCalledWith(sdk, "work-1", undefined);
  expect(attachWorkBranch).not.toHaveBeenCalled();
  expect(getWorkBranchTranscript).toHaveBeenCalledWith("work-1", "branch-1", {
    limit: 50,
  });
  expect(getWorkBranchActivity).toHaveBeenCalledWith("work-1", "branch-1");
  expect(getWorkBranchExecution).toHaveBeenCalledWith("work-1", "branch-1");
  expect(listArchivedWorkBranches).toHaveBeenCalledWith("work-1", { limit: 20 });
  expect(getWorkBranchInteractions).toHaveBeenCalledWith("work-1", "branch-1");
  expect(element.props).toMatchObject({
    initial: snapshot,
    initialActivity: activity,
    initialExecution: execution,
    transcript,
    archivedBranches,
    branchCatalog: catalog,
    selectedBranch,
  });
});

test("opens the selected alternative branch through supported Work APIs", async () => {
  const snapshot = { report: { overview: { work_id: "work-1" } } } as never;
  const selectedBranch = { branch_id: "branch-alt", is_delivery: false } as never;
  const deliveryBranch = { branch_id: "branch-main", is_delivery: true } as never;
  const catalog = { branches: [deliveryBranch, selectedBranch] } as never;
  const sdk = {
    attachWorkBranch: vi.fn().mockResolvedValue(null),
    getWorkBranchActivity: vi.fn().mockResolvedValue({}),
    getWorkBranchExecution: vi.fn().mockResolvedValue({}),
    getWorkBranchTranscript: vi.fn().mockResolvedValue({}),
    listArchivedWorkBranches: vi.fn().mockResolvedValue({}),
    getWorkBranchInteractions: vi.fn().mockResolvedValue({}),
  };
  requireClient.mockResolvedValue({ sdk } as never);
  loadPresentation.mockResolvedValue({ snapshot, catalog, selectedBranch });
  const element = await WorkPage({
    params: Promise.resolve({ workId: "work-1" }),
    searchParams: Promise.resolve({ branch: "branch-alt" }),
  });
  expect(element.props.selectedBranch).toBe(selectedBranch);
});
