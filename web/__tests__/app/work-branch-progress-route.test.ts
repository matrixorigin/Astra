// @vitest-environment node

import { AstraClient } from "@astra/sdk";
import { GET } from "@/app/api/works/[workId]/branches/[branchId]/operations/[kind]/[operationId]/route";
import { requireRuntimeClient } from "@/lib/runtime-client";
import { WORK_OBSERVATION_TIMEOUT_MS } from "@/lib/work-action-error";

vi.mock("@/lib/runtime-client", async (importOriginal) => {
  const original = await importOriginal<typeof import("@/lib/runtime-client")>();
  return { ...original, requireRuntimeClient: vi.fn() };
});

const params = { workId: "work-1", branchId: "branch-1", operationId: "operation-1" };

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  vi.clearAllMocks();
});

test.each(["fork", "deletion"])("bounds %s progress at the SDK transport", async (kind) => {
  const sdk = new AstraClient({ baseUrl: "https://astra.example" });
  vi.mocked(requireRuntimeClient).mockResolvedValue({ sdk } as never);
  const deadline = new AbortController();
  const timeout = vi.spyOn(AbortSignal, "timeout").mockReturnValue(deadline.signal);
  const fetch = vi.fn(async (_url: string, init: RequestInit) => {
    deadline.abort(new DOMException("Deadline exceeded", "TimeoutError"));
    init.signal?.throwIfAborted();
    throw new Error("The SDK ignored the deadline");
  });
  vi.stubGlobal("fetch", fetch);
  const response = await GET(new Request("http://web.test"), { params: Promise.resolve({ ...params, kind }) });
  expect(response.status).toBe(504);
  expect(await response.json()).toEqual({
    ok: false, status: 504, code: "work_observation_timeout", retryable: true,
  });
  expect(timeout).toHaveBeenCalledWith(WORK_OBSERVATION_TIMEOUT_MS);
  expect(requireRuntimeClient).toHaveBeenCalledWith(expect.objectContaining({ auth: "required" }));
  const path = kind === "fork" ? "forks" : "deletion-operations";
  expect(fetch).toHaveBeenCalledExactlyOnceWith(
    "https://astra.example/v1/works/work-1/branches/branch-1/" + path + "/operation-1",
    expect.objectContaining({ cache: "no-store" }),
  );
});

test("returns the verified deletion receipt without exposing a cacheable result", async () => {
  const sdk = new AstraClient({ baseUrl: "https://astra.example" });
  vi.mocked(requireRuntimeClient).mockResolvedValue({ sdk } as never);
  const operation = {
    schema_version: 1, operation_id: params.operationId, work_id: params.workId, branch_id: params.branchId,
    state: "succeeded", phase: "complete", outcome: "deleted", work_revision: 5, branch_revision: 3,
    created_at: "2026-08-02T00:01:00Z", completed_at: "2026-08-02T00:01:01Z",
  };
  vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(Response.json(operation)));
  const response = await GET(new Request("http://web.test"), {
    params: Promise.resolve({ ...params, kind: "deletion" }),
  });
  expect(response.status).toBe(200);
  expect(response.headers.get("cache-control")).toBe("no-store");
  expect(await response.json()).toEqual({ ok: true, operation });
});

test("rejects ambiguous branch progress identities before acquiring a client", async () => {
  const request = new Request("http://web.test");
  for (const input of [{ ...params, kind: "other" }, { ...params, kind: "fork", operationId: ".." }]) {
    const response = await GET(request, { params: Promise.resolve(input) });
    expect(response.status).toBe(400);
  }
  expect(requireRuntimeClient).not.toHaveBeenCalled();
});
