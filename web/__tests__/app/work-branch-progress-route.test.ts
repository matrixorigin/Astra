// @vitest-environment node

import { GET } from "@/app/api/works/[workId]/branches/[branchId]/operations/[kind]/[operationId]/route";
import { selectedSession } from "@/lib/auth/browser-session";
import { WORK_OBSERVATION_TIMEOUT_MS } from "@/lib/work-observation";

vi.mock("@/lib/auth/browser-session", async (importOriginal) => {
  const original = await importOriginal<typeof import("@/lib/auth/browser-session")>();
  return { ...original, selectedSession: vi.fn() };
});

const params = { workId: "work-1", branchId: "branch-1", operationId: "operation-1" };
const apiUrl = "https://astra.example";

beforeEach(() => {
  vi.mocked(selectedSession).mockResolvedValue({ mode: "live", auth: "static", apiUrl, accessToken: "fixture" });
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  vi.clearAllMocks();
});

test.each(["deadline", "disconnect"])("cancels browser authentication on %s before polling", async (reason) => {
  vi.mocked(selectedSession).mockResolvedValue({ mode: "browser", apiUrl, sessionId: "fixture", handle: "test" });
  const browser = new AbortController();
  const deadline = new AbortController();
  vi.spyOn(AbortSignal, "timeout").mockImplementation(ms =>
    ms === WORK_OBSERVATION_TIMEOUT_MS ? deadline.signal : new AbortController().signal);
  const upstream = vi.fn(async (url: URL, init: RequestInit) => {
    expect(url.pathname).toBe("/auth/refresh");
    if (reason === "disconnect") browser.abort();
    else deadline.abort(new DOMException("Deadline exceeded", "TimeoutError"));
    init.signal?.throwIfAborted();
    throw new Error("Authentication outlived the observation");
  });
  vi.stubGlobal("fetch", upstream);
  const reply = GET(new Request("http://web.test", { signal: browser.signal }), {
    params: Promise.resolve({ ...params, kind: "fork" }),
  });
  if (reason === "disconnect") await expect(reply).rejects.toMatchObject({ name: "AbortError" });
  else expect((await reply).status).toBe(504);
  expect(upstream).toHaveBeenCalledOnce();
  expect(upstream.mock.calls[0][1].signal?.aborted).toBe(true);
});

test.each(["fork", "deletion"])("bounds %s progress at the SDK transport", async (kind) => {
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
  const path = kind === "fork" ? "forks" : "deletion-operations";
  expect(fetch).toHaveBeenCalledExactlyOnceWith(
    "https://astra.example/v1/works/work-1/branches/branch-1/" + path + "/operation-1",
    expect.objectContaining({ cache: "no-store" }),
  );
});

test("returns the verified deletion receipt without exposing a cacheable result", async () => {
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
  expect(selectedSession).not.toHaveBeenCalled();
});
