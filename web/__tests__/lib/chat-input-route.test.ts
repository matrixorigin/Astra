// @vitest-environment node

import { AstraClient } from "@astra/sdk";
import { POST } from "@/app/api/chats/[chatId]/input/route";
import { requireRuntimeUser } from "@/lib/api/auth-guard";
import { getChat } from "@/lib/api/web-store";

vi.mock("@/lib/api/auth-guard", () => ({ requireRuntimeUser: vi.fn() }));

const edge = { kind: "edge_workspace", edgeAgentId: "edge", cwd: "/home/test/app", authority: "read_only" };
const boundEdge = {
  workspace: { kind: "edge_workspace", cwd: edge.cwd, display_name: "Laptop", authority: "read_only" },
  executor: { kind: "edge_agent", executor_id: edge.edgeAgentId },
};
const web = { workspace: { kind: "none", authority: "none" }, executor: { kind: "server_local" } };

afterEach(() => vi.restoreAllMocks());

// A cold worker has only the Session preference and the durable Run status.
// Exercise the SDK wire mapping and the real handoff to submitRunInput.
async function queue(binding: object, body: object, preference?: object) {
  globalThis.__astraWebStores = undefined;
  const sdk = new AstraClient({ baseUrl: "http://localhost" });
  const session = {
    session_id: "session", created_at: "2026-06-07T00:00:00Z", status: "active",
    metadata: { source: "web_v1", web_chat_id: "chat", workspace_selection: preference },
  };
  const directory = vi.fn().mockResolvedValue({ sessions: [session] });
  const listRuns = vi.fn().mockResolvedValue({ runs: [{ runId: "run", sessionId: "session", status: "running", depth: 0, parentRunId: null }] });
  const submit = vi.fn().mockResolvedValue({ accepted: true });
  Object.assign(sdk, {
    listRuntimeSessions: directory, listRuns, submitRunInput: submit,
    getSessionConversation: vi.fn().mockResolvedValue({
      session, selected_root: { run_id: "run", status: "running" }, items: [], history_loaded: true,
    }),
  });
  vi.mocked(requireRuntimeUser).mockResolvedValue({
    user: { user_id: "owner" }, client: { sdk }, response: null,
  } as never);
  vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(Response.json({
    run_id: "run", session_id: "session", status: "running", events_count: 3, ...binding,
  }));
  const response = await POST(new Request("http://web.test/api/chats/chat/input", {
    method: "POST", body: JSON.stringify({ content: "continue", sessionId: "session", runId: "run", ...body }),
  }), { params: Promise.resolve({ chatId: "chat" }) });
  return { response, submit, directory, listRuns };
}

it("checks the live Edge binding despite an unsaved picker and only loads the selected chat", async () => {
  const content = "review /home/test/app/README.md";
  const { response, submit, directory, listRuns } = await queue(boundEdge, { content });
  expect(response.status).toBe(200);
  expect(submit).toHaveBeenCalledExactlyOnceWith("run", expect.objectContaining({
    input: { content, active_skills: [], active_tools: [] },
  }));
  expect(directory).toHaveBeenCalledExactlyOnceWith(
    { source: "web_v1", webChatId: "chat", limit: 2 }, { signal: expect.any(AbortSignal) },
  );
  expect(listRuns).not.toHaveBeenCalled();
  expect(getChat("owner", "chat")?.activeRun).toMatchObject({ status: "input-queued", nextEventIndex: 3 });
});

it.each([
  [web, { content: "review /home/test/app/README.md" }, "workspace_required"],
  [{}, { content: "review ~/app" }, "workspace_required"],
  [{ workspace: boundEdge.workspace }, { content: "review ~/app" }, "workspace_required"],
  [{ workspace: { kind: "server_sandbox", authority: "read_write" } }, { content: "read /etc/passwd" }, "workspace_path_mismatch"],
  [boundEdge, { content: "read /home/test/other" }, "workspace_path_mismatch"],
  [boundEdge, { workspace: null }, "workspace_active_run_immutable"],
  [boundEdge, { workspace: { ...edge, authority: "read_write" } }, "workspace_active_run_immutable"],
  [boundEdge, { workspace: { ...edge, edgeAgentId: "other" } }, "workspace_active_run_immutable"],
  [web, { workspace: { kind: "unknown_environment" } }, "invalid_workspace_selection"],
] as const)("rejects %j with %j before submitting to the run", async (binding, body, code) => {
  const { response, submit } = await queue(binding, body, edge);
  expect(response.status).toBe(code === "invalid_workspace_selection" ? 400 : 409);
  await expect(response.json()).resolves.toMatchObject({ code });
  expect(submit).not.toHaveBeenCalled();
});

it.each([{}, web, { workspace: { kind: "server_sandbox", authority: "read_write" } }])(
  "accepts ordinary guidance with %j", async binding => {
    const { response, submit } = await queue(binding, {});
    expect(response.status).toBe(200);
    expect(submit).toHaveBeenCalledOnce();
  },
);

it.each([{ runId: "previous" }, { sessionId: "different" }])("rejects a stale follow-up for %j", async target => {
  const { response, submit } = await queue(boundEdge, target);
  expect(response.status).toBe(409);
  expect(submit).not.toHaveBeenCalled();
});

it.each([{ runId: undefined }, { sessionId: " " }])("requires a complete run target before lookup (%j)", async target => {
  const { response, submit, directory } = await queue(boundEdge, target);
  expect(response.status).toBe(400);
  expect(directory).not.toHaveBeenCalled();
  expect(submit).not.toHaveBeenCalled();
});

it.each([20_000, 20_001])("applies the input limit to %i Unicode characters", async size => {
  const { response, directory, submit } = await queue(web, { content: "😀".repeat(size) });
  const accepted = size === 20_000;
  expect(response.status).toBe(accepted ? 200 : 413);
  expect(directory).toHaveBeenCalledTimes(accepted ? 1 : 0);
  expect(submit).toHaveBeenCalledTimes(accepted ? 1 : 0);
});
