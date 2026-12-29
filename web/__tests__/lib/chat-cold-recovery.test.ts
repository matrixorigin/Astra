// @vitest-environment node
vi.mock("@/lib/api/auth-guard", () => ({ requireRuntimeUser: vi.fn() }));
vi.mock("@/lib/auth/current-user", () => ({ currentUserContext: vi.fn() }));
vi.mock("@/components/app/chat-view", () => ({ ChatView: () => null }));
vi.mock("@/lib/runtime-client/server", () => ({
  WebRuntimeClient: class { constructor(public config: unknown) {} },
  getRuntimeClient: vi.fn(), requireRuntimeClient: vi.fn(),
}));

import { requireRuntimeUser } from "@/lib/api/auth-guard";
import { currentUserContext } from "@/lib/auth/current-user";
import { WebRuntimeClient, getRuntimeClient, requireRuntimeClient } from "@/lib/runtime-client/server";
import { beginStreamingMessage, createProject, ensureChatBackendSession, updateChatModel, updateChatWorkspaceSelection, archiveChat, moveChat, deleteChat, getSidebar, getProjectHydrated, getChat, getChatHydrated, getStore, listChats, queueDeferredRunInput, stopActiveRun, updateStreamingAssistantMessage } from "@/lib/api/web-store";
import { GET as GETDetail, PATCH as PATCHDetail } from "@/app/api/chats/[chatId]/route";
import ProjectChatPage from "@/app/(workspace)/projects/[projectId]/chats/[chatId]/page";
import { DELETE as DELETEArchived, GET as GETList } from "@/app/api/chats/route";
import { POST as POSTResume } from "@/app/api/chats/[chatId]/resume/route";
import { POST as POSTInput } from "@/app/api/chats/[chatId]/input/route";
import { POST as POSTMessage } from "@/app/api/chats/[chatId]/messages/route";
import { GET, POST as POSTStream } from "@/app/api/chats/[chatId]/stream/route";
import { AstraApiError, AstraClient, type RuntimeConversationResponse } from "@astra/sdk";
import { createServer } from "node:http";

function readChatDetail(signal?: AbortSignal) {
  return GETDetail(new Request("http://web.test/api/chats/session", { signal }) as never,
    { params: Promise.resolve({ chatId: "session" }) });
}

const session = { session_id: "session", created_at: "2026-10-25T03:00:00Z", status: "active", metadata: { source: "web_v1" } };
function conversation(runId = "run", status = "running", content = "original request"): RuntimeConversationResponse {
  const snapshot: RuntimeConversationResponse = { kind: "conversation", session,
    selected_root: { run_id: runId, status, waiting_for: null, created_at: "2026-10-25T03:00:00.123456Z" },
    items: [{ kind: "opening", id: `input:${runId}`, run_id: runId, source_event_id: `source:${runId}`,
      created_at: "2026-10-25T03:00:00.123456Z", content }],
    history_loaded: true, raw_page: { next_before_seq: null, has_more: false }, truncated: false };
  if (status === "failed") snapshot.items.push({kind: "failure", id: `failure:${runId}`, run_id:runId,
    created_at:"2026-10-25T03:00:00.123456Z", failure:{message:"Astra run failed.", error_code:null}});
  return snapshot;
}
function setup() {
  globalThis.__astraWebStores = undefined;
  const sdk = {
    getTokens: vi.fn(() => ({ accessToken: "synthetic-test", refreshToken: null })),
    listRuntimeSessions: vi.fn().mockResolvedValue({ sessions: [session] }),
    listRuns: vi.fn().mockResolvedValue({ runs: [{ runId: "run", sessionId: "session", parentRunId: null, depth: 0, status: "running" }] }),
    getSessionConversation: vi.fn().mockResolvedValue(conversation()),
    getRunStatus: vi.fn().mockResolvedValue({ runId: "run", sessionId: "session", status: "running", eventsCount: 4 }),
    createRun: vi.fn().mockResolvedValue({ runId: "run", sessionId: "session", status: "running" }),
    createRuntimeSession: vi.fn().mockResolvedValue(session),
    deleteSession: vi.fn().mockResolvedValue(undefined),
    cancelRun: vi.fn(() => new Promise(() => {})),
    submitRunInput: vi.fn().mockResolvedValue({ accepted: true }),
    listSessionArtifacts: vi.fn().mockResolvedValue({ artifacts: [] }),
  };
  const fetchResponse = vi.fn().mockImplementation(async () => new Response([
    { type: "run_started", run_id: "run", index: 0 },
    { type: "text_delta", content: "recovered answer", index: 1 },
    { owner_generation: 4, type: "run_finished", run_id: "run", status: "completed", index: 2 },
      { type: "turn_complete", continuation_owner: "server" },
  ].map(event => `data: ${JSON.stringify(event)}\n\n`).join(""), {
    headers: { "x-astra-agent-interaction-api-major": "3" },
  }));
  const runtime = Object.assign(new WebRuntimeClient({ accessToken: "synthetic-test" } as never), { sdk, fetchResponse });
  vi.mocked(currentUserContext).mockResolvedValue({ user: { user_id: "owner", display_name: null }, client: runtime } as never);
  vi.mocked(requireRuntimeUser).mockResolvedValue({ user: { user_id: "owner", display_name: null }, client: runtime, response: null } as never);
  vi.mocked(getRuntimeClient).mockResolvedValue(runtime as never);
  vi.mocked(requireRuntimeClient).mockResolvedValue(runtime as never);
  return runtime;
}

it.each(["resume", "input"])("reports a failed %s lookup without submitting a mutation", async action => {
  const runtime = setup();
  const resumeRun = vi.fn();
  Object.assign(runtime.sdk, { resumeRun });
  runtime.sdk.getSessionConversation.mockRejectedValue(new Error("unavailable"));
  const post = action === "resume" ? POSTResume : POSTInput;
  const response = await post(new Request(`http://web.test/api/chats/session/${action}`, {
    method: "POST", body: JSON.stringify({ sessionId: "session", runId: "run", content: "continue" }),
  }), { params: Promise.resolve({ chatId: "session" }) });
  expect(response.status).toBe(502);
  await expect(response.json()).resolves.toMatchObject({ code: "chat_read_unavailable", phase: "conversation" });
  expect(resumeRun).not.toHaveBeenCalled();
  expect(runtime.sdk.submitRunInput).not.toHaveBeenCalled();
});

it("does not dispatch input when a run status read completes after cancellation", async () => {
  const runtime = setup();
  const abort = new AbortController();
  runtime.sdk.getRunStatus.mockImplementationOnce(async () => {
    abort.abort();
    return { sessionId: "session", runId: "run", status: "running", eventsCount: 1 };
  });
  const response = await POSTInput(new Request("http://web.test/api/chats/session/input", {
    method: "POST", signal: abort.signal, body: JSON.stringify({ sessionId: "session", runId: "run", content: "continue" }),
  }), { params: Promise.resolve({ chatId: "session" }) });
  expect(runtime.sdk.submitRunInput).not.toHaveBeenCalled();
  expect(response.ok).toBe(false);
  expect(getChat("owner", "session")?.activeRun?.runId).toBe("run");
});

it.each(["run", "successor"])("resumes only the selected paused root on a cold worker (%s)", async runId => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation(runId, "paused"));
  const resumeRun = vi.fn().mockResolvedValue({ status: "running" });
  Object.assign(runtime.sdk, { resumeRun });
  const response = await POSTResume(new Request("http://web.test/api/chats/session/resume", {
    method: "POST", body: JSON.stringify({ sessionId: "session", runId: "run" }),
  }), { params: Promise.resolve({ chatId: "session" }) });
  if (runId === "run") {
    expect(response.status).toBe(200);
    await expect(response.json()).resolves.toMatchObject({ activeRun: { runId, status: "running" } });
    expect(resumeRun).toHaveBeenCalledExactlyOnceWith(runId);
  } else {
    expect(response.status).toBe(409);
    expect(resumeRun).not.toHaveBeenCalled();
  }
  expect(runtime.sdk.listRuns).not.toHaveBeenCalled();
  expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledOnce();
});

it.each([false, true])("reports terminal deferred input as a conflict without clearing a successor (replacement=%s)", async replacement => {
  const runtime = setup();
  const sdk = new AstraClient({ baseUrl: "http://localhost" });
  runtime.sdk.submitRunInput.mockImplementation(sdk.submitRunInput.bind(sdk));
  const request = vi.spyOn(globalThis, "fetch").mockImplementationOnce(async () => {
    const chat = getStore("owner").chats[0];
    if (replacement) chat.activeRun = { ...chat.activeRun!, runId: "successor" };
    return Response.json({ error_code: "run_intent_run_terminal", error: "Already finished" }, { status: 409 });
  });
  try {
    const response = await POSTInput({ json: async () => ({ sessionId: "session", runId: "run", content: "follow up", pendingMessageId: "pending" }) } as never,
      { params: Promise.resolve({ chatId: "session" }) });
    expect(request).toHaveBeenCalledExactlyOnceWith("http://localhost/chat/runs/run/intents", expect.objectContaining({ method: "POST" }));
    expect(response.status).toBe(409);
    expect(getChat("owner", "session")?.activeRun?.runId).toBe(replacement ? "successor" : undefined);
    expect(getChat("owner", "session")?.messages).toMatchObject([
      { role: "user", content: "original request" },
      { role: "assistant", content: "" },
    ]);
  } finally {
    request.mockRestore();
  }
});

it("keeps the live run when deferred input conflicts with an existing intent", async () => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  const error = new AstraApiError(409, "Intent conflict", "/chat/runs/run/intents", "run_intent_identity_conflict");
  runtime.sdk.submitRunInput.mockRejectedValueOnce(error);
  await expect(queueDeferredRunInput("owner", "session", { sessionId: "session", runId: "run", content: "other input" })).rejects.toBe(error);
  expect(getChat("owner", "session")?.activeRun?.runId).toBe("run");
});

it("archives a sidebar chat on a cold Web process with one exact identity lookup", async () => {
  const runtime = setup();
  const aliased = { ...session, metadata: { source: "web_v1", web_chat_id: "web-chat" } };
  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions: [aliased] });
  runtime.sdk.getSessionConversation.mockResolvedValue({ ...conversation("run", "completed"), session: aliased });
  const update = metadataWriter(runtime);
  const result = await PATCHDetail({ json: async () => ({ archived: true }) } as never,
    { params: Promise.resolve({ chatId: "web-chat" }) });
  expect(result.status).toBe(200);
  expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledExactlyOnceWith(
    { source: "web_v1", webChatId: "web-chat", limit: 2 },
    { signal: expect.any(AbortSignal) },
  );
  expect(runtime.sdk.listRuns).not.toHaveBeenCalled();
  expect(update).toHaveBeenCalledExactlyOnceWith("session", { status: "archived" }, { signal: expect.any(AbortSignal) });
});

it("opens a project chat on a cold Web process and checks its project", async () => {
  const runtime = setup();
  const aliased = {
    ...session,
    metadata: { source: "web_v1", web_chat_id: "web-chat", project_id: "project-1" },
  };
  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions: [aliased] });
  runtime.sdk.getSessionConversation.mockResolvedValue({ ...conversation(), session: aliased });
  vi.mocked(currentUserContext).mockResolvedValue({
    user: { user_id: "owner" }, client: runtime,
  } as never);

  const open = (projectId: string) =>
    ProjectChatPage({ params: Promise.resolve({ projectId, chatId: "web-chat" }) });
  await expect(open("project-1")).resolves.toMatchObject({
    props: { initial: { chat: { id: "web-chat", projectId: "project-1" } } },
  });
  await expect(open("project-other")).rejects.toThrow("NEXT_HTTP_ERROR_FALLBACK;404");
  expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledTimes(1);
  expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(1);
  expect(runtime.sdk.listRuns).not.toHaveBeenCalled();
});

it.each([true, false, null])('retains cancelled Context evidence across a cold read and successor (%s)', async observation => {
  const runtime = setup();
  const cancelled = conversation('run', 'cancelled');
  cancelled.items.push({ kind: 'raw', session_id: 'session', item_seq: 2, run_id: 'run', role: 'assistant',
    content: 'partial answer', created_at: '2026-10-25T03:01:00Z', context_not_saved: observation });
  const successor = conversation('next', 'completed', 'next request');
  successor.items.unshift(...cancelled.items);
  successor.items.push({ kind: 'raw', session_id: 'session', item_seq: 3, run_id: 'next', role: 'assistant', content: 'new answer', created_at: '2026-10-25T03:02:00Z' });
  for (const snapshot of [cancelled, successor]) {
    globalThis.__astraWebStores = undefined;
    runtime.sdk.getSessionConversation.mockResolvedValue(snapshot);
    const detail = await getChatHydrated('owner', 'session');
    expect(detail?.messages.find(item => item.content === 'partial answer')).toMatchObject({ contextNotSaved: observation, runId: 'run' });
    expect(detail?.messages.filter(item => item.runId === 'next').every(item => item.contextNotSaved === undefined)).toBe(true);
  }
});

it.each([true, false, null])('settles a pending Stop ACK through the final canonical conversation (%s)', async observation => {
  const runtime = setup();
  const detail = await getChatHydrated('owner', 'session');
  const assistantMessageId = detail!.activeRun!.assistantMessageId ?? null;
  runtime.sdk.cancelRun.mockResolvedValue({ runId: 'run', status: 'cancellation_requested', executionSettled: false } as never);
  runtime.sdk.getRunStatus.mockResolvedValue({ runId: 'run', sessionId: 'session', status: 'cancelled', eventsCount: 4 });
  const terminal = conversation('run', 'cancelled');
  terminal.items.push({ kind: 'cancellation', id: 'cancellation:run', run_id: 'run', created_at: '2026-10-25T03:01:00Z', context_not_saved: observation });
  runtime.sdk.getSessionConversation.mockResolvedValue(terminal);
  const stopped = await stopActiveRun('owner', 'session', { sessionId: 'session', runId: 'run', assistantMessageId },
    { skipSync: true, client: runtime });
  expect(stopped?.activeRun).toBeUndefined();
  expect(stopped?.contextNotSaved).toBe(observation);
  expect(getChat('owner', 'session')?.messages.at(-1)).toMatchObject({ contextNotSaved: observation, content: 'Stopped.' });
  expect(runtime.sdk.cancelRun).toHaveBeenCalledOnce();
});

it('bounds Stop receipt observation and rejects its late projection after a successor starts', async () => {
  const runtime = setup();
  const detail = await getChatHydrated('owner', 'session');
  const assistantMessageId = detail!.activeRun!.assistantMessageId ?? null;
  const reading = deferred<RuntimeConversationResponse>();
  runtime.sdk.cancelRun.mockResolvedValue({ runId: 'run', status: 'cancellation_requested', executionSettled: false } as never);
  runtime.sdk.getRunStatus.mockResolvedValue({ runId: 'run', sessionId: 'session', status: 'cancelled', eventsCount: 4 });
  runtime.sdk.getSessionConversation.mockReturnValue(reading.promise);
  vi.useFakeTimers();
  try {
    const stopping = stopActiveRun('owner', 'session', { sessionId: 'session', runId: 'run', assistantMessageId },
      { skipSync: true, cancelTimeoutMs: 20, client: runtime });
    await vi.advanceTimersByTimeAsync(25);
    const stopped = await stopping;
    expect(stopped?.activeRun).toBeUndefined();
    expect(stopped?.contextNotSaved).toBeNull();
    const chat = getStore('owner').chats[0];
    chat.activeRun = { runId: 'next', status: 'running', source: 'local_mutation', observedAt: new Date().toISOString() };
    const terminal = conversation('run', 'cancelled');
    terminal.items.push({ kind: 'cancellation', id: 'cancelled:run', run_id: 'run', created_at: session.created_at, context_not_saved: true });
    reading.resolve(terminal);
    await vi.advanceTimersByTimeAsync(0);
    expect(chat.activeRun.runId).toBe('next');
    expect(chat.messages.some(item => item.contextNotSaved === true)).toBe(false);
    expect(runtime.sdk.cancelRun).toHaveBeenCalledOnce();
  } finally { vi.useRealTimers(); }
});
it.each(["warm", "cold", "successor"])("preserves failed partial answers across %s detail refreshes", async mode => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  runtime.fetchResponse.mockResolvedValue(new Response([
    { type: "run_started", run_id: "run", index: 0 },
    { type: "text_delta", content: "Only the first half", index: 1 },
    { type: "run_error", run_id: "run", error: "Provider connection lost", error_code: "stream_transport", index: 2 },
    { type: "run_finished", run_id: "run", status: "failed", owner_generation: 0, index: 3 },
  ].map(event => `data: ${JSON.stringify(event)}\n\n`).join(""), {
    headers: { "x-astra-agent-interaction-api-major": "3" },
  }));
  const live = await stream();
  expect(live.status).toBe(200);
  await live.text();
  expect(getChat("owner", "session")?.messages.at(-1)).toMatchObject({ status: "failed" });
  const persisted = conversation("run", "failed");
  persisted.items = persisted.items.filter(item => item.kind !== "failure");
  persisted.items.push({ kind: "raw", session_id: "session", item_seq: 2, run_id: "run", role: "assistant", content: "Only the first half", created_at:"2026-10-25T03:01:00Z", failure: { message: "Provider connection lost", error_code: "stream_transport" } });
  if (mode === "cold") globalThis.__astraWebStores = undefined;
  if (mode === "successor") {
    const next = conversation("next", "completed", "next request");
    next.items.unshift(...persisted.items);
    next.items.push({ kind: "raw", session_id: "session", item_seq: 3, run_id: "next", role: "assistant", content: "new complete answer", created_at:"2026-10-25T03:02:00Z" });
    runtime.sdk.getSessionConversation.mockResolvedValue(next);
  } else runtime.sdk.getSessionConversation.mockResolvedValue(persisted);
  const detail = await readChatDetail();
  expect(detail.status).toBe(200);
  const body = await detail.json();
  expect(body.messages.find((message: {content: string}) => message.content.startsWith("Only the first half"))).toMatchObject({ content: "Only the first half\n\nProvider connection lost", status: "failed" });
  const again = await readChatDetail();
  expect((await again.json()).messages).toEqual(body.messages);
  if (mode === "successor") expect(body.messages.at(-1)).toMatchObject({ content: "new complete answer", status: "complete" });
});

async function stream() {
  return GET({ nextUrl: new URL("http://web.test/api/chats/session/stream?runId=run&last_index=0") } as never,
    { params: Promise.resolve({ chatId: "session" }) });
}

it("restores image counts on committed messages and pending input without rewriting text", async () => {
  const runtime = setup();
  const snapshot = conversation();
  snapshot.items = [
    { kind: "raw", session_id: "session", item_seq: 1, run_id: "prior", role: "user",
      content: "describe", image_count: 2 },
    { kind: "opening", id: "input:run", run_id: "run", source_event_id: "source:run",
      created_at: session.created_at, content: "", image_count: 1 },
  ];
  runtime.sdk.getSessionConversation.mockResolvedValue(snapshot);
  const detail = await getChatHydrated("owner", "session");
  expect(detail?.messages.filter(message => message.role === "user")).toMatchObject([
    { content: "describe", imageCount: 2 },
    { content: "", imageCount: 1 },
  ]);
});

it("hydrates an opening-only Run and actually resumes its stream to completion", async () => {
  const runtime = setup();
  expect((await getChatHydrated("owner", "session"))?.activeRun?.nextEventIndex).toBe(0);
  const response = await stream();
  expect(response.status).toBe(200);
  expect(await response.text()).toContain("recovered answer");
  expect(runtime.fetchResponse).toHaveBeenCalledWith("/chat/runs/run/stream?last_index=0", expect.objectContaining({ method: "GET" }));
  const completed = getChat("owner", "session");
  expect(completed?.messages.map(message => message.content)).toEqual(["original request", "recovered answer"]);
  expect(completed?.messages[1].status).toBe("complete");
  expect(completed?.activeRun).toBeUndefined();
});

it.each(["cold", "rebuilt"] as const)("recovers an existing stream on a %s Web instance", async (instance) => {
  const runtime = setup();
  const { NextRequest } = await import("next/server");
  const observe = (assistantId: string, index: number, sessionId = "session") => GET(
    new NextRequest(`http://web.test/api/chats/session/stream?${new URLSearchParams({
      runId: "run", sessionId, assistantMessageId: assistantId, last_index: String(index),
    })}`), { params: Promise.resolve({ chatId: "session" }) },
  );
  if (instance === "rebuilt") expect((await readChatDetail()).status).toBe(200);
  const previousAssistantId = instance === "cold" ? "old-uuid" : "inflight:run";
  const result = await observe(previousAssistantId, 8);
  expect(result.status).toBe(200);
  const { streamExistingChatRun } = await import("@/lib/api/chats");
  const onProjectionReset = vi.fn(() => true);
  const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(result);
  try {
    await expect(streamExistingChatRun("session", "run", { onProjectionReset }, {
      assistantMessageId: previousAssistantId, nextEventIndex: 8, sessionId: "session",
    })).resolves.toBe("recovered answer");
    expect(onProjectionReset).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
      projection_reset: true, assistant_message_id: "inflight:run", session_id: "session",
      state: expect.objectContaining({ runId: "run", nextEventIndex: 0 }),
    }));
  } finally {
    fetch.mockRestore();
  }
  expect(runtime.fetchResponse).toHaveBeenCalledExactlyOnceWith("/chat/runs/run/stream?last_index=0",
    expect.objectContaining({ method: "GET" }));
  expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledOnce();
  expect(runtime.sdk.getSessionConversation).toHaveBeenCalledOnce();
  expect((await observe("inflight:run", 0, "other-session")).status).toBe(409);
  expect(runtime.fetchResponse).toHaveBeenCalledOnce();
});

it.each(["run", "other-run"])("returns only the requested Run's durable settlement on cold attach (%s)", async selected => {
  const runtime = setup();
  const terminal = conversation(selected, "completed");
  terminal.selected_root!.client_message_id = "f1385f6a-1276-4e79-863a-203ee6fc2dcb";
  terminal.items.push({ kind: "raw", session_id: "session", item_seq: 2, run_id: "run",
    role: "assistant", content: "Saved final answer after disconnection" });
  runtime.sdk.getSessionConversation.mockResolvedValue(terminal);
  const { NextRequest } = await import("next/server");
  const response = await GET(new NextRequest(
    "http://web.test/api/chats/session/stream?runId=run&sessionId=session&assistantMessageId=old&last_index=8",
  ), { params: Promise.resolve({ chatId: "session" }) });
  if (selected === "run") {
    expect(response.status).toBe(200);
    await expect(response.json()).resolves.toMatchObject({ type: "chat_run_settled", runId: "run", chat: {
      session: { backendSessionId: "session" },
      settledRun: { runId: selected, clientMessageId: terminal.selected_root!.client_message_id },
      messages: expect.arrayContaining([expect.objectContaining({ content: "Saved final answer after disconnection" })]),
    } });
  } else {
    expect(response.status).toBe(409);
    await expect(response.json()).resolves.toMatchObject({ code: "stream_continuation_unavailable" });
  }
  expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledOnce();
  expect(runtime.sdk.getSessionConversation).toHaveBeenCalledOnce();
  expect(runtime.fetchResponse).not.toHaveBeenCalled();
});

it.each([
  { phase: "Session lookup", selected: "run", interveningPost: false },
  { phase: "conversation read", selected: "run", interveningPost: false },
  { phase: "conversation read", selected: "next-run", interveningPost: false },
  { phase: "conversation read", selected: "run", interveningPost: true },
])("uses the current published snapshot during a concurrent $phase (root=$selected, POST=$interveningPost)", async ({
  phase, selected, interveningPost,
}) => {
  const runtime = setup();
  const terminal = conversation(selected, "completed");
  terminal.items.push({ kind: "raw", session_id: "session", item_seq: 2, run_id: selected,
    role: "assistant", content: "Saved final answer for both observers" });
  const firstRead = deferred<RuntimeConversationResponse>();
  const secondLookup = deferred<{ sessions: typeof session[] }>();
  const secondRead = deferred<RuntimeConversationResponse>();
  runtime.sdk.getSessionConversation.mockReturnValueOnce(firstRead.promise).mockReturnValueOnce(secondRead.promise);
  runtime.sdk.listRuntimeSessions.mockResolvedValueOnce({ sessions: [session] });
  if (phase === "Session lookup") runtime.sdk.listRuntimeSessions.mockReturnValueOnce(secondLookup.promise);
  const { NextRequest } = await import("next/server");
  const observe = (runId: string) => GET(new NextRequest(
    `http://web.test/api/chats/session/stream?runId=${runId}&sessionId=session&assistantMessageId=old&last_index=8`,
  ), { params: Promise.resolve({ chatId: "session" }) });
  const first = observe(selected);
  await vi.waitFor(() => expect(runtime.sdk.getSessionConversation).toHaveBeenCalledOnce());
  const second = observe("run");
  const reads = phase === "Session lookup" ? 1 : 2;
  await vi.waitFor(() => {
    expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledTimes(2);
    expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(reads);
  });
  firstRead.resolve(terminal);
  const earlier = await first;
  if (interveningPost) {
    expect(beginStreamingMessage("owner", "session", { content: "New request" })).not.toBeNull();
  }
  secondLookup.resolve({ sessions: [session] });
  secondRead.resolve(selected === "run" ? terminal : conversation("run", "completed", "Older input"));
  const later = await second;
  const shared = selected === "run" && !interveningPost;
  for (const response of shared ? [earlier, later] : [earlier]) {
    expect(response.status).toBe(200);
    await expect(response.json()).resolves.toMatchObject({
      type: "chat_run_settled", runId: selected, chat: { messages: expect.arrayContaining([
        expect.objectContaining({ content: "Saved final answer for both observers" }),
      ]) },
    });
  }
  if (!shared) {
    expect(later.status).toBe(409);
    await expect(later.json()).resolves.toMatchObject({ code: "stream_continuation_unavailable" });
  }
  expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(reads);
  expect(runtime.fetchResponse).not.toHaveBeenCalled();
});

it("publishes a completed Run when the Chat list refreshes its metadata during a read", async () => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("earlier", "completed"));
  await getChatHydrated("owner", "session");
  const latest = conversation("run", "completed");
  latest.session = { ...session, metadata: { ...session.metadata, current_model: "older-model" } };
  latest.items.push({ kind: "raw", session_id: "session", item_seq: 2, run_id: "run",
    role: "assistant", content: "Saved answer for the requested Run" });
  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions: [
    { ...session, metadata: { ...session.metadata, current_model: "current-model" } },
  ] });
  runtime.sdk.listRuns.mockResolvedValue({ runs: [
    { runId: "run", sessionId: "session", parentRunId: null, depth: 0, status: "completed" },
  ] });
  const read = deferred<RuntimeConversationResponse>();
  runtime.sdk.getSessionConversation.mockReturnValueOnce(read.promise);
  const { NextRequest } = await import("next/server");
  const observing = GET(new NextRequest("http://web.test/api/chats/session/stream?runId=run&sessionId=session&assistantMessageId=old&last_index=8"),
    { params: Promise.resolve({ chatId: "session" }) });
  await vi.waitFor(() => expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(2));
  expect((await GETList(new NextRequest("http://web.test/api/chats"))).status).toBe(200);
  expect(getChat("owner", "session")?.chat.model).toBe("current-model");
  read.resolve(latest);
  const response = await observing;
  expect(response.status).toBe(200);
  await expect(response.json()).resolves.toMatchObject({ type: "chat_run_settled", runId: "run", chat: {
    chat: { model: "current-model" },
    messages: expect.arrayContaining([expect.objectContaining({ content: "Saved answer for the requested Run" })]),
  } });
  expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(2);
  expect(runtime.fetchResponse).not.toHaveBeenCalled();
});

it.each([
  { status: 503, code: "runtime_unavailable" },
  { status: 404, code: "route_missing" },
  { status: 404, code: "session_not_found" },
])("preserves the Runtime conversation result across a directory refresh ($code)", async ({ status, code }) => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("earlier", "completed"));
  await getChatHydrated("owner", "session");
  runtime.sdk.listRuns.mockResolvedValue({ runs: [] });
  const inFlight = deferred<RuntimeConversationResponse>();
  runtime.sdk.getSessionConversation.mockReturnValueOnce(inFlight.promise);
  const { NextRequest } = await import("next/server");
  const observing = GET(new NextRequest("http://web.test/api/chats/session/stream?runId=run&sessionId=session&assistantMessageId=old&last_index=8"),
    { params: Promise.resolve({ chatId: "session" }) });
  await vi.waitFor(() => expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(2));
  expect((await GETList(new NextRequest("http://web.test/api/chats"))).status).toBe(200);
  inFlight.reject(new AstraApiError(status, "Temporary conversation outage", "/sessions/session/transcript",
    code, undefined, undefined, undefined, "fixture-upstream-read"));
  const response = await observing;
  const body = await response.json();
  expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(2);
  expect(runtime.fetchResponse).not.toHaveBeenCalled();
  if (code === "session_not_found") {
    expect({ status: response.status, ...body }).toMatchObject({ status: 404, code: "web_chat_not_found" });
    expect(getChat("owner", "session")).toBeNull();
  } else {
    expect({ status: response.status, ...body }).toMatchObject({ status: 502, phase: "conversation",
      code: "stream_observation_interrupted", http_status: status, error_code: code, request_id: "fixture-upstream-read" });
  }
});

it.each([
  { status: "running", phase: "conversation", listed: "run" },
  { status: "completed", phase: "conversation", listed: "run" },
  { status: "completed", phase: "Session lookup", listed: "run" },
  { status: "completed", phase: "conversation", listed: "successor" },
  { status: "running", phase: "conversation", listed: "previous" },
  { status: "completed", phase: "conversation", listed: "previous" },
])("hydrates a cold Run across a directory refresh during $phase ($status, listed=$listed)", async ({ status, phase, listed }) => {
  const runtime = setup();
  const lookup = deferred<{ sessions: typeof session[] }>();
  const read = deferred<RuntimeConversationResponse>();
  if (phase === "Session lookup") runtime.sdk.listRuntimeSessions.mockReturnValueOnce(lookup.promise);
  runtime.sdk.getSessionConversation.mockReturnValueOnce(read.promise);
  runtime.sdk.listRuns.mockResolvedValue({ runs: [
    { runId: listed, sessionId: "session", parentRunId: null, depth: 0, status: "running" },
  ] });
  const { NextRequest } = await import("next/server");
  const observe = () => GET(new NextRequest("http://web.test/api/chats/session/stream?runId=run&sessionId=session&assistantMessageId=old&last_index=8"),
    { params: Promise.resolve({ chatId: "session" }) });
  const observing = observe();
  await vi.waitFor(() => expect(phase === "Session lookup"
    ? runtime.sdk.listRuntimeSessions : runtime.sdk.getSessionConversation).toHaveBeenCalledOnce());
  expect((await GETList(new NextRequest("http://web.test/api/chats"))).status).toBe(200);
  expect(getChat("owner", "session")?.activeRun).toMatchObject({ runId: listed, status: "running" });
  expect(getChat("owner", "session")?.activeRun?.nextEventIndex).toBeUndefined();
  const snapshot = conversation("run", status);
  if (status === "completed") snapshot.items.push({kind: "raw", session_id: "session", item_seq: 2,
    run_id: "run", role: "assistant", content: "Finished while disconnected"});
  lookup.resolve({ sessions: [session] });
  read.resolve(snapshot);
  const response = await observing;
  const body = await response.text();
  expect(runtime.sdk.getSessionConversation).toHaveBeenCalledOnce();
  expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledTimes(2);
  if (listed === "run") {
    expect(response.status).toBe(200);
    expect(body).toContain(status === "running" ? "recovered answer" : "Finished while disconnected");
  } else {
    expect(response.status).toBe(409);
    expect(JSON.parse(body)).toMatchObject({ code: "stream_projection_busy", phase: "conversation" });
    expect(getChat("owner", "session")?.activeRun?.runId).toBe(listed);
    runtime.sdk.getSessionConversation.mockResolvedValue(listed === "previous" ? snapshot : conversation(listed));
    const retried = await observe();
    if (listed === "previous") {
      expect(retried.status).toBe(200);
      expect(await retried.text()).toContain(status === "running" ? "recovered answer" : "Finished while disconnected");
    } else {
      expect(retried.status).toBe(409);
      await expect(retried.json()).resolves.toMatchObject({ code: "stream_continuation_unavailable" });
    }
    expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(2);
    expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledTimes(2);
  }
});

it.each(["completed", "failed"])("retains the exact warm parser and deferred guidance when database %s arrives first", async terminalStatus => {
  const runtime = setup();
  const first = await getChatHydrated("owner", "session");
  updateStreamingAssistantMessage("owner", "session", first!.activeRun!.assistantMessageId!, { content: "first partial" });
  const next = await queueDeferredRunInput("owner", "session", { sessionId: "session", runId: "run", content: "guidance", pendingMessageId: "guidance-1" });
  updateStreamingAssistantMessage("owner", "session", next!.assistantMessage.id, { content: "second partial" });
  const before = getChat("owner", "session")!.messages;
  const parser = getStore("owner").chats[0].streamProjection;
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("run", terminalStatus));
  const hydrated = await getChatHydrated("owner", "session");
  expect(hydrated?.messages).toBe(before);
  expect(getStore("owner").chats[0].streamProjection).toBe(parser);
  expect(hydrated?.messages.map(message => message.content)).toEqual(["original request", "first partial", "guidance", "second partial"]);
  expect(hydrated?.activeRun?.assistantMessageId).toBe(next!.assistantMessage.id);
  expect(hydrated?.activeRun?.nextEventIndex).toBe(4);
  expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(2);
  expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledOnce();
  expect(runtime.sdk.listRuns).not.toHaveBeenCalled();
});

it.each(["failed", "cancelled"])("keeps the exact accepted input on a cold %s Run without a live placeholder", async status => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("run", status, " \n你好 "));
  const detail = await getChatHydrated("owner", "session");
  expect(detail?.messages.map(message => message.content)).toEqual(status === "failed" ? [" \n你好 ", "Astra run failed."] : [" \n你好 "]);
  expect(detail?.activeRun).toBeUndefined();
  expect(runtime.sdk.getRunStatus).not.toHaveBeenCalled();
});

it("discovers an externally completed successor from a nonempty opening-only idle view", async () => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("run", "failed"));
  await getChatHydrated("owner", "session");
  const next = conversation("next", "completed", "next request");
  next.items.unshift(...conversation("run", "failed").items);
  next.items.push({ kind: "raw", session_id: "session", item_seq: 2, run_id: "next", role: "assistant", content: "new answer" });
  runtime.sdk.getSessionConversation.mockResolvedValue(next);
  const detail = await getChatHydrated("owner", "session");
  expect(detail?.messages.map(message => message.content)).toEqual(["original request", "Astra run failed.", "next request", "new answer"]);
  expect(detail?.activeRun).toBeUndefined();
});

it("reads one bounded projection on cold and warm details without enumerating Run inputs", async () => {
  const runtime = setup();
  const bounded = conversation();
  bounded.items = Array.from({ length: 200 }, (_, i) => ({ ...bounded.items[0], id: `input:${i}`, content: `request ${i}` }));
  runtime.sdk.getSessionConversation.mockResolvedValue(bounded);
  const first = await getChatHydrated("owner", "session");
  const second = await getChatHydrated("owner", "session");
  expect(first?.messages).toHaveLength(201);
  expect(second?.messages).toBe(first?.messages);
  expect(runtime.sdk.getSessionConversation.mock.calls).toEqual([
    ["session", 200, undefined, { signal: expect.any(AbortSignal) }],
    ["session", 200, { runId: "run", preserveTerminal: true }, { signal: expect.any(AbortSignal) }],
  ]);
  expect(runtime.sdk.listRuns).not.toHaveBeenCalled();
});

it.each([false, true])("fences a stale conversation response/error when deferred input changes the binding (error=%s)", async fail => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  runtime.sdk.getSessionConversation.mockImplementationOnce(async () => {
    await queueDeferredRunInput("owner", "session", { sessionId: "session", runId: "run", content: "guidance", pendingMessageId: "guidance-1" });
    if (fail) throw new Error("stale read error");
    return conversation("run", "failed");
  });
  const detail = await getChatHydrated("owner", "session");
  expect(detail?.messages.map(message => message.content)).toEqual(["original request", "", "guidance", ""]);
  expect(detail?.activeRun?.nextEventIndex).toBe(4);
});

it("discards a stale recovery after another reader replaces the same assistant's parser", async () => {
  const runtime = setup();
  const first = await getChatHydrated("owner", "session");
  getStore("owner").chats[0].streamProjection!.state.protocolError = true;
  runtime.sdk.getSessionConversation.mockImplementationOnce(async () => {
    await getChatHydrated("owner", "session");
    updateStreamingAssistantMessage("owner", "session", first!.activeRun!.assistantMessageId!, { content: "newer recovery" });
    return conversation("run", "failed");
  });
  const detail = await getChatHydrated("owner", "session");
  expect(detail?.messages.map(message => message.content)).toEqual(["original request", "newer recovery"]);
  expect(detail?.activeRun?.assistantMessageId).toBe(first!.activeRun!.assistantMessageId);
});

it("retires the old stream writer before publishing an active or terminal successor", async () => {
  for (const status of ["running", "completed"]) {
    const runtime = setup();
    await getChatHydrated("owner", "session");
    let oldTerminal!: ReadableStreamDefaultController<Uint8Array>;
    runtime.fetchResponse.mockResolvedValueOnce(new Response(new ReadableStream<Uint8Array>({
      start(controller) { oldTerminal = controller; },
    }), { headers: { "x-astra-agent-interaction-api-major": "3" } }));
    const response = await stream();
    const oldRead = response.text();
    oldTerminal.enqueue(new TextEncoder().encode('data: {"type":"run_started","run_id":"run","index":0}\n\n'));
    await vi.waitFor(() => expect(getStore("owner").chats[0].activeRun?.source).toBe("stream"));
    const writer = getStore("owner").chats[0].streamProjection!.writer!;
    runtime.sdk.getSessionConversation.mockResolvedValue(conversation("next", status, "next request"));
    const detail = await getChatHydrated("owner", "session");
    expect(writer.signal.aborted).toBe(true);
    try {
      oldTerminal.enqueue(new TextEncoder().encode("data: {\"type\":\"run_finished\",\"run_id\":\"run\",\"status\":\"failed\",\"index\":2,\"owner_generation\":4}\n\n"));
      oldTerminal.close();
    } catch { /* Aborting the old reader can already have closed it. */ }
    await oldRead;
    expect(getChat("owner", "session")?.activeRun?.runId).toBe(status === "running" ? "next" : undefined);
    expect(detail?.messages[0].content).toBe("next request");
  }
});

it.each(["response", "503", "404"].flatMap(result => [false, true].map(legacy => ({ result, legacy }))))(
  "fences an older idle publication after a completed successor ($result, legacy=$legacy)", async ({ result, legacy }) => {
  const runtime = setup();
  const prior = conversation("run", "failed");
  if (legacy) prior.session = { ...session, metadata: { ...session.metadata, web_chat_id: "legacy-chat" } };
  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions: [prior.session] });
  runtime.sdk.getSessionConversation.mockResolvedValue(prior);
  await getChatHydrated("owner", "session");
  let release!: () => void;
  let entered!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  const reading = new Promise<void>(resolve => { entered = resolve; });
  runtime.sdk.getSessionConversation.mockImplementationOnce(async () => {
    entered(); await pending;
    if (result !== "response") throw new AstraApiError(Number(result), "old read failed", "/sessions/session/transcript");
    return prior;
  });
  const older = getChatHydrated("owner", "session");
  await reading;
  runtime.sdk.getSessionConversation.mockResolvedValue({
    ...conversation("next", "completed", "newer completed input"), session: prior.session,
  });
  const newer = await getChatHydrated("owner", "session");
  release();
  await expect(older).resolves.toMatchObject({ messages: newer!.messages });
  expect(getChat("owner", newer!.chat.id)?.messages).toBe(newer!.messages);
  expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledTimes(1);
});

it("expires a real cancelling continuation through the existing Stop rules", async () => {
  const runtime = setup();
  const first = await getChatHydrated("owner", "session");
  const assistantId = first!.activeRun!.assistantMessageId!;
  updateStreamingAssistantMessage("owner", "session", assistantId, { content: "partial answer" });
  await stopActiveRun("owner", "session", { sessionId: "session", runId: "run", assistantMessageId: assistantId },
    { skipSync: true, cancelTimeoutMs: 1 });
  const record = getStore("owner").chats[0];
  expect(record.streamProjection).toBeDefined();
  record.activeRun!.observedAt = new Date(Date.now() - 20_000).toISOString();
  const detail = await getChatHydrated("owner", "session");
  expect(detail?.activeRun).toBeUndefined();
  expect(detail?.messages.at(-1)).toMatchObject({ content: "partial answer\n\nStopped.", status: "complete" });
  expect(getStore("owner").chats[0].locallyStoppedRuns?.run).toBeDefined();
});

it("returns the existing Web 404 after a known persisted Session is deleted remotely", async () => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  runtime.sdk.getSessionConversation.mockRejectedValue(new AstraApiError(
    404, "Session missing", "/sessions/session/transcript", "session_not_found",
  ));
  const response = await readChatDetail();
  expect(response.status).toBe(404);
  await expect(response.json()).resolves.toMatchObject({ code: "web_chat_not_found" });
  expect(getChat("owner", "session")).toBeNull();
});

it("keeps a Run and cursor when the conversation route returns a gateway 404", async () => {
  const runtime = setup();
  const first = await getChatHydrated("owner", "session");
  const server = createServer((_request, response) => {
    response.writeHead(404, { "Content-Type": "application/json", "x-request-id": "proxy-404" });
    response.end(JSON.stringify({ error: "Proxy route missing", code: "route_missing" }));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const warning = vi.spyOn(console, "warn").mockImplementation(() => undefined);
  try {
    const { port } = server.address() as { port: number };
    const sdk = new AstraClient({ baseUrl: `http://127.0.0.1:${port}`, accessToken: "test-token" });
    runtime.sdk.getSessionConversation.mockImplementation(sdk.getSessionConversation.bind(sdk));
    const response = await readChatDetail();
    expect(response.status).toBe(502);
    const evidence = { phase: "conversation", code: "route_missing", http_status: 404, request_id: "proxy-404" };
    await expect(response.json()).resolves.toMatchObject(evidence);
    expect(warning).toHaveBeenCalledExactlyOnceWith("astra_web_chat_read_failed", { chat_id: "session", ...evidence });
    expect(getChat("owner", "session")?.activeRun).toEqual(first?.activeRun);
    expect(runtime.sdk.listRuntimeSessions).toHaveBeenCalledOnce();
  } finally {
    warning.mockRestore();
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
});

it("uses one expired deadline for authentication and both cold conversation reads", async () => {
  const runtime = setup();
  const deadline = new AbortController();
  const timeout = vi.spyOn(AbortSignal, "timeout").mockReturnValueOnce(deadline.signal);
  let entered!: () => void;
  let closed!: () => void;
  const reading = new Promise<void>(resolve => { entered = resolve; });
  const disconnected = new Promise<void>(resolve => { closed = resolve; });
  const server = createServer((_request, response) => {
    response.once("close", closed);
    response.writeHead(200, { "Content-Type": "application/json" });
    response.write('{"kind":"conversation"');
    entered();
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const warning = vi.spyOn(console, "warn").mockImplementation(() => undefined);
  try {
    const { port } = server.address() as { port: number };
    const sdk = new AstraClient({ baseUrl: `http://127.0.0.1:${port}`, accessToken: "test-token" });
    runtime.sdk.getSessionConversation.mockImplementation(sdk.getSessionConversation.bind(sdk));
    const pending = readChatDetail();
    await reading;
    const signal = runtime.sdk.getSessionConversation.mock.calls[0][3].signal;
    expect(runtime.sdk.listRuntimeSessions.mock.calls[0][1].signal).toBe(signal);
    expect(currentUserContext).toHaveBeenLastCalledWith(signal);
    deadline.abort(new DOMException("Test deadline", "TimeoutError"));
    const response = await pending;
    expect(response.status).toBe(504);
    await expect(response.json()).resolves.toMatchObject({ code: "chat_read_timeout", phase: "conversation" });
    await disconnected;
    expect(runtime.sdk.getSessionConversation).toHaveBeenCalledOnce();
    expect(getChat("owner", "session")).toBeNull();
  } finally {
    warning.mockRestore();
    timeout.mockRestore();
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
});

it("joins a competing cold lookup by Session identity", async () => {
  const runtime = setup();
  const aliased = { ...session, metadata: { ...session.metadata, web_chat_id: "legacy-chat" } };
  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions: [aliased] });
  runtime.sdk.getSessionConversation.mockResolvedValue({
    ...conversation("next", "completed", "newer completed input"), session: aliased,
  });
  runtime.sdk.getSessionConversation.mockImplementationOnce(async () => {
    await getChatHydrated("owner", "legacy-chat");
    return { ...conversation("run", "failed"), session: aliased };
  });
  const detail = await getChatHydrated("owner", "session");
  expect(detail?.chat.id).toBe("legacy-chat");
  expect(detail?.messages.map(message => message.content)).toEqual(["newer completed input"]);
  expect(getStore("owner").chats).toHaveLength(1);
});

it.each([false, true])("retains a synchronous message through a concurrent detail GET (failure=%s)", async fail => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("old", "completed"));
  await getChatHydrated("owner", "session");
  getStore("owner").chats[0].model = "offering";
  let release!: () => void;
  let entered!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  const reading = new Promise<void>(resolve => { entered = resolve; });
  runtime.sdk.createRun.mockImplementationOnce(async () => {
    entered(); await pending;
    if (fail) throw new AstraApiError(503, "admission unavailable", "/runs");
    return { runId: "run", sessionId: "session", status: "running" };
  });
  const sending = POSTMessage({ json: async () => ({ content: "new request" }) } as never,
    { params: Promise.resolve({ chatId: "session" }) });
  await reading;
  const during = await (await readChatDetail()).json();
  const competing = await POSTMessage({ json: async () => ({ content: "duplicate request" }) } as never,
    { params: Promise.resolve({ chatId: "session" }) });
  release();
  const response = await sending;
  expect(response.status).toBe(200);
  const result = await response.json();
  expect(during.messages.map((message: { content: string }) => message.content)).toContain("new request");
  expect(competing.status).toBe(409);
  expect(runtime.sdk.createRun).toHaveBeenCalledTimes(1);
  expect(getChat("owner", "session")?.pendingTurn).toBeUndefined();
  expect(result.assistantMessage.content).toContain(fail ? "admission unavailable" : "recovered answer");
  expect(getChat("owner", "session")?.messages.map(message => message.content)).toEqual([
    "original request", "new request", result.assistantMessage.content,
  ]);
});

it.each([20_000, 31 * 60_000])("retires a stopped terminal continuation after marker age %sms", async age => {
  const runtime = setup();
  const first = await getChatHydrated("owner", "session");
  runtime.sdk.cancelRun.mockResolvedValue({});
  runtime.sdk.getRunStatus.mockRejectedValue(new Error("status temporarily unavailable"));
  await stopActiveRun("owner", "session", {
    sessionId: "session", runId: "run", assistantMessageId: first!.activeRun!.assistantMessageId!,
  }, { skipSync: true });
  const record = getStore("owner").chats[0];
  expect(record.activeRun?.status).toBe("cancelling");
  record.locallyStoppedRuns!.run = new Date(Date.now() - age).toISOString();
  record.activeRun!.observedAt = record.locallyStoppedRuns!.run;
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("run", "cancelled"));
  for (let i = 0; i < 2; i++) expect((await getChatHydrated("owner", "session"))?.activeRun).toBeUndefined();
});

it("rejects an invalid synchronous model before mutating messages or dispatching", async () => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("old", "completed"));
  await getChatHydrated("owner", "session");
  const before = JSON.stringify(getChat("owner", "session"));
  await expect(POSTMessage({ json: async () => ({ content: "must not be appended", options: { model: "   " } }) } as never,
    { params: Promise.resolve({ chatId: "session" }) })).rejects.toMatchObject({ code: "invalid_selection" });
  expect(JSON.stringify(getChat("owner", "session"))).toBe(before);
  expect(runtime.sdk.createRun).not.toHaveBeenCalled();
});

it("fences a detail read that began before synchronous admission", async () => {
  const runtime = setup();
  const prior = conversation("old", "completed");
  runtime.sdk.getSessionConversation.mockResolvedValue(prior);
  await getChatHydrated("owner", "session");
  getStore("owner").chats[0].model = "offering";
  let release!: () => void;
  let entered!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  const reading = new Promise<void>(resolve => { entered = resolve; });
  runtime.sdk.createRun.mockImplementationOnce(async () => {
    entered(); await pending;
    throw new AstraApiError(503, "admission unavailable", "/runs");
  });
  let sending!: ReturnType<typeof POSTMessage>;
  runtime.sdk.getSessionConversation.mockImplementationOnce(async () => {
    sending = POSTMessage({ json: async () => ({ content: "new request" }) } as never,
      { params: Promise.resolve({ chatId: "session" }) });
    await reading;
    return prior;
  });
  const detail = await getChatHydrated("owner", "session");
  release();
  await sending;
  expect(detail?.messages.map(message => message.content)).toContain("new request");
  expect(getChat("owner", "session")?.messages.at(-1)?.status).toBe("failed");
});

it.each(["delete", "successor", "stop"].flatMap(action => [false, true].map(fail => ({ action, fail }))))(
  "fences late synchronous output after $action (failure=$fail)", async ({ action, fail }) => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("old", "completed"));
  await getChatHydrated("owner", "session");
  getStore("owner").chats[0].model = "offering";
  let release!: () => void;
  let entered!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  const reading = new Promise<void>(resolve => { entered = resolve; });
  runtime.fetchResponse.mockImplementationOnce(async () => {
    entered(); await pending;
    if (fail) throw new Error("late read failure");
    return new Response('data: {"type":"text_delta","content":"late answer","index":0}\n\n' +
      "data: {\"type\":\"run_finished\",\"run_id\":\"run\",\"status\":\"completed\",\"index\":1,\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n");
  });
  const sending = POSTMessage({ json: async () => ({ content: "new request" }) } as never,
    { params: Promise.resolve({ chatId: "session" }) });
  await reading;
  const active = getChat("owner", "session")!.activeRun!;
  expect(active.runId).toBe("run");
  if (action === "delete") await deleteChat("owner", "session");
  else if (action === "successor") {
    runtime.sdk.getSessionConversation.mockResolvedValue(conversation("next", "running", "successor request"));
    await getChatHydrated("owner", "session");
  } else {
    runtime.sdk.cancelRun.mockResolvedValue({});
    runtime.sdk.getRunStatus.mockResolvedValue({ runId: "run", sessionId: "session", status: "cancelled", eventsCount: 4 });
    await stopActiveRun("owner", "session", {
      sessionId: "session", runId: "run", assistantMessageId: active.assistantMessageId!,
    }, { skipSync: true });
  }
  const expected = JSON.stringify(getChat("owner", "session"));
  release();
  expect((await sending).status).toBe(502);
  expect(JSON.stringify(getChat("owner", "session"))).toBe(expected);
  expect(runtime.sdk.createRun).toHaveBeenCalledTimes(1);
});

it("does not observe a late admission after the Session is deleted", async () => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("old", "completed"));
  await getChatHydrated("owner", "session");
  getStore("owner").chats[0].model = "offering";
  let release!: () => void;
  let entered!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  const reading = new Promise<void>(resolve => { entered = resolve; });
  runtime.sdk.createRun.mockImplementationOnce(async () => {
    entered(); await pending;
    return { runId: "run", sessionId: "session", status: "running" };
  });
  const sending = POSTMessage({ json: async () => ({ content: "new request" }) } as never,
    { params: Promise.resolve({ chatId: "session" }) });
  await reading;
  await deleteChat("owner", "session");
  release();
  expect((await sending).status).toBe(502);
  expect(runtime.fetchResponse).not.toHaveBeenCalled();
  expect(getChat("owner", "session")).toBeNull();
});

it("resumes an interrupted synchronous observation through the existing stream cursor", async () => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("old", "completed"));
  await getChatHydrated("owner", "session");
  getStore("owner").chats[0].model = "offering";
  runtime.fetchResponse.mockResolvedValueOnce(new Response(
    'data: {"type":"run_started","run_id":"run","index":0}\n\n' +
    'data: {"type":"text_delta","content":"partial","index":1}\n\n',
  ));
  const response = await POSTMessage({ json: async () => ({ content: "new request" }) } as never,
    { params: Promise.resolve({ chatId: "session" }) });
  expect(response.status).toBe(502);
  expect(await response.json()).toMatchObject({ code: "stream_observation_interrupted" });
  expect(getChat("owner", "session")?.activeRun?.nextEventIndex).toBe(2);
  runtime.fetchResponse.mockResolvedValueOnce(new Response(
    'data: {"type":"text_delta","content":" tail","index":2}\n\n' +
    "data: {\"type\":\"run_finished\",\"run_id\":\"run\",\"status\":\"completed\",\"index\":3,\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
    { headers: { "x-astra-agent-interaction-api-major": "3" } },
  ));
  const resumed = await stream();
  expect(resumed.status).toBe(200);
  await resumed.text();
  expect(runtime.fetchResponse).toHaveBeenLastCalledWith("/chat/runs/run/stream?last_index=2", expect.anything());
  expect(runtime.sdk.createRun).toHaveBeenCalledTimes(1);
  expect(getChat("owner", "session")?.messages.at(-1)).toMatchObject({ content: "partial tail", status: "complete" });
  expect(getChat("owner", "session")?.activeRun).toBeUndefined();
});

it("starts the next turn while a completed stream is still enriching artifacts", async () => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  getStore("owner").chats[0].model = "offering";
  let release!: () => void;
  let entered!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  const enriching = new Promise<void>(resolve => { entered = resolve; });
  runtime.sdk.listSessionArtifacts.mockResolvedValueOnce({ artifacts: [] });
  runtime.sdk.listSessionArtifacts.mockImplementationOnce(async () => {
    entered(); await pending; return { artifacts: [] };
  });
  const previous = await stream();
  const previousRead = previous.text();
  await enriching;
  expect(getChat("owner", "session")?.activeRun).toBeUndefined();
  const result = await POSTMessage({ json: async () => ({ content: "next request" }) } as never,
    { params: Promise.resolve({ chatId: "session" }) });
  release();
  await previousRead;
  expect(result.status).toBe(200);
  expect(runtime.sdk.createRun).toHaveBeenCalledTimes(1);
  expect(getChat("owner", "session")?.messages.at(-1)).toMatchObject({ content: "recovered answer", status: "complete" });
});

it.each(["session", "run"])("settles a deadline during %s admission without an unresumable streaming message", async boundary => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("old", "completed"));
  await getChatHydrated("owner", "session");
  getStore("owner").chats[0].model = "offering";
  let entered!: () => void;
  const admitting = new Promise<void>(resolve => { entered = resolve; });
  let releaseSession!: () => void;
  if (boundary === "session") {
    getStore("owner").chats[0].backendSessionId = null;
    const pending = new Promise<void>(resolve => { releaseSession = resolve; });
    runtime.sdk.createRuntimeSession.mockImplementationOnce(async () => {
      entered(); await pending; return session;
    });
  } else {
    runtime.sdk.createRun.mockImplementationOnce(async (_request, init) => {
      entered();
      return new Promise((_, reject) => {
        init!.signal!.addEventListener("abort", () => reject(init!.signal!.reason), { once: true });
      });
    });
  }
  vi.useFakeTimers();
  try {
    const sending = POSTMessage({ json: async () => ({ content: "new request" }) } as never,
      { params: Promise.resolve({ chatId: "session" }) });
    await admitting;
    await vi.advanceTimersByTimeAsync(30_001);
    if (boundary === "session") releaseSession();
    const response = await sending;
    expect(response.status).toBe(200);
    expect((await response.json()).assistantMessage).toMatchObject({ status: "failed" });
    expect(getChat("owner", "session")?.activeRun).toBeUndefined();
    expect(getChat("owner", "session")?.messages.at(-1)?.status).toBe("failed");
    expect(runtime.fetchResponse).not.toHaveBeenCalled();
    expect(runtime.sdk.createRun).toHaveBeenCalledTimes(boundary === "session" ? 0 : 1);
  } finally {
    vi.useRealTimers();
  }
});

it.each(["waiting", "blocked"].flatMap(status => ["detail", "directory"].map(refresh => ({ status, refresh }))))(
  "resumes a $status parser after a terminal $refresh poll", async ({ status, refresh }) => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  runtime.fetchResponse.mockResolvedValueOnce(new Response([
    { type: "run_started", run_id: "run", index: 0 },
    { type: "text_delta", content: "partial", index: 1 },
    { type: status === "waiting" ? "run_waiting" : "run_blocked", run_id: "run", waiting_for: "tool_approval", index: 2 },
  ].map(event => `data: ${JSON.stringify(event)}\n\n`).join(""), {
    headers: { "x-astra-agent-interaction-api-major": "3" },
  }));
  await (await stream()).text();
  expect(getChat("owner", "session")?.activeRun).toMatchObject({ status, nextEventIndex: 3 });
  const completed = conversation("run", "completed");
  completed.items.push({ kind: "raw", session_id: "session", item_seq: 2, run_id: "run", role: "assistant", content: "partial final" });
  runtime.sdk.getSessionConversation.mockResolvedValue(completed);
  runtime.sdk.listRuns.mockResolvedValue({ runs: [{ runId: "run", sessionId: "session", parentRunId: null, depth: 0, status: "completed" }] });
  if (refresh === "detail") await getChatHydrated("owner", "session");
  else await listChats("owner", {});
  expect(getChat("owner", "session")?.activeRun).toMatchObject({ status, nextEventIndex: 3 });
  runtime.fetchResponse.mockResolvedValueOnce(new Response(
    'data: {"type":"run_resumed","run_id":"run","index":3}\n\n' +
    'data: {"type":"text_delta","content":" final","index":4}\n\n' +
    "data: {\"type\":\"run_finished\",\"run_id\":\"run\",\"status\":\"completed\",\"index\":5,\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
    { headers: { "x-astra-agent-interaction-api-major": "3" } },
  ));
  const resumed = await stream();
  expect(resumed.status).toBe(200);
  await resumed.text();
  expect(runtime.fetchResponse).toHaveBeenLastCalledWith("/chat/runs/run/stream?last_index=3", expect.anything());
  expect(runtime.sdk.createRun).not.toHaveBeenCalled();
  expect(getChat("owner", "session")?.messages.at(-1)).toMatchObject({ content: "partial final", status: "complete" });
  expect(getChat("owner", "session")?.activeRun).toBeUndefined();
});

it("retains a late admission acknowledgement after its deadline for stream recovery", async () => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("old", "completed"));
  await getChatHydrated("owner", "session");
  getStore("owner").chats[0].model = "offering";
  let release!: () => void;
  let entered!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  const admitting = new Promise<void>(resolve => { entered = resolve; });
  runtime.sdk.createRun.mockImplementationOnce(async () => {
    entered(); await pending;
    return { runId: "run", sessionId: "session", status: "running" };
  });
  vi.useFakeTimers();
  try {
    const sending = POSTMessage({ json: async () => ({ content: "new request" }) } as never,
      { params: Promise.resolve({ chatId: "session" }) });
    await admitting;
    await vi.advanceTimersByTimeAsync(30_001);
    release();
    expect((await sending).status).toBe(502);
    expect(runtime.fetchResponse).not.toHaveBeenCalled();
    expect(getChat("owner", "session")?.activeRun).toMatchObject({ runId: "run", nextEventIndex: 0 });
    await (await stream()).text();
    expect(runtime.sdk.createRun).toHaveBeenCalledTimes(1);
    expect(getChat("owner", "session")?.messages.at(-1)).toMatchObject({ content: "recovered answer", status: "complete" });
    expect(getChat("owner", "session")?.activeRun).toBeUndefined();
  } finally {
    vi.useRealTimers();
  }
});

it("publishes a terminal answer immediately when a paused parser cannot auto-attach", async () => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  runtime.fetchResponse.mockResolvedValueOnce(new Response(
    'data: {"type":"text_delta","content":"partial","index":0}\n\n' +
    'data: {"type":"run_paused","run_id":"run","index":1}\n\n',
    { headers: { "x-astra-agent-interaction-api-major": "3" } },
  ));
  await (await stream()).text();
  expect(getChat("owner", "session")?.activeRun?.status).toBe("paused");
  const completed = conversation("run", "completed");
  completed.items.push({ kind: "raw", session_id: "session", item_seq: 2, run_id: "run", role: "assistant", content: "final answer" });
  runtime.sdk.getSessionConversation.mockResolvedValue(completed);
  const detail = await getChatHydrated("owner", "session");
  expect(detail?.activeRun).toBeUndefined();
  expect(detail?.messages.at(-1)).toMatchObject({ content: "final answer", status: "complete" });
});

// Independent review counterexample: a real mutation must survive an older read.
it("preserves a model selection completed while detail recovery was reading", async () => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  let resolveRead!: (value: RuntimeConversationResponse) => void;
  runtime.sdk.getSessionConversation.mockImplementationOnce(() => new Promise(resolve => { resolveRead = resolve; }));
  const reading = getChatHydrated("owner", "session");
  await vi.waitFor(() => expect(resolveRead).toBeDefined());
  const sdk = runtime.sdk as typeof runtime.sdk & { updateRuntimeSession: ReturnType<typeof vi.fn> };
  sdk.updateRuntimeSession = vi.fn().mockResolvedValue(session);
  await updateChatModel("owner", "session", "new-offering");
  expect(getChat("owner", "session")?.chat.model).toBe("new-offering");
  const old = conversation();
  old.session = { ...old.session, metadata: { source: "web_v1", current_model: "old-offering" } };
  resolveRead(old);
  await reading;
  expect(getChat("owner", "session")?.chat.model).toBe("new-offering");
});

it("preserves a completed workspace selection while an older detail snapshot returns", async () => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("old", "completed"));
  await getChatHydrated("owner", "session");
  let resolveRead!: (value: RuntimeConversationResponse) => void;
  runtime.sdk.getSessionConversation.mockImplementationOnce(() => new Promise(resolve => { resolveRead = resolve; }));
  const reading = getChatHydrated("owner", "session");
  await vi.waitFor(() => expect(resolveRead).toBeDefined());
  const sdk = runtime.sdk as typeof runtime.sdk & { updateRuntimeSession: ReturnType<typeof vi.fn> };
  sdk.updateRuntimeSession = vi.fn().mockResolvedValue(session);
  const selected = { kind: "edge_workspace" as const, edgeAgentId: "new-edge", cwd: "/workspace/new" };
  await updateChatWorkspaceSelection("owner", "session", selected);
  expect(getChat("owner", "session")?.workspaceSelection).toMatchObject(selected);
  const old = conversation("old", "completed");
  old.session = { ...old.session, metadata: { source: "web_v1", workspace_selection:
    { kind: "edge_workspace", edgeAgentId: "old-edge", cwd: "/workspace/old" } } };
  resolveRead(old);
  await reading;
  const edgeRuntime = runtime as typeof runtime & { get: ReturnType<typeof vi.fn> };
  edgeRuntime.get = vi.fn().mockResolvedValue({ edges: [
    { edge_agent_id: "new-edge", workspace_dir: "/workspace/new" },
    { edge_agent_id: "old-edge", workspace_dir: "/workspace/old" },
  ] });
  const response = await POSTStream(new Request("http://web.test/api/chats/session/stream", { method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ content: "create a file in the selected workspace", options: { model: "offering" } }) }) as never,
    { params: Promise.resolve({ chatId: "session" }) });
  expect(response.status).toBe(200);
  await response.text();
  const requests = runtime.fetchResponse.mock.calls as unknown as Array<[string, { json?: { workspace_binding?: { root?: string } } }]>;
  const start = requests.find(([path]) => path === "/chat/stream");
  expect(start?.[1].json?.workspace_binding?.root).toBe("/workspace/new");
});

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: Error) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}
function metadataWriter(runtime: ReturnType<typeof setup>) {
  const sdk = runtime.sdk as typeof runtime.sdk & { updateRuntimeSession: ReturnType<typeof vi.fn> };
  sdk.updateRuntimeSession = vi.fn().mockResolvedValue(session);
  return sdk.updateRuntimeSession;
}

function chooseWorkspace(workspaceSelection: object | null) {
  return PATCHDetail(new Request("http://web.test/api/chats/session", {
    method: "PATCH", body: JSON.stringify({ workspaceSelection }),
  }) as never, { params: Promise.resolve({ chatId: "session" }) });
}

it.each(["model", "workspace"])("drops a cancelled cold %s save before it can overwrite a newer choice", async field => {
  const runtime = setup();
  const reading = deferred<RuntimeConversationResponse>();
  runtime.sdk.getSessionConversation.mockReturnValueOnce(reading.promise).mockResolvedValue(conversation("old", "completed"));
  const writer = metadataWriter(runtime);
  const abort = new AbortController();
  const patch = (body: object, signal?: AbortSignal) => PATCHDetail(new Request("http://web.test/api/chats/session", {
    method: "PATCH", body: JSON.stringify(body), signal,
  }) as never, { params: Promise.resolve({ chatId: "session" }) });

  const first = patch(field === "model" ? { model: "old" } : { workspaceSelection: { kind: "server_sandbox" } }, abort.signal);
  await vi.waitFor(() => expect(runtime.sdk.getSessionConversation).toHaveBeenCalledOnce());
  abort.abort();
  const next = await patch(field === "model" ? { model: "new" } : { workspaceSelection: null });
  expect(next.status).toBe(200);
  reading.resolve(conversation("old", "completed"));
  expect((await first).status).toBe(408);
  expect(writer.mock.calls.map(([, body]) => body.metadata_patch)).toEqual([
    field === "model" ? { current_model: "new" } : { workspace_selection: null },
  ]);
});

it("uses one deadline through authentication, lookup and Edge verification even if the Edge reply arrives late", async () => {
  const runtime = setup();
  const writer = metadataWriter(runtime);
  const expired = new AbortController();
  const timeout = vi.spyOn(AbortSignal, "timeout").mockReturnValueOnce(expired.signal);
  const lookup = deferred<{ edges: { edge_agent_id: string; workspace_dir: string }[] }>();
  const get = vi.fn().mockReturnValueOnce(lookup.promise);
  Object.assign(runtime, { get });
  try {
    const pending = chooseWorkspace({ kind: "edge_workspace", edgeAgentId: "edge", cwd: "/project" });
    await vi.waitFor(() => expect(get).toHaveBeenCalledOnce());
    const signal = vi.mocked(requireRuntimeUser).mock.lastCall![0]!.signal;
    expect(runtime.sdk.getSessionConversation.mock.lastCall?.at(-1)).toEqual({ signal });
    expect(get.mock.lastCall![1].signal).toBe(signal);
    expired.abort(new DOMException("Expired", "TimeoutError"));
    lookup.resolve({ edges: [{ edge_agent_id: "edge", workspace_dir: "/project" }] });
    expect((await pending).status).toBe(504);
    expect(writer).not.toHaveBeenCalled();
  } finally {
    timeout.mockRestore();
  }
});

it("orders a Web clear behind an earlier Edge check and restores the final choice", async () => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  const lookup = deferred<{ edges: { edge_agent_id: string; workspace_dir: string }[] }>();
  const get = vi.fn().mockReturnValueOnce(lookup.promise);
  Object.assign(runtime, { get });
  const writer = metadataWriter(runtime);
  const first = chooseWorkspace({ kind: "edge_workspace", edgeAgentId: "edge", cwd: "/project", authority: "read_only" });
  await vi.waitFor(() => expect(get).toHaveBeenCalledOnce());
  const clear = chooseWorkspace(null);
  // Let both PATCH handlers reach the write boundary while Edge is still unresolved.
  await new Promise<void>(resolve => setImmediate(resolve));
  expect(writer).not.toHaveBeenCalled();
  lookup.resolve({ edges: [{ edge_agent_id: "edge", workspace_dir: "/project" }] });
  expect((await first).status).toBe(200);
  expect((await clear).status).toBe(200);
  const writes = writer.mock.calls.map(([, body]) => body.metadata_patch.workspace_selection);
  expect(writes).toEqual([expect.objectContaining({ kind: "edge_workspace", authority: "read_only" }), null]);
  expect(getChat("owner", "session")?.workspaceSelectionExplicit).toBe(false);

  // Runtime removes the key on clear. A warm reader must forget the saved Edge too.
  const saved = conversation();
  saved.session = { ...session, metadata: { ...session.metadata, workspace_selection: writes[0] } };
  runtime.sdk.getSessionConversation.mockResolvedValueOnce(saved);
  expect((await getChatHydrated("owner", "session"))?.workspaceSelection?.authority).toBe("read_only");
  expect((await getChatHydrated("owner", "session"))?.workspaceSelectionExplicit).toBe(false);
});

it.each([true, false])("uses the opened run for follow-ups during an unconfirmed Edge switch (Edge=%s)", async useEdge => {
  const runtime = setup();
  const edge = { kind: "edge_workspace", edgeAgentId: "edge", cwd: "/home/test/app", authority: "read_only" };
  const workspace = useEdge ? edge : null;
  const saved = conversation("old", "completed");
  if (!useEdge) saved.session = { ...session, metadata: { ...session.metadata, workspace_selection: edge } };
  runtime.sdk.getSessionConversation.mockResolvedValue(saved);
  Object.assign(runtime, { get: vi.fn().mockResolvedValue({ edges: [{ edge_agent_id: "edge", workspace_dir: edge.cwd }] }) });
  await getChatHydrated("owner", "session");
  const write = deferred<typeof session>();
  const writer = metadataWriter(runtime).mockReturnValueOnce(write.promise);
  const saving = chooseWorkspace(workspace);
  await vi.waitFor(() => expect(writer).toHaveBeenCalledOnce());

  let stream!: ReadableStreamDefaultController<Uint8Array>;
  runtime.fetchResponse.mockResolvedValueOnce(new Response(new ReadableStream<Uint8Array>({
    start(controller) { stream = controller; },
  }), { headers: { "x-astra-agent-interaction-api-major": "3" } }));
  const context = { params: Promise.resolve({ chatId: "session" }) };
  const response = await POSTStream(new Request("http://web.test/api/chats/session/stream", {
    method: "POST", body: JSON.stringify({ content: "summarize", workspace, options: { model: "offering" } }),
  }) as never, context);
  expect(response.status).toBe(200);
  const reading = response.text();
  stream.enqueue(new TextEncoder().encode('data: {"type":"run_started","run_id":"run","index":0}\n\n'));
  await vi.waitFor(() => expect(getChat("owner", "session")?.activeRun?.runId).toBe("run"));
  expect(runtime.fetchResponse).toHaveBeenCalledWith("/chat/stream", expect.objectContaining({
    json: expect.objectContaining({
      workspace_binding: expect.objectContaining(useEdge
        ? { kind: "edge_workspace", root: edge.cwd, authority: "read_only" }
        : { kind: "none", authority: "none" }),
      executor_binding: expect.objectContaining({ kind: useEdge ? "edge_agent" : "server_local" }),
    }),
  }));

  runtime.sdk.getSessionConversation.mockResolvedValue({ ...conversation(), session: saved.session });
  runtime.sdk.getRunStatus.mockResolvedValue({
    sessionId: "session", runId: "run", status: "running", eventsCount: 1,
    workspace: useEdge ? { kind: "edge_workspace", cwd: edge.cwd, authority: "read_only" } : { kind: "none" },
    executor: useEdge ? { kind: "edge_agent", executor_id: edge.edgeAgentId } : { kind: "server_local" },
  });
  const queued = await POSTInput(new Request("http://web.test/api/chats/session/input", {
    method: "POST", body: JSON.stringify({ sessionId: "session", runId: "run", content: "review /home/test/app/README.md" }),
  }) as never, context);
  write.resolve(session);
  stream.enqueue(new TextEncoder().encode('data: {"type":"run_finished","run_id":"run","status":"completed","index":1,"owner_generation":4}\n\n'));
  stream.close();
  await reading;
  expect((await saving).status).toBe(200);
  expect(writer).toHaveBeenCalledOnce();
  expect(queued.status).toBe(useEdge ? 200 : 409);
  expect(runtime.sdk.submitRunInput).toHaveBeenCalledTimes(useEdge ? 1 : 0);
});

it("commits an acknowledged model to the current shell after a reader replaces it", async () => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  const write = deferred<typeof session>();
  const writer = metadataWriter(runtime).mockReturnValueOnce(write.promise);
  const changing = updateChatModel("owner", "session", "acknowledged-model");
  await vi.waitFor(() => expect(writer).toHaveBeenCalledTimes(1));
  await getChatHydrated("owner", "session");
  write.resolve(session);
  await changing;
  expect(getChat("owner", "session")?.chat.model).toBe("acknowledged-model");
});

it("does not roll back a successful workspace selection when an older write fails", async () => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  const older = deferred<typeof session>();
  const writer = metadataWriter(runtime).mockReturnValueOnce(older.promise);
  const first = updateChatWorkspaceSelection("owner", "session", { kind: "edge_workspace", edgeAgentId: "older", cwd: "/older" });
  const failure = expect(first).rejects.toThrow("write failed");
  await vi.waitFor(() => expect(writer).toHaveBeenCalledTimes(1));
  expect(getChat("owner", "session")?.workspaceSelection).toBeUndefined();
  await updateChatWorkspaceSelection("owner", "session", { kind: "edge_workspace", edgeAgentId: "newer", cwd: "/newer" });
  older.reject(new Error("write failed"));
  await failure;
  expect(getChat("owner", "session")?.workspaceSelection).toMatchObject({ kind: "edge_workspace", cwd: "/newer" });
});

it.each(["delete", "rebind"])("does not publish an old metadata acknowledgement after %s", async action => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  const write = deferred<typeof session>();
  const writer = metadataWriter(runtime).mockReturnValue(write.promise);
  const project = createProject("owner", { name: "Target" });
  const moving = moveChat("owner", "session", project.id, runtime);
  const changing = updateChatModel("owner", "session", "obsolete");
  await vi.waitFor(() => expect(writer).toHaveBeenCalledTimes(2));
  if (action === "delete") await deleteChat("owner", "session");
  else getStore("owner").chats[0].backendSessionId = "replacement-session";
  write.resolve(session);
  expect(await changing).toBeNull();
  expect(await moving).toBeNull();
  expect(getChat("owner", "session")?.chat.projectId).not.toBe(project.id);
  expect(getChat("owner", "session")?.chat.model).not.toBe("obsolete");
});

it.each(["detail", "directory"])("fences %s metadata across an A-B-A commit and archive/project changes", async source => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  const read = deferred<RuntimeConversationResponse>();
  const directory = deferred<{ sessions: typeof session[] }>();
  metadataWriter(runtime);
  await updateChatModel("owner", "session", "A");
  if (source === "detail") runtime.sdk.getSessionConversation.mockReturnValueOnce(read.promise);
  else runtime.sdk.listRuntimeSessions.mockReturnValueOnce(directory.promise);
  const reading = source === "detail" ? getChatHydrated("owner", "session") : listChats("owner", {});
  await vi.waitFor(() => expect(source === "detail" ? runtime.sdk.getSessionConversation : runtime.sdk.listRuntimeSessions).toHaveBeenCalledTimes(2));
  await updateChatModel("owner", "session", "B");
  await updateChatModel("owner", "session", "A");
  await archiveChat("owner", "session", true);
  const project = createProject("owner", { name: "project" });
  await moveChat("owner", "session", project.id);
  const stale = conversation();
  stale.session = { ...session, metadata: { source: "web_v1", current_model: "stale" } };
  read.resolve(stale);
  directory.resolve({ sessions: [stale.session as typeof session] });
  await reading;
  const chat = getChat("owner", "session")!.chat;
  expect(chat.model).toBe("A");
  expect(chat.archivedAt).toBeTruthy();
  expect(chat.projectId).toBe(project.id);
});

it("keeps a warm parser on an explicitly omitted history and cold-loads a successor", async () => {
  const runtime = setup();
  await getChatHydrated("owner", "session");
  const before = getChat("owner", "session")!.messages;
  runtime.sdk.getSessionConversation.mockResolvedValueOnce({ ...conversation(), history_loaded: false, items: [], raw_page: null, truncated: null });
  expect((await getChatHydrated("owner", "session"))?.messages).toBe(before);
  runtime.sdk.getSessionConversation.mockResolvedValueOnce(conversation("successor", "failed", "new accepted input"));
  expect((await getChatHydrated("owner", "session"))?.messages.map(item => item.content)).toEqual(["new accepted input", "Astra run failed."]);
});

it("binds the current shell after Session creation overlaps a metadata commit and reuses it on the next POST", async () => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("old", "completed"));
  await getChatHydrated("owner", "session");
  getStore("owner").chats[0].backendSessionId = null;
  await updateChatModel("owner", "session", "saved-before-creation");
  const creation = deferred<typeof session>();
  runtime.sdk.createRuntimeSession.mockReturnValueOnce(creation.promise);
  const creating = ensureChatBackendSession("owner", "session", { model: "offering" });
  await vi.waitFor(() => expect(runtime.sdk.createRuntimeSession).toHaveBeenCalledTimes(1));
  expect(runtime.sdk.createRuntimeSession).toHaveBeenCalledWith(expect.objectContaining({
    metadata: expect.objectContaining({ initial_model: "offering", current_model: "saved-before-creation" }),
  }));
  const project = createProject("owner", { name: "new project" });
  const writer = metadataWriter(runtime);
  const moving = moveChat("owner", "session", project.id);
  const workspace = { kind: "server_sandbox", authority: "read_only" } as const;
  const selecting = updateChatWorkspaceSelection("owner", "session", workspace);
  const switching = updateChatModel("owner", "session", "next-offering");
  expect(writer).not.toHaveBeenCalled();
  creation.resolve(session);
  await Promise.all([moving, selecting, switching]);
  expect(writer).toHaveBeenCalledTimes(3);
  expect(writer.mock.calls.map(call => call.slice(0, 2))).toEqual(expect.arrayContaining([
    ["session", { metadata_patch: { project_id: project.id } }],
    ["session", { metadata_patch: { workspace_selection: workspace } }],
    ["session", { metadata_patch: { current_model: "next-offering" } }],
  ]));
  expect(getChat("owner", "session")?.chat.model).toBe("next-offering");
  expect(getChat("owner", "session")?.workspaceSelection).toEqual(workspace);
  expect(await creating).toBe("session");
  expect(getChat("owner", "session")?.session?.backendSessionId).toBe("session");
  expect(getChat("owner", "session")?.chat.projectId).toBe(project.id);
  expect(await ensureChatBackendSession("owner", "session", { model: "offering" })).toBe("session");
  const response = await POSTStream(new Request("http://web.test/api/chats/session/stream", {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ content: "hello again", options: { model: "offering" } }),
  }) as never, { params: Promise.resolve({ chatId: "session" }) });
  expect(response.status).toBe(200);
  await response.text();
  expect(runtime.sdk.createRuntimeSession).toHaveBeenCalledTimes(1);
  expect(runtime.fetchResponse).toHaveBeenCalledWith("/chat/stream", expect.objectContaining({
    json: expect.objectContaining({ session_id: "session", model_selection: { offering_id: "offering" } }),
  }));
  expect(getChat("owner", "session")?.chat.model).toBe("next-offering");
  expect(getChat("owner", "session")?.workspaceSelection).toEqual(workspace);
});

it.each(["running", "completed"])("fences a missing Session across A-B-A metadata commits (%s)", async status => {
  const runtime = setup();
  runtime.sdk.getSessionConversation.mockResolvedValue(conversation("run", status));
  await getChatHydrated("owner", "session");
  metadataWriter(runtime);
  await updateChatModel("owner", "session", "A");
  const read = deferred<RuntimeConversationResponse>();
  runtime.sdk.getSessionConversation.mockReturnValueOnce(read.promise);
  const reading = getChatHydrated("owner", "session");
  await vi.waitFor(() => expect(runtime.sdk.getSessionConversation).toHaveBeenCalledTimes(2));
  await updateChatModel("owner", "session", "B");
  await updateChatModel("owner", "session", "A");
  read.reject(new AstraApiError(404, "Old Session snapshot was missing", "/sessions/session/transcript", "session_not_found"));
  expect((await reading)?.chat.model).toBe("A");
  expect(getChat("owner", "session")?.chat.model).toBe("A");
});

it("uses the admitted client throughout chat detail hydration", async () => {
  const runtime = setup();
  vi.mocked(getRuntimeClient).mockClear().mockRejectedValue(new Error("unexpected second authentication"));
  vi.mocked(requireRuntimeClient).mockClear().mockRejectedValue(new Error("unexpected second authentication"));
  const response = await readChatDetail();
  expect(response.status).toBe(200);
  expect((await response.json()).messages[0].content).toBe("original request");
  expect(runtime.sdk.getSessionConversation).toHaveBeenCalled();
  expect(getRuntimeClient).not.toHaveBeenCalled();
  expect(requireRuntimeClient).not.toHaveBeenCalled();
});

it("preserves an authentication outage when opening an existing stream", async () => {
  setup();
  vi.mocked(requireRuntimeUser).mockResolvedValue({ user: null, client: null,
    response: new Response(JSON.stringify({ error: "service unavailable" }), { status: 503 }) } as never);
  const response = await stream();
  expect(response.status).toBe(503);
  expect(await response.json()).toEqual({ error: "service unavailable" });
});

it("uses the admitted client to cancel and reconcile a completed Stop", async () => {
  const runtime = setup();
  const first = await getChatHydrated("owner", "session");
  runtime.sdk.cancelRun.mockResolvedValue({});
  runtime.sdk.getRunStatus.mockResolvedValue({ runId: "run", sessionId: "session", status: "cancelled", eventsCount: 4 });
  vi.mocked(getRuntimeClient).mockClear().mockRejectedValue(new Error("unexpected second authentication"));
  vi.mocked(requireRuntimeClient).mockClear().mockRejectedValue(new Error("unexpected second authentication"));
  const result = await stopActiveRun("owner", "session", {
    sessionId: "session", runId: "run", assistantMessageId: first!.activeRun!.assistantMessageId!,
  }, { skipSync: true, client: runtime });
  expect(result?.cancelPending).toBe(false);
  expect(runtime.sdk.cancelRun).toHaveBeenCalledWith("run");
  expect(runtime.sdk.getRunStatus).toHaveBeenCalledWith("run");
  expect(getRuntimeClient).not.toHaveBeenCalled();
  expect(requireRuntimeClient).not.toHaveBeenCalled();
});

it("clears multiple archived chats without resolving the admitted session again", async () => {
  const runtime = setup();
  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions: [
    { ...session, session_id: "archived-a", status: "archived" },
    { ...session, session_id: "archived-b", status: "archived" },
  ] });
  runtime.sdk.listRuns.mockResolvedValue({ runs: [] });
  vi.mocked(getRuntimeClient).mockClear().mockRejectedValue(new Error("unexpected second authentication"));
  vi.mocked(requireRuntimeClient).mockClear().mockRejectedValue(new Error("unexpected second authentication"));
  const response = await DELETEArchived({ nextUrl: new URL("http://web.test/api/chats?archived=true") } as never);
  expect(response.status).toBe(200);
  expect(await response.json()).toEqual({ deleted: 2 });
  expect(runtime.sdk.deleteSession.mock.calls.map(call => call[0]).sort()).toEqual(["archived-a", "archived-b"]);
  expect(getRuntimeClient).not.toHaveBeenCalled();
  expect(requireRuntimeClient).not.toHaveBeenCalled();
});

it.each(["restore", "rebind"])("rechecks queued archived chats before deleting them after a concurrent %s", async (change) => {
  const runtime = setup();
  const sessions = ["a", "b"].map(id => ({
    ...session, session_id: id, status: "archived", metadata: { source: "web_v1", web_chat_id: `web-${id}` },
  }));
  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions });
  runtime.sdk.listRuns.mockResolvedValue({ runs: [] });
  const first = deferred<void>();
  runtime.sdk.deleteSession.mockReturnValueOnce(first.promise);
  const clearing = DELETEArchived({ nextUrl: new URL("http://web.test/api/chats?archived=true") } as never);
  await vi.waitFor(() => expect(runtime.sdk.deleteSession).toHaveBeenCalledExactlyOnceWith("a"));

  if (change === "restore") {
    const update = metadataWriter(runtime);
    const response = await PATCHDetail({ json: async () => ({ archived: false }) } as never,
      { params: Promise.resolve({ chatId: "web-b" }) });
    expect(response.status).toBe(200);
    expect(update).toHaveBeenCalledExactlyOnceWith("b", { status: "active" }, { signal: expect.any(AbortSignal) });
  } else {
    runtime.sdk.listRuntimeSessions.mockResolvedValue({
      sessions: sessions.map(item => ({ ...item, session_id: `next-${item.session_id}` })),
    });
    await listChats("owner", { archived: true }, runtime);
    expect(getChat("owner", "web-b")?.session?.backendSessionId).toBe("next-b");
  }

  first.resolve();
  const response = await clearing;
  expect(response.status).toBe(200);
  expect(await response.json()).toEqual({ deleted: 1 });
  expect(runtime.sdk.deleteSession).toHaveBeenCalledExactlyOnceWith("a");
  if (change === "restore") {
    expect(getChat("owner", "web-a")).toBeNull();
    expect(getChat("owner", "web-b")?.chat.archivedAt).toBeNull();
  } else {
    expect(getChat("owner", "web-a")?.session?.backendSessionId).toBe("next-a");
    expect(getChat("owner", "web-b")?.session?.backendSessionId).toBe("next-b");
  }
});

it("keeps only the unconfirmed archive entries when a later delete fails", async () => {
  const runtime = setup();
  const sessions = ["a", "b", "c"].map(id => ({
    ...session, session_id: id, status: "archived", metadata: { source: "web_v1", web_chat_id: `web-${id}` },
  }));
  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions });
  runtime.sdk.listRuns.mockResolvedValue({ runs: [] });
  runtime.sdk.deleteSession.mockResolvedValueOnce(undefined).mockRejectedValueOnce(new Error("offline"));
  const response = await DELETEArchived({ nextUrl: new URL("http://web.test/api/chats?archived=true") } as never);
  expect(response.ok).toBe(false);
  expect(runtime.sdk.deleteSession.mock.calls.map(([id]) => id)).toEqual(["a", "b"]);
  expect(getChat("owner", "web-a")).toBeNull();
  expect(getChat("owner", "web-b")?.chat.archivedAt).toBeTruthy();
  expect(getChat("owner", "web-c")?.chat.archivedAt).toBeTruthy();
});

it("preserves a new session bound to the same chat during a single deletion", async () => {
  const runtime = setup();
  const row = { ...session, session_id: "old", metadata: { source: "web_v1", web_chat_id: "chat" } };
  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions: [row] });
  runtime.sdk.listRuns.mockResolvedValue({ runs: [] });
  await listChats("owner", {}, runtime);
  const pending = deferred<void>();
  runtime.sdk.deleteSession.mockReturnValueOnce(pending.promise);
  const deleting = deleteChat("owner", "chat", runtime);
  await vi.waitFor(() => expect(runtime.sdk.deleteSession).toHaveBeenCalledExactlyOnceWith("old"));

  runtime.sdk.listRuntimeSessions.mockResolvedValue({ sessions: [{ ...row, session_id: "new" }] });
  await listChats("owner", {}, runtime);
  pending.resolve();
  await expect(deleting).resolves.toBe(true);
  expect(getChat("owner", "chat")?.session?.backendSessionId).toBe("new");
});

it("keeps moves and removals across project and sidebar reads using the actual session binding", async () => {
  const runtime = setup();
  const metadata: Record<string, unknown> = { ...session.metadata, web_chat_id: "web-chat" };
  const row = { ...session, title: "Chat", metadata };
  runtime.sdk.listRuntimeSessions.mockImplementation(async ({ sessionStatus }) =>
    ({ sessions: sessionStatus === "archived" ? [] : [row] }));
  const write = metadataWriter(runtime).mockImplementation(async (_, { metadata_patch }) => {
    Object.assign(metadata, metadata_patch);
    return row;
  });
  const project = createProject("owner", { name: "Target" });
  await listChats("owner", {}, runtime);
  for (const projectId of [project.id, null]) {
    const response = await PATCHDetail({ json: async () => ({ projectId }) } as never,
      { params: Promise.resolve({ chatId: "web-chat" }) });
    expect(response.status).toBe(200);
    expect(write.mock.lastCall?.slice(0, 2)).toEqual(["session", { metadata_patch: { project_id: projectId } }]);
    const detail = await getProjectHydrated("owner", project.id, runtime);
    expect(detail?.chats.map(chat => chat.id)).toEqual(projectId ? ["web-chat"] : []);
    const sidebar = await getSidebar("owner", runtime);
    const link = projectId ? sidebar.recentProjectGroups[0]?.chats[0] : sidebar.recentOtherChats[0];
    expect(link?.href).toBe(projectId ? `/projects/${projectId}/chats/web-chat` : "/chats/web-chat");
  }
});

it("does not publish a move when the session write fails", async () => {
  const runtime = setup();
  await listChats("owner", {}, runtime);
  const project = createProject("owner", { name: "Target" });
  metadataWriter(runtime).mockRejectedValueOnce(new Error("offline"));
  const response = await PATCHDetail({ json: async () => ({ projectId: project.id }) } as never,
    { params: Promise.resolve({ chatId: "session" }) });
  expect(response.status).toBe(502);
  expect(getChat("owner", "session")?.chat.projectId).toBeNull();
});
