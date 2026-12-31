import { AstraClient, AstraApiError, chatRequestToWire } from "../client";
import { PATH_SESSIONS } from "../paths";
import type { RuntimeSessionResumeResponse, SessionAuditSummary } from "../index";

// ─── Helpers ────────────────────────────────────────────────────────

function mockFetch(
  status: number,
  body: unknown = {},
  headers?: Record<string, string>,
) {
  return vi.fn().mockResolvedValue({
    ok: status >= 200 && status < 300,
    status,
    json: () => Promise.resolve(body),
    text: () =>
      Promise.resolve(typeof body === "string" ? body : JSON.stringify(body)),
    body: new Response(typeof body === "string" ? body : JSON.stringify(body)).body,
    headers: new Headers(headers),
  } as unknown as Response);
}

let originalFetch: typeof globalThis.fetch;

beforeEach(() => {
  originalFetch = globalThis.fetch;
});

afterEach(() => {
  globalThis.fetch = originalFetch;
});

function createClient(token = "test-access-token") {
  return new AstraClient({
    baseUrl: "http://localhost:8000",
    accessToken: token,
  });
}

// ─── Auth ─────────────────────────────────────────────────────────

describe("AstraClient — Auth", () => {
  test("login stores tokens and returns result", async () => {
    const authResult = {
      access_token: "new-at",
      refresh_token: "new-rt",
      token_type: "Bearer",
      expires_in: 3600,
    };
    globalThis.fetch = mockFetch(200, authResult);

    const client = createClient();
    const result = await client.login("alice", "pass");

    expect(result).toEqual(authResult);
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toBe("http://localhost:8000/auth/login");
    expect(JSON.parse(call[1].body)).toEqual({
      username: "alice",
      password: "pass",
    });
  });

  test("register stores tokens", async () => {
    const authResult = {
      access_token: "reg-at",
      refresh_token: "reg-rt",
      token_type: "Bearer",
      expires_in: 3600,
      user_id: "u2",
      username: "bob",
      email: "bob@users.local.astra",
    };
    globalThis.fetch = mockFetch(200, authResult);

    const client = createClient();
    const result = await client.register("bob", "pass");

    expect(result).toEqual(authResult);
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toBe("http://localhost:8000/auth/register");
    const regBody = JSON.parse(call[1].body);
    expect(regBody.username).toBe("bob");
    expect(regBody.password).toBe("pass");
    expect(regBody.email).toBe("bob@users.local.astra");
  });

  test("logout clears tokens", async () => {
    globalThis.fetch = mockFetch(200);

    const client = createClient("tok");
    client.setTokens("tok", "rt");
    await client.logout();

    // Next call should have no Authorization header
    globalThis.fetch = mockFetch(200, {
      user_id: "u1",
      username: "a",
      email: "a@b.c",
      display_name: null,
    });
    await client.getMe().catch(() => {});
    const headers = (globalThis.fetch as ReturnType<typeof vi.fn>).mock
      .calls[0][1].headers;
    expect(headers["Authorization"]).toBeUndefined();
  });

  test("getMe returns user info", async () => {
    const user = {
      user_id: "u1",
      username: "alice",
      email: "alice@example.com",
      display_name: null,
    };
    globalThis.fetch = mockFetch(200, user);

    const client = createClient();
    const result = await client.getMe();
    expect(result).toEqual(user);
  });
});

// ─── Sessions ─────────────────────────────────────────────────────

describe("AstraClient — Sessions", () => {
  test("createSession", async () => {
    const raw = {
      session_id: "s1",
      user_id: "u1",
      agent_id: null,
      title: "T",
      status: "active",
      event_count: 0,
      created_at: "2025-01-01T00:00:00",
      updated_at: "2025-01-01T00:00:00",
      ended_at: null,
      metadata: {},
    };
    globalThis.fetch = mockFetch(200, raw);

    const result = await createClient().createSession();
    expect(result.sessionId).toBe("s1");
    expect(result.createdAt).toBe("2025-01-01T00:00:00");
  });

  test("createRuntimeSession returns raw runtime payload", async () => {
    const raw = {
      session_id: "s1",
      user_id: "u1",
      agent_id: null,
      title: "T",
      status: "active",
      event_count: 0,
      created_at: "2025-01-01T00:00:00",
      updated_at: "2025-01-01T00:00:00",
      ended_at: null,
      metadata: { source: "web_v1" },
    };
    globalThis.fetch = mockFetch(200, raw);

    const result = await createClient().createRuntimeSession({
      agent_id: null,
      title: "T",
      metadata: { source: "web_v1" },
    });
    expect(result.metadata?.source).toBe("web_v1");
    const body = JSON.parse(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].body,
    );
    expect(body.metadata.source).toBe("web_v1");
  });

  test("getSession", async () => {
    const raw = {
      session_id: "s2",
      user_id: "u1",
      agent_id: null,
      title: null,
      status: "active",
      event_count: 1,
      created_at: "2025-01-01T00:00:00",
      updated_at: null,
      ended_at: null,
      metadata: {},
    };
    globalThis.fetch = mockFetch(200, raw);

    const result = await createClient().getSession("s2");
    expect(result.sessionId).toBe("s2");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/sessions/s2");
  });

  test("getRuntimeSession returns raw metadata", async () => {
    globalThis.fetch = mockFetch(200, {
      session_id: "s2",
      user_id: "u1",
      agent_id: null,
      title: null,
      status: "active",
      event_count: 1,
      created_at: "2025-01-01T00:00:00",
      updated_at: null,
      ended_at: null,
      metadata: { current_model: "m1" },
    });

    const result = await createClient().getRuntimeSession("s2");
    expect(result.metadata?.current_model).toBe("m1");
  });

  test("listSessions", async () => {
    globalThis.fetch = mockFetch(200, {
      sessions: [],
      total: 0,
      limit: 50,
      next_cursor: null,
    });
    const result = await createClient().listSessions();
    expect(Array.isArray(result)).toBe(true);
  });

  test("listSessions follows both seek fields across equal activity times", async () => {
    const session = (session_id: string) => ({
      session_id,
      created_at: "2026-06-01T10:00:00",
      updated_at: "2026-06-29T08:00:00",
    });
    const updated_at = "2026-06-29T08:00:00.123456";
    const first = Array.from({ length: 50 }, (_, i) => session(String(99 - i)));
    const fetchPage = vi.fn()
      .mockResolvedValueOnce(Response.json({
        sessions: first, total: null, limit: 50,
        next_cursor: { updated_at, session_id: "50" },
      }))
      .mockResolvedValueOnce(Response.json({
        sessions: [session("49")], total: null, limit: 50, next_cursor: null,
      }));
    globalThis.fetch = fetchPage;

    const result = await createClient().listSessions();
    expect(result).toHaveLength(51);
    expect(result.map((s) => s.sessionId)).toEqual([...first.map((s) => s.session_id), "49"]);
    expect(result[50].lastActive).toBe("2026-06-29T08:00:00");
    expect(fetchPage).toHaveBeenCalledTimes(2);
    expect(fetchPage.mock.calls[0][0]).toBe("http://localhost:8000/sessions");
    const query = new URL(fetchPage.mock.calls[1][0]).searchParams;
    expect(query.get("after_updated_at")).toBe(updated_at);
    expect(query.get("after_session_id")).toBe("50");
  });

  test("listSessions rejects a cycle even if cursor keys change order", async () => {
    const updated_at = "2026-06-29T08:00:00.123456";
    const page = (next_cursor: object) => Response.json({
      sessions: [next_cursor], next_cursor,
    });
    const fetchPage = vi.fn()
      .mockResolvedValueOnce(page({ updated_at, session_id: "b" }))
      .mockResolvedValueOnce(page({ updated_at, session_id: "a" }))
      .mockResolvedValueOnce(page({ session_id: "b", updated_at }));
    globalThis.fetch = fetchPage;
    await expect(createClient().listSessions()).rejects.toThrow(/repeated session.*cursor/i);
    expect(fetchPage).toHaveBeenCalledTimes(3);
  });

  test.each([
    { sessions: [], next_cursor: { updated_at: "2026-06-29T08:00:00.123456", session_id: "s" } },
    { sessions: [{ session_id: "s" }], next_cursor: { session_id: "s" } },
    { sessions: [{ session_id: "s" }], next_cursor: { updated_at: "t", session_id: " " } },
  ])("listSessions rejects invalid continuation without restarting: %j", async (page) => {
    globalThis.fetch = mockFetch(200, page);
    await expect(createClient().listSessions()).rejects.toThrow(/invalid session.*cursor/i);
    expect(globalThis.fetch).toHaveBeenCalledTimes(1);
  });

  test("listSessions propagates a failed later page instead of returning a partial list", async () => {
    globalThis.fetch = vi.fn()
      .mockResolvedValueOnce(Response.json({
        sessions: [{ session_id: "s" }],
        next_cursor: { updated_at: "2026-06-29T08:00:00.123456", session_id: "s" },
      }))
      .mockResolvedValueOnce(new Response("Unavailable", { status: 503 }));
    await expect(createClient().listSessions()).rejects.toMatchObject({ status: 503 });
    expect(globalThis.fetch).toHaveBeenCalledTimes(2);
  });

  test("listRuntimeSessions preserves pagination envelope", async () => {
    globalThis.fetch = mockFetch(200, {
      sessions: [],
      total: null,
      limit: 2,
      next_cursor: {
        updated_at: "2026-06-29T08:00:00Z",
        session_id: "session-2",
      },
    });
    const result = await createClient().listRuntimeSessions({
      limit: 2,
      sessionStatus: "archived",
      excludeSessionStatus: "deleted",
      source: "web_v1",
      webChatId: "web-chat",
      cursor: {
        updated_at: "2026-06-29T08:00:00Z",
        session_id: "session-1",
      },
    });
    expect(result.total).toBeNull();
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock
      .calls[0][0] as string;
    expect(url).toContain("limit=2");
    expect(url).toContain("session_status=archived");
    expect(url).toContain("exclude_session_status=deleted");
    expect(url).toContain("source=web_v1");
    expect(url).toContain("web_chat_id=web-chat");
    expect(url).toContain("after_updated_at=2026-06-29T08%3A00%3A00Z");
    expect(url).toContain("after_session_id=session-1");
  });

  test("deleteSession", async () => {
    globalThis.fetch = mockFetch(204);
    await createClient().deleteSession("s3");
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toContain("/sessions/s3");
    expect(call[1].method).toBe("DELETE");
  });

  test.each([null, 0, 900])("getSessionAudit preserves cache evidence %s", async (cacheRead) => {
    const summary: SessionAuditSummary = {
      session_id: "s4",
      status: "closed",
      turn_count: 2,
      request_usage: {
        scope: "session_all_runs",
        request_count: 2,
        nonterminal_attempt_count: 0,
        fresh_input_tokens: { known_tokens: 10, observed_attempts: 2 },
        cache_read_tokens: { known_tokens: cacheRead, observed_attempts: cacheRead === null ? 0 : 2 },
        cache_creation_tokens: { known_tokens: 0, observed_attempts: 2 },
        output_tokens: { known_tokens: 20, observed_attempts: 2 },
      },
      cost: cacheRead === null
        ? { unavailable_reason: "historical_attempt_coverage_incomplete" }
        : { estimated_cost_usd: cacheRead === 0 ? 0 : 0.003 },
      tool_observation_scope: "partial_run_ledger_and_standalone_tool_events",
      tool_observations: 3,
      failure_marked_observations: 0,
      recorded_error_facts: 0,
      stall_count: 0,
      checkpoint_count: 0,
      compact_count: 0,
      execution_boundary_opened_count: 0,
      execution_boundary_committed_count: 0,
      execution_boundary_aborted_count: 0,
      approval_required_count: 0,
      approval_decision_count: 0,
      approval_timeout_count: 0,
      models_used: [],
      duration_secs: 1.5,
      created_at: "2025-01-01",
      ended_at: null,
    };
    globalThis.fetch = mockFetch(200, summary);
    const result = await createClient().getSessionAudit("s4");
    expect(result.session_id).toBe("s4");
    expect(result.turn_count).toBe(2);
    expect(result.request_usage).toEqual(summary.request_usage);
    expect(result.cost).toEqual(summary.cost);
  });
});

// ─── Runs ─────────────────────────────────────────────────────────

describe("AstraClient — Runs", () => {
  test("createRun", async () => {
    const chatResp = { session_id: "s1", run_id: "r1", status: "running" };
    globalThis.fetch = mockFetch(200, chatResp);

    const result = await createClient().createRun({
      message: "hello",
      modelSelection: { offeringId: "offer-test-model" },
    });
    expect(result.runId).toBe("r1");
    expect(result.sessionId).toBe("s1");
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toContain("/chat");
    expect(call[1].method).toBe("POST");
  });

  test("getRunStatus", async () => {
    const raw = {
      run_id: "r1",
      session_id: "s1",
      status: "completed",
      waiting_for: null,
      events_count: 5,
      workspace: {
        kind: "edge_workspace",
        display_name: "MacBook Pro",
        cwd: "/Users/test/project",
        authority: "read_write",
        fallback_policy: "disabled",
      },
      executor: {
        kind: "edge_agent",
        executor_id: "edge-1",
        display_name: "MacBook Pro",
        transport: "edge_ws",
        status: "online",
      },
      transport: "edge_ws",
      fallback_policy: "disabled",
    };
    globalThis.fetch = mockFetch(200, raw);

    const result = await createClient().getRunStatus("r1");
    expect(result.status).toBe("completed");
    expect(result.eventsCount).toBe(5);
    expect(result.workspace).toMatchObject({
      kind: "edge_workspace",
      cwd: "/Users/test/project",
    });
    expect(result.executor).toMatchObject({
      kind: "edge_agent",
      executor_id: "edge-1",
      transport: "edge_ws",
    });
    expect(result.transport).toBe("edge_ws");
    expect(result.fallbackPolicy).toBe("disabled");
  });

  test.each([null, false, "0", -1, 1.5, Number.MAX_SAFE_INTEGER + 1])(
    "getRunStatus rejects an invalid event count (%j)",
    async events_count => {
      globalThis.fetch = mockFetch(200, { run_id: "r1", status: "completed", events_count });
      await expect(createClient().getRunStatus("r1")).rejects.toThrow("Invalid Run event watermark");
    },
  );

  test("listRuns rejects malformed event counts after a valid empty run", async () => {
    const empty = { run_id: "r1", session_id: "s1", status: "completed", events_count: 0 };
    globalThis.fetch = mockFetch(200, { runs: [empty], limit: 10 });
    expect((await createClient().listRuns()).runs[0].eventsCount).toBe(0);
    globalThis.fetch = mockFetch(200, {
      runs: [empty, { ...empty, run_id: "r2", events_count: [] }], limit: 10,
    });
    await expect(createClient().listRuns()).rejects.toThrow("Invalid Run event watermark");
  });

  test.each([
    ["paused", "  ", "user_resume"],
    ["paused", " Waiting: user_intervention ", "user_intervention"],
    ["running", "waiting:", undefined],
  ])("normalizes %s waiting reason %j on poll and list", async (status, waiting_for, expected) => {
    const run = { run_id: "r1", session_id: "s1", status, waiting_for, events_count: 1 };
    const client = createClient();
    globalThis.fetch = mockFetch(200, run);
    expect((await client.getRunStatus("r1")).waitingFor).toBe(expected);
    globalThis.fetch = mockFetch(200, { runs: [run], limit: 10 });
    expect((await client.listRuns()).runs[0]?.waitingFor).toBe(expected);
  });

  test("getRunStatus normalizes blocked execution-boundary state", async () => {
    globalThis.fetch = mockFetch(200, {
      run_id: "r-blocked",
      session_id: "s1",
      status: "blocked",
      waiting_for: " Waiting: workspace_executor_unavailable ",
      events_count: 7,
      workspace: {
        kind: "git_checkout",
        display_name: "Cloud checkout",
        cwd: "/checkout/repo",
        authority: "read_only",
        fallback_policy: "disabled",
      },
      executor: {
        kind: "orchestrator_managed",
        executor_id: "orchestrator-managed",
        display_name: "Orchestrator-managed executor",
        transport: "sandbox_resident_agent",
        status: "degraded",
      },
      transport: "sandbox_resident_agent",
      fallback_policy: "disabled",
    });

    const result = await createClient().getRunStatus("r-blocked");
    expect(result.status).toBe("blocked");
    expect(result.waitingFor).toBe("workspace_executor_unavailable");
    expect(result.workspace?.kind).toBe("git_checkout");
    expect(result.executor?.status).toBe("degraded");
    expect(result.transport).toBe("sandbox_resident_agent");
    expect(result.fallbackPolicy).toBe("disabled");
  });

  test("cancelRun", async () => {
    globalThis.fetch = mockFetch(200, { run_id: "r1", status: "cancelled", execution_settled: true, context_not_saved: true });
    expect(await createClient().cancelRun("r1")).toEqual({ runId: "r1", status: "cancelled", executionSettled: true, contextNotSaved: true });
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/chat/runs/r1");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].method,
    ).toBe("DELETE");
  });

  test.each([
    [{ run_id: "other", status: "cancelled", execution_settled: true }, null],
    [{ run_id: "r1", status: "cancelled", execution_settled: true, context_not_saved: "false" }, null],
    ["invalid json", null],
    [{ run_id: "r1", status: "cancelled", execution_settled: true, context_not_saved: false },
      { runId: "r1", status: "cancelled", executionSettled: true, contextNotSaved: false }],
    [{ run_id: "r1", status: "cancellation_requested", execution_settled: false },
      { runId: "r1", status: "cancellation_requested", executionSettled: false }],
  ])("cancelRun preserves receipt uncertainty (%j)", async (wire, expected) => {
    globalThis.fetch = mockFetch(200, wire);
    expect(await createClient().cancelRun("r1")).toEqual(expected);
  });

  test("pauseRun", async () => {
    globalThis.fetch = mockFetch(200);
    await createClient().pauseRun("r1");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/chat/runs/r1/pause");
  });

  test("resumeRun", async () => {
    globalThis.fetch = mockFetch(200);
    await createClient().resumeRun("r1");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/chat/runs/r1/resume");
  });

  test("getRunEvents with startIndex", async () => {
    const sse =
      'data: {"type":"text_delta","content":"x"}\n\n' +
      'data: {"type":"turn_complete"}\n\ndata: [DONE]\n\n';
    globalThis.fetch = mockFetch(200, sse);

    const client = new AstraClient({
      baseUrl: "http://localhost:8000", pathPrefix: "/api", accessToken: "current-token",
      headers: { accept: "application/json", AUTHORIZATION: "Bearer stale-token", "X-Custom": "preserved" },
    });
    const events = await client.getRunEvents("r1", 5);
    expect(events).toHaveLength(2);
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toBe("http://localhost:8000/api/chat/runs/r1/stream?last_index=5&replay_only=true");
    const headers = new Headers((globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].headers);
    expect(headers.get("Accept")).toBe("text/event-stream");
    expect(headers.get("Authorization")).toBe("Bearer current-token");
    expect(headers.get("X-Custom")).toBe("preserved");
  });

  test("getRunEvents rejects a replay cut off before completion", async () => {
    globalThis.fetch = mockFetch(200, 'data: {"type":"text_delta","content":"partial"}\n\n');
    await expect(createClient().getRunEvents("r1")).rejects.toThrow("completion marker [DONE]");
  });

  test("replay uses an idle deadline and keeps the server's covered index", async () => {
    vi.useFakeTimers();
    try {
      const encoder = new TextEncoder();
      let writer!: ReadableStreamDefaultController<Uint8Array>;
      const fetch = vi.fn(async (_url, init?: RequestInit) => new Response(new ReadableStream<Uint8Array>({
        start(controller) {
          writer = controller;
          init?.signal?.addEventListener("abort", () => controller.error(init.signal?.reason), { once: true });
        },
      })));
      globalThis.fetch = fetch;
      const pending = createClient().getRunEventReplay("r1", 2);
      await vi.advanceTimersByTimeAsync(30_000);
      writer.enqueue(encoder.encode('data: {"type":"text_delta","index":4,"content":"a"}\n\n'));
      await vi.advanceTimersByTimeAsync(45_000);
      writer.enqueue(encoder.encode("id: 9\ndata: [DONE]\n\n"));
      await expect(pending).resolves.toEqual({
        nextEventIndex: 9,
        events: [{ type: "text_delta", index: 4, content: "a" }],
      });
      expect(fetch).toHaveBeenCalledTimes(1);

      const stalled = createClient().getRunEventReplay("r1", 9);
      const rejected = expect(stalled).rejects.toThrow("made no progress");
      await vi.advanceTimersByTimeAsync(30_000);
      writer.enqueue(encoder.encode(": keep-alive\n\ndata: {\"type\":"));
      await vi.advanceTimersByTimeAsync(30_000);
      await rejected;
    } finally {
      vi.useRealTimers();
    }
  });

  test.each(["abort", "idle"])("run replay releases a stalled header wait on %s", async reason => {
    vi.useFakeTimers();
    let respond!: (response: Response) => void;
    globalThis.fetch = vi.fn().mockReturnValue(new Promise<Response>(resolve => { respond = resolve; }));
    const caller = new AbortController();
    const rejected = vi.fn();
    const pending = createClient().getRunEvents("r1", 0, { signal: caller.signal }).catch(rejected);
    try {
      await vi.advanceTimersByTimeAsync(59_999);
      expect(rejected).not.toHaveBeenCalled();
      if (reason === "abort") caller.abort(new Error("left replay"));
      await vi.advanceTimersByTimeAsync(reason === "idle" ? 1 : 0);
      expect(rejected).toHaveBeenCalledOnce();
      expect(rejected.mock.calls[0][0].message).toContain(
        reason === "idle" ? "made no progress" : "left replay",
      );
      expect(vi.getTimerCount()).toBe(0);

      const cancel = vi.fn();
      respond(new Response(new ReadableStream({ cancel })));
      await vi.advanceTimersByTimeAsync(0);
      expect(cancel).toHaveBeenCalledOnce();
      expect(globalThis.fetch).toHaveBeenCalledOnce();
    } finally {
      respond(new Response(null));
      await pending;
      vi.useRealTimers();
    }
  });

  test("run replay skips a request already cancelled by its caller", async () => {
    globalThis.fetch = mockFetch(200, "data: [DONE]\n\n");
    const reason = new Error("left replay");
    const client = new AstraClient({ baseUrl: "http://localhost:8000" });
    await expect(client.getRunEventReplay("r1", 0, {
      signal: AbortSignal.abort(reason),
    })).rejects.toBe(reason);
    expect(globalThis.fetch).not.toHaveBeenCalled();
  });

  test.each([
    [200, "abort"], [200, "idle"], [429, "abort"], [429, "idle"],
  ] as const)("run replay releases a stalled HTTP %i body on %s", async (status, reason) => {
    vi.useFakeTimers();
    const source = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode("data: [DONE]"));
      },
    });
    const [body, other] = source.tee();
    globalThis.fetch = vi.fn().mockResolvedValue(new Response(body, { status }));
    const caller = new AbortController();
    const rejected = vi.fn();
    const pending = createClient().getRunEvents("r1", 0, { signal: caller.signal }).catch(rejected);
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(body.locked).toBe(true);
      if (reason === "abort") caller.abort(new Error("left replay"));
      await vi.advanceTimersByTimeAsync(reason === "idle" ? 60_000 : 0);
      expect(rejected).toHaveBeenCalledOnce();
      expect(rejected.mock.calls[0][0].message).toContain(
        reason === "idle" ? "made no progress" : "left replay",
      );
      expect(body.locked).toBe(false);
      expect(globalThis.fetch).toHaveBeenCalledOnce();
      await pending;
    } finally {
      void other.cancel();
      vi.useRealTimers();
    }
  });

  test("getRunEvents preserves structured API errors", async () => {
    globalThis.fetch = mockFetch(429, {
      detail: "Try later", code: "rate_limited", category: "capacity",
      retryable: true, action_hints: ["retry_later"],
    }, { "Content-Type": "application/json" });
    await expect(createClient().getRunEvents("r1")).rejects.toMatchObject({
      status: 429, body: "Try later", path: "/chat/runs/r1/stream?last_index=0&replay_only=true",
      code: "rate_limited", category: "capacity", retryable: true, actionHints: ["retry_later"],
    });
  });

  test("getSessionConversation preserves typed input identity and raw cursors", async () => {
    const body = { kind: "conversation", session: { session_id: "s1" },
      selected_root: { run_id: "r1", status: "failed" },
      items: [{ kind: "opening", id: "input:r1:source-1", run_id: "r1", content: " \n你好 ",
        source_event_id: "source-1", created_at: "2026-10-25T03:00:00.123456Z" }],
      history_loaded: true, raw_page: { next_before_seq: null, has_more: false }, truncated: false };
    globalThis.fetch = mockFetch(200, body);
    expect(await createClient().getSessionConversation("s1")).toEqual(body);
    expect((globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0]).toContain("/sessions/s1/transcript?scope=conversation&limit=200");
  });

  test("getSessionConversation sends the reusable continuation and preserves explicit history omission", async () => {
    const body = { kind: "conversation", session: { session_id: "s1" },
      selected_root: { run_id: "r1", status: "completed" },
      history_loaded: false, items: [], raw_page: null, truncated: null };
    globalThis.fetch = mockFetch(200, body);
    expect(await createClient().getSessionConversation("s1", 200, { runId: "r1", preserveTerminal: true })).toEqual(body);
    const url = new URL((globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0]);
    expect(url.searchParams.get("reuse_run_id")).toBe("r1");
    expect(url.searchParams.get("reuse_terminal")).toBe("true");
  });

  test("getRunProjection uses bounded projection endpoint", async () => {
    globalThis.fetch = mockFetch(200, {
      run_id: "r1",
      session_id: "s1",
      status: "running",
      workspace: {
        kind: "edge_workspace",
        display_name: "MacBook Pro",
        cwd: "/workspace/astra",
        authority: "read_write",
        fallback_policy: "disabled",
      },
      executor: {
        kind: "edge_agent",
        executor_id: "edge-1",
        display_name: "MacBook Pro",
        transport: "edge_ws",
        status: "online",
      },
      transport: "edge_ws",
      fallback_policy: "disabled",
      run_event_high_watermark: 7,
      total_prompt_tokens: 1,
      total_completion_tokens: 2,
      total_tool_calls: 3,
      recent_events: [
        { type: "tool_call_start", call_id: "call-1", tool: "bash" },
      ],
    });

    const projection = await createClient().getRunProjection("r1", {
      recentLimit: 25,
    });
    expect(projection.recent_events).toHaveLength(1);
    expect(projection.workspace?.kind).toBe("edge_workspace");
    expect(projection.workspace?.cwd).toBe("/workspace/astra");
    expect(projection.executor?.executor_id).toBe("edge-1");
    expect(projection.transport).toBe("edge_ws");
    expect(projection.fallback_policy).toBe("disabled");
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(url).toContain("/chat/runs/r1/projection");
    expect(url).toContain("recent_limit=25");
  });



  test("listRuns normalizes snake_case runs", async () => {
    globalThis.fetch = mockFetch(200, {
      runs: [
        {
          run_id: "r1",
          session_id: "s1",
          parent_run_id: "root-1",
          root_run_id: "root-1",
          depth: 1,
          status: "running",
          waiting_for: null,
          events_count: 3,
          workspace: {
            kind: "server_sandbox",
            display_name: "Server sandbox",
            cwd: "/tmp/astra-workspaces/s1",
            authority: "read_write",
            fallback_policy: "disabled",
          },
          executor: {
            kind: "server_local",
            executor_id: "server-local",
            display_name: "Server sandbox",
            transport: "server_local",
            status: "online",
          },
          transport: "server_local",
          fallback_policy: "disabled",
        },
      ],
      total: null,
      limit: 50,
      next_cursor: null,
    });
    const r = await createClient().listRuns();
    expect(r.runs[0].runId).toBe("r1");
    expect(r.runs[0].parentRunId).toBe("root-1");
    expect(r.runs[0].rootRunId).toBe("root-1");
    expect(r.runs[0].depth).toBe(1);
    expect(r.runs[0].eventsCount).toBe(3);
    expect(r.runs[0].workspace?.kind).toBe("server_sandbox");
    expect(r.runs[0].executor?.kind).toBe("server_local");
    expect(r.runs[0].transport).toBe("server_local");
    expect(r.runs[0].fallbackPolicy).toBe("disabled");
    expect(r.total).toBeNull();
    expect(r.nextCursor).toBeNull();
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(url).toContain("/runs");
  });

  test("listRuns sends seek cursor and preserves nullable total", async () => {
    globalThis.fetch = mockFetch(200, {
      runs: [],
      total: null,
      limit: 2,
      next_cursor: {
        updated_at: "2026-06-29T08:00:00.000000",
        run_id: "run-2",
      },
    });

    const r = await createClient().listRuns({
      limit: 2,
      cursor: {
        updatedAt: "2026-06-29T08:30:00.000000",
        runId: "run-1",
      },
    });

    expect(r.total).toBeNull();
    expect(r.nextCursor).toEqual({
      updatedAt: "2026-06-29T08:00:00.000000",
      runId: "run-2",
    });
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock
      .calls[0][0] as string;
    expect(url).toContain("/runs");
    expect(url).toContain("limit=2");
    expect(url).toContain("after_updated_at=2026-06-29T08%3A30%3A00.000000");
    expect(url).toContain("after_run_id=run-1");
    expect(url).not.toContain("offset=");
  });

  test("delegateRun posts delegation body", async () => {
    globalThis.fetch = mockFetch(200, {
      delegation_id: "d1",
      status: "completed",
      agent_results: [],
      aggregated_output: null,
      total_prompt_tokens: 1,
      total_completion_tokens: 2,
      total_tool_calls: 0,
    });
    const body = {
      delegation_id: "d1",
      parent_run_id: "r0",
      task: "do work",
      pattern: {
        sequential: {
          agent_ids: ["a1"],
          stop_on_success: true,
          timeout_sec: 0,
        },
      },
      user_id: "u1",
      depth: 0,
    };
    const res = await createClient().delegateRun("r0", body);
    expect(res.delegation_id).toBe("d1");
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toContain("/chat/runs/r0/delegate");
    expect(JSON.parse(call[1].body).task).toBe("do work");
  });

  test("listDelegations", async () => {
    globalThis.fetch = mockFetch(200, {
      parent_run_id: "r0",
      sub_run_ids: ["sr1"],
    });
    const r = await createClient().listDelegations("r0");
    expect(r.sub_run_ids).toEqual(["sr1"]);
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/delegations");
  });

  test("pauseDelegations", async () => {
    globalThis.fetch = mockFetch(200, { parent_run_id: "r0", affected: 2 });
    const r = await createClient().pauseDelegations("r0");
    expect(r.affected).toBe(2);
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/delegations/pause");
  });

  test("resumeDelegations", async () => {
    globalThis.fetch = mockFetch(200, { parent_run_id: "r0", affected: 1 });
    await createClient().resumeDelegations("r0");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/delegations/resume");
  });
});

// ─── Session lifecycle & reflect ───────────────────────────────────

describe("AstraClient — Session lifecycle and reflect", () => {
  const sessWire = {
    session_id: "sx",
    user_id: "u",
    agent_id: null,
    title: null,
    status: "active",
    event_count: 0,
    created_at: "2025-01-01T00:00:00",
    updated_at: null,
    ended_at: null,
    metadata: {},
  };

  test("updateSession uses PUT", async () => {
    globalThis.fetch = mockFetch(200, sessWire);
    await createClient().updateSession("sx", { title: "New" });
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[1].method).toBe("PUT");
    expect(JSON.parse(call[1].body).title).toBe("New");
    expect(call[0]).toContain("/sessions/sx");
  });

  test("updateSession serializes metadata patches without a replacement payload", async () => {
    globalThis.fetch = mockFetch(200, sessWire);

    await createClient().updateSession("sx", {
      metadataPatch: { current_model: "m2", workspace_selection: null },
    });

    const body = JSON.parse(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].body,
    );
    expect(body).toEqual({
      metadata_patch: { current_model: "m2", workspace_selection: null },
    });
    expect(body).not.toHaveProperty("metadata");
  });

  test("updateRuntimeSession returns raw runtime payload", async () => {
    globalThis.fetch = mockFetch(200, {
      ...sessWire,
      status: "archived",
      metadata: { current_model: "m2" },
    });
    const result = await createClient().updateRuntimeSession("sx", {
      status: "archived",
      metadata: { current_model: "m2" },
    });
    expect(result.status).toBe("archived");
    expect(result.metadata?.current_model).toBe("m2");
    const body = JSON.parse(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].body,
    );
    expect(body.status).toBe("archived");
  });

  test("getSessionTranscript builds transcript query", async () => {
    globalThis.fetch = mockFetch(200, {
      session_id: "sx",
      items: [],
      next_before_seq: null,
      has_more: false,
    });
    const { signal } = new AbortController();
    const result = await createClient().getSessionTranscript("sx", {
      before_seq: 10,
      limit: 5,
    }, { signal });
    expect(globalThis.fetch).toHaveBeenCalledWith(expect.anything(), expect.objectContaining({ signal }));
    expect(result.items).toEqual([]);
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock
      .calls[0][0] as string;
    expect(url).toContain("/sessions/sx/transcript");
    expect(url).toContain("before_seq=10");
    expect(url).toContain("limit=5");
  });

  test("listSessionArtifacts builds artifacts query", async () => {
    globalThis.fetch = mockFetch(200, { artifacts: [] });
    const result = await createClient().listSessionArtifacts("sx", {
      limit: 50,
      offset: 5,
    });
    expect(result.artifacts).toEqual([]);
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock
      .calls[0][0] as string;
    expect(url).toContain("/sessions/sx/artifacts");
    expect(url).toContain("limit=50");
    expect(url).toContain("offset=5");
  });

  test("listSessionArtifacts preserves filters and the full cursor across equal creation times", async () => {
    const created_at = "2026-10-01T12:34:56.123456";
    const cursor = { created_at, artifact_id: "a+b" };
    const fetchPage = vi.fn()
      .mockResolvedValueOnce(Response.json({ artifacts: [cursor], next_cursor: cursor }))
      .mockResolvedValueOnce(Response.json({ artifacts: [{ created_at, artifact_id: "a" }], next_cursor: null }));
    globalThis.fetch = fetchPage;
    const client = createClient();
    const params = { limit: 1, artifact_kind: "report" };
    const first = await client.listSessionArtifacts("sx", params);
    const last = await client.listSessionArtifacts("sx", { ...params, cursor: first.next_cursor });
    const queries = fetchPage.mock.calls.map(([url]) => Object.fromEntries(new URL(url).searchParams));
    const filter = { limit: "1", artifact_kind: "report" };
    expect(queries).toEqual([
      filter,
      { ...filter, after_created_at: created_at, after_artifact_id: "a+b" },
    ]);
    expect(last.artifacts?.[0].artifact_id).toBe("a");
    expect(last.next_cursor).toBeNull();
  });

  test("closeSession", async () => {
    globalThis.fetch = mockFetch(200, sessWire);
    await createClient().closeSession("sx");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/sessions/sx/close");
  });

  test("resumeSession preserves canonical hydration without inventing Session metadata", async () => {
    const restored: RuntimeSessionResumeResponse = {
      session_id: "sx", turn_count: 2, last_status: "active",
      total_tokens_in: 10, total_tokens_out: 5,
      recent_tools: [], checkpoint_count: 0, git_branch: null,
      model: null, title: "restored", restored_from_cloud: true,
      resume_bundle: { schema_version: 1, source: "canonical_journal",
        cursor: { schema_version: 1, owner_id: "owner", session_id: "sx", branch_id: "main",
          completed_turn: 2, journal_event_seq: 2, conversation_seq: 2,
          canonical_root_hash: "root", projection_schema: 2, compaction_generation: 0 },
        conversation_messages: [{ role: "assistant", content: "retained" }], projections: {} },
    };
    globalThis.fetch = mockFetch(200, restored);
    const result = await createClient().resumeSession("sx");
    expect(result).toEqual(restored);
    expect(result.resume_bundle.conversation_messages).toEqual([{ role: "assistant", content: "retained" }]);
    expect(result).not.toHaveProperty("createdAt");
    expect(result).not.toHaveProperty("permission_mode");
    expect((globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0]).toContain("/sessions/sx/resume");
  });

  test("cancelSession", async () => {
    globalThis.fetch = mockFetch(200, {
      ...sessWire, status: "cancelled", execution_settled: true, runs: [],
    });
    const result = await createClient().cancelSession("sx");
    expect(result.executionSettled).toBe(true);
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/sessions/sx/cancel");
  });

  test("cancelSession preserves pending execution and run evidence", async () => {
    globalThis.fetch = mockFetch(202, {
      ...sessWire, status: "cancellation_requested", execution_settled: false,
      execution_blocker: "unresolved_tool",
      runs: [{ run_id: "r1", status: "cancelled", execution_settled: false }],
    });
    const result = await createClient().cancelSession("sx");
    expect(result.executionSettled).toBe(false);
    expect(result.executionBlocker).toBe("unresolved_tool");
    expect(result.runs).toEqual([{ runId: "r1", status: "cancelled", executionSettled: false }]);
  });

  test("cancelSession rejects a display status without settlement proof", async () => {
    globalThis.fetch = mockFetch(200, { ...sessWire, status: "cancelled" });
    await expect(createClient().cancelSession("sx")).rejects.toThrow("settlement is unconfirmed");
  });

  test.each([
    null,
    { run_id: "r1", status: "cancelled", execution_settled: "false" },
    { run_id: "", status: "cancelled", execution_settled: true },
    { run_id: "r1", status: 42, execution_settled: true },
    { run_id: "r1", status: "cancelled", execution_settled: false },
  ])("cancelSession rejects malformed or contradictory run proof: %j", async (run) => {
    globalThis.fetch = mockFetch(200, {
      ...sessWire, status: "cancelled", execution_settled: true, runs: [run],
    });
    await expect(createClient().cancelSession("sx")).rejects.toThrow("settlement is unconfirmed");
  });

  test("getSessionActivity", async () => {
    globalThis.fetch = mockFetch(200, {
      session_id: "sx",
      activities: [],
      total: 0,
    });
    const r = await createClient().getSessionActivity("sx", { limit: 5 });
    expect(r.total).toBe(0);
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(url).toContain("/activity");
    expect(url).toContain("limit=5");
  });

  test("getSessionReflect", async () => {
    globalThis.fetch = mockFetch(200, {
      session_id: "sx",
      focus: "auto",
      overview: {},
      diagnoses: [],
      insights: [],
      recommendations: [],
    });
    await createClient().getSessionReflect("sx", { focus: "tools", last_n: 5 });
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(url).toContain("/chat/session/sx/reflect");
    expect(url).toContain("focus=tools");
    expect(url).toContain("last_n=5");
  });

  test("getSessionReflect normalizes omitted collection fields", async () => {
    globalThis.fetch = mockFetch(200, {
      session_id: "sx",
      focus: "auto",
      overview: null,
      recommendations: [null, "", "Continue with verification."],
    });
    const report = await createClient().getSessionReflect("sx");
    expect(report).toMatchObject({
      session_id: "sx",
      focus: "auto",
      overview: {},
      diagnoses: [],
      insights: [],
      recommendations: ["Continue with verification."],
    });
  });

  test("getSessionDecisionTrace", async () => {
    globalThis.fetch = mockFetch(200, {
      session_id: "sx",
      focus: "tool_selection",
      overview: {},
      diagnoses: [],
      insights: [],
      recommendations: [],
    });
    await createClient().getSessionDecisionTrace("sx");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("decision-trace");
  });
});

// ─── Events & edges ────────────────────────────────────────────────

describe("AstraClient — Events and edges", () => {
  test("getSessionEvents", async () => {
    globalThis.fetch = mockFetch(200, {
      events: [],
      total: 0,
      limit: 100,
      next_cursor: null,
    });
    await createClient().getSessionEvents("sid", {
      cursor: {
        created_at: "2026-06-29T08:00:00Z",
        event_id: "event-1",
      },
    });
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(url).toContain("/events/session/sid");
    expect(url).toContain("after_created_at=2026-06-29T08%3A00%3A00Z");
    expect(url).toContain("after_event_id=event-1");
  });

  test("listEvents", async () => {
    globalThis.fetch = mockFetch(200, {
      events: [],
      total: null,
      limit: 50,
      next_cursor: null,
    });
    const result = await createClient().listEvents({ eventType: "tool_call", limit: 20 });
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(url).toContain("/events?");
    expect(url).toContain("event_type=tool_call");
    expect(url).toContain("limit=20");
    expect(result.total).toBeNull();
  });

  test("getCausalChain", async () => {
    globalThis.fetch = mockFetch(200, []);
    const r = await createClient().getCausalChain("cc1");
    expect(r).toEqual([]);
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/events/causal-chain/cc1");
  });

  test("getEdgesStatus", async () => {
    globalThis.fetch = mockFetch(200, { edges: [] });
    const r = await createClient().getEdgesStatus();
    expect(r.edges).toEqual([]);
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/edges/status");
  });
});

// ─── Memory ─────────────────────────────────────────────────────────

describe("AstraClient — Memory", () => {
  test("memoryStore", async () => {
    globalThis.fetch = mockFetch(200, { id: "m1" });
    const result = await createClient().memoryStore({ content: "hello" });
    expect(result.id).toBe("m1");
    const body = JSON.parse(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].body,
    );
    expect(body.content).toBe("hello");
  });

  test.each([
    [200, { status: "completed", memory_id: "mem-1" }],
    [201, { memory_id: "mem-1", content: "fact", is_active: true }],
    [200, { status: "created", memory_id: "mem-1", id: "mem-1" }],
  ] as const)("memoryStore exposes the record ID from HTTP %i receipt %j", async (status, receipt) => {
    globalThis.fetch = mockFetch(status, receipt);
    const result = await createClient().memoryStore({ content: "fact", session_id: "s1" });
    expect(result.id).toBe("mem-1");
    expect(globalThis.fetch).toHaveBeenCalledTimes(1);
    expect(globalThis.fetch).toHaveBeenCalledWith(
      "http://localhost:8000/memory/store",
      expect.objectContaining({ method: "POST", body: JSON.stringify({ content: "fact", session_id: "s1" }) }),
    );
  });

  test.each([
    [202, { status: "completed", memory_id: "provisional" }],
    [200, { status: "accepted", memory_id: "provisional" }],
    [200, { status: "queued", id: "provisional" }],
    [200, { status: "pending" }],
    [200, { status: "updated", memory_id: "other-operation" }],
    [200, { status: "completed", success: false, memory_id: "m" }],
    [200, { status: "completed", error: "synthetic detail", memory_id: "m" }],
    [200, { skipped: true, memory_id: "m" }],
    [200, { is_active: false, memory_id: "m" }],
    [200, { memory_id: "one", id: "two" }],
    [200, { memory_id: null, id: "m" }],
    [200, { memory_id: " bad " }],
    [200, { id: "a\nb" }],
    [200, { id: ".." }],
    [200, { status: "completed" }],
    [204, null],
    [200, "malformed synthetic detail"],
  ] as const)("memoryStore does not confirm or replay HTTP %i receipt %j", async (status, receipt) => {
    globalThis.fetch = mockFetch(status, receipt);
    const operation = createClient().memoryStore({ content: "fact" });
    await expect(operation).rejects.toMatchObject({
      name: "AstraApiError", path: "/memory/store", status, retryable: false,
      code: "memory_store_unconfirmed",
      body: expect.stringContaining("before retrying"),
    });
    await expect(operation).rejects.not.toThrow("synthetic detail");
    expect(globalThis.fetch).toHaveBeenCalledTimes(1);
  });

  test("memoryStore rejects HTTP 202 without waiting for the body or its cancellation", async () => {
    const cancel = vi.fn(() => new Promise<void>(() => {}));
    const response = new Response(new ReadableStream({ cancel }), { status: 202 });
    globalThis.fetch = vi.fn().mockResolvedValue(response);

    await expect(createClient().memoryStore({ content: "fact" })).rejects.toMatchObject({
      name: "AstraApiError", path: "/memory/store", status: 202, retryable: false,
      code: "memory_store_unconfirmed",
    });
    expect(cancel).toHaveBeenCalledTimes(1);
    expect(globalThis.fetch).toHaveBeenCalledTimes(1);
  });

  test("memorySearch", async () => {
    globalThis.fetch = mockFetch(200, [
      { id: "m1", content: "hello", score: 0.9 },
    ]);
    const result = await createClient().memorySearch("hello");
    expect(result).toHaveLength(1);
    const body = JSON.parse(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].body,
    );
    expect(body.query).toBe("hello");
    expect(body.top_k).toBe(10);
  });

  test("memoryRetrieve", async () => {
    globalThis.fetch = mockFetch(200, []);
    await createClient().memoryRetrieve("query", 3);
    const body = JSON.parse(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].body,
    );
    expect(body.top_k).toBe(3);
  });

  test.each(["memorySearch", "memoryRetrieve"] as const)(
    "%s normalizes actual Memoria recall fields",
    async (method) => {
      const rows = [
        { memory_id: "m1", content: "ranked", retrieval_score: 0.9, memory_type: "semantic" },
        { memory_id: "m2", content: "zero", retrieval_score: 0 },
        { memory_id: "m3", content: "unscored", retrieval_score: null },
      ];
      globalThis.fetch = mockFetch(200, rows);

      const result = await createClient()[method]("query", 3);
      expect(result).toEqual([
        { ...rows[0], id: "m1", score: 0.9 },
        { ...rows[1], id: "m2", score: 0 },
        { ...rows[2], id: "m3", score: null },
      ]);
      const calls = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls;
      expect(calls).toHaveLength(1);
      expect(calls[0][0]).toContain(method === "memorySearch" ? "/memory/search" : "/memory/retrieve");
      expect(JSON.parse(calls[0][1].body)).toEqual({ query: "query", top_k: 3 });
    },
  );

  test.each(["memorySearch", "memoryRetrieve"] as const)(
    "%s preserves normalized legacy rows and empty results",
    async (method) => {
      const row = { id: "legacy", score: 0, content: "legacy content" };
      globalThis.fetch = mockFetch(200, [row]);
      await expect(createClient()[method]("query")).resolves.toEqual([row]);
      globalThis.fetch = mockFetch(200, []);
      await expect(createClient()[method]("query")).resolves.toEqual([]);
    },
  );

  test.each(["memorySearch", "memoryRetrieve"] as const)(
    "%s rejects malformed recall responses without fabricating an ID or score",
    async (method) => {
      for (const invalid of [
        { results: [] },
        [null],
        [{ memory_id: "", content: "example", retrieval_score: 0.5 }],
        [{ memory_id: "m1", content: "example", retrieval_score: "0.5" }],
        [{ memory_id: "m1", content: "example" }],
      ]) {
        globalThis.fetch = mockFetch(200, invalid);
        await expect(createClient()[method]("query")).rejects.toThrow(TypeError);
      }
    },
  );

  test("memoryPurge", async () => {
    globalThis.fetch = mockFetch(200);
    await createClient().memoryPurge("old-topic");
    const body = JSON.parse(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].body,
    );
    expect(body.topic).toBe("old-topic");
  });
});

// ─── Skills ─────────────────────────────────────────────────────────

describe("AstraClient — Models", () => {
  test("listModels drains the canonical Offering pages", async () => {
    globalThis.fetch = mockFetch(200, {
      items: [
        {
        offering_id: "m1",
        access_id: "self-hosted",
        access_kind: "self_hosted",
        access_label: "Self-hosted",
        execution_placement: "server",
        name: "m1",
        provider: "p1",
        description: null,
        is_active: true,
        context_window: 8192,
        max_completion_tokens: null,
        architecture: null,
        thinking_capability: null,
        },
      ],
      next_cursor: null,
      limit: 200,
      total: 1,
      catalog_revision: "sha256:catalog",
    });

    const result = await createClient().listModels();
    expect(result).toHaveLength(1);
    expect(result[0].name).toBe("m1");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/models?limit=200");
    expect(
      new Headers((globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].headers)
        .get("x-astra-model-catalog-version"),
    ).toBe("3");
  });

  test("listModels follows seek cursors and rejects a repeated page", async () => {
    const item = {
      offering_id: "m1",
      access_id: "self-hosted",
      access_kind: "self_hosted",
      access_label: "Self-hosted",
      execution_placement: "server",
      name: "m1",
      provider: "p1",
      description: null,
      is_active: true,
      context_window: 8192,
      max_completion_tokens: null,
      architecture: null,
      thinking_capability: null,
    };
    const cursor = { provider: "p1", model_name: "m1", model_id: "m1" };
    const fetchMock = vi.fn();
    fetchMock
      .mockResolvedValueOnce(
        mockFetch(200, {
          items: [item],
          next_cursor: cursor,
          limit: 1,
          total: 2,
          catalog_revision: "sha256:catalog",
        })(),
      )
      .mockResolvedValueOnce(
        mockFetch(200, {
          items: [{ ...item, offering_id: "m2", name: "m2" }],
          next_cursor: null,
          limit: 1,
          total: 2,
          catalog_revision: "sha256:catalog",
        })(),
      );
    globalThis.fetch = fetchMock;

    const result = await createClient().listModels();
    expect(result.map((entry) => entry.offering_id)).toEqual(["m1", "m2"]);
    expect(fetchMock.mock.calls[1][0]).toContain(
      "after_provider=p1&after_name=m1&after_offering_id=m1",
    );
  });

  for (const endpoint of ["listModels", "getModelAccess"] as const) {
    const first = { provider: "p", model_name: "same", model_id: "a" };
    const second = { ...first, model_id: "b" };
    const envelope = (cursor: unknown) => ({
      ...(endpoint === "listModels"
        ? { items: [{ offering_id: "a", name: "same", provider: "p" }] }
        : { offerings: [{ offering_id: "a", name: "same", provider: "p" }], accesses: [] }),
      next_cursor: cursor,
      limit: 1,
      total: 4,
      catalog_revision: "sha256:catalog",
    });

    test.each([
      { kind: "reordered keys", cursors: [first, { model_id: "a", model_name: "same", provider: "p" }] },
      { kind: "extra metadata", cursors: [first, second, { ...first, extra: "ignored" }] },
      { kind: "server-trimmed whitespace", cursors: [first, { ...first, provider: " p\u0085" }] },
    ])(`${endpoint} rejects a repeated seek tuple with $kind`, async ({ cursors }) => {
      const fetchMock = vi.fn();
      for (const cursor of cursors) {
        fetchMock.mockResolvedValueOnce(await mockFetch(200, envelope(cursor))());
      }
      globalThis.fetch = fetchMock;
      await expect(createClient()[endpoint]()).rejects.toThrow(/continuation cursor/i);
      expect(fetchMock).toHaveBeenCalledTimes(cursors.length);
    });

    test.each([
      false, 0, "", undefined, [], {},
      { provider: "p", model_name: "same" },
      { provider: "p", model_name: "same", model_id: null },
      { provider: "p", model_name: "same", model_id: 1 },
      { provider: "\u0085", model_name: "same", model_id: "a" },
    ])(`${endpoint} rejects malformed cursor %j before another GET`, async (cursor) => {
      const fetchMock = mockFetch(200, envelope(cursor));
      globalThis.fetch = fetchMock;
      await expect(createClient()[endpoint]()).rejects.toThrow(/cursor/i);
      expect(fetchMock).toHaveBeenCalledTimes(1);
    });
  }

  test("getModelAccess preserves product source and execution placement", async () => {
    globalThis.fetch = mockFetch(200, {
      accesses: [
        {
          id: "self-hosted",
          kind: "self_hosted",
          label: "Self-hosted",
          execution_placement: "server",
          status: "action_required",
          reason: "no_eligible_offerings",
          usable: false,
          retry_after_seconds: null,
          available_model_count: 0,
          actions: ["contact_administrator"],
        },
      ],
      offerings: [],
      default_offering_id: null,
      default_resolution: { state: "missing" },
      next_cursor: null,
      limit: 200,
      total: 0,
      catalog_revision: "sha256:catalog",
      observed_at: "2026-07-20T00:00:00Z",
    });

    const result = await createClient().getModelAccess();
    expect(result.accesses[0].execution_placement).toBe("server");
    expect(result.accesses[0]).toMatchObject({
      status: "action_required",
      reason: "no_eligible_offerings",
      usable: false,
    });
    expect(result.default_offering_id).toBeNull();
    expect(result.default_resolution).toEqual({ state: "missing" });
    expect(result.catalog_revision).toBe("sha256:catalog");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/model-access");
    expect(
      new Headers((globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].headers)
        .get("x-astra-model-catalog-version"),
    ).toBe("3");
  });

  test("both catalog endpoints preserve the v3 subscription reasoning projection", async () => {
    // The real production v3 projection: a ChatGPT-subscription Offering
    // declares the Responses reasoning protocol and its effort inventory.
    // The SDK requests v3 explicitly and must surface these fields intact —
    // dropping them would be silent degradation back to the frozen v2 view.
    const subscriptionOffering = {
      offering_id: "subscription-offering",
      access_id: "chatgpt:00000000-0000-4000-8000-000000000001",
      access_kind: "cloud_byok",
      access_label: "ChatGPT subscription · personal",
      execution_placement: "server",
      name: "coding",
      provider: "chatgpt",
      description: null,
      is_active: true,
      context_window: 128000,
      max_completion_tokens: null,
      architecture: null,
      thinking_capability: "effort_only",
      thinking_protocol: "responses_reasoning",
      supported_reasoning_efforts: ["low", "medium", "high"],
      pricing: null,
    };
    const access = {
      id: "chatgpt:00000000-0000-4000-8000-000000000001",
      kind: "cloud_byok",
      label: "ChatGPT subscription · personal",
      execution_placement: "server",
      status: "ready",
      reason: null,
      usable: true,
      retry_after_seconds: null,
      available_model_count: 1,
      actions: [],
    };

    globalThis.fetch = mockFetch(200, {
      items: [subscriptionOffering],
      next_cursor: null,
      limit: 200,
      total: 1,
      catalog_revision: "sha256:catalog",
    });
    const models = await createClient().listModels();
    expect(models[0].thinking_protocol).toBe("responses_reasoning");
    expect(models[0].supported_reasoning_efforts).toEqual([
      "low",
      "medium",
      "high",
    ]);
    expect(models[0].thinking_capability).toBe("effort_only");
    expect(models[0].access_label).toBe("ChatGPT subscription · personal");
    expect(
      new Headers((globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].headers)
        .get("x-astra-model-catalog-version"),
    ).toBe("3");

    globalThis.fetch = mockFetch(200, {
      accesses: [access],
      offerings: [subscriptionOffering],
      default_offering_id: "subscription-offering",
      default_resolution: { state: "resolved", offering_id: "subscription-offering" },
      next_cursor: null,
      limit: 200,
      total: 1,
      catalog_revision: "sha256:catalog",
      observed_at: "2026-07-20T00:00:00Z",
    });
    const projection = await createClient().getModelAccess();
    expect(projection.offerings[0].thinking_protocol).toBe(
      "responses_reasoning",
    );
    expect(projection.offerings[0].supported_reasoning_efforts).toEqual([
      "low",
      "medium",
      "high",
    ]);
    expect(projection.accesses[0].usable).toBe(true);
    expect(
      new Headers((globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][1].headers)
        .get("x-astra-model-catalog-version"),
    ).toBe("3");
  });

  test("both catalog endpoints propagate a plain HTTP 400 without a silent v2 retry", async () => {
    // A server that does not accept the requested catalog version answers a
    // plain 400. The SDK must surface that failure to the caller; silently
    // re-requesting as v2 would mask the rejection behind the frozen v2 view.
    for (const endpoint of ["listModels", "getModelAccess"] as const) {
      const fetchMock = mockFetch(400, {
        detail: "unsupported model catalog version",
      });
      globalThis.fetch = fetchMock;
      try {
        const client = createClient();
        if (endpoint === "listModels") {
          await client.listModels();
        } else {
          await client.getModelAccess();
        }
        expect.unreachable();
      } catch (e) {
        expect(e).toBeInstanceOf(AstraApiError);
        expect((e as AstraApiError).status).toBe(400);
      }
      expect(fetchMock.mock.calls).toHaveLength(1);
    }
  });

  test("getModelAccess drains pages while preserving first-page default", async () => {
    const access = {
      id: "self-hosted",
      kind: "self_hosted",
      label: "Self-hosted",
      execution_placement: "server",
      status: "ready",
      reason: null,
      usable: true,
      retry_after_seconds: null,
      available_model_count: 2,
      actions: [],
    };
    const offering = {
      offering_id: "m1",
      access_id: "self-hosted",
      access_kind: "self_hosted",
      access_label: "Self-hosted",
      execution_placement: "server",
      name: "m1",
      provider: "p1",
      description: null,
      is_active: true,
      context_window: 8192,
      max_completion_tokens: null,
      architecture: null,
      thinking_capability: null,
    };
    const cursor = { provider: "p1", model_name: "m1", model_id: "m1" };
    const fetchMock = vi.fn();
    fetchMock
      .mockResolvedValueOnce(
        mockFetch(200, {
          accesses: [access],
          offerings: [offering],
          default_offering_id: "m1",
          next_cursor: cursor,
          limit: 1,
          total: 2,
          catalog_revision: "sha256:catalog",
          observed_at: "2026-07-20T00:00:00Z",
        })(),
      )
      .mockResolvedValueOnce(
        mockFetch(200, {
          accesses: [access],
          offerings: [{ ...offering, offering_id: "m2", name: "m2" }],
          default_offering_id: null,
          next_cursor: null,
          limit: 1,
          total: 2,
          catalog_revision: "sha256:catalog",
          observed_at: "2026-07-20T00:00:00Z",
        })(),
      );
    globalThis.fetch = fetchMock;

    const result = await createClient().getModelAccess();
    expect(result.offerings.map((entry) => entry.offering_id)).toEqual([
      "m1",
      "m2",
    ]);
    expect(result.default_offering_id).toBe("m1");
    expect(result.next_cursor).toBeNull();
  });
});

describe("AstraClient — Skills", () => {
  test("listSkills", async () => {
    globalThis.fetch = mockFetch(200, {
      skills: [
        {
          skill_id: "id1",
          skill_name: "bash",
          version: "1",
          description: "d",
          status: "active",
        },
      ],
      total: 1,
      limit: 50,
      offset: 0,
    });
    const result = await createClient().listSkills();
    expect(result).toHaveLength(1);
    expect(result[0].id).toBe("id1");
    expect(result[0].name).toBe("bash");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toContain("/skills");
  });

  test("listSkills follows the full seek cursor and normalizes later skills", async () => {
    const first = { skill_id: "a@1", skill_name: "alpha", version: "1+local" };
    const last = { skill_id: "b@2", skill_name: "beta", version: "2" };
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(mockFetch(200, {
        skills: [first], next_cursor: first, total: 2, limit: 1,
      })())
      .mockResolvedValueOnce(mockFetch(200, {
        skills: [{ ...last, status: "published", description: "Second" }],
        next_cursor: null, total: 2, limit: 1,
      })());
    globalThis.fetch = fetchMock;

    expect(await createClient().listSkills()).toEqual([
      { id: "a@1", name: "alpha", status: "1+local", description: "" },
      { id: "b@2", name: "beta", status: "published", description: "Second" },
    ]);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(Object.fromEntries(new URL(fetchMock.mock.calls[1][0]).searchParams)).toEqual({
      after_skill_name: "alpha",
      after_version: "1+local",
      after_skill_id: "a@1",
    });
  });

  test("listSkills rejects a cursor cycle even when JSON key order changes", async () => {
    const a = { skill_name: "alpha", version: "1", skill_id: "a" };
    const b = { skill_name: "beta", version: "1", skill_id: "b" };
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(mockFetch(200, { skills: [a], next_cursor: a })())
      .mockResolvedValueOnce(mockFetch(200, { skills: [b], next_cursor: b })())
      .mockResolvedValueOnce(mockFetch(200, {
        skills: [a], next_cursor: { skill_id: "a", version: "1", skill_name: "alpha" },
      })());
    globalThis.fetch = fetchMock;

    await expect(createClient().listSkills()).rejects.toThrow(/cursor/i);
    expect(fetchMock).toHaveBeenCalledTimes(3);
  });

  test.each([
    false, 0, "", "not-an-object", [], {},
    { skill_name: "alpha", version: "1" },
    { skill_name: "alpha", version: null, skill_id: "a" },
    { skill_name: 1, version: "1", skill_id: "a" },
    { skill_name: "alpha", version: " ", skill_id: "a" },
    { skill_name: "alpha", version: "1", skill_id: "\t" },
  ])("listSkills rejects malformed continuation %j before another GET", async (next) => {
    const skill = { skill_id: "a", skill_name: "alpha", version: "1" };
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(mockFetch(200, { skills: [skill], next_cursor: next })())
      .mockResolvedValueOnce(mockFetch(200, { skills: [skill], next_cursor: null })());
    globalThis.fetch = fetchMock;

    await expect(createClient().listSkills()).rejects.toThrow(/cursor/i);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  test("listSkills detects a cursor repeated after server whitespace normalization", async () => {
    const first = { skill_id: " a ", skill_name: " alpha ", version: " 1 " };
    const repeated = { skill_id: "a", skill_name: "alpha", version: "1" };
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(mockFetch(200, { skills: [first], next_cursor: first })())
      .mockResolvedValueOnce(mockFetch(200, { skills: [repeated], next_cursor: repeated })());
    globalThis.fetch = fetchMock;

    await expect(createClient().listSkills()).rejects.toThrow(/cursor/i);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(Object.fromEntries(new URL(fetchMock.mock.calls[1][0]).searchParams)).toEqual({
      after_skill_name: " alpha ", after_version: " 1 ", after_skill_id: " a ",
    });
  });

  test("listSkills rejects an empty page with a continuation cursor", async () => {
    globalThis.fetch = mockFetch(200, {
      skills: [],
      next_cursor: { skill_id: "a", skill_name: "alpha", version: "1" },
    });
    await expect(createClient().listSkills()).rejects.toThrow(/cursor/i);
    expect(globalThis.fetch).toHaveBeenCalledTimes(1);
  });

  test("listRuntimeSkills preserves pagination envelope", async () => {
    globalThis.fetch = mockFetch(200, {
      skills: [
        {
          skill_id: "id2",
          skill_name: "web-search",
          version: "2",
          description: "Search the web",
          source: "database",
          category: "research",
          status: "published",
        },
      ],
      total: 11,
      limit: 1,
      next_cursor: {
        skill_name: "web-search",
        version: "2",
        skill_id: "id2",
      },
    });

    const result = await createClient().listRuntimeSkills({
      limit: 1,
      cursor: {
        skill_name: "code-search",
        version: "1",
        skill_id: "id1",
      },
    });
    expect(result.total).toBe(11);
    expect(result.skills?.[0]?.source).toBe("database");
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock
      .calls[0][0] as string;
    expect(url).toContain("/skills");
    expect(url).toContain("limit=1");
    expect(url).toContain("after_skill_name=code-search");
    expect(url).toContain("after_version=1");
    expect(url).toContain("after_skill_id=id1");
  });
});

// ─── pathPrefix ────────────────────────────────────────────────────

describe("AstraClient — pathPrefix", () => {
  test("prepends pathPrefix to auth login", async () => {
    globalThis.fetch = mockFetch(200, {
      access_token: "a",
      refresh_token: "r",
      token_type: "Bearer",
      expires_in: 1,
    });
    const client = new AstraClient({
      baseUrl: "http://localhost:8000",
      pathPrefix: "/api",
    });
    await client.login("u", "p");
    expect(
      (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0],
    ).toBe("http://localhost:8000/api/auth/login");
  });
});

// ─── §5.5 thin protocol ────────────────────────────────────────────

describe("AstraClient — thin protocol", () => {
  test("postToolResult sends JSON and edge header", async () => {
    globalThis.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      text: () => Promise.resolve("{}"),
      headers: new Headers(),
    } as unknown as Response);
    const client = createClient();
    await client.postToolResult(
      { request_id: "req1", status: "ok", output: "out" },
      { edgeExecutorId: "edge-1" },
    );
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toContain("/tools/result");
    expect((call[1].headers as Record<string, string>)["X-Astra-Edge-Id"]).toBe(
      "edge-1",
    );
  });
});

// ─── Error handling ────────────────────────────────────────────────

describe("AstraClient — Errors", () => {
  test("throws AstraApiError on non-OK response", async () => {
    globalThis.fetch = mockFetch(404, "Not Found", { "x-request-id": "route-404" });

    try {
      await createClient().getSession("nonexistent");
      fail("Expected error");
    } catch (e) {
      expect(e).toBeInstanceOf(AstraApiError);
      expect((e as AstraApiError).status).toBe(404);
      expect((e as AstraApiError).requestId).toBe("route-404");
    }
  });

  test("throws AstraApiError when response is ok but body is not JSON", async () => {
    globalThis.fetch = mockFetch(200, "<!DOCTYPE html><html>");

    try {
      await createClient().getSession("s1");
      fail("Expected error");
    } catch (e) {
      expect(e).toBeInstanceOf(AstraApiError);
      expect((e as AstraApiError).status).toBe(200);
      expect((e as AstraApiError).body).toMatch(/Invalid JSON response/);
    }
  });

  test("merges RequestInit headers (plain record)", async () => {
    globalThis.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      text: () =>
        Promise.resolve('{"sessions":[], "total":0, "limit":20, "offset":0}'),
      headers: new Headers(),
    } as unknown as Response);

    const client = createClient();
    await client.fetch(PATH_SESSIONS, {
      method: "GET",
      headers: { "X-Plain": "from-record" },
    });

    const headersArg = (globalThis.fetch as ReturnType<typeof vi.fn>).mock
      .calls[0][1].headers as Record<string, string>;
    expect(headersArg["X-Plain"]).toBe("from-record");
  });

  test("merges RequestInit headers when value is a Headers object", async () => {
    globalThis.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      text: () =>
        Promise.resolve('{"sessions":[], "total":0, "limit":20, "offset":0}'),
      headers: new Headers(),
    } as unknown as Response);

    const client = createClient();
    const h = new Headers();
    h.set("X-Custom", "from-headers-object");
    await client.fetch(PATH_SESSIONS, { method: "GET", headers: h });

    const headersArg = (globalThis.fetch as ReturnType<typeof vi.fn>).mock
      .calls[0][1].headers as Record<string, string>;
    // Undici/Node may normalize names; value must be present.
    expect(Object.values(headersArg)).toContain("from-headers-object");
    expect(
      Object.keys(headersArg).some((k) => k.toLowerCase() === "x-custom"),
    ).toBe(true);
  });

  test("auto-refresh on 401 releases the unread response before retrying", async () => {
    const refreshResult = {
      access_token: "refreshed",
      refresh_token: "new-rt",
      token_type: "Bearer",
      expires_in: 3600,
    };
    let callCount = 0;
    const cancel = vi.fn();

    globalThis.fetch = vi.fn().mockImplementation((url: string) => {
      callCount++;
      if (callCount === 1) {
        // First call: 401
        return Promise.resolve(new Response(new ReadableStream({ cancel }), { status: 401 }));
      }
      if (callCount === 2 && url.includes("/auth/refresh")) {
        // Refresh call
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () => Promise.resolve(refreshResult),
          text: () => Promise.resolve(JSON.stringify(refreshResult)),
          headers: new Headers(),
        });
      }
      // Retry call
      expect(cancel).toHaveBeenCalledOnce();
      const raw = {
        session_id: "s1",
        user_id: "u1",
        agent_id: null,
        title: null,
        status: "active",
        event_count: 0,
        created_at: "",
        updated_at: null,
        ended_at: null,
        metadata: {},
      };
      return Promise.resolve({
        ok: true,
        status: 200,
        json: () => Promise.resolve(raw),
        text: () => Promise.resolve(JSON.stringify(raw)),
        headers: new Headers(),
      });
    });

    const onRefresh = vi.fn();
    const client = new AstraClient({
      baseUrl: "http://localhost:8000",
      accessToken: "expired",
      refreshToken: "valid-rt",
      onTokenRefresh: onRefresh,
    });

    const session = await client.getSession("s1");
    expect(session.sessionId).toBe("s1");
    expect(onRefresh).toHaveBeenCalledWith({
      accessToken: "refreshed",
      refreshToken: "new-rt",
    });
  });
});

// ─── chatRequestToWire ─────────────────────────────────────────────

describe("chatRequestToWire", () => {
  test("Auto opts into Server routing without an explicit Offering", () => {
    expect(chatRequestToWire({ message: "explain this", modelSelection: "auto" })).toEqual({
      message: "explain this",
      execution_policy: { model_routing: "auto" },
    });
    expect(chatRequestToWire({ message: "explain this", modelSelection: { offeringId: "chosen" } })).toEqual({
      message: "explain this",
      model_selection: { offering_id: "chosen" },
    });
  });
  test("maps hard allowlists separately from optional tool enablement", () => {
    const body = chatRequestToWire({
      message: "hi",
      modelSelection: { offeringId: "offer-test-model" },
      allowSkills: ["a", "b"],
      allowTools: ["t1"],
      enabledTools: ["web_search", "web_fetch"],
      skillSearch: {
        dynamicSurface: false,
        minCatalogSize: 10,
        surfaceCap: 20,
      },
    });
    expect(body.allow_skills).toEqual(["a", "b"]);
    expect(body.allow_tools).toEqual(["t1"]);
    expect(body.enabled_tools).toEqual(["web_search", "web_fetch"]);
    expect(body.skill_search).toEqual({
      dynamic_surface: false,
      min_catalog_size: 10,
      surface_cap: 20,
    });
  });

  test("omits allow lists when empty", () => {
    const body = chatRequestToWire({
      message: "x",
      modelSelection: { offeringId: "offer-test-model" },
      allowSkills: [],
      allowTools: [],
    });
    expect(body.allow_skills).toBeUndefined();
    expect(body.allow_tools).toBeUndefined();
  });

  test("preserves an empty optional-tool set as an explicit disablement", () => {
    const body = chatRequestToWire({
      message: "x",
      modelSelection: { offeringId: "offer-test-model" },
      enabledTools: [],
    });
    expect(body.enabled_tools).toEqual([]);
  });

  test("default request omits execution_budget", () => {
    const body = chatRequestToWire({
      message: "m",
      modelSelection: { offeringId: "offer-test-model" },
    });
    expect(body.execution_budget).toBeUndefined();
  });

  test("rejects route fields instead of forwarding client authority", () => {
    expect(() => chatRequestToWire({
      message: "m",
      modelSelection: { offeringId: "offer-kimi", gateway: "primary" } as any,
    })).toThrow("modelSelection contains unsupported field 'gateway'");
  });

  test("full snake_case mapping: session, agent, selected model, binding, context, plan, edge, capabilities, budget, bindings", () => {
    const completionChecks = {
      stop: [{ label: "verify", command: "make check", working_dir: null,
        depends_on: [], timeout_secs: null, authoritative: true }],
      task_completed: [{ label: "child", command: "make test", working_dir: null,
        depends_on: [], timeout_secs: null, authoritative: true }],
    };
    const body = chatRequestToWire({
      message: "q",
      completionChecks,
      parts: [{ type: "text", text: "q" }],
      attachments: [{ id: "att-1", kind: "file" }],
      executionBudget: {
        initialTurns: 3,
        hardTurnLimit: 7,
      },
      sessionId: "sess-1",
      workBinding: { workId: "work-1", branchId: "branch-1" },
      agentId: "ag-1",
      modelSelection: { offeringId: "offer-kimi" },
      agentBinding: {
        id: "ab_018f05f5-c7dd-7f43-83e6-93d56d9d7391",
        capabilityServerRefs: {
          mcp: "tools",
          skills: "skills",
        },
      },
      runtimeAuth: {
        authorization: "Bearer runtime-grant",
      },
      runtimeProfile: "agent_binding_registry",
      context: { files: [] },
      explain: true,
      planSubtaskId: "p1",
      isPlanSubtask: true,
      edgeExecutorId: "ex1",
      capabilities: ["a", "b"],
      workspaceBinding: {
        kind: "edge_workspace",
        display_name: "Edge workspace",
        root: "/tmp",
        source: { kind: "edge_path", path: "/tmp" },
        authority: "read_write",
      },
      executorBinding: {
        kind: "edge_agent",
        executor_id: "edge-1",
        display_name: "Edge executor",
        status: "online",
        transport: "edge_ws",
      },
    });
    expect(body).toMatchObject({
      message: "q",
      completion_checks: completionChecks,
      parts: [{ type: "text", text: "q" }],
      attachments: [{ id: "att-1", kind: "file" }],
      execution_budget: {
        initial_turns: 3,
        hard_turn_limit: 7,
      },
      session_id: "sess-1",
      work_binding: { work_id: "work-1", branch_id: "branch-1" },
      agent_id: "ag-1",
      model_selection: { offering_id: "offer-kimi" },
      agent_binding: {
        id: "ab_018f05f5-c7dd-7f43-83e6-93d56d9d7391",
        capability_server_refs: {
          mcp: "tools",
          skills: "skills",
        },
      },
      runtime_auth: {
        authorization: "Bearer runtime-grant",
      },
      runtime_profile: "agent_binding_registry",
      context: { files: [] },
      explain: true,
      plan_subtask_id: "p1",
      is_plan_subtask: true,
      edge_executor_id: "ex1",
      capabilities: ["a", "b"],
      workspace_binding: {
        kind: "edge_workspace",
        display_name: "Edge workspace",
        root: "/tmp",
        source: { kind: "edge_path", path: "/tmp" },
        authority: "read_write",
      },
      executor_binding: {
        kind: "edge_agent",
        executor_id: "edge-1",
        display_name: "Edge executor",
        status: "online",
        transport: "edge_ws",
      },
    });
  });

  test("omits undefined optional fields", () => {
    const body = chatRequestToWire({
      message: "x",
      modelSelection: { offeringId: "offer-test-model" },
    });
    expect(Object.keys(body).sort()).toEqual(
      ["message", "model_selection"].sort(),
    );
  });
});

// ─── Agent Binding Registry ───────────────────────────────────────

describe("AstraClient — Agent Binding registry", () => {
  const createBody = {
    idempotency_key: "idem-1",
    binding: {
      binding_name: "support-agent-v1",
      agent_md: "# Support Agent",
      capability_servers: [
        {
          id: "tools",
          type: "mcp" as const,
          transport: "streamable_http" as const,
          endpoint_url: "https://capabilities.example.com/mcp",
        },
        {
          id: "skills",
          type: "skill" as const,
          transport: "streamable_http" as const,
          endpoint_url: "https://capabilities.example.com/skills",
        },
      ],
      runtime_policy: {
        max_steps: 4,
        tool_mode: "mcp_gateway" as const,
      },
      metadata: { source: "test" },
      binding_schema_version: "v1",
    },
  };

  test("createAgentBinding POST /agent-bindings with body", async () => {
    const response = {
      agent_binding_id: "ab_018f05f5-c7dd-7f43-83e6-93d56d9d7391",
      binding_name: "support-agent-v1",
      status: "active",
    };
    globalThis.fetch = mockFetch(200, response);

    const client = createClient();
    const out = await client.createAgentBinding(createBody);

    expect(out).toEqual(response);
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toBe("http://localhost:8000/agent-bindings");
    expect(call[1].method).toBe("POST");
    expect(JSON.parse(call[1].body)).toEqual(createBody);
  });

  test("getAgentBinding GET /agent-bindings/{id}", async () => {
    const record = {
      agent_binding_id: "ab_018f05f5-c7dd-7f43-83e6-93d56d9d7391",
      binding_name: "support-agent-v1",
      status: "active",
      agent_md: "# Support Agent",
      capability_servers: createBody.binding.capability_servers,
      runtime_policy: createBody.binding.runtime_policy,
      metadata: createBody.binding.metadata,
      binding_schema_version: "v1",
      created_at: "2026-06-18T00:00:00",
      disabled_at: null,
    };
    globalThis.fetch = mockFetch(200, record);

    const client = createClient();
    const out = await client.getAgentBinding(record.agent_binding_id);

    expect(out).toEqual(record);
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toBe(
      "http://localhost:8000/agent-bindings/ab_018f05f5-c7dd-7f43-83e6-93d56d9d7391",
    );
    expect(call[1].method).toBeUndefined();
  });

  test("disableAgentBinding POST /agent-bindings/{id}/disable", async () => {
    const record = {
      agent_binding_id: "ab_018f05f5-c7dd-7f43-83e6-93d56d9d7391",
      binding_name: "support-agent-v1",
      status: "disabled",
      agent_md: "# Support Agent",
      capability_servers: createBody.binding.capability_servers,
      runtime_policy: createBody.binding.runtime_policy,
      metadata: createBody.binding.metadata,
      binding_schema_version: "v1",
      created_at: "2026-06-18T00:00:00",
      disabled_at: "2026-06-18T00:01:00",
    };
    globalThis.fetch = mockFetch(200, record);

    const client = createClient();
    const out = await client.disableAgentBinding(record.agent_binding_id);

    expect(out).toEqual(record);
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toBe(
      "http://localhost:8000/agent-bindings/ab_018f05f5-c7dd-7f43-83e6-93d56d9d7391/disable",
    );
    expect(call[1].method).toBe("POST");
    expect(JSON.parse(call[1].body)).toEqual({});
  });
});

// ─── Skills lifecycle ─────────────────────────────────────────────

describe("AstraClient — Skills lifecycle", () => {
  test("registerSkill POST /skills with body", async () => {
    const rec = {
      skill_id: "id1",
      skill_name: "my-skill",
      version: "1.0.0",
      description: "d",
      metadata: null,
      created_at: "2026-01-01",
    };
    globalThis.fetch = mockFetch(200, rec);

    const client = createClient();
    const out = await client.registerSkill({
      skill_name: "my-skill",
      skill_version: "1.0.0",
      skill_code: "code",
    });
    expect(out).toEqual(rec);
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toBe("http://localhost:8000/skills");
    expect(call[1].method).toBe("POST");
    expect(JSON.parse(call[1].body)).toEqual({
      skill_name: "my-skill",
      skill_version: "1.0.0",
      skill_code: "code",
    });
  });

  test("publishSkill POST /skills/publish", async () => {
    globalThis.fetch = mockFetch(200, { ok: true });
    const client = createClient();
    await client.publishSkill({
      name: "n",
      version: "1",
      description: "desc",
    });
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toBe("http://localhost:8000/skills/publish");
    expect(JSON.parse(call[1].body)).toMatchObject({
      name: "n",
      version: "1",
      description: "desc",
    });
  });

  test("getSkill GET /skills/{id} with version query", async () => {
    const rec = {
      skill_id: "n@1.0.0",
      skill_name: "n",
      version: "1.0.0",
      description: null,
      metadata: null,
      created_at: null,
    };
    globalThis.fetch = mockFetch(200, rec);
    const client = createClient();
    const out = await client.getSkill("n@1.0.0", { version: "1.0.0" });
    expect(out).toEqual(rec);
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock
      .calls[0][0] as string;
    expect(url).toContain("/skills/");
    expect(url).toContain(encodeURIComponent("n@1.0.0"));
    expect(url).toContain("version=1.0.0");
  });

  test("unpublishSkill POST /skills/{name}/unpublish", async () => {
    globalThis.fetch = mockFetch(200, {});
    const client = createClient();
    await client.unpublishSkill("my-skill");
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(call[0]).toBe(
      `http://localhost:8000/skills/${encodeURIComponent("my-skill")}/unpublish`,
    );
    expect(call[1].method).toBe("POST");
    expect(JSON.parse(call[1].body)).toEqual({});
  });
});
