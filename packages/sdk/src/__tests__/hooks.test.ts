/**
 * @vitest-environment jsdom
 */
import { render, renderHook, act, waitFor } from "@testing-library/react";
import { Activity, createElement } from "react";
import { useAstraChat, useAstraRun } from "../react";
import { AstraClient } from "../client";
import type { SSEClient } from "../sse-client";
import type { StreamEvent, ConnectionState } from "../types";

// ─── Mock AstraClient ──────────────────────────────────────────────

function createMockClient() {
  const client = new AstraClient({ baseUrl: "http://localhost" });

  // Mock streamChat to call onEvent callbacks synchronously
  const streamChatMock = vi.fn();
  client.streamChat = streamChatMock;

  // Mock run polling
  const getRunStatusMock = vi.fn();
  const getRunEventReplayMock = vi.fn();
  client.getRunStatus = getRunStatusMock;
  client.getRunEventReplay = getRunEventReplayMock;

  return { client, streamChatMock, getRunStatusMock, getRunEventReplayMock };
}

/**
 * Helper: set up streamChat mock to fire a sequence of events.
 * Returns a fake SSEClient with a close() spy.
 */
function mockStreamEvents(streamChatMock: ReturnType<typeof vi.fn>, events: StreamEvent[], keepOpen = false) {
  const closeSpy = vi.fn();

  streamChatMock.mockImplementation(
    (
      _params: unknown,
      opts: {
        onEvent: (e: StreamEvent) => void;
        onStateChange?: (s: ConnectionState) => void;
      },
    ) => {
      // Fire state changes and events synchronously
      opts.onStateChange?.("connecting");
      opts.onStateChange?.("connected");
      for (const event of events) {
        opts.onEvent(event);
      }
      if (!keepOpen) opts.onStateChange?.("disconnected");
      return { close: closeSpy } as unknown as SSEClient;
    },
  );

  return closeSpy;
}

// ─── useAstraChat ──────────────────────────────────────────────────

describe("useAstraChat", () => {
  test("initial state is idle with empty arrays", () => {
    const { client } = createMockClient();
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    expect(result.current.sessionId).toBeNull();
    expect(result.current.runId).toBeNull();
    expect(result.current.messages).toEqual([]);
    expect(result.current.toolCalls).toEqual([]);
    expect(result.current.isStreaming).toBe(false);
    expect(result.current.error).toBeNull();
    expect(result.current.plan).toBeNull();
    expect(result.current.runStatus).toBeNull();
    expect(result.current.waitingFor).toBeNull();
    expect(result.current.workspace).toBeUndefined();
    expect(result.current.executor).toBeUndefined();
    expect(result.current.transport).toBeNull();
    expect(result.current.fallbackPolicy).toBeNull();
    expect(result.current.connectionState).toBe("idle");
    expect(result.current.agentEvents).toEqual([]);
    expect(result.current.tasks).toEqual([]);
    expect(result.current.agents).toEqual([]);
  });

  test("sendMessage adds user + assistant placeholder", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [], true);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hello");
    });

    // Should have user message + empty assistant placeholder
    expect(result.current.messages).toHaveLength(2);
    expect(result.current.messages[0].role).toBe("user");
    expect(result.current.messages[0].content).toBe("Hello");
    expect(result.current.messages[1].role).toBe("assistant");
    expect(result.current.messages[1].streaming).toBe(true);
  });

  test("sendMessage passes the complete integration boundary to streamChat", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, []);

    const skillSearch = {
      dynamicSurface: true,
      minCatalogSize: 8,
      surfaceCap: 14,
    };
    const { result } = renderHook(() =>
      useAstraChat({
        client,
        offeringId: "offer-test-model",
        allowSkills: ["s1"],
        allowTools: ["bash"],
        enabledTools: ["web_search", "web_fetch"],
        skillSearch,
        agentBinding: {
          id: "binding-1",
          capabilityServerRefs: { mcp: "tools", skills: "skills" },
        },
        runtimeProfile: "agent_binding_registry",
        executionBudget: { initialTurns: 3, hardTurnLimit: 12 },
        capabilities: ["multi_agent", "reflect"],
        explain: true,
        context: { source: "embedded-web-agent" },
        workspaceBinding: {
          kind: "server_sandbox",
          authority: "read_write",
        },
        executorBinding: {
          kind: "server_local",
          status: "online",
        },
      }),
    );

    act(() => {
      result.current.sendMessage("Hello");
    });

    expect(streamChatMock).toHaveBeenCalledTimes(1);
    const req = streamChatMock.mock.calls[0][0] as {
      allowSkills?: string[];
      allowTools?: string[];
      enabledTools?: string[];
      skillSearch?: typeof skillSearch;
      modelSelection?: { offeringId: string };
      agentBinding?: {
        id: string;
        capabilityServerRefs: { mcp: string; skills: string };
      };
      runtimeProfile?: string;
      executionBudget?: { initialTurns?: number; hardTurnLimit?: number };
      capabilities?: string[];
      explain?: boolean;
      context?: Record<string, unknown>;
      workspaceBinding?: { kind: string };
      executorBinding?: { kind: string };
    };
    expect(req.modelSelection).toEqual({ offeringId: "offer-test-model" });
    expect(req.allowSkills).toEqual(["s1"]);
    expect(req.allowTools).toEqual(["bash"]);
    expect(req.enabledTools).toEqual(["web_search", "web_fetch"]);
    expect(req.skillSearch).toEqual(skillSearch);
    expect(req.agentBinding).toEqual({
      id: "binding-1",
      capabilityServerRefs: { mcp: "tools", skills: "skills" },
    });
    expect(req.runtimeProfile).toBe("agent_binding_registry");
    expect(req.executionBudget).toEqual({
      initialTurns: 3,
      hardTurnLimit: 12,
    });
    expect(req.capabilities).toEqual(["multi_agent", "reflect"]);
    expect(req.explain).toBe(true);
    expect(req.context).toEqual({ source: "embedded-web-agent" });
    expect(req.workspaceBinding).toMatchObject({ kind: "server_sandbox" });
    expect(req.executorBinding).toMatchObject({ kind: "server_local" });
  });

  test("processes session_info event", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "session_info",
        session_id: "sess-1",
        run_id: "run-1",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    expect(result.current.sessionId).toBe("sess-1");
    expect(result.current.runId).toBe("run-1");
  });

  test("projects task board and agent lifecycle for embedded workspaces", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "task_board_snapshot",
        session_id: "s1",
        tasks: [
          {
            id: "task-1",
            title: "Review implementation",
            status: "in_progress",
            created_at: "2026-07-16T00:00:00.000Z",
            updated_at: "2026-07-16T00:00:00.000Z",
          },
        ],
      } as StreamEvent,
      {
        type: "agent_spawned",
        agent_id: "agent-1",
        run_id: "run-child",
        parent_run_id: "run-parent",
        agent_type: "code-review",
        description: "Review correctness",
        timestamp: 100,
      } as StreamEvent,
      {
        type: "agent_completed",
        agent_id: "agent-1",
        status: "completed",
        result_summary: "No critical findings",
        total_tool_calls: 4,
        timestamp: 200,
      } as StreamEvent,
    ]);

    const { result } = renderHook(() =>
      useAstraChat({ client, offeringId: "offer-test-model" }),
    );
    act(() => {
      result.current.sendMessage("Review");
    });

    expect(result.current.tasks).toEqual([
      expect.objectContaining({
        id: "task-1",
        status: "in_progress",
      }),
    ]);
    expect(result.current.agents).toEqual([
      expect.objectContaining({
        agentId: "agent-1",
        runId: "run-child",
        parentRunId: "run-parent",
        status: "completed",
        resultSummary: "No critical findings",
        totalToolCalls: 4,
        updatedAt: 200,
      }),
    ]);
    expect(result.current.agentEvents).toHaveLength(2);
  });

  test("processes text_delta events to build assistant content", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "text_delta", content: "Hello " } as StreamEvent,
      { type: "text_delta", content: "World" } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    const assistantMsg = result.current.messages.find(
      (m) => m.role === "assistant",
    );
    expect(assistantMsg?.content).toBe("Hello World");
  });

  test("streams a thinking block separately from the assistant answer", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "reasoning_delta", content: "Working" },
      { type: "text_delta", content: "Answer" },
      { type: "reasoning_delta", content: "…" },
    ], true);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
    act(() => result.current.sendMessage("one"));
    expect(result.current.messages[1]).toMatchObject({
      content: "Answer", thinking: { content: "Working…", done: false },
    });

    const stream = streamChatMock.mock.calls[0][1];
    act(() => stream.onEvent({ type: "reasoning_done" }));
    expect(result.current.messages[1]).toMatchObject({
      content: "Answer", thinking: { content: "Working…", done: true },
    });
  });

  test("accepts thinking aliases and ignores late progress on a finished message", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "thinking_delta", content: "In " },
      { type: "reasoning_message_content", content: "progress" },
      { type: "thinking_done" },
      { type: "run_finished", run_id: "root", owner_generation: 1, status: "completed", index: 1 },
      { type: "turn_complete", continuation_owner: "server", assistant_text: "Done" },
      { type: "thinking_delta", content: "late" },
    ]);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
    act(() => result.current.sendMessage("one"));
    expect(result.current.messages[1]).toMatchObject({
      content: "Done", streaming: false, thinking: { content: "In progress", done: true },
    });
  });

  test("keeps batched progress on its original assistant when the next turn starts", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [{ type: "reasoning_delta", content: "First" }], true);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
    act(() => result.current.sendMessage("one"));
    const first = streamChatMock.mock.calls[0][1];
    mockStreamEvents(streamChatMock, [{ type: "thinking_delta", content: "Second" }], true);
    act(() => {
      first.onEvent({ type: "reasoning_delta", content: " step" });
      result.current.sendMessage("two");
      first.onEvent({ type: "reasoning_delta", content: " stale" });
      first.onEvent({ type: "reasoning_done" });
    });
    expect(result.current.messages[1].thinking).toEqual({ content: "First step", done: false });
    expect(result.current.messages[3].thinking).toEqual({ content: "Second", done: false });
  });

  test("empty progress and replayed completion markers leave thinking absent", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "reasoning_delta", content: "" },
      { type: "reasoning_done" },
      { type: "thinking_done" },
      { type: "text_done", full_text: "Answer" },
    ]);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
    act(() => result.current.sendMessage("one"));
    expect(result.current.messages[1].thinking).toBeUndefined();
    expect(result.current.messages[1].content).toBe("Answer");
  });

  test("keeps batched text on the superseded assistant and streams only the replacement", () => {
    const { client, streamChatMock } = createMockClient();
    const closeFirst = mockStreamEvents(streamChatMock, [
      { type: "session_info", session_id: "session", run_id: "old" },
      { type: "text_delta", content: "first" },
    ], true);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
    act(() => result.current.sendMessage("one"));

    const first = streamChatMock.mock.calls[0][1];
    mockStreamEvents(streamChatMock, [
      { type: "session_info", session_id: "session", run_id: "new" },
      { type: "text_delta", content: "second" },
    ], true);
    act(() => {
      first.onEvent({ type: "text_delta", content: " partial" });
      result.current.sendMessage("two");
      first.onEvent({ type: "text_delta", content: " stale" });
    });

    expect(closeFirst).toHaveBeenCalledTimes(1);
    expect(result.current.runId).toBe("new");
    expect(result.current.messages.filter(message => message.role === "assistant")).toMatchObject([
      { content: "first partial", streaming: false },
      { content: "second", streaming: true },
    ]);
    act(() => result.current.stop());
    expect(result.current.messages.some(message => message.streaming)).toBe(false);
  });

  test("a rejected follow-up cannot report failure against the previous run", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "session_info", session_id: "session", run_id: "old" },
      { type: "run_finished", run_id: "old", owner_generation: 1, status: "completed", index: 1 },
    ]);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
    act(() => result.current.sendMessage("one"));
    expect(result.current.runId).toBe("old");
    expect(result.current.runStatus).toBe("completed");

    mockStreamEvents(streamChatMock, [{ type: "error", message: "rejected" }]);
    act(() => result.current.sendMessage("two"));
    expect(streamChatMock.mock.calls[1][0].sessionId).toBe("session");
    expect(result.current.runStatus).toBe("failed");
    expect(result.current.runId).toBeNull();
  });

  test("ignores late events from superseded streams", () => {
    const { client, streamChatMock } = createMockClient();
    const closeSpy = vi.fn();
    const callbacks: Array<(event: StreamEvent) => void> = [];
    streamChatMock.mockImplementation(
      (
        _params: unknown,
        opts: {
          onEvent: (event: StreamEvent) => void;
        },
      ) => {
        callbacks.push(opts.onEvent);
        return { close: closeSpy } as unknown as SSEClient;
      },
    );

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("first");
      result.current.sendMessage("second");
    });
    expect(callbacks).toHaveLength(2);

    act(() => {
      callbacks[0]({ type: "text_delta", content: "STALE" } as StreamEvent);
      callbacks[1]({ type: "text_delta", content: "fresh" } as StreamEvent);
    });

    const assistantMessages = result.current.messages.filter(
      (message) => message.role === "assistant",
    );
    expect(assistantMessages).toHaveLength(2);
    expect(assistantMessages[0].content).toBe("");
    expect(assistantMessages[1].content).toBe("fresh");
  });

  /** Aligns with real-world-scenarios / streamChat ordering (session → text → usage → complete). */
  test("processes session_info → text_deltas → usage → turn_complete", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "session_info", session_id: "s-w", run_id: "r-w" } as StreamEvent,
      { type: "text_delta", content: "Ok" } as StreamEvent,
      {
        type: "usage",
        prompt_tokens: 1,
        completion_tokens: 2,
        cache_creation_tokens: 0,
        cache_read_tokens: 0,
      } as StreamEvent,
      { type: "turn_complete" } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Go");
    });

    expect(result.current.sessionId).toBe("s-w");
    expect(result.current.runId).toBe("r-w");
    const assistant = result.current.messages.find(
      (m) => m.role === "assistant",
    );
    expect(assistant?.content).toBe("Ok");
    expect(assistant?.streaming).toBe(false);
    expect(result.current.usage.totalTokens).toBe(3);
  });

  test("accounts for runtime usage frames across requests and turns", async () => {
    const fetch = vi.spyOn(globalThis, "fetch");
    const enqueue = (id: string, frames: object[]) => {
      const events = [
        { type: "run_started", run_id: id },
        ...frames,
        { type: "run_finished", run_id: id, owner_generation: 1, status: "completed" },
      ];
      fetch.mockResolvedValueOnce(new Response(
        events.map(frame => `data: ${JSON.stringify(frame)}\n\n`).join("") + "data: [DONE]\n\n",
      ));
    };
    const request = {
      type: "usage", usage_scope: "logical_request_total",
      input_tokens: 2, cached_input_tokens: 3, cache_creation_tokens: 1, output_tokens: 4, total_tokens: 10,
    };
    try {
      const client = new AstraClient({ baseUrl: "https://example.test" });
      const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
      const send = async (id: string, frames: object[]) => {
        enqueue(id, frames);
        act(() => result.current.sendMessage(id));
        await waitFor(() => expect(result.current.runStatus).toBe("completed"));
        return result.current.usage;
      };

      const first = await send("one", [request, request]);
      expect(first).toEqual({
        promptTokens: 4, cacheReadTokens: 6, cacheCreationTokens: 2, completionTokens: 8, totalTokens: 20,
      });
      const totals = { input_tokens: 7, cached_input_tokens: 11, cache_creation_tokens: 2, output_tokens: 3, total_tokens: 23 };
      const second = await send("two", [
        request,
        { type: "usage", usage_scope: "run_total", ...totals, qualified_usage: totals },
        { type: "context_usage", ...totals },
      ]);
      expect(second).toEqual({
        promptTokens: 11, cacheReadTokens: 17, cacheCreationTokens: 4, completionTokens: 11, totalTokens: 43,
      });
      expect(await send("three", [{ type: "usage", usage_scope: "run_total", qualified_usage: null }])).toEqual(second);
      expect(await send("four", [
        { type: "usage", usage_scope: "run_total", input_tokens: 13, output_tokens: 5 },
      ])).toEqual({ ...second, promptTokens: 24, completionTokens: 16, totalTokens: 61 });
      const fifth = await send("five", [
        request, { type: "usage", usage_scope: "run_total", cache_creation_tokens: 2 },
      ]);
      expect(fifth).toEqual({
        promptTokens: 24, cacheReadTokens: 17, cacheCreationTokens: 6, completionTokens: 16, totalTokens: 63,
      });
      expect(await send("six", [
        request,
        { type: "usage", usage_scope: "run_total", input_tokens: 0, cached_input_tokens: 0,
          cache_creation_tokens: 0, output_tokens: 0, total_tokens: 0 },
        { type: "usage", input_tokens: -1, output_tokens: 1 },
        { type: "usage", input_tokens: Number.MAX_SAFE_INTEGER },
      ])).toEqual(fifth);
    } finally {
      fetch.mockRestore();
    }
  });

  test("preserves prompt totals and alternate cache fields on older usage frames", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [{
      type: "usage", prompt_tokens: 10, completion_tokens: 2,
      cache_read_input_tokens: 3, cache_creation_input_tokens: 1,
    }]);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
    act(() => result.current.sendMessage("usage"));
    expect(result.current.usage).toEqual({
      promptTokens: 10, completionTokens: 2, totalTokens: 12, cacheReadTokens: 3, cacheCreationTokens: 1,
    });
  });

  test("terminal run_total usage replaces live request deltas", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "usage",
        prompt_tokens: 10,
        completion_tokens: 2,
        cache_creation_tokens: 1,
        cache_read_tokens: 3,
        usage_scope: "request",
      } as StreamEvent,
      {
        type: "usage",
        prompt_tokens: 30,
        completion_tokens: 5,
        cache_creation_tokens: 4,
        cache_read_tokens: 9,
        usage_scope: "run_total",
      } as StreamEvent,
      { type: "turn_complete" } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("report usage");
    });

    expect(result.current.usage).toEqual({
      promptTokens: 30,
      completionTokens: 5,
      totalTokens: 35,
      cacheCreationTokens: 4,
      cacheReadTokens: 9,
    });
  });

  test("run_total replacement preserves usage from earlier turns", () => {
    const { client, streamChatMock } = createMockClient();
    const streams: StreamEvent[][] = [
      [
        { type: "usage", prompt_tokens: 10, completion_tokens: 2 } as StreamEvent,
        { type: "usage", prompt_tokens: 10, completion_tokens: 2, usage_scope: "run_total" } as StreamEvent,
        { type: "turn_complete" } as StreamEvent,
      ],
      [
        { type: "usage", prompt_tokens: 20, completion_tokens: 3 } as StreamEvent,
        { type: "usage", prompt_tokens: 20, completion_tokens: 3, usage_scope: "run_total" } as StreamEvent,
        { type: "turn_complete" } as StreamEvent,
      ],
    ];
    streamChatMock.mockImplementation((_params: unknown, opts: { onEvent: (e: StreamEvent) => void }) => {
      for (const event of streams.shift() ?? []) opts.onEvent(event);
      return { close: vi.fn() } as unknown as SSEClient;
    });

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => result.current.sendMessage("first"));
    act(() => result.current.sendMessage("second"));

    expect(result.current.usage.totalTokens).toBe(35);
    expect(result.current.usage.promptTokens).toBe(30);
    expect(result.current.usage.completionTokens).toBe(5);
  });

  test("authoritative text_done and turn_complete replace a divergent retry prefix", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "text_delta", content: "old partial" } as StreamEvent,
      { type: "text_done", full_text: "new complete" } as StreamEvent,
      {
        type: "turn_complete",
        assistant_text: "new complete",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("finish the answer");
    });

    const assistant = result.current.messages.find((message) => message.role === "assistant");
    expect(assistant?.content).toBe("new complete");
    expect(assistant?.streaming).toBe(false);
  });

  test("processes tool_call_start and tool_call_end", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "tool_call_start",
        call_id: "tc-1",
        tool: "bash",
        arguments: '{"command":"ls"}',
      } as StreamEvent,
      {
        type: "tool_call_end",
        call_id: "tc-1",
        result: "file1\nfile2",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("list files");
    });

    expect(result.current.toolCalls).toHaveLength(1);
    expect(result.current.toolCalls[0].tool).toBe("bash");
    expect(result.current.toolCalls[0].status).toBe("done");
    expect(result.current.toolCalls[0].result).toBe("file1\nfile2");
  });

  test("terminal-only replay reconstructs a tool and sparse duplicates cannot erase it", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "tool_call_end",
        call_id: "tc-terminal-only",
        tool: "introspect",
        arguments: { scope: "current_run" },
        result: { snapshot: "available" },
        status: "completed",
        success: true,
        duration_ms: 37,
      } as StreamEvent,
      {
        type: "tool_call_end",
        call_id: "tc-terminal-only",
        tool: "introspect",
        status: "completed",
        success: true,
      } as StreamEvent,
    ]);

    const { result } = renderHook(() =>
      useAstraChat({ client, offeringId: "offer-test-model" }),
    );
    act(() => {
      result.current.sendMessage("inspect runtime");
    });

    expect(result.current.toolCalls).toHaveLength(1);
    expect(result.current.toolCalls[0]).toMatchObject({
      callId: "tc-terminal-only",
      tool: "introspect",
      arguments: '{"scope":"current_run"}',
      result: '{"snapshot":"available"}',
      status: "done",
    });
  });

  test("preserves skipped tool_call_end status", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "tool_call_start",
        call_id: "tc-skip",
        tool: "read_file",
        arguments: '{"path":"README.md"}',
      } as StreamEvent,
      {
        type: "tool_call_end",
        call_id: "tc-skip",
        status: "skipped",
        skipped: true,
        success: true,
        result: "Duplicate call skipped.",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("read twice");
    });

    expect(result.current.toolCalls).toHaveLength(1);
    expect(result.current.toolCalls[0].status).toBe("skipped");
    expect(result.current.toolCalls[0].result).toBe("Duplicate call skipped.");
  });

  test("distinguishes cancelled transports from tool failures in the chat stream", async () => {
    const frames = [
      { type: "run_started", run_id: "root" },
      { type: "tool_transport_started", call_id: "cancel", tool: "search" },
      {
        type: "tool_transport_failed", call_id: "cancel", success: false,
        error_kind: "cancelled", error: "Cancelled before completion", duration_ms: 15,
      },
      { type: "tool_transport_failed", call_id: "offline", error_kind: "executor_offline" },
      { type: "tool_transport_completed", call_id: "failed", success: false },
      { type: "run_finished", run_id: "root", owner_generation: 1, status: "completed" },
    ];
    const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(
      frames.map(frame => `data: ${JSON.stringify(frame)}\n\n`).join("") + "data: [DONE]\n\n",
    ));
    try {
      const client = new AstraClient({ baseUrl: "https://example.test" });
      const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
      act(() => result.current.sendMessage("search"));
      await waitFor(() => expect(result.current.runStatus).toBe("completed"));
      expect(result.current.toolCalls).toMatchObject([
        {
          callId: "cancel", tool: "search", status: "cancelled", errorKind: "cancelled",
          result: "Cancelled before completion", durationMs: 15,
        },
        { callId: "offline", status: "error" },
        { callId: "failed", status: "error" },
      ]);
    } finally {
      fetch.mockRestore();
    }
  });

  test("projects raw tool_call and transport lifecycle into one bound tool card", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "tool_call",
        tool_call: {
          id: "tc-edge-1",
          function: {
            name: "edge_shell",
            arguments: '{"command":"pwd"}',
          },
        },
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
      } as StreamEvent,
      {
        type: "tool_routing_decision",
        call_id: "tc-edge-1",
        tool: "edge_shell",
        route: "edge_workspace",
        transport: "edge_ws",
      } as StreamEvent,
      {
        type: "tool_transport_completed",
        call_id: "tc-edge-1",
        tool: "edge_shell",
        result: { stdout: "/Users/test/project" },
        success: true,
        duration_ms: 12,
        transport: "edge_ledger",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("pwd");
    });

    expect(result.current.toolCalls).toHaveLength(1);
    expect(result.current.toolCalls[0]).toMatchObject({
      callId: "tc-edge-1",
      tool: "edge_shell",
      arguments: '{"command":"pwd"}',
      result: '{"stdout":"/Users/test/project"}',
      status: "done",
      workspace: {
        kind: "edge_workspace",
        cwd: "/Users/test/project",
      },
      executor: {
        kind: "edge_agent",
        executor_id: "edge-1",
      },
      transport: "edge_ledger",
      fallbackPolicy: "disabled",
      route: "edge_workspace",
      durationMs: 12,
    });
  });

  test("tracks run execution boundary and execution-blocked waiting state", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "run_started",
        run_id: "run-edge-1",
        session_id: "session-edge-1",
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
      } as StreamEvent,
      {
        type: "run_waiting",
        run_id: "run-edge-1",
        waiting_for: "  ",
        reason: "waiting: executor_offline",
        workspace: {
          kind: "edge_workspace",
          cwd: "/Users/test/project",
        },
        executor: {
          kind: "edge_agent",
          executor_id: "edge-1",
          status: "offline",
        },
        transport: "edge_ws",
        fallback_policy: "disabled",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("review");
    });

    expect(result.current.runId).toBe("run-edge-1");
    expect(result.current.runStatus).toBe("blocked");
    expect(result.current.waitingFor).toBe("executor_offline");
    expect(result.current.workspace).toMatchObject({
      kind: "edge_workspace",
      cwd: "/Users/test/project",
    });
    expect(result.current.executor).toMatchObject({
      kind: "edge_agent",
      executor_id: "edge-1",
      status: "offline",
    });
    expect(result.current.transport).toBe("edge_ws");
    expect(result.current.fallbackPolicy).toBe("disabled");
    expect(result.current.isStreaming).toBe(false);
    expect(result.current.connectionState).toBe("disconnected");
    expect(result.current.messages.at(-1)?.streaming).toBe(false);
  });

  test("finalizes the UI on a paused lifecycle boundary", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "run_paused", run_id: "run-paused-1" } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("review");
    });

    expect(result.current.runStatus).toBe("paused");
    expect(result.current.isStreaming).toBe(false);
    expect(result.current.connectionState).toBe("disconnected");
    expect(result.current.messages.at(-1)?.streaming).toBe(false);
  });

  test("keeps an admitted run unconfirmed when its error stream loses the terminal", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "run_started", run_id: "run-failed-1" } as StreamEvent,
      {
        type: "run_error",
        run_id: "run-failed-1",
        message: "executor crashed",
        workspace: {
          kind: "edge_workspace",
          cwd: "/Users/test/project",
        },
        executor: {
          kind: "edge_agent",
          executor_id: "edge-1",
          status: "degraded",
        },
        transport: "edge_ws",
        fallback_policy: "disabled",
      } as StreamEvent,
      { type: "error", run_id: "run-failed-1", code: "stream_observation_interrupted",
        message: "Run outcome was not confirmed", error_kind: "stream_transport", retryable: false } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("review");
    });

    expect(result.current.runId).toBe("run-failed-1");
    expect(result.current.runStatus).toBeNull();
    expect(result.current.waitingFor).toBeNull();
    expect(result.current.error).toContain("executor crashed");
    expect(result.current.error).toContain("Run outcome was not confirmed");
    expect(result.current.isStreaming).toBe(false);
    expect(result.current.workspace).toMatchObject({
      kind: "edge_workspace",
      cwd: "/Users/test/project",
    });
    expect(result.current.executor).toMatchObject({
      kind: "edge_agent",
      executor_id: "edge-1",
    });
  });

  test.each([
    [undefined, "user_resume"],
    ["  ", "user_resume"],
    [" Waiting: budget_exhausted ", "budget_exhausted"],
  ] as const)("tracks the owned pause after interruption with waiting_for %j", (waitingFor, expected) => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "run_started", run_id: "run-paused-1" },
      {
        type: "run_interrupted",
        run_id: "run-paused-1",
        kind: "budget_exhausted",
        message: "Budget exhausted. You can continue.",
        resumable: true,
        workspace: {
          kind: "server_sandbox",
          cwd: "/tmp/astra-workspaces/run-paused-1",
        },
        executor: {
          kind: "server_local",
          executor_id: "server-runtime",
          status: "online",
        },
        transport: "server_local",
        fallback_policy: "disabled",
      } as StreamEvent,
      { type: "run_finished", run_id: "run-paused-1", owner_generation: 4, status: "paused", waiting_for: waitingFor },
      { type: "turn_complete", continuation_owner: "server" },
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("review");
    });

    expect(result.current.runId).toBe("run-paused-1");
    expect(result.current.runStatus).toBe("paused");
    expect(result.current.waitingFor).toBe(expected);
    expect(result.current.isStreaming).toBe(false);
    expect(result.current.workspace).toMatchObject({
      kind: "server_sandbox",
      cwd: "/tmp/astra-workspaces/run-paused-1",
    });
    expect(result.current.executor).toMatchObject({
      kind: "server_local",
      executor_id: "server-runtime",
    });
    expect(result.current.transport).toBe("server_local");
    expect(result.current.fallbackPolicy).toBe("disabled");
  });

  test("updates run execution boundary from pause, resume, and terminal events", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "run_paused",
        run_id: "run-life-1",
        workspace: { kind: "server_sandbox", cwd: "/tmp/astra/run-life-1" },
        executor: {
          kind: "server_local",
          executor_id: "server-runtime",
          status: "online",
        },
        transport: "server_local",
        fallback_policy: "disabled",
      } as StreamEvent,
      {
        type: "run_resumed",
        run_id: "run-life-1",
        workspace: { kind: "edge_workspace", cwd: "/repo" },
        executor: {
          kind: "edge_agent",
          executor_id: "edge-1",
          status: "online",
        },
        transport: "edge_ws",
        fallback_policy: "disabled",
      } as StreamEvent,
      { owner_generation: 4,
        type: "run_finished",
        run_id: "run-life-1",
        status: "completed",
        workspace: { kind: "edge_workspace", cwd: "/repo" },
        executor: {
          kind: "edge_agent",
          executor_id: "edge-1",
          status: "online",
        },
        transport: "edge_ledger",
        fallback_policy: "disabled",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("review");
    });

    expect(result.current.runId).toBe("run-life-1");
    expect(result.current.runStatus).toBe("completed");
    expect(result.current.waitingFor).toBeNull();
    expect(result.current.workspace).toMatchObject({
      kind: "edge_workspace",
      cwd: "/repo",
    });
    expect(result.current.executor).toMatchObject({
      kind: "edge_agent",
      executor_id: "edge-1",
    });
    expect(result.current.transport).toBe("edge_ledger");
    expect(result.current.fallbackPolicy).toBe("disabled");
  });

  test("processes usage event", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "usage",
        prompt_tokens: 100,
        completion_tokens: 50,
        cache_creation_tokens: 10,
        cache_read_tokens: 5,
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    expect(result.current.usage.promptTokens).toBe(100);
    expect(result.current.usage.completionTokens).toBe(50);
    expect(result.current.usage.totalTokens).toBe(150);
    expect(result.current.usage.cacheCreationTokens).toBe(10);
    expect(result.current.usage.cacheReadTokens).toBe(5);
  });

  test("processes error event", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "error", message: "Server error" } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    expect(result.current.error).toBe("Server error");
    expect(result.current.isStreaming).toBe(false);
    expect(result.current.runStatus).toBe("failed");
  });

  test("keeps a retryable transport error open for reconnect", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "error", message: "temporary disconnect", retryable: true } as StreamEvent,
    ], true);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    expect(result.current.error).toBe("temporary disconnect");
    expect(result.current.isStreaming).toBe(true);
    expect(result.current.runStatus).toBe("running");
  });

  test.each(["completed", "failed", "cancelled"])(
    "Run %s removes missing tool endings without changing observed results",
    (status) => {
      const { client, streamChatMock } = createMockClient();
      mockStreamEvents(streamChatMock, [
        { type: "tool_call_start", call_id: "missing", tool: "bash" },
        { type: "tool_call_start", call_id: "observed", tool: "bash" },
        { type: "tool_call_end", call_id: "observed", tool: "bash", status: "error", success: false, result: "real failure" },
        { owner_generation: 4, type: "run_finished", run_id: "r1", status },
        ...(status === "completed" ? [{ type: "turn_complete", continuation_owner: "server" }] : []),
      ] as StreamEvent[]);
      const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));
      act(() => result.current.sendMessage("Hello"));
      expect(result.current.runStatus).toBe(status);
      expect(result.current.isStreaming).toBe(false);
      expect(result.current.toolCalls).toHaveLength(1);
      expect(result.current.toolCalls[0]).toMatchObject({
        callId: "observed", status: "error", result: "real failure",
      });
    },
  );

  test.each(["completed", "failed", "cancelled"])("owner %s settles a prior diagnostic", (status) => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "run_started", run_id: "root" },
      { type: "run_error", run_id: "child", message: "child diagnostic" },
      { type: "run_error", run_id: "root", message: "provisional failure" },
      { type: "run_finished", run_id: "root", owner_generation: 4, status,
        ...(status === "failed" ? { error: "owner-selected cause" } : {}) },
      ...(status === "completed" ? [{ type: "turn_complete", continuation_owner: "server" }] : []),
    ] as StreamEvent[]);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));
    act(() => result.current.sendMessage("continue"));
    expect(result.current.runId).toBe("root");
    expect(result.current.runStatus).toBe(status);
    expect(result.current.isStreaming).toBe(false);
    if (status === "completed") expect(result.current.error).toBeNull();
    if (status === "failed") expect(result.current.error).toBe("owner-selected cause");
  });

  test.each(["completed", "failed", "cancelled", "paused", "delegated"])("observation loss preserves owner %s", (status) => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "run_started", run_id: "root" },
      { type: "run_finished", run_id: "root", owner_generation: 4, status },
      { type: "error", run_id: "root", code: "stream_observation_interrupted",
        error_kind: "stream_transport", retryable: false, message: "Final projection was interrupted" },
    ] as StreamEvent[]);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));
    act(() => result.current.sendMessage("continue"));
    expect(result.current.runStatus).toBe(status);
    expect(result.current.isStreaming).toBe(false);
    expect(result.current.error).toContain("Final projection was interrupted");
  });

  test("unstamped failure remains unconfirmed and an attempt error remains recoverable", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "run_started", run_id: "root" },
      { type: "run_finished", run_id: "root", status: "failed", error: "unstamped fallback" },
      { type: "error", run_id: "root", error_kind: "context_window", message: "recovering context", retryable: false },
      { type: "text_delta", content: "recovered text" },
      { type: "run_finished", run_id: "root", owner_generation: 4, status: "completed" },
      { type: "turn_complete", continuation_owner: "server" },
    ] as StreamEvent[]);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));
    act(() => result.current.sendMessage("continue"));
    expect(result.current.runStatus).toBe("completed");
    expect(result.current.messages.at(-1)?.content).toBe("recovered text");
    expect(result.current.error).toBeNull();
  });

  test("owned completion projection finalizes assistant message", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "text_delta", content: "done" } as StreamEvent,
      { owner_generation: 4, status: "completed", type: "run_finished", run_id: "r1" } as StreamEvent,
      { type: "turn_complete", continuation_owner: "server" },
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    const lastMsg = result.current.messages[result.current.messages.length - 1];
    expect(lastMsg.streaming).toBe(false);
    expect(lastMsg.content).toBe("done");
    expect(result.current.isStreaming).toBe(false);
  });

  test.each([true, false, undefined])("keeps the root cancellation Context fact (%s)", observation => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "run_started", run_id: "root" },
      { owner_generation: 4, type: "run_finished", run_id: "child", status: "cancelled", context_not_saved: !observation },
      { owner_generation: 4, type: "run_finished", run_id: "root", status: "cancelled", context_not_saved: observation },
    ]);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));
    act(() => result.current.sendMessage("hello"));
    expect(result.current.messages.at(-1)?.contextNotSaved).toBe(observation ?? null);
    expect(result.current.runId).toBe("root");
    expect(result.current.runStatus).toBe("cancelled");
  });

  test("unmount releases the current chat reader after a session switch", async () => {
    const firstCancel = vi.fn();
    const secondCancel = vi.fn();
    const first = new ReadableStream<Uint8Array>({ cancel: firstCancel });
    const second = new ReadableStream<Uint8Array>({ cancel: secondCancel });
    const fetch = vi.spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(new Response(first))
      .mockResolvedValueOnce(new Response(second));
    const client = new AstraClient({ baseUrl: "https://example.test" });
    const { result, rerender, unmount } = renderHook(
      (sessionId) => useAstraChat({ client, offeringId: "fixture", sessionId }),
      { initialProps: "first", reactStrictMode: true },
    );
    try {
      act(() => result.current.sendMessage("one"));
      await waitFor(() => expect(first.locked).toBe(true));
      rerender("second");
      await waitFor(() => expect(first.locked).toBe(false));
      act(() => result.current.sendMessage("two"));
      await waitFor(() => expect(second.locked).toBe(true));
      const signal = fetch.mock.calls[1][1]?.signal;
      rerender("second");
      expect(signal?.aborted).toBe(false);
      unmount();
      expect(signal?.aborted).toBe(true);
      await waitFor(() => expect(second.locked).toBe(false));
      expect(firstCancel).toHaveBeenCalledTimes(1);
      expect(secondCancel).toHaveBeenCalledTimes(1);
      expect(fetch).toHaveBeenCalledTimes(2);
    } finally {
      fetch.mockRestore();
    }
  });

  test.each(["active", "completed", "paused"] as const)("restoring an Activity with a %s chat", phase => {
    const { client, streamChatMock } = createMockClient();
    const events: StreamEvent[] = [
      { type: "session_info", session_id: "s1", run_id: "r1" },
      { type: "text_delta", content: "partial" },
    ];
    if (phase === "completed") {
      events.push(
        { type: "run_finished", run_id: "r1", owner_generation: 1, status: "completed" },
        { type: "turn_complete", continuation_owner: "server", assistant_text: "final" },
      );
    }
    if (phase === "paused") events.push({ type: "run_paused", run_id: "r1" });
    const close = mockStreamEvents(streamChatMock, events, true);
    let chat!: ReturnType<typeof useAstraChat>;
    function Consumer() {
      chat = useAstraChat({ client, offeringId: "fixture", sessionId: "s1" });
      return null;
    }
    const tree = (mode: "hidden" | "visible") =>
      createElement(Activity, { mode }, createElement(Consumer));
    const { rerender, unmount } = render(tree("visible"), { reactStrictMode: true });
    act(() => chat.sendMessage("one"));
    expect(chat.isStreaming).toBe(phase === "active");
    expect(chat.connectionState).toBe(phase === "active" ? "connected" : "idle");
    rerender(tree("hidden"));
    rerender(tree("visible"));
    expect(close).toHaveBeenCalledTimes(1);
    expect(chat.connectionState).toBe(phase === "active" ? "disconnected" : "idle");
    expect(chat.isStreaming).toBe(false);
    expect(chat.runId).toBe("r1");
    expect(chat.runStatus).toBe(phase === "active" ? null : phase);
    expect(chat.messages.at(-1)).toMatchObject({
      content: phase === "completed" ? "final" : "partial", streaming: false,
    });
    if (phase === "active") expect(chat.error).toContain("before its owner outcome was confirmed");
    else expect(chat.error).toBeNull();
    unmount();
  });

  test("stop() aborts stream and finalizes", () => {
    const { client, streamChatMock } = createMockClient();
    // Don't fire run_finished so we stay in streaming state
    mockStreamEvents(streamChatMock, [
      { type: "text_delta", content: "partial" } as StreamEvent,
      {
        type: "tool_call_start",
        call_id: "tc-running",
        tool: "bash",
        arguments: '{"command":"sleep 30"}',
      } as StreamEvent,
    ], true);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    // Still streaming (no run_finished)
    expect(result.current.isStreaming).toBe(true);

    act(() => {
      result.current.stop();
    });

    expect(result.current.isStreaming).toBe(false);
    expect(result.current.connectionState).toBe("idle");
    expect(result.current.toolCalls[0]).toMatchObject({
      callId: "tc-running",
      status: "cancelled",
    });
  });

  test("reset() clears all state", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      { type: "session_info", session_id: "sess-1" } as StreamEvent,
      { type: "text_delta", content: "text" } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    expect(result.current.messages.length).toBeGreaterThan(0);

    act(() => {
      result.current.reset();
    });

    expect(result.current.sessionId).toBeNull();
    expect(result.current.messages).toEqual([]);
    expect(result.current.isStreaming).toBe(false);
    expect(result.current.connectionState).toBe("idle");
  });

  test("agent events are tracked", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "agent_delegated",
        agent_id: "a1",
        role: "coder",
        task: "implement feature",
      } as StreamEvent,
      {
        type: "agent_completed",
        agent_id: "a1",
        status: "completed",
        result: "ok",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    expect(result.current.agentEvents).toHaveLength(2);
    expect(result.current.agentEvents[0].type).toBe("agent_delegated");
    expect(result.current.agentEvents[1].type).toBe("agent_completed");
  });

  test("agent lifecycle unhappy path events are tracked with execution bindings", () => {
    const { client, streamChatMock } = createMockClient();
    const workspace = {
      kind: "edge_workspace",
      display_name: "MacBook Pro",
      cwd: "/Users/test/project",
      authority: "read_write",
      fallback_policy: "disabled",
    };
    const executor = {
      kind: "edge_agent",
      executor_id: "edge-1",
      display_name: "MacBook Pro",
      transport: "edge_ws",
      status: "offline",
    };
    mockStreamEvents(streamChatMock, [
      {
        type: "agent_spawned",
        agent_id: "a1",
        run_id: "child-1",
        parent_run_id: "root-1",
        agent_type: "code-review",
        description: "Review branch",
        workspace,
        executor,
        transport: "edge_ws",
        fallback_policy: "disabled",
      } as StreamEvent,
      {
        type: "agent_waiting",
        agent_id: "a1",
        run_id: "child-1",
        status: "waiting",
        reason: "executor_offline",
        workspace,
        executor,
        transport: "edge_ws",
        fallback_policy: "disabled",
      } as StreamEvent,
      {
        type: "agent_failed",
        agent_id: "a1",
        status: "failed",
        error: "executor offline",
        workspace,
        executor,
        transport: "edge_ws",
        fallback_policy: "disabled",
      } as StreamEvent,
      {
        type: "agent_cancelled",
        agent_id: "a2",
        status: "cancelled",
        reason: "parent stopped",
        workspace,
        executor,
        transport: "edge_ws",
        fallback_policy: "disabled",
      } as StreamEvent,
      {
        type: "agent_interrupted",
        agent_id: "a3",
        status: "interrupted",
        reason: "stop requested",
        partial_summary: "partial review",
        workspace,
        executor,
        transport: "edge_ws",
        fallback_policy: "disabled",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("review");
    });

    expect(result.current.agentEvents.map((event) => event.type)).toEqual([
      "agent_spawned",
      "agent_waiting",
      "agent_failed",
      "agent_cancelled",
      "agent_interrupted",
    ]);
    expect(result.current.agentEvents[1]).toMatchObject({
      type: "agent_waiting",
      workspace: { kind: "edge_workspace", cwd: "/Users/test/project" },
      executor: { kind: "edge_agent", executor_id: "edge-1" },
      transport: "edge_ws",
      fallback_policy: "disabled",
    });
  });

  test("plan events create and update plan state", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "plan_created",
        plan: {
          plan_id: "p1",
          title: "Test Plan",
          subtasks: [
            { id: "s1", title: "Step 1" },
            { id: "s2", title: "Step 2" },
          ],
        },
      } as unknown as StreamEvent,
      {
        type: "plan_step_start",
        step: "s1",
      } as StreamEvent,
      {
        type: "plan_step_done",
        step: "s1",
        result: "success",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));

    act(() => {
      result.current.sendMessage("Hi");
    });

    expect(result.current.plan).not.toBeNull();
    expect(result.current.plan?.title).toBe("Test Plan");
    expect(result.current.plan?.subtasks).toHaveLength(2);
    expect(result.current.plan?.subtasks[0].status).toBe("done");
    expect(result.current.plan?.subtasks[1].status).toBe("pending");
    expect(result.current.plan?.activeStepId).toBeUndefined();
  });

  test("plan_step_done clears only the matching active step", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "plan_created",
        plan: { subtasks: [{ id: "s1", title: "First" }, { id: "s2", title: "Second" }] },
      },
      { type: "plan_step_start", step: "s1" },
      { type: "plan_step_start", step: "Second", subtask_id: "s2" },
      { type: "plan_step_done", step: "s1", result: "success" },
    ], true);
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "offer-test-model" }));
    act(() => result.current.sendMessage("Hi"));

    expect(result.current.plan?.activeStepId).toBe("s2");
    expect(result.current.plan?.subtasks.map((s) => s.status)).toEqual(["done", "running"]);

    const stream = streamChatMock.mock.calls[0][1];
    act(() => stream.onEvent({
      type: "plan_step_done", step: "Second", subtask_id: "s2", result: "timed_out",
    }));
    expect(result.current.plan?.subtasks[1].status).toBe("error");
    expect(result.current.plan?.activeStepId).toBeUndefined();
  });

  test("plan_step_done failed aliases mark the step as error", () => {
    const { client, streamChatMock } = createMockClient();
    mockStreamEvents(streamChatMock, [
      {
        type: "plan_created",
        plan: {
          plan_id: "p1",
          title: "Test Plan",
          subtasks: [{ id: "s1", title: "Step 1" }],
        },
      } as unknown as StreamEvent,
      {
        type: "plan_step_done",
        subtask_id: "s1",
        step: "s1",
        result: "timed_out",
      } as StreamEvent,
    ]);

    const { result } = renderHook(() =>
      useAstraChat({ client, offeringId: "offer-test-model" }),
    );

    act(() => {
      result.current.sendMessage("Hi");
    });

    expect(result.current.plan?.subtasks[0].status).toBe("error");
  });
});

// ─── useAstraRun ───────────────────────────────────────────────────

describe("useAstraRun", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  test("skips replay when there are no new durable events", async () => {
    const { client, getRunStatusMock, getRunEventReplayMock } = createMockClient();
    getRunStatusMock.mockResolvedValue({ status: "running", eventsCount: 0 });
    const { result } = renderHook(() => useAstraRun({ client, runId: "run-1" }));

    await act(async () => { await vi.advanceTimersByTimeAsync(0); });

    expect(getRunStatusMock).toHaveBeenCalledWith("run-1", expect.any(AbortSignal));
    expect(getRunEventReplayMock).not.toHaveBeenCalled();
    expect(result.current.status).toBe("running");
  });

  test("a null terminal watermark cannot stop polling before the final replay", async () => {
    const run = { run_id: "run-1", session_id: "s1", status: "completed" };
    const event = { type: "text_delta", index: 0, content: "final answer" };
    const fetch = vi.spyOn(globalThis, "fetch")
      .mockRejectedValue(new Error("Unexpected extra poll"))
      .mockResolvedValueOnce(Response.json({ ...run, events_count: null }))
      .mockResolvedValueOnce(Response.json({ ...run, events_count: 1 }))
      .mockResolvedValueOnce(new Response(`data: ${JSON.stringify(event)}\n\nid: 1\ndata: [DONE]\n\n`));
    const client = new AstraClient({ baseUrl: "https://example.test" });
    const { result, unmount } = renderHook(() => useAstraRun({ client, runId: "run-1" }));
    try {
      await act(async () => { await vi.advanceTimersByTimeAsync(0); });
      expect(result.current.status).toBeNull();
      expect(result.current.error).toMatchObject({ message: "Invalid Run event watermark" });
      await act(async () => { await vi.advanceTimersByTimeAsync(6000); });
      expect(fetch).toHaveBeenCalledTimes(3);
      expect(String(fetch.mock.calls[2][0])).toContain("last_index=0");
      expect(result.current.events).toEqual([event]);
      expect(result.current.status).toBe("completed");
      expect(result.current.error).toBeNull();
    } finally {
      unmount();
      fetch.mockRestore();
    }
  });

  test("uses durable indexes and stops automatically after the final replay", async () => {
    const { client, getRunStatusMock, getRunEventReplayMock } = createMockClient();
    getRunStatusMock
      .mockResolvedValueOnce({ status: "running", eventsCount: 7 })
      .mockResolvedValueOnce({ status: "running", eventsCount: 7 })
      .mockResolvedValue({ status: "completed", eventsCount: 14 });
    getRunEventReplayMock
      .mockResolvedValueOnce({ nextEventIndex: 7, events: [{ type: "text_delta", content: "a", index: 4 }] })
      .mockResolvedValueOnce({ nextEventIndex: 14, events: [
        { type: "usage", prompt_tokens: 1 },
        { type: "run_finished", run_id: "run-1", owner_generation: 1, status: "completed", index: 13 },
      ] });
    const { result } = renderHook(() =>
      useAstraRun({ client, runId: "run-1", pollIntervalMs: 1000 }),
    );

    await act(async () => { await vi.advanceTimersByTimeAsync(1000); });
    expect(result.current.events).toHaveLength(1);
    expect(getRunEventReplayMock).toHaveBeenCalledTimes(1);

    await act(async () => { await vi.advanceTimersByTimeAsync(10_000); });
    expect(result.current.status).toBe("completed");
    expect(result.current.events).toHaveLength(3);
    expect(getRunStatusMock).toHaveBeenCalledTimes(3);
    expect(getRunEventReplayMock.mock.calls.map(([, cursor, opts]) => [cursor, opts.mode])).toEqual([
      [0, "replay"], [7, "replay"],
    ]);
  });

  test("does not overlap a slow replay and aborts it on run change", async () => {
    const { client, getRunStatusMock, getRunEventReplayMock } = createMockClient();
    getRunStatusMock.mockResolvedValue({ status: "running", eventsCount: 1 });
    let finishOld!: (replay: Awaited<ReturnType<AstraClient["getRunEventReplay"]>>) => void;
    getRunEventReplayMock
      .mockImplementationOnce(() => new Promise(resolve => { finishOld = resolve; }))
      .mockResolvedValueOnce({ nextEventIndex: 1, events: [{ type: "text_delta", content: "new", index: 0 }] });
    const { result, rerender } = renderHook(
      ({ runId }) => useAstraRun({ client, runId, pollIntervalMs: 1000 }),
      { initialProps: { runId: "old" } },
    );
    await act(async () => { await vi.advanceTimersByTimeAsync(5000); });
    const oldSignal = getRunEventReplayMock.mock.calls[0][2].signal;
    expect(getRunEventReplayMock).toHaveBeenCalledTimes(1);
    expect(getRunStatusMock).toHaveBeenCalledTimes(1);

    rerender({ runId: "new" });
    expect(oldSignal.aborted).toBe(true);
    await act(async () => {
      finishOld({ nextEventIndex: 13, events: [{ type: "text_delta", content: "old", index: 12 }] });
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(getRunEventReplayMock.mock.calls[1][1]).toBe(0);
    expect(result.current.events).toEqual([{ type: "text_delta", content: "new", index: 0 }]);
  });

  test("drains the newer tail when a completed replay is behind the status watermark", async () => {
    const { client, getRunStatusMock, getRunEventReplayMock } = createMockClient();
    getRunStatusMock.mockResolvedValue({ status: "completed", explainRequested: true, eventsCount: 10 });
    getRunEventReplayMock
      .mockResolvedValueOnce({
        nextEventIndex: 8,
        events: [{ type: "run_finished", run_id: "run-1", owner_generation: 1, status: "completed", index: 7 }],
      })
      .mockResolvedValueOnce({ nextEventIndex: 10, events: [{ type: "artifact_publication", index: 9 }] });
    const { result, rerender } = renderHook(
      ({ delay }) => useAstraRun({ client, runId: "run-1", pollIntervalMs: delay }),
      { initialProps: { delay: 2000 } },
    );

    await act(async () => { await vi.advanceTimersByTimeAsync(0); });
    rerender({ delay: 5000 });
    expect(result.current.status).toBeNull();
    expect(result.current.events.map(event => event.index)).toEqual([7]);

    await act(async () => { await vi.advanceTimersByTimeAsync(20_000); });
    expect(getRunEventReplayMock.mock.calls.map(([, index]) => index)).toEqual([0, 8]);
    expect(result.current.events.map(event => event.index)).toEqual([7, 9]);
  });

  test("reconciles a paused Explain after a finite replay already covered the pause", async () => {
    const publication = {
      type: "artifact_publication", schema_version: 1, run_id: "run-1", turn_id: "turn-1",
      execution_owner_generation: 1, artifact_type: "explain_analyze_snapshot", recorded: false,
      status: "unavailable", reason_code: "run_paused_before_publication", message: "Paused",
    };
    let status = "running";
    const paths: string[] = [];
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(async input => {
      const url = new URL(String(input));
      if (!url.pathname.endsWith("/stream")) {
        return Response.json({ run_id: "run-1", status, explain_requested: true, events_count: 8 });
      }
      paths.push(url.search);
      const event = url.searchParams.get("replay_only") === "true"
        ? { type: "run_finished", run_id: "run-1", status: "paused", index: 7 }
        : publication;
      return new Response(`data: ${JSON.stringify(event)}\n\nid: 8\ndata: [DONE]\n\n`);
    });
    try {
      const client = new AstraClient({ baseUrl: "https://example.test" });
      const { result, unmount } = renderHook(() => useAstraRun({ client, runId: "run-1" }));
      await act(async () => { await vi.advanceTimersByTimeAsync(0); });
      status = "paused";
      await act(async () => { await vi.advanceTimersByTimeAsync(6000); });

      expect(result.current.status).toBe("paused");
      expect(result.current.events).toContainEqual(publication);
      expect(paths).toEqual(["?last_index=0&replay_only=true", "?last_index=8&replay_only=false&reconcile_pause=true"]);

      status = "running";
      await act(async () => { await vi.advanceTimersByTimeAsync(2000); });
      expect(result.current.status).toBe("running");
      expect(paths).toHaveLength(2);
      unmount();
    } finally {
      fetch.mockRestore();
    }
  });

  test("uses the confirmed watermark when Explain pauses again during reconciliation", async () => {
    let eventsCount = 8;
    const cursors: number[] = [];
    const publication = {
      type: "artifact_publication", schema_version: 1, run_id: "run-1", turn_id: "turn-1",
      execution_owner_generation: 1, artifact_type: "explain_analyze_snapshot", recorded: false,
      status: "unavailable", reason_code: "run_paused_before_publication", message: "Paused",
    };
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(async input => {
      const url = new URL(String(input));
      if (!url.pathname.endsWith("/stream")) {
        return Response.json({ run_id: "run-1", status: "paused", explain_requested: true, events_count: eventsCount });
      }
      expect(url.searchParams.get("reconcile_pause")).toBe("true");
      cursors.push(Number(url.searchParams.get("last_index")));
      eventsCount = Math.max(eventsCount, 10);
      return new Response(`data: ${JSON.stringify(publication)}\n\nid: ${eventsCount}\ndata: [DONE]\n\n`);
    });
    try {
      const client = new AstraClient({ baseUrl: "https://example.test" });
      const { result, unmount } = renderHook(() => useAstraRun({ client, runId: "run-1" }));
      await act(async () => { await vi.advanceTimersByTimeAsync(4000); });

      expect(cursors).toEqual([0]);
      expect(result.current.events).toEqual([publication]);

      eventsCount = 12;
      await act(async () => { await vi.advanceTimersByTimeAsync(4000); });
      expect(cursors).toEqual([0, 10]);
      expect(result.current.events).toEqual([publication, publication]);
      unmount();
    } finally {
      fetch.mockRestore();
    }
  });

  test("resumes polling when Explain resumes before its pause attachment", async () => {
    let paused = true;
    const resumed = { type: "run_resumed", run_id: "run-1", index: 8 };
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(async input => {
      const url = new URL(String(input));
      if (url.pathname.endsWith("/stream")) {
        paused = false;
        const encoder = new TextEncoder();
        return new Response(new ReadableStream({
          start(writer) {
            writer.enqueue(encoder.encode(`data: ${JSON.stringify(resumed)}\n\n`));
            if (url.searchParams.get("reconcile_pause") === "true") {
              writer.enqueue(encoder.encode("id: 9\ndata: [DONE]\n\n"));
              writer.close();
            }
          },
        }));
      }
      return Response.json({
        run_id: "run-1", explain_requested: true,
        status: paused ? "paused" : "running", events_count: paused ? 8 : 9,
      });
    });
    try {
      const client = new AstraClient({ baseUrl: "https://example.test" });
      const { result, unmount } = renderHook(() => useAstraRun({ client, runId: "run-1" }));
      await act(async () => { await vi.advanceTimersByTimeAsync(4000); });
      expect(result.current.status).toBe("running");
      expect(result.current.events).toEqual([resumed]);
      expect(result.current.isPolling).toBe(false);
      unmount();
    } finally {
      fetch.mockRestore();
    }
  });

  test("sets error on polling failure", async () => {
    const { client, getRunStatusMock } = createMockClient();
    getRunStatusMock.mockRejectedValue(new Error("Network error"));
    const { result } = renderHook(() => useAstraRun({ client, runId: "run-1" }));

    await act(async () => { await vi.advanceTimersByTimeAsync(0); });

    expect(result.current.error).toMatchObject({ message: "Network error" });
  });
});

test("a completed observation without an owner outcome stops loading and keeps the admitted identity", async () => {
  const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(
    'data: {"type":"run_started","run_id":"root"}\n\n'
    + 'data: {"type":"text_delta","content":"Useful partial answer"}\n\n'
    + 'data: [DONE]\n\n'));
  try {
    const client = new AstraClient({ baseUrl: "https://example.test" });
    const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
    act(() => result.current.sendMessage("continue"));
    await waitFor(() => expect(result.current.isStreaming).toBe(false));
    expect(result.current.runId).toBe("root");
    expect(result.current.runStatus).toBeNull();
    expect(result.current.error).toContain("before its owner outcome");
    expect(result.current.messages.at(-1)?.content).toBe("Useful partial answer");
    expect(fetch).toHaveBeenCalledTimes(1);
  } finally {
    fetch.mockRestore();
  }
});


test.each([
  ["completed", true], ["paused", true], ["completed", false], ["paused", false],
] as const)("keeps %s ownership separate from final response confirmation (%s)", async (status, project) => {
  let controller!: ReadableStreamDefaultController<Uint8Array>;
  const cancel = vi.fn();
  const body = new ReadableStream<Uint8Array>({ start(value) { controller = value; }, cancel });
  const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(body));
  const emit = (...events: unknown[]) => controller.enqueue(new TextEncoder().encode(
    events.map(event => 'data: ' + JSON.stringify(event) + '\n\n').join("")));
  const client = new AstraClient({ baseUrl: "https://example.test" });
  const { result, unmount } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
  try {
    act(() => result.current.sendMessage("continue"));
    emit({ type: "run_started", run_id: "root" }, { type: "text_delta", content: "Useful partial answer" });
    await waitFor(() => expect(result.current.runStatus).toBe("running"));
    emit({ type: "run_waiting", run_id: "root", waiting_for: "user_resume", execution_live: false },
      { type: "run_interrupted", run_id: "root", kind: "budget_exhausted", resumable: true });
    await waitFor(() => expect(result.current.messages.at(-1)?.content).toBe("Useful partial answer"));
    expect(result.current.isStreaming).toBe(true);
    emit({ type: "run_finished", run_id: "root", owner_generation: 4, status, waiting_for: "budget_reset" });
    await waitFor(() => expect(result.current.runStatus).toBe(status));
    expect(result.current.isStreaming).toBe(true);
    if (project) emit({ type: "turn_complete", continuation_owner: "server", assistant_text: "Final projected answer" });
    controller.enqueue(new TextEncoder().encode('data: [DONE]\n\n'));
    await waitFor(() => expect(result.current.isStreaming).toBe(false));
    expect(result.current.runId).toBe("root");
    expect(result.current.runStatus).toBe(status);
    expect(result.current.messages.at(-1)?.content).toBe(project ? "Final projected answer" : "Useful partial answer");
    expect(result.current.error).toBe(project ? null : "The stream ended before its final response projection was confirmed.");
    expect(cancel).toHaveBeenCalledTimes(1);
    expect(fetch).toHaveBeenCalledTimes(1);
  } finally {
    unmount();
    fetch.mockRestore();
  }
});


test.each(["run_waiting", "run_paused", "run_resumed", "run_cancelled"])(
  "a child's %s cannot replace the bound root lifecycle", type => {
  const { client, streamChatMock } = createMockClient();
  mockStreamEvents(streamChatMock, [
    { type: "run_started", run_id: "root" },
    { type, run_id: "child", waiting_for: "tool_approval", execution_live: true },
  ] as StreamEvent[], true);
  const { result } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
  act(() => result.current.sendMessage("continue"));
  expect(result.current.runId).toBe("root");
  expect(result.current.runStatus).toBe("running");
  expect(result.current.waitingFor).toBeNull();
  expect(result.current.isStreaming).toBe(true);
  expect(result.current.error).toBeNull();
});

test.each([408, 401])("the public chat hook distinguishes HTTP%s observation loss from rejection", async status => {
  const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response("Turn response unavailable", { status }));
  const client = new AstraClient({ baseUrl: "https://example.test" });
  const { result, unmount } = renderHook(() => useAstraChat({ client, offeringId: "fixture" }));
  try {
    act(() => result.current.sendMessage("continue"));
    await waitFor(() => expect(result.current.isStreaming).toBe(false));
    expect(result.current.runStatus).toBe(status === 408 ? null : "failed");
    expect(result.current.runId).toBeNull();
    expect(result.current.error).toContain("Turn response unavailable");
    expect(result.current.messages.at(-1)?.streaming).toBe(false);
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(fetch.mock.calls[0][1]?.method).toBe("POST");
  } finally { unmount(); fetch.mockRestore(); }
});
