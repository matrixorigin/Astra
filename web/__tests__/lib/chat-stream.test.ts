import { TextDecoder, TextEncoder } from 'util';
import { getChat, streamChatMessage, streamExistingChatRun } from '@/lib/api/chats';
import type { WebApiError } from '@/lib/api/errors';

const defaultPayload = {
  content: 'hello',
  options: {
    webSearch: false,
    thinking: true,
    model: 'sonnet-4.6-adaptive',
    activeSkills: [],
  },
};

function sseBody(frames: string[]) {
  const encoder = new TextEncoder();
  const chunks = frames.map((frame) => encoder.encode(frame));
  let index = 0;
  const cancel = vi.fn();
  const releaseLock = vi.fn();

  return {
    cancel,
    releaseLock,
    getReader() {
      return {
        async read() {
          if (index >= chunks.length) {
            return { value: undefined, done: true };
          }
          const value = chunks[index];
          index += 1;
          return { value, done: false };
        },
        cancel,
        releaseLock,
      };
    },
  };
}

function pendingSseBody() {
  let releasePendingRead: (() => void) | null = null;
  const cancel = vi.fn(() => {
    releasePendingRead?.();
    return Promise.resolve();
  });
  const releaseLock = vi.fn();
  const read = vi.fn(
    () =>
      new Promise<{ value?: Uint8Array; done: boolean }>((resolve) => {
        releasePendingRead = () => resolve({ value: undefined, done: true });
      }),
  );

  return {
    cancel,
    releaseLock,
    getReader() {
      return {
        read,
        cancel,
        releaseLock,
      };
    },
  };
}

describe('streamChatMessage cancellation semantics', () => {
  beforeEach(() => {
    globalThis.fetch = vi.fn();
    globalThis.TextDecoder = TextDecoder as typeof globalThis.TextDecoder;
  });

  it.each(['detail', 'continuation'])('preserves the Web deadline and upstream cause for a %s GET', async endpoint => {
    vi.mocked(globalThis.fetch).mockResolvedValueOnce(Response.json({
      error: 'Reading the chat timed out.',
      code: 'chat_read_timeout',
      http_status: 503,
      error_code: 'runtime_unavailable',
      request_id: 'fixture-upstream',
    }, { status: 504 }));
    const request = endpoint === 'detail' ? getChat('chat') : streamExistingChatRun('chat', 'root', {}, { sessionId: 'session' });
    await expect(request).rejects.toMatchObject({
      status: 504, code: 'chat_read_timeout', requestId: 'fixture-upstream',
      cause: { status: 503, code: 'runtime_unavailable', requestId: 'fixture-upstream' },
    });
  });

  it.each([
    { name: 'empty', events: [] },
    { name: 'completed without response projection', events: [{ type: 'run_finished', run_id: 'root', owner_generation: 4, status: 'completed' }] },
    { name: 'paused without response projection', events: [{ type: 'run_finished', run_id: 'root', owner_generation: 4, status: 'paused' }] },
    { name: 'root diagnostic', events: [{ type: 'run_error', run_id: 'root', error_kind: 'database_error', message: 'Storage unavailable' }, { type: 'error', code: 'stream_observation_interrupted', message: 'Outcome unconfirmed', retryable: false }] },
    { name: 'text only', events: [{ type: 'text_done', full_text: 'Partial' }] },
    { name: 'turn text', events: [{ type: 'turn_complete', assistant_text: 'Partial' }] },
    { name: 'child completion', events: [{ owner_generation: 4, type: 'run_finished', run_id: 'child', status: 'completed' }] },
  ])('rejects $name EOF without a root receipt', async ({ events }) => {
    const frames = [{ type: 'session_info', run_id: 'root' }, ...events]
      .map(event => `data: ${JSON.stringify(event)}\n\n`);
    frames.push('data: [DONE]\n\n');
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody(frames) });
    const onDone = vi.fn(), onCancelled = vi.fn(), onPaused = vi.fn();
    await expect(streamChatMessage('chat', defaultPayload, { onDone, onCancelled, onPaused }))
      .rejects.toMatchObject({ code: 'stream_observation_interrupted' });
    expect(onDone).not.toHaveBeenCalled();
    expect(onCancelled).not.toHaveBeenCalled();
    expect(onPaused).not.toHaveBeenCalled();
  });

  it.each([
    { run_id: 'root' }, { run_id: 'root', status: 'unknown' }, { status: 'completed' },
    { run_id: 'root', status: 'completed' },
  ])('rejects a malformed terminal receipt (%j)', async receipt => {
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody([
      'data: {"type":"session_info","run_id":"root"}\n\n',
      `data: ${JSON.stringify({ type: 'run_finished', ...receipt })}\n\n`,
    ]) });
    const onDone = vi.fn();
    await expect(streamChatMessage('chat', defaultPayload, { onDone }))
      .rejects.toMatchObject({ code: 'contract_violation' });
    expect(onDone).not.toHaveBeenCalled();
  });

  it.each([false, true])('keeps child lifecycle observable without changing root callbacks (coalesced=%s)', async coalesced => {
    const events = [
      { type: 'session_info', session_id: 'session', run_id: 'root' },
      { type: 'run_started', run_id: 'child' },
      { owner_generation: 4, type: 'run_finished', run_id: 'child', status: 'cancelled', index: 7 },
      { type: 'text_delta', content: 'Root answer' },
      { owner_generation: 4, type: 'run_finished', run_id: 'root', status: 'completed' },
      { type: "turn_complete", continuation_owner: "server" },
    ];
    const frames = events.map(event => `data: ${JSON.stringify(event)}\n\n`);
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody(coalesced ? [frames.join('')] : frames) });
    const onCancelled = vi.fn(), onDone = vi.fn(), onRunFinished = vi.fn(), onRunUpdated = vi.fn(), onWorkSurfaceEvent = vi.fn();
    await expect(streamChatMessage('chat', defaultPayload,
      { onCancelled, onDone, onRunFinished, onRunUpdated, onWorkSurfaceEvent })).resolves.toBe('Root answer');
    expect(onCancelled).not.toHaveBeenCalled();
    expect(onDone).toHaveBeenCalledWith('Root answer');
    expect(onRunFinished).toHaveBeenCalledExactlyOnceWith({ runId: 'root', status: 'completed', error: null });
    expect(onRunUpdated.mock.calls.every(([run]) => run.runId === 'root')).toBe(true);
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(expect.objectContaining({ type: 'run_finished', run_id: 'child' }));
  });

  it('retains the canonical failure code through a synthesized terminal', async () => {
    const frames = [
      'data: {"type":"session_info","run_id":"root"}\n\n',
      'data: {"type":"text_delta","content":"Partial answer"}\n\n',
      'data: {"type":"run_error","run_id":"root","error":"Save failed","error_code":"canonical_persistence_failed"}\n\n',
      "data: {\"type\":\"run_finished\",\"run_id\":\"root\",\"status\":\"failed\",\"error\":\"Save failed\",\"owner_generation\":4}\n\n",
      'data: [DONE]\n\n',
    ];
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody(frames) });
    const onText = vi.fn(), onDone = vi.fn();
    await expect(streamChatMessage('chat', defaultPayload, { onText, onDone }))
      .rejects.toMatchObject({ message: 'Save failed', code: 'canonical_persistence_failed' });
    expect(onText).toHaveBeenLastCalledWith('Partial answer');
    expect(onDone).not.toHaveBeenCalled();
  });

  it.each([
    { knownFailure: true, abort: false },
    { knownFailure: true, abort: true },
    { knownFailure: false, abort: false },
  ])('keeps canonical failure precedence over a socket reset, but not user abort (%j)', async ({ knownFailure, abort }) => {
    const controller = new AbortController();
    let reads = 0;
    const events = [
      { type: 'session_info', run_id: 'root' },
      { type: 'text_delta', content: 'Partial answer' },
      ...(knownFailure ? [{ type: 'run_error', run_id: 'root', error: 'Save failed', error_code: 'canonical_persistence_failed' }] : []),
    ];
    const bytes = new TextEncoder().encode(events.map(event => `data: ${JSON.stringify(event)}\n\n`).join(''));
    const releaseLock = vi.fn();
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: { getReader: () => ({
      async read() {
        if (reads++ === 0) return { value: bytes, done: false };
        if (abort) controller.abort();
        throw new Error('socket reset');
      },
      releaseLock, cancel: vi.fn(),
    }) } });
    const onDone = vi.fn();
    await expect(streamChatMessage('chat', defaultPayload, { signal: controller.signal, onDone })).rejects
      .toMatchObject(abort ? { name: 'AbortError' } : knownFailure
        ? { message: 'Save failed', code: 'canonical_persistence_failed' } : { code: 'stream_observation_interrupted' });
    expect(onDone).not.toHaveBeenCalled();
    expect(releaseLock).toHaveBeenCalledOnce();
  });

  it.each([['', false], ['   ', false], ['', true]])('never completes a failed terminal with a blank reason (%j, prior=%s)', async (reason, prior) => {
    const events = [
      { type: 'session_info', run_id: 'root' },
      ...(prior ? [{ type: 'run_error', run_id: 'root', error: 'Save failed', error_code: 'canonical_persistence_failed' }] : []),
      { owner_generation: 4, type: 'run_finished', run_id: 'root', status: 'failed', error: reason },
    ];
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true,
      body: sseBody(events.map(event => `data: ${JSON.stringify(event)}\n\n`)) });
    const onDone = vi.fn();
    await expect(streamChatMessage('chat', defaultPayload, { onDone })).rejects
      .toThrow(prior ? 'Save failed' : 'Astra run failed.');
    expect(onDone).not.toHaveBeenCalled();
  });

  it('surfaces hook configuration warnings without changing the answer or run status', async () => {
    const onWarning = vi.fn();
    const onRunFinished = vi.fn();
    const onStreamGap = vi.fn();
    const message = 'Hook configuration .astra/hooks.json at hooks[0].event: invalid event';
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody([
      `data: ${JSON.stringify({ type: 'warning', code: 'hook_configuration', message, index: 7 })}\n\n`,
      'data: {"type":"stream_gap","run_id":"run-1","repair":"refresh_run_snapshot"}\n\n',
      'data: {"type":"text_delta","content":"answer"}\n\n',
      "data: {\"type\":\"run_finished\",\"run_id\":\"run-1\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
    ]) });
    await expect(streamChatMessage('chat', defaultPayload, { onWarning, onRunFinished, onStreamGap })).resolves.toBe('answer');
    expect(onWarning).toHaveBeenCalledExactlyOnceWith(message);
    expect(onRunFinished).toHaveBeenCalledWith(expect.objectContaining({ status: 'completed' }));
    expect(onStreamGap).toHaveBeenCalledWith(expect.objectContaining({ nextEventIndex: 8 }));
  });

  it.each([true, false, undefined])('projects cancellation Context evidence without losing partial text (%s)', async observation => {
    const onWarning = vi.fn();
    const onRunFinished = vi.fn();
    const onCancelled = vi.fn();
    const events = [
      { type: 'session_info', run_id: 'root' },
      { type: 'text_delta', content: 'partial answer' },
      { owner_generation: 4, type: 'run_finished', run_id: 'child', status: 'cancelled', context_not_saved: true },
      { owner_generation: 4, type: 'run_finished', run_id: 'root', status: 'cancelled', context_not_saved: observation },
    ];
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody(events.map(event => `data: ${JSON.stringify(event)}\n\n`)) });
    await streamChatMessage('chat', defaultPayload, { onWarning, onRunFinished, onCancelled });
    expect(onCancelled).toHaveBeenCalledExactlyOnceWith('partial answer');
    expect(onRunFinished).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ runId: 'root', contextNotSaved: observation ?? null }));
    expect(onWarning).toHaveBeenCalledTimes(observation === false ? 0 : 1);
    if (observation !== false) expect(onWarning.mock.calls[0][0]).toContain(observation ? 'not saved' : 'could not be confirmed');
  });

  it('does not replay hook warnings as new notifications', async () => {
    const onWarning = vi.fn();
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody([
      'data: {"type":"warning","code":"hook_configuration","message":"historical diagnostic","index":7}\n\n',
      'data: [DONE]\n\n',
    ]) });
    await streamExistingChatRun('chat', 'run', { onWarning }, { replayOnly: true });
    expect(onWarning).not.toHaveBeenCalled();
  });

  it.each(["failed", "cancelled", "completed"])("repairs observations for a %s run without replaying its lifecycle", async (status) => {
    const onRunUpdated = vi.fn();
    const onText = vi.fn();
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody([
      ': heartbeat\n\n',
      'data: {"type":"text_delta","content":"old text"}\n\n',
      ...(status === "failed" ? ['data: {"type":"error","message":"historical provider failure","index":12}\n\n'] : []),
      `data: ${JSON.stringify({ owner_generation: 4, type: "run_finished", run_id: "r", status })}\n\n`,
      'data: [DONE]\n\n',
    ]) });
    await expect(streamExistingChatRun("chat", "r", { onRunUpdated, onText }, { replayOnly: true })).resolves.toBe("");
    expect(onRunUpdated).not.toHaveBeenCalled();
    expect(onText).not.toHaveBeenCalled();
  });

  it("still rejects an unindexed replay connection error", async () => {
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody([
      'data: {"type":"error","message":"Replay connection failed"}\n\n',
    ]) });
    await expect(streamExistingChatRun("chat", "r", {}, { replayOnly: true }))
      .rejects.toThrow("Replay connection failed");
  });

  it("rejects a truncated replay frame even after valid events", async () => {
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody([
      "data: {\"type\":\"run_finished\",\"run_id\":\"r\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      'data: {"type":"explain_analyze","node_id":',
    ]) });
    await expect(streamExistingChatRun("chat", "r", {}, { replayOnly: true }))
      .rejects.toThrow("Incomplete or malformed replay event");
  });

  it("rejects clean EOF before a complete replay receipt", async () => {
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body: sseBody([
      'data: {"type":"stream_gap","run_id":"r","index":3}\n\n',
    ]) });
    await expect(streamExistingChatRun("chat", "r", {}, { replayOnly: true }))
      .rejects.toMatchObject({ code: "stream_observation_interrupted" });
  });

  it.each(["headers", "body"])("ends a silent observation while waiting for the %s", async (phase) => {
    vi.useFakeTimers();
    try {
      globalThis.fetch = vi.fn((_url: RequestInfo | URL, init?: RequestInit) => {
        if (phase === "body") {
          const body = new ReadableStream<Uint8Array>({
            start(controller) {
              init?.signal?.addEventListener("abort", () => controller.error(init.signal?.reason), { once: true });
            },
          });
          return Promise.resolve(new Response(body));
        }
        return new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => reject(init.signal?.reason), { once: true });
        });
      });
      const result = expect(streamChatMessage("chat", defaultPayload, {}))
        .rejects.toMatchObject({ code: "stream_observation_interrupted" });
      await vi.advanceTimersByTimeAsync(300_000);
      await result;
      expect(globalThis.fetch).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("returns a completed reply while another reader keeps stream cancellation pending", async () => {
    const [body, sibling] = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(
          'data: {"type":"text_done","full_text":"complete"}\n\n'
          + 'data: {"type":"run_finished","run_id":"r","owner_generation":4,"status":"completed"}\n\n'
          + 'data: {"type":"turn_complete","continuation_owner":"server"}\n\ndata: [DONE]\n\n',
        ));
      },
    }).tee();
    globalThis.fetch = vi.fn().mockResolvedValue({ ok: true, body });
    await expect(streamExistingChatRun("chat", "r", {})).resolves.toBe("complete");
    await sibling.cancel();
  });

  it('surfaces durable plan approval and clears it when the run resumes', async () => {
    const onApprovalRequired = vi.fn();
    const onInteractionResolved = vi.fn();
    const onRunUpdated = vi.fn();
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"run-plan"}\n\n',
        'data: {"type":"approval_required","request_id":"review-1","tool":"exit_plan_mode","session_id":"session-plan","run_id":"run-plan","approval_kind":"standard","display_label":"Review plan","detail":"1. Verify\\n2. Ship"}\n\n',
        'data: {"type":"run_resumed","run_id":"run-plan","request_id":"review-1","interaction_outcome":"approved"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-plan\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await streamChatMessage('chat-123', defaultPayload, {
      onApprovalRequired,
      onInteractionResolved,
      onRunUpdated,
    });

    expect(onApprovalRequired).toHaveBeenCalledWith({
      requestId: 'review-1',
      tool: 'exit_plan_mode',
      sessionId: 'session-plan',
      runId: 'run-plan',
      approvalKind: 'standard',
      displayLabel: 'Review plan',
      detail: '1. Verify\n2. Ship',
    });
    expect(onRunUpdated).toHaveBeenCalledWith(
      expect.objectContaining({
        runId: 'run-plan',
        status: 'waiting',
        waitingFor: 'tool_approval',
      }),
    );
    expect(onInteractionResolved).toHaveBeenCalledWith("run-plan", "review-1");
  });

  it("routes a child approval without replacing the root lifecycle or cursor", async () => {
    const onApprovalRequired = vi.fn();
    const onInteractionResolved = vi.fn();
    const onRunUpdated = vi.fn();
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"root","index":4}\n\n',
        'data: {"type":"approval_required","run_id":"child","session_id":"session","request_id":"child-approval","tool":"bash","approval_kind":"protected_bash_write"}\n\n',
        'data: {"type":"run_resumed","run_id":"child","request_id":"child-approval"}\n\n',
        'data: {"type":"run_finished","run_id":"root","index":5,"status":"completed","owner_generation":4}\n\ndata: {"type":"turn_complete","continuation_owner":"server"}\n\n',
      ]),
    });
    await streamChatMessage("chat-123", defaultPayload, { onApprovalRequired, onInteractionResolved, onRunUpdated });
    expect(onApprovalRequired).toHaveBeenCalledWith(expect.objectContaining({ runId: "child", requestId: "child-approval" }));
    expect(onInteractionResolved).toHaveBeenCalledWith("child", "child-approval");
    expect(onRunUpdated.mock.calls.every(([run]) => run.runId !== "child")).toBe(true);
    expect(onRunUpdated.mock.calls.every(([run]) => run.nextEventIndex == null || run.nextEventIndex <= 6)).toBe(true);
  });

  it.each(["root", "child"])("settles a superseded approval from %s while preserving other approvals", async (producer) => {
    const approvals = new Set<string>();
    const pending = (runId: string) => ({
      type: "approval_required", run_id: runId, session_id: "session",
      request_id: "shared", tool: "bash", approval_kind: "standard",
    });
    const other = producer === "root" ? "child" : "root";
    const events = [
      { type: "run_started", run_id: "root", index: 4 },
      pending(producer),
      pending(other),
      { type: "approval_resolved", run_id: producer, request_id: "shared",
        decision: "allow", disposition: "superseded" },
      { type: "text_delta", content: "continued" },
      { type: "run_finished", run_id: "root", status: "completed", owner_generation: 4 },
      { type: "turn_complete", continuation_owner: "server" },
    ];
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody(events.map(event => `data: ${JSON.stringify(event)}\n\n`)),
    });
    const onRunUpdated = vi.fn();
    const onText = vi.fn((text: string) => {
      if (text === "continued") expect([...approvals]).toEqual([`${other}:shared`]);
    });
    await streamChatMessage("chat-123", defaultPayload, {
      onApprovalRequired: ({ runId, requestId }) => { approvals.add(`${runId}:${requestId}`); },
      onInteractionResolved: (runId, requestId) => { approvals.delete(`${runId}:${requestId}`); },
      onRunUpdated,
      onText,
    });
    expect(onText).toHaveBeenCalledWith("continued");
    expect(onRunUpdated.mock.calls.every(([run]) => run.runId === "root")).toBe(true);
    expect(onRunUpdated.mock.calls.filter(([run]) => run.status === "running")).toHaveLength(1);
  });

  it("clears a child's approvals only for an exact resume or owned terminal", async () => {
    const onInteractionResolved = vi.fn();
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"root"}\n\n',
        'data: {"type":"run_resumed","run_id":"child"}\n\n',
        'data: {"type":"run_finished","run_id":"child","status":"paused","owner_generation":4}\n\n',
        'data: {"type":"run_finished","run_id":"child","status":"cancelled"}\n\n',
        'data: {"type":"run_resumed","run_id":"child","request_id":"old"}\n\n',
        'data: {"type":"run_finished","run_id":"child","status":"cancelled","owner_generation":4}\n\n',
        'data: {"type":"run_finished","run_id":"root","status":"completed","owner_generation":4}\n\ndata: {"type":"turn_complete","continuation_owner":"server"}\n\n',
      ]),
    });
    await streamChatMessage("chat-123", defaultPayload, { onInteractionResolved });
    expect(onInteractionResolved.mock.calls).toEqual([["child", "old"], ["child", null]]);
  });

  it.each(["cancelled", "completed"] as const)("ignores child approvals after confirmed root %s", async status => {
    const onApprovalRequired = vi.fn();
    const onRunFinished = vi.fn();
    const events = [
      { type: "run_started", run_id: "root" },
      { type: "run_finished", run_id: "root", status, cancellation_origin: status === "cancelled" ? "user" : undefined, owner_generation: 4, index: 5 },
      { type: "approval_required", run_id: "child", session_id: "session", request_id: "late", tool: "bash", approval_kind: "standard" },
    ];
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true, body: sseBody(events.map(event => `data: ${JSON.stringify(event)}\n\n`)),
    });
    const result = streamChatMessage("chat-123", defaultPayload, { onApprovalRequired, onRunFinished });
    await expect(result).resolves.toBe("");
    expect(onRunFinished).toHaveBeenCalledOnce();
    expect(onApprovalRequired).not.toHaveBeenCalled();
  });

  it("delivers a child approval after runtime-only root cancellation", async () => {
    const onApprovalRequired = vi.fn();
    const onRunFinished = vi.fn();
    const events = [
      {type: "run_started", run_id: "root"},
      {type: "run_finished", run_id: "root", status: "cancelled", cancellation_origin: "runtime", owner_generation: 4, index: 5},
      {type: "approval_required", run_id: "child", session_id: "session", request_id: "live", tool: "bash"},
    ];
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({ok: true, body: sseBody(events.map(event => `data: ${JSON.stringify(event)}\n\n`))});
    await streamChatMessage("chat-123", defaultPayload, {onApprovalRequired, onRunFinished});
    expect(onRunFinished).toHaveBeenCalledWith(expect.objectContaining({cancellationOrigin: "runtime"}));
    expect(onApprovalRequired).toHaveBeenCalledWith(expect.objectContaining({runId: "child", requestId: "live"}));
  });

  it("keeps a live child approval observable after root failure", async () => {
    const onApprovalRequired = vi.fn();
    const events = [
      { type: "run_started", run_id: "root" },
      { type: "run_finished", run_id: "root", status: "failed", owner_generation: 4, index: 5 },
      { type: "approval_required", run_id: "child", session_id: "session", request_id: "live", tool: "bash", approval_kind: "standard" },
    ];
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true, body: sseBody(events.map(event => `data: ${JSON.stringify(event)}\n\n`)),
    });
    await expect(streamChatMessage("chat-123", defaultPayload, { onApprovalRequired })).rejects.toThrow();
    expect(onApprovalRequired).toHaveBeenCalledWith(expect.objectContaining({ requestId: "live" }));
  });

  it("keeps approvals until a provisional completion is confirmed", async () => {
    const calls: string[] = [];
    const events = [
      { type: "run_started", run_id: "root" },
      { type: "run_finished", run_id: "root", status: "completed", owner_generation: 4 },
      { type: "approval_required", run_id: "child", session_id: "session", request_id: "live", tool: "bash", approval_kind: "standard" },
      { type: "turn_complete", continuation_owner: "server" },
      { type: "approval_required", run_id: "child", session_id: "session", request_id: "late", tool: "bash", approval_kind: "standard" },
    ];
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true, body: sseBody(events.map(event => `data: ${JSON.stringify(event)}\n\n`)),
    });
    await streamChatMessage("chat-123", defaultPayload, {
      onApprovalRequired: approval => calls.push(`approval:${approval.requestId}`),
      onRunFinished: run => calls.push(`finished:${run.status}`),
    });
    expect(calls).toEqual(["approval:live", "finished:completed"]);
  });

  it('forwards live-gap repair evidence to the work-surface consumer', async () => {
    const onWorkSurfaceEvent = vi.fn();
    const onStreamGap = vi.fn();
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"agent_live_gap","run_id":"child-run-1","agent_id":"reviewer","dropped_event_count":4,"repair":"refresh_run_snapshot"}\n\n',
        'data: {"type":"run_started","run_id":"run-123","index":7}\n\n',
        'data: {"type":"stream_gap","run_id":"run-123","dropped_event_count":9,"repair":"refresh_run_snapshot"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await streamChatMessage('chat-123', defaultPayload, {
      onWorkSurfaceEvent,
      onStreamGap,
    });

    expect(onWorkSurfaceEvent).toHaveBeenCalledWith({
      type: 'agent_live_gap',
      run_id: 'child-run-1',
      agent_id: 'reviewer',
      dropped_event_count: 4,
      repair: 'refresh_run_snapshot',
    });
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith({
      type: 'stream_gap',
      run_id: 'run-123',
      dropped_event_count: 9,
      repair: 'refresh_run_snapshot',
    });
    expect(onStreamGap).toHaveBeenCalledWith({
      runId: 'run-123',
      nextEventIndex: 8,
    });
  });

  it('reports invalid Explain facts without passing unsafe data to graph consumers', async () => {
    const onExplainAnalyzeEvent = vi.fn();
    const onExplainAnalyzeInvalid = vi.fn();
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"explain_analyze","schema_version":1,"label":"invalid"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });
    await streamChatMessage('chat-123', defaultPayload, { onExplainAnalyzeEvent, onExplainAnalyzeInvalid });
    expect(onExplainAnalyzeInvalid).toHaveBeenCalledOnce();
    expect(onExplainAnalyzeEvent).not.toHaveBeenCalled();
  });

  it('forwards versioned Explain Analyze facts as typed execution data', async () => {
    const onExplainAnalyzeEvent = vi.fn();
    const event = {
      type: 'explain_analyze',
      schema_version: 1,
      event_id: 'clock-1:2',
      run_id: 'run-123',
      turn_id: 'turn-1',
      node_id: 'turn-1/provider/0',
      parent_node_id: 'turn-1/model/0',
      dependency_node_ids: [],
      producer_id: 'worker-1',
      clock_domain_id: 'clock-1',
      kind: 'provider_attempt',
      round_index: 0,
      attempt_index: 0,
      label: 'Model request',
      transition: 'finished',
      elapsed_ms: 40,
      start_elapsed_ms: 10,
      duration_ms: 30,
      outcome: 'succeeded',
      usage: {
        basis: 'provider_partial',
        fresh_input_tokens: 18,
        output_tokens: 0,
      },
    };
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        `data: ${JSON.stringify(event)}\n\n`,
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await streamChatMessage('chat-123', defaultPayload, { onExplainAnalyzeEvent });

    expect(onExplainAnalyzeEvent).toHaveBeenCalledTimes(1);
    expect(onExplainAnalyzeEvent).toHaveBeenCalledWith({
      ...event,
      dependency_node_ids: [],
    });
  });

  it('accepts the runtime terminal Explain payload with auxiliary details', async () => {
    const onExplainAnalyzeEvent = vi.fn();
    const event = {
      type: 'explain_analyze',
      schema_version: 1,
      event_id: 'clock-1:terminal',
      run_id: 'run-123',
      turn_id: 'turn-1',
      node_id: 'turn-1',
      producer_id: 'worker-1',
      clock_domain_id: 'clock-1',
      kind: 'turn',
      label: 'User turn',
      transition: 'finished',
      elapsed_ms: 100,
      start_elapsed_ms: 0,
      duration_ms: 100,
      outcome: 'completed',
      auxiliary_details: {
        calls: [{
          call_id: 'request_judgment:initial:0',
          operation_id: 'request_judgment',
          stage: 'initial',
          start_elapsed_ms: 12,
          duration_ms: 8,
          outcome: 'succeeded',
        }],
        admission: {
          status: 'accepted',
          reason: { kind: 'accepted' },
          classification: {
            result: 'decided',
            classification: {
              work_required: true,
              activation_deferred: false,
              domain: null,
              mutation: 'read_only',
              scope: 'unknown',
              parallel_subruns: false,
              capabilities: [],
            },
          },
          decision: {
            result: 'decided',
            classification: {
              work_required: true,
              activation_deferred: true,
              domain: null,
              mutation: 'read_only',
              scope: 'unknown',
              parallel_subruns: false,
              capabilities: [],
            },
          },
        },
      },
    };
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        `data: ${JSON.stringify(event)}\n\n`,
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await streamChatMessage('chat-123', defaultPayload, { onExplainAnalyzeEvent });

    expect(onExplainAnalyzeEvent).toHaveBeenCalledWith(event);
  });

  it('treats a cancelled run as a clean stop instead of a failed stream', async () => {
    const onCancelled = vi.fn();
    const onDone = vi.fn();
    const onWorkSurfaceEvent = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"run-123"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"cancelled\",\"owner_generation\":4}\n\n",
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onCancelled,
        onDone,
        onWorkSurfaceEvent,
      }),
    ).resolves.toBe('');

    expect(onCancelled).toHaveBeenCalledWith('');
    expect(onDone).not.toHaveBeenCalled();
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith({
      type: 'run_started',
      run_id: 'run-123',
    });
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith({ owner_generation: 4,
      type: 'run_finished',
      run_id: 'run-123',
      status: 'cancelled',
    });
  });

  it('treats a paused run as paused and does not complete the assistant message', async () => {
    const onPaused = vi.fn();
    const onDone = vi.fn();
    const onRunUpdated = vi.fn();
    const onWorkSurfaceEvent = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"run-123"}\n\n',
        'data: {"type":"text_delta","content":"partial"}\n\n',
        'data: {"type":"run_paused","run_id":"run-123"}\n\n',
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onPaused,
        onDone,
        onRunUpdated,
        onWorkSurfaceEvent,
      }),
    ).resolves.toBe('partial');

    expect(onRunUpdated).toHaveBeenCalledWith(
      expect.objectContaining({
        runId: 'run-123',
        status: 'paused',
        waitingFor: null,
      }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith({
      type: 'run_paused',
      run_id: 'run-123',
    });
    expect(onPaused).toHaveBeenCalledWith('partial');
    expect(onDone).not.toHaveBeenCalled();
  });

  it('treats an interrupted run as paused and keeps the work surface current', async () => {
    const onPaused = vi.fn();
    const onDone = vi.fn();
    const onRunUpdated = vi.fn();
    const onRunFinished = vi.fn();
    const onWorkSurfaceEvent = vi.fn();
    const onText = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"run-123"}\n\n',
        'data: {"type":"run_interrupted","run_id":"run-123","kind":"budget_exhausted","resumable":true,"message":"Budget exhausted. You can continue."}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"paused\",\"waiting_for\":\" Waiting:  \",\"interrupted\":true,\"resumable\":true,\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onPaused,
        onDone,
        onRunUpdated,
        onRunFinished,
        onWorkSurfaceEvent,
        onText,
      }),
    ).resolves.toBe('');

    expect(onText).not.toHaveBeenCalled();
    expect(onRunUpdated).toHaveBeenLastCalledWith(
      expect.objectContaining({
        runId: 'run-123',
        status: 'paused',
        waitingFor: 'user_resume',
      }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'run_interrupted', run_id: 'run-123' }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(
      expect.objectContaining({ owner_generation: 4,
        type: 'run_finished',
        run_id: 'run-123',
        status: 'paused',
      }),
    );
    expect(onPaused).toHaveBeenCalledWith('');
    expect(onRunFinished).not.toHaveBeenCalled();
    expect(onDone).not.toHaveBeenCalled();
  });

  it('projects blocked run events into the main active-run state', async () => {
    const onPaused = vi.fn();
    const onDone = vi.fn();
    const onRunUpdated = vi.fn();
    const onWorkSurfaceEvent = vi.fn();
    const onText = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"run-123"}\n\n',
        'data: {"type":"run_blocked","session_id":"session-1","reason":"executor_offline","message":"Edge executor MacBook Pro is offline."}\n\n',
        'data: {"type":"run_waiting","run_id":"run-123","reason":"waiting: executor_offline"}\n\n',
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onPaused,
        onDone,
        onRunUpdated,
        onWorkSurfaceEvent,
        onText,
      }),
    ).resolves.toBe('');

    expect(onText).not.toHaveBeenCalled();
    expect(onRunUpdated).toHaveBeenLastCalledWith(
      expect.objectContaining({
        runId: 'run-123',
        status: 'blocked',
        waitingFor: 'executor_offline',
      }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'run_blocked' }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'run_waiting' }),
    );
    expect(onPaused).toHaveBeenCalledWith('');
    expect(onDone).not.toHaveBeenCalled();
  });

  it('projects generic run_waiting events into waiting active-run state', async () => {
    const onPaused = vi.fn();
    const onDone = vi.fn();
    const onRunUpdated = vi.fn();
    const onWorkSurfaceEvent = vi.fn();
    const onText = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"run-123"}\n\n',
        'data: {"type":"run_waiting","run_id":"run-123","reason":"waiting: tool_approval"}\n\n',
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onPaused,
        onDone,
        onRunUpdated,
        onWorkSurfaceEvent,
        onText,
      }),
    ).resolves.toBe('');

    expect(onRunUpdated).toHaveBeenLastCalledWith(
      expect.objectContaining({
        runId: 'run-123',
        status: 'waiting',
        waitingFor: 'tool_approval',
      }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'run_waiting' }),
    );
    expect(onText).not.toHaveBeenCalled();
    expect(onPaused).toHaveBeenCalledWith('');
    expect(onDone).not.toHaveBeenCalled();
  });

  it('projects blocked run events into active-run state from reason fields', async () => {
    const onPaused = vi.fn();
    const onDone = vi.fn();
    const onRunUpdated = vi.fn();
    const onWorkSurfaceEvent = vi.fn();
    const onText = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"run-123"}\n\n',
        'data: {"type":"run_blocked","session_id":"session-1","reason":"fallback_disabled","message":"No alternate execution provider is available for this file environment."}\n\n',
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onPaused,
        onDone,
        onRunUpdated,
        onWorkSurfaceEvent,
        onText,
      }),
    ).resolves.toBe('');

    expect(onText).not.toHaveBeenCalled();
    expect(onRunUpdated).toHaveBeenLastCalledWith(
      expect.objectContaining({
        runId: 'run-123',
        status: 'blocked',
        waitingFor: 'fallback_disabled',
      }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'run_blocked' }),
    );
    expect(onPaused).toHaveBeenCalledWith('');
    expect(onDone).not.toHaveBeenCalled();
  });

  it('passes AbortSignal to fetch and releases the reader lock', async () => {
    const body = sseBody([
      'data: {"type":"run_started","run_id":"run-123"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
    ]);
    const signal = new AbortController().signal;
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body,
    });

    await streamChatMessage('chat-123', defaultPayload, { signal });

    expect(globalThis.fetch).toHaveBeenCalledWith(
      '/api/chats/chat-123/stream',
      expect.objectContaining({ signal: expect.any(AbortSignal) }),
    );
    expect(body.releaseLock).toHaveBeenCalled();
  });

  it('dispatches run, message, reasoning, artifact, and text completion events', async () => {
    const onLocalMessages = vi.fn();
    const onRunStarted = vi.fn();
    const onRunUpdated = vi.fn();
    const onArtifacts = vi.fn();
    const onReasoning = vi.fn();
    const onReasoningDone = vi.fn();
    const onText = vi.fn();
    const onDone = vi.fn();
    const onRunFinished = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"session_info","run_id":"run-session"}\n\n',
        'data: {"type":"local_messages","user_message":{"id":"u1","role":"user","content":"hi","createdAt":"2026-06-07T00:00:00.000Z"},"assistant_message":{"id":"a1","role":"assistant","content":"","createdAt":"2026-06-07T00:00:00.000Z"}}\n\n',
        'data: {"type":"reasoning_delta","content":"think"}\n\n',
        'data: {"type":"thinking_delta","content":"ing"}\n\n',
        'data: {"type":"reasoning_done"}\n\n',
        'data: {"type":"artifacts","artifacts":[{"id":"artifact-1","kind":"text","title":"Notes"}]}\n\n',
        'data: {"type":"text_done","full_text":"<thinking>hidden</thinking>visible"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-session\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onLocalMessages,
        onRunStarted,
        onRunUpdated,
        onArtifacts,
        onReasoning,
        onReasoningDone,
        onText,
        onDone,
        onRunFinished,
      }),
    ).resolves.toBe('visible');

    expect(onRunStarted).toHaveBeenCalledWith('run-session');
    expect(onRunUpdated).toHaveBeenCalledWith(
      expect.objectContaining({
        runId: 'run-session',
        status: 'running',
        waitingFor: null,
      }),
    );
    expect(onLocalMessages).toHaveBeenCalledWith({
      userMessage: expect.objectContaining({
        id: 'u1',
        role: 'user',
        content: 'hi',
      }),
      assistantMessage: expect.objectContaining({
        id: 'a1',
        role: 'assistant',
      }),
    });
    expect(onReasoning).toHaveBeenLastCalledWith('thinking');
    expect(onReasoningDone).toHaveBeenCalledWith('thinking');
    expect(onReasoningDone).toHaveBeenLastCalledWith('hidden');
    expect(onArtifacts).toHaveBeenCalledWith([
      expect.objectContaining({ id: 'artifact-1' }),
    ]);
    expect(onText).toHaveBeenLastCalledWith('visible');
    expect(onRunFinished).toHaveBeenCalledWith({
      runId: 'run-session',
      status: 'completed',
      error: null,
    });
    expect(onDone).toHaveBeenCalledWith('visible');
  });

  it('forwards workspace, executor, and transport events to the work surface while streaming', async () => {
    const onWorkSurfaceEvent = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"workspace_bound","workspace":{"kind":"server_sandbox","display_name":"Server sandbox","cwd":"/tmp/astra-workspaces/run-1","authority":"read_write","fallback_policy":"disabled"}}\n\n',
        'data: {"type":"executor_bound","executor":{"kind":"server_local","executor_id":"server-local","display_name":"Server sandbox","transport":"server_local","status":"online"}}\n\n',
        'data: {"type":"tool_routing_decision","call_id":"call-1","tool":"bash","route":"server_local","transport":"server_local"}\n\n',
        'data: {"type":"tool_transport_started","call_id":"call-1","tool":"bash","transport":"server_local"}\n\n',
        'data: {"type":"tool_transport_completed","call_id":"call-1","tool":"bash","transport":"server_local","duration_ms":12}\n\n',
        'data: {"type":"tool_call_end","call_id":"call-1","tool":"bash","success":true,"result":"ok"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onWorkSurfaceEvent,
      }),
    ).resolves.toBe('');

    expect(onWorkSurfaceEvent).toHaveBeenLastCalledWith(
      expect.objectContaining({ owner_generation: 4, type: 'run_finished', run_id: 'run-123', status: 'completed' }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenNthCalledWith(
      1,
      expect.objectContaining({
        type: 'workspace_bound',
        workspace: expect.objectContaining({ kind: 'server_sandbox' }),
      }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenNthCalledWith(
      3,
      expect.objectContaining({
        type: 'tool_routing_decision',
        call_id: 'call-1',
        route: 'server_local',
      }),
    );
  });

  it('projects tool_call_end artifacts into the live assistant message', async () => {
    const onArtifacts = vi.fn();
    const onWorkSurfaceEvent = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"tool_call_end","call_id":"call-1","artifacts":[{"artifact_id":"artifact-1","name":"report.pdf","type":"file","data":{"filename":"report.pdf","download_url":"/api/files/file-1"}}]}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-1\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await streamChatMessage('chat-123', defaultPayload, {
      onArtifacts,
      onWorkSurfaceEvent,
    });

    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'tool_call_end', call_id: 'call-1' }),
    );
    expect(onArtifacts).toHaveBeenCalledWith([
      expect.objectContaining({
        id: 'artifact-1',
        filename: 'report.pdf',
        downloadUrl: '/api/files/file-1',
      }),
    ]);
  });

  it('finishes the chat after receiving a multi-megabyte inline artifact', async () => {
    const data = 'QUJD'.repeat(2 * 1024 * 1024);
    const artifact = { artifact_id: 'large', type: 'file', data: { encoding: 'base64', data } };
    const onArtifacts = vi.fn();
    const onDone = vi.fn();
    globalThis.fetch = vi.fn().mockResolvedValue({
      ok: true,
      body: sseBody([
        `data: ${JSON.stringify({ type: 'tool_call_end', call_id: 'call-1', artifacts: [artifact] })}\n\n`,
        'data: {"type":"run_finished","run_id":"run-1","status":"completed","owner_generation":4}\n\n',
        'data: {"type":"turn_complete","continuation_owner":"server"}\n\n',
      ]),
    });

    await streamChatMessage('chat-123', defaultPayload, { onArtifacts, onDone });

    expect(onArtifacts).toHaveBeenCalledWith([expect.objectContaining({ content: artifact.data })]);
    expect(onDone).toHaveBeenCalledOnce();
  });

  it('forwards run_started bindings to the work surface without dropping run state updates', async () => {
    const onWorkSurfaceEvent = vi.fn();
    const onRunStarted = vi.fn();
    const onRunUpdated = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_started","run_id":"run-123","session_id":"session-123","workspace":{"kind":"edge_workspace","display_name":"MacBook Pro","cwd":"/workspace/astra","authority":"read_write","fallback_policy":"disabled"},"executor":{"kind":"edge_agent","executor_id":"edge-macbook-1","display_name":"MacBook Pro","transport":"edge_ws","status":"online"},"transport":"edge_ws","fallback_policy":"disabled"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onWorkSurfaceEvent,
        onRunStarted,
        onRunUpdated,
      }),
    ).resolves.toBe('');

    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'run_started',
        workspace: expect.objectContaining({ kind: 'edge_workspace' }),
        executor: expect.objectContaining({ kind: 'edge_agent' }),
      }),
    );
    expect(onRunStarted).toHaveBeenCalledWith('run-123');
    expect(onRunUpdated).toHaveBeenCalledWith(
      expect.objectContaining({
        runId: 'run-123',
        status: 'running',
        waitingFor: null,
      }),
    );
  });

  it('uses turn_complete text as the final assistant text', async () => {
    const onText = vi.fn();
    const onDone = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"session_info","run_id":"root"}\n\n',
        'data: {"type":"text_delta","content":"draft"}\n\n',
        'data: {"type":"turn_complete","assistant_text":"final answer"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"root\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onText,
        onDone,
      }),
    ).resolves.toBe('final answer');

    expect(onText).toHaveBeenLastCalledWith('final answer');
    expect(onDone).toHaveBeenCalledWith('final answer');
  });

  it('throws stream error events and failed run_finished errors instead of calling done', async () => {
    const onDone = vi.fn();
    const onRunFinished = vi.fn();
    const onRunUpdated = vi.fn();
    const onWorkSurfaceEvent = vi.fn();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValueOnce({
      ok: true,
      body: sseBody([
        'data: {"type":"error","message":"runtime disconnected"}\n\n',
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onDone,
      }),
    ).rejects.toThrow('runtime disconnected');
    expect(onDone).not.toHaveBeenCalled();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValueOnce({
      ok: true,
      body: sseBody([
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"failed\",\"error\":\"tool crashed\",\"owner_generation\":4}\n\n",
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onDone,
        onRunFinished,
      }),
    ).rejects.toThrow('tool crashed');
    expect(onRunFinished).toHaveBeenCalledWith({
      runId: 'run-123',
      status: 'failed',
      error: 'tool crashed',
    });
    expect(onDone).not.toHaveBeenCalled();

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValueOnce({
      ok: true,
      body: sseBody([
        'data: {"type":"run_error","run_id":"run-456","message":"loop crashed","error_kind":"runtime"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-456\",\"status\":\"failed\",\"error\":\"loop crashed\",\"owner_generation\":4}\n\n",
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        onDone,
        onRunUpdated,
        onWorkSurfaceEvent,
      }),
    ).rejects.toThrow('loop crashed');
    expect(onRunUpdated).toHaveBeenCalledWith(
      expect.objectContaining({
        runId: 'run-456',
        status: 'failed',
        waitingFor: null,
      }),
    );
    expect(onWorkSurfaceEvent).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'run_error', run_id: 'run-456' }),
    );
    expect(onDone).not.toHaveBeenCalled();
  });

  it('cancels the reader when the signal is already aborted', async () => {
    const body = sseBody([
      'data: {"type":"run_started","run_id":"run-123"}\n\n',
    ]);
    const controller = new AbortController();
    controller.abort();
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body,
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {
        signal: controller.signal,
      }),
    ).rejects.toMatchObject({ name: 'AbortError' });

    expect(body.cancel).toHaveBeenCalled();
    expect(body.releaseLock).toHaveBeenCalled();
  });

  it('cancels the reader when the signal aborts during a pending read', async () => {
    const body = pendingSseBody();
    const controller = new AbortController();
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body,
    });

    const stream = streamChatMessage('chat-123', defaultPayload, {
      signal: controller.signal,
    });
    await Promise.resolve();

    controller.abort();

    await waitUntil(() => {
      expect(body.cancel).toHaveBeenCalled();
    });
    await expect(stream).rejects.toMatchObject({ name: 'AbortError' });
    expect(body.releaseLock).toHaveBeenCalled();
  });

  it('streams an existing run with an encoded GET URL', async () => {
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody(['data: {"type":"text_done","full_text":"resumed"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run/123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await expect(
      streamExistingChatRun('chat 123', 'run/123', {}),
    ).resolves.toBe('resumed');

    expect(globalThis.fetch).toHaveBeenCalledWith(
      '/api/chats/chat%20123/stream?runId=run%2F123',
      { method: 'GET', signal: expect.any(AbortSignal) },
    );
  });

  it('streams an existing run from the stored cursor into the bound assistant message', async () => {
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody(['data: {"type":"text_done","full_text":"resumed"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run/123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await expect(
      streamExistingChatRun(
        'chat 123',
        'run/123',
        {},
        {
          assistantMessageId: 'assistant-queued',
          nextEventIndex: 9,
        },
      ),
    ).resolves.toBe('resumed');

    expect(globalThis.fetch).toHaveBeenCalledWith(
      '/api/chats/chat%20123/stream?runId=run%2F123&last_index=9&assistantMessageId=assistant-queued',
      { method: 'GET', signal: expect.any(AbortSignal) },
    );
  });

  it('requests a finite durable replay for a reported stream gap', async () => {
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody(['data: [DONE]\n\n']),
    });

    await expect(
      streamExistingChatRun('chat 123', 'run/123', {}, {
        nextEventIndex: 8,
        replayOnly: true,
      }),
    ).resolves.toBe('');

    expect(globalThis.fetch).toHaveBeenCalledWith(
      '/api/chats/chat%20123/stream?runId=run%2F123&last_index=8&replay_only=true',
      { method: 'GET', signal: expect.any(AbortSignal) },
    );
  });

  it('ignores malformed event indexes without aborting stream consumption', async () => {
    const onDone = vi.fn();
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"run_input_queued","run_id":"run-123","index":"4"}\n\n',
        'data: {"type":"text_done","full_text":"continued"}\n\n',
        "data: {\"type\":\"run_finished\",\"run_id\":\"run-123\",\"status\":\"completed\",\"owner_generation\":4}\n\ndata: {\"type\":\"turn_complete\",\"continuation_owner\":\"server\"}\n\n",
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, { onDone }),
    ).resolves.toBe('continued');
    expect(onDone).toHaveBeenCalledWith('continued');
  });

  it('preserves structured stream error status and code', async () => {
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      body: sseBody([
        'data: {"type":"error","message":"Edge selection is stale.","status":409,"code":"workspace_edge_stale_selection"}\n\n',
      ]),
    });

    await expect(
      streamChatMessage('chat-123', defaultPayload, {}),
    ).rejects.toMatchObject({
      status: 409,
      detail: 'Edge selection is stale.',
      code: 'workspace_edge_stale_selection',
    } satisfies Partial<WebApiError>);
  });
});

async function waitUntil(assertion: () => void) {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    try {
      assertion();
      return;
    } catch (error) {
      if (attempt === 19) {
        throw error;
      }
      await new Promise((resolve) => {
        setTimeout(resolve, 0);
      });
    }
  }
}

describe("Web continuation initialization", () => {
  const initial = { type: "chat_stream_init", assistant_message_id: "assistant", session_id: "session",
    state: { assistantRawText: "Partial ", assistantText: "Partial", reasoningText: "",
      runId: "root", nextEventIndex: 8, lastStatus: "streaming", runLifecycle: "running" } };
  it.each(["wrong run", "wrong message", "bad raw", "bad origin", "repeated", "late", "wrong session",
    "reset for another Run", "reset for another Session"])("rejects %s initialization", async (kind) => {
    const frame = structuredClone(initial);
    if (kind === "wrong run") frame.state.runId = "other";
    if (kind === "wrong message") frame.assistant_message_id = "other";
    if (kind.startsWith("reset")) {
      Object.assign(frame, { projection_reset: true });
      if (kind.endsWith("Run")) frame.state.runId = "other";
      else frame.session_id = "other";
    }
    const frames: unknown[] = [kind === "bad raw" ? { ...frame, state: { ...frame.state, assistantRawText: null } } :
      kind === "bad origin" ? { ...frame, state: { ...frame.state, terminalCancellationOrigin: ["user"] } } : frame];
    if (kind === "repeated") frames.push(initial);
    if (kind === "late") frames.unshift({ type: "session_info", session_id: "session", run_id: "root" });
    if (kind === "wrong session") frames.push({ type: "session_info", session_id: "other", run_id: "root" });
    const body = sseBody(frames.map(event => `data: ${JSON.stringify(event)}\n\n`));
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ ok: true, body }));
    const onDone = vi.fn();
    const onProjectionReset = vi.fn(() => true);
    await expect(streamExistingChatRun("chat", "root", { onDone, onProjectionReset },
      { nextEventIndex: 8, assistantMessageId: "assistant", sessionId: "session" }))
      .rejects.toMatchObject({ code: "contract_violation" });
    expect(onDone).not.toHaveBeenCalled();
    expect(onProjectionReset).not.toHaveBeenCalled();
    expect(body.releaseLock).toHaveBeenCalled();
  });
});
