vi.mock('@/lib/runtime-client/server', () => ({
  WebRuntimeClient: class WebRuntimeClient {},
  requireRuntimeClient: vi.fn(),
  getRuntimeClient: vi.fn(),
}));

import {
  StaleDeferredRunError,
  getChatHydrated,
  getStore,
  queueDeferredRunInput,
  resumeActiveRun,
  stopActiveRun,
} from '@/lib/api/web-store';
import {
  getRuntimeClient,
  requireRuntimeClient,
} from '@/lib/runtime-client/server';

const mockGetRuntimeClient = vi.mocked(getRuntimeClient);
const mockRequireRuntimeClient = vi.mocked(requireRuntimeClient);

function stoppingChat() {
  const chat = {
    id: 'chat-stop', title: 'Stop test', projectId: null,
    createdAt: '2026-06-07T00:00:00.000Z', lastMessageAt: '2026-06-07T00:00:00.000Z',
    lastMessagePreview: 'partial', model: 'test-model',
    messages: [{ id: 'answer', role: 'assistant' as const, content: 'partial',
      createdAt: '2026-06-07T00:00:00.000Z', status: 'streaming' as const }],
    activeRun: { runId: 'run-stop', status: 'running', waitingFor: null,
      assistantMessageId: 'answer', source: 'local_mutation' as const, observedAt: new Date().toISOString() },
  };
  getStore('user-a').chats.push(chat);
  return getStore('user-a').chats[0];
}

describe('queueDeferredRunInput', () => {
  beforeEach(() => {
    globalThis.__astraWebStores = undefined;
    mockGetRuntimeClient.mockReset();
    mockRequireRuntimeClient.mockReset();
  });

  it.each([
    [{ runId: 'run-stop', status: 'cancelled', executionSettled: true, contextNotSaved: true }, true],
    [{ runId: 'run-stop', status: 'cancelled', executionSettled: true, contextNotSaved: false }, false],
    [{ runId: 'run-stop', status: 'cancelled', executionSettled: true }, null],
    [{ runId: 'run-stop', status: 'cancellation_requested', executionSettled: false }, null],
    [{ runId: 'run-stop', status: 'completed', executionSettled: true }, undefined],
    [null, null],
  ])('keeps the cancellation receipt after Stop closes the stream (%j)', async (receipt, observation) => {
    const chat = stoppingChat();
    const client = { sdk: { cancelRun: vi.fn().mockResolvedValue(receipt),
      getRunStatus: vi.fn().mockResolvedValue({ runId: 'run-stop', sessionId: 'chat-stop', status: 'running' }) } };
    const result = await stopActiveRun('user-a', 'chat-stop', { sessionId: 'chat-stop', runId: 'run-stop', assistantMessageId: 'answer' },
      { skipSync: true, client: client as never });
    expect(chat.messages[0].contextNotSaved).toBe(observation);
    expect(result?.contextNotSaved).toBe(observation);
    expect(chat.messages[0].content).toBe('partial\n\nStopped.');
    expect(client.sdk.cancelRun).toHaveBeenCalledOnce();
  });

  it.each(['same', 'successor', 'assistant'])('binds a late Stop receipt to its original owner (%s)', async change => {
    const chat = stoppingChat();
    let resolve!: (receipt: unknown) => void;
    const client = { sdk: { cancelRun: vi.fn(() => new Promise(done => { resolve = done; })),
      getRunStatus: vi.fn().mockResolvedValue({ runId: 'run-stop', sessionId: 'chat-stop', status: 'running' }) } };
    mockGetRuntimeClient.mockResolvedValue(client as never);
    const result = await stopActiveRun('user-a', 'chat-stop', { sessionId: 'chat-stop', runId: 'run-stop', assistantMessageId: 'answer' },
      { skipSync: true, cancelTimeoutMs: 1, client: client as never });
    expect(result?.cancelPending).toBe(true);
    expect(chat.messages[0].contextNotSaved).toBeUndefined();
    if (change === 'successor') chat.activeRun = { ...chat.activeRun!, runId: 'next' };
    if (change === 'assistant') chat.activeRun = { ...chat.activeRun!, assistantMessageId: 'next-answer' };
    resolve({ runId: 'run-stop', status: 'cancelled', executionSettled: true, contextNotSaved: true });
    await vi.waitFor(() => expect(client.sdk.getRunStatus).toHaveBeenCalledTimes(change === 'same' ? 1 : 0));
    expect(chat.messages[0].contextNotSaved).toBe(change === 'same' ? true : undefined);
    expect(chat.messages[0].content).toBe('partial\n\nStopped.');
    if (change === 'successor') expect(chat.activeRun?.runId).toBe('next');
  });

  it('sends an explicit empty active_skills array so deferred turns can clear prior skill hints', async () => {
    const submitRunInput = vi.fn().mockResolvedValue({
      runId: 'run-1',
      accepted: true,
      duplicate: false,
    });
    const getRunStatus = vi.fn().mockResolvedValue({
      runId: 'run-1',
      sessionId: 'chat-1',
      status: 'running',
      eventsCount: 1,
      waitingFor: null,
    });
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: {
        getRunStatus,
        submitRunInput,
      },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-1',
      title: 'Deferred test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: {
        runId: 'run-1',
        status: 'running',
        waitingFor: null,
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    const result = await queueDeferredRunInput('user-a', 'chat-1', {
      content: 'clear previous skill constraints',
      pendingMessageId: 'user-input-1',
      options: {
        webSearch: false,
        thinking: true,
        model: 'sonnet-4.6-adaptive',
        activeSkills: [],
      },
    });

    expect(submitRunInput).toHaveBeenCalledWith('run-1', {
      idempotencyKey: 'web-deferred:run-1:user-input-1',
      input: {
        content: 'clear previous skill constraints',
        active_skills: [],
        active_tools: [],
      },
    });
    expect(result?.userMessage.id).toBe('user-input-1');
    expect(result?.assistantMessage.role).toBe('assistant');
    expect(result?.activeRun).toEqual({
      runId: 'run-1',
      status: 'input-queued',
      waitingFor: 'user_input',
      assistantMessageId: result?.assistantMessage.id,
      nextEventIndex: 1,
    });
  });

  it('does not resubmit or duplicate messages for the same deferred input action', async () => {
    const submitRunInput = vi.fn().mockResolvedValue({
      runId: 'run-1',
      accepted: true,
      duplicate: false,
    });
    const getRunStatus = vi.fn().mockResolvedValue({
      runId: 'run-1',
      sessionId: 'chat-1',
      status: 'running',
      eventsCount: 4,
      waitingFor: null,
    });
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: {
        getRunStatus,
        submitRunInput,
      },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-1',
      title: 'Deferred test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: {
        runId: 'run-1',
        status: 'running',
        waitingFor: null,
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    const first = await queueDeferredRunInput('user-a', 'chat-1', {
      content: 'continue from here',
      pendingMessageId: 'user-input-1',
    });
    const second = await queueDeferredRunInput('user-a', 'chat-1', {
      content: 'continue from here',
      pendingMessageId: 'user-input-1',
    });

    expect(submitRunInput).toHaveBeenCalledTimes(1);
    expect(second?.userMessage.id).toBe(first?.userMessage.id);
    expect(second?.assistantMessage.id).toBe(first?.assistantMessage.id);
    expect(store.chats[0].messages.map((message) => message.id)).toEqual([
      'user-input-1',
      first?.assistantMessage.id,
    ]);
  });

  it('does not orphan a local queued message when submitRunInput fails', async () => {
    const submitRunInput = vi
      .fn()
      .mockRejectedValue(new Error('runtime unavailable'));
    const getRunStatus = vi.fn().mockResolvedValue({
      runId: 'run-1',
      sessionId: 'chat-1',
      status: 'running',
      eventsCount: 1,
      waitingFor: null,
    });
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: {
        getRunStatus,
        submitRunInput,
      },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-1',
      title: 'Deferred test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: {
        runId: 'run-1',
        status: 'running',
        waitingFor: null,
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    await expect(
      queueDeferredRunInput('user-a', 'chat-1', {
        content: 'do not orphan this',
        options: {
          webSearch: false,
          thinking: true,
          model: 'sonnet-4.6-adaptive',
          activeSkills: [],
        },
      }),
    ).rejects.toThrow('runtime unavailable');

    expect(store.chats[0].messages).toEqual([]);
    expect(store.chats[0].lastMessagePreview).toBe('hello');
    expect(store.chats[0].activeRun).toEqual({
      runId: 'run-1',
      status: 'running',
      waitingFor: null,
      source: 'backend_poll',
      observedAt: expect.any(String),
    });
  });

  it('clears stale active runs before submitting deferred input', async () => {
    const submitRunInput = vi.fn();
    const getRunStatus = vi.fn().mockResolvedValue({
      runId: 'run-1',
      sessionId: 'chat-1',
      status: 'completed',
      eventsCount: 10,
      waitingFor: null,
    });
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: {
        getRunStatus,
        submitRunInput,
      },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-1',
      title: 'Deferred test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: {
        runId: 'run-1',
        status: 'running',
        waitingFor: null,
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    await expect(
      queueDeferredRunInput('user-a', 'chat-1', {
        content: 'start a new turn instead',
      }),
    ).rejects.toBeInstanceOf(StaleDeferredRunError);

    expect(submitRunInput).not.toHaveBeenCalled();
    expect(store.chats[0].messages).toEqual([]);
    expect(store.chats[0].activeRun).toBeUndefined();
  });

  it('rejects oversized deferred input before calling the runtime', async () => {
    const submitRunInput = vi.fn();
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: {
        submitRunInput,
      },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-1',
      title: 'Deferred test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: {
        runId: 'run-1',
        status: 'running',
        waitingFor: null,
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    await expect(
      queueDeferredRunInput('user-a', 'chat-1', {
        content: 'x'.repeat(20_001),
        options: {
          webSearch: false,
          thinking: true,
          model: 'sonnet-4.6-adaptive',
          activeSkills: [],
        },
      }),
    ).rejects.toThrow('Deferred input is too large.');

    expect(submitRunInput).not.toHaveBeenCalled();
    expect(store.chats[0].messages).toEqual([]);
  });

  it('hydrates a lost in-memory active run before submitting deferred input', async () => {
    const listRuntimeSessions = vi.fn().mockResolvedValue({
      sessions: [
        {
          session_id: 'chat-1',
          user_id: 'user-a',
          title: 'Deferred test',
          metadata: { source: 'web_v1' },
          status: 'active',
          created_at: '2026-06-07T00:00:00.000Z',
          updated_at: '2026-06-07T00:00:00.000Z',
        },
      ],
      total: 1,
      limit: 200,
      next_cursor: null,
    });
    const listRuns = vi.fn().mockResolvedValue({
      runs: [
        {
          runId: 'run-recovered',
          sessionId: 'chat-1',
          parentRunId: null,
          rootRunId: 'run-recovered',
          depth: 0,
          status: 'running',
          waitingFor: null,
        },
      ],
      total: 1,
      limit: 200,
    });
    const submitRunInput = vi.fn().mockResolvedValue({
      runId: 'run-recovered',
      accepted: true,
      duplicate: false,
    });
    const getRunStatus = vi.fn().mockResolvedValue({
      runId: 'run-recovered',
      sessionId: 'chat-1',
      status: 'running',
      eventsCount: 1,
      waitingFor: null,
    });

    mockGetRuntimeClient.mockResolvedValue({
      sdk: {
        listRuntimeSessions,
        listRuns,
      },
    } as never);
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: {
        getRunStatus,
        submitRunInput,
      },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-1',
      title: 'Deferred test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: undefined,
    });

    const result = await queueDeferredRunInput('user-a', 'chat-1', {
      content: 'recover before queueing',
      options: {
        webSearch: false,
        thinking: true,
        model: 'sonnet-4.6-adaptive',
        activeSkills: [],
      },
    });

    expect(listRuntimeSessions).toHaveBeenCalledWith({ limit: 200 });
    expect(listRuns).toHaveBeenCalledWith({ limit: 200 });
    expect(submitRunInput).toHaveBeenCalledWith('run-recovered', {
      idempotencyKey: expect.any(String),
      input: {
        content: 'recover before queueing',
        active_skills: [],
        active_tools: [],
      },
    });
    expect(result?.activeRun).toEqual({
      runId: 'run-recovered',
      status: 'input-queued',
      waitingFor: 'user_input',
      assistantMessageId: result?.assistantMessage.id,
      nextEventIndex: 1,
    });
  });

  it('hydrates active runs when opening chat detail after in-memory store loss', async () => {
    const listRuntimeSessions = vi.fn().mockResolvedValue({
      sessions: [
        {
          session_id: 'chat-open',
          user_id: 'user-a',
          title: 'Open test',
          metadata: {
            source: 'web_v1',
            current_model: 'sonnet-4.6-adaptive',
          },
          status: 'active',
          created_at: '2026-06-07T00:00:00.000Z',
          updated_at: '2026-06-07T00:00:01.000Z',
        },
      ],
      total: 1,
      limit: 200,
      next_cursor: null,
    });
    const listRuns = vi.fn().mockResolvedValue({
      runs: [
        {
          runId: 'run-open',
          sessionId: 'chat-open',
          parentRunId: null,
          rootRunId: 'run-open',
          depth: 0,
          status: 'input-queued',
          waitingFor: 'user_input',
        },
      ],
      total: 1,
      limit: 200,
    });
    const getSessionConversation = vi.fn().mockImplementation(async () => ({
      kind: 'conversation', session: { session_id: 'chat-open', status: 'active', metadata: { source: 'web_v1', current_model: 'sonnet-4.6-adaptive' } },
      selected_root: { run_id: 'run-open', status: 'input-queued', waiting_for: 'user_input' },
      items: [], history_loaded: true, raw_page: { has_more: false, next_before_seq: null }, truncated: false,
    }));

    mockGetRuntimeClient.mockResolvedValue({
      sdk: {
        listRuntimeSessions,
        listRuns,
        getSessionConversation,
        getRunStatus: vi.fn().mockResolvedValue({ runId: 'run-open', sessionId: 'chat-open', status: 'input-queued' }),
      },
    } as never);

    const result = await getChatHydrated('user-a', 'chat-open');

    expect(listRuntimeSessions).toHaveBeenCalledExactlyOnceWith(
      { source: 'web_v1', webChatId: 'chat-open', limit: 2 },
      { signal: expect.any(AbortSignal) },
    );
    expect(listRuns).not.toHaveBeenCalled();
    expect(getSessionConversation).toHaveBeenCalledWith('chat-open', 200, undefined, { signal: expect.any(AbortSignal) });
    expect(result?.chat.id).toBe('chat-open');
    expect(result?.chat.model).toBe('sonnet-4.6-adaptive');
    expect(result?.activeRun).toMatchObject({
      runId: 'run-open',
      status: 'input-queued',
      waitingFor: 'user_input',
    });
  });

  it('hydrates a lost active run before stopping it', async () => {
    const listRuntimeSessions = vi.fn().mockResolvedValue({
      sessions: [
        {
          session_id: 'chat-stop',
          user_id: 'user-a',
          title: 'Stop test',
          metadata: { source: 'web_v1' },
          status: 'active',
          created_at: '2026-06-07T00:00:00.000Z',
          updated_at: '2026-06-07T00:00:00.000Z',
        },
      ],
      total: 1,
      limit: 200,
      next_cursor: null,
    });
    const listRuns = vi.fn().mockResolvedValue({
      runs: [
        {
          runId: 'run-stop',
          sessionId: 'chat-stop',
          parentRunId: null,
          rootRunId: 'run-stop',
          depth: 0,
          status: 'running',
          waitingFor: null,
        },
      ],
      total: 1,
      limit: 200,
    });
    const cancelRun = vi.fn().mockResolvedValue(undefined);

    mockGetRuntimeClient.mockResolvedValue({
      sdk: { listRuntimeSessions, listRuns },
    } as never);
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: { cancelRun },
    } as never);

    getStore('user-a').chats.push({
      id: 'chat-stop',
      title: 'Stop test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: undefined,
    });

    const result = await stopActiveRun('user-a', 'chat-stop', { sessionId: 'chat-stop', runId: 'run-stop', assistantMessageId: null });

    expect(cancelRun).toHaveBeenCalledWith('run-stop');
    expect(result?.activeRun).toEqual({
      runId: 'run-stop',
      status: 'cancelling',
      waitingFor: null,
    });
  });

  it('keeps a cancelling active run before runtime cancellation resolves', async () => {
    const cancelRun = vi.fn(
      () =>
        new Promise<void>(() => {
          // Keep the runtime request pending to model a slow network/tool cancel.
        }),
    );
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: { cancelRun },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-stop',
      title: 'Stop test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: {
        runId: 'run-stop',
        status: 'running',
        waitingFor: null,
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    const result = await stopActiveRun('user-a', 'chat-stop', { sessionId: 'chat-stop', runId: 'run-stop',
      assistantMessageId: getStore('user-a').chats.find(chat => chat.id === 'chat-stop')?.activeRun?.assistantMessageId ?? null }, {
      skipSync: true,
      cancelTimeoutMs: 1,
    });

    expect(cancelRun).toHaveBeenCalledWith('run-stop');
    expect(result).toEqual({
      activeRun: {
        runId: 'run-stop',
        status: 'cancelling',
        waitingFor: 'cancel_requested',
      },
      cancelPending: true,
    });
    expect(store.chats[0].activeRun).toMatchObject({
      runId: 'run-stop',
      status: 'cancelling',
      waitingFor: 'cancel_requested',
    });
  });

  it('persists the stopped assistant message while runtime cancellation is pending', async () => {
    const cancelRun = vi.fn(
      () =>
        new Promise<void>(() => {
          // Keep cancellation pending so stopActiveRun returns from its timeout path.
        }),
    );
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: { cancelRun },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-stop',
      title: 'Stop test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'working...',
      model: 'sonnet-4.6-adaptive',
      messages: [
        {
          id: 'assistant-active',
          role: 'assistant',
          content: 'working...',
          createdAt: '2026-06-07T00:00:00.000Z',
          status: 'streaming',
          reasoningStatus: 'streaming',
        },
      ],
      activeRun: {
        runId: 'run-stop',
        status: 'running',
        waitingFor: null,
        assistantMessageId: 'assistant-active',
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    const result = await stopActiveRun('user-a', 'chat-stop', { sessionId: 'chat-stop', runId: 'run-stop',
      assistantMessageId: getStore('user-a').chats.find(chat => chat.id === 'chat-stop')?.activeRun?.assistantMessageId ?? null }, {
      skipSync: true,
      cancelTimeoutMs: 1,
    });

    expect(result).toMatchObject({
      activeRun: {
        runId: 'run-stop',
        status: 'cancelling',
        waitingFor: 'cancel_requested',
        assistantMessageId: 'assistant-active',
      },
      cancelPending: true,
    });
    expect(store.chats[0].messages[0]).toMatchObject({
      id: 'assistant-active',
      content: 'working...\n\nStopped.',
      status: 'complete',
      reasoningStatus: 'complete',
    });
    expect(store.chats[0].lastMessagePreview).toBe('working...\n\nStopped.');
  });

  it('restores the assistant message if a pending runtime cancellation later fails', async () => {
    let rejectCancel!: (error: Error) => void;
    const cancelRun = vi.fn(
      () =>
        new Promise<void>((_resolve, reject) => {
          rejectCancel = reject;
        }),
    );
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: { cancelRun },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-stop',
      title: 'Stop test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'working...',
      model: 'sonnet-4.6-adaptive',
      messages: [
        {
          id: 'assistant-active',
          role: 'assistant',
          content: 'working...',
          createdAt: '2026-06-07T00:00:00.000Z',
          status: 'streaming',
          reasoningStatus: 'streaming',
        },
      ],
      activeRun: {
        runId: 'run-stop',
        status: 'running',
        waitingFor: null,
        assistantMessageId: 'assistant-active',
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    await stopActiveRun('user-a', 'chat-stop', { sessionId: 'chat-stop', runId: 'run-stop',
      assistantMessageId: getStore('user-a').chats.find(chat => chat.id === 'chat-stop')?.activeRun?.assistantMessageId ?? null }, {
      skipSync: true,
      cancelTimeoutMs: 1,
    });
    expect(store.chats[0].messages[0].content).toBe('working...\n\nStopped.');

    rejectCancel(new Error('cancel failed'));
    await new Promise((resolve) => setTimeout(resolve, 0));
    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(store.chats[0].activeRun).toMatchObject({
      runId: 'run-stop',
      status: 'running',
      waitingFor: null,
      assistantMessageId: 'assistant-active',
    });
    expect(store.chats[0].messages[0]).toMatchObject({
      id: 'assistant-active',
      content: 'working...',
      status: 'streaming',
      reasoningStatus: 'streaming',
    });
    expect(store.chats[0].lastMessagePreview).toBe('working...');
  });

  it('clears cancelling state when a late runtime cancellation reaches terminal status', async () => {
    let resolveCancel!: () => void;
    const cancelRun = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          resolveCancel = resolve;
        }),
    );
    const getRunStatus = vi.fn().mockResolvedValue({
      runId: 'run-stop',
      sessionId: 'chat-stop',
      status: 'cancelled',
      eventsCount: 3,
      waitingFor: null,
    });
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: { cancelRun },
    } as never);
    mockGetRuntimeClient.mockResolvedValue({
      sdk: { getRunStatus },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-stop',
      title: 'Stop test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: {
        runId: 'run-stop',
        status: 'running',
        waitingFor: null,
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    const result = await stopActiveRun('user-a', 'chat-stop', { sessionId: 'chat-stop', runId: 'run-stop',
      assistantMessageId: getStore('user-a').chats.find(chat => chat.id === 'chat-stop')?.activeRun?.assistantMessageId ?? null }, {
      skipSync: true,
      cancelTimeoutMs: 1,
    });
    expect(result).toMatchObject({
      activeRun: {
        runId: 'run-stop',
        status: 'cancelling',
        waitingFor: 'cancel_requested',
      },
      cancelPending: true,
    });

    resolveCancel();
    await new Promise((resolve) => setTimeout(resolve, 0));
    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(getRunStatus).toHaveBeenCalledWith('run-stop');
    expect(store.chats[0].activeRun).toBeUndefined();
  });

  it('does not resurrect a cancelling run as running while backend polling still reports it running', async () => {
    const cancelRun = vi.fn(
      () =>
        new Promise<void>(() => {
          // Keep cancellation pending so the next backend sync still sees running.
        }),
    );
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: { cancelRun },
    } as never);
    const listRuntimeSessions = vi.fn().mockResolvedValue({
      sessions: [
        {
          session_id: 'chat-stop',
          user_id: 'user-a',
          title: 'Stop test',
          metadata: { source: 'web_v1' },
          status: 'active',
          created_at: '2026-06-07T00:00:00.000Z',
          updated_at: '2026-06-07T00:00:00.000Z',
        },
      ],
      total: 1,
      limit: 200,
      next_cursor: null,
    });
    const listRuns = vi.fn().mockResolvedValue({
      runs: [
        {
          runId: 'run-stop',
          sessionId: 'chat-stop',
          parentRunId: null,
          rootRunId: 'run-stop',
          depth: 0,
          status: 'running',
          waitingFor: null,
        },
      ],
      total: 1,
      limit: 200,
    });
    const getSessionConversation = vi.fn().mockImplementation(async () => ({
      kind: 'conversation', session: { session_id: 'chat-stop', status: 'active', metadata: { source: 'web_v1', current_model: 'sonnet-4.6-adaptive' } },
      selected_root: { run_id: 'run-stop', status: 'running', waiting_for: null },
      items: [], history_loaded: true, raw_page: { has_more: false, next_before_seq: null }, truncated: false,
    }));
    mockGetRuntimeClient.mockResolvedValue({
      sdk: { listRuntimeSessions, listRuns, getSessionConversation,
        getRunStatus: vi.fn().mockResolvedValue({ runId: 'run-stop', sessionId: 'chat-stop', status: 'running' }),
      },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-stop',
      title: 'Stop test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: {
        runId: 'run-stop',
        status: 'running',
        waitingFor: null,
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    await stopActiveRun('user-a', 'chat-stop', { sessionId: 'chat-stop', runId: 'run-stop',
      assistantMessageId: getStore('user-a').chats.find(chat => chat.id === 'chat-stop')?.activeRun?.assistantMessageId ?? null }, {
      skipSync: true,
      cancelTimeoutMs: 1,
    });

    const detail = await getChatHydrated('user-a', 'chat-stop');
    expect(detail?.activeRun).toMatchObject({
      runId: 'run-stop',
      status: 'cancelling',
      waitingFor: 'cancel_requested',
    });
    expect(getSessionConversation).toHaveBeenCalled();
  });

  it('expires stale local cancelling UI while still suppressing the stopped backend run', async () => {
    const cancelRun = vi.fn(
      () =>
        new Promise<void>(() => {
          // Keep cancellation pending so backend polling still reports running.
        }),
    );
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: { cancelRun },
    } as never);
    const listRuntimeSessions = vi.fn().mockResolvedValue({
      sessions: [
        {
          session_id: 'chat-stop',
          user_id: 'user-a',
          title: 'Stop test',
          metadata: { source: 'web_v1' },
          status: 'active',
          created_at: '2026-06-07T00:00:00.000Z',
          updated_at: '2026-06-07T00:00:00.000Z',
        },
      ],
      total: 1,
      limit: 200,
      next_cursor: null,
    });
    const listRuns = vi.fn().mockResolvedValue({
      runs: [
        {
          runId: 'run-stop',
          sessionId: 'chat-stop',
          parentRunId: null,
          rootRunId: 'run-stop',
          depth: 0,
          status: 'running',
          waitingFor: null,
        },
      ],
      total: 1,
      limit: 200,
    });
    const getSessionConversation = vi.fn().mockImplementation(async () => ({
      kind: 'conversation', session: { session_id: 'chat-stop', status: 'active', metadata: { source: 'web_v1', current_model: 'sonnet-4.6-adaptive' } },
      selected_root: { run_id: 'run-stop', status: 'running', waiting_for: null },
      items: [], history_loaded: true, raw_page: { has_more: false, next_before_seq: null }, truncated: false,
    }));
    mockGetRuntimeClient.mockResolvedValue({
      sdk: { listRuntimeSessions, listRuns, getSessionConversation },
    } as never);

    const store = getStore('user-a');
    store.chats.push({
      id: 'chat-stop',
      title: 'Stop test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: {
        runId: 'run-stop',
        status: 'running',
        waitingFor: null,
        source: 'local_mutation',
        observedAt: '2026-06-07T00:00:00.000Z',
      },
    });

    await stopActiveRun('user-a', 'chat-stop', { sessionId: 'chat-stop', runId: 'run-stop',
      assistantMessageId: getStore('user-a').chats.find(chat => chat.id === 'chat-stop')?.activeRun?.assistantMessageId ?? null }, {
      skipSync: true,
      cancelTimeoutMs: 1,
    });
    store.chats[0].activeRun!.observedAt = new Date(
      Date.now() - 20_000,
    ).toISOString();

    const detail = await getChatHydrated('user-a', 'chat-stop');

    expect(detail?.activeRun).toBeUndefined();
    expect(store.chats[0].locallyStoppedRuns?.['run-stop']).toBeDefined();
    expect(getSessionConversation).toHaveBeenCalled();
  });

  it('hydrates a lost paused run before resuming it', async () => {
    const listRuntimeSessions = vi.fn().mockResolvedValue({
      sessions: [
        {
          session_id: 'chat-resume',
          user_id: 'user-a',
          title: 'Resume test',
          metadata: { source: 'web_v1' },
          status: 'active',
          created_at: '2026-06-07T00:00:00.000Z',
          updated_at: '2026-06-07T00:00:00.000Z',
        },
      ],
      total: 1,
      limit: 200,
      next_cursor: null,
    });
    const listRuns = vi.fn().mockResolvedValue({
      runs: [
        {
          runId: 'run-resume',
          sessionId: 'chat-resume',
          parentRunId: null,
          rootRunId: 'run-resume',
          depth: 0,
          status: 'paused',
          waitingFor: null,
        },
      ],
      total: 1,
      limit: 200,
    });
    const resumeRun = vi.fn().mockResolvedValue({ status: "running", disposition: "applied" });

    mockGetRuntimeClient.mockResolvedValue({
      sdk: { listRuntimeSessions, listRuns },
    } as never);
    mockRequireRuntimeClient.mockResolvedValue({
      sdk: { resumeRun },
    } as never);

    getStore('user-a').chats.push({
      id: 'chat-resume',
      title: 'Resume test',
      projectId: null,
      createdAt: '2026-06-07T00:00:00.000Z',
      lastMessageAt: '2026-06-07T00:00:00.000Z',
      lastMessagePreview: 'hello',
      model: 'sonnet-4.6-adaptive',
      messages: [],
      activeRun: undefined,
    });

    const result = await resumeActiveRun('user-a', 'chat-resume');

    expect(resumeRun).toHaveBeenCalledWith('run-resume');
    expect(result?.activeRun).toEqual({
      runId: 'run-resume',
      status: 'running',
      waitingFor: null,
    });
  });
});
