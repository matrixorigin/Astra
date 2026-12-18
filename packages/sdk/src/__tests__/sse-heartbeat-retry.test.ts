import { afterEach, expect, test, vi } from 'vitest';
import { SSEClient } from '../sse-client';
import type { StreamEvent } from '../types';

afterEach(() => { vi.unstubAllGlobals(); vi.restoreAllMocks(); vi.useRealTimers(); });

function stalledResponse(signal: AbortSignal, terminal = false, prefix?: string): Response {
  return new Response(new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(prefix ?? (terminal
        ? "data: {\"type\":\"run_finished\",\"run_id\":\"run-fixture\",\"owner_generation\":4,\"status\":\"completed\"}\n\ndata: [DONE]\n\n"
        : 'data: {"type":"text_delta","content":"partial"}\n\n')));
      signal.addEventListener('abort', () => controller.error(new DOMException('Aborted', 'AbortError')), { once: true });
    },
  }));
}

test.each(['GET', 'POST'] as const)('bounds a %s whose response headers never arrive', async method => {
  vi.useFakeTimers();
  const transport = vi.fn<NonNullable<ConstructorParameters<typeof SSEClient>[0]['transport']>>()
    .mockImplementationOnce((_url, { signal }) => new Promise((_resolve, reject) => {
      signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
    }))
    .mockImplementation(async () => new Response('data: [DONE]\n\n'));
  const events: StreamEvent[] = [];
  const client = new SSEClient({
    url: 'https://example.test/stream', method, transport,
    heartbeatTimeoutMs: 100, retryDelayMs: 10, maxRetries: 1,
    requireTerminalEvent: true, onEvent: event => events.push(event),
  });
  const pending = client.connect();
  try {
    await vi.advanceTimersByTimeAsync(110);
    expect(events).toEqual([expect.objectContaining({
      type: 'error', code: 'stream_observation_interrupted',
      message: expect.stringContaining('waiting for response headers'),
      retryable: method === 'GET',
    })]);
    expect(transport).toHaveBeenCalledTimes(method === 'GET' ? 2 : 1);
    await pending;
    expect(vi.getTimerCount()).toBe(0);
  } finally {
    client.close();
    await pending;
  }
});

test.each(['close', 'abort', 'GET', 'POST'])(
  '%s releases the header wait even when the transport ignores its signal',
  async mode => {
    vi.useFakeTimers();
    let respond!: (response: Response) => void;
    const stalled = new Promise<Response>(resolve => { respond = resolve; });
    const transport = vi.fn()
      .mockReturnValueOnce(stalled)
      .mockImplementation(async () => new Response('data: [DONE]\n\n'));
    const external = new AbortController();
    const events: StreamEvent[] = [];
    const client = new SSEClient({
      url: 'https://example.test/stream', transport, signal: external.signal,
      method: mode === 'POST' ? 'POST' : 'GET',
      heartbeatTimeoutMs: 100, retryDelayMs: 10, maxRetries: 1,
      onEvent: event => events.push(event),
    });
    const settled = vi.fn();
    const pending = client.connect().then(settled);
    try {
      if (mode === 'close') client.close();
      if (mode === 'abort') external.abort();
      await vi.advanceTimersByTimeAsync(mode === 'GET' || mode === 'POST' ? 110 : 0);
      expect(settled).toHaveBeenCalledOnce();
      expect(transport).toHaveBeenCalledTimes(mode === 'GET' ? 2 : 1);
      expect(vi.getTimerCount()).toBe(0);

      const cancel = vi.fn();
      respond(new Response(new ReadableStream({ cancel })));
      await vi.advanceTimersByTimeAsync(0);
      expect(cancel).toHaveBeenCalledOnce();
      if (mode === 'GET' || mode === 'POST') {
        expect(events).toMatchObject([{
          type: 'error', code: 'stream_observation_interrupted', retryable: mode === 'GET',
          message: expect.stringContaining('waiting for response headers'),
        }]);
      } else {
        expect(events).toEqual([]);
      }
    } finally {
      client.close();
      respond(new Response(null));
      await pending;
    }
  },
);

test('a stalled HTTP error body retains the status and does not retry a rejection', async () => {
  vi.useFakeTimers();
  const transport = vi.fn(async (_url: string, { signal }: RequestInit) =>
    new Response(stalledResponse(signal!).body, { status: 401 }));
  const events: StreamEvent[] = [];
  const client = new SSEClient({
    url: 'https://example.test/stream', transport, heartbeatTimeoutMs: 100,
    onEvent: event => events.push(event),
  });
  const pending = client.connect();
  await vi.runAllTimersAsync();
  await pending;
  expect(events).toEqual([expect.objectContaining({
    type: 'error', code: 'stream_observation_interrupted', http_status: 401,
    message: expect.stringContaining('reading the HTTP error response'), retryable: false,
  })]);
  expect(transport).toHaveBeenCalledTimes(1);
  expect(vi.getTimerCount()).toBe(0);
});

test.each(['close', 'abort', 'heartbeat'])(
  '%s settles a stalled HTTP error read even when the transport ignores cancellation',
  async mode => {
    vi.useFakeTimers();
    const [body, other] = new ReadableStream<Uint8Array>().tee();
    const external = new AbortController();
    const events: StreamEvent[] = [];
    const transport = vi.fn(async () => new Response(body, { status: 401 }));
    const client = new SSEClient({
      url: 'https://example.test/stream', transport, signal: external.signal,
      heartbeatTimeoutMs: 100, onEvent: event => events.push(event),
      decodeHttpError: mode === 'abort'
        ? async response => ({ type: 'error', message: await response.text() })
        : undefined,
    });
    const settled = vi.fn();
    const pending = client.connect().then(settled);
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(body.locked).toBe(true);
      if (mode === 'close') client.close();
      if (mode === 'abort') external.abort();
      await vi.advanceTimersByTimeAsync(mode === 'heartbeat' ? 100 : 0);
      expect(settled).toHaveBeenCalledOnce();
      expect(body.locked).toBe(false);
      expect(transport).toHaveBeenCalledOnce();
      expect(vi.getTimerCount()).toBe(0);
      if (mode === 'heartbeat') {
        expect(events).toMatchObject([{
          type: 'error', http_status: 401, retryable: false,
          message: expect.stringContaining('reading the HTTP error response'),
        }]);
      } else {
        expect(events).toEqual([]);
      }
      await pending;
    } finally {
      client.close();
      void other.cancel();
    }
  },
);

test('the HTTP error decoder receives the transport response metadata and body', async () => {
  const response = new Response('Denied', {
    status: 403, statusText: 'Forbidden', headers: { 'x-request-id': 'req-1' },
  });
  Object.defineProperties(response, {
    url: { value: 'https://example.test/final' },
    redirected: { value: true },
    type: { value: 'basic' },
  });
  const events: StreamEvent[] = [];
  const client = new SSEClient({
    url: 'https://example.test/stream', transport: async () => response,
    decodeHttpError: async error => ({
      type: 'error', http_status: error.status,
      message: [error.url, error.redirected, error.type, error.statusText,
        error.headers.get('x-request-id'), await error.text()].join(' '),
    }),
    onEvent: event => events.push(event),
  });
  await client.connect();
  expect(events).toEqual([{
    type: 'error', http_status: 403,
    message: 'https://example.test/final true basic Forbidden req-1 Denied',
  }]);
});

test.each(['return', 'throw'])('a decoder can %s without consuming the error body', async mode => {
  const cancel = vi.fn();
  const body = new ReadableStream<Uint8Array>({ cancel });
  const events: StreamEvent[] = [];
  const client = new SSEClient({
    url: 'https://example.test/stream',
    transport: async () => new Response(body, { status: 403 }),
    decodeHttpError: async response => {
      if (mode === 'throw') throw new Error('decode failed');
      return { type: 'error', http_status: response.status, message: 'Denied' };
    },
    onEvent: event => events.push(event),
  });
  await client.connect();
  expect(events).toMatchObject([{ type: 'error', http_status: 403 }]);
  expect(cancel).toHaveBeenCalledOnce();
  expect(body.locked).toBe(false);
});

test('valid event envelopes extend the idle budget while JSON noise does not', async () => {
  vi.useFakeTimers();
  const encoder = new TextEncoder();
  let send: (data: string) => void;
  const transport = vi.fn(async (_url: string, { signal }: RequestInit) =>
    new Response(new ReadableStream<Uint8Array>({
      start(controller) {
        send = data => controller.enqueue(encoder.encode('data: ' + data + '\n\n'));
        signal?.addEventListener('abort', () => controller.error(signal.reason), { once: true });
      },
    })));
  const events: StreamEvent[] = [];
  const client = new SSEClient({
    url: 'https://example.test/stream', method: 'POST', transport,
    heartbeatTimeoutMs: 100, onEvent: event => events.push(event),
  });
  const pending = client.connect();
  try {
    await vi.advanceTimersByTimeAsync(50);
    send!('{"type":"future_event"}');
    for (const noise of ['{}', 'null', '[]', '{"type":42}', '{"type":"  "}']) {
      await vi.advanceTimersByTimeAsync(18);
      send!(noise);
    }
    await vi.advanceTimersByTimeAsync(9);
    expect(events[0]).toEqual({ type: 'future_event' });
    expect(events.some(event => event?.type === 'error')).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(events.at(-1)).toMatchObject({
      type: 'error', code: 'stream_observation_interrupted', retryable: false,
    });
    await pending;
    expect(transport).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);
  } finally {
    client.close();
    await pending;
  }
});

test('heartbeat timeout reconnects after backoff and emits only one retryable error', async () => {
  vi.useFakeTimers();
  const fetch = vi.fn().mockImplementationOnce((_url, init) => Promise.resolve(stalledResponse(init.signal)))
    .mockImplementation(() => Promise.resolve(new Response("data: {\"type\":\"run_finished\",\"run_id\":\"run-fixture\",\"owner_generation\":4,\"status\":\"completed\"}\n\ndata: [DONE]\n\n")));
  vi.stubGlobal('fetch', fetch);
  const events: StreamEvent[] = [];
  const client = new SSEClient({
    url: 'https://example.test/stream', heartbeatTimeoutMs: 100, retryDelayMs: 1_000,
    maxRetries: 1, requireTerminalEvent: true, onEvent: (event) => events.push(event),
  });
  const pending = client.connect();
  await vi.advanceTimersByTimeAsync(100);
  expect(events.filter((event) => event.type === 'error')).toEqual([
    { type: 'error', code: 'stream_observation_interrupted', error_kind: 'stream_transport', message: 'Connection timed out after 100ms without heartbeat', retryable: true },
  ]);
  await vi.advanceTimersByTimeAsync(999);
  expect(fetch).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(1);
  await pending;
  expect(fetch).toHaveBeenCalledTimes(2);
  expect(events.at(-1)).toEqual({ run_id: "run-fixture", owner_generation: 4, status: "completed", type: 'run_finished' });
  expect(events.filter((event) => event.type === 'error')).toHaveLength(1);
  expect(vi.getTimerCount()).toBe(0);
  client.close();
});

for (const maxRetries of [0, 1]) {
  test(`heartbeat timeout respects maxRetries=${maxRetries} and marks exhaustion`, async () => {
    vi.useFakeTimers();
    const fetch = vi.fn().mockImplementation((_url, init) => Promise.resolve(stalledResponse(init.signal)));
    vi.stubGlobal('fetch', fetch);
    const events: StreamEvent[] = [];
    const client = new SSEClient({
      url: 'https://example.test/stream', heartbeatTimeoutMs: 100, retryDelayMs: 10,
      maxRetries, onEvent: (event) => events.push(event),
    });
    const pending = client.connect();
    await vi.runAllTimersAsync();
    await pending;
    expect(fetch).toHaveBeenCalledTimes(maxRetries + 1);
    const errors = events.filter((event) => event.type === 'error');
    expect(errors).toHaveLength(maxRetries + 1);
    expect(errors.at(-1)).toMatchObject({ retryable: false });
    expect(vi.getTimerCount()).toBe(0);
    client.close();
  });
}

for (const cancel of ['close', 'external-abort']) {
  test(`${cancel} interrupts backoff after heartbeat timeout`, async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const fetch = vi.fn().mockImplementation((_url, init) => Promise.resolve(stalledResponse(init.signal)));
    vi.stubGlobal('fetch', fetch);
    const client = new SSEClient({
      url: 'https://example.test/stream', signal: controller.signal,
      heartbeatTimeoutMs: 100, retryDelayMs: 10_000, maxRetries: 2, onEvent: () => {},
    });
    let settled = false;
    const pending = client.connect().finally(() => { settled = true; });
    await vi.advanceTimersByTimeAsync(100);
    expect(settled).toBe(false);
    if (cancel === 'close') client.close(); else controller.abort();
    await vi.advanceTimersByTimeAsync(1);
    expect(settled).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    await pending;
    await vi.runAllTimersAsync();
    expect(fetch).toHaveBeenCalledTimes(1);
    client.close();
  });
}

test('a terminal event on an open body suppresses heartbeat failure and retry', async () => {
  vi.useFakeTimers();
  const fetch = vi.fn().mockImplementation((_url, init) => Promise.resolve(stalledResponse(init.signal, true)));
  vi.stubGlobal('fetch', fetch);
  const events: StreamEvent[] = [];
  const client = new SSEClient({
    url: 'https://example.test/stream', heartbeatTimeoutMs: 100, retryDelayMs: 10,
    maxRetries: 1, requireTerminalEvent: true, onEvent: (event) => events.push(event),
  });
  const pending = client.connect();
  await vi.advanceTimersByTimeAsync(1_000);
  expect(events).toEqual([{ run_id: "run-fixture", owner_generation: 4, status: "completed", type: 'run_finished' }]);
  expect(fetch).toHaveBeenCalledTimes(1);
  client.close();
  await pending;
  expect(vi.getTimerCount()).toBe(0);
});

test.each(["root", "child"])("heartbeat detects unfinished observation after %s completion", async producer => {
  vi.useFakeTimers();
  const frames = 'data: {"type":"session_info","run_id":"root"}\n\n'
    + 'data: ' + JSON.stringify({ type: "run_finished", run_id: producer, owner_generation: 4, status: "completed" }) + '\n\n';
  const fetch = vi.fn().mockImplementation((_url, init) => Promise.resolve(stalledResponse(init.signal, false, frames)));
  vi.stubGlobal('fetch', fetch);
  const events: StreamEvent[] = [];
  const client = new SSEClient({
    url: 'https://example.test/stream', method: 'POST', heartbeatTimeoutMs: 100,
    maxRetries: 0, requireTerminalEvent: true, onEvent: event => events.push(event),
  });
  const pending = client.connect();
  await vi.advanceTimersByTimeAsync(100);
  await pending;
  expect(events.at(-1)).toMatchObject({ type: "error", code: "stream_observation_interrupted", retryable: false });
  expect(fetch).toHaveBeenCalledTimes(1);
  client.close();
});
