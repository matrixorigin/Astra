import { afterEach, expect, test, vi } from 'vitest';
import { SSEClient } from '../index';
import type { ConnectionState } from '../types';

afterEach(() => { vi.unstubAllGlobals(); vi.restoreAllMocks(); vi.useRealTimers(); });

test.each(['close', 'external-abort'])('%s stops delivery of already buffered events', async (cancel) => {
  const controller = new AbortController();
  const received: unknown[] = [];
  const transport = vi.fn().mockResolvedValue(new Response(
    'data: {"type":"text_delta","content":"first"}\n\n' +
    'data: {"type":"text_delta","content":"stale"}\n\n' +
    "data: {\"type\":\"run_finished\",\"run_id\":\"run-fixture\",\"owner_generation\":4,\"status\":\"completed\"}\n\ndata: [DONE]\n\n",
  ));
  const client = new SSEClient({
    url: 'https://example.test/stream', signal: controller.signal, transport,
    onEvent: (event) => {
      received.push(event);
      if (cancel === 'close') client.close(); else controller.abort();
    },
  });
  await client.connect();
  expect(received).toEqual([{ type: 'text_delta', content: 'first' }]);
});

for (const cancel of ['external-abort', 'close']) {
  test(`${cancel} settles connect during backoff without reconnecting`, async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const states: ConnectionState[] = [];
    const fetch = vi.fn().mockImplementation((_url, init) => Promise.reject(
      init.signal.aborted ? new DOMException('Aborted', 'AbortError') : new Error('Connection failed'),
    ));
    vi.stubGlobal('fetch', fetch);
    const client = new SSEClient({
      url: 'https://example.test/stream', signal: controller.signal,
      retryDelayMs: 10_000, maxRetries: 2, onEvent: () => {},
      onStateChange: (state) => states.push(state),
    });
    let settled = false;
    const pending = client.connect().finally(() => { settled = true; });
    await vi.advanceTimersByTimeAsync(1);
    if (cancel === 'close') client.close(); else controller.abort();
    await vi.advanceTimersByTimeAsync(100);
    const settledPromptly = settled;
    const timersAfterCancel = vi.getTimerCount();
    await vi.runAllTimersAsync();
    await pending;
    client.close();
    expect(settledPromptly).toBe(true);
    expect(timersAfterCancel).toBe(0);
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(states.filter((state) => state === 'connecting')).toHaveLength(1);
  });
}

test('an already aborted signal never starts a fetch or connecting state', async () => {
  const controller = new AbortController();
  controller.abort();
  const fetch = vi.fn();
  const state = vi.fn();
  vi.stubGlobal('fetch', fetch);
  const client = new SSEClient({
    url: 'https://example.test/stream', signal: controller.signal,
    onEvent: () => {}, onStateChange: state,
  });
  await client.connect();
  expect(fetch).not.toHaveBeenCalled();
  expect(state).not.toHaveBeenCalled();
});

test('retry delay still retries normally and releases external abort listeners', async () => {
  vi.useFakeTimers();
  const controller = new AbortController();
  const add = vi.spyOn(controller.signal, 'addEventListener');
  const remove = vi.spyOn(controller.signal, 'removeEventListener');
  const fetch = vi.fn().mockRejectedValueOnce(new Error('Connection failed'))
    .mockImplementation(() => Promise.resolve(new Response("data: {\"type\":\"run_finished\",\"run_id\":\"run-fixture\",\"owner_generation\":4,\"status\":\"completed\"}\n\ndata: [DONE]\n\n")));
  vi.stubGlobal('fetch', fetch);
  const received = vi.fn();
  const client = new SSEClient({
    url: 'https://example.test/stream', signal: controller.signal,
    retryDelayMs: 1_000, maxRetries: 1, onEvent: received,
  });
  const pending = client.connect();
  await vi.advanceTimersByTimeAsync(999);
  expect(fetch).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(1);
  await pending;
  expect(fetch).toHaveBeenCalledTimes(2);
  expect(received).toHaveBeenLastCalledWith({ run_id: "run-fixture", owner_generation: 4, status: "completed", type: 'run_finished' });
  expect(remove.mock.calls.map(([event, listener]) => [event, listener]))
    .toEqual(add.mock.calls.map(([event, listener]) => [event, listener]));
  client.close();
  // A deliberate new connect still works after close.
  await client.connect();
  expect(fetch).toHaveBeenCalledTimes(3);
  expect(vi.getTimerCount()).toBe(0);
  client.close();
});

test('close from the error callback does not schedule backoff', async () => {
  vi.useFakeTimers();
  const fetch = vi.fn().mockRejectedValue(new Error('Connection failed'));
  vi.stubGlobal('fetch', fetch);
  const client = new SSEClient({
    url: 'https://example.test/stream', maxRetries: 2,
    onEvent: () => client.close(),
  });
  await client.connect();
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(vi.getTimerCount()).toBe(0);
});

test('close from the connecting callback prevents the fetch', async () => {
  const fetch = vi.fn();
  vi.stubGlobal('fetch', fetch);
  const client = new SSEClient({
    url: 'https://example.test/stream', onEvent: () => {},
    onStateChange: (state) => { if (state === 'connecting') client.close(); },
  });
  await client.connect();
  expect(fetch).not.toHaveBeenCalled();
});


test.each([false, true])('close/reopen keeps old buffered events cancelled (immediate=%s)', async (immediate) => {
  const received: unknown[] = [];
  const lines: string[] = [];
  const states: ConnectionState[] = [];
  const transport = vi.fn()
    .mockResolvedValueOnce(new Response(
      'data: {"type":"text_delta","content":"first"}\n\n' +
      'data: {"type":"text_delta","content":"stale"}\n\n' +
      "data: {\"type\":\"run_finished\",\"owner_generation\":4,\"status\":\"completed\",\"run_id\":\"old\"}\n\ndata: [DONE]\n\n",
    ))
    .mockResolvedValueOnce(new Response(
      'data: {"type":"text_delta","content":"fresh"}\n\n' +
      "data: {\"type\":\"run_finished\",\"owner_generation\":4,\"status\":\"completed\",\"run_id\":\"new\"}\n\ndata: [DONE]\n\n",
    ));
  let reopened: Promise<void> | undefined;
  const client = new SSEClient({
    url: 'https://example.test/stream', transport, maxRetries: 0,
    requireTerminalEvent: true,
    onRawLine: (line) => lines.push(line),
    onStateChange: (state) => states.push(state),
    onEvent: (event) => {
      received.push(event);
      if (received.length === 1) {
        client.close();
        if (immediate) reopened = client.connect();
      }
    },
  });
  await client.connect();
  if (!immediate) reopened = client.connect();
  await reopened;
  expect(received).toEqual([
    { type: 'text_delta', content: 'first' },
    { type: 'text_delta', content: 'fresh' },
    { owner_generation: 4, status: "completed", type: 'run_finished', run_id: 'new' },
  ]);
  expect(lines).toEqual([
    'data: {"type":"text_delta","content":"first"}', '',
    'data: {"type":"text_delta","content":"fresh"}', '',
    'data: {"type":"run_finished","owner_generation":4,"status":"completed","run_id":"new"}', '',
    'data: [DONE]', '',
  ]);
  expect(transport).toHaveBeenCalledTimes(2);
  expect(states).toEqual(['connecting', 'connected', 'disconnected',
    'connecting', 'connected', 'disconnected']);
});


test.each(['line', 'separator'] as const)('reopen from an old raw %s callback suppresses its remaining lines and event', async (trigger) => {
  const first = 'data: {"type":"text_delta","content":"old"}';
  const fresh = 'data: {"type":"text_delta","content":"fresh"}';
  const transport = vi.fn()
    .mockResolvedValueOnce(new Response(`${first}\r\n\r\n: stale heartbeat\r\nid: 4\r\ndata: [DONE]\r\n\r\n`))
    .mockResolvedValueOnce(new Response(`${fresh}\r\n\r\ndata: [DONE]\r\n\r\n`));
  const lines: string[] = [];
  const events: unknown[] = [];
  let reopened: Promise<void> | undefined;
  const client = new SSEClient({
    url: 'https://example.test/stream', transport, maxRetries: 0, requireTerminalEvent: true,
    onRawLine: (line) => {
      lines.push(line);
      if (!reopened && (trigger === 'line' ? line === first : line === '')) {
        client.close();
        reopened = client.connect();
      }
    },
    onEvent: (event) => events.push(event),
  });
  await client.connect();
  expect(reopened).toBeDefined();
  await reopened;
  expect(lines).toEqual([first, ...(trigger === 'separator' ? [''] : []), fresh, '', 'data: [DONE]', '']);
  expect(events).toEqual([{ type: 'text_delta', content: 'fresh' }]);
  expect(transport).toHaveBeenCalledTimes(2);
});

test('reopen from an EOF raw line suppresses that old unterminated event', async () => {
  const oldLine = 'data: {"type":"text_delta","content":"old"}';
  const freshLine = 'data: {"type":"text_delta","content":"fresh"}';
  const transport = vi.fn()
    .mockResolvedValueOnce(new Response(oldLine))
    .mockResolvedValueOnce(new Response(`${freshLine}\n\ndata: [DONE]\n\n`));
  const lines: string[] = [];
  const events: unknown[] = [];
  let reopened: Promise<void> | undefined;
  const client = new SSEClient({
    url: 'https://example.test/stream', transport, maxRetries: 0, requireTerminalEvent: true,
    onRawLine: (line) => {
      lines.push(line);
      if (line === oldLine) {
        client.close();
        reopened = client.connect();
      }
    },
    onEvent: (event) => events.push(event),
  });
  await client.connect();
  expect(reopened).toBeDefined();
  await reopened;
  expect(lines).toEqual([oldLine, freshLine, '', 'data: [DONE]', '']);
  expect(events).toEqual([{ type: 'text_delta', content: 'fresh' }]);
});

test.each(['connecting', 'connected'] as const)('close/reopen from %s cannot start or read the old connection', async (phase) => {
  const oldLine = 'data: {"type":"text_delta","content":"old"}';
  const freshLine = 'data: {"type":"text_delta","content":"fresh"}';
  let requests = 0;
  const transport = vi.fn().mockImplementation(() => {
    requests++;
    const line = phase === 'connected' && requests === 1 ? oldLine : freshLine;
    return Promise.resolve(new Response(`${line}\n\ndata: [DONE]\n\n`));
  });
  const lines: string[] = [];
  const events: unknown[] = [];
  const states: ConnectionState[] = [];
  let reentered = false;
  let reopened: Promise<void> | undefined;
  const client = new SSEClient({
    url: 'https://example.test/stream', transport, maxRetries: 0, requireTerminalEvent: true,
    onStateChange: (state) => {
      states.push(state);
      if (!reentered && state === phase) {
        reentered = true;
        client.close();
        reopened = client.connect();
      }
    },
    onRawLine: (line) => lines.push(line),
    onEvent: (event) => events.push(event),
  });
  await client.connect();
  expect(reopened).toBeDefined();
  await reopened;
  expect(transport).toHaveBeenCalledTimes(phase === 'connecting' ? 1 : 2);
  expect(lines).toEqual([freshLine, '', 'data: [DONE]', '']);
  expect(events).toEqual([{ type: 'text_delta', content: 'fresh' }]);
  expect(states).toEqual([
    'connecting', ...(phase === 'connected' ? ['connected'] : []), 'disconnected',
    'connecting', 'connected', 'disconnected',
  ]);
});

test('reopening from an abort listener retains the replacement controller', async () => {
  vi.useFakeTimers();
  const first = 'data: {"type":"text_delta","content":"first"}';
  const second = 'data: {"type":"text_delta","content":"second"}';
  const last = 'data: {"type":"text_delta","content":"last"}';
  const stale = 'data: {"type":"text_delta","content":"stale"}';
  const bodies = [first, second, last].map((line) => `${line}\n\n${stale}\n\ndata: [DONE]\n\n`);
  bodies[2] = `${last}\n\ndata: [DONE]\n\n`;
  const lines: string[] = [];
  const events: unknown[] = [];
  const states: ConnectionState[] = [];
  let client: SSEClient;
  let fromAbort: Promise<void> | undefined;
  let reopened: Promise<void> | undefined;
  let requests = 0;
  const transport = vi.fn((_url: string, init: RequestInit) => {
    const index = requests++;
    if (index === 0) init.signal?.addEventListener('abort', () => { fromAbort = client.connect(); }, { once: true });
    return Promise.resolve(new Response(bodies[index]));
  });
  client = new SSEClient({
    url: 'https://example.test/stream', transport, maxRetries: 0,
    requireTerminalEvent: true, heartbeatTimeoutMs: 10_000,
    onStateChange: state => states.push(state),
    onRawLine: (line) => lines.push(line),
    onEvent: (event) => {
      events.push(event);
      if (events.length === 1) client.close();
      else if (events.length === 2) {
        client.close();
        reopened = client.connect();
      }
    },
  });
  await client.connect();
  expect(fromAbort).toBeDefined();
  await fromAbort;
  expect(reopened).toBeDefined();
  await reopened;
  expect(transport).toHaveBeenCalledTimes(3);
  expect(states).toEqual([
    'connecting', 'connected', 'connecting', 'connected', 'disconnected',
    'connecting', 'connected', 'disconnected',
  ]);
  expect(lines).toEqual([first, '', second, '', last, '', 'data: [DONE]', '']);
  expect(events).toEqual([
    { type: 'text_delta', content: 'first' },
    { type: 'text_delta', content: 'second' },
    { type: 'text_delta', content: 'last' },
  ]);
  expect(vi.getTimerCount()).toBe(0);
});

test('reopening from a raw callback preserves the replacement heartbeat timeout', async () => {
  vi.useFakeTimers();
  const oldLine = 'data: {"type":"text_delta","content":"old"}';
  const replacement = new ReadableStream<Uint8Array>({
    start(controller) { controller.enqueue(new TextEncoder().encode(': replacement\n')); },
  });
  const transport = vi.fn()
    .mockResolvedValueOnce(new Response(`${oldLine}\n\n: stale\ndata: [DONE]\n\n`))
    .mockResolvedValueOnce(new Response(replacement));
  const lines: string[] = [];
  const events: unknown[] = [];
  let reopened: Promise<void> | undefined;
  const client = new SSEClient({
    url: 'https://example.test/stream', transport, maxRetries: 0, heartbeatTimeoutMs: 100,
    onRawLine: (line) => {
      lines.push(line);
      if (line === oldLine) {
        client.close();
        reopened = client.connect();
      }
    },
    onEvent: (event) => events.push(event),
  });
  const old = client.connect();
  await vi.advanceTimersByTimeAsync(0);
  await old;
  expect(reopened).toBeDefined();
  expect(lines).toEqual([oldLine, ': replacement']);
  expect(vi.getTimerCount()).toBe(1);
  await vi.advanceTimersByTimeAsync(100);
  await reopened;
  expect(events).toEqual([expect.objectContaining({
    type: 'error', code: 'stream_observation_interrupted', retryable: false,
  })]);
  expect(transport).toHaveBeenCalledTimes(2);
  expect(vi.getTimerCount()).toBe(0);
});

test('external abort releases the current connection heartbeat timer', async () => {
  vi.useFakeTimers();
  const controller = new AbortController();
  const client = new SSEClient({
    url: 'https://example.test/stream', signal: controller.signal,
    heartbeatTimeoutMs: 10_000,
    transport: vi.fn().mockResolvedValue(new Response(
      'data: {"type":"text_delta","content":"first"}\n\n',
    )),
    onEvent: () => controller.abort(),
  });
  await client.connect();
  expect(vi.getTimerCount()).toBe(0);
});
