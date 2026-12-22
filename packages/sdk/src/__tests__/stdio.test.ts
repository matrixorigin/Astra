import { fileURLToPath } from 'node:url';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { beforeEach, expect, it, vi } from 'vitest';
import { StdioClient, type Pending, type Start } from '../stdio';

const executable = fileURLToPath(new URL('../../../python/fixture_stdio.py', import.meta.url));

beforeEach(() => {
  const dir = mkdtempSync(join(tmpdir(), 'astra-peer-'));
  vi.stubEnv('ASTRA_STDIO_FIXTURE_DIR', dir);
  return () => {
    vi.unstubAllEnvs();
    rmSync(dir, { recursive: true, force: true });
  };
});

it('waits for settlement after stdout closes during shutdown', async () => {
  const client = new StdioClient({ profile: 'settle', executable, async save() {} });
  await client.run({ request: { input: [{ type: 'text', text: 'hello' }] } }, 0);
  expect(readFileSync(join(process.env.ASTRA_STDIO_FIXTURE_DIR!, 'settled'), 'utf8')).toBe('done');
});

it.each(['31', '32', '33', '80', '80-mixed', '24-mixed-tools5', '0-mixed-tools65', '0-mixed-after-tools65', '24-mixed-after-tools1024', '25-mixed-after-snapshot-tools4', '23-mixed-after-queued-snapshot-tools5', '22-mixed-after-queued-snapshot-gap-tools5'])('keeps approvals and completion after %s deltas', async count => {
  const deltas: string[] = [];
  const tools: string[] = [];
  const approve = vi.fn(async () => true);
  const client = new StdioClient({
    profile: 'burst-' + count,
    executable,
    async save() {}, approve,
    async event({ method, params }) {
      if (method === 'item/started' || method === 'item/completed') tools.push(method + params.item.id);
      if (method === 'item/agentMessage/snapshot') deltas.push(params.text);
      if (method === 'item/agentMessage/delta') deltas.push(params.delta);
    },
  });
  const result = await client.run({ request: { input: [{ type: 'text', text: 'hello' }] } }, 0);
  expect(result).toMatchObject({ status: 'completed' });
  expect(approve).toHaveBeenCalledOnce();
  const calls = Number(count.split('-tools')[1] ?? 0);
  expect(tools).toEqual(Array.from({length: calls}, (_, i) => ['item/started' + i, 'item/completed' + i]).flat());
  if (count.includes('-gap-')) expect(deltas).toEqual(['repaired']);
  else if (count.includes('-snapshot-')) expect(deltas).toEqual(['repaired', ' resumed']);
  else if (count.includes('-mixed')) expect(deltas.every(d => d === 'x')).toBe(true);
  else expect(deltas.join('')).toBe('x'.repeat(Number(count)));
});

it('retains the original key when the control backlog exceeds the hard limit', async () => {
  const saved: Pending[] = [];
  const client = new StdioClient({
    profile: 'burst-0-mixed-after-tools1025', executable,
    async save(record) { saved.push(record); },
    async approve() { return true; },
  });
  const result = await client.run({ request: { input: [{ type: 'text', text: 'hello' }] } }, 0);
  expect(result).toMatchObject({ pending: { key: saved[0].key }, reason: 'pipe_lost' });
});

it.each([1, 0, -1])('checks the encoded UTF-8 frame at limit offset %i', async offset => {
  const save = vi.fn(async () => {});
  const client = new StdioClient({ profile: 'bridge', save, executable });
  const id = '0'.repeat(36);
  const params = {
    input: [{ type: 'text', text: '界' }], actionScope: 'scope', threadId: 'thread-' + id, actionId: id,
  };
  const overhead = Buffer.byteLength(JSON.stringify({ jsonrpc: '2.0', id, method: 'turn/start', params }));
  const text = '界' + 'x'.repeat(8 * 1024 * 1024 - overhead + offset);
  const result = client.run({ request: { input: [{ type: 'text', text }] } }, 0);
  if (offset > 0) {
    await expect(result).rejects.toThrow('frame too large');
    expect(save).not.toHaveBeenCalled();
  } else {
    await expect(result).resolves.toMatchObject({ status: 'completed' });
  }
});

it.each(['prompt', 'recover', 'stale', 'rotate'])('handles %s with a stable action key', async profile => {
  const saved: Pending[] = [];
  const client = new StdioClient({
    profile,
    executable,
    async save(record) { saved.push(record); },
    async approve(approval) { return approval.id === 'approval'; },
  });
  const receipt = await client.run({ request: { input: [{ type: 'text', text: 'hello' }] } });
  expect(receipt).toMatchObject({
    actionId: saved[0].key.actionId,
    runId: 'run',
    output: [{ type: 'text', text: 'turn/start' }],
  });
  expect(saved[0].admitted).toBe(false);
  expect(saved.at(-1)).toMatchObject({ admitted: true, runId: 'run' });
});

it.each([['busy', 'credentials_busy'], ['replaced', 'credentials_unavailable']])(
  'keeps the admitted action when approval credentials are %s', async (profile, reason) => {
    const saved: Pending[] = [];
    const approve = vi.fn(async () => true);
    const client = new StdioClient({
      profile, executable, approve,
      async save(record) { saved.push(record); },
    });
    const result = await client.run({ request: { input: [{ type: 'text', text: 'hello' }] } });
    expect(result).toEqual({ pending: saved.at(-1), reason });
    expect(saved.at(-1)).toMatchObject({ admitted: true, key: saved[0].key });
    expect(approve).toHaveBeenCalledOnce();
  },
);

it('keeps the admitted action and Stop on a non-retryable reconnect login failure', async () => {
  const saved: Pending[] = [];
  const client = new StdioClient({ profile: 'init-lost', executable, async save(record) { saved.push(record); } });
  const first = await client.run({ request: { input: [{ type: 'text', text: 'hello' }] } });
  const record = saved.at(-1)!;
  expect(record.admitted).toBe(true);
  expect(first).toEqual({ pending: record, reason: 'credentials_unavailable' });
  const pending = { ...record, stopPending: true };
  expect(await client.run({ pending })).toEqual({ pending, reason: 'credentials_unavailable' });
  const log = readFileSync(join(process.env.ASTRA_STDIO_FIXTURE_DIR!, 'initializations'), 'utf8');
  expect(log.trim().split('\n')).toEqual([record.key.threadId, record.key.threadId]);
  await expect(client.run({ request: record.request, thread: record.key.threadId }))
    .rejects.toMatchObject({ method: 'initialize' });
});

it.each([false, true])('keeps the original action on busy reattachment (Stop: %s)', async stopPending => {
  const client = new StdioClient({ profile: 'reattach-busy', executable, async save() {} });
  const first = await client.run({ request: { input: [{ type: 'text', text: 'hello' }] } }, 0);
  if (!('pending' in first)) throw new Error('expected a pending action');
  const pending = { ...first.pending, stopPending };
  expect(pending.admitted).toBe(true);
  expect(await client.run({ pending }, 2)).toEqual({ pending, reason: 'credentials_busy' });
  const method = stopPending ? 'turn/interrupt' : 'turn/observe';
  const log = readFileSync(join(process.env.ASTRA_STDIO_FIXTURE_DIR!, 'attempts'), 'utf8');
  expect(log.trim().split('\n')).toEqual(Array(3).fill(method + ' ' + pending.key.actionId));
});

it('propagates approval scope denials', async () => {
  const client = new StdioClient({
    profile: 'denied',
    executable,
    async save() {},
    async approve() { return true; },
  });
  await expect(client.run({ request: { input: [{ type: 'text', text: 'hello' }] } }))
    .rejects.toMatchObject({ error: { data: { code: 'scope_denied' } } });
});

it('rejects unsafe structured integers before callbacks see a rounded result', async () => {
  const events: string[] = [];
  const client = new StdioClient({
    profile: 'unsafe',
    executable,
    async save() {},
    async event(frame) { events.push(frame.method); },
  });
  await expect(client.run({ request: {
    input: [{ type: 'text', text: 'number' }], outputSchema: { type: 'integer' },
  } })).rejects.toThrow(RangeError);
  expect(events).not.toContain('turn/completed');
});

it.each(['start-denied', 'observe-denied'])('identifies which RPC was rejected for %s', async profile => {
  const client = new StdioClient({
    profile,
    executable,
    async save() {},
  });
  await expect(client.run({ request: { input: [{ type: 'text', text: 'hello' }] } }))
    .rejects.toMatchObject({ method: profile === 'start-denied' ? 'turn/start' : 'turn/observe' });
});

it('rejects unsafe schema integers before saving or starting an action', async () => {
  const saved: Pending[] = [];
  const client = new StdioClient({
    profile: 'unsafe',
    async save(record) { saved.push(record); },
  });
  await expect(client.run({ request: {
    input: [{ type: 'text', text: 'hello' }],
    outputSchema: { type: 'integer', enum: [Number.MAX_SAFE_INTEGER + 1] },
  } })).rejects.toThrow(RangeError);
  expect(saved).toEqual([]);
});

it.each([true, false])('only a committed Stop survives disconnect (save fails: %s)', async fail => {
  const saved: Pending[] = [];
  let attempted = false;
  const client = new StdioClient({
    profile: 'stop-loss',
    executable,
    async save(record) {
      if (fail && record.stopPending) throw new Error('disk full');
      saved.push(record);
    },
    async event(frame) {
      if (attempted || frame.method !== 'turn/runBound') return;
      attempted = true;
      if (fail) await expect(client.interrupt()).rejects.toThrow('disk full');
      else await expect(client.interrupt()).rejects.toBeInstanceOf(Error); // peer exits before the reply
    },
  });
  const result = await client.run({ request: { input: [{ type: 'text', text: 'wait' }] } });
  expect(attempted).toBe(true);
  expect(saved.at(-1)?.stopPending).toBe(!fail);
  expect(result).toMatchObject({ status: fail ? 'completed' : 'cancelled' });
});

const prompt: Start = { input: [{ type: 'text', text: 'wait' }], permissionMode: 'prompt' };

it('delivers Stop and closes the pending prompt without a user decision', async () => {
  const events: string[] = [];
  let closed = false;
  const client = new StdioClient({
    profile: 'stop-prompt', executable, async save() {},
    async event(frame) { events.push(frame.method); },
    async approve(_, signal) {
      const decision = new Promise<boolean>(resolve => {
        signal.addEventListener('abort', () => { closed = true; resolve(true); });
      });
      await client.interrupt();
      return decision;
    },
  });
  const result = await client.run({ request: prompt }, 0);
  expect(result).toMatchObject({ status: 'cancelled' });
  expect(events.slice(-2)).toEqual(['approval/closed', 'turn/completed']);
  expect(closed).toBe(true);
});

it.each(['missing-run', 'wrong-basis'])('rejects %s before publishing completion', async profile => {
  const events: string[] = [];
  const client = new StdioClient({
    profile, executable, async save() {},
    async event(frame) { events.push(frame.method); },
  });
  await expect(client.run({ request: { input: prompt.input } })).rejects.toThrow('contradictory receipt');
  expect(events).not.toContain('turn/completed');
});

it('returns the deferred reason even without an event handler', async () => {
  const client = new StdioClient({ profile: 'defer', executable, async save() {} });
  await expect(client.run({ request: { input: prompt.input } }, 1))
    .resolves.toMatchObject({ reason: 'observation_unavailable', pending: { runId: 'run' } });
});

it('propagates a failed host decision without reattaching', async () => {
  const error = new Error('prompt unavailable');
  const client = new StdioClient({
    profile: 'prompt', executable, async save() {},
    async approve() { throw error; },
  });
  await expect(client.run({ request: prompt })).rejects.toBe(error);
});

it('freezes the request before the first asynchronous handshake', async () => {
  const saved: Pending[] = [];
  const client = new StdioClient({
    profile: 'bridge', executable, async save(record) { saved.push(record); },
  });
  const allowTools: string[] = [];
  const request: Start = { input: [{ type: 'text', text: 'original' }], allowTools };
  const result = client.run({ request });
  request.input[0] = { type: 'text', text: 'changed' };
  allowTools.push('read_file');
  await result;
  expect(saved[0].request).toEqual({ input: [{ type: 'text', text: 'original' }], allowTools: [] });
});
