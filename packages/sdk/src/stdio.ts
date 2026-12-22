/** Node-only Astra stdio v1 client. Import from @astra/sdk/stdio. */
import type { ArtifactPublicationV1 } from './types';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';

type ObjectFrame = Record<string, any>;
export type Key = { actionScope: string; threadId: string; actionId: string };
export interface Start {
  outputSchema?: Record<string, unknown>;
  input: ({ type: 'text'; text: string } | { type: 'artifactRef'; handle: string } | { type: 'image'; mediaType: string; dataBase64: string })[];
  budget?: { timeoutSeconds?: number; hardTurnLimit?: number };
  permissionMode?: 'deny' | 'prompt';
  allowTools?: string[];
  offeringId?: string;
}
export type Pending = { profile: string; revision: string; key: Key; request: Start; stopPending: boolean; admitted: boolean; runId?: string };
export type Receipt = Omit<Key, 'actionScope'> & {
  status: string; requestId: string; basis: string; runId?: string; eventIndex?: number;
  output: ({ type: 'text'; text: string } | { type: 'json'; value: unknown })[] | null;
  outputError?: { code: string };
  toolOutcomesConfirmed: boolean;
  refreshThread: boolean;
  committed?: boolean;
  commitUnknown?: boolean;
  projectionRepairRequired?: boolean;
  sessionId?: string;
  artifacts: ArtifactPublicationV1[] | null;
  usage: { inputTokens: number; outputTokens: number } | null;
  error: { code: string; message: string; retryable: boolean } | null;
};
export interface Options {
  profile: string;
  executable?: string;
  save(record: Pending): Promise<void>;
  approve?(approval: ObjectFrame, signal: AbortSignal): Promise<boolean>;
  event?(frame: ObjectFrame): Promise<void>;
}
export class Rejected extends Error {
  constructor(readonly error: ObjectFrame, readonly method: string) { super(error.message); }
}
class PipeLoss extends Error {
  constructor(readonly reason = 'pipe_lost') { super(reason); }
}

function validateReceipt(record: Pending, p: ObjectFrame) {
  if (p.basis === 'run') {
    if (typeof p.runId === 'string' && p.runId.trim() && (!record.runId || record.runId === p.runId)
        && ['completed', 'failed', 'cancelled', 'delegated', 'paused'].includes(p.status)) return;
  } else if (!record.admitted && !record.runId && p.runId === undefined) {
    if ((p.basis === 'attempt_rejected' && p.status === 'failed') ||
        (p.basis === 'stopped_before_admission' && p.status === 'cancelled')) return;
  }
  throw new Error('contradictory receipt');
}

function replacesPreview({ method, params }: ObjectFrame): boolean {
  return method === 'item/agentMessage/snapshot' ||
    (method === 'item/completed' && params.item?.type === 'agentMessage');
}

const limit = 8 * 1024 * 1024;

function checkNumber(_key: string, value: unknown) {
  if (typeof value === 'number' && (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value)))) {
    throw new RangeError('stdio number outside the safe JavaScript range');
  }
  return value;
}

function encode(method: string, params: ObjectFrame, id: string) {
  const data = JSON.stringify({ jsonrpc: '2.0', id, method, params }, checkNumber);
  if (Buffer.byteLength(data) > limit) throw new RangeError('frame too large');
  return data;
}

type Prompt = {
  controller: AbortController;
  decision?: { allow: boolean } | { error: unknown };
};

// The CLI drains native refresh settlement for up to 20s after stdin EOF.
const shutdownGraceMs = 22_000;

class Pipe {
  private readonly child;
  private readonly closed: Promise<void>;
  private readonly replies = new Map<string, { method: string; resolve(v: any): void; reject(e: Error): void }>();
  private queue: { frame: ObjectFrame; size: number }[] = [];
  private size = 0;
  private previewGap = false;
  private previews = 0;
  private wake?: () => void;
  private space?: () => void;
  private readonly prompts = new Map<string, Prompt>();
  private ended = false;
  private failure: Error = new PipeLoss();

  constructor(options: Options, thread?: string) {
    const args = ['serve', 'stdio', '--caller-profile', options.profile];
    if (thread) args.push('--bound-thread', thread);
    const child = this.child = spawn(options.executable ?? 'astra', args, { stdio: ['pipe', 'pipe', 'ignore'] });
    this.closed = new Promise(resolve => child.once('close', () => resolve()));
    child.on('error', () => this.end());
    child.stdin.on('error', () => this.end());
    void this.read();
  }

  private end() {
    this.ended = true;
    for (const prompt of this.prompts.values()) prompt.controller.abort();
    this.prompts.clear();
    for (const reply of this.replies.values()) reply.reject(this.failure);
    this.replies.clear();
    this.wake?.();
    this.space?.();
  }

  private async enqueue(frame: ObjectFrame, size: number) {
    const tail = this.queue.at(-1);
    const { method, params } = frame;
    if (method === 'item/agentMessage/delta') {
      // Reserve eight entries and one full frame for reliable notifications.
      if (this.previewGap || this.size + size > limit) {
        this.previewGap = true;
        return;
      }
      if (tail && tail.frame.method === method && tail.size + size <= 65536 &&
          ['requestId', 'threadId', 'actionId', 'runId', 'model_item_id'].every(k => tail.frame.params[k] === params[k])) {
        tail.frame.params.delta += params.delta;
        tail.size += size;
        this.size += size;
        return;
      }
      if (this.queue.length >= 24) {
        this.previewGap = true;
        return;
      }
    } else if (method === 'turn/status' && tail && tail.frame.method === method &&
               JSON.stringify(tail.frame.params) === JSON.stringify(params)) {
      return;
    }
    // Evict previews first. If only reliable events remain, let the pipe
    // apply backpressure until the consumer makes room.
    if (this.queue.length >= 32 || this.size + size > 2 * limit) {
      if (this.previews) {
        // A retained snapshot repairs only deltas preceding it.
        for (let i = this.queue.length - 1; i >= 0; i--) {
          const queued = this.queue[i]!.frame;
          if (replacesPreview(queued)) break;
          if (queued.method === 'item/agentMessage/delta') {
            this.previewGap = true;
            break;
          }
        }
        this.queue = this.queue.filter(entry => entry.frame.method !== 'item/agentMessage/delta');
        this.previews = 0;
        this.size = this.queue.reduce((total, entry) => total + entry.size, 0);
      }
      while (this.queue.length >= 32 || this.size + size > 2 * limit) {
        // A callback can be waiting for a reply behind this burst.
        // Bound read-ahead by both bytes and entries, then recover by key.
        if (this.replies.size) {
          if (this.queue.length >= 2048 || this.size + size > 2 * limit) throw new PipeLoss();
          break;
        }
        await new Promise<void>(resolve => { this.space = resolve; });
        this.space = undefined;
        if (this.ended) return;
      }
    }
    if (replacesPreview(frame)) this.previewGap = false;
    if (method === 'item/agentMessage/delta') this.previews++;
    this.queue.push({ frame, size });
    this.size += size;
    this.wake?.();
  }

  private async read() {
    let parts: Buffer[] = [];
    let size = 0;
    const decoder = new TextDecoder('utf-8', { fatal: true });
    try {
      for await (const chunk of this.child.stdout) {
        let offset = 0;
        while (offset < chunk.length) {
          const next = chunk.indexOf(10, offset);
          const part = chunk.subarray(offset, next < 0 ? chunk.length : next);
          size += part.length;
          if (size > limit) return;
          parts.push(part);
          if (next < 0) break;
          const frame = JSON.parse(decoder.decode(Buffer.concat(parts)), checkNumber);
          if (frame.jsonrpc !== '2.0') return;
          if ('id' in frame) {
            const reply = this.replies.get(frame.id);
            if (!reply) return;
            this.replies.delete(frame.id);
            if (frame.error) reply.reject(new Rejected(frame.error, reply.method));
            else reply.resolve(frame.result);
          } else if (frame.method !== 'thread/started') {
            await this.enqueue(frame, size);
            if (this.ended) return;
          }
          offset = next + 1;
          parts = [];
          size = 0;
        }
      }
    } catch (error) {
      if (error instanceof RangeError) this.failure = error;
      // A malformed or truncated stream cannot establish an outcome.
    } finally {
      this.end();
      if (!this.child.stdin.writableEnded) this.child.kill();
    }
  }

  async rpc(method: string, params: ObjectFrame): Promise<any> {
    const id = randomUUID();
    return this.send(method, id, encode(method, params, id));
  }

  async send(method: string, id: string, data: string): Promise<any> {
    if (this.ended) throw this.failure;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.failure = new PipeLoss('rpc_timeout');
        this.end();
      }, 30000);
      this.replies.set(id, {
        method,
        resolve(value) { clearTimeout(timer); resolve(value); },
        reject(error) { clearTimeout(timer); reject(error); },
      });
      this.space?.();
      this.child.stdin.write(data + '\n');
    });
  }

  closePrompt(id: string) {
    this.prompts.get(id)?.controller.abort();
    this.prompts.delete(id);
  }

  // Only the host decision runs concurrently. The consumer still owns all
  // writes and errors, so a late decision cannot reply on a new attachment.
  prompt(approval: ObjectFrame, approve: Options['approve']) {
    if (this.ended) return;
    const id = approval.id;
    if (this.prompts.has(id) || this.prompts.size >= 32) throw new PipeLoss();
    const prompt: Prompt = { controller: new AbortController() };
    this.prompts.set(id, prompt);
    const { signal } = prompt.controller;
    const ready = (decision: Prompt['decision']) => {
      if (signal.aborted) return;
      prompt.decision = decision;
      this.wake?.();
    };
    Promise.resolve(approve?.(structuredClone(approval), signal)).then(
      allow => ready({ allow: allow === true }),
      error => ready({ error }),
    );
  }

  private takeDecision() {
    for (const [id, { decision }] of this.prompts) {
      if (!decision) continue;
      this.prompts.delete(id);
      if ('error' in decision) throw decision.error;
      return { approvalId: id, decision: decision.allow ? 'allow_once' : 'deny' };
    }
  }

  async control(method: 'approval/respond' | 'turn/interrupt', params: ObjectFrame) {
    // Retry only explicit pre-delivery contention on this exact pipe.
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.rpc(method, params);
      } catch (error) {
        if (!(error instanceof Rejected)) throw error;
        const data = error.error.data;
        if (method === 'approval/respond' && data?.code === 'approval_closed') return;
        if (data?.code !== 'credentials_busy' || data.retryable !== true || attempt === 2) throw error;
        await delay(100 * 2 ** attempt);
      }
    }
  }

  async next(key: Key) {
    for (;;) {
      const answer = this.takeDecision();
      if (answer) {
        await this.control('approval/respond', { ...key, ...answer });
        continue;
      }
      if (this.queue.length || this.ended) break;
      await new Promise<void>(resolve => { this.wake = resolve; });
    }
    const entry = this.queue.shift();
    if (!entry) throw this.failure;
    if (entry.frame.method === 'item/agentMessage/delta') this.previews--;
    this.size -= entry.size;
    this.space?.();
    return entry.frame;
  }

  async close() {
    this.end();
    this.child.stdin.end();
    const timer = setTimeout(() => this.child.kill('SIGKILL'), shutdownGraceMs);
    await this.closed;
    clearTimeout(timer);
  }
}

export class StdioClient {
  private active?: { pipe: Pipe; record: Pending };
  private busy = false;
  private saved = Promise.resolve();
  private save(record: Pending, changes: Partial<Pick<Pending, 'stopPending' | 'admitted' | 'runId'>> = {}) {
    const commit = this.saved.then(async () => {
      await this.options.save(structuredClone({ ...record, ...changes }));
      Object.assign(record, changes);
    });
    // The caller sees the failure. Later writes start from the last committed record.
    this.saved = commit.catch(() => {});
    return commit;
  }
  constructor(private options: Options) {}

  async interrupt() {
    if (!this.active) throw new Error('no attachment');
    const { pipe, record } = this.active;
    await this.save(record, { stopPending: true });
    if (this.active?.pipe !== pipe) throw new PipeLoss();
    return pipe.control('turn/interrupt', record.key);
  }

  async guide(text: string, intentId: string, runId?: string) {
    if (!this.active) throw new Error('no attachment');
    return this.active.pipe.rpc('turn/guide', { ...this.active.record.key, text, intentId, runId });
  }

  async run(input: { request: Start; thread?: string } | { pending: Pending }, retries = 2):
    Promise<Receipt | { pending: Pending; reason: string }> {
    if (this.busy) throw new Error('busy');
    if (!Number.isInteger(retries) || retries < 0 || retries > 6) throw new RangeError('expected 0 to 6 retries');
    // The caller may reuse its form while the subprocess is starting.
    input = structuredClone(input);
    if ('request' in input) {
      JSON.stringify(input.request.outputSchema, checkNumber);
      JSON.stringify(input.request.budget, checkNumber);
    }
    let record = 'pending' in input ? input.pending : undefined;
    this.busy = true;
    this.saved = Promise.resolve();
    const { profile, approve, event } = this.options;
    let reason = 'pipe_lost';
    try {
      for (let attempt = 0; ; attempt++) {
        const thread = record?.key.threadId ?? ('thread' in input ? input.thread : undefined);
        const pipe = new Pipe(this.options, thread);
        try {
          const hello = await pipe.rpc('initialize', { protocolVersion: '1', approvals: !!approve });
          const actionScope = hello.actionScope;
          if (hello.protocolVersion !== '1' || !actionScope || !hello.callerRevision || !hello.capabilities.methods.includes('turn/observe')) throw new Error('invalid handshake');
          let method: string;
          if (!record && 'request' in input) {
            if (!hello.capabilities.methods.includes('turn/start')) throw new Error('execution unavailable');
            const { threadId } = await pipe.rpc(thread ? 'thread/resume' : 'thread/start', { actionScope, threadId: thread });
            if (!threadId || (thread && thread !== threadId)) throw new Error('thread changed');
            const key = { actionScope, threadId, actionId: randomUUID() };
            record = { profile, revision: hello.callerRevision, key, admitted: false, stopPending: false, request: input.request };
            method = 'turn/start';
          } else {
            if (record?.profile !== profile || record.revision !== hello.callerRevision || record.key.actionScope !== actionScope) throw new Error('authority changed');
            await this.saved;
            method = record.stopPending ? 'turn/interrupt' : 'turn/observe';
          }
          const key = record.key;
          const id = randomUUID();
          const params = method === 'turn/start' ? { ...record.request, ...key } : { ...key, outputSchema: record.request.outputSchema };
          const data = encode(method, params, id);
          if (method === 'turn/start') await this.save(record);
          this.active = { pipe, record };
          const receipt = await pipe.send(method, id, data);
          if (receipt.requestId !== id || receipt.actionId !== key.actionId || receipt.threadId !== key.threadId)
            throw new Error('attachment changed');
          for (;;) {
            const frame = await pipe.next(key);
            const p = frame.params;
            if (p.requestId !== id || p.threadId !== key.threadId || p.actionId !== key.actionId)
              throw new Error('attachment changed');
            if (frame.method === 'turn/completed') validateReceipt(record, p);
            if (frame.method === 'approval/closed') pipe.closePrompt(p.approvalId);
            if (frame.method === 'turn/admitted' && !record.admitted) {
              await this.save(record, { admitted: true });
            }
            if (p.runId && record.runId !== p.runId) {
              if (record.runId) throw new Error('run changed');
              await this.save(record, { runId: p.runId });
            }
            await event?.(structuredClone(frame));
            if (frame.method === 'approval/requested') pipe.prompt(p.approval, approve);
            if (frame.method === 'turn/completed') return p;
            if (frame.method === 'turn/deferred') {
              reason = typeof p.reason === 'string' && p.reason ? p.reason : 'observation_unavailable';
              break;
            }
          }
        } catch (error) {
          if (!record) throw error;
          if (error instanceof PipeLoss) {
            reason = error.reason;
          } else if (error instanceof Rejected) {
            const data = error.error.data;
            const code = data?.code;
            if (code !== 'credentials_busy' && code !== 'credentials_unavailable') throw error;
            if (error.method === 'approval/respond') return { pending: record, reason: code };
            if (!['initialize', 'turn/observe', 'turn/interrupt'].includes(error.method)) throw error;
            if (code !== 'credentials_busy' || data?.retryable !== true) return { pending: record, reason: code };
            reason = code;
          } else {
            throw error;
          }
        } finally {
          this.active = undefined;
          await Promise.all([pipe.close(), this.saved]);
        }
        if (attempt >= retries) return { pending: record!, reason };
        await delay(100 * 2 ** attempt);
      }
    } finally {
      this.busy = false;
    }
  }
}
