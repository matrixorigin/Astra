import type { StreamEvent, SSEClientOptions } from './types';
import { headersInitToRecord, stringField } from './http';

/** Astra's Chat and Work streams send a heartbeat during idle execution. */
export const ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS = 300_000;

/** Bound an observation by useful progress without scheduling a timer per event. */
export function startSseIdleTimeout(timeoutMs: number, onIdle: () => void) {
  let lastProgress = performance.now();
  const check = () => {
    const remaining = timeoutMs - (performance.now() - lastProgress);
    if (remaining > 0) timer = setTimeout(check, remaining);
    else onIdle();
  };
  let timer = setTimeout(check, timeoutMs);
  return {
    progress: () => { lastProgress = performance.now(); },
    dispose: () => clearTimeout(timer),
  };
}

function allowsObservationRetry(status: number): boolean {
  return status < 400 || status >= 500 || status === 408 || status === 429;
}

/** Read Axum-style `{ detail }` or common `{ message, error }` from a failed fetch body. */
export async function readHttpErrorMessage(response: Response): Promise<string> {
  try {
    return decodeHttpErrorMessage(response, await response.text());
  } catch {
    return decodeHttpErrorMessage(response, '');
  }
}

/** A custom transport may ignore cancellation before it returns a response. */
export function waitForStreamHeaders(request: Promise<Response>, signal: AbortSignal): Promise<Response> {
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    if (signal.aborted) abort();
    else signal.addEventListener('abort', abort, { once: true });
    request.then(response => {
      signal.removeEventListener('abort', abort);
      if (signal.aborted) {
        // Never wait for a late body's cancellation (it may be one side of a tee).
        void response.body?.cancel().catch(() => {});
        return;
      }
      resolve(response);
    }, error => {
      signal.removeEventListener('abort', abort);
      reject(error);
    });
  });
}

/** A custom transport's body may ignore the fetch signal, even on a failed request. */
export async function readStreamHttpError<T>(
  response: Response,
  signal: AbortSignal | undefined,
  decode: (response: Response) => Promise<T>,
): Promise<T> {
  if (!signal || !response.body) return decode(response);

  const reader = response.body.getReader();
  const cancel = cancelReaderOnAbort(reader, signal);
  try {
    const body = new ReadableStream<Uint8Array>({
      async pull(controller) {
        const { done, value } = await reader.read();
        signal.throwIfAborted();
        if (done) controller.close();
        else controller.enqueue(value);
      },
      cancel,
    });
    // ResponseInit copies the status and headers but omits fetch metadata.
    const errorResponse = Object.defineProperties(new Response(body, response), {
      url: { value: response.url },
      redirected: { value: response.redirected },
      type: { value: response.type },
    });
    return await decode(errorResponse);
  } finally {
    signal.removeEventListener('abort', cancel);
    cancel();
    reader.releaseLock();
  }
}

/** A custom transport's body can outlive fetch. A tee must not wait for its other consumer. */
function cancelReaderOnAbort(reader: ReadableStreamDefaultReader<Uint8Array>, signal: AbortSignal) {
  const cancel = () => { void reader.cancel().catch(() => {}); };
  if (signal.aborted) cancel();
  else signal.addEventListener('abort', cancel, { once: true });
  return cancel;
}

function decodeHttpErrorMessage(response: Response, text: string): string {
  const status = `${response.status} ${response.statusText}`.trim();
  if (!text?.trim()) return status;
  try {
    const body = JSON.parse(text) as Record<string, unknown> | null;
    if (!body) return text;
    const nested = typeof body.error === 'object' && body.error && 'message' in body.error
      ? body.error.message : undefined;
    const fields = [body.detail, body.message, body.error, nested];
    // Keep raw, unrecognized payloads, but don't display a blank diagnostic.
    for (const field of fields) {
      const message = stringField(field);
      if (message) return message;
    }
    if (fields.some(field => typeof field === 'string')) return stringField(body.code) ?? status;
  } catch {
    // A completed response can have a plain text or malformed JSON body.
  }
  return text;
}

/** Parse buffered SSE using the same framing as the HTTP stream. */
export function parseSseDataEvents(raw: string): StreamEvent[] {
  const replay = collectSseReplay();
  replay.parser.push(raw);
  return replay.finish().events;
}

function collectSseReplay(recordProgress?: () => void) {
  const events: StreamEvent[] = [];
  let complete = false;
  let nextEventIndex: number | undefined;
  const parser = new SseDataParser((data, id) => {
    if (complete) return;
    if (data === "[DONE]") {
      complete = true;
      if (id !== undefined && /^\d+$/.test(id) && Number.isSafeInteger(Number(id))) {
        nextEventIndex = Number(id);
      }
      return;
    }
    const event = parseSseEvent(data);
    if (event === undefined) throw new TypeError('Invalid SSE event JSON');
    if (!isSseEventEnvelope(event)) throw new TypeError('Invalid SSE event envelope');
    events.push(event);
    recordProgress?.();
  });
  return {
    parser,
    get complete() { return complete; },
    finish() {
      parser.finish();
      return { events, nextEventIndex };
    },
  };
}

export async function readSseReplay(
  body: ReadableStream<Uint8Array>,
  recordProgress: () => void,
  signal: AbortSignal,
) {
  const replay = collectSseReplay(recordProgress);
  const reader = body.getReader();
  const cancel = cancelReaderOnAbort(reader, signal);
  // The parser strips the BOM so buffered and streaming framing agree.
  const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
  try {
    while (!replay.complete) {
      const { done, value } = await reader.read();
      // Cancelling a pending read looks like EOF. Never promote a partial frame to [DONE].
      signal.throwIfAborted();
      if (done) break;
      replay.parser.push(decoder.decode(value, { stream: true }));
    }
    replay.parser.push(decoder.decode());
    const result = replay.finish();
    // The server may end an unsuccessful replay with an explicit error frame.
    if (!replay.complete && result.events.at(-1)?.type !== "error") {
      throw new Error("SSE stream ended before its completion marker [DONE]");
    }
    return result;
  } finally {
    // A tee may keep cancellation pending until its other consumer finishes.
    signal.removeEventListener('abort', cancel);
    cancel();
    reader.releaseLock();
  }
}

function parseSseEvent(data: string): StreamEvent | undefined {
  try {
    return JSON.parse(data) as StreamEvent;
  } catch {
    // Ignore malformed JSON.
    return undefined;
  }
}

function isSseEventEnvelope(event: unknown): event is StreamEvent {
  return event !== null && typeof event === 'object' && !Array.isArray(event)
    && 'type' in event && typeof event.type === 'string' && event.type.trim() !== '';
}

/** Shared incremental line/data framing for buffered and live SSE consumers. */
class SseDataParser {
  private line = '';
  private data: string[] = [];
  private id: string | undefined;
  private skipLf = false;
  private atStart = true;

  constructor(
    private onData: (data: string, id?: string) => void,
    private onRawLine?: (line: string) => void,
  ) {}

  push(text: string): void {
    if (text.length === 0) return;
    if (this.atStart) {
      this.atStart = false;
      if (text.startsWith('\uFEFF')) text = text.slice(1);
    }
    let start = 0;
    for (let i = 0; i < text.length; i++) {
      const char = text[i];
      if (this.skipLf) {
        this.skipLf = false;
        if (char === '\n') {
          start = i + 1;
          continue;
        }
      }
      if (char === '\r' || char === '\n') {
        this.processLine(this.line + text.slice(start, i));
        this.line = '';
        this.skipLf = char === '\r';
        start = i + 1;
      }
    }
    this.line += text.slice(start);
  }

  finish(): void {
    if (this.line.length > 0) this.processLine(this.line);
    this.line = '';
    // Preserve the SDK's existing tolerance for a final event without a blank line.
    this.dispatch();
  }

  private processLine(line: string): void {
    this.onRawLine?.(line);
    if (line === '') {
      this.dispatch();
      return;
    }
    const colon = line.indexOf(':');
    const field = colon === -1 ? line : line.slice(0, colon);
    if (field !== 'data' && field !== 'id') return;
    let value = colon === -1 ? '' : line.slice(colon + 1);
    if (value.startsWith(' ')) value = value.slice(1);
    if (field === 'id') this.id = value;
    else this.data.push(value);
  }

  private dispatch(): void {
    const id = this.id;
    this.id = undefined;
    if (this.data.length === 0) return;
    const data = this.data.join('\n');
    this.data = [];
    this.onData(data, id);
  }
}

/** A diagnostic or unstamped fallback cannot select the durable run outcome. */
export function isRunTerminalStatus(value: unknown): value is string {
  return typeof value === "string" && ["completed", "failed", "cancelled", "paused", "delegated"].includes(value);
}

export function isOwnedRunFinishedEvent<T>(value: T): value is T & {
  type: "run_finished"; run_id: string; owner_generation: number; status: string;
} {
  if (!value || typeof value !== "object") return false;
  const event = value as Record<string, unknown>;
  return event.type === "run_finished" && typeof event.run_id === "string" && !!event.run_id.trim()
    && typeof event.owner_generation === "number" && Number.isSafeInteger(event.owner_generation)
    && event.owner_generation >= 0 && isRunTerminalStatus(event.status);
}

/** These observations precede final publication; they do not finish the response. */
export function isRunFinalizationHint(event: { type?: unknown; execution_live?: unknown }): boolean {
  return event.type === "run_interrupted"
    || event.type === "run_waiting" && event.execution_live === false;
}

/** Durable owner receipts replay their journaled answer without a live turn_complete. */
export function requiresRunCompletionProjection(event: { status?: unknown; index?: unknown }): boolean {
  return (event.status === "completed" || event.status === "paused")
    && !(typeof event.index === "number" && Number.isSafeInteger(event.index) && event.index >= 0);
}

function isolateObserver<Args extends unknown[]>(observer: (...args: Args) => void) {
  return function (this: SSEClientOptions, ...args: Args) {
    try {
      observer.apply(this, args);
    } catch {
      // A consumer exception must not change stream delivery or retry decisions.
    }
  };
}

/**
 * Fetch-based SSE client with automatic retry and custom auth headers.
 *
 * Uses `fetch()` + `ReadableStream` instead of the browser `EventSource` API
 * so that custom headers (Authorization, etc.) can be sent on the initial request.
 */
export class SSEClient {
  private options: Required<Pick<SSEClientOptions, 'url' | 'onEvent' | 'maxRetries' | 'retryDelayMs'>> &
    SSEClientOptions;
  private controller: AbortController | null = null;
  private heartbeatController: AbortController | null = null;
  private retryCount = 0;
  private closed = false;
  private heartbeatTimer: ReturnType<typeof startSseIdleTimeout> | null = null;
  private sawStreamCompletion = false;

  constructor(options: SSEClientOptions) {
    const { onEvent, onStateChange, onRawLine, onDone, ...rest } = options;
    this.options = {
      maxRetries: 5,
      retryDelayMs: 2000,
      ...rest,
      onEvent: isolateObserver(onEvent),
      onStateChange: onStateChange && isolateObserver(onStateChange),
      onRawLine: onRawLine && isolateObserver(onRawLine),
      onDone: onDone && isolateObserver(onDone),
    };
  }

  async connect(): Promise<void> {
    this.closed = false;
    this.retryCount = 0;
    await this.connectAttempt();
  }

  private async connectAttempt(): Promise<void> {
    if (this.closed || this.options.signal?.aborted) return;
    // Abort listeners may reconnect synchronously. Install the replacement
    // first so only the latest reader can notify consumers or schedule retries.
    const previous = this.controller;
    const controller = new AbortController();
    this.controller = controller;
    this.clearHeartbeatTimer();
    previous?.abort();
    if (controller.signal.aborted) return;
    this.sawStreamCompletion = false;
    this.options.onStateChange?.('connecting');
    if (this.closed || controller.signal.aborted || this.options.signal?.aborted) return;

    const linked = this.options.signal
      ? combineSignals(this.options.signal, controller.signal)
      : { signal: controller.signal, dispose: () => {} };
    const linkedSignal = linked.signal;
    // Heartbeat aborts only the stalled fetch, not the cancellable retry wait.
    const heartbeatController = new AbortController();
    this.heartbeatController = heartbeatController;
    const fetchSignal = combineSignals(linkedSignal, heartbeatController.signal);
    let retry = false;
    let response: Response | undefined;

    try {
      let headers = headersInitToRecord({
        Accept: 'text/event-stream',
        'Cache-Control': 'no-cache',
      }, this.options.headers);
      if (this.options.token) {
        headers = headersInitToRecord(headers, { Authorization: `Bearer ${this.options.token}` });
      }
      if (this.options.method === 'POST' && !new Headers(headers).has('Content-Type')) {
        headers = headersInitToRecord(headers, { 'Content-Type': 'application/json' });
      }

      const timeout = this.options.heartbeatTimeoutMs;
      if (timeout && timeout > 0) {
        this.heartbeatTimer = startSseIdleTimeout(timeout, () => {
          if (!this.closed && !this.sawStreamCompletion) heartbeatController.abort();
        });
      }
      const request = (this.options.transport ?? fetch)(this.options.url, {
        method: this.options.method ?? 'GET',
        headers,
        body: this.options.body,
        signal: fetchSignal.signal,
      });

      response = await (this.options.transport
        ? waitForStreamHeaders(request, fetchSignal.signal)
        : request);
      // Cancellation can race the handoff from the header wait to the body reader.
      if (fetchSignal.signal.aborted) {
        void response.body?.cancel().catch(() => {});
        if (linkedSignal.aborted) return;
        throw heartbeatController.signal.reason;
      }
      if (this.closed) return;
      this.heartbeatTimer?.progress();
      if (!response.ok) {
        const error = await readStreamHttpError<StreamEvent | string>(
          response,
          this.options.transport ? fetchSignal.signal : undefined,
          this.options.decodeHttpError ?? (res => res.text()),
        );
        if (this.closed || linkedSignal.aborted) return;
        if (heartbeatController.signal.aborted) throw heartbeatController.signal.reason;
        if (typeof error !== 'string') {
          this.options.onStateChange?.('error');
          if (this.closed || linkedSignal.aborted) return;
          this.options.onEvent(error);
          return;
        }
        const detail = decodeHttpErrorMessage(response, error);
        if (!allowsObservationRetry(response.status)
          || (this.options.method === 'POST' && response.status === 429)) {
          this.options.onStateChange?.('error');
          if (this.closed || linkedSignal.aborted) return;
          this.options.onEvent({
            type: 'error', message: detail, http_status: response.status, retryable: false,
          });
          return;
        }
        throw new Error(detail);
      }
      if (!response.body) {
        throw new Error('SSE response has no body');
      }

      this.options.onStateChange?.('connected');
      await this.readStream(response.body, fetchSignal.signal);
      if (linkedSignal.aborted) return;
      if (heartbeatController.signal.aborted && !this.sawStreamCompletion) {
        throw new Error('Heartbeat timeout');
      }

      if (!this.closed) {
        this.options.onStateChange?.('disconnected');
      }
    } catch (err) {
      if (this.heartbeatController === heartbeatController) this.clearHeartbeatTimer();
      if (this.closed || linkedSignal.aborted || this.sawStreamCompletion) return;
      const message = err instanceof Error ? err.message : 'Unknown error';
      const timeoutPhase = !response ? 'waiting for response headers'
        : response.ok ? 'without heartbeat' : 'reading the HTTP error response';
      const retryable = this.options.method !== 'POST' && this.retryCount < this.options.maxRetries
        && (!response || response.ok || allowsObservationRetry(response.status));
      this.options.onStateChange?.('error');
      if (this.closed || linkedSignal.aborted) return;
      this.options.onEvent({
        type: 'error',
        ...(response && !response.ok ? { http_status: response.status } : {}),
        message: heartbeatController.signal.aborted
          ? `Connection timed out after ${this.options.heartbeatTimeoutMs}ms ${timeoutPhase}`
          : `Connection error: ${message}`,
        code: 'stream_observation_interrupted',
        error_kind: 'stream_transport',
        retryable,
      } as StreamEvent);
      if (retryable) retry = await this.maybeRetry(linkedSignal);
    } finally {
      if (this.heartbeatController === heartbeatController) this.clearHeartbeatTimer();
      fetchSignal.dispose();
      linked.dispose();
    }
    if (retry && !controller.signal.aborted) await this.connectAttempt();
  }

  close(): void {
    this.closed = true;
    this.clearHeartbeatTimer();
    // Abort listeners may synchronously reconnect, so release the old
    // controller before dispatching abort rather than clearing the new one.
    const controller = this.controller;
    this.controller = null;
    this.heartbeatController = null;
    controller?.abort();
    if (this.closed) this.options.onStateChange?.('disconnected');
  }

  private async readStream(body: ReadableStream<Uint8Array>, signal: AbortSignal): Promise<void> {
    const reader = body.getReader();
    const cancelRead = cancelReaderOnAbort(reader, signal);
    // Preserve the BOM here; SseDataParser owns removing exactly one leading BOM.
    const decoder = new TextDecoder('utf-8', { ignoreBOM: true });
    const parser = new SseDataParser(
      (data) => { if (!signal.aborted) this.processSSEData(data); },
      (line) => {
        // A close/reopen can reset client state while this parser is still draining.
        if (!signal.aborted && !this.closed && !this.sawStreamCompletion) {
          this.options.onRawLine?.(line);
        }
      },
    );
    try {
      while (!signal.aborted && !this.sawStreamCompletion) {
        const { done, value } = await reader.read();
        if (signal.aborted) return;
        if (done) {
          // Only a clean EOF can complete an unterminated final frame.
          parser.push(decoder.decode());
          parser.finish();
          break;
        }
        parser.push(decoder.decode(value, { stream: true }));
      }
      if (!signal.aborted && this.options.requireTerminalEvent && !this.sawStreamCompletion) {
        throw new Error('SSE stream ended before its completion marker [DONE]');
      }
    } finally {
      signal.removeEventListener('abort', cancelRead);
      // Release a still-open body on either [DONE] or a malformed frame.
      cancelRead();
      reader.releaseLock();
    }
  }

  private processSSEData(data: string): void {
    // Cancellation can occur in a callback while the parser still holds more
    // events from the same network chunk, including its final buffered event.
    if (this.closed || this.sawStreamCompletion || this.options.signal?.aborted) return;
    // Framing owns observation completion; run/child outcome belongs to the consumer.
    if (data === "[DONE]") {
      this.sawStreamCompletion = true;
      this.options.onDone?.();
      return;
    }
    const event = parseSseEvent(data);
    if (event === undefined) {
      if (this.options.requireTerminalEvent) throw new TypeError("Invalid SSE event JSON");
      return;
    }
    // A parseable payload still reaches the consumer's protocol validator.
    if (isSseEventEnvelope(event)) this.heartbeatTimer?.progress();
    this.options.onEvent(event);
  }

  private clearHeartbeatTimer(): void {
    this.heartbeatTimer?.dispose();
    this.heartbeatTimer = null;
  }

  private async maybeRetry(signal: AbortSignal): Promise<boolean> {
    if (this.closed || signal.aborted) return false;

    const delay = this.options.retryDelayMs * Math.pow(1.5, this.retryCount);
    this.retryCount++;
    await new Promise<void>((resolve) => {
      const finish = () => {
        clearTimeout(timer);
        signal.removeEventListener('abort', finish);
        resolve();
      };
      const timer = setTimeout(finish, delay);
      signal.addEventListener('abort', finish, { once: true });
      if (signal.aborted) finish();
    });

    return !this.closed && !signal.aborted;
  }
}

function combineSignals(a: AbortSignal, b: AbortSignal): {
  signal: AbortSignal;
  dispose: () => void;
} {
  const controller = new AbortController();
  const onAbort = () => controller.abort();
  a.addEventListener('abort', onAbort, { once: true });
  b.addEventListener('abort', onAbort, { once: true });
  if (a.aborted || b.aborted) controller.abort();
  return {
    signal: controller.signal,
    dispose: () => {
      a.removeEventListener('abort', onAbort);
      b.removeEventListener('abort', onAbort);
    },
  };
}
