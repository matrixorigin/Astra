import type { StreamEvent, StreamEventType, ConnectionState, ApprovalKind } from "./types";
import { modelSelectionToWire } from "./wire";
import { ASTRA_AGENT_INTERACTION_API_MAJOR } from "./paths";

// ─── Event Emitter Types ────────────────────────────────────────────

export type AstraWSEventMap = {
  /** Fired for every stream event from the server. */
  event: StreamEvent;
  /** Fired when connection state changes. */
  stateChange: ConnectionState;
} & {
  /** Fired for a specific stream event type (e.g. 'text_delta'). */
  [K in StreamEventType]: StreamEvent;
};

type Listener<T> = (data: T) => void;

type PendingAttachment = {
  runId: string;
  lastIndex: number;
  fromReconnect: boolean;
  resolve: () => void;
  reject: (error: Error) => void;
};

// ─── Options ────────────────────────────────────────────────────────

export type AstraWebSocketOptions = {
  /** WebSocket URL (e.g. `ws://localhost:17001/chat/ws`). */
  url: string;
  /** JWT access token for authentication. */
  token: string;
  /** WebSocket sub-protocols. */
  protocols?: string[];

  // ── Legacy callback (backward compat) ──
  onEvent?: (event: StreamEvent) => void;
  onStateChange?: (state: ConnectionState) => void;

  // ── Reconnection ──
  reconnect?: boolean;
  maxReconnectAttempts?: number;
  reconnectDelayMs?: number;
};

export type ToolApproval = {
  callId: string;
  approved: boolean;
  reason?: string;
  approvalKind?: ApprovalKind;
};

export type UserPromptAnswer = {
  question: string;
  answers: string[];
  multi_select: boolean;
  annotation?: { notes?: string; preview?: string };
};

// ─── AstraWebSocket ─────────────────────────────────────────────────

/**
 * WebSocket client for interactive Astra sessions.
 *
 * Supports bidirectional communication: receiving streaming events and
 * sending tool approvals, messages, and control signals.
 *
 * @example Event emitter pattern
 * ```ts
 * const ws = new AstraWebSocket({ url: 'ws://localhost:17001/chat/ws', token });
 * ws.on('tool_approval_request', (event) => {
 *   ws.approveToolCall({ callId: event.request_id, approved: true });
 * });
 * ws.on('text_delta', (event) => console.log(event.content));
 * await ws.connect();
 * ws.sendMessage('Hello!', { modelSelection: { offeringId: 'offer-gpt-4' } });
 * ```
 */
export class AstraWebSocket {
  private ws: WebSocket | null = null;
  private pendingConnection: { promise: Promise<void>; reject: (error: Error) => void } | null = null;
  private opts: Required<
    Pick<
      AstraWebSocketOptions,
      "reconnect" | "maxReconnectAttempts" | "reconnectDelayMs"
    >
  > &
    AstraWebSocketOptions;
  private reconnectAttempts = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private closed = false;
  // Replay the last event inclusively: one durable event can project to
  // multiple frames, and the socket can close between those frames.
  private replayEventIndex = 0;
  private seenReplayFrames = new Set<string>();
  private deferredTerminalReplayIndex: number | null = null;
  private seenDeferredFrames = new Set<string>();
  private lastTerminalFrame: string | null = null;
  private pendingAttachment: PendingAttachment | null = null;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  private listeners = new Map<string, Set<Listener<any>>>();

  // ── Public state ──
  sessionId: string | null = null;
  runId: string | null = null;
  connectionState: ConnectionState = "disconnected";

  constructor(options: AstraWebSocketOptions) {
    this.opts = {
      reconnect: true,
      maxReconnectAttempts: 5,
      reconnectDelayMs: 2000,
      ...options,
    };
  }

  // ─── Event emitter ────────────────────────────────────────────────

  /**
   * Subscribe to events.
   *
   * - `'event'` — all stream events
   * - `'stateChange'` — connection state changes
   * - Any `StreamEventType` (e.g. `'text_delta'`, `'tool_approval_request'`)
   */
  on<K extends keyof AstraWSEventMap>(
    type: K,
    listener: Listener<AstraWSEventMap[K]>,
  ): this {
    if (!this.listeners.has(type)) {
      this.listeners.set(type, new Set());
    }
    this.listeners.get(type)!.add(listener);
    return this;
  }

  /** Unsubscribe from events. */
  off<K extends keyof AstraWSEventMap>(
    type: K,
    listener: Listener<AstraWSEventMap[K]>,
  ): this {
    this.listeners.get(type)?.delete(listener);
    return this;
  }

  private emit<K extends keyof AstraWSEventMap>(
    type: K,
    data: AstraWSEventMap[K],
    isCurrent?: () => boolean,
  ): void {
    const listeners = this.listeners.get(type);
    if (!listeners?.size) return;
    // Keep live additions and removals, but don't revisit a re-added listener in this dispatch.
    const delivered = new Set<Listener<AstraWSEventMap[K]>>();
    listeners.forEach((fn) => {
      if (isCurrent && !isCurrent()) return;
      if (delivered.has(fn)) return;
      delivered.add(fn);
      try {
        fn(data);
      } catch {
        // Don't let listener errors break the stream
      }
    });
  }

  // ─── Connection ───────────────────────────────────────────────────

  /**
   * Connect to the WebSocket server. Resolves after authentication and after
   * any active run's reattach request is accepted at its durable cursor.
   * Concurrent callers share one attempt; close() rejects an unfinished attempt.
   */
  connect(): Promise<void> {
    if (!this.opts.token) {
      return Promise.reject(new Error("WebSocket authentication token is required"));
    }
    if (this.pendingConnection) return this.pendingConnection.promise;
    if (this.isConnected) return Promise.resolve();
    let resolve!: () => void;
    let reject!: (error: Error) => void;
    const promise = new Promise<void>((resolvePromise, rejectPromise) => {
      resolve = () => {
        if (this.pendingConnection?.promise === promise) this.pendingConnection = null;
        resolvePromise();
      };
      reject = (error) => {
        if (this.pendingConnection?.promise === promise) this.pendingConnection = null;
        rejectPromise(error);
      };
    });
    this.clearReconnectTimer();
    const previous = this.ws;
    this.ws = null;
    // The displaced socket's close event will be ignored. Preserve its pending
    // run and cursor just as onclose would before opening a new transport.
    if (this.pendingAttachment) {
      this.rejectAttachment(new Error("WebSocket closed before run attachment"));
    }
    previous?.close();
    this.pendingConnection = { promise, reject };
    this.closed = false;
    try {
      this.setConnectionState("connecting");
      // A state listener may synchronously cancel this attempt.
      if (!this.closed && this.pendingConnection?.promise === promise) {
        this.connectSocket(resolve, reject);
      }
    } catch (error) {
      reject(error instanceof Error ? error : new Error(String(error)));
      this.setConnectionState("error");
    }
    return promise;
  }

  private connectSocket(resolve: () => void, reject: (error: Error) => void): void {
    const socket = new WebSocket(this.opts.url, this.opts.protocols);
    this.ws = socket;
    let authenticated = false;

    const fail = (error: Error) => {
      if (this.ws !== socket) return;
      this.rejectAttachment(error);
      reject(error);
      this.setConnectionState("error");
      // Always dispose the captured transport, even if a callback replaced it.
      socket.close();
    };

    socket.onopen = () => {
      if (this.ws !== socket) return;
      try {
        socket.send(JSON.stringify({
          type: "auth",
          token: this.opts.token.startsWith("Bearer ")
            ? this.opts.token
            : `Bearer ${this.opts.token}`,
          interaction_api_major: ASTRA_AGENT_INTERACTION_API_MAJOR,
        }));
      } catch (error) {
        fail(error instanceof Error ? error : new Error(String(error)));
      }
    };

    socket.onmessage = (msg) => {
      if (this.ws !== socket) return;
      let data: {
        type: string;
        interaction_api_major?: string;
        message?: string;
        retryable?: boolean;
        run_id?: string;
      };
      try {
        data = JSON.parse(msg.data as string);
        if (!data || typeof data !== "object" || typeof data.type !== "string") return;
      } catch {
        return; // A malformed frame must not interrupt the stream.
      }
      if (!authenticated) {
        if (data.type === "auth_error" || (data.type === "auth_ok"
            && data.interaction_api_major !== ASTRA_AGENT_INTERACTION_API_MAJOR)) {
          this.closed = true;
          reject(new Error(data.type === "auth_error"
            ? data.message ?? "WebSocket authentication failed"
            : "WebSocket interaction contract mismatch"));
          socket.close();
          return;
        }
        if (data.type !== "auth_ok") return;
        authenticated = true;
        if (this.runId) {
          this.pendingAttachment = {
            runId: this.runId,
            lastIndex: this.deferredTerminalReplayIndex ?? this.replayEventIndex,
            fromReconnect: true,
            resolve,
            reject,
          };
          try {
            socket.send(JSON.stringify({
              type: "attach_run",
              run_id: this.runId,
              last_index: this.deferredTerminalReplayIndex ?? this.replayEventIndex,
            }));
          } catch (error) {
            fail(error instanceof Error ? error : new Error(String(error)));
          }
          return;
        }
        this.reconnectAttempts = 0;
        this.setConnectionState("connected", resolve);
        return;
      }
      const pending = this.pendingAttachment;
      if (pending && data.type === "session_info" && data.run_id === pending.runId) {
        this.pendingAttachment = null;
        const accepted = this.applyEvent(data as StreamEvent);
        if (!pending.fromReconnect) {
          this.replayEventIndex = pending.lastIndex;
          this.seenReplayFrames.clear();
          this.lastTerminalFrame = null;
          pending.resolve();
        } else {
          this.reconnectAttempts = 0;
          this.setConnectionState("connected", pending.resolve);
        }
        if (accepted) this.notifyEvent(data as StreamEvent);
        return;
      }
      if (pending && data.type === "error") {
        this.pendingAttachment = null;
        const retryable = data.retryable === true;
        if (retryable) {
          this.runId = pending.runId;
          this.replayEventIndex = pending.lastIndex;
        } else if (this.runId === pending.runId) {
          this.runId = null;
          this.replayEventIndex = 0;
          this.seenReplayFrames.clear();
          this.deferredTerminalReplayIndex = null;
          this.seenDeferredFrames.clear();
        }
        const accepted = this.applyEvent(data as StreamEvent);
        pending.reject(new Error(data.message ?? "Run attachment failed"));
        if (retryable) {
          // An authenticated socket with a failed retryable attachment is not reusable.
          this.setConnectionState("error");
        } else if (pending.fromReconnect) {
          this.reconnectAttempts = 0;
          this.setConnectionState("connected");
        }
        if (accepted) this.notifyEvent(data as StreamEvent);
        if (retryable) socket.close();
        return;
      }
      this.processEvent(data as StreamEvent);
    };

    socket.onclose = () => {
      if (this.ws !== socket) return;
      this.ws = null;
      this.rejectAttachment(new Error("WebSocket closed before run attachment"));
      reject(new Error("WebSocket closed before authentication"));
      this.setConnectionState("disconnected");
      if (!this.ws && !this.pendingConnection && this.connectionState === "disconnected") {
        this.maybeReconnect();
      }
    };

    socket.onerror = () => fail(new Error("WebSocket connection failed"));
  }

  /** Disconnect locally, reject unfinished attempts, and stop reconnection. */
  close(): void {
    this.closed = true;
    this.clearReconnectTimer();
    const socket = this.ws;
    this.ws = null;
    const attachment = this.pendingAttachment;
    this.pendingAttachment = null;
    this.pendingConnection?.reject(new Error("WebSocket closed before connection completed"));
    attachment?.reject(new Error("WebSocket closed before run attachment"));
    socket?.close();
    this.setConnectionState("disconnected");
  }

  private rejectAttachment(error: Error): void {
    const pending = this.pendingAttachment;
    if (!pending) return;
    this.pendingAttachment = null;
    this.runId = pending.runId;
    this.replayEventIndex = pending.lastIndex;
    pending.reject(error);
  }

  // ─── Outgoing messages ────────────────────────────────────────────

  /** Send a chat message to the agent. */
  sendMessage(
    content: string,
    options: {
      sessionId?: string;
      modelSelection: { offeringId: string };
    },
  ): void {
    this.send({
      type: "message",
      content,
      ...(options.sessionId && { session_id: options.sessionId }),
      model_selection: modelSelectionToWire(options?.modelSelection),
    });
  }

  /** Respond to a tool approval request. */
  approveToolCall(approval: ToolApproval): void {
    this.send({
      type: "tool_approval",
      request_id: approval.callId,
      approved: approval.approved,
      ...(approval.approvalKind && { approval_kind: approval.approvalKind }),
      ...(approval.reason && { reason: approval.reason }),
    });
  }

  /** Cancel the currently running agent run. */
  cancelRun(runId?: string): void {
    this.sendRunControl("cancel_run", runId);
  }

  /** Pause the currently running agent run. */
  pauseRun(runId?: string): void {
    this.sendRunControl("pause_run", runId);
  }

  /** Resume a paused agent run. */
  resumeRun(runId?: string): void {
    this.sendRunControl("resume_run", runId);
  }

  private sendRunControl(type: "cancel_run" | "pause_run" | "resume_run", runId?: string): void {
    if (!this.isConnected) return;
    const target = runId === undefined ? this.runId : runId;
    if (!target?.trim()) throw new Error("runId is required");
    this.send({ type, run_id: target });
  }

  /** Attach to an owned run; resolves when the server accepts lastIndex. */
  attachRun(runId: string, lastIndex = 0): Promise<void> {
    if (!runId) throw new Error("runId is required");
    if (!Number.isSafeInteger(lastIndex) || lastIndex < 0 || lastIndex > 0xffffffff) {
      throw new Error("lastIndex must be a nonnegative 32-bit integer");
    }
    if (!this.isConnected) throw new Error("WebSocket is not authenticated");
    if (this.runId || this.pendingAttachment) {
      throw new Error("a run is already attached");
    }
    return new Promise<void>((resolve, reject) => {
      this.pendingAttachment = { runId, lastIndex, fromReconnect: false, resolve, reject };
      try {
        this.send({ type: "attach_run", run_id: runId, last_index: lastIndex });
      } catch (error) {
        this.pendingAttachment = null;
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }

  /** Resolve an ask_user prompt on the attached run. */
  respondToUserPrompt(requestId: string, answers: UserPromptAnswer[]): void {
    this.send({ type: "user_prompt", request_id: requestId, answers: { answers } });
  }

  /** Cancel an ask_user prompt on the attached run. */
  cancelUserPrompt(requestId: string): void {
    this.send({ type: "user_prompt", request_id: requestId, cancelled: true });
  }

  // ─── Getters ──────────────────────────────────────────────────────

  get readyState(): number {
    return this.ws?.readyState ?? WebSocket.CLOSED;
  }

  get isConnected(): boolean {
    return this.connectionState === "connected" && this.ws?.readyState === WebSocket.OPEN;
  }

  // ─── Internals ────────────────────────────────────────────────────

  private send(payload: unknown): void {
    if (this.isConnected) {
      this.ws?.send(JSON.stringify(payload));
    }
  }

  private setConnectionState(state: ConnectionState, settle?: () => void): void {
    this.connectionState = state;
    settle?.();
    const socket = this.ws;
    const pending = this.pendingConnection;
    const isCurrent = () => this.ws === socket && this.pendingConnection === pending
      && this.connectionState === state;
    try {
      this.opts.onStateChange?.(state);
    } catch {
      // Consumer errors cannot interrupt settlement or other current listeners.
    }
    this.emit("stateChange", state, isCurrent);
  }

  private processEvent(event: StreamEvent): void {
    if (this.applyEvent(event)) this.notifyEvent(event);
  }

  private applyEvent(event: StreamEvent): boolean {
    // A control acknowledgement for another run is observable but does not
    // belong to the attached run's replay history.
    if (event.type === "run_cancelled" && event.run_id !== this.runId) return true;
    // Track session/run state from events
    if (event.type === "session_info" && "session_id" in event) {
      this.sessionId = (event as { session_id: string }).session_id;
      const runId = (event as { run_id?: string }).run_id;
      if (runId) {
        if (runId !== this.runId) {
          this.replayEventIndex = 0;
          this.seenReplayFrames.clear();
          this.deferredTerminalReplayIndex = null;
          this.seenDeferredFrames.clear();
        }
        this.runId = runId;
      }
    }
    if (event.type === "run_started" && "run_id" in event) {
      const runId = (event as { run_id: string }).run_id;
      if (runId !== this.runId) {
        this.replayEventIndex = 0;
        this.seenReplayFrames.clear();
        this.deferredTerminalReplayIndex = null;
        this.seenDeferredFrames.clear();
      }
      this.runId = runId;
    }
    const terminalFrame = event.type === "run_finished" ? JSON.stringify(event) : null;
    if (terminalFrame && terminalFrame === this.lastTerminalFrame) return false;
    const isBoundTerminal = event.type === "run_finished" && event.run_id === this.runId;
    if (event.type === "artifact_publication" && event.run_id === this.runId
        && typeof event.index === "number" && Number.isSafeInteger(event.index)
        && this.deferredTerminalReplayIndex === null) {
      this.deferredTerminalReplayIndex = this.replayEventIndex;
      this.seenDeferredFrames = new Set(this.seenReplayFrames);
    }
    if (typeof event.index === "number" && Number.isSafeInteger(event.index)) {
      // Explain publication is deliberately sent before the older durable
      // terminal. Accept that terminal for the bound run without rewinding
      // the inclusive replay cursor or admitting other stale frames.
      if (event.index < this.replayEventIndex && !isBoundTerminal) return false;
      if (event.index > this.replayEventIndex) {
        this.replayEventIndex = event.index;
        this.seenReplayFrames.clear();
      }
      const frame = JSON.stringify(event);
      if (this.seenReplayFrames.has(frame) || this.seenDeferredFrames.has(frame)) return false;
      this.seenReplayFrames.add(frame);
      if (this.deferredTerminalReplayIndex !== null) this.seenDeferredFrames.add(frame);
    }
    if (event.type === "run_finished" || event.type === "run_cancelled") {
      if (event.type === "run_cancelled" || isBoundTerminal) {
        this.runId = null;
        this.replayEventIndex = 0;
        this.seenReplayFrames.clear();
        this.deferredTerminalReplayIndex = null;
        this.seenDeferredFrames.clear();
      }
      if (isBoundTerminal) this.lastTerminalFrame = terminalFrame;
    }

    return true;
  }

  private notifyEvent(event: StreamEvent): void {
    // Acceptance is already recorded: closing in a callback cannot revoke this frame.
    try {
      this.opts.onEvent?.(event);
    } catch {
      // Match emitter exception isolation for option callbacks.
    }
    this.emit("event", event);
    this.emit(event.type as keyof AstraWSEventMap, event);
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) clearTimeout(this.reconnectTimer);
    this.reconnectTimer = null;
  }

  private maybeReconnect(): void {
    if (!this.opts.reconnect || this.closed || this.reconnectTimer !== null) return;
    if (this.reconnectAttempts >= this.opts.maxReconnectAttempts) return;

    this.reconnectAttempts++;
    const delay =
      this.opts.reconnectDelayMs * Math.pow(1.5, this.reconnectAttempts - 1);

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (!this.closed && this.connectionState === "disconnected") {
        this.connect().catch(() => {
          // Reconnect failures handled by onclose → maybeReconnect cycle
        });
      }
    }, delay);
  }
}
