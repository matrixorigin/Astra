import { ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS, isOwnedRunFinishedEvent, isRunFinalizationHint, requiresRunCompletionProjection, startSseIdleTimeout } from "@astra/sdk";
import type { StopRunRequest } from "@/lib/api/types";
import { parseChatSseFrame, isReplayObservationEvent } from "@/lib/api/chat-sse-frame";
import { pendingRunApproval, type PendingRunApproval } from "@/lib/api/run-approval";
import { readWebResponseError, requestJson, toQuery } from "@/lib/api/request";
import { WebApiError, readHttpErrorStatus, streamObservationInterrupted } from "@/lib/api/errors";
import type { StreamEventState } from "@/lib/api/stream-event-handler";
import { normalizeRunWaitingFor, isExplainAnalyzeEventV1, isArtifactPublicationV1, cancelledContextObservation, contextSaveWarning } from "@astra/sdk";
import type { ExplainAnalyzeEventV1, ArtifactPublicationV1 } from "@astra/sdk";
import { mergeTextDelta, splitThinkingTags } from "@/lib/api/stream-text";
import {
  artifactsFromToolCallEnd,
  mergeChatArtifacts,
} from "@/lib/api/stream-artifacts";
import { projectRunWaitingState } from "@/lib/run-status-messages";
import {
  blockedWaitingFor,
  eventMessage,
  isRunBlockedEvent,
  isChatStreamInitialization,
  isRunLifecycleEvent,
  isForeignRunLifecycleEvent,
  isResumableRunLifecycle,
  rootRunFinishedStatus,
  type ChatStreamInitialization,
} from "@/lib/api/stream-event-helpers";
import type {
  ChatDetail,
  ChatMessage,
  ChatListResponse,
  CreateChatRequest,
  CreateChatResponse,
  RunTarget,
  QueueRunInputRequest,
  QueueRunInputResponse,
  SendMessageRequest,
  SendMessageResponse,
  SettledChatRun,
  ActiveRunMutationResponse,
  WorkSurfaceRunResponse,
  ChatInsightsResponse,
  EdgeStatusResponse,
  RuntimeCapabilitiesResponse,
  WorkspaceSelection,
} from "@/lib/api/types";
import {
  parseWorkSurfaceEvent,
  type WorkSurfaceEvent,
  type WorkSurfaceResponse,
} from "@/lib/work-surface";

export function listChats(params: {
  projectId?: string | null;
  q?: string;
  cursor?: string | null;
  limit?: number;
  archived?: boolean;
}) {
  return requestJson<ChatListResponse>(`/api/chats${toQuery(params)}`);
}

export function createChat(payload: CreateChatRequest) {
  return requestJson<CreateChatResponse>("/api/chats", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

function chatRequestSignal(signal?: AbortSignal) {
  const deadline = AbortSignal.timeout(20_000);
  return signal ? AbortSignal.any([signal, deadline]) : deadline;
}

export function getChat(chatId: string, signal?: AbortSignal) {
  return requestJson<ChatDetail>(`/api/chats/${encodeURIComponent(chatId)}`, {
    signal: chatRequestSignal(signal),
  });
}

export function getChatWorkSurface(chatId: string) {
  return requestJson<WorkSurfaceResponse>(
    `/api/chats/${encodeURIComponent(chatId)}/work-surface`,
  );
}

export function getChatWorkSurfaceRun(chatId: string, runId: string, signal: AbortSignal) {
  return requestJson<WorkSurfaceRunResponse>(
    `/api/chats/${encodeURIComponent(
      chatId,
    )}/work-surface/runs/${encodeURIComponent(runId)}`,
    { signal: chatRequestSignal(signal) },
  );
}

export function getChatInsights(chatId: string) {
  return requestJson<ChatInsightsResponse>(
    `/api/chats/${encodeURIComponent(chatId)}/insights`,
  );
}

export function getEdgeStatus() {
  return requestJson<EdgeStatusResponse>("/api/edges/status");
}

export function getRuntimeCapabilities() {
  return requestJson<RuntimeCapabilitiesResponse>("/api/runtime/capabilities");
}

export function archiveChat(chatId: string, archived: boolean) {
  return requestJson<ChatDetail>(`/api/chats/${encodeURIComponent(chatId)}`, {
    method: "PATCH",
    body: JSON.stringify({ archived }),
  });
}

export function updateChatModel(chatId: string, model: string) {
  return requestJson<ChatDetail>(`/api/chats/${encodeURIComponent(chatId)}`, {
    method: "PATCH",
    body: JSON.stringify({ model }),
    signal: chatRequestSignal(),
  });
}

export function updateChatWorkspaceSelection(
  chatId: string,
  workspaceSelection: WorkspaceSelection | null,
) {
  return requestJson<ChatDetail>(`/api/chats/${encodeURIComponent(chatId)}`, {
    method: "PATCH",
    body: JSON.stringify({ workspaceSelection }),
    signal: chatRequestSignal(),
  });
}

export function deleteChat(chatId: string) {
  return requestJson<{ deleted: true }>(
    `/api/chats/${encodeURIComponent(chatId)}`,
    {
      method: "DELETE",
    },
  );
}

export function clearArchivedChats() {
  return requestJson<{ deleted: number }>("/api/chats?archived=true", {
    method: "DELETE",
  });
}

export function sendChatMessage(chatId: string, payload: SendMessageRequest) {
  return requestJson<SendMessageResponse>(
    `/api/chats/${encodeURIComponent(chatId)}/messages`,
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
  );
}

export function queueChatRunInput(chatId: string, payload: QueueRunInputRequest) {
  return requestJson<QueueRunInputResponse>(
    `/api/chats/${encodeURIComponent(chatId)}/input`,
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
  );
}

export function stopChatRun(chatId: string, binding: StopRunRequest) {
  return requestJson<ActiveRunMutationResponse>(
    `/api/chats/${encodeURIComponent(chatId)}/stop`,
    {
      method: "POST",
      body: JSON.stringify({ sessionId: binding.sessionId, runId: binding.runId, assistantMessageId: binding.assistantMessageId }),
    },
  );
}

export function resumeChatRun(chatId: string, target: RunTarget) {
  return requestJson<ActiveRunMutationResponse>(
    `/api/chats/${encodeURIComponent(chatId)}/resume`,
    {
      method: "POST",
      body: JSON.stringify(target),
    },
  );
}

export type { PendingRunApproval } from "@/lib/api/run-approval";

export function respondChatRunApproval(
  chatId: string,
  approval: PendingRunApproval,
  decision: "allow" | "deny",
) {
  return requestJson<{ status: string }>(
    `/api/chats/${encodeURIComponent(chatId)}/approval`,
    {
      method: "POST",
      body: JSON.stringify({
        ...approval,
        decision,
      }),
    },
  );
}

export type ChatStreamHandlers = {
  signal?: AbortSignal;
  onChatSettled?: (chat: ChatDetail) => boolean;
  onProjectionReset?: (initialization: ChatStreamInitialization) => boolean;
  onStreamCursor?: (nextEventIndex: number) => void;
  onLocalMessages?: (messages: {
    userMessage: ChatMessage;
    assistantMessage: ChatMessage;
  }) => void;
  onArtifacts?: (artifacts: NonNullable<ChatMessage["artifacts"]>) => void;
  onReasoning?: (reasoning: string) => void;
  onReasoningDone?: (reasoning: string) => void;
  onText?: (text: string) => void;
  onWarning?: (message: string) => void;
  onSessionBound?: (session: { chatId?: string; sessionId: string }) => void;
  onRunStarted?: (runId: string) => void;
  onRunUpdated?: (run: {
    runId: string;
    status: string;
    waitingFor?: string | null;
    nextEventIndex?: number | null;
  }) => void;
  onRunFinished?: (run: {
    runId?: string;
    status: string;
    error?: string | null;
    contextNotSaved?: boolean | null;
    cancellationOrigin?: string;
  }) => void;
  onApprovalRequired?: (approval: PendingRunApproval) => void;
  onInteractionResolved?: (runId: string, requestId: string | null) => void;
  onWorkSurfaceEvent?: (event: WorkSurfaceEvent) => void;
  onStreamGap?: (gap: { runId: string; nextEventIndex: number }) => void;
  onArtifactPublication?: (event: ArtifactPublicationV1) => void;
  onExplainAnalyzeEvent?: (event: ExplainAnalyzeEventV1) => void;
  onExplainAnalyzeInvalid?: () => void;
  onCancelled?: (text: string) => void;
  onPaused?: (text: string) => void;
  onDone?: (text: string) => void;
};

type ExpectedStreamBinding = {
  runId: string;
  assistantMessageId?: string | null;
  sessionId?: string;
};

type ChatStreamState = {
  sessionId?: string;
  expectedBinding?: ExpectedStreamBinding;
  initialized?: boolean;
  seenUpstreamEvent?: boolean;
  runId?: string;
  rawText: string;
  text: string;
  reasoning: string;
  reasoningFromThinkingTags?: boolean;
  runLifecycle: StreamEventState["runLifecycle"];
  terminalStatus?: string;
  terminalCancellationOrigin?: string;
  waitingFor?: string;
  error?: WebApiError;
  nextEventIndex?: number;
  artifacts?: NonNullable<ChatMessage["artifacts"]>;
};

function streamFrameError(event: Record<string, unknown>, message: string, previous?: WebApiError) {
  const code = typeof event.code === "string" ? event.code : undefined;
  const domainCode = typeof event.error_code === "string" ? event.error_code : undefined;
  const requestId = typeof event.request_id === "string" ? event.request_id : undefined;
  const httpStatus = readHttpErrorStatus(event.http_status);
  const status = readHttpErrorStatus(event.status);
  if (code !== "stream_observation_interrupted") {
    return new WebApiError(httpStatus ?? status ?? 500, message, domainCode ?? code, { requestId });
  }
  const cause = httpStatus !== undefined || domainCode
    ? new WebApiError(httpStatus ?? 502, message, domainCode, { requestId }) : previous;
  const detail = previous?.detail ? `${previous.detail}\n${message}` : message;
  return new WebApiError(status ?? 502, detail, code, { cause, requestId: requestId ?? cause?.requestId });
}

function normalizeEventIndex(value: unknown): number | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) {
    return null;
  }
  return Math.trunc(value);
}

function runUpdate(
  state: ChatStreamState,
  run: {
    runId: string;
    status: string;
    waitingFor?: string | null;
  },
) {
  return {
    ...run,
    nextEventIndex: state.nextEventIndex ?? null,
  };
}

export { splitThinkingTags };

const WORK_SURFACE_STREAM_EVENT_TYPES = new Set([
  "workspace_bound",
  "executor_bound",
  "executor_status_changed",
  "tool_call",
  "tool_call_start",
  "tool_routing_decision",
  "tool_transport_started",
  "tool_transport_completed",
  "tool_transport_failed",
  "tool_call_end",
  "agent_delegated",
  "agent_spawned",
  "agent_live_event",
  "agent_live_gap",
  "stream_gap",
  "agent_progress",
  "agent_completed",
  "agent_failed",
  "agent_waiting",
  "agent_cancelled",
  "agent_interrupted",
  "run_waiting",
  "run_blocked",
]);

function isWorkSurfaceStreamEvent(type: string) {
  return WORK_SURFACE_STREAM_EVENT_TYPES.has(type) || isRunBlockedEvent(type);
}

function forwardWorkSurfaceEvent(
  event: Record<string, unknown>,
  handlers: ChatStreamHandlers,
) {
  const parsed = parseWorkSurfaceEvent(event);
  if (parsed) handlers.onWorkSurfaceEvent?.(parsed);
}

function applyAssistantText(
  rawText: string,
  state: ChatStreamState,
  handlers: ChatStreamHandlers,
) {
  const split = splitThinkingTags(rawText);
  state.text = split.visibleText;
  if (split.hasThinking) {
    state.reasoning = split.reasoning;
    state.reasoningFromThinkingTags = true;
    if (split.reasoningOpen) {
      handlers.onReasoning?.(state.reasoning);
    } else {
      handlers.onReasoningDone?.(state.reasoning);
    }
  } else if (state.reasoningFromThinkingTags) {
    state.reasoning = "";
    state.reasoningFromThinkingTags = false;
    handlers.onReasoningDone?.("");
  }
  handlers.onText?.(state.text);
}

function applyStreamEvent(
  event: Record<string, unknown>,
  state: ChatStreamState,
  handlers: ChatStreamHandlers,
) {
  const type = typeof event.type === "string" ? event.type : "";
  if (type === "chat_stream_init") {
    const expected = state.expectedBinding;
    if (state.initialized || state.seenUpstreamEvent || !isChatStreamInitialization(event) ||
      expected && event.state.runId !== expected.runId ||
      expected?.sessionId && event.session_id !== expected.sessionId ||
      (event.projection_reset
        ? !expected?.sessionId || !handlers.onProjectionReset?.(event)
        : expected?.assistantMessageId && event.assistant_message_id !== expected.assistantMessageId)) {
      throw new WebApiError(500, "Invalid Web stream initialization.", "contract_violation");
    }
    const initial = event.state;
    state.initialized = true;
    state.sessionId = event.session_id;
    state.runId = initial.runId;
    state.nextEventIndex = initial.nextEventIndex ?? 0;
    state.rawText = initial.assistantRawText;
    state.text = initial.assistantText;
    state.reasoning = initial.reasoningText;
    state.reasoningFromThinkingTags = initial.reasoningFromThinkingTags;
    const failure = initial.lastStatus === "failed" ? initial.lastFailureMessage ?? "Astra run failed." : "";
    state.error = failure || initial.errorCode ? new WebApiError(500, failure, initial.errorCode) : undefined;
    state.terminalStatus = initial.terminalStatus;
    state.terminalCancellationOrigin = initial.terminalCancellationOrigin;
    state.waitingFor = initial.waitingFor;
    state.runLifecycle = initial.runLifecycle;
    handlers.onStreamCursor?.(state.nextEventIndex);
    // An empty origin frame announces the replay before it delivers output.
    if (state.nextEventIndex > 0 || state.text) handlers.onText?.(state.text);
    if (state.nextEventIndex > 0 || state.reasoning) handlers.onReasoning?.(state.reasoning);
    return;
  }
  state.seenUpstreamEvent = true;
  if (type === "session_info" && state.sessionId && event.session_id !== state.sessionId) {
    throw new WebApiError(500, "Runtime changed the stream's session identity.", "contract_violation");
  }
  const replayFromEventIndex = state.nextEventIndex ?? 0;
  const eventIndex = normalizeEventIndex(event.index);
  if (eventIndex !== null) {
    state.nextEventIndex = Math.max(state.nextEventIndex ?? 0, eventIndex + 1);
    handlers.onStreamCursor?.(state.nextEventIndex);
  }

  if (type === "session_info" && state.runId && typeof event.run_id === "string" &&
    event.run_id !== state.runId) {
    throw new WebApiError(500, "Runtime changed the stream's root run identity.", "contract_violation");
  }
  if (type === "approval_resolved") {
    if (typeof event.run_id === "string" && event.run_id.trim() &&
      typeof event.request_id === "string" && event.request_id.trim()) {
      handlers.onInteractionResolved?.(event.run_id, event.request_id);
    }
    return;
  }
  if (isForeignRunLifecycleEvent(event, state.runId)) {
    if (isOwnedRunFinishedEvent(event) && ["completed", "failed", "cancelled"].includes(event.status)) {
      handlers.onInteractionResolved?.(event.run_id, null);
    } else if (type === "run_resumed" && typeof event.run_id === "string" && typeof event.request_id === "string") {
      handlers.onInteractionResolved?.(event.run_id, event.request_id);
    }
    forwardWorkSurfaceEvent(event, handlers);
    return;
  }
  if (!state.runId && (type === "session_info" || isRunLifecycleEvent(type)) &&
    typeof event.run_id === "string" && event.run_id.trim()) {
    state.runId = event.run_id;
  }
  if (state.error?.detail && state.runLifecycle === "finished" && isRunLifecycleEvent(type) &&
    type !== "run_error" && type !== "run_finished") {
    forwardWorkSurfaceEvent(event, handlers);
    return;
  }

  if (type === "warning") {
    if (typeof event.message === "string" && event.message.trim()) {
      handlers.onWarning?.(event.message);
    }
    return;
  }

  if (
    type === "local_messages" &&
    event.user_message &&
    event.assistant_message
  ) {
    handlers.onLocalMessages?.({
      userMessage: event.user_message as ChatMessage,
      assistantMessage: event.assistant_message as ChatMessage,
    });
    return;
  }

  if (type === "artifact_publication") {
    if (isArtifactPublicationV1(event)) handlers.onArtifactPublication?.(event);
    else throw new Error("Invalid report publication result.");
    return;
  }

  if (type === "explain_analyze") {
    if (isExplainAnalyzeEventV1(event)) {
      handlers.onExplainAnalyzeEvent?.(event);
    } else {
      handlers.onExplainAnalyzeInvalid?.();
    }
    return;
  }

  if (type === "stream_gap") {
    forwardWorkSurfaceEvent(event, handlers);
    const runId =
      typeof event.run_id === "string" && event.run_id.trim()
        ? event.run_id
        : state.runId;
    if (runId) {
      handlers.onStreamGap?.({
        runId,
        nextEventIndex: replayFromEventIndex,
      });
    }
    return;
  }

  if (type === "session_info" && typeof event.run_id === "string") {
    if (typeof event.session_id === "string") {
      handlers.onSessionBound?.({ sessionId: event.session_id });
    }
    // Initialization already restored the selected root; bootstrap is a binding
    // check, not another lifecycle start (including for paused/failed roots).
    if (state.initialized) return;
    handlers.onRunStarted?.(event.run_id);
    handlers.onRunUpdated?.(
      runUpdate(state, {
        runId: event.run_id,
        status: "running",
        waitingFor: null,
      }),
    );
    return;
  }

  if (type === "session_bound" && typeof event.session_id === "string") {
    handlers.onSessionBound?.({
      chatId: typeof event.chat_id === "string" ? event.chat_id : undefined,
      sessionId: event.session_id,
    });
    return;
  }

  if (type === "text_delta" && typeof event.content === "string") {
    state.rawText = mergeTextDelta(state.rawText, event.content);
    applyAssistantText(state.rawText, state, handlers);
    return;
  }

  if (type === "run_started" && typeof event.run_id === "string") {
    forwardWorkSurfaceEvent(event, handlers);
    if (state.error?.detail) return;
    state.runLifecycle = "running";
    handlers.onRunStarted?.(event.run_id);
    handlers.onRunUpdated?.(
      runUpdate(state, {
        runId: event.run_id,
        status: "running",
        waitingFor: null,
      }),
    );
    return;
  }

  if (type === "run_input_queued" && typeof event.run_id === "string") {
    forwardWorkSurfaceEvent(event, handlers);
    handlers.onRunUpdated?.(
      runUpdate(state, {
        runId: event.run_id,
        status: "input-queued",
        waitingFor: "user_input",
      }),
    );
    return;
  }

  if (type === "approval_required") {
    if (state.runLifecycle === "finished" &&
      (state.terminalStatus === "completed" ||
       (state.terminalStatus === "cancelled" && state.terminalCancellationOrigin === "user"))) return;
    const approval = pendingRunApproval(event, state.runId);
    if (approval) {
      handlers.onApprovalRequired?.(approval);
      if (!state.runId || approval.runId === state.runId) {
        handlers.onRunUpdated?.(
          runUpdate(state, {
            runId: approval.runId,
            status: "waiting",
            waitingFor: "tool_approval",
          }),
        );
      }
    }
    return;
  }

  if (isRunBlockedEvent(type)) {
    forwardWorkSurfaceEvent(event, handlers);
    const runId =
      typeof event.run_id === "string" && event.run_id.trim()
        ? event.run_id
        : state.runId;
    state.runLifecycle = "blocked";
    if (runId) {
      handlers.onRunUpdated?.(
        runUpdate(state, {
          runId,
          status: "blocked",
          waitingFor: blockedWaitingFor(event),
        }),
      );
    }
    return;
  }

  if (type === "tool_call_end") {
    forwardWorkSurfaceEvent(event, handlers);
    const artifacts = artifactsFromToolCallEnd(event);
    if (artifacts.length > 0) {
      state.artifacts = mergeChatArtifacts(state.artifacts ?? [], artifacts);
      handlers.onArtifacts?.(state.artifacts);
    }
    return;
  }

  if (isRunFinalizationHint(event)) {
    forwardWorkSurfaceEvent(event, handlers);
    if (!state.terminalStatus && state.runId) {
      state.runLifecycle = "running";
      handlers.onRunUpdated?.(runUpdate(state, { runId: state.runId, status: "running", waitingFor: null }));
    }
    return;
  }

  if (type === "run_waiting") {
    forwardWorkSurfaceEvent(event, handlers);
    const runId =
      typeof event.run_id === "string" && event.run_id.trim()
        ? event.run_id
        : state.runId;
    const projection = projectRunWaitingState(
      event as { waiting_for?: string; reason?: string; error_kind?: string },
    );
    state.runLifecycle = projection.status;
    if (runId) {
      handlers.onRunUpdated?.(
        runUpdate(state, {
          runId,
          status: projection.status,
          waitingFor: projection.waitingFor,
        }),
      );
    }
    return;
  }

  if (isWorkSurfaceStreamEvent(type)) {
    forwardWorkSurfaceEvent(event, handlers);
    return;
  }

  if (type === "run_paused" && typeof event.run_id === "string") {
    forwardWorkSurfaceEvent(event, handlers);
    if (state.error?.detail) return;
    state.runLifecycle = "paused";
    handlers.onRunUpdated?.(
      runUpdate(state, {
        runId: event.run_id,
        status: "paused",
        waitingFor: null,
      }),
    );
    return;
  }

  if (type === "run_resumed" && typeof event.run_id === "string") {
    forwardWorkSurfaceEvent(event, handlers);
    if (state.error?.detail) return;
    state.runLifecycle = "running";
    state.terminalStatus = undefined;
    state.terminalCancellationOrigin = undefined;
    state.waitingFor = undefined;
    if (typeof event.request_id === "string") {
      handlers.onInteractionResolved?.(event.run_id, event.request_id);
    }
    handlers.onRunUpdated?.(
      runUpdate(state, {
        runId: event.run_id,
        status: "running",
        waitingFor: null,
      }),
    );
    return;
  }

  if (type === "run_error") {
    forwardWorkSurfaceEvent(event, handlers);
    if (state.error?.code === "canonical_persistence_failed") return;
    state.error = streamFrameError(event, eventMessage(event, "The run reported an error."));
    return;
  }

  if (type === "artifacts" && Array.isArray(event.artifacts)) {
    state.artifacts = mergeChatArtifacts(
      state.artifacts ?? [],
      event.artifacts as NonNullable<ChatMessage["artifacts"]>,
    );
    handlers.onArtifacts?.(state.artifacts);
    return;
  }

  if (
    (type === "reasoning_delta" ||
      type === "thinking_delta" ||
      type === "reasoning_message_content") &&
    typeof event.content === "string"
  ) {
    state.reasoning = mergeTextDelta(state.reasoning, event.content);
    handlers.onReasoning?.(state.reasoning);
    return;
  }

  if (type === "reasoning_done" || type === "thinking_done") {
    handlers.onReasoningDone?.(state.reasoning);
    return;
  }

  if (type === "text_done" && typeof event.full_text === "string") {
    state.rawText = event.full_text;
    applyAssistantText(state.rawText, state, handlers);
    return;
  }

  if (type === "turn_complete") {
    if (typeof event.assistant_text === "string") {
      state.rawText = event.assistant_text;
      applyAssistantText(state.rawText, state, handlers);
    }
    if (event.continuation_owner !== "server") return;
    if (state.terminalStatus === "completed" || state.terminalStatus === "delegated") {
      if (state.terminalStatus === "completed" && state.runLifecycle === "running") {
        handlers.onRunFinished?.({ runId: state.runId, status: "completed", error: null });
      }
      state.runLifecycle = "finished";
    } else if (state.terminalStatus === "paused") {
      state.runLifecycle = "paused";
      if (state.runId) handlers.onRunUpdated?.(runUpdate(state, {
        runId: state.runId, status: "paused", waitingFor: state.waitingFor ?? "user_resume",
      }));
    }
    return;
  }

  if (type === "error") {
    if (state.error?.code === "canonical_persistence_failed") return;
    const message = typeof event.message === "string" ? event.message : "Astra stream failed.";
    state.error = streamFrameError(event, message, state.error);
    return;
  }

  if (type === "run_finished") {
    forwardWorkSurfaceEvent(event, handlers);
    const status = rootRunFinishedStatus(event, state.runId);
    if (state.error?.code === "canonical_persistence_failed" && status !== "failed" && status !== "cancelled") return;
    const diagnostic = state.error;
    state.error = undefined;
    state.terminalStatus = status;
    state.terminalCancellationOrigin = typeof event.cancellation_origin === "string" ? event.cancellation_origin : undefined;
    state.waitingFor = status === "paused" ? normalizeRunWaitingFor(status, event.waiting_for) : undefined;
    if (status === "paused") {
      state.runLifecycle = requiresRunCompletionProjection(event) ? "running" : "paused";
      if (state.runId) handlers.onRunUpdated?.(runUpdate(state, {
        runId: state.runId, status: state.runLifecycle, waitingFor: state.runLifecycle === "paused"
          ? state.waitingFor ?? "user_resume" : null,
      }));
      return;
    }
    if (status !== "completed" || !requiresRunCompletionProjection(event)) {
      handlers.onRunFinished?.({
        runId: typeof event.run_id === "string" ? event.run_id : undefined,
        status,
        error: typeof event.error === "string" ? event.error : null,
        contextNotSaved: cancelledContextObservation(event),
        cancellationOrigin: state.terminalCancellationOrigin,
      });
    }
    const warning = contextSaveWarning(cancelledContextObservation(event));
    if (warning && state.runLifecycle !== "finished") handlers.onWarning?.(warning);
    if (status === "cancelled") {
      state.runLifecycle = "finished";
      return;
    }
    if (status === "failed") {
      handlers.onRunUpdated?.(runUpdate(state, { runId: state.runId!, status: "failed", waitingFor: null }));
      const detail = typeof event.error === "string" && event.error.trim()
        ? event.error : diagnostic?.detail || "Astra run failed.";
      const code = typeof event.error_code === "string" ? event.error_code : diagnostic?.code;
      state.error = new WebApiError(diagnostic?.status ?? 500, detail, code,
        diagnostic && { cause: diagnostic.cause, requestId: diagnostic.requestId });
    }
    state.runLifecycle = requiresRunCompletionProjection(event) ? "running" : "finished";
  }
}

async function consumeChatStream(
  response: Response,
  handlers: ChatStreamHandlers,
  recordProgress: () => void,
  initialNextEventIndex = 0,
  replayOnly = false,
  expectedBinding?: ExpectedStreamBinding,
) {
  if (!response.ok) throw await readWebResponseError(response);
  if (expectedBinding?.sessionId && !replayOnly && response.headers?.get("content-type")?.includes("application/json")) {
    const settled = await response.json().catch(() => null) as Partial<SettledChatRun> | null;
    handlers.signal?.throwIfAborted();
    const chat = settled?.chat;
    if (settled?.type !== "chat_run_settled" || settled.runId !== expectedBinding.runId ||
        chat?.session?.backendSessionId !== expectedBinding.sessionId || chat.activeRun || chat.pendingTurn ||
        !Array.isArray(chat.messages) || !handlers.onChatSettled?.(chat)) {
      throw new WebApiError(500, "Invalid settled Chat response.", "contract_violation");
    }
    return chat.messages.findLast(message => message?.role === "assistant" && message.runId === settled.runId)?.content ?? "";
  }

  if (!response.body) {
    throw new Error("Astra stream response had no body.");
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  const state: ChatStreamState = {
    rawText: "",
    text: "",
    reasoning: "",
    runLifecycle: "running",
    nextEventIndex: initialNextEventIndex,
    runId: expectedBinding?.runId,
    expectedBinding,
  };
  let buffer = "";
  let sawCompletion = false;
  let readerCancelled = false;
  const cancelReader = () => {
    if (readerCancelled) return;
    readerCancelled = true;
    void Promise.resolve(reader.cancel()).catch(() => undefined);
  };

  try {
    handlers.signal?.addEventListener("abort", cancelReader, { once: true });
    readLoop: for (;;) {
      if (handlers.signal?.aborted) {
        throw new DOMException("The chat stream was aborted.", "AbortError");
      }
      let chunk: ReadableStreamReadResult<Uint8Array>;
      try {
        chunk = await reader.read();
      } catch (error) {
        if (handlers.signal?.aborted) {
          throw new DOMException("The chat stream was aborted.", "AbortError");
        }
        // A trailing socket failure cannot replace the canonical failure the
        // runtime already reported. Callback/protocol exceptions stay outside.
        if (!replayOnly && (state.error?.code === "canonical_persistence_failed" || state.runLifecycle !== "running")) {
          buffer = "";
          break;
        }
        throw replayOnly ? error : streamObservationInterrupted(state.error?.detail, state.error);
      }
      const { value, done } = chunk;
      if (handlers.signal?.aborted) {
        throw new DOMException("The chat stream was aborted.", "AbortError");
      }
      if (done) {
        break;
      }
      buffer += decoder.decode(value, { stream: true });
      const frames = buffer.split(/\r?\n\r?\n/);
      buffer = frames.pop() ?? "";
      for (const frame of frames) {
        const event = parseChatSseFrame(frame, replayOnly);
        if (event === "[DONE]") {
          buffer = "";
          sawCompletion = true;
          break readLoop;
        }
        if (event) {
          recordProgress();
          if (!replayOnly || isReplayObservationEvent(event)) {
            applyStreamEvent(event, state, handlers);
          }
        }
      }
    }

    const tail = decoder.decode();
    if (tail) {
      buffer += tail;
    }
    if (buffer.trim()) {
      const event = parseChatSseFrame(buffer, replayOnly);
      if (event === "[DONE]") {
        sawCompletion = true;
      } else if (event) {
        if (!replayOnly || isReplayObservationEvent(event)) {
          applyStreamEvent(event, state, handlers);
        }
      }
    }
  } finally {
    handlers.signal?.removeEventListener("abort", cancelReader);
    cancelReader();
    reader.releaseLock();
  }

  if (state.error?.detail) {
    if (!replayOnly && state.runId && state.runLifecycle === "running"
      && state.error.code !== "canonical_persistence_failed") throw streamObservationInterrupted(state.error.detail, state.error);
    throw state.error;
  }
  if (replayOnly) {
    if (!sawCompletion) throw streamObservationInterrupted("Durable replay ended before its completion marker.");
    return state.text;
  }
  if (state.terminalStatus === "cancelled") {
    handlers.onCancelled?.(state.text);
    return state.text;
  }
  if (isResumableRunLifecycle(state.runLifecycle)) {
    handlers.onPaused?.(state.text);
    return state.text;
  }
  if (state.runLifecycle !== "finished" ||
    state.terminalStatus !== "completed" && state.terminalStatus !== "delegated") {
    throw streamObservationInterrupted();
  }
  handlers.onDone?.(state.text);
  return state.text;
}

async function fetchChatStream(
  url: string,
  request: RequestInit,
  handlers: ChatStreamHandlers,
  nextEventIndex?: number,
  replayOnly?: boolean,
  expectedBinding?: ExpectedStreamBinding,
) {
  const idle = new AbortController();
  const timer = startSseIdleTimeout(ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS, () => {
    idle.abort(streamObservationInterrupted("The stream made no progress before its idle deadline."));
  });
  const cancel = () => idle.abort(handlers.signal?.reason);
  handlers.signal?.addEventListener("abort", cancel, { once: true });
  if (handlers.signal?.aborted) cancel();
  let response: Response | undefined;
  try {
    response = await fetch(url, { ...request, signal: idle.signal });
    timer.progress();
    return await consumeChatStream(response, handlers, timer.progress, nextEventIndex, replayOnly, expectedBinding);
  } catch (error) {
    if (idle.signal.aborted && !handlers.signal?.aborted &&
        (!(error instanceof WebApiError) ||
          error.code === "stream_observation_interrupted" && !error.cause && !error.requestId)) {
      throw idle.signal.reason;
    }
    if (!response && !handlers.signal?.aborted) {
      throw streamObservationInterrupted(error instanceof Error ? error.message : undefined);
    }
    throw error;
  } finally {
    handlers.signal?.removeEventListener("abort", cancel);
    timer.dispose();
  }
}

function chatStreamPath(chatId: string) {
  return `/api/chats/${encodeURIComponent(chatId)}/stream`;
}

// A bodyless POST consumes only this chat's stored first turn. Detach the
// browser reader once a root run is bound. A session ID alone is insufficient.
export async function startPendingChat(chatId: string): Promise<boolean> {
  const observer = new AbortController();
  try {
    await fetchChatStream(chatStreamPath(chatId), { method: "POST" }, {
      signal: observer.signal,
      onRunStarted: (runId) => {
        if (runId.trim()) observer.abort();
      },
    });
  } catch {
    // Detaching aborts the reader. Any earlier interruption leaves the
    // submission unconfirmed and must not trigger an automatic retry.
  }
  return observer.signal.aborted;
}

export async function streamChatMessage(
  chatId: string,
  payload: SendMessageRequest,
  handlers: ChatStreamHandlers,
) {
  return fetchChatStream(
    chatStreamPath(chatId),
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    },
    handlers,
  );
}

export async function streamExistingChatRun(
  chatId: string,
  runId: string,
  handlers: ChatStreamHandlers,
  options?: {
    nextEventIndex?: number | null;
    assistantMessageId?: string | null;
    sessionId?: string;
    replayOnly?: boolean;
  },
) {
  const params = new URLSearchParams({ runId });
  const nextEventIndex = normalizeEventIndex(options?.nextEventIndex);
  if (nextEventIndex !== null) {
    params.set("last_index", String(nextEventIndex));
  }
  if (options?.assistantMessageId?.trim()) {
    params.set("assistantMessageId", options.assistantMessageId.trim());
  }
  if (options?.sessionId) params.set("sessionId", options.sessionId);
  if (options?.replayOnly) {
    params.set("replay_only", "true");
  }
  return fetchChatStream(
    `${chatStreamPath(chatId)}?${params.toString()}`,
    { method: "GET" },
    handlers,
    nextEventIndex ?? 0,
    options?.replayOnly,
    { runId, assistantMessageId: options?.assistantMessageId, sessionId: options?.sessionId },
  );
}

export function updateChatProject(chatId: string, projectId: string | null) {
  return requestJson<ChatDetail>(`/api/chats/${encodeURIComponent(chatId)}`, {
    method: "PATCH",
    body: JSON.stringify({ projectId }),
  });
}
