import { parseChatSseFrame, isReplayConnectionError } from "@/lib/api/chat-sse-frame";
import { NextRequest, NextResponse } from "next/server";
import {
  AstraApiError,
  ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS,
  ASTRA_AGENT_INTERACTION_API_MAJOR,
  ASTRA_AGENT_INTERACTION_API_MAJOR_HEADER,
  PATH_CHAT_STREAM,
  buildQueryString,
  chatRunStreamPath,
  readAstraError,
  startSseIdleTimeout,
} from "@astra/sdk";
import { requireRuntimeUser } from "@/lib/api/auth-guard";
import { WEB_CHAT_NOT_FOUND, WebApiError, streamObservationInterrupted } from "@/lib/api/errors";
import {
  beginStreamingMessage,
  claimChatStreamProjection,
  normalizedActiveSkills,
  normalizedActiveTools,
  withChatStreamProjection,
  releaseChatStreamProjection,
  ChatStreamProjectionError,
  type ChatStreamProjectionLease,
  ensureChatBackendSession,
  getChat,
  getChatHydratedSnapshot,
  resolveModelOfferingSelection,
  requireSelectedOfferingId,
  setChatActiveRun as setStoredActiveRun,
  updateChatWorkspaceSelection,
  updateStreamingAssistantMessage as updateStoredAssistant,
  WEB_SESSION_READ_TIMEOUT_MS,
} from "@/lib/api/web-store";
import { fetchSessionArtifacts } from "@/lib/api/stream-artifacts";
import {
  applyStreamEvent,
  applyExplainAnalyzeObservation,
  type StreamEventContext,
  type StreamEventState,
} from "@/lib/api/stream-event-handler";
import {
  RuntimeClientError,
  WebRuntimeClient,
  runtimeErrorDetail,
} from "@/lib/runtime-client";
import type { RuntimeRequestInit } from "@/lib/runtime-client/server";
import type {
  ChatArtifactRef,
  SendMessageRequest,
  SettledChatRun,
} from "@/lib/api/types";
import {
  normalizeWorkspaceSelection,
  resolveWorkspaceBindings,
  sameWorkspaceSelection,
  validateWorkspaceAuthority,
} from "@/lib/workspace-authority";
import { verifyLiveWorkspaceSelection } from "@/lib/workspace-selection-server";

const encoder = new TextEncoder();
const UPSTREAM_ERROR_BODY_TIMEOUT_MS = 5_000;

function sseFrame(event: unknown) {
  return encoder.encode(`data: ${JSON.stringify(event)}\n\n`);
}

async function readSendMessageRequest(
  request: NextRequest,
  chat: ReturnType<typeof getChat>,
) {
  const rawBody = await request.text();
  if (rawBody.trim()) {
    try {
      return JSON.parse(rawBody) as SendMessageRequest;
    } catch {
      return null;
    }
  }
  if (!chat?.pendingTurn) {
    return null;
  }
  return {
    content: chat.pendingTurn.content,
    options: chat.pendingTurn.options,
    pendingMessageId: chat.pendingTurn.messageId,
    ...(chat.workspaceSelection ? { workspace: chat.workspaceSelection } : {}),
  } satisfies SendMessageRequest;
}

function hasMessagesBeforePendingTurn(
  chat: NonNullable<ReturnType<typeof getChat>>,
) {
  const pendingMessageId = chat.pendingTurn?.messageId;
  return chat.messages.some((message) => message.id !== pendingMessageId);
}

function lastAssistantMessageId(messages: Array<{ id: string; role: string }>) {
  for (let index = messages.length - 1; index >= 0; index -= 1) {
    if (messages[index]?.role === "assistant") {
      return messages[index]?.id ?? null;
    }
  }
  return null;
}

function assistantMessageBelongsToChat(
  messages: Array<{ id: string; role: string }>,
  messageId: string | null | undefined,
) {
  if (!messageId) {
    return null;
  }
  return messages.some(
    (message) => message.id === messageId && message.role === "assistant",
  )
    ? messageId
    : null;
}

function normalizedLastIndex(value: string | null) {
  if (!value) {
    return null;
  }
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed < 0) {
    return null;
  }
  return Math.trunc(parsed);
}

function isMalformedStreamEventIndexError(error: unknown) {
  return (
    error instanceof Error && error.message === "Malformed stream event index."
  );
}

function applyBackendStreamEvent(
  event: import("@astra/sdk").StreamEvent,
  ctx: StreamEventContext,
  state: StreamEventState,
) {
  try {
    applyStreamEvent(event, ctx, state);
  } catch (error) {
    if (isMalformedStreamEventIndexError(error)) {
      return;
    }
    throw error;
  }
}

function proxyRunStream(params: {
  prepareBackendRequest: (
    emit: (event: unknown) => void,
    signal: AbortSignal,
    captureArtifactBaseline: () => Promise<void>,
  ) => Promise<[path: string, init: RuntimeRequestInit]>;
  backendAbortController: AbortController;
  ownerUserId: string;
  chatId: string;
  sessionId: string | (() => string);
  runtime: WebRuntimeClient;
  assistantMessageId: string;
  projectionLease?: ChatStreamProjectionLease;
  projectionReset?: boolean;
  replayOnly?: boolean;
  replayFromOrigin?: boolean;
  localMessages?: {
    userMessage: unknown;
    assistantMessage: unknown;
  };
}) {
  const interactionProtocolHeader = ASTRA_AGENT_INTERACTION_API_MAJOR_HEADER;
  const expectedInteractionProtocol = ASTRA_AGENT_INTERACTION_API_MAJOR;
  const {
    prepareBackendRequest,
    backendAbortController,
    ownerUserId,
    chatId,
    sessionId,
    runtime,
    assistantMessageId,
    projectionLease,
    projectionReset,
    replayOnly = false,
    replayFromOrigin = false,
    localMessages,
  } = params;
  const currentSessionId =
    typeof sessionId === "function" ? sessionId : () => sessionId;
  let lease = projectionLease;
  if (!replayOnly && !lease) {
    try {
      lease = claimChatStreamProjection(ownerUserId, chatId, assistantMessageId,
        backendAbortController, { sessionId: "" });
    } catch (error) {
      if (!(error instanceof ChatStreamProjectionError)) throw error;
      return NextResponse.json({ error: error.message, code: error.code }, { status: 409 });
    }
  }
  const mutate = (apply: () => void) => lease ? withChatStreamProjection(lease, apply) : (apply(), true);
  const updateStreamingAssistantMessage: typeof updateStoredAssistant = (...args) => {
    let result: ReturnType<typeof updateStoredAssistant> = null;
    mutate(() => { result = updateStoredAssistant(...args); });
    return result;
  };
  const setChatActiveRun: typeof setStoredActiveRun = (...args) => {
    let result: ReturnType<typeof setStoredActiveRun>;
    mutate(() => { result = setStoredActiveRun(...args); });
    return result;
  };

  let backendReader: ReadableStreamDefaultReader<Uint8Array> | null = null;
  let clientCancelled = false;
  let knownArtifactIds: Set<string> | undefined = new Set();

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      // The deadline stops transport I/O. The projection still owns the
      // interruption frame and its last accepted cursor until cleanup.
      const idleController = new AbortController();
      const upstreamSignal = AbortSignal.any([backendAbortController.signal, idleController.signal]);
      let upstreamStatus: number | undefined;
      let phase = "prepare";
      const onIdle = () => {
        if (clientCancelled || backendAbortController.signal.aborted) return;
        console.warn("astra_web_stream_idle", {
          chat_id: chatId,
          run_id: lease?.projection.state.runId,
          next_event_index: lease?.projection.state.nextEventIndex,
          replay_only: replayOnly,
          phase,
          upstream_status: upstreamStatus,
        });
        idleController.abort(streamObservationInterrupted(
          "The upstream stream made no progress before its idle deadline.",
        ));
      };
      let idle = startSseIdleTimeout(ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS, onIdle);
      const enqueueFrame = (event: unknown) => {
        if (clientCancelled || !mutate(() => {})) return false;
        try {
          controller.enqueue(sseFrame(event));
          return true;
        } catch {
          clientCancelled = true;
          backendAbortController.abort();
          return false;
        }
      };
      const warnAttachmentsUnavailable = (error: unknown) => {
        const typed = error instanceof RuntimeClientError || error instanceof AstraApiError ? error : undefined;
        const context = [typed?.status && `HTTP ${typed.status}`, typed?.code,
          error instanceof AstraApiError && error.category].filter(Boolean).join(", ");
        console.warn("astra_web_stream_attachments_unavailable", {
          chat_id: chatId,
          run_id: lease?.projection.state.runId,
          phase,
          upstream_status: typed?.status,
          code: typed?.code,
          error_name: error instanceof Error ? error.name : undefined,
        });
        enqueueFrame({ type: "warning",
          message: `Additional attachments could not be loaded${context ? ` (${context})` : ""}: ${runtimeErrorDetail(error).slice(0, 1024)}` });
      };
      const captureArtifactBaseline = async () => {
        phase = "attachment_baseline";
        try {
          const artifacts = await fetchSessionArtifacts(runtime, currentSessionId(), upstreamSignal);
          knownArtifactIds = new Set(artifacts.map(artifact => artifact.id));
        } catch (error) {
          // Without a baseline, don't attach older Session files to this answer.
          knownArtifactIds = undefined;
          if (!upstreamSignal.aborted) warnAttachmentsUnavailable(error);
        } finally {
          phase = "prepare";
        }
      };
      const observationError = (detail?: string) => {
        const reason: unknown = idleController.signal.reason;
        return reason instanceof WebApiError ? reason : streamObservationInterrupted(detail);
      };
      const interruptObservation = (detail?: string, upstream?: Partial<Pick<WebApiError, "status" | "code" | "requestId">>) => {
        const error = observationError(detail);
        enqueueFrame({ type: "error", message: error.detail, status: error.status, code: error.code,
          http_status: upstream?.status, error_code: upstream?.code, request_id: upstream?.requestId });
      };
      const closeController = () => {
        if (clientCancelled) {
          return;
        }
        try {
          controller.enqueue(encoder.encode("data: [DONE]\n\n"));
          controller.close();
        } catch {
          clientCancelled = true;
        }
      };

      if (localMessages) {
        enqueueFrame({
          type: "local_messages",
          user_message: localMessages.userMessage,
          assistant_message: localMessages.assistantMessage,
        });
      }

      const runProxy = async () => {
        const state: StreamEventState = lease?.projection.state ?? {
          assistantText: "", assistantRawText: "", reasoningText: "",
          lastStatus: "streaming", protocolError: false, runLifecycle: "running",
        };
        if (projectionLease) {
          const { assistantRawText, assistantText, reasoningText, reasoningFromThinkingTags,
            runId, nextEventIndex, lastStatus, runLifecycle, lastFailureMessage, errorCode, terminalStatus,
            terminalCancellationOrigin, waitingFor } = state;
          if (!enqueueFrame({ type: "chat_stream_init", assistant_message_id: assistantMessageId,
            projection_reset: projectionReset || undefined,
            session_id: currentSessionId(), state: { assistantRawText, assistantText, reasoningText,
              reasoningFromThinkingTags, runId, nextEventIndex, lastStatus, runLifecycle,
              lastFailureMessage, errorCode, terminalStatus, terminalCancellationOrigin, waitingFor } })) return;
        }
        let resolvedBackendResponse: Response;
        try {
          const request = await prepareBackendRequest(enqueueFrame, upstreamSignal, captureArtifactBaseline);
          upstreamSignal.throwIfAborted();
          phase = "response_headers";
          resolvedBackendResponse = await runtime.fetchResponse(...request);
          upstreamStatus = resolvedBackendResponse.status;
          phase = resolvedBackendResponse.ok ? "stream" : "http_error_body";
          if (resolvedBackendResponse.ok) {
            idle.progress();
          } else {
            idle.dispose();
            idle = startSseIdleTimeout(UPSTREAM_ERROR_BODY_TIMEOUT_MS, onIdle);
          }
          mutate(() => {
            if (!lease) return;
            const sessionId = currentSessionId();
            if (lease.projection.sessionId && lease.projection.sessionId !== sessionId) {
              throw new Error("The stream session binding changed.");
            }
            lease.projection.sessionId = sessionId;
          });
        } catch (error) {
          if (clientCancelled) {
            return;
          }
          const message = error instanceof Error ? error.message : "Astra stream failed.";
          const rejection = error instanceof RuntimeClientError ? error : undefined;
          if (idleController.signal.aborted ||
              !replayOnly && (projectionLease || phase === "response_headers" && !rejection)) {
            if (state.lastStatus === "streaming" && state.runLifecycle === "running") {
              interruptObservation(message, rejection);
            }
            return;
          }
          if (!replayOnly) {
            updateStreamingAssistantMessage(
              ownerUserId,
              chatId,
              assistantMessageId,
              {
                content: message,
                status: "failed",
              },
            );
            setChatActiveRun(ownerUserId, chatId, undefined);
          }
          enqueueFrame({ type: "error", message, status: rejection?.status, code: rejection?.code });
          return;
        }
        if (clientCancelled || !mutate(() => {})) return;
        if (!resolvedBackendResponse.ok || !resolvedBackendResponse.body) {
          const status = resolvedBackendResponse.status;
          const upstreamError = resolvedBackendResponse.ok
            ? undefined
            : await readAstraError(resolvedBackendResponse);
          const detail = upstreamError?.detail ?? "Astra stream response has no body.";
          const requestId = upstreamError?.requestId ?? resolvedBackendResponse.headers?.get("x-request-id") ?? undefined;
          if (clientCancelled) return;
          if (!replayOnly && (projectionLease || status === 408 || status >= 500)) {
            if (state.lastStatus === "streaming" && state.runLifecycle === "running") {
              interruptObservation(detail, upstreamError && { status, code: upstreamError.code, requestId });
            }
            backendAbortController.abort();
            return;
          }
          if (!replayOnly) {
            updateStreamingAssistantMessage(
              ownerUserId,
              chatId,
              assistantMessageId,
              {
                content: detail,
                status: "failed",
              },
            );
            setChatActiveRun(ownerUserId, chatId, undefined);
          }
          enqueueFrame({ type: "error", message: detail, request_id: requestId, ...(upstreamError
            ? { http_status: status, error_code: upstreamError.code }
            : { upstream_status: status }) });
          return;
        }
        const actualInteractionProtocol = resolvedBackendResponse.headers.get(
          interactionProtocolHeader,
        );
        if (actualInteractionProtocol !== expectedInteractionProtocol) {
          const message = actualInteractionProtocol
            ? `Astra Server interaction protocol ${actualInteractionProtocol} is incompatible with Web ${expectedInteractionProtocol}. Restart or upgrade the Server.`
            : "Astra Server is missing the interaction protocol contract. Restart or upgrade the Server before starting another turn.";
          if (!replayOnly) {
            updateStreamingAssistantMessage(
              ownerUserId,
              chatId,
              assistantMessageId,
              { content: message, status: "failed" },
            );
            setChatActiveRun(ownerUserId, chatId, undefined);
          }
          mutate(() => { if (lease) lease.projection.state.protocolError = true; });
          enqueueFrame({
            type: "error",
            code: "RUNTIME_PROTOCOL_MISMATCH",
            message,
          });
          backendAbortController.abort();
          return;
        }

        const reader = resolvedBackendResponse.body.getReader();
        backendReader = reader;

        const decoder = new TextDecoder();
        let buffer = "";

        const ctx: StreamEventContext = {
          ownerUserId,
          chatId,
          assistantMessageId,
          getSessionId: currentSessionId,
        };

        const repairToken = replayOnly && replayFromOrigin ? crypto.randomUUID() : null;
        let sawExplainFact = false;
        let replayFailed = false;
        if (repairToken) updateStreamingAssistantMessage(ownerUserId, chatId, assistantMessageId,
          { explainAnalyzeRepair: { token: repairToken, complete: false } });
        const observeReplay = (event: import("@astra/sdk").StreamEvent) => {
          sawExplainFact ||= event.type === "explain_analyze";
          replayFailed ||= isReplayConnectionError(event);
          applyExplainAnalyzeObservation(event, ctx, true);
        };

        const forwardFrame = (frame: string) => {
          const parsed = parseChatSseFrame(frame, replayOnly);
          if (parsed === "[DONE]") return "[DONE]";
          const event = parsed as import("@astra/sdk").StreamEvent | null;
          if (event) idle.progress();
          if ((event as { type?: string } | null)?.type === "chat_stream_init") {
            mutate(() => { throw new Error("Runtime supplied a reserved Web initialization frame."); });
          }
          const duplicate = !replayOnly && event && typeof event.index === "number" &&
            Number.isSafeInteger(event.index) && event.index >= 0 &&
            event.index < (state.nextEventIndex ?? 0) && event.type !== "session_info";
          if (duplicate) return true;
          if (!mutate(() => {
            if (!event) return;
            if (replayOnly) { observeReplay(event); return; }
            applyBackendStreamEvent(event, ctx, state);
          })) return false;
          if (clientCancelled) return false;
          controller.enqueue(encoder.encode(`${frame}\n\n`));
          return true;
        };

        let upstreamDone = false;
        let sawCompletion = false;
        try {
          readLoop: for (;;) {
            let chunk: ReadableStreamReadResult<Uint8Array>;
            try {
              chunk = await reader.read();
            } catch (error) {
              if (clientCancelled) return;
              // Transport loss cannot override an observed failure or resumable/terminal state.
              if (!replayOnly && (state.lastStatus === "failed" || state.runLifecycle !== "running")) {
                buffer = "";
                break;
              }
              if (replayOnly) throw idleController.signal.aborted
                ? observationError() : error;
              interruptObservation();
              return;
            }
            const { value, done } = chunk;
            if (clientCancelled) {
              return;
            }
            if (done) {
              upstreamDone = true;
              break;
            }
            buffer += decoder.decode(value, { stream: true });

            const frames = buffer.split(/\r?\n\r?\n/);
            buffer = frames.pop() ?? "";
            for (const frame of frames) {
              const result = forwardFrame(frame);
              if (result === "[DONE]") {
                buffer = "";
                sawCompletion = true;
                upstreamDone = true;
                void Promise.resolve(reader.cancel()).catch(() => undefined);
                break readLoop;
              }
              if (!result) return;
            }
          }

          {
            const tail = decoder.decode();
            if (tail) {
              buffer += tail;
            }
            if (buffer.trim()) {
              const result = forwardFrame(buffer);
              if (!result) return;
              sawCompletion = result === "[DONE]";
            }
          }

          if (clientCancelled) {
            return;
          }
          if (replayOnly && !sawCompletion && !replayFailed) {
            throw streamObservationInterrupted("Durable replay ended before its completion marker.");
          }

          if (repairToken && sawExplainFact && !replayFailed) {
            updateStreamingAssistantMessage(ownerUserId, chatId, assistantMessageId,
              { explainAnalyzeRepair: { token: repairToken, complete: true } });
          }

          if (!replayOnly && state.lastStatus === "streaming" && state.runLifecycle === "running") {
            interruptObservation();
            return;
          }

          const baseline = knownArtifactIds;
          if (!replayOnly && state.lastStatus === "complete" && baseline) {
            if (clientCancelled || !mutate(() => {})) return;
            let loadedArtifacts: ChatArtifactRef[] = [];
            try {
              phase = "attachments";
              loadedArtifacts = await fetchSessionArtifacts(runtime, currentSessionId(), upstreamSignal);
            } catch (error) {
              if (clientCancelled || !mutate(() => {})) return;
              warnAttachmentsUnavailable(error);
            }
            if (clientCancelled || !mutate(() => {})) return;
            const artifacts = loadedArtifacts.filter((artifact) => !baseline.has(artifact.id));
            if (artifacts.length > 0) {
              updateStreamingAssistantMessage(
                ownerUserId,
                chatId,
                assistantMessageId,
                { artifacts },
              );
              enqueueFrame({ type: "artifacts", artifacts });
            }
          }

        } catch (error) {
          if (clientCancelled) {
            return;
          }
          const message =
            error instanceof Error ? error.message : "Astra stream failed.";
          if (error instanceof WebApiError && error.code === "contract_violation") {
            mutate(() => { state.protocolError = true; });
          }
          if (!replayOnly) {
            setChatActiveRun(ownerUserId, chatId, undefined);
            updateStreamingAssistantMessage(
              ownerUserId,
              chatId,
              assistantMessageId,
              {
                content: state.assistantText || message,
                status: "failed",
              },
            );
          }
          if (replayOnly) updateStreamingAssistantMessage(ownerUserId, chatId, assistantMessageId,
            { explainAnalyzeDegraded: true });
          enqueueFrame({ type: "error", message,
            ...(error instanceof WebApiError ? { status: error.status, code: error.code } : {}) });
        } finally {
          if (!upstreamDone) {
            backendAbortController.abort();
            void Promise.resolve(reader.cancel()).catch(() => undefined);
          }
          backendReader = null;
          reader.releaseLock();
        }
      };
      void runProxy().finally(() => {
        idle.dispose();
        if (lease) releaseChatStreamProjection(lease);
        closeController();
      });
    },
    cancel() {
      clientCancelled = true;
      backendAbortController.abort();
      void Promise.resolve(backendReader?.cancel()).catch(() => undefined);
    },
  });

  return new Response(stream, {
    headers: {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-store, no-transform",
      Connection: "keep-alive",
    },
  });
}

export async function POST(
  request: NextRequest,
  context: { params: Promise<{ chatId: string }> },
) {
  const auth = await requireRuntimeUser();
  if (auth.response) {
    return auth.response;
  }
  const ownerUserId = auth.user.user_id;
  const { chatId } = await context.params;
  const chat = getChat(ownerUserId, chatId);
  if (!chat) {
    return NextResponse.json({ error: "chat not found", code: WEB_CHAT_NOT_FOUND }, { status: 404 });
  }
  if (chat.chat.archivedAt) {
    return NextResponse.json(
      { error: "archived chat is read-only" },
      { status: 409 },
    );
  }

  const body = await readSendMessageRequest(request, chat);
  if (!body) {
    return NextResponse.json(
      { error: "invalid request body" },
      { status: 400 },
    );
  }
  if (!body.content?.trim()) {
    return NextResponse.json({ error: "content is required" }, { status: 400 });
  }

  const activeSkills = normalizedActiveSkills(body.options?.activeSkills);
  const activeTools = normalizedActiveTools(
    body.options?.activeTools,
    body.options?.webSearch,
  );
  const runtime = auth.client;
  const hasRequestedWorkspace = Object.prototype.hasOwnProperty.call(
    body,
    "workspace",
  );
  const storedWorkspaceSelection = normalizeWorkspaceSelection(
    chat.workspaceSelection,
  );
  const requestedWorkspaceSelection = normalizeWorkspaceSelection(
    body.workspace,
  );
  if (hasRequestedWorkspace && !requestedWorkspaceSelection) {
    return NextResponse.json(
      {
        error: "workspace must be a valid file environment selection",
        code: "invalid_workspace_selection",
      },
      { status: 400 },
    );
  }
  const workspaceSelection =
    requestedWorkspaceSelection ?? storedWorkspaceSelection;
  const workspaceAuthorityError = validateWorkspaceAuthority(
    body.content,
    workspaceSelection,
  );
  if (workspaceAuthorityError) {
    return NextResponse.json(
      {
        error: workspaceAuthorityError.error,
        code: workspaceAuthorityError.code,
      },
      { status: workspaceAuthorityError.status },
    );
  }

  let runtimeSessionId = chatId;
  const hasPriorMessages = hasMessagesBeforePendingTurn(chat);

  let started;
  try {
    started = beginStreamingMessage(ownerUserId, chatId, {
      ...body,
      workspaceSelection: workspaceSelection ?? undefined,
    });
  } catch (error) {
    if (!(error instanceof ChatStreamProjectionError)) throw error;
    return NextResponse.json({ error: error.message, code: error.code }, { status: 409 });
  }
  if (!started) {
    return NextResponse.json({ error: "chat not found", code: WEB_CHAT_NOT_FOUND }, { status: 404 });
  }
  const backendAbortController = new AbortController();

  return proxyRunStream({
    prepareBackendRequest: async (emit, signal, captureArtifactBaseline) => {
      const liveWorkspaceSelection = await verifyLiveWorkspaceSelection(
        workspaceSelection,
        runtime,
        signal,
      );
      if (
        liveWorkspaceSelection &&
        !sameWorkspaceSelection(liveWorkspaceSelection, storedWorkspaceSelection)
      ) {
        const updated = await updateChatWorkspaceSelection(
          ownerUserId,
          chatId,
          liveWorkspaceSelection,
          auth.client,
          signal,
        );
        if (!updated) {
          throw new Error("chat not found");
        }
      }
      const effectiveWorkspaceSelection =
        liveWorkspaceSelection ?? null;
      const workspaceBindings = resolveWorkspaceBindings(
        effectiveWorkspaceSelection,
      );
      const requestedModel = requireSelectedOfferingId(
        body.options?.model ?? chat.chat.model,
      );
      const [ensuredSessionId, modelSelection] = await Promise.all([
        ensureChatBackendSession(ownerUserId, chatId, {
          model: requestedModel,
          runtime,
          signal,
        }),
        resolveModelOfferingSelection(runtime, requestedModel),
      ]);
      runtimeSessionId = ensuredSessionId;
      emit({
        type: "session_bound",
        chat_id: chatId,
        session_id: runtimeSessionId,
      });
      if (hasPriorMessages) await captureArtifactBaseline();
      return [PATH_CHAT_STREAM, {
        method: "POST",
        auth: "required",
        retryUnauthorized: true,
        operation: "stream web chat turn",
        signal,
        json: {
          message: body.content,
          parts: [],
          attachments: body.attachments ?? [],
          session_id: runtimeSessionId,
          model_selection: { offering_id: modelSelection.offeringId },
          allow_skills: activeSkills.length ? activeSkills : undefined,
          enabled_tools: activeTools,
          workspace_binding: workspaceBindings.workspaceBinding,
          executor_binding: workspaceBindings.executorBinding,
          context: {
            source: "web_v1",
            transport: "next_sse_proxy",
            edge_profile:
              activeSkills.length ||
              activeTools.length ||
              workspaceBindings.edgeProfile
                ? {
                    ...workspaceBindings.edgeProfile,
                    ...(activeSkills.length
                      ? { active_skills: activeSkills }
                      : {}),
                    ...(activeTools.length
                      ? { active_tools: activeTools }
                      : {}),
                  }
                : undefined,
            thinking: body.options?.thinking
              ? { mode: "adaptive", effort: "high" }
              : { mode: "off" },
          },
        },
      }];
    },
    backendAbortController,
    ownerUserId,
    chatId,
    sessionId: () => runtimeSessionId,
    runtime,
    assistantMessageId: started.assistantMessage.id,
    localMessages: {
      userMessage: started.userMessage,
      assistantMessage: started.assistantMessage,
    },
  });
}

export async function GET(
  request: NextRequest,
  context: { params: Promise<{ chatId: string }> },
) {
  const auth = await requireRuntimeUser();
  if (auth.response) {
    return auth.response;
  }
  const ownerUserId = auth.user.user_id;
  const { chatId } = await context.params;
  const runId = request.nextUrl.searchParams.get("runId")?.trim();
  if (!runId) {
    return NextResponse.json({ error: "runId is required" }, { status: 400 });
  }

  const replayOnly = request.nextUrl.searchParams.get("replay_only") === "true";
  const expectedSessionId = request.nextUrl.searchParams.get("sessionId")?.trim();
  const requestedAssistantMessageId = request.nextUrl.searchParams.get("assistantMessageId");
  const runtime = auth.client;
  const backendAbortController = new AbortController();
  const lastIndex = normalizedLastIndex(request.nextUrl.searchParams.get("last_index"));
  const conflict = (error = new ChatStreamProjectionError("stream_continuation_unavailable")) =>
    NextResponse.json({ error: error.message, code: error.code }, { status: 409 });
  const missing = () => NextResponse.json({ error: "chat not found", code: WEB_CHAT_NOT_FOUND }, { status: 404 });
  const claim = (selected: NonNullable<ReturnType<typeof getChat>>, assistantId: string, cursor: number) =>
    claimChatStreamProjection(ownerUserId, selected.chat.id, assistantId, backendAbortController, {
      sessionId: selected.session?.backendSessionId ?? selected.chat.id,
      runId,
      nextEventIndex: cursor,
    });

  let chat = getChat(ownerUserId, chatId);
  const mayRecover = !replayOnly && !!expectedSessionId;
  if (expectedSessionId && chat?.session?.backendSessionId && chat.session.backendSessionId !== expectedSessionId) {
    return conflict();
  }
  let assistantMessageId = chat && (requestedAssistantMessageId !== null
    ? assistantMessageBelongsToChat(chat.messages, requestedAssistantMessageId.trim())
    : assistantMessageBelongsToChat(chat.messages, chat.activeRun?.runId === runId ? chat.activeRun.assistantMessageId : null) ??
      (replayOnly ? lastAssistantMessageId(chat.messages) : null));
  let projectionLease: ChatStreamProjectionLease | undefined;
  if (!replayOnly && chat && assistantMessageId &&
      (!expectedSessionId || chat.session?.backendSessionId === expectedSessionId)) {
    try {
      projectionLease = claim(chat, assistantMessageId, lastIndex ?? 0);
    } catch (error) {
      if (!(error instanceof ChatStreamProjectionError)) throw error;
      if (!mayRecover || error.code === "stream_projection_busy") return conflict(error);
    }
  }

  let projectionReset = false;
  if (!projectionLease && mayRecover) {
    let settledRunId: string | undefined;
    // A different Web instance may already have a usable projection.
    if (chat?.activeRun?.runId !== runId || chat.activeRun.nextEventIndex == null) {
      const deadline = AbortSignal.timeout(WEB_SESSION_READ_TIMEOUT_MS);
      const signal = request.signal ? AbortSignal.any([request.signal, deadline]) : deadline;
      try {
        ({ chat, settledRunId } = await getChatHydratedSnapshot(ownerUserId, chatId, runtime, signal));
        signal.throwIfAborted();
      } catch (error) {
        const cause = error instanceof Error ? error.cause ?? error : error;
        const upstream = cause instanceof AstraApiError ? cause : undefined;
        const diagnostics = { http_status: upstream?.status, error_code: upstream?.code, request_id: upstream?.requestId };
        if (!request.signal?.aborted) {
          console.warn("astra_web_stream_projection_recovery_failed", { chat_id: chatId, run_id: runId, ...diagnostics });
        }
        return NextResponse.json({ error: "The run projection could not be recovered.",
          code: "stream_observation_interrupted", ...diagnostics }, { status: deadline.aborted ? 504 : 502 });
      }
    }
    if (!chat) return missing();
    if (chat.session?.backendSessionId !== expectedSessionId) return conflict();
    if (settledRunId === runId && !chat.activeRun && !chat.pendingTurn) {
      return NextResponse.json({ type: "chat_run_settled", runId, chat } satisfies SettledChatRun);
    }
    const active = chat.activeRun;
    if (active?.runId !== runId || !active.assistantMessageId || active.nextEventIndex == null) return conflict();
    assistantMessageId = active.assistantMessageId;
    try {
      projectionLease = claim(chat, assistantMessageId, active.nextEventIndex);
      projectionReset = true;
    } catch (error) {
      if (!(error instanceof ChatStreamProjectionError)) throw error;
      return conflict(error);
    }
  }
  if (!chat) return missing();
  if (!assistantMessageId || (!replayOnly && !projectionLease)) return conflict();

  const sessionId = chat.session?.backendSessionId ?? chat.chat.id;
  const resumeIndex = projectionLease?.projection.state.nextEventIndex ?? lastIndex;
  const backendStreamPath = `${chatRunStreamPath(runId)}${buildQueryString({
    ...(resumeIndex === null ? {} : { last_index: resumeIndex }),
    ...(replayOnly ? { replay_only: "true" } : {}),
  })}`;

  return proxyRunStream({
    prepareBackendRequest: async (_emit, signal, captureArtifactBaseline) => {
      if (!replayOnly) await captureArtifactBaseline();
      return [backendStreamPath, {
        method: "GET",
        auth: "required",
        operation: `stream existing web run ${runId}`,
        signal,
      }];
    },
    backendAbortController,
    ownerUserId,
    chatId: chat.chat.id,
    sessionId,
    runtime,
    assistantMessageId,
    replayOnly,
    replayFromOrigin: lastIndex === null || lastIndex === 0,
    projectionLease,
    projectionReset,
  });
}
