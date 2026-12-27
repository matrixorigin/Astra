"use client";

import { useRouter } from "next/navigation";
import { emitChatLifecycleChange } from "@/lib/chat-lifecycle-events";
import { appendExplainFact, markExplainGap, beginExplainRepair, finishExplainRepair } from "@/lib/explain-analyze-observation";
import {
  useCallback,
  useLayoutEffect,
  useRef,
  useState,
  type Dispatch,
  type SetStateAction,
} from "react";
import {
  getChat,
  getEdgeStatus,
  getChatWorkSurface,
  getChatWorkSurfaceRun,
  queueChatRunInput,
  respondChatRunApproval,
  resumeChatRun,
  stopChatRun,
  streamChatMessage,
  streamExistingChatRun,
  updateChatModel,
  type PendingRunApproval,
} from "@/lib/api/chats";
import { appendRunFailure } from "@/lib/api/stream-event-helpers";
import { chatRunBinding, sameChatRun, sameRunBinding, mergeStreamRunUpdate, type ChatRunBinding } from "@/lib/api/active-run-merge";
import { createAssistantPatchController } from "@/lib/api/assistant-patch-controller";
import {
  WebApiError,
  isAuthRequiredError,
  isNotFoundError,
  isWebChatNotFoundError,
} from "@/lib/api/errors";
import type {
  ChatDetail,
  ChatMessage,
  ComposerOptions,
  WorkSurfaceRunResponse,
  WorkspaceSelection,
} from "@/lib/api/types";
import {
  applyWorkSurfaceEvent,
  beginWorkSurfaceLoad,
  createEmptyWorkSurface,
  failWorkSurfaceLoad,
  hydrateWorkSurface,
  resetWorkSurfaceForRun,
  type WorkSurfaceEvent,
  type WorkSurfaceResponse as WorkSurfaceProjection,
} from "@/lib/work-surface";
import { useToast } from "@/components/ui/toast";
import { useVisiblePoll } from "@/lib/use-visible-poll";

const STREAM_RECONCILE_INITIAL_DELAY_MS = 3_000;
const STREAM_RECONCILE_INTERVAL_MS = 5_000;
const STOP_RECONCILE_INITIAL_DELAY_MS = 500;
const STOP_RECONCILE_INTERVAL_MS = 1_000;
const STOP_RECONCILE_NOTICE_MS = 15_000;
const STOP_REQUEST_TIMEOUT_MS = 10_000;
const STOP_FAILURE_REFRESH_TIMEOUT_MS = 5_000;
const RUN_ATTACH_MAX_RETRIES = 4;
const ATTACHABLE_RUN_STATUSES = new Set([
  "running",
  "blocked",
  "input-queued",
  "waiting",
  "cancelling",
]);

// Re-exported helpers
export { ATTACHABLE_RUN_STATUSES };

function isAbortError(error: unknown) {
  return error instanceof DOMException && error.name === "AbortError";
}

function isWorkspaceSelectionError(error: unknown): error is WebApiError {
  return (
    error instanceof WebApiError &&
    error.status === 409 &&
    typeof error.code === "string" &&
    error.code.startsWith("workspace_")
  );
}

function hasSettledTurn(detail: ChatDetail, runId: string | null, clientId: string, localId: string) {
  if (detail.activeRun || detail.pendingTurn) return false;
  if (detail.settledRun) {
    if (runId) return detail.settledRun.runId === runId;
    if (detail.settledRun.clientMessageId) return detail.settledRun.clientMessageId === clientId;
  }
  let followsLocalInput = false;
  return detail.messages.some(message => {
    if (message.role === "user") followsLocalInput = message.id === localId;
    return message.role === "assistant" && (message.status === "complete" || message.status === "failed") &&
      (runId && message.runId ? message.runId === runId : followsLocalInput);
  });
}

export function canAttachRunStream(status: string | undefined | null) {
  return status ? ATTACHABLE_RUN_STATUSES.has(status) : false;
}

function stoppedAssistant(message: ChatMessage): ChatMessage {
  return {
    ...message,
    status: "complete",
    content: message.content.trim()
      ? `${message.content}${message.content.endsWith("\n") ? "" : "\n"}\nStopped.`
      : "Stopped.",
    completedAt: new Date().toISOString(),
    reasoningStatus: "complete",
  };
}

function withClientTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
  message: string,
): Promise<T> {
  let timeoutId: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timeoutId = setTimeout(() => reject(new Error(message)), timeoutMs);
  });
  return Promise.race([promise, timeout]).finally(() => {
    if (timeoutId !== undefined) {
      clearTimeout(timeoutId);
    }
  });
}

type StreamBinding = ChatRunBinding & { assistantMessageId: string };
type RunAttachRetry = { binding: ChatRunBinding; attempts: number; timer?: number };

function streamBinding(detail: ChatDetail): StreamBinding | null {
  const binding = chatRunBinding(detail);
  return binding?.assistantMessageId ? { ...binding, assistantMessageId: binding.assistantMessageId } : null;
}

function hasStreamContinuation(run: NonNullable<ChatDetail["activeRun"]>, messages: ChatMessage[]) {
  const { assistantMessageId, nextEventIndex } = run;
  return nextEventIndex != null && Number.isSafeInteger(nextEventIndex) && nextEventIndex >= 0 &&
    !!assistantMessageId && messages.some(message => message.id === assistantMessageId && message.role === "assistant");
}

// A run read can still resolve the transcript after an archive, move or model
// change. Keep metadata committed since the read began, including batched updates.
function mergeRunSnapshot(current: ChatDetail, snapshot: ChatDetail, atRead: ChatDetail["chat"]): ChatDetail {
  if (current.chat.id !== snapshot.chat.id) return current;
  return current.chat === atRead
    ? snapshot
    : { ...snapshot, chat: current.chat, project: current.project };
}

function retainAssistantOutput(current: ChatDetail, recovered: ChatDetail): ChatDetail {
  const previous = current.activeRun;
  const next = recovered.activeRun;
  if (!previous?.assistantMessageId || !next?.assistantMessageId || previous.runId !== next.runId ||
      current.session?.backendSessionId !== recovered.session?.backendSessionId) return recovered;
  const observed = current.messages.find(message => message.id === previous.assistantMessageId && message.role === "assistant");
  if (!observed) return recovered;
  const displayedEventIndex = observed.displayedEventIndex ?? previous.nextEventIndex ?? 0;
  const replaying = (next.nextEventIndex ?? -1) < displayedEventIndex;
  if (!replaying && previous.assistantMessageId === next.assistantMessageId) return recovered;
  return {
    ...recovered,
    messages: recovered.messages.map(message => message.id === next.assistantMessageId && message.role === "assistant" ? {
      ...observed,
      ...message,
      content: replaying ? observed.content : message.content || observed.content,
      reasoning: replaying ? observed.reasoning : message.reasoning || observed.reasoning,
      reasoningStatus: replaying ? observed.reasoningStatus : message.reasoningStatus,
      displayedEventIndex: replaying ? displayedEventIndex : next.nextEventIndex ?? undefined,
      explainAnalyzeRepairToken: message.explainAnalyzeRepairToken,
    } : message),
  };
}

type StopOperation = {
  binding: ChatRunBinding;
  retired: boolean;
  ensureReconciliation: () => void;
  release: () => void;
  retire: () => void;
};

export interface UseStreamLifecycleParams {
  detail: ChatDetail;
  setDetail: Dispatch<SetStateAction<ChatDetail>>;
  isArchived: boolean;
  chatListHref: string;
  workspaceSelection: WorkspaceSelection | null;
  workspaceSelectionExplicit: boolean;
  canStopRun: boolean;
  canResumeRun: boolean;
  runControlBusy: boolean;
  setStartingRun: Dispatch<SetStateAction<boolean>>;
  setQueueingDeferredInput: Dispatch<SetStateAction<boolean>>;
  setResumingRun: Dispatch<SetStateAction<boolean>>;
  setStoppingRun: Dispatch<SetStateAction<boolean>>;
  setWorkSurface: Dispatch<
    SetStateAction<ReturnType<typeof createEmptyWorkSurface>>
  >;
  runAttachRetrySignal: number;
  setRunAttachRetrySignal: Dispatch<SetStateAction<number>>;
  refreshEdgeWorkspaces: () => Promise<void>;
}

export interface UseStreamLifecycleReturn {
  pendingApproval: PendingRunApproval | null;
  approvalResponsePending: boolean;
  respondToApproval: (decision: "allow" | "deny") => Promise<void>;
  startStream: (params: {
    text: string;
    options: ComposerOptions;
    pendingMessageId?: string;
    appendUser: boolean;
  }) => Promise<void>;
  queueDeferredInput: (params: {
    text: string;
    options: ComposerOptions;
  }) => Promise<void>;
  stopActiveRun: () => void;
  resumeActiveRun: () => Promise<void>;
  hydrateWorkSurfaceForChat: (options?: { silent?: boolean }) => Promise<void>;
  loadAgentRunProjection: (runId: string) => Promise<WorkSurfaceRunResponse>;
  handleModelChange: (model: string) => void;
}

export function useStreamLifecycle(
  params: UseStreamLifecycleParams,
): UseStreamLifecycleReturn {
  const router = useRouter();
  const { addToast } = useToast();

  const {
    detail,
    setDetail,
    isArchived,
    chatListHref,
    workspaceSelection,
    workspaceSelectionExplicit,
    canStopRun,
    canResumeRun,
    runControlBusy,
    setStartingRun,
    setResumingRun,
    setStoppingRun,
    setQueueingDeferredInput,
    setWorkSurface,
    runAttachRetrySignal,
    setRunAttachRetrySignal: _setRunAttachRetrySignal,
    refreshEdgeWorkspaces,
  } = params;

  // Refs
  const streamAbortRef = useRef<AbortController | null>(null);
  const attachedRunRef = useRef<StreamBinding | null>(null);
  const attachedRunLeaseRef = useRef(0);
  const autoAttachAttemptedRunRef = useRef<StreamBinding | null>(null);
  const autoAttachRetryRef = useRef<RunAttachRetry | null>(null);
  const clearAutoAttachRetry = useCallback(() => {
    const timer = autoAttachRetryRef.current?.timer;
    if (timer !== undefined) window.clearTimeout(timer);
    autoAttachRetryRef.current = null;
  }, []);
  const reconcileTimerRef = useRef<number | undefined>(undefined);
  const stopReconcile = useCallback(() => {
    if (reconcileTimerRef.current !== undefined) {
      window.clearTimeout(reconcileTimerRef.current);
      reconcileTimerRef.current = undefined;
    }
  }, []);
  const stopOperationRef = useRef<StopOperation | null>(null);
  const runControlMutationRef = useRef(false);
  const modelSavesRef = useRef(new Map<string, {
    confirmedModel: string | null;
    pending: Array<{ model: string }>;
  }>());
  const detailRef = useRef(detail);
  detailRef.current = detail;
  const [pendingApprovals, setPendingApprovals] = useState<PendingRunApproval[]>([]);
  const pendingApproval = pendingApprovals[0] ?? null;
  const [approvalResponsePending, setApprovalResponsePending] = useState(false);
  const approvalVersions = useRef(new Map<string, number>());
  const approvalHydrationVersion = useRef(0);
  const workSurfaceRepairInFlightRef = useRef(false);
  const workSurfaceRepairPendingRef = useRef(false);
  const [workSurfaceRetryScope, setWorkSurfaceRetryScope] = useState<{chatId: string; sessionId: string} | null>(null);
  const markApprovalChange = useCallback((runId: string) => {
    approvalVersions.current.set(runId, (approvalVersions.current.get(runId) ?? 0) + 1);
  }, []);
  const handleApprovalRequired = useCallback((approval: PendingRunApproval) => {
    markApprovalChange(approval.runId);
    if (workSurfaceRepairInFlightRef.current) workSurfaceRepairPendingRef.current = true;
    setPendingApprovals(current => current.some(item =>
      item.runId === approval.runId && item.requestId === approval.requestId,
    ) ? current : [...current, approval]);
  }, [markApprovalChange]);
  const clearPendingInteraction = useCallback((runId: string, requestId: string | null) => {
    markApprovalChange(runId);
    setPendingApprovals(current => current.filter(item =>
      item.runId !== runId || (requestId !== null && item.requestId !== requestId),
    ));
  }, [markApprovalChange]);
  const clearRunApprovals = useCallback(() => {
    approvalHydrationVersion.current += 1;
    setPendingApprovals([]);
  }, []);
  const explainGapRepairRef = useRef(
    new Map<
      string,
      { assistantMessageId: string; nextEventIndex: number; pending: boolean }
    >(),
  );

  // -- Stream signal helpers --
  const nextStreamAbortController = useCallback(() => {
    streamAbortRef.current?.abort();
    attachedRunLeaseRef.current += 1;
    attachedRunRef.current = null;
    const controller = new AbortController();
    streamAbortRef.current = controller;
    return controller;
  }, []);

  const claimAttachedRun = useCallback((binding: StreamBinding) => {
    attachedRunRef.current = binding;
    return attachedRunLeaseRef.current;
  }, []);

  const clearAttachedRun = useCallback((runId?: string, lease?: number) => {
    if (runId && attachedRunRef.current?.runId !== runId) return;
    if (lease !== undefined && attachedRunLeaseRef.current !== lease) return;
    if (lease === undefined) {
      attachedRunLeaseRef.current += 1;
      streamAbortRef.current?.abort();
    }
    attachedRunRef.current = null;
    streamAbortRef.current = null;
  }, []);

  const resetWorkSurfaceRun = useCallback(
    (runId: string | null, sessionId?: string | null) => {
      setWorkSurface((current) =>
        resetWorkSurfaceForRun(current, {
          sessionId:
            sessionId === undefined
              ? (detail.session?.backendSessionId ?? current.sessionId)
              : sessionId,
          runId,
        }),
      );
    },
    [detail.session?.backendSessionId, setWorkSurface],
  );

  const scheduleAutoAttachRetry = useCallback((binding: StreamBinding) => {
    const previous = autoAttachRetryRef.current;
    const retry: RunAttachRetry = previous && sameChatRun(previous.binding, binding)
      ? previous : { binding, attempts: 0 };
    if (retry !== previous) {
      clearAutoAttachRetry();
      autoAttachRetryRef.current = retry;
    }
    if (retry.timer !== undefined) return true;
    if (retry.attempts >= RUN_ATTACH_MAX_RETRIES) return false;
    const delay = Math.min(1_000 * 2 ** retry.attempts, 8_000);
    retry.attempts += 1;
    retry.timer = window.setTimeout(() => {
      retry.timer = undefined;
      if (autoAttachRetryRef.current !== retry || !sameChatRun(chatRunBinding(detailRef.current), retry.binding)) return;
      autoAttachAttemptedRunRef.current = null;
      _setRunAttachRetrySignal(signal => signal + 1);
    }, delay);
    return true;
  }, [_setRunAttachRetrySignal, clearAutoAttachRetry]);

  // -- Hydrate work surface --
  const hydrateWorkSurfaceForChat = useCallback(
    async (options?: { silent?: boolean; isCurrent?: () => boolean }) => {
      const sessionId = detail.session?.backendSessionId ?? null;
      const observedRoot = detail.activeRun?.runId ?? null;
      const observedVersions = new Map(approvalVersions.current);
      const hydrationVersion = ++approvalHydrationVersion.current;
      let retry = false;
      if (!options?.silent) {
        setWorkSurface((current) =>
          beginWorkSurfaceLoad(current, sessionId, current.runId),
        );
      }
      try {
        const response = await getChatWorkSurface(detail.chat.id);
        const complete = response.pendingApprovalsComplete === true && Array.isArray(response.pendingApprovals);
        const matchesScope = () => (
          (!options?.isCurrent || options.isCurrent()) &&
          hydrationVersion === approvalHydrationVersion.current &&
          detailRef.current.chat.id === detail.chat.id &&
          (detailRef.current.activeRun?.runId ?? null) === observedRoot &&
          (!observedRoot || observedRoot === response.runId) &&
          detailRef.current.session?.backendSessionId === response.sessionId
        );
        retry = Boolean(sessionId && (observedRoot || response.runId || response.warnings?.length) &&
          (!complete || !matchesScope()));
        if (matchesScope()) {
          const approvals = Array.isArray(response.pendingApprovals) ? response.pendingApprovals : [];
          setPendingApprovals(current => {
            if (!matchesScope()) return current;
            const unchanged = (runId: string) => (approvalVersions.current.get(runId) ?? 0) ===
              (observedVersions.get(runId) ?? 0);
            const next = complete
              ? current.filter(item => !unchanged(item.runId) ||
                  approvals.some(approval =>
                    approval.runId === item.runId && approval.requestId === item.requestId))
              : [...current];
            for (const approval of approvals) {
              if (!unchanged(approval.runId)) continue;
              if (!next.some(item => item.runId === approval.runId && item.requestId === approval.requestId)) {
                next.push(approval);
              }
            }
            return next;
          });
        }
        setWorkSurface((current) =>
          !matchesScope() ? current : hydrateWorkSurface(
            current,
            response as unknown as WorkSurfaceProjection,
          ),
        );
      } catch (error) {
        retry = Boolean(sessionId);
        setWorkSurface((current) =>
          hydrationVersion !== approvalHydrationVersion.current ||
          (options?.isCurrent && !options.isCurrent()) ||
          detailRef.current.chat.id !== detail.chat.id ||
          (detailRef.current.activeRun?.runId ?? null) !== observedRoot ||
          (detailRef.current.session?.backendSessionId ?? null) !== sessionId
            ? current : failWorkSurfaceLoad(
            current,
            error instanceof Error
              ? error.message
              : "Failed to load activity.",
          ),
        );
      } finally {
        if (hydrationVersion === approvalHydrationVersion.current &&
            (!options?.isCurrent || options.isCurrent()) &&
            detailRef.current.chat.id === detail.chat.id &&
            (detailRef.current.activeRun?.runId ?? null) === observedRoot &&
            detailRef.current.session?.backendSessionId === sessionId) {
          setWorkSurfaceRetryScope(retry && sessionId ? {chatId: detail.chat.id, sessionId} : null);
        }
      }
    },
    [detail.chat.id, detail.session?.backendSessionId, detail.activeRun?.runId, setWorkSurface],
  );
  useVisiblePoll({
    enabled: workSurfaceRetryScope?.chatId === detail.chat.id &&
      workSurfaceRetryScope?.sessionId === detail.session?.backendSessionId,
    intervalMs: 2_000,
    maximumIntervalMs: 30_000,
    refresh: async () => {
      await hydrateWorkSurfaceForChat({ silent: true });
      return false;
    },
  });

  const repairWorkSurfaceFromDurable = useCallback(() => {
    if (workSurfaceRepairInFlightRef.current) {
      workSurfaceRepairPendingRef.current = true;
      return;
    }
    workSurfaceRepairInFlightRef.current = true;
    void (async () => {
      try {
        do {
          workSurfaceRepairPendingRef.current = false;
          await hydrateWorkSurfaceForChat({ silent: true });
        } while (workSurfaceRepairPendingRef.current);
      } finally {
        workSurfaceRepairInFlightRef.current = false;
      }
    })();
  }, [hydrateWorkSurfaceForChat]);

  const reconcileRunApprovals = useCallback((status: string, cancellationOrigin?: string) => {
    if (status === "completed" || (status === "cancelled" && cancellationOrigin === "user")) clearRunApprovals();
    else if (status === "failed" || status === "cancelled") repairWorkSurfaceFromDurable();
  }, [clearRunApprovals, repairWorkSurfaceFromDurable]);

  const applyWorkSurfaceStreamEvent = useCallback(
    (event: WorkSurfaceEvent) => {
      setWorkSurface((current) => applyWorkSurfaceEvent(current, event));
      if (
        event.type === "stream_gap" &&
        event.explain_analyze_recovered !== true
      ) {
        setDetail((current) => {
          const activeAssistantId =
            current.activeRun?.runId === event.run_id
              ? current.activeRun.assistantMessageId
              : undefined;
          const fallbackAssistantId = [...current.messages]
            .reverse()
            .find((message) => message.role === "assistant" && message.status === "streaming")
            ?.id;
          const targetId = activeAssistantId ?? fallbackAssistantId;
          if (!targetId) return current;
          return {
            ...current,
            messages: current.messages.map((message) =>
              message.id === targetId
                ? markExplainGap(message, event.explain_analyze_recovered === false)
                : message,
            ),
          };
        });
      }
      if (event.type === "agent_live_gap" || event.type === "stream_gap") {
        repairWorkSurfaceFromDurable();
      }
    },
    [repairWorkSurfaceFromDurable, setDetail, setWorkSurface],
  );

  const applyArtifactPublication = useCallback(
    (assistantMessageId: string, event: import("@astra/sdk").ArtifactPublicationV1, updateDetail = setDetail) => {
      updateDetail((current) => ({ ...current, messages: current.messages.map((message) =>
        message.id === assistantMessageId ? { ...message, artifactPublication: event } : message) }));
    }, [setDetail],
  );

  const applyExplainAnalyzeEvent = useCallback(
    (assistantMessageId: string, event: import("@astra/sdk").ExplainAnalyzeEventV1, updateDetail = setDetail) => {
      updateDetail((current) => ({
        ...current,
        messages: current.messages.map((message) => {
          if (message.id !== assistantMessageId) return message;
          return appendExplainFact(message, event);
        }),
      }));
    },
    [setDetail],
  );

  const markExplainAnalyzeInvalid = useCallback((assistantMessageId: string, updateDetail = setDetail) => {
    updateDetail((current) => ({ ...current, messages: current.messages.map((message) =>
      message.id === assistantMessageId ? markExplainGap(message, true) : message,
    ) }));
  }, [setDetail]);

  const repairExplainAnalyzeFromDurable = useCallback(
    (
      assistantMessageId: string,
      runId: string,
      nextEventIndex: number,
    ) => {
      const existing = explainGapRepairRef.current.get(runId);
      if (existing) {
        existing.assistantMessageId = assistantMessageId;
        existing.nextEventIndex = Math.min(existing.nextEventIndex, nextEventIndex);
        existing.pending = true;
        return;
      }

      const repair = { assistantMessageId, nextEventIndex, pending: false };
      explainGapRepairRef.current.set(runId, repair);
      void (async () => {
        let unrepairedGap = false;
        try {
          do {
            repair.pending = false;
            let pageHasUnrepairedGap = false;
            let sawExplainFact = false;
            const repairToken = crypto.randomUUID();
            setDetail((current) => ({ ...current, messages: current.messages.map((message) =>
              message.id === repair.assistantMessageId ? beginExplainRepair(message, repairToken) : message) }));
            await streamExistingChatRun(
              detail.chat.id,
              runId,
              {
                onArtifactPublication: (event) => applyArtifactPublication(repair.assistantMessageId, event),
                onExplainAnalyzeEvent: (event) => {
                  sawExplainFact = true;
                  applyExplainAnalyzeEvent(repair.assistantMessageId, event);
                },
                onExplainAnalyzeInvalid: () => { pageHasUnrepairedGap = true; markExplainAnalyzeInvalid(repair.assistantMessageId); },
                onWorkSurfaceEvent: (event) => {
                  if (
                    event.type === "stream_gap" &&
                    event.explain_analyze_recovered === false
                  ) {
                    pageHasUnrepairedGap = true;
                    markExplainAnalyzeInvalid(repair.assistantMessageId);
                  }
                },
              },
              {
                assistantMessageId: repair.assistantMessageId,
                // Repair all outstanding delivery gaps for this message. A
                // suffix alone cannot prove earlier missing facts were restored.
                nextEventIndex: 0,
                replayOnly: true,
              },
            );
            unrepairedGap ||= pageHasUnrepairedGap;
            if (sawExplainFact && !unrepairedGap) {
              setDetail((current) => ({ ...current, messages: current.messages.map((message) =>
                message.id === repair.assistantMessageId ? finishExplainRepair(message, repairToken) : message) }));
            }
          } while (repair.pending);

        } catch {
          setDetail((current) => ({
            ...current,
            messages: current.messages.map((message) =>
              message.id === repair.assistantMessageId
                ? markExplainGap(message)
                : message,
            ),
          }));
        } finally {
          explainGapRepairRef.current.delete(runId);
        }
      })();
    },
    [applyArtifactPublication, applyExplainAnalyzeEvent, markExplainAnalyzeInvalid, detail.chat.id, setDetail],
  );

  const loadAgentRunProjection = useCallback(
    (runId: string) => getChatWorkSurfaceRun(detail.chat.id, runId),
    [detail.chat.id],
  );

  // -- Attach existing run stream --
  const handleProjectionFailure = useCallback((
    error: unknown,
    assistantMessageId: string,
    assistantPatcher: ReturnType<typeof createAssistantPatchController>,
    updateDetail = setDetail,
  ): boolean => {
    if (!(error instanceof WebApiError)) return false;
    if (error.code === "stream_projection_busy" || error.code === "stream_continuation_unavailable") {
      assistantPatcher.flushNow();
      addToast(error.detail, "error");
      return true;
    }
    if (error.code !== "canonical_persistence_failed") return false;
    // The HTTP stream reached the runtime. Keep admitted output, including a
    // pending animation-frame patch, instead of treating this as reconnect failure.
    assistantPatcher.flushNow();
    updateDetail((current) => ({
      ...current,
      activeRun: current.activeRun?.assistantMessageId === assistantMessageId ? undefined : current.activeRun,
      messages: current.messages.map((message) => {
        if (message.id !== assistantMessageId) return message;
        const content = appendRunFailure(message.content, error.detail);
        return {
          ...message,
          content,
          completedAt: new Date().toISOString(),
          status: "failed",
          reasoningStatus: undefined,
        };
      }),
    }));
    return true;
  }, [setDetail, addToast]);

  const attachExistingRunStream = useCallback((binding: StreamBinding, nextEventIndex: number) => {
    const { chatId, runId, sessionId } = binding;
    const controller = nextStreamAbortController();
    const signal = controller.signal;
    const lease = claimAttachedRun(binding);
    let receiving = true;
    let activeBinding = binding;
    const chatAtAttach = detailRef.current.chat;
    const displayed = detailRef.current.messages.find(message => message.id === binding.assistantMessageId);
    const displayedEventIndex = displayed?.displayedEventIndex ?? nextEventIndex;
    let streamCursor = nextEventIndex;
    const ownsSelection = (current: ChatDetail) => {
      if (attachedRunLeaseRef.current !== lease) return false;
      const selected = streamBinding(current);
      return sameRunBinding(selected, activeBinding) || sameRunBinding(selected, binding);
    };
    const canReceive = () => receiving && !signal.aborted && ownsSelection(detailRef.current);
    // React may execute an update after a replacement was queued in the same batch.
    // EOF closes callbacks, but already-queued updates retain their valid lease.
    const updateDetail: Dispatch<SetStateAction<ChatDetail>> = update => setDetail(current =>
      ownsSelection(current)
        ? typeof update === "function" ? update(current) : update
        : current);
    const assistantPatcher = createAssistantPatchController({
      setDetail: updateDetail, getAssistantId: () => activeBinding.assistantMessageId,
    });
    const patchOutput = (patch: Partial<ChatMessage>) => {
      if (canReceive() && streamCursor >= displayedEventIndex) {
        assistantPatcher.patchBatched({ ...patch, displayedEventIndex: streamCursor });
      }
    };
    const abort = () => { receiving = false; assistantPatcher.cancel(); };
    signal.addEventListener("abort", abort, { once: true });
    resetWorkSurfaceRun(runId);
    const settleMessage = (content: string, paused = false) => {
      assistantPatcher.flushNow();
      const { assistantMessageId } = activeBinding;
      updateDetail(current => ({
        ...current,
        activeRun: paused ? current.activeRun : undefined,
        messages: current.messages.map(message => message.id === assistantMessageId ? {
          ...message,
          ...(content ? { content } : {}),
          completedAt: new Date().toISOString(),
          reasoningStatus: "complete",
          status: "complete",
        } : message),
      }));
    };
    // Immediate layout cleanup (including StrictMode) invalidates this admission.
    void Promise.resolve().then(async () => {
      if (!canReceive()) return;
      await streamExistingChatRun(chatId, runId, {
        signal,
        onChatSettled: settled => {
          if (!canReceive() || settled.chat?.id !== chatId) return false;
          updateDetail(current => mergeRunSnapshot(current, settled, chatAtAttach));
          clearRunApprovals();
          return true;
        },
        onStreamCursor: cursor => { streamCursor = cursor; },
        onProjectionReset: initialization => {
          if (!canReceive()) return false;
          const previous = activeBinding;
          const assistantMessageId = initialization.assistant_message_id;
          if (assistantMessageId !== previous.assistantMessageId &&
              detailRef.current.messages.some(message => message.id === assistantMessageId)) return false;
          activeBinding = { ...binding, assistantMessageId };
          claimAttachedRun(activeBinding);
          if (sameRunBinding(autoAttachAttemptedRunRef.current, previous)) {
            autoAttachAttemptedRunRef.current = activeBinding;
          }
          updateDetail(current => sameRunBinding(streamBinding(current), previous) ? {
            ...current,
            activeRun: { ...current.activeRun!, assistantMessageId, nextEventIndex: initialization.state.nextEventIndex ?? 0 },
            messages: current.messages.map(message => message.id === previous.assistantMessageId ? {
              ...message, id: assistantMessageId, displayedEventIndex, explainAnalyzeRepairToken: undefined,
            } : message),
          } : current);
          return true;
        },
        onWorkSurfaceEvent: event => {
          if (canReceive()) applyWorkSurfaceStreamEvent(event);
        },
        onWarning: message => {
          if (canReceive()) addToast(message, "warning");
        },
        onArtifactPublication: event => {
          if (canReceive()) applyArtifactPublication(activeBinding.assistantMessageId, event, updateDetail);
        },
        onExplainAnalyzeEvent: event => {
          if (canReceive()) applyExplainAnalyzeEvent(activeBinding.assistantMessageId, event, updateDetail);
        },
        onExplainAnalyzeInvalid: () => {
          if (canReceive()) markExplainAnalyzeInvalid(activeBinding.assistantMessageId, updateDetail);
        },
        onStreamGap: gap => {
          if (canReceive()) repairExplainAnalyzeFromDurable(activeBinding.assistantMessageId, gap.runId, gap.nextEventIndex);
        },
        onApprovalRequired: approval => {
          if (canReceive()) handleApprovalRequired(approval);
        },
        onInteractionResolved: (runId, requestId) => {
          if (canReceive()) clearPendingInteraction(runId, requestId);
        },
        onRunUpdated: run => {
          const { assistantMessageId } = activeBinding;
          if (canReceive()) updateDetail(current => ({
            ...current,
            activeRun: mergeStreamRunUpdate({ ...run, assistantMessageId }, current.activeRun),
          }));
        },
        onRunFinished: run => {
          if (canReceive()) {
            reconcileRunApprovals(run.status, run.cancellationOrigin);
            assistantPatcher.patchNow({ contextNotSaved: run.contextNotSaved });
            setStoppingRun(false);
          }
        },
        onReasoning: reasoning => patchOutput({ reasoning, reasoningStatus: "streaming", status: "streaming" }),
        onReasoningDone: reasoning => patchOutput({ reasoning, reasoningStatus: "complete", status: "streaming" }),
        onText: content => patchOutput({ content, status: "streaming" }),
        onArtifacts: artifacts => {
          if (canReceive()) assistantPatcher.patchBatched({ artifacts });
        },
        onDone: content => {
          if (canReceive()) settleMessage(content || "Astra completed the run without returning visible text.");
        },
        onCancelled: content => {
          if (canReceive()) settleMessage(content || "Stopped.");
        },
        onPaused: content => {
          if (canReceive()) settleMessage(content, true);
        },
      }, { assistantMessageId: binding.assistantMessageId, nextEventIndex, sessionId });
    }).catch(async (error: unknown) => {
      if (!canReceive() || isAbortError(error)) return;
      if (isAuthRequiredError(error)) {
        router.push(`/login?next=${encodeURIComponent(`/chats/${chatId}`)}`);
        return;
      }
      if (isWebChatNotFoundError(error)) {
        router.replace(chatListHref);
        return;
      }
      if (error instanceof WebApiError && error.code === "stream_projection_busy" && scheduleAutoAttachRetry(activeBinding)) {
        assistantPatcher.flushNow();
        return;
      }
      if (handleProjectionFailure(error, activeBinding.assistantMessageId, assistantPatcher, updateDetail)) return;
      assistantPatcher.flushNow();
      const chatAtRead = detailRef.current.chat;
      const refreshed = error instanceof WebApiError && error.phase === "conversation"
        ? null : await getChat(chatId, signal).catch(() => null);
      if (!canReceive()) return;
      const scheduled = scheduleAutoAttachRetry(activeBinding);
      if (refreshed) {
        updateDetail(current => mergeRunSnapshot(current, retainAssistantOutput(current, refreshed), chatAtRead));
      }
      if (!scheduled) {
        addToast(error instanceof Error ? error.message : "The active run stream could not be reconnected.", "warning");
      }
    }).finally(() => {
      receiving = false;
      signal.removeEventListener("abort", abort);
      const retry = autoAttachRetryRef.current;
      const reattach = attachedRunLeaseRef.current === lease && !autoAttachAttemptedRunRef.current
        && retry?.attempts === RUN_ATTACH_MAX_RETRIES && retry.timer === undefined
        && sameChatRun(retry.binding, activeBinding);
      clearAttachedRun(runId, lease);
      assistantPatcher.cancel();
      if (reattach) _setRunAttachRetrySignal(value => value + 1);
    });
  }, [nextStreamAbortController, claimAttachedRun, setDetail, resetWorkSurfaceRun,
    applyWorkSurfaceStreamEvent, applyArtifactPublication, applyExplainAnalyzeEvent, markExplainAnalyzeInvalid,
    addToast, repairExplainAnalyzeFromDurable, handleApprovalRequired,
    clearPendingInteraction, reconcileRunApprovals, clearRunApprovals, setStoppingRun, router, chatListHref, handleProjectionFailure,
    scheduleAutoAttachRetry, clearAttachedRun, _setRunAttachRetrySignal]);

  useLayoutEffect(() => {
    const reconnect = () => {
      const retry = autoAttachRetryRef.current;
      if (retry?.attempts !== RUN_ATTACH_MAX_RETRIES || retry.timer !== undefined ||
          !sameChatRun(autoAttachAttemptedRunRef.current, retry.binding) ||
          !sameChatRun(chatRunBinding(detailRef.current), retry.binding)) return;
      // Release one observation after connectivity returns. A reader still
      // unwinding its last failure hands admission back in its cleanup.
      autoAttachAttemptedRunRef.current = null;
      if (!attachedRunRef.current) _setRunAttachRetrySignal(value => value + 1);
    };
    window.addEventListener("online", reconnect);
    return () => window.removeEventListener("online", reconnect);
  }, [_setRunAttachRetrySignal]);

  // One committed selection owns live GET admission. Cursor/status progress does
  // not replace an existing transport; a different message/session/root does.
  useLayoutEffect(() => {
    const binding = streamBinding(detail);
    const selectedRun = binding ?? chatRunBinding(detail);
    const hasAssistant = !!binding && detail.messages.some(message =>
      message.id === binding.assistantMessageId && message.role === "assistant");
    if (attachedRunRef.current && (!sameRunBinding(attachedRunRef.current, binding) || !hasAssistant)) clearAttachedRun();
    if (!sameChatRun(autoAttachAttemptedRunRef.current, selectedRun)) autoAttachAttemptedRunRef.current = null;
    const previousRetry = autoAttachRetryRef.current;
    if (previousRetry && !sameChatRun(previousRetry.binding, selectedRun)) clearAutoAttachRetry();
    const stop = stopOperationRef.current;
    if (stop && (!sameRunBinding(chatRunBinding(detail), stop.binding) || !canAttachRunStream(detail.activeRun?.status))) {
      stop.retire();
    } else if (stop && detail.activeRun?.status === "cancelling") {
      if (!runControlBusy) stop.ensureReconciliation();
      return;
    }
    if (!canAttachRunStream(detail.activeRun?.status)) {
      autoAttachAttemptedRunRef.current = null;
      clearAutoAttachRetry();
      return;
    }
    if (isArchived || detail.pendingTurn || runControlBusy || !detail.session?.backendSessionId || !binding ||
      sameRunBinding(attachedRunRef.current, binding) ||
      !Number.isSafeInteger(detail.activeRun?.nextEventIndex) || detail.activeRun!.nextEventIndex! < 0 ||
      !hasAssistant) return;
    const attempted = sameRunBinding(autoAttachAttemptedRunRef.current, binding);
    if (stop && !stop.retired && sameRunBinding(stop.binding, binding) && detail.activeRun?.status !== "cancelling") {
      // Recovery follows committed selection, including a late cancellation
      // rejection. Hand off once; normal observation owns all later retries.
      stop.retire();
      if (attempted) scheduleAutoAttachRetry(binding);
    }
    const retry = autoAttachRetryRef.current;
    if (attempted || retry?.timer !== undefined ||
        (retry && retry.attempts >= RUN_ATTACH_MAX_RETRIES && autoAttachAttemptedRunRef.current)) return;
    autoAttachAttemptedRunRef.current = binding;
    attachExistingRunStream(binding, detail.activeRun!.nextEventIndex!);
  }, [detail, isArchived, runControlBusy, runAttachRetrySignal, attachExistingRunStream,
    clearAttachedRun, clearAutoAttachRetry, scheduleAutoAttachRetry]);

  // -- Start new stream --
  const startStream = useCallback(
    async ({
      text,
      options,
      pendingMessageId,
      appendUser,
    }: {
      text: string;
      options: ComposerOptions;
      pendingMessageId?: string;
      appendUser: boolean;
    }) => {
      if (detail.chat.archivedAt) {
        return;
      }

      const timestamp = new Date().toISOString();
      const assistantId = crypto.randomUUID();
      let currentAssistantId = assistantId;
      let currentUserId = pendingMessageId ?? crypto.randomUUID();
      const userMessage: ChatMessage = {
        id: currentUserId,
        role: "user",
        content: text,
        activeSkills: options.activeSkills,
        activeTools: options.activeTools,
        createdAt: timestamp,
        status: "complete",
      };
      const assistantMessage: ChatMessage = {
        id: assistantId,
        role: "assistant",
        content: "",
        createdAt: timestamp,
        status: "streaming",
        reasoning: "",
        reasoningStatus: "streaming",
      };

      const controller = nextStreamAbortController();
      const signal = controller.signal;
      const creationLease = attachedRunLeaseRef.current;
      let streamRunId: string | null = null;
      let streamRunLease: number | null = null;
      let streamSessionId = detail.session?.backendSessionId ?? null;
      let streamCursor: number | undefined;
      const canReceive = () => !signal.aborted && attachedRunLeaseRef.current === creationLease;
      const updateDetail: Dispatch<SetStateAction<ChatDetail>> = update => setDetail(current => {
        if (attachedRunLeaseRef.current !== creationLease || current.chat.id !== detail.chat.id ||
          streamRunId && current.activeRun && (current.activeRun.runId !== streamRunId ||
            current.activeRun.assistantMessageId !== currentAssistantId)) return current;
        return typeof update === "function" ? update(current) : update;
      });
      const assistantPatcher = createAssistantPatchController({
        setDetail: updateDetail,
        getAssistantId: () => currentAssistantId,
      });
      const sameConversation = (snapshot: ChatDetail, current: ChatDetail) => {
        const sessionId = snapshot.session?.backendSessionId;
        return snapshot.chat.id === detail.chat.id && current.chat.id === detail.chat.id &&
          (!streamSessionId || sessionId === streamSessionId) &&
          (!current.session?.backendSessionId || sessionId === current.session.backendSessionId);
      };
      let pendingRead: { chat: ChatDetail["chat"]; result: Promise<ChatDetail> } | undefined;
      const readCurrentChat = () => pendingRead ??= {
        chat: detailRef.current.chat,
        result: getChat(detail.chat.id, signal).finally(() => { pendingRead = undefined; }),
      };
      if (pendingMessageId) {
        const reconcile = async () => {
          if (!canReceive()) return;
          const timer = reconcileTimerRef.current;
          const read = readCurrentChat();
          const refreshed = await read.result.catch(() => null);
          if (!canReceive() || reconcileTimerRef.current !== timer) return;
          if (refreshed && sameConversation(refreshed, detailRef.current) &&
              hasSettledTurn(refreshed, streamRunId, userMessage.id, currentUserId)) {
            stopReconcile();
            setStartingRun(false);
            setStoppingRun(false);
            updateDetail(current => sameConversation(refreshed, current)
              ? mergeRunSnapshot(current, refreshed, read.chat) : current);
            controller.abort();
          } else {
            reconcileTimerRef.current = window.setTimeout(reconcile, STREAM_RECONCILE_INTERVAL_MS);
          }
        };
        reconcileTimerRef.current = window.setTimeout(reconcile, STREAM_RECONCILE_INITIAL_DELAY_MS);
      }

      setStartingRun(true);
      updateDetail((current) => ({
        ...current,
        chat: {
          ...current.chat,
          model: options.model,
        },
        pendingTurn: pendingMessageId ? undefined : current.pendingTurn,
        messages: appendUser
          ? [...current.messages, userMessage, assistantMessage]
          : [...current.messages, assistantMessage],
      }));
      const streamPayload = {
        content: text,
        options,
        ...(pendingMessageId ? { pendingMessageId } : { clientMessageId: userMessage.id }),
        ...(workspaceSelectionExplicit && workspaceSelection
          ? { workspace: workspaceSelection }
          : {}),
      };
      try {
        await streamChatMessage(detail.chat.id, streamPayload, {
          signal,
          onStreamCursor: cursor => { streamCursor = cursor; },
          onWorkSurfaceEvent: event => { if (canReceive()) applyWorkSurfaceStreamEvent(event); },
          onWarning: message => { if (canReceive()) addToast(message, "warning"); },
          onArtifactPublication: event => { if (canReceive()) applyArtifactPublication(currentAssistantId, event, updateDetail); },
          onExplainAnalyzeEvent: event => { if (canReceive()) applyExplainAnalyzeEvent(currentAssistantId, event, updateDetail); },
          onExplainAnalyzeInvalid: () => { if (canReceive()) markExplainAnalyzeInvalid(currentAssistantId, updateDetail); },
          onStreamGap: gap => {
            if (canReceive()) repairExplainAnalyzeFromDurable(currentAssistantId, gap.runId, gap.nextEventIndex);
          },
          onApprovalRequired: approval => { if (canReceive()) handleApprovalRequired(approval); },
          onInteractionResolved: (runId, requestId) => { if (canReceive()) clearPendingInteraction(runId, requestId); },
          onLocalMessages: ({
            userMessage: localUserMessage,
            assistantMessage: localAssistantMessage,
          }) => {
            if (!canReceive()) return;
            const previousAssistantId = currentAssistantId;
            const previousUserId = currentUserId;
            currentAssistantId = localAssistantMessage.id;
            currentUserId = localUserMessage.id;
            updateDetail((current) => {
              let sawAssistant = false;
              let sawUser = false;
              const messages = current.messages.flatMap((message) => {
                if (
                  message.id === previousUserId ||
                  message.id === localUserMessage.id
                ) {
                  if (sawUser) {
                    return [];
                  }
                  sawUser = true;
                  return [localUserMessage];
                }
                if (
                  message.id === previousAssistantId ||
                  message.id === localAssistantMessage.id
                ) {
                  if (sawAssistant) {
                    return [];
                  }
                  sawAssistant = true;
                  return [localAssistantMessage];
                }
                return [message];
              });
              if (!sawUser && appendUser) {
                messages.push(localUserMessage);
              }
              if (!sawAssistant) {
                messages.push(localAssistantMessage);
              }
              return {
                ...current,
                pendingTurn: pendingMessageId ? undefined : current.pendingTurn,
                messages,
              };
            });
          },
          onRunStarted: (runId) => {
            if (!canReceive()) return;
            if (detailRef.current.activeRun?.runId !== runId) clearRunApprovals();
            streamRunId = runId;
            streamRunLease = claimAttachedRun({ chatId: detail.chat.id, sessionId: streamSessionId ?? detail.session?.backendSessionId ?? detail.chat.id,
              runId, assistantMessageId: currentAssistantId });
            resetWorkSurfaceRun(runId);
            setStartingRun(false);
            updateDetail((current) => ({
              ...current,
              activeRun: {
                runId,
                status: "running",
                waitingFor: null,
                assistantMessageId: currentAssistantId,
                nextEventIndex: null,
              },
            }));
          },
          onSessionBound: ({ chatId, sessionId }) => {
            if (!canReceive()) return;
            const firstBinding = streamSessionId === null && chatId === detail.chat.id;
            streamSessionId = sessionId;
            if (streamRunLease !== null && attachedRunLeaseRef.current === streamRunLease && attachedRunRef.current) {
              attachedRunRef.current = { ...attachedRunRef.current, sessionId };
            }
            setWorkSurface((current) => ({
              ...resetWorkSurfaceForRun(current, {
                sessionId,
                runId: current.runId,
              }),
              error: null,
            }));
            updateDetail((current) => ({
              ...current,
              session: {
                chatId: current.session?.chatId ?? current.chat.id,
                backendSessionId: sessionId,
                persisted: true,
                messageCount: current.messages.length,
              },
            }));
            if (firstBinding) emitChatLifecycleChange({ action: "create", chatId });
          },
          onRunUpdated: (run) => {
            if (!canReceive()) return;
            updateDetail((current) => ({
              ...current,
              activeRun: mergeStreamRunUpdate(
                { ...run, assistantMessageId: currentAssistantId },
                current.activeRun,
              ),
            }));
          },
          onRunFinished: run => {
            if (!canReceive()) return;
            reconcileRunApprovals(run.status, run.cancellationOrigin);
            assistantPatcher.patchNow({ contextNotSaved: run.contextNotSaved });
            setStoppingRun(false);
            setStartingRun(false);
          },
          onReasoning: (reasoning) => {
            if (!canReceive()) return;
            assistantPatcher.patchBatched({
              reasoning,
              reasoningStatus: "streaming",
              status: "streaming",
              displayedEventIndex: streamCursor,
            });
          },
          onReasoningDone: (reasoning) => {
            if (!canReceive()) return;
            assistantPatcher.patchBatched({
              reasoning,
              reasoningStatus: "complete",
              status: "streaming",
              displayedEventIndex: streamCursor,
            });
          },
          onText: (content) => {
            if (!canReceive()) return;
            assistantPatcher.patchBatched({ content, status: "streaming", displayedEventIndex: streamCursor });
          },
          onArtifacts: (artifacts) => {
            if (!canReceive()) return;
            assistantPatcher.patchBatched({ artifacts });
          },
          onDone: (content) => {
            if (!canReceive()) return;
            assistantPatcher.flushNow();
            setStartingRun(false);
            updateDetail((current) =>
              streamRunId && current.activeRun?.runId === streamRunId
                ? {
                    ...current,
                    activeRun: undefined,
                  }
                : current,
            );
            assistantPatcher.patchNow({
              content:
                content ||
                "Astra completed the run without returning visible text.",
              completedAt: new Date().toISOString(),
              reasoningStatus: "complete",
              status: "complete",
            });
          },
          onCancelled: (content) => {
            if (!canReceive()) return;
            assistantPatcher.flushNow();
            setStoppingRun(false);
            setStartingRun(false);
            updateDetail((current) =>
              streamRunId && current.activeRun?.runId === streamRunId
                ? {
                    ...current,
                    activeRun: undefined,
                  }
                : current,
            );
            assistantPatcher.patchNow({
              content: content || "Stopped.",
              completedAt: new Date().toISOString(),
              reasoningStatus: "complete",
              status: "complete",
            });
          },
          onPaused: (content) => {
            if (!canReceive()) return;
            assistantPatcher.flushNow();
            assistantPatcher.patchNow({
              ...(content ? { content } : {}),
              completedAt: new Date().toISOString(),
              reasoningStatus: "complete",
              status: "complete",
            });
          },
        });
      } catch (error) {
        if (!canReceive() || isAbortError(error)) {
          return;
        }
        if (isAuthRequiredError(error)) {
          router.push(
            `/login?next=${encodeURIComponent(`/chats/${detail.chat.id}`)}`,
          );
          return;
        }
        if (isWebChatNotFoundError(error)) {
          const targetAssistantId = currentAssistantId;
          const targetUserId = currentUserId;
          updateDetail((current) => ({
            ...current,
            messages: current.messages.filter(
              (message) =>
                message.id !== targetAssistantId &&
                (!appendUser || message.id !== targetUserId),
            ),
          }));
          router.replace(chatListHref);
          return;
        }
        if (error instanceof WebApiError && error.code === "stream_observation_interrupted") {
          assistantPatcher.flushNow();
          stopReconcile();
          const reusedRead = pendingRead !== undefined;
          const coversStream = (snapshot: ChatDetail, current: ChatDetail) => {
            if (!sameConversation(snapshot, current)) return false;
            const run = snapshot.activeRun;
            if (!run) return hasSettledTurn(snapshot, streamRunId, userMessage.id, currentUserId);
            const binding = streamBinding(snapshot);
            const cursor = run.nextEventIndex;
            const expectedRun = streamRunId ?? current.activeRun?.runId;
            if (!binding || cursor == null || !Number.isSafeInteger(cursor) || cursor < 0) return false;
            if (expectedRun) {
              if (binding.runId !== expectedRun) return false;
            } else if (run.clientMessageId ? run.clientMessageId !== userMessage.id
              : snapshot.messages.findLast(message => message.role === "user")?.id !== currentUserId) {
              return false;
            }
            return !sameRunBinding(binding, streamBinding(current)) || cursor > (current.activeRun?.nextEventIndex ?? -1);
          };
          let chatMissing = false;
          let read = readCurrentChat();
          let refreshed = await read.result.catch((cause: unknown) => {
            chatMissing = isWebChatNotFoundError(cause);
            return null;
          });
          if (!canReceive()) return;
          let observed = detailRef.current;
          // The shared poll can predate admission or the Session insert.
          if (reusedRead && observed.activeRun?.nextEventIndex == null &&
              (chatMissing || (refreshed && !coversStream(refreshed, observed)))) {
            read = readCurrentChat();
            refreshed = await read.result.catch(() => null);
            if (!canReceive()) return;
            observed = detailRef.current;
          }
          const recovered = refreshed && coversStream(refreshed, observed) ? refreshed : null;
          const binding = streamBinding(recovered ?? observed);
          const scheduled = !!binding && scheduleAutoAttachRetry(binding);
          if (recovered) {
            updateDetail(current => coversStream(recovered, current)
              ? mergeRunSnapshot(current, retainAssistantOutput(current, recovered), read.chat) : current);
            if (!recovered.activeRun) return;
          }
          if (!scheduled) addToast(error.detail, "warning");
          return;
        }
        if (handleProjectionFailure(error, currentAssistantId, assistantPatcher, updateDetail)) return;
        if (isWorkspaceSelectionError(error)) {
          setStartingRun(false);
          void refreshEdgeWorkspaces();
          assistantPatcher.patchNow({
            content: error.detail,
            completedAt: new Date().toISOString(),
            reasoningStatus: "complete",
            status: "failed",
          });
          return;
        }
        const message =
          error instanceof Error ? error.message : "Astra stream failed.";
        assistantPatcher.patchNow({
          content: `I could not reach the Astra runtime from the web UI. (${message})`,
          completedAt: new Date().toISOString(),
          status: "failed",
        });
      } finally {
        if (streamRunId && streamRunLease !== null) {
          clearAttachedRun(streamRunId, streamRunLease);
        }
        assistantPatcher.cancel();
        if (attachedRunLeaseRef.current === creationLease) {
          stopReconcile();
          setStartingRun(false);
        }
      }
    },
    [
      addToast,
      applyWorkSurfaceStreamEvent,
      applyArtifactPublication,
    applyExplainAnalyzeEvent,
      markExplainAnalyzeInvalid,
      repairExplainAnalyzeFromDurable,
      clearPendingInteraction,
      clearRunApprovals,
      reconcileRunApprovals,
      handleApprovalRequired,
      handleProjectionFailure,
      scheduleAutoAttachRetry,
      chatListHref,
      claimAttachedRun,
      clearAttachedRun,
      detail.chat.archivedAt,
      detail.chat.id,
      detail.session?.backendSessionId,
      nextStreamAbortController,
      refreshEdgeWorkspaces,
      resetWorkSurfaceRun,
      setDetail,
      setStartingRun,
      setStoppingRun,
      setWorkSurface,
      stopReconcile,
      workspaceSelection,
      workspaceSelectionExplicit,
      router,
    ],
  );

  // -- Queue deferred input --
  const queueDeferredInput = useCallback(
    async ({ text, options }: { text: string; options: ComposerOptions }) => {
      if (detail.chat.archivedAt || runControlMutationRef.current) {
        const error = new Error("Input was not queued. Review this session before submitting again.");
        addToast(error.message, "error");
        throw error;
      }
      const binding = chatRunBinding(detail);
      const matchesRequestedBinding = (current: ChatDetail) => sameRunBinding(chatRunBinding(current), binding);
      runControlMutationRef.current = true;
      setQueueingDeferredInput(true);

      try {
        const pendingMessageId = crypto.randomUUID();
        const result = await queueChatRunInput(detail.chat.id, {
          content: text,
          options,
          pendingMessageId,
        });
        setDetail(current => !matchesRequestedBinding(current) ? current : {
            ...current, activeRun: result.activeRun,
            messages: [...current.messages.filter(message => message.id !== result.userMessage.id && message.id !== result.assistantMessage.id),
              result.userMessage, result.assistantMessage].sort((a, b) => Date.parse(a.createdAt) - Date.parse(b.createdAt)),
          });
      } catch (error) {
        if (error instanceof WebApiError && error.status === 409) {
          const chatAtRead = detailRef.current.chat;
          const refreshed = await getChat(detail.chat.id).catch(() => null);
          if (refreshed?.chat.id === detail.chat.id) {
            setDetail(current => matchesRequestedBinding(current)
              ? mergeRunSnapshot(current, refreshed, chatAtRead) : current);
          }
        }
        addToast(
          `Queued input could not be confirmed. Your draft was kept. Review this session before submitting again.${error instanceof Error ? ` ${error.message}` : ""}`,
          "error",
        );
        throw error;
      } finally {
        runControlMutationRef.current = false;
        setQueueingDeferredInput(false);
      }
    },
    [addToast, detail, setDetail, setQueueingDeferredInput],
  );

  // -- Stop active run --
  const stopActiveRun = useCallback(() => {
    const binding = chatRunBinding(detail);
    if (!binding || !canStopRun || runControlMutationRef.current) return;
    stopOperationRef.current?.retire();
    stopReconcile();
    const previousRun = detail.activeRun!;
    const cancellingRun = { ...previousRun, status: "cancelling", waitingFor: "cancel_requested" };
    const previousMessage = detail.messages.find(message => message.id === binding.assistantMessageId && message.role === "assistant");
    const stoppedMessage = previousMessage ? stoppedAssistant(previousMessage) : undefined;
    let released = false;
    let timer: number | undefined;
    const operation: StopOperation = {
      binding, retired: false,
      ensureReconciliation: () => scheduleReconciliation(STOP_RECONCILE_INITIAL_DELAY_MS),
      release: () => {
        if (released) return;
        released = true;
        if (stopOperationRef.current !== operation) return;
        runControlMutationRef.current = false;
        setStoppingRun(false);
      },
      retire: () => {
        operation.retired = true;
        if (timer !== undefined) {
          window.clearTimeout(timer);
          if (reconcileTimerRef.current === timer) reconcileTimerRef.current = undefined;
          timer = undefined;
        }
        operation.release();
        if (stopOperationRef.current === operation) stopOperationRef.current = null;
      },
    };
    stopOperationRef.current = operation;
    const owns = (current = detailRef.current) => !operation.retired &&
      sameRunBinding(chatRunBinding(current), binding);
    const hydrate = () => {
      if (owns()) void hydrateWorkSurfaceForChat({ silent: true, isCurrent: owns });
    };
    const applyRefresh = (refreshed: ChatDetail, snapshot: ChatDetail) => setDetail(current =>
      owns(current) && current === snapshot && refreshed.chat.id === binding.chatId &&
      (refreshed.session?.backendSessionId ?? refreshed.chat.id) === binding.sessionId
        ? refreshed : current);
    runControlMutationRef.current = true;
    setStoppingRun(true);
    if (sameRunBinding(attachedRunRef.current, streamBinding(detail))) clearAttachedRun(binding.runId);
    setDetail(current => !owns(current) ? current : {
      ...current,
      activeRun: current.activeRun === previousRun ? cancellingRun : current.activeRun,
      messages: current.messages.map(message => message === previousMessage ? stoppedMessage! : message),
    });
    hydrate();
    const startedAt = Date.now();
    let noticeShown = false;
    const scheduleReconciliation = (delay: number) => {
      if (!released || timer !== undefined || !owns() || detailRef.current.activeRun?.status !== "cancelling") return;
      // Reserve this cycle through its awaited read so committed renders cannot
      // admit a second timer or overlapping reconciliation request.
      const cycle = window.setTimeout(async () => {
        try {
          if (!owns() || detailRef.current.activeRun?.status !== "cancelling") return;
          const snapshot = detailRef.current;
          const refreshed = await getChat(binding.chatId).catch(() => null);
          if (!owns() || detailRef.current.activeRun?.status !== "cancelling") return;
          if (refreshed) applyRefresh(refreshed, snapshot);
          hydrate();
          if (!noticeShown && Date.now() - startedAt >= STOP_RECONCILE_NOTICE_MS) {
            noticeShown = true;
            addToast("Stop request is still being processed by the runtime.", "info");
          }
        } finally {
          if (timer === cycle) timer = undefined;
          if (reconcileTimerRef.current === cycle) reconcileTimerRef.current = undefined;
          scheduleReconciliation(STOP_RECONCILE_INTERVAL_MS);
        }
      }, delay);
      timer = cycle;
      reconcileTimerRef.current = cycle;
    };
    void (async () => {
      try {
        const result = await withClientTimeout(stopChatRun(binding.chatId, binding),
          STOP_REQUEST_TIMEOUT_MS, "Stop request timed out.");
        if (!owns()) return;
        if (result.activeRun && (result.activeRun.runId !== binding.runId ||
          (result.activeRun.assistantMessageId ?? null) !== binding.assistantMessageId)) {
          throw new Error("Stop response did not match the requested run.");
        }
        setDetail(current => !owns(current) || current.activeRun !== cancellingRun ? current : {
          ...current,
          activeRun: result.activeRun ? mergeStreamRunUpdate(result.activeRun, current.activeRun) : undefined,
          messages: current.messages.map(message => message.id === binding.assistantMessageId && result.contextNotSaved !== undefined
            ? { ...message, contextNotSaved: result.contextNotSaved } : message),
        });
        hydrate();
      } catch (error) {
        if (!owns()) return;
        if (isAuthRequiredError(error)) {
          router.push(`/login?next=${encodeURIComponent(`/chats/${binding.chatId}`)}`);
          return;
        }
        if (isNotFoundError(error)) {
          router.replace(chatListHref);
          return;
        }
        const snapshot = detailRef.current;
        try {
          const refreshed = await getChat(binding.chatId, AbortSignal.timeout(STOP_FAILURE_REFRESH_TIMEOUT_MS));
          if (!owns()) return;
          applyRefresh(refreshed, snapshot);
        } catch {
          setDetail(current => {
            if (!owns(current) || current.activeRun !== cancellingRun) return current;
            return {
              ...current, activeRun: previousRun,
              messages: current.messages.map(message => {
                if (!previousMessage || !stoppedMessage || message.id !== previousMessage.id) return message;
                return {
                  ...message,
                  ...Object.fromEntries((["content", "status", "completedAt", "reasoningStatus"] as const)
                    .filter(key => message[key] === stoppedMessage[key])
                    .map(key => [key, previousMessage[key]])),
                };
              }),
            };
          });
        }
        if (owns()) {
          hydrate();
          addToast(error instanceof Error ? error.message : "Failed to stop the active run.", "error");
        }
      } finally {
        operation.release();
      }
    })();
  }, [addToast, canStopRun, chatListHref, clearAttachedRun, detail,
    hydrateWorkSurfaceForChat, setDetail, setStoppingRun, stopReconcile, router]);

  // -- Resume active run --
  const resumeActiveRun = useCallback(async () => {
    if (!detail.activeRun?.runId || !canResumeRun) {
      return;
    }
    if (runControlMutationRef.current) {
      return;
    }
    runControlMutationRef.current = true;
    const requestedRunId = detail.activeRun.runId;
    const binding = chatRunBinding(detail)!;
    const requestedSessionId = binding.sessionId;
    const sameCurrentRun = (current = detailRef.current) => sameRunBinding(chatRunBinding(current), binding);
    setResumingRun(true);
    try {
      const result = await resumeChatRun(detail.chat.id);
      if (!sameCurrentRun()) return;
      if (result.activeRun?.runId !== requestedRunId) {
        throw new Error("Resume response did not match the requested run.");
      }
      const responseRun = result.activeRun;
      if (hasStreamContinuation(responseRun, detailRef.current.messages)) {
        setDetail(current => sameCurrentRun(current) ? { ...current, activeRun: responseRun } : current);
        return;
      }
      const chatAtRead = detailRef.current.chat;
      let refreshed: ChatDetail;
      try {
        refreshed = await getChat(detail.chat.id);
      } catch (error) {
        setDetail(current => sameCurrentRun(current) ? { ...current,
          activeRun: { ...responseRun, nextEventIndex: undefined } } : current);
        throw error;
      }
      if (!sameCurrentRun()) return;
      if (refreshed.chat.id !== binding.chatId || refreshed.activeRun?.runId !== requestedRunId ||
        refreshed.session?.backendSessionId !== requestedSessionId) {
        throw new Error("The run changed while restoring its stream binding.");
      }
      setDetail(current => sameCurrentRun(current) ? mergeRunSnapshot(current, refreshed, chatAtRead) : current);
      if (!hasStreamContinuation(refreshed.activeRun, refreshed.messages)) {
        throw new WebApiError(409,
          "The run resumed, but its stream continuation is unavailable. Reopen the session to inspect its recorded state.",
          "stream_continuation_unavailable");
      }
    } catch (error) {
      if (isAbortError(error)) {
        return;
      }
      if (isAuthRequiredError(error)) {
        router.push(
          `/login?next=${encodeURIComponent(`/chats/${detail.chat.id}`)}`,
        );
        return;
      }
      if (isNotFoundError(error)) {
        router.replace(chatListHref);
        return;
      }
      addToast(
        error instanceof Error
          ? error.message
          : "Failed to resume the paused run.",
        "error",
      );
    } finally {
      runControlMutationRef.current = false;
      setResumingRun(false);
    }
  }, [addToast, canResumeRun, chatListHref, detail, setDetail, setResumingRun, router]);

  // -- Model change --
  const handleModelChange = useCallback(
    (model: string) => {
      const chatId = detail.chat.id;
      const saves = modelSavesRef.current;
      const state = saves.get(chatId) ?? {
        confirmedModel: detail.chat.model ?? null,
        pending: [],
      };
      saves.set(chatId, state);
      const attempt = { model };
      state.pending.push(attempt);
      setDetail((current) => current.chat.id !== chatId ? current : ({
        ...current,
        chat: {
          ...current.chat,
          model,
        },
      }));

      // An older failure may not undo a newer selection. Remove failed choices
      // from the fallback chain so consecutive failures cannot restore one.
      const finish = (succeeded: boolean) => {
        const index = state.pending.indexOf(attempt);
        if (index < 0) return;
        const visibleAttempt = state.pending.at(-1);
        if (succeeded) {
          state.confirmedModel = model;
          state.pending.splice(0, index + 1);
        } else {
          state.pending.splice(index, 1);
          if (visibleAttempt === attempt) {
            const fallback = state.pending.at(-1)?.model ?? state.confirmedModel;
            setDetail((current) =>
              current.chat.id === chatId && current.chat.model === model
                ? { ...current, chat: { ...current.chat, model: fallback } }
                : current,
            );
          }
        }
        if (state.pending.length === 0) saves.delete(chatId);
      };
      void updateChatModel(chatId, model).then(() => finish(true), () => finish(false));
    },
    [detail.chat.id, detail.chat.model, setDetail],
  );

  const respondToApproval = useCallback(
    async (decision: "allow" | "deny") => {
      if (!pendingApproval || approvalResponsePending) return;
      const approval = pendingApproval;
      markApprovalChange(approval.runId);
      setApprovalResponsePending(true);
      try {
        await respondChatRunApproval(detail.chat.id, approval, decision);
        markApprovalChange(approval.runId);
        setPendingApprovals(current => current.filter(item =>
          item.runId !== approval.runId || item.requestId !== approval.requestId,
        ));
      } catch (error) {
        markApprovalChange(approval.runId);
        if (error instanceof WebApiError && error.status === 409) {
          repairWorkSurfaceFromDurable();
        }
        addToast(
          error instanceof Error
            ? error.message
            : "Failed to submit the approval decision.",
          "error",
        );
      } finally {
        setApprovalResponsePending(false);
      }
    },
    [
      addToast,
      approvalResponsePending,
      detail.chat.id,
      pendingApproval,
      markApprovalChange,
      repairWorkSurfaceFromDurable,
    ],
  );

  // -- Cleanup on unmount --
  useLayoutEffect(() => {
    return () => {
      clearAttachedRun();
      autoAttachAttemptedRunRef.current = null;
      clearAutoAttachRetry();
      stopReconcile();
      stopOperationRef.current?.retire();
    };
  }, [
    streamAbortRef,
    clearAutoAttachRetry,
    stopReconcile,
    clearAttachedRun,
  ]);

  return {
    pendingApproval,
    approvalResponsePending,
    respondToApproval,
    startStream,
    queueDeferredInput,
    stopActiveRun,
    resumeActiveRun,
    hydrateWorkSurfaceForChat,
    loadAgentRunProjection,
    handleModelChange,
  };
}
