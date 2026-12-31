"use client";

import { isImeConfirmation } from "@/lib/utils/keyboard";
import {
  ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS,
  SSEClient,
  isOwnedRunFinishedEvent,
  isRunFinalizationHint,
  isWorkTurnEventType,
  createWorkTurnDecoder,
  ASTRA_WORK_API_MAJOR,
  type StreamEvent,
  type WorkApiErrorV1,
  type WorkBranchControlBasisV1,
  type WorkBranchControlOperationV2,
  type WorkBranchInteractionPageV1,
  type WorkBranchInteractionV1,
  type WorkTurnStreamEvent,
} from "@astra/sdk";
import rehypeHighlight from "rehype-highlight";
import rehypeKatex from "rehype-katex";
import ReactMarkdown from "react-markdown";
import remarkGfm from "remark-gfm";
import remarkMath from "remark-math";
import { ArrowUp, RotateCcw } from "lucide-react";
import { useRouter } from "next/navigation";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { useToast } from "@/components/ui/toast";
import { useVisiblePoll } from "@/lib/use-visible-poll";
import {
  abortWorkBranchControlAction,
  forceTakeoverWorkBranchAction,
  getWorkReauthenticationOptionsAction,
  observeWorkBranchControlAction,
  refreshWorkBranchInteractionsAction,
  respondWorkBranchInteractionAction,
} from "@/app/(workspace)/works/[workId]/actions";

type LocalMessage = { id: string; role: "user" | "assistant"; text: string };
type PendingTurn = {
  requestId: string;
  message: string;
  mayHaveRun: boolean;
  requiresTurnComplete?: boolean;
  replacePreview?: boolean;
  lastError?: string;
  completionStatus?: "completed" | "paused";
};
type TurnState = "idle" | "connecting" | "working" | "waiting" | "disconnected";
type PromptQuestion = {
  id?: string;
  question?: string;
  header?: string;
  options?: PromptOption[];
  multi_select?: boolean;
  allow_freeform?: boolean;
};
type PromptOption = { label?: string; description?: string } | string;

type PromptAnswer = string | string[];
const PROMPT_OTHER_VALUE = "__astra_other__";

function promptQuestions(interaction: WorkBranchInteractionV1 | null | undefined) {
  if (interaction?.kind !== "user_prompt") return [];
  const prompt = interaction.prompt;
  if (!prompt || typeof prompt !== "object" || !("questions" in prompt) || !Array.isArray(prompt.questions)) return [];

  const counts = new Map<string, number>();
  const questions = prompt.questions.filter(
    (item): item is PromptQuestion => !!item && typeof item === "object" && !Array.isArray(item),
  ).map((question, index) => {
    const text = typeof question.question === "string" ? question.question : undefined;
    const header = typeof question.header === "string" ? question.header : undefined;
    const label = (text?.trim() || header?.trim() || "Your answer").replace(/\s+/g, " ");
    const title = header?.trim().replace(/\s+/g, " ");
    const contextual = title && title !== label ? `${title} — ${label}` : label;
    counts.set(label, (counts.get(label) ?? 0) + 1);
    if (contextual !== label) counts.set(contextual, (counts.get(contextual) ?? 0) + 1);
    return { question, key: `${index}:${text ?? header ?? ""}`, label, contextual };
  });

  // Disambiguate what the user sees without changing the answer payload.
  return questions.map(({ question, key, label, contextual }, index) => {
    const title = counts.get(label) === 1 ? label : contextual;
    const questionLabel = counts.get(title) === 1 ? title : `Question ${index + 1}. ${title}`;
    return { question, key, questionLabel };
  });
}

function promptOptionLabel(option: PromptOption) {
  return typeof option === "string" ? option : option.label ?? "Option";
}

const markdownRemarkPlugins = [remarkGfm, remarkMath];
const markdownRehypePlugins = [rehypeKatex, rehypeHighlight];

function localTurnPath(workId: string, branchId: string) {
  return `/api/works/${encodeURIComponent(workId)}/branches/${encodeURIComponent(branchId)}/turns`;
}

function sameInteractionIdentity(
  left: WorkBranchInteractionV1 | null | undefined,
  right: WorkBranchInteractionV1 | null | undefined,
) {
  return left?.work_id === right?.work_id && left?.branch_id === right?.branch_id &&
    left?.run_id === right?.run_id && left?.request_id === right?.request_id;
}

function workDiagnostic(message: unknown, code: unknown) {
  const detail = typeof message === "string" ? message.trim() : "";
  const reason = typeof code === "string" ? code.trim() : "";
  return detail && reason && detail !== reason ? detail + " (" + reason + ")" : detail || reason;
}

function eventRunId(event: WorkTurnStreamEvent): string | null {
  const runId = (event as { run_id?: unknown }).run_id;
  return typeof runId === "string" && runId.length > 0 ? runId : null;
}

function takeoverPhaseLabel(operation: WorkBranchControlOperationV2) {
  switch (operation.progress?.phase) {
    case "awaiting_reauthentication":
      return "Confirming your identity";
    case "preparing":
      return "Preparing to take control here";
    case "fencing":
      return "Stopping new work on the other device";
    case "sealing_effects":
      return "Preserving uncertain external effects for review";
    case "activating":
      return "Opening the Work here";
    default:
      return "Taking control here";
  }
}

async function decodeHttpError(response: Response): Promise<StreamEvent> {
  const raw = await response.text();
  let body: Partial<WorkApiErrorV1> = {};
  try {
    body = JSON.parse(raw) as Partial<WorkApiErrorV1>;
  } catch {
    // Status remains sufficient for deterministic recovery UI.
  }
  return {
    type: "error",
    code: typeof body.code === "string" ? body.code : "work_turn_unavailable",
    message:
      response.status >= 500 || response.status === 408
        ? "The Work response could not be confirmed. Reconnect to the same durable turn."
        : response.status === 426
        ? "Reload the page to use the current Work version."
        : response.status === 401
        ? "Your sign-in expired."
        : body.code === "writer_conflict"
          ? "This Work is active elsewhere. You can keep viewing it here."
          : body.code === "attachment_fenced"
            ? "The Work connection expired. Select Reconnect to Work before continuing."
        : response.status === 409
          ? "This Work changed before the turn could start."
          : "The Work turn could not start.",
    retryable: body.retryable === true,
    http_status: response.status,
    action_hints: Array.isArray(body.action_hints) ? body.action_hints : [],
  };
}

export function WorkTurnComposer({
  workId,
  branchId,
  attachmentId,
  branchRevision,
  controlBasis,
  initialDraft = "",
  initialInteractions,
  pollInteractions = false,
  onActivityChange,
  onControlResult,
}: {
  workId: string;
  branchId: string;
  attachmentId?: string;
  branchRevision?: number;
  controlBasis?: WorkBranchControlBasisV1;
  initialDraft?: string;
  initialInteractions?: WorkBranchInteractionPageV1 | null;
  pollInteractions?: boolean;
  onActivityChange?: (active: boolean) => void;
  onControlResult?: (operation: WorkBranchControlOperationV2) => void;
}) {
  const [draft, setDraft] = useState(initialDraft);
  const [messages, setMessages] = useState<LocalMessage[]>([]);
  const [state, setState] = useState<TurnState>("idle");
  const [error, setError] = useState<string | null>(null);
  const [canReconnect, setCanReconnect] = useState(false);
  const [controlConflict, setControlConflict] = useState(false);
  const [takingControl, setTakingControl] = useState(false);
  const [confirmingTakeover, setConfirmingTakeover] = useState(false);
  const [takeoverPassword, setTakeoverPassword] = useState("");
  const [takeoverMethod, setTakeoverMethod] = useState<{ method: "password" } | { method: "memoria"; verification_url: string }>({ method: "password" });
  const [controlOperation, setControlOperation] =
    useState<WorkBranchControlOperationV2 | null>(null);
  const [abortingControl, setAbortingControl] = useState(false);
  const [pendingInteraction, setPendingInteraction] =
    useState<WorkBranchInteractionV1 | null | undefined>(() =>
      initialInteractions?.work_id === workId && initialInteractions.branch_id === branchId
        ? initialInteractions.interactions[0] ?? null : undefined,
    );
  const [interactionReconciliationPending, setInteractionReconciliationPending] = useState(false);
  const pendingInteractionRef = useRef(pendingInteraction);
  const interactionRefresh = useRef<{ version: number; promise: Promise<boolean> } | null>(null);
  const interactionScope = useRef({ workId, branchId });
  const interactionVersion = useRef(0);
  const workIdentity = useRef({ workId, branchId, attachmentId });
  workIdentity.current = { workId, branchId, attachmentId };
  const [submittingInteractions, setSubmittingInteractions] = useState<Set<string>>(() => new Set());
  const [promptDrafts, setPromptDrafts] = useState<Record<string, Record<string, PromptAnswer>>>({});
  const interactionKey = pendingInteraction
    ? JSON.stringify([workId, branchId, pendingInteraction.run_id, pendingInteraction.request_id])
    : null;
  const interactionSubmitting = interactionKey !== null && submittingInteractions.has(interactionKey);
  const promptAnswers = interactionKey ? promptDrafts[interactionKey] ?? {} : {};
  function setPromptAnswers(update: (current: Record<string, PromptAnswer>) => Record<string, PromptAnswer>) {
    if (!interactionKey) return;
    setPromptDrafts(current => ({ ...current, [interactionKey]: update(current[interactionKey] ?? {}) }));
  }
  function clearPromptDraft(runId: string, requestId: string) {
    const key = JSON.stringify([workId, branchId, runId, requestId]);
    setPromptDrafts(current => {
      if (!(key in current)) return current;
      const next = { ...current };
      delete next[key];
      return next;
    });
  }
  const pending = useRef<PendingTurn | null>(null);
  const controlBlocked = useRef(false);
  const controlRequest = useRef<Omit<
    Parameters<typeof forceTakeoverWorkBranchAction>[0], "password" | "memoriaProof"
  > | null>(null);
  const activeControlOperationId = useRef<string | null>(null);
  const rootRunId = useRef<string | null>(null);
  const stream = useRef<SSEClient | null>(null);
  const assistantMessageId = useRef<string | null>(null);
  const refreshedGraphRevision = useRef(0);
  const mounted = useRef(true);
  const router = useRouter();
  const { addToast } = useToast();

  const refreshCurrentInteraction = useCallback((): Promise<boolean> => {
    const observedVersion = interactionVersion.current;
    const inFlight = interactionRefresh.current;
    if (inFlight?.version === observedVersion) return inFlight.promise;
    const request = Promise.resolve().then(async () => {
      try {
        const result = await refreshWorkBranchInteractionsAction({ workId, branchId });
        if (
          !mounted.current ||
          workIdentity.current.workId !== workId ||
          workIdentity.current.branchId !== branchId ||
          observedVersion !== interactionVersion.current
        ) {
          return true;
        }
        if (!result.ok || result.page.work_id !== workId || result.page.branch_id !== branchId) {
          return false;
        }
        setInteractionReconciliationPending(false);
        const interaction = result.page.interactions[0] ?? null;
        if (
          pendingInteractionRef.current === undefined ||
          !sameInteractionIdentity(pendingInteractionRef.current, interaction)
        ) {
          interactionVersion.current += 1;
          pendingInteractionRef.current = interaction;
          setPendingInteraction(interaction);
          if (pending.current) {
            setState(current => interaction ? "waiting" : current === "waiting" ? "working" : current);
          }
        }
        return true;
      } catch {
        return false;
      } finally {
        if (interactionRefresh.current?.promise === request) interactionRefresh.current = null;
      }
    });
    interactionRefresh.current = { version: observedVersion, promise: request };
    return request;
  }, [branchId, workId]);

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      stream.current?.close();
      onActivityChange?.(false);
    };
  }, [onActivityChange]);

  useEffect(() => {
    onActivityChange?.(pending.current !== null);
  }, [onActivityChange, state]);

  useEffect(() => {
    if (interactionScope.current.workId !== workId || interactionScope.current.branchId !== branchId) {
      interactionScope.current = { workId, branchId };
      interactionVersion.current += 1;
      pendingInteractionRef.current = undefined;
      setPendingInteraction(undefined);
      setInteractionReconciliationPending(false);
    }
    const current = pendingInteractionRef.current;
    if (current && (current.work_id !== workId || current.branch_id !== branchId)) {
      interactionVersion.current += 1;
      pendingInteractionRef.current = undefined;
      setPendingInteraction(undefined);
    }
    if (
      !initialInteractions ||
      initialInteractions.work_id !== workId ||
      initialInteractions.branch_id !== branchId
    ) {
      return;
    }
    if (pending.current) return;
    const snapshot = initialInteractions.interactions[0] ?? null;
    // Page refreshes have no interaction revision. Once a live or polled
    // value exists, use the interaction endpoint to reconcile differences;
    // an older server render must not restore an answered sibling request.
    if (
      pendingInteractionRef.current !== undefined &&
      !sameInteractionIdentity(pendingInteractionRef.current, snapshot)
    ) {
      interactionVersion.current += 1;
      setInteractionReconciliationPending(true);
      void refreshCurrentInteraction();
      return;
    }
    const changed = pendingInteractionRef.current === undefined ||
      !sameInteractionIdentity(pendingInteractionRef.current, snapshot);
    if (changed) interactionVersion.current += 1;
    pendingInteractionRef.current = snapshot;
    setPendingInteraction(snapshot);
  }, [initialInteractions, workId, branchId, refreshCurrentInteraction]);

  useVisiblePoll({
    enabled:
      pollInteractions ||
      pending.current !== null ||
      pendingInteraction !== null ||
      interactionReconciliationPending,
    intervalMs: 2_000,
    maximumIntervalMs: 30_000,
    refresh: refreshCurrentInteraction,
  });

  function updateAssistant(text: string, replace = false) {
    const id = assistantMessageId.current;
    if (!id || !pending.current) return;
    const overwrite = replace || pending.current.replacePreview;
    pending.current.replacePreview = false;
    setMessages((current) =>
      current.map((message) =>
        message.id === id
          ? { ...message, text: overwrite ? text : `${message.text}${text}` }
          : message,
      ),
    );
  }

  function finishTurn(message: string | null, status: string, cancellationOrigin?: "user" | "runtime" | "unverified") {
    interactionVersion.current += 1;
    const id = assistantMessageId.current;
    if (status === "completed" && id && pending.current?.replacePreview) {
      // A confirmed empty replay must not promote the previous preview.
      setMessages(current => current.filter(message => message.id !== id));
    }
    pending.current = null;
    stream.current?.close();
    if (status === "delegated" || (status === "cancelled" && cancellationOrigin !== "user")) {
      const root = rootRunId.current;
      if (root) {
        setPromptDrafts(current => Object.fromEntries(Object.entries(current).filter(([key]) => {
          const [work, branch, run] = JSON.parse(key) as string[];
          return work !== workId || branch !== branchId || run !== root;
        })));
        if (pendingInteractionRef.current?.run_id === root) {
          pendingInteractionRef.current = null;
          setPendingInteraction(null);
        }
      }
    } else if (status !== "paused") {
      pendingInteractionRef.current = null;
      setPendingInteraction(null);
      setPromptDrafts({});
    }
    // Delegation ends the root stream while child work and its prompts remain live.
    setState(status === "delegated" ? "waiting" : message ? "disconnected" : "idle");
    setCanReconnect(false);
    setError(message);
    rootRunId.current = null;
    router.refresh();
  }

  function handleEvent(raw: StreamEvent, recovering: boolean, decode: ReturnType<typeof createWorkTurnDecoder>) {
    let event: WorkTurnStreamEvent;
    try {
      const decoded = decode(raw);
      if (!decoded) return;
      event = decoded;
    } catch {
      // Invalid observation cannot release custody of a possibly admitted
      // request. Stop this reader; an explicit reconnect keeps the same ID.
      stream.current?.close();
      setState("disconnected");
      setCanReconnect(pending.current !== null && !controlBlocked.current);
      setError("The runtime returned an invalid Work event. No further events were applied.");
      return;
    }

    if (pending.current?.completionStatus === "completed" &&
        (event.type === "text_delta" || event.type === "text_done")) return;
    switch (true) {
      case isWorkTurnEventType(event, "warning"):
        addToast(event.message, "warning");
        break;
      case isWorkTurnEventType(event, "work_turn_started"):
        if (!pending.current) break;
        pending.current.requiresTurnComplete = event.requires_turn_complete;
        rootRunId.current = event.run_id;
        setState("working");
        setError(null);
        break;
      case isWorkTurnEventType(event, "run_started"):
        if (event.run_id && event.run_id !== rootRunId.current) break;
        setState("working");
        setError(null);
        break;
      case isWorkTurnEventType(event, "text_delta"):
        if (event.content) updateAssistant(event.content);
        break;
      case isWorkTurnEventType(event, "text_done"):
        updateAssistant(event.full_text, true);
        break;
      case isWorkTurnEventType(event, "run_paused"):
        if (pending.current?.requiresTurnComplete === false && event.run_id === rootRunId.current) {
          pending.current.completionStatus = "paused";
        }
        break;
      case isWorkTurnEventType(event, "run_waiting"):
      case isWorkTurnEventType(event, "run_blocked"):
        if (isRunFinalizationHint(event)) break;
        if (eventRunId(event) && rootRunId.current && eventRunId(event) !== rootRunId.current) {
          break;
        }
        setState("waiting");
        break;
      case isWorkTurnEventType(event, "run_resumed"): {
        interactionVersion.current += 1;
        const runId = eventRunId(event);
        if (runId === rootRunId.current && pending.current?.completionStatus === "paused") {
          delete pending.current.completionStatus;
          delete pending.current.lastError;
          setState("working");
        }
        if (runId && event.request_id) clearPromptDraft(runId, event.request_id);
        if (runId && event.request_id &&
          pendingInteractionRef.current?.run_id === runId &&
          pendingInteractionRef.current.request_id === event.request_id) {
          pendingInteractionRef.current = null;
          setPendingInteraction(null);
          setState("working");
          router.refresh();
        }
        break;
      }
      case isWorkTurnEventType(event, "approval_resolved"): {
        const { run_id: runId, request_id: requestId } = event;
        if (typeof runId !== "string" || !runId.trim() ||
          typeof requestId !== "string" || !requestId.trim()) break;
        interactionVersion.current += 1;
        const current = pendingInteractionRef.current;
        if (current?.kind === "approval" && current.run_id === runId &&
          current.request_id === requestId) {
          pendingInteractionRef.current = null;
          setPendingInteraction(null);
          setState(currentState => currentState === "waiting" ? "working" : currentState);
        }
        break;
      }
      case isWorkTurnEventType(event, "approval_required"):
      case isWorkTurnEventType(event, "user_prompt_required"): {
        interactionVersion.current += 1;
        const runId = event.run_id ?? rootRunId.current;
        if (!runId) {
          setError("The Work is waiting for input, but its durable run identity was missing. Refresh to retry.");
          setState("disconnected");
          break;
        }
        const interaction: WorkBranchInteractionV1 = event.type === "approval_required"
          ? {
              schema_version: 1,
              work_id: workId,
              branch_id: branchId,
              run_id: runId,
              request_id: event.request_id,
              kind: "approval",
              tool: event.tool,
              approval_kind: event.approval_kind,
              path: event.path,
              detail: event.detail,
              display_label: event.display_label,
            }
          : {
              schema_version: 1,
              work_id: workId,
              branch_id: branchId,
              run_id: runId,
              request_id: event.request_id,
              kind: "user_prompt",
              prompt: event.prompt,
        };
        if (
          pendingInteractionRef.current &&
          !sameInteractionIdentity(pendingInteractionRef.current, interaction)
        ) {
          // The branch's existing interaction poll will present the next
          // durable request after the current one is answered.
          setState("waiting");
          break;
        }
        pendingInteractionRef.current = interaction;
        setPendingInteraction(interaction);
        setState("waiting");
        setError(null);
        break;
      }
      case isWorkTurnEventType(event, "work_task_graph_changed"):
        if (event.graph_revision > refreshedGraphRevision.current) {
          refreshedGraphRevision.current = event.graph_revision;
          // React's server refresh preserves the active composer while
          // replacing the Work projections with the committed graph revision.
          router.refresh();
        }
        break;
      case isWorkTurnEventType(event, "turn_complete"):
        if (!pending.current?.requiresTurnComplete || !pending.current.completionStatus || event.continuation_owner !== "server") break;
        if (typeof event.assistant_text === "string") updateAssistant(event.assistant_text, true);
        finishTurn(null, pending.current.completionStatus);
        break;
      case isWorkTurnEventType(event, "run_finished"): {
        const turn = pending.current;
        if (!turn || !isOwnedRunFinishedEvent(event) || event.run_id !== rootRunId.current) break;
        const cause = workDiagnostic(event.error, event.error_code);
        if (event.status === "cancelled") {
          finishTurn(cause || "The Work run was cancelled.", event.status, event.cancellation_origin);
        } else if (event.status === "failed" || (event.status === "completed" && cause)) {
          finishTurn(cause || turn.lastError || "The Work run failed.", "failed");
        } else if (event.status === "completed" || event.status === "paused") {
          turn.completionStatus = event.status;
        } else {
          finishTurn(null, event.status);
        }
        break;
      }
      case isWorkTurnEventType(event, "error"): {
        const producer = eventRunId(event);
        if (producer && rootRunId.current && producer !== rootRunId.current) break;
        if (rootRunId.current && event.http_status === undefined
          && !(pending.current?.completionStatus && event.error_kind === "contract_violation")
          && event.code !== "stream_observation_interrupted" && event.code !== "writer_conflict") {
          if (pending.current) pending.current.lastError = workDiagnostic(event.message, event.error_code ?? event.code);
          setError(event.message);
          break;
        }
        if (event.code === "writer_conflict") {
          if (!recovering && !rootRunId.current && event.http_status === 409 && pending.current) {
            pending.current.mayHaveRun = false;
          }
          controlBlocked.current = true;
          setControlConflict(true);
        } else if (
          !recovering && !rootRunId.current && event.code !== "stream_observation_interrupted"
          && event.http_status !== undefined && event.http_status >= 400
          && event.http_status < 500 && event.http_status !== 408
        ) {
          // A definite rejection lets the user edit the guidance before a new attempt.
          if (pending.current) restoreDraft(pending.current);
          pending.current = null;
        }
        stream.current?.close();
        setState("disconnected");
        setCanReconnect(event.code !== "writer_conflict" && (pending.current !== null || event.retryable === true));
        const message = pending.current?.completionStatus === "completed"
          ? "Execution completed, but response delivery is unconfirmed. Reconnect to the same turn. " + event.message
          : recovering && event.http_status !== undefined
          ? `The original turn remains unconfirmed; recovery reported: ${event.message}`
          : event.message;
        setError((previous) => previous && event.code === "stream_observation_interrupted"
          ? previous + "\n" + message : message);
        if (event.code !== "writer_conflict" && event.action_hints?.includes("refresh_work")) router.refresh();
        break;
      }
      case isWorkTurnEventType(event, "run_error"):
        if (eventRunId(event) && rootRunId.current && eventRunId(event) !== rootRunId.current) {
          setError("A nested Work step reported an error; the root Work is still available.");
          break;
        }
        if (pending.current) pending.current.lastError = workDiagnostic(event.message || event.error, event.error_code ?? event.code);
        setError(pending.current?.lastError || "The Work reported an error.");
        break;
      default:
        break;
    }
  }

  function connect(turn: PendingTurn) {
    const recovering = turn.mayHaveRun;
    const decode = createWorkTurnDecoder({ workId, branchId, runId: rootRunId.current ?? undefined });
    // Replay starts at zero. Keep the old preview until fresh text arrives.
    turn.replacePreview = recovering;
    turn.mayHaveRun = true;
    delete turn.completionStatus;
    delete turn.requiresTurnComplete;
    stream.current?.close();
    setState("connecting");
    setError(null);
    setCanReconnect(false);
    const client = new SSEClient({
      url: localTurnPath(workId, branchId),
      method: "POST",
      body: JSON.stringify({
        work_api_major: ASTRA_WORK_API_MAJOR,
        request_id: turn.requestId,
        attachment_id: attachmentId,
        message: turn.message,
      }),
      maxRetries: 0,
      requireTerminalEvent: true,
      heartbeatTimeoutMs: ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS,
      decodeHttpError,
      onEvent: event => handleEvent(event, recovering, decode),
      onDone: () => {
        if (pending.current === turn && turn.requiresTurnComplete === false && turn.completionStatus) {
          finishTurn(null, turn.completionStatus);
        }
      },
      onStateChange: (connection) => {
        if (
          mounted.current &&
          connection === "disconnected" &&
          pending.current &&
          !controlBlocked.current
        ) {
          setState("disconnected");
          setCanReconnect(true);
          setError((previous) => previous || "The stream disconnected. Reconnect to the same durable turn.");
        }
      },
    });
    stream.current = client;
    void client.connect();
  }

  function submit() {
    const message = draft.trim();
    if (!message || !attachmentId || pending.current) return;
    const requestId = `web-work-turn:${crypto.randomUUID()}`;
    const assistantId = `assistant:${requestId}`;
    assistantMessageId.current = assistantId;
    // A new request must not inherit an earlier interaction's root.
    rootRunId.current = null;
    controlRequest.current = null;
    pending.current = { requestId, message, mayHaveRun: false };
    interactionVersion.current += 1;
    setMessages((current) => [
      ...current,
      { id: `user:${requestId}`, role: "user", text: message },
      { id: assistantId, role: "assistant", text: "" },
    ]);
    setDraft("");
    connect(pending.current);
  }

  async function answerInteraction(
    response:
      | { kind: "approval"; decision: "allow" | "deny"; reason?: string; approvalKind?: string }
      | { kind: "user_prompt"; cancelled: boolean; answers?: unknown },
  ) {
    const interaction = pendingInteraction;
    const key = interactionKey;
    if (!interaction || !key || !attachmentId || interactionSubmitting) return;
    interactionVersion.current += 1;
    setSubmittingInteractions(current => new Set(current).add(key));
    setError(null);
    try {
      const result = await respondWorkBranchInteractionAction({
        workId,
        branchId,
        attachmentId,
        runId: interaction.run_id,
        requestId: interaction.request_id,
        response,
      });
      if (!mounted.current) return;
      interactionVersion.current += 1;
      if (result.ok) clearPromptDraft(interaction.run_id, interaction.request_id);
      // Polling can discover a newer request while this response is in
      // flight. Never let the older response clear or overwrite the newer
      // interaction card.
      if (!sameInteractionIdentity(pendingInteractionRef.current, interaction)) {
        router.refresh();
        return;
      }
      if (!result.ok) {
        setError(
          result.code === "attachment_fenced"
            ? "The Work connection expired. Select Reconnect to Work, then answer again."
            : result.code === "interaction_response_conflict"
              ? "Another surface already answered this request. Refresh to see the current Work state."
              : result.retryable
                ? "The answer was not confirmed. You can safely try again."
                : "This answer was rejected. Refresh to see the recorded Work state.",
        );
        return;
      }
      setPendingInteraction(null);
      pendingInteractionRef.current = null;
      setState(result.receipt.outcome === "authority_lost" ? "disconnected" : "working");
      setError(
        result.receipt.outcome === "idempotent"
          ? "This request was already answered. Refreshing the Work."
          : result.receipt.outcome === "queued"
            ? "Answer recorded. The Work will continue when its execution authority is available."
            : result.receipt.outcome === "authority_lost"
              ? "Answer recorded, but the previous executor is no longer authoritative. Refresh to review the Work state."
              : result.receipt.outcome === "superseded"
                ? "A newer instruction superseded this request. Refresh to review the Work state."
                : null,
      );
      router.refresh();
    } catch {
      if (mounted.current) interactionVersion.current += 1;
      if (
        mounted.current &&
        sameInteractionIdentity(pendingInteractionRef.current, interaction)
      ) {
        setError("The answer could not be confirmed. Refresh before trying again.");
      } else if (mounted.current) {
        router.refresh();
      }
    } finally {
      if (mounted.current) setSubmittingInteractions(current => {
        const next = new Set(current);
        next.delete(key);
        return next;
      });
    }
  }

  const questions = useMemo(() => promptQuestions(pendingInteraction), [pendingInteraction]);

  function submitPrompt() {
    if (!pendingInteraction || pendingInteraction.kind !== "user_prompt") return;
    const answers = questions.map(({ question, key }) => {
      const raw = promptAnswers[key];
      const other = promptAnswers[`${key}:other`];
      let values: string[];
      if (question.multi_select) {
        const rawSelected = Array.isArray(raw) ? raw : [];
        const otherSelected = rawSelected.includes(PROMPT_OTHER_VALUE);
        const selected = rawSelected.filter((value) => value !== PROMPT_OTHER_VALUE);
        const freeform = otherSelected
          ? typeof other === "string" ? other : ""
          : !question.options?.length && typeof raw === "string" ? raw : "";
        const freeformAnswers = freeform.split(",").map((value) => value.trim()).filter(Boolean);
        if (otherSelected && freeformAnswers.length === 0) {
          setError("Enter an answer for Other before submitting the Work request.");
          return;
        }
        values = [...selected, ...freeformAnswers];
      } else {
        const selected = typeof raw === "string" ? raw : "";
        values = [
          selected === PROMPT_OTHER_VALUE
            ? typeof other === "string" ? other.trim() : ""
            : selected.trim(),
        ].filter(Boolean);
      }
      if (values.length === 0) {
        setError("Answer each question before submitting the Work request.");
        return;
      }
      return {
        ...(question.id !== undefined ? { id: question.id } : {}),
        question: question.question ?? question.header ?? "",
        answers: values,
        multi_select: question.multi_select === true,
        annotation: null,
      };
    });
    if (answers.some((answer) => answer === undefined)) return;
    void answerInteraction({ kind: "user_prompt", cancelled: false, answers: { answers } });
  }

  function restoreDraft(turn: PendingTurn) {
    setDraft(turn.message);
    const userId = `user:${turn.requestId}`;
    const assistantId = `assistant:${turn.requestId}`;
    setMessages(current =>
      current.filter(message => message.id !== userId && message.id !== assistantId),
    );
  }

  function viewLive() {
    const turn = pending.current;
    if (turn?.mayHaveRun) {
      stream.current?.close();
      setState("disconnected");
      setCanReconnect(false);
      setError("The original turn remains unconfirmed. Keep viewing or continue here to recover the same request.");
      router.refresh();
      return;
    }
    if (turn) restoreDraft(turn);
    pending.current = null;
    controlRequest.current = null;
    stream.current?.close();
    controlBlocked.current = false;
    setControlConflict(false);
    setConfirmingTakeover(false);
    setTakeoverPassword("");
    setControlOperation(null);
    activeControlOperationId.current = null;
    setState("idle");
    setError(null);
    router.refresh();
  }

  function finishTakeover(operation: WorkBranchControlOperationV2, turn: PendingTurn) {
    activeControlOperationId.current = null;
    setControlOperation(null);
    controlRequest.current = null;
    if (operation.attachment_id !== workIdentity.current.attachmentId) {
      setError("The Work connection changed. Confirm again to take control here.");
      return;
    }
    if (operation.state === "succeeded") {
      onControlResult?.(operation);
      controlBlocked.current = false;
      setControlConflict(false);
      setConfirmingTakeover(false);
      setError(null);
      connect(turn);
      return;
    }
    if (operation.outcome === "aborted") {
      setConfirmingTakeover(false);
      setError("Taking control was stopped. Refresh to confirm the recorded Work status.");
      return;
    }
    if (operation.outcome === "head_conflict" || operation.outcome === "branch_revision_conflict") {
      if (operation.control_basis && onControlResult) {
        onControlResult(operation);
        setError("The Work changed. Confirm again to take control from the latest saved point.");
      } else {
        setError("The Work changed. Select Reconnect to Work before trying again.");
      }
      return;
    }
    setError("This Work is still running elsewhere. You can keep viewing it here.");
  }

  async function observeTakeover(operationId: string, turn: PendingTurn) {
    let attempt = 0;
    while (mounted.current && activeControlOperationId.current === operationId) {
      const delay = Math.min(350 * 2 ** Math.floor(attempt / 4), 2_000);
      await new Promise((resolve) => window.setTimeout(resolve, delay));
      if (!mounted.current || activeControlOperationId.current !== operationId) return;
      const result = await observeWorkBranchControlAction({ workId, branchId, operationId });
      if (!mounted.current || activeControlOperationId.current !== operationId) return;
      if (!result.ok) {
        setError("Could not refresh the recorded taking-control status. Refresh before trying again.");
        return;
      }
      setControlOperation(result.operation);
      if (result.operation.state !== "pending") {
        finishTakeover(result.operation, turn);
        return;
      }
      attempt += 1;
    }
  }

  async function abortTakeover() {
    const operationId = activeControlOperationId.current;
    if (!operationId || abortingControl) return;
    setAbortingControl(true);
    try {
      const result = await abortWorkBranchControlAction({ workId, branchId, operationId });
      if (!mounted.current || activeControlOperationId.current !== operationId) return;
      if (result.ok) {
        activeControlOperationId.current = null;
        controlRequest.current = null;
        setControlOperation(null);
        setTakingControl(false);
        setConfirmingTakeover(false);
        setError("Taking control was stopped. Refresh to confirm the recorded Work status.");
      } else {
        setError(
          result.code === "control_operation_not_abortable"
            ? "Taking control has already started and cannot be stopped here. Refresh to see its status."
            : "Could not confirm whether taking control stopped. Refresh to see the recorded status.",
        );
      }
    } catch {
      if (mounted.current && activeControlOperationId.current === operationId) {
        setError("Could not confirm whether taking control stopped. Refresh to see the recorded status.");
      }
    } finally {
      if (mounted.current) setAbortingControl(false);
    }
  }

  async function checkTakeover() {
    const turn = pending.current;
    const operationId = activeControlOperationId.current;
    if (!turn || !operationId || takingControl) return;
    setTakingControl(true);
    try {
      await observeTakeover(operationId, turn);
    } catch {
      if (mounted.current) {
        setError("Could not refresh the recorded taking-control status. Refresh before trying again.");
      }
    } finally {
      if (mounted.current) setTakingControl(false);
    }
  }

  async function continueHere() {
    const turn = pending.current;
    if (
      !turn ||
      !attachmentId ||
      branchRevision === undefined ||
      !controlBasis ||
      takeoverPassword.length === 0 ||
      takingControl
    ) {
      return;
    }
    setTakingControl(true);
    setError(null);
    const request = controlRequest.current ?? {
      workId,
      branchId,
      attachmentId,
      requestId: `web-work-control:${crypto.randomUUID()}`,
      expectedBranchRevision: branchRevision,
      expectedControlBasis: controlBasis,
    };
    // A reauthentication proof may be renewed. The control request stays exact.
    controlRequest.current = request;
    try {
      // A failed exchange may already have consumed the one-time evidence.
      // Do not leave it available for an accidental retry.
      if (takeoverMethod.method === "memoria") setTakeoverPassword("");
      const result = await forceTakeoverWorkBranchAction({
        ...request,
        ...(takeoverMethod.method === "memoria" ? { memoriaProof: takeoverPassword } : { password: takeoverPassword }),
      });
      if (!mounted.current || pending.current !== turn) return;
      if (!result.ok) {
        if (
          !result.retryable &&
          result.code !== "reauthentication_required" &&
          result.status !== 403
        ) {
          controlRequest.current = null;
        }
        setError(
          result.status === 401
              ? "Identity verification was not accepted or your sign-in expired. The Work stayed on the other device."
            : result.code === "reauthentication_required" || result.status === 403
              ? "Identity verification was not accepted. The Work stayed on the other device."
            : result.code === "attachment_fenced"
              ? "The Work connection expired. Select Reconnect to Work, then try again."
              : result.retryable
                ? "This Work could not be continued here yet. You can safely try again."
                : "This Work could not continue on this device.",
        );
        return;
      }
      setTakeoverPassword("");
      const operation = result.operation;
      if (operation.state === "pending") {
        activeControlOperationId.current = operation.operation_id;
        setControlOperation(operation);
        setError("Taking control here…");
        await observeTakeover(operation.operation_id, turn);
        return;
      }
      finishTakeover(operation, turn);
    } catch {
      if (mounted.current) {
        setError("Taking control could not be confirmed. Refresh to see the recorded status before retrying.");
      }
    } finally {
      if (mounted.current) setTakingControl(false);
    }
  }

  const busy = pending.current !== null || pendingInteraction != null;
  return (
    <section className="rounded-card border border-border/80 bg-surface shadow-[0_1px_2px_rgba(15,23,42,0.025)]">
      {messages.length > 0 ? (
        <div className="space-y-5 border-b border-border/70 px-5 py-5">
          {messages.map((message) => (
            <div
              key={message.id}
              className={message.role === "user" ? "ml-auto max-w-[85%]" : "max-w-[92%]"}
            >
              <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-text-muted">
                {message.role === "user" ? "You" : "Astra"}
              </p>
              {message.text ? (
                <div className="astra-markdown mt-1 text-sm leading-6 text-text">
                  <ReactMarkdown
                    remarkPlugins={markdownRemarkPlugins}
                    rehypePlugins={markdownRehypePlugins}
                  >
                    {message.text}
                  </ReactMarkdown>
                </div>
              ) : busy && message.id === assistantMessageId.current ? (
                <p className="mt-1 text-sm leading-6 text-text-muted">Working…</p>
              ) : null}
            </div>
          ))}
        </div>
      ) : null}

      {pendingInteraction ? (
        <div key={interactionKey} className="border-b border-accent/20 bg-accent/5 px-5 py-4" role="status">
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div>
              <p className="text-sm font-semibold text-text">
                {pendingInteraction.kind === "approval" ? "Astra needs approval" : "Astra needs your answer"}
              </p>
              <p className="mt-1 text-xs leading-5 text-text-secondary">
                Answer this request from the current Work. It does not move execution to this device.
              </p>
            </div>
            <span className="rounded-full border border-accent/20 px-2 py-1 text-[11px] font-medium text-accent">
              {pendingInteraction.kind === "approval" ? "Approval" : "Question"}
            </span>
          </div>

          {pendingInteraction.kind === "approval" ? (
            <div className="mt-3 rounded-control border border-border/70 bg-surface px-3 py-3">
              <p className="text-sm font-medium text-text">
                {pendingInteraction.display_label ?? pendingInteraction.tool ?? "Requested action"}
              </p>
              {pendingInteraction.detail || pendingInteraction.path ? (
                <pre className="mt-1 max-h-48 overflow-auto whitespace-pre-wrap text-xs leading-5 text-text-secondary">
                  {pendingInteraction.detail ?? pendingInteraction.path}
                </pre>
              ) : null}
              <div className="mt-3 flex flex-wrap gap-2">
                <Button
                  size="sm"
                  onClick={() => void answerInteraction({ kind: "approval", decision: "allow", approvalKind: pendingInteraction.approval_kind ?? undefined })}
                  disabled={interactionSubmitting || !attachmentId}
                >
                  Allow this request
                </Button>
                <Button
                  size="sm"
                  variant="secondary"
                  onClick={() => void answerInteraction({ kind: "approval", decision: "deny" })}
                  disabled={interactionSubmitting || !attachmentId}
                >
                  Deny
                </Button>
              </div>
            </div>
          ) : (
            <div className="mt-3 space-y-3">
              {questions.map(({ question, key, questionLabel }) => {
                const options = question.options ?? [];
                const value = promptAnswers[key];
                const freeformKey = `${key}:other`;
                const selectedValues = Array.isArray(value) ? value : [];
                const showOther =
                  question.allow_freeform === true &&
                  ((!question.multi_select && value === PROMPT_OTHER_VALUE) ||
                    (question.multi_select && selectedValues.includes(PROMPT_OTHER_VALUE)));
                return (
                  <fieldset
                    key={key}
                    className="block rounded-control border border-border/70 bg-surface px-3 py-3"
                  >
                    <legend className="text-sm font-medium text-text">{questionLabel}</legend>
                    {options.length > 0 && !question.multi_select ? (
                      <select
                        aria-label={questionLabel}
                        value={typeof value === "string" ? value : ""}
                        onChange={(event) =>
                          setPromptAnswers((current) => ({ ...current, [key]: event.target.value }))
                        }
                        className="mt-2 block w-full rounded-control border border-border bg-surface px-3 py-2 text-sm text-text outline-none focus:border-accent"
                        disabled={interactionSubmitting || !attachmentId}
                      >
                        <option value="">Choose an answer</option>
                        {options.map((option, optionIndex) => {
                          const label = promptOptionLabel(option);
                          return <option key={`${key}:${optionIndex}`} value={label}>{label}</option>;
                        })}
                        {question.allow_freeform ? <option value={PROMPT_OTHER_VALUE}>Other…</option> : null}
                      </select>
                    ) : options.length > 0 && question.multi_select ? (
                      <div className="mt-2 space-y-2">
                        {options.map((option, optionIndex) => {
                          const label = promptOptionLabel(option);
                          const checked = selectedValues.includes(label);
                          return (
                            <label key={`${key}:${optionIndex}`} className="flex items-start gap-2 text-sm text-text-secondary">
                              <input
                                type="checkbox"
                                checked={checked}
                                onChange={(event) =>
                                  setPromptAnswers((current) => {
                                    const selected = Array.isArray(current[key]) ? current[key] as string[] : [];
                                    return {
                                      ...current,
                                      [key]: event.target.checked
                                        ? [...selected, label]
                                        : selected.filter((item) => item !== label),
                                    };
                                  })
                                }
                                disabled={interactionSubmitting || !attachmentId}
                              />
                              <span>
                                <span className="block text-text">{label}</span>
                                {typeof option !== "string" && option.description ? (
                                  <span className="block text-xs text-text-muted">{option.description}</span>
                                ) : null}
                              </span>
                            </label>
                          );
                        })}
                        {question.allow_freeform ? (
                          <label className="flex items-start gap-2 text-sm text-text-secondary">
                            <input
                              type="checkbox"
                              checked={selectedValues.includes(PROMPT_OTHER_VALUE)}
                              onChange={(event) =>
                                setPromptAnswers((current) => {
                                  const selected = Array.isArray(current[key]) ? current[key] as string[] : [];
                                  return {
                                    ...current,
                                    [key]: event.target.checked
                                      ? [...selected, PROMPT_OTHER_VALUE]
                                      : selected.filter((item) => item !== PROMPT_OTHER_VALUE),
                                  };
                                })
                              }
                              disabled={interactionSubmitting || !attachmentId}
                            />
                            <span>Other answer</span>
                          </label>
                        ) : null}
                      </div>
                    ) : (
                      <input
                        aria-label={questionLabel}
                        value={typeof value === "string" ? value : ""}
                        onChange={(event) =>
                          setPromptAnswers((current) => ({ ...current, [key]: event.target.value }))
                        }
                        placeholder={question.multi_select ? "Enter answers separated by commas" : "Type your answer"}
                        className="mt-2 block w-full rounded-control border border-border bg-surface px-3 py-2 text-sm text-text outline-none focus:border-accent"
                        disabled={interactionSubmitting || !attachmentId}
                      />
                    )}
                    {showOther ? (
                      <input
                        aria-label={`${questionLabel} (Other answer)`}
                        value={typeof promptAnswers[freeformKey] === "string" ? promptAnswers[freeformKey] as string : ""}
                        onChange={(event) =>
                          setPromptAnswers((current) => ({ ...current, [freeformKey]: event.target.value }))
                        }
                        placeholder="Type your answer"
                        className="mt-2 block w-full rounded-control border border-border bg-surface px-3 py-2 text-sm text-text outline-none focus:border-accent"
                        disabled={interactionSubmitting || !attachmentId}
                      />
                    ) : null}
                  </fieldset>
                );
              })}
              <div className="flex flex-wrap gap-2">
                <Button
                  size="sm"
                  onClick={submitPrompt}
                  disabled={interactionSubmitting || !attachmentId || questions.length === 0}
                >
                  Submit answer
                </Button>
                <Button
                  size="sm"
                  variant="secondary"
                  onClick={() => void answerInteraction({ kind: "user_prompt", cancelled: true })}
                  disabled={interactionSubmitting || !attachmentId}
                >
                  Cancel request
                </Button>
              </div>
            </div>
          )}
          {!attachmentId ? (
            <p className="mt-3 text-xs text-warning">Connect to continue before answering this request.</p>
          ) : null}
        </div>
      ) : null}

      {error ? (
        <div
          role="alert"
          className={`flex flex-wrap items-center gap-3 border-b px-4 py-3 text-sm ${
            controlConflict
              ? "border-warning/25 bg-warning/5 text-text"
              : "border-danger/20 bg-danger/5 text-danger"
          }`}
        >
          <span className="min-w-0 flex-1">{error}</span>
          {controlConflict && branchRevision !== undefined && controlBasis ? (
            confirmingTakeover ? (
              <div className="basis-full rounded-control border border-warning/20 bg-surface px-3 py-3">
                {controlOperation ? (
                  <div className="flex flex-wrap items-center gap-3">
                    <p className="min-w-0 flex-1 text-xs leading-5 text-text-secondary">
                      {takeoverPhaseLabel(controlOperation)}
                    </p>
                    {!takingControl ? (
                      <Button size="sm" onClick={() => void checkTakeover()}>
                        Check again
                      </Button>
                    ) : null}
                    {controlOperation.progress?.abortable ? (
                      <Button
                        size="sm"
                        variant="secondary"
                        onClick={() => void abortTakeover()}
                        disabled={abortingControl}
                      >
                        {abortingControl ? "Stopping…" : "Stop taking control"}
                      </Button>
                    ) : null}
                  </div>
                ) : (
                  <>
                    <p className="text-xs leading-5 text-text-secondary">
                      Continuing here stops work on the other device. Any uncertain external
                      effects are kept for review and are not repeated automatically.
                    </p>
                    <div className="mt-3 flex flex-wrap items-center gap-2">
                      {takeoverMethod.method === "memoria" ? (
                        <a className="basis-full text-sm text-accent underline" href={`${takeoverMethod.verification_url}?purpose=session_forced_takeover`} target="_blank" rel="noopener noreferrer">
                          Verify your identity by email, then paste the one-time proof below
                        </a>
                      ) : null}
                      <input
                        type="password"
                        value={takeoverPassword}
                        onChange={(event) => setTakeoverPassword(event.target.value)}
                        onKeyDown={(event) => {
                          if (event.key === "Enter") {
                            event.preventDefault();
                            void continueHere();
                          }
                        }}
                        autoComplete={takeoverMethod.method === "memoria" ? "off" : "current-password"}
                        placeholder={takeoverMethod.method === "memoria" ? "One-time verification proof" : "Confirm with your password"}
                        aria-label={takeoverMethod.method === "memoria" ? "One-time verification proof" : "Password"}
                        className="min-w-56 flex-1 rounded-control border border-border bg-surface px-3 py-2 text-sm text-text outline-none focus:border-accent"
                      />
                      <Button
                        size="sm"
                        onClick={() => void continueHere()}
                        disabled={takingControl || takeoverPassword.length === 0}
                      >
                        {takingControl ? "Taking control…" : "Confirm"}
                      </Button>
                      <Button
                        size="sm"
                        variant="secondary"
                        onClick={() => {
                          setConfirmingTakeover(false);
                          setTakeoverPassword("");
                        }}
                        disabled={takingControl}
                      >
                        Cancel
                      </Button>
                    </div>
                  </>
                )}
              </div>
            ) : (
              <div className="flex items-center gap-2">
                <Button size="sm" variant="secondary" onClick={viewLive}>
                  Keep viewing
                </Button>
                <Button size="sm" disabled={takingControl} onClick={async () => {
                  setTakingControl(true);
                  try {
                    setTakeoverMethod(await getWorkReauthenticationOptionsAction());
                    setTakeoverPassword("");
                    setConfirmingTakeover(true);
                  } catch {
                    setError("Unable to load identity verification. Please try again.");
                  } finally { setTakingControl(false); }
                }}>
                  Continue here
                </Button>
              </div>
            )
          ) : null}
          {canReconnect && pending.current ? (
            <Button
              size="sm"
              variant="secondary"
              leadingIcon={RotateCcw}
              onClick={() => pending.current && connect(pending.current)}
            >
              Reconnect
            </Button>
          ) : null}
        </div>
      ) : null}

      <div className="p-3">
        <textarea
          value={draft}
          onChange={(event) => setDraft(event.target.value)}
          onKeyDown={(event) => {
            if (event.key === "Enter" && !event.shiftKey) {
              if (isImeConfirmation(event.nativeEvent)) return;
              event.preventDefault();
              submit();
            }
          }}
          disabled={busy || !attachmentId}
          rows={3}
          className="block min-h-24 w-full resize-y bg-transparent px-2 py-2 text-sm leading-6 text-text outline-none placeholder:text-text-muted disabled:opacity-60"
          placeholder={attachmentId ? "Guide this Work…" : "Reconnect to continue this Work…"}
          aria-label="Guide this Work"
        />
        <div className="mt-2 flex items-center justify-between gap-3 px-1">
          <p className="text-xs text-text-muted">
            {state === "connecting"
              ? "Connecting…"
              : state === "working"
                ? "Working…"
                : state === "waiting"
                  ? pending.current || pendingInteraction
                    ? "Waiting for a required input or capability"
                    : "Execution delegated · Waiting for the delegated work"
                  : "Enter to send · Shift+Enter for a new line"}
          </p>
          <button
            type="button"
            onClick={submit}
            disabled={busy || !attachmentId || draft.trim().length === 0}
            className="inline-flex size-9 shrink-0 items-center justify-center rounded-full bg-text text-white transition hover:bg-text/90 disabled:opacity-35"
            aria-label="Send guidance"
          >
            <ArrowUp className="size-4" />
          </button>
        </div>
      </div>
    </section>
  );
}
