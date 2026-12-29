import type { ChatDetail, RunTarget, StopRunRequest } from "@/lib/api/types";

export function validRunBindingId(id: unknown): id is string {
  return typeof id === "string" && id.length > 0 && id.length <= 512 &&
    id.trim() === id && !/[\x00-\x1f\x7f]/.test(id);
}

export function isRunTarget(value: unknown): value is RunTarget {
  return !!value && typeof value === "object" && !Array.isArray(value) &&
    "sessionId" in value && validRunBindingId(value.sessionId) &&
    "runId" in value && validRunBindingId(value.runId);
}

/** The selected control target; cursor and status progress do not change ownership. */
export type ChatRunBinding = StopRunRequest & { chatId: string };

export function chatRunBinding(detail: ChatDetail): ChatRunBinding | null {
  return detail.activeRun?.runId ? {
    chatId: detail.chat.id,
    sessionId: detail.session?.backendSessionId ?? detail.chat.id,
    runId: detail.activeRun.runId,
    assistantMessageId: detail.activeRun.assistantMessageId ?? null,
  } : null;
}

export function sameChatRun(left: ChatRunBinding | null, right: ChatRunBinding | null) {
  return left === right || !!left && !!right && left.chatId === right.chatId &&
    left.sessionId === right.sessionId && left.runId === right.runId;
}

export function sameRunBinding(left: ChatRunBinding | null, right: ChatRunBinding | null) {
  return sameChatRun(left, right) && left?.assistantMessageId === right?.assistantMessageId;
}

export type ChatActiveRunSource = "backend_poll" | "stream" | "local_mutation";

export type ChatActiveRunRecord = NonNullable<ChatDetail["activeRun"]> & {
  source: ChatActiveRunSource;
  observedAt: string;
};

function nowIso(): string {
  return new Date().toISOString();
}

export function normalizeNextEventIndex(value: unknown): number | null {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) {
    return null;
  }
  return Math.trunc(value);
}

export function maxNextEventIndex(
  left: number | null | undefined,
  right: number | null | undefined,
): number | null {
  const normalizedLeft = normalizeNextEventIndex(left);
  const normalizedRight = normalizeNextEventIndex(right);
  if (normalizedLeft === null) {
    return normalizedRight;
  }
  if (normalizedRight === null) {
    return normalizedLeft;
  }
  return Math.max(normalizedLeft, normalizedRight);
}

export function makeActiveRunRecord(
  activeRun: NonNullable<ChatDetail["activeRun"]>,
  source: ChatActiveRunSource,
  observedAt = nowIso(),
): ChatActiveRunRecord {
  const assistantMessageId =
    typeof activeRun.assistantMessageId === "string" &&
    activeRun.assistantMessageId.trim()
      ? activeRun.assistantMessageId
      : null;
  const nextEventIndex = normalizeNextEventIndex(activeRun.nextEventIndex);
  return {
    runId: activeRun.runId,
    clientMessageId: activeRun.clientMessageId,
    status: activeRun.status,
    waitingFor: activeRun.waitingFor ?? null,
    ...(assistantMessageId ? { assistantMessageId } : {}),
    ...(nextEventIndex !== null ? { nextEventIndex } : {}),
    source,
    observedAt,
  };
}

export function mergeRunStreamBinding(
  activeRun: ChatActiveRunRecord,
  existing?: NonNullable<ChatDetail["activeRun"]>,
): ChatActiveRunRecord {
  if (!existing || existing.runId !== activeRun.runId) return activeRun;
  const clientMessageId = activeRun.clientMessageId ?? existing.clientMessageId;
  if (activeRun.assistantMessageId && activeRun.assistantMessageId !== existing.assistantMessageId) {
    return { ...activeRun, clientMessageId };
  }
  const assistantMessageId =
    activeRun.assistantMessageId ?? existing.assistantMessageId;
  const nextEventIndex = maxNextEventIndex(
    activeRun.nextEventIndex,
    existing.nextEventIndex,
  );
  return {
    ...activeRun,
    clientMessageId,
    ...(assistantMessageId ? { assistantMessageId } : {}),
    ...(nextEventIndex !== null ? { nextEventIndex } : {}),
  };
}

export function mergeStreamRunUpdate(
  run: NonNullable<ChatDetail["activeRun"]>,
  existingActiveRun: ChatDetail["activeRun"],
): NonNullable<ChatDetail["activeRun"]> {
  return mergeRunStreamBinding(makeActiveRunRecord(run, "stream"), existingActiveRun);
}
