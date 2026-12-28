import { WebApiError } from "@/lib/api/errors";
import type { StreamEventState } from "@/lib/api/stream-event-handler";
import { appendRunFailure, resumeStreamProjection } from "@/lib/api/stream-event-helpers";
import { AstraApiError, isArtifactPublicationV1, normalizeRunWaitingFor } from "@astra/sdk";
import { appendExplainFact, markExplainGap, beginExplainRepair, finishExplainRepair } from "@/lib/explain-analyze-observation";
import type { RuntimeConfig } from "@/lib/runtime-config";
import {
  artifactsFromValues,
  mergeChatArtifacts,
} from "@/lib/api/stream-artifacts";
import {
  type RunListResponse,
  type RunStatus,
  type RuntimeSessionListCursor,
  type RuntimeSessionListResponse,
  type RuntimeSessionResponse,
  type RuntimeTranscriptItemResponse,
} from "@astra/sdk";
import {
  activeRunPriority,
  isTerminalChatRunStatus,
  runBlocksChatTurn,
} from "@/lib/chat-run-state";
import {
  RuntimeClientError,
  runtimeErrorDetail,
} from "@/lib/runtime-client/errors";
import {
  WebRuntimeClient,
  getRuntimeClient,
  requireRuntimeClient,
} from "@/lib/runtime-client/server";
import {
  messageWorkspace,
  normalizeWorkspaceSelection,
  runWorkspace,
  sameWorkspaceSelection,
  validateWorkspaceAuthority,
} from "@/lib/workspace-authority";
import type {
  ChatDetail,
  StopRunRequest,
  ChatListResponse,
  ChatMessage,
  ChatSummary,
  ComposerOptions,
  CreateProjectRequest,
  KnowledgeFile,
  ProjectDetail,
  ProjectListResponse,
  ProjectSummary,
  QueueRunInputRequest,
  RunTarget,
  RecentItem,
  SearchResponse,
  SidebarData,
  WorkspaceSelection,
} from "@/lib/api/types";
import {
  makeActiveRunRecord,
  sameChatRun,
  sameRunBinding,
  type ChatRunBinding,
  mergeRunStreamBinding,
  normalizeNextEventIndex,
  type ChatActiveRunRecord,
} from "@/lib/api/active-run-merge";
import { settleRuntimeCancel } from "@/lib/api/runtime-cancel-settlement";
import { WEB_SESSION_READ_TIMEOUT_MS } from "@/lib/api/chat-read";
import { graphemePrefix } from "@/lib/utils/graphemes";

type ChatRecord = ChatSummary & {
  createdAt: string;
  archivedAt?: string | null;
  backendSessionId?: string | null;
  messages: ChatMessage[];
  streamProjection?: ChatStreamProjection;
  workspaceSelection?: WorkspaceSelection;
  activeRun?: ChatActiveRunRecord;
  settledRun?: ChatDetail["settledRun"];
  // An acknowledged local metadata edit fences older Session-missing reads, including A-B-A.
  metadataRevision?: number;
  locallyStoppedRuns?: Record<string, string>;
  pendingTurn?: {
    messageId: string;
    content: string;
    options: ComposerOptions;
  };
};

type ChatStreamProjection = {
  assistantMessageId: string;
  sessionId: string;
  state: StreamEventState;
  writer?: AbortController;
};

export type ChatStreamProjectionLease = {
  ownerUserId: string;
  chatId: string;
  projection: ChatStreamProjection;
  writer: AbortController;
};

export class ChatStreamProjectionError extends Error {
  constructor(readonly code: "stream_projection_busy" | "stream_continuation_unavailable") {
    super(code === "stream_projection_busy"
      ? "This message is already being observed by another connection."
      : "The complete stream continuation is unavailable. Reopen the session to inspect its recorded state.");
  }
}

/** One current raw projection, owned by the existing chat rather than a physical reader. */
export function claimChatStreamProjection(ownerUserId: string, chatId: string, assistantMessageId: string,
  writer: AbortController, binding: { sessionId: string; runId?: string; nextEventIndex?: number }) {
  const chat = getStore(ownerUserId).chats.find(item => item.id === chatId);
  if (!chat?.messages.some(message => message.id === assistantMessageId && message.role === "assistant")) {
    throw new ChatStreamProjectionError("stream_continuation_unavailable");
  }
  const projection = chat.streamProjection;
  if (projection?.writer && !projection.writer.signal.aborted) {
    throw new ChatStreamProjectionError("stream_projection_busy");
  }
  if (projection && (projection.assistantMessageId !== assistantMessageId ||
    projection.sessionId && binding.sessionId && projection.sessionId !== binding.sessionId ||
    binding.runId && projection.state.runId !== binding.runId)) {
    throw new ChatStreamProjectionError("stream_continuation_unavailable");
  }
  if (!projection) throw new ChatStreamProjectionError("stream_continuation_unavailable");
  if (projection.state.protocolError || (binding.nextEventIndex ?? 0) > (projection.state.nextEventIndex ?? 0)) {
    throw new ChatStreamProjectionError("stream_continuation_unavailable");
  }
  projection.writer = writer;
  return { ownerUserId, chatId, projection, writer } satisfies ChatStreamProjectionLease;
}

export function withChatStreamProjection(lease: ChatStreamProjectionLease, apply: () => void): boolean {
  const chat = getStore(lease.ownerUserId).chats.find(item => item.id === lease.chatId);
  if (chat?.streamProjection !== lease.projection || lease.projection.writer !== lease.writer ||
    lease.writer.signal.aborted) return false;
  try { apply(); } catch (error) { lease.projection.state.protocolError = true; throw error; }
  return true;
}

export function releaseChatStreamProjection(lease: ChatStreamProjectionLease) {
  if (lease.projection.writer === lease.writer) lease.projection.writer = undefined;
}

function discardChatStreamProjection(chat: ChatRecord) {
  chat.streamProjection?.writer?.abort();
  chat.streamProjection = undefined;
}

function runChanged(message: string) {
  return new WebApiError(409, message, "run_changed");
}

type ProjectRecord = ProjectDetail["project"];

type Store = {
  projects: ProjectRecord[];
  chats: ChatRecord[];
  files: Record<string, KnowledgeFile[]>;
  pendingSessionCreations?: Map<string, Promise<string>>;
};

const LOCAL_ACTIVE_RUN_GRACE_MS = 30_000;
const LOCAL_CANCELLING_STATUS_GRACE_MS = 15_000;
const LOCAL_STOPPED_RUN_GRACE_MS = 30 * 60_000;
const SESSION_SYNC_PAGE_SIZE = 200;
const RUN_SYNC_PAGE_SIZE = 200;
const CHAT_HISTORY_LIMIT = 200;
const WEB_CHAT_SOURCE = "web_v1";
const SIDEBAR_RECENT_LIMIT = 80;
const SIDEBAR_ARCHIVED_LIMIT = 50;
const MAX_DEFERRED_INPUT_CHARS = 20_000;
const LEGACY_LOCAL_CHAT_IDS = new Set(["chat-web-agent-notes"]);
const WORKSPACE_SELECTION_METADATA_KEY = "workspace_selection";

export type ModelOfferingSelectionErrorCode =
  | "invalid_selection"
  | "authentication_required";

export class ModelOfferingSelectionError extends Error {
  constructor(
    readonly code: ModelOfferingSelectionErrorCode,
    message: string,
  ) {
    super(message);
    this.name = "ModelOfferingSelectionError";
  }
}

function runtimeOperationError(operation: string, error: unknown) {
  return new Error(`${operation}: ${runtimeErrorDetail(error)}`, { cause: error });
}

export function requireSelectedOfferingId(model?: string | null): string {
  const normalized = model?.trim();
  if (!normalized) {
    throw new ModelOfferingSelectionError(
      "invalid_selection",
      "Select an available Model Offering before starting a turn.",
    );
  }
  return normalized;
}

declare global {
  var __astraWebStores: Record<string, Store> | undefined;
}

const DEFAULT_STORE_SCOPE = "offline";

function nowIso() {
  return new Date().toISOString();
}

function isStoppableAssistantMessage(message: ChatMessage) {
  return (
    message.role === "assistant" &&
    message.status !== "failed" &&
    (message.status === "streaming" ||
      message.reasoningStatus === "streaming" ||
      message.status === undefined)
  );
}

function stoppedAssistantMessageController(assistantMessageId: string | null) {
  let snapshot: { message: ChatMessage; applied: ChatMessage; lastMessageAt: string;
    lastMessagePreview: ChatRecord["lastMessagePreview"]; appliedAt: string } | undefined;
  return {
    complete(chat: ChatRecord) {
      if (snapshot || !assistantMessageId) return false;
      const message = chat.messages.find(item => item.id === assistantMessageId && isStoppableAssistantMessage(item));
      if (!message) return false;
      const previous = { ...message };
      const timestamp = nowIso();
      Object.assign(message, {
        content: message.content.trim()
          ? `${message.content}${message.content.endsWith("\n") ? "" : "\n"}\nStopped.` : "Stopped.",
        status: "complete", completedAt: timestamp, reasoningStatus: "complete",
      });
      snapshot = { message: previous, applied: { ...message }, lastMessageAt: chat.lastMessageAt,
        lastMessagePreview: chat.lastMessagePreview, appliedAt: timestamp };
      chat.lastMessageAt = timestamp;
      chat.lastMessagePreview = message.content;
      return true;
    },
    restore(chat: ChatRecord) {
      if (!snapshot) return;
      const { message: previous, applied } = snapshot;
      const message = chat.messages.find(item => item.id === previous.id);
      if (!message) return;
      Object.assign(message, Object.fromEntries((["content", "status", "completedAt", "reasoningStatus"] as const)
        .filter(key => message[key] === applied[key]).map(key => [key, previous[key]])));
      if (chat.lastMessageAt === snapshot.appliedAt) chat.lastMessageAt = snapshot.lastMessageAt;
      if (chat.lastMessagePreview === applied.content) chat.lastMessagePreview = snapshot.lastMessagePreview;
    },
  };
}

function titleFromMessage(message: string) {
  const text = message.trim().replace(/\s+/g, " ");
  if (!text) {
    return null;
  }
  return text.length > 56 ? `${graphemePrefix(text, 53)}...` : text;
}

export function normalizedActiveSkills(skills?: string[]) {
  if (!Array.isArray(skills)) {
    return [];
  }
  return [...new Set(skills.map((skill) => skill.trim()).filter(Boolean))].sort(
    (left, right) => left.localeCompare(right),
  );
}

export function normalizedActiveTools(tools?: string[], webSearch = false) {
  const normalized = Array.isArray(tools)
    ? tools.map((tool) => tool.trim()).filter(Boolean)
    : [];
  if (webSearch) {
    normalized.push("web_search", "web_fetch");
  }
  return [...new Set(normalized)].sort((left, right) =>
    left.localeCompare(right),
  );
}

function isFreshLocalActiveRun(
  activeRun: ChatActiveRunRecord,
  now = Date.now(),
) {
  if (activeRun.source === "backend_poll") {
    return false;
  }
  const observedAt = Date.parse(activeRun.observedAt);
  const maxAge =
    activeRun.status.trim().toLowerCase() === "cancelling"
      ? LOCAL_CANCELLING_STATUS_GRACE_MS
      : LOCAL_ACTIVE_RUN_GRACE_MS;
  return Number.isFinite(observedAt) && now - observedAt <= maxAge;
}

function pruneLocallyStoppedRuns(chat: ChatRecord, now = Date.now()) {
  const stoppedRuns = chat.locallyStoppedRuns;
  if (!stoppedRuns) {
    return;
  }
  for (const [runId, observedAt] of Object.entries(stoppedRuns)) {
    const stoppedAt = Date.parse(observedAt);
    if (
      !Number.isFinite(stoppedAt) ||
      now - stoppedAt > LOCAL_STOPPED_RUN_GRACE_MS
    ) {
      delete stoppedRuns[runId];
    }
  }
  if (Object.keys(stoppedRuns).length === 0) {
    chat.locallyStoppedRuns = undefined;
  }
}

function rememberLocallyStoppedRun(chat: ChatRecord, runId: string) {
  pruneLocallyStoppedRuns(chat);
  chat.locallyStoppedRuns = {
    ...(chat.locallyStoppedRuns ?? {}),
    [runId]: nowIso(),
  };
}

function forgetLocallyStoppedRun(chat: ChatRecord, runId: string) {
  if (!chat.locallyStoppedRuns) {
    return;
  }
  delete chat.locallyStoppedRuns[runId];
  if (Object.keys(chat.locallyStoppedRuns).length === 0) {
    chat.locallyStoppedRuns = undefined;
  }
}

function isLocallyStoppedRun(
  chat: ChatRecord | undefined,
  runId: string,
  now = Date.now(),
) {
  const observedAt = chat?.locallyStoppedRuns?.[runId];
  if (!observedAt) {
    return false;
  }
  const stoppedAt = Date.parse(observedAt);
  return (
    Number.isFinite(stoppedAt) && now - stoppedAt <= LOCAL_STOPPED_RUN_GRACE_MS
  );
}

async function reconcileStoppedRun(
  ownerUserId: string,
  runId: string,
  ownedChat: () => ChatRecord | undefined,
  admittedClient?: WebRuntimeClient,
): Promise<void> {
  if (!ownedChat()) return;
  const client = admittedClient ?? await getRuntimeClient({
    auth: "required", operation: `reconcile stopped run ${runId}`,
  }).catch(() => null);
  if (!client || !ownedChat()) return;
  let status: RunStatus;
  try {
    status = await client.sdk.getRunStatus(runId);
  } catch (error) {
    const chat = ownedChat();
    if (!chat) return;
    if (error instanceof RuntimeClientError && error.status && [404, 409, 410].includes(error.status)) {
      forgetLocallyStoppedRun(chat, runId);
      chat.activeRun = undefined;
    } else {
      console.warn("Failed to reconcile stopped run:", runtimeErrorDetail(error));
    }
    return;
  }
  const chat = ownedChat();
  if (!chat || status.runId !== runId || status.sessionId !== backendSessionIdForChat(chat)) return;
  if (isTerminalChatRunStatus(status.status)) {
    forgetLocallyStoppedRun(chat, runId);
    chat.activeRun = undefined;
    // The existing bounded conversation read carries the terminal's Context
    // receipt too. A failed read leaves saving unconfirmed, without retaining
    // a terminal Run as active or delaying the user's next turn.
    try { await syncBackendTranscript(ownerUserId, chat.id, client); }
    catch (error) { console.warn("Failed to read stopped conversation:", runtimeErrorDetail(error)); }
  }
  // Nonterminal polling cannot reverse an admitted local cancellation. The
  // existing stopped-run marker and hydration owner retain that intent.
}

function compareActiveRunDeterministically(
  left: ChatActiveRunRecord,
  right: ChatActiveRunRecord,
) {
  const priorityDelta = activeRunPriority(left) - activeRunPriority(right);
  if (priorityDelta !== 0) {
    return priorityDelta;
  }
  return left.runId.localeCompare(right.runId);
}

function mergeActiveRunRecord(params: {
  existing?: ChatActiveRunRecord;
  backend?: ChatActiveRunRecord;
  backendRunStatuses: Map<string, string>;
  now?: number;
}): ChatActiveRunRecord | undefined {
  const { existing, backend, backendRunStatuses, now = Date.now() } = params;
  if (!existing) return backend;
  if (backend && existing.runId !== backend.runId) return backend;
  if (isTerminalChatRunStatus(backendRunStatuses.get(existing.runId))) return undefined;
  if (!backend) {
    return runBlocksChatTurn(existing.status) && isFreshLocalActiveRun(existing, now)
      ? existing : undefined;
  }
  if (
    existing.source !== "backend_poll" &&
    compareActiveRunDeterministically(existing, backend) >= 0
  ) {
    return existing;
  }
  return mergeRunStreamBinding(backend, existing);
}

function backendSessionIdForChat(chat: ChatRecord) {
  return chat.backendSessionId ?? chat.id;
}

function publicActiveRun(
  chat: ChatRecord,
): ChatDetail["activeRun"] {
  const activeRun = chat.activeRun;
  if (!activeRun) {
    return undefined;
  }
  const assistant = chat.messages.find(message =>
    message.id === activeRun.assistantMessageId && message.role === "assistant");
  const projection = chat.streamProjection;
  const nextEventIndex = assistant && projection && !projection.state.protocolError &&
    projection.assistantMessageId === assistant.id && projection.state.runId === activeRun.runId &&
    projection.sessionId === backendSessionIdForChat(chat)
    ? normalizeNextEventIndex(projection.state.nextEventIndex) : null;
  return {
    runId: activeRun.runId,
    clientMessageId: activeRun.clientMessageId,
    status: activeRun.status,
    waitingFor: activeRun.waitingFor ?? null,
    ...(assistant ? { assistantMessageId: assistant.id } : {}),
    ...(nextEventIndex !== null ? { nextEventIndex } : {}),
  };
}

function hasContinuingStream(chat: ChatRecord): boolean {
  const run = chat.activeRun;
  const state = chat.streamProjection?.state;
  return publicActiveRun(chat)?.nextEventIndex !== undefined &&
    run?.status.trim().toLowerCase() !== "cancelling" && run?.waitingFor !== "cancel_requested" &&
    chat.messages.some(message => message.id === run?.assistantMessageId && message.status === "streaming") &&
    state?.lastStatus === "streaming" && state.runLifecycle !== "finished" &&
    state.runLifecycle !== "paused" && !state.terminalStatus;
}

function seedStore(): Store {
  const now = nowIso();
  const projectId = "project-web-agent";
  return {
    projects: [
      {
        id: projectId,
        name: "Web agent workspace",
        description: "Session durability, context, and remote agent UI notes.",
        instructions:
          "Prefer concise implementation notes. Keep session state durable and auditable.",
        memory: "The user is validating the Astra web agent v1 workflow.",
        visibility: "private",
        starred: true,
        createdAt: now,
        updatedAt: now,
      },
    ],
    chats: [],
    files: {
      [projectId]: [],
    },
  };
}

export function getStore(ownerUserId = DEFAULT_STORE_SCOPE) {
  globalThis.__astraWebStores ??= {};
  globalThis.__astraWebStores[ownerUserId] ??= seedStore();
  const store = globalThis.__astraWebStores[ownerUserId];
  normalizeCanonicalChatIds(store);
  return store;
}

export async function listChats(
  ownerUserId: string,
  params: {
    projectId?: string | null;
    q?: string | null;
    cursor?: string | null;
    limit?: number;
    archived?: boolean;
  },
  client?: WebRuntimeClient,
): Promise<ChatListResponse> {
  await syncBackendSessions(ownerUserId, client);
  const store = getStore(ownerUserId);
  const limit = params.limit ?? 50;
  const offset = Number(params.cursor ?? 0);
  const hasProjectFilter = params.projectId !== undefined;
  const query = params.q?.trim().toLowerCase();
  const archived = params.archived ?? false;
  let items = store.chats.filter((chat) => {
    if (Boolean(chat.archivedAt) !== archived) {
      return false;
    }
    if (hasProjectFilter) {
      const expected =
        params.projectId === "null" ? null : (params.projectId ?? null);
      if (chat.projectId !== expected) {
        return false;
      }
    }
    if (query) {
      const haystack =
        `${chat.title ?? ""} ${chat.lastMessagePreview ?? ""}`.toLowerCase();
      return haystack.includes(query);
    }
    return true;
  });
  items = items.sort((a, b) => b.lastMessageAt.localeCompare(a.lastMessageAt));
  const page = items.slice(offset, offset + limit).map(chatSummary);
  const nextOffset = offset + limit;
  return {
    items: page,
    nextCursor: nextOffset < items.length ? String(nextOffset) : null,
  };
}

export function listProjects(
  ownerUserId: string,
  params: {
    q?: string | null;
    sort?: "activity" | "created" | "name";
    cursor?: string | null;
    limit?: number;
  },
): ProjectListResponse {
  const store = getStore(ownerUserId);
  const limit = params.limit ?? 24;
  const offset = Number(params.cursor ?? 0);
  const query = params.q?.trim().toLowerCase();
  const sort = params.sort ?? "activity";
  let projects = store.projects.filter((project) => {
    if (!query) {
      return true;
    }
    return `${project.name} ${project.description ?? ""}`
      .toLowerCase()
      .includes(query);
  });
  projects = projects.sort((a, b) => {
    if (sort === "name") {
      return a.name.localeCompare(b.name);
    }
    if (sort === "created") {
      return b.createdAt.localeCompare(a.createdAt);
    }
    return b.updatedAt.localeCompare(a.updatedAt);
  });
  const nextOffset = offset + limit;
  return {
    items: projects.slice(offset, nextOffset).map(projectSummary),
    nextCursor: nextOffset < projects.length ? String(nextOffset) : null,
  };
}

export function createProject(
  ownerUserId: string,
  payload: CreateProjectRequest,
) {
  const store = getStore(ownerUserId);
  const timestamp = nowIso();
  const project: ProjectRecord = {
    id: crypto.randomUUID(),
    name: payload.name.trim(),
    description: payload.description?.trim() || null,
    instructions: payload.instructions?.trim() || null,
    memory: null,
    visibility: "private",
    starred: false,
    createdAt: timestamp,
    updatedAt: timestamp,
  };
  store.projects.unshift(project);
  store.files[project.id] = [];
  return projectSummary(project);
}

export function getProject(
  ownerUserId: string,
  projectId: string,
): ProjectDetail | null {
  const store = getStore(ownerUserId);
  const project = store.projects.find((item) => item.id === projectId);
  if (!project) {
    return null;
  }
  return {
    project,
    chats: store.chats
      .filter((chat) => chat.projectId === projectId && !chat.archivedAt)
      .sort((a, b) => b.lastMessageAt.localeCompare(a.lastMessageAt))
      .map(chatSummary),
    files: store.files[projectId] ?? [],
  };
}

export async function getProjectHydrated(
  ownerUserId: string,
  projectId: string,
  client?: WebRuntimeClient,
): Promise<ProjectDetail | null> {
  await syncBackendSessions(ownerUserId, client);
  return getProject(ownerUserId, projectId);
}

export function updateProject(
  ownerUserId: string,
  projectId: string,
  payload: Partial<CreateProjectRequest>,
) {
  const store = getStore(ownerUserId);
  const project = store.projects.find((item) => item.id === projectId);
  if (!project) {
    return null;
  }
  if (payload.name !== undefined) {
    project.name = payload.name.trim();
  }
  if (payload.description !== undefined) {
    project.description = payload.description?.trim() || null;
  }
  if (payload.instructions !== undefined) {
    project.instructions = payload.instructions?.trim() || null;
  }
  project.updatedAt = nowIso();
  return getProject(ownerUserId, projectId);
}

export function setProjectStar(
  ownerUserId: string,
  projectId: string,
  starred: boolean,
) {
  const store = getStore(ownerUserId);
  const project = store.projects.find((item) => item.id === projectId);
  if (!project) {
    return null;
  }
  project.starred = starred;
  project.updatedAt = nowIso();
  return { starred, updatedAt: project.updatedAt };
}

export function addProjectFile(
  ownerUserId: string,
  projectId: string,
  file: File,
): KnowledgeFile | null {
  const store = getStore(ownerUserId);
  if (!store.projects.some((project) => project.id === projectId)) {
    return null;
  }
  const timestamp = nowIso();
  const record: KnowledgeFile = {
    id: crypto.randomUUID(),
    filename: file.name,
    mimeType: file.type || "application/octet-stream",
    sizeBytes: file.size,
    sourceType: "upload",
    indexStatus: "indexed",
    indexedAt: timestamp,
    createdAt: timestamp,
  };
  store.files[projectId] ??= [];
  store.files[projectId].unshift(record);
  touchProjectInStore(store, projectId);
  return record;
}

export function removeProjectFile(
  ownerUserId: string,
  projectId: string,
  fileId: string,
) {
  const store = getStore(ownerUserId);
  const files = store.files[projectId];
  if (!files) {
    return false;
  }
  const before = files.length;
  store.files[projectId] = files.filter((file) => file.id !== fileId);
  if (store.files[projectId].length !== before) {
    touchProjectInStore(store, projectId);
    return true;
  }
  return false;
}

/**
 * Synchronous in-memory snapshot. Route/UI detail reads should prefer
 * getChatHydrated so backend sessions, runs, and transcripts are reconciled.
 */
export function getChat(
  ownerUserId: string,
  chatId: string,
): ChatDetail | null {
  const store = getStore(ownerUserId);
  const chat = store.chats.find((item) => item.id === chatId);
  return chat ? chatDetail(store, chat) : null;
}

function chatDetail(store: Store, chat: ChatRecord): ChatDetail {
  const project = chat.projectId
    ? store.projects.find((item) => item.id === chat.projectId)
    : undefined;
  return {
    chat: {
      id: chat.id,
      title: chat.title,
      projectId: chat.projectId,
      createdAt: chat.createdAt,
      updatedAt: chat.lastMessageAt,
      archivedAt: chat.archivedAt ?? null,
      model: chat.model ?? null,
    },
    messages: chat.messages,
    settledRun: chat.settledRun,
    session: {
      chatId: chat.id,
      backendSessionId: chat.backendSessionId ?? null,
      persisted: Boolean(chat.backendSessionId),
      messageCount: chat.messages.length,
    },
    project: project ? { id: project.id, name: project.name } : undefined,
    activeRun: publicActiveRun(chat),
    pendingTurn: chat.pendingTurn,
    workspaceSelection: chat.workspaceSelection,
    workspaceSelectionExplicit: Boolean(chat.workspaceSelection),
  };
}

export async function getChatHydrated(
  ownerUserId: string,
  chatId: string,
  client?: WebRuntimeClient,
  signal?: AbortSignal,
): Promise<ChatDetail | null> {
  const canonicalId = await syncBackendTranscript(ownerUserId, chatId, client, signal);
  return getChat(ownerUserId, canonicalId ?? chatId);
}

export async function createChatWithMessage(
  ownerUserId: string,
  payload: {
    message: string;
    model: string;
    options: Omit<ComposerOptions, "model">;
    projectId?: string | null;
    workspaceSelection?: WorkspaceSelection | null;
  },
) {
  const store = getStore(ownerUserId);
  const timestamp = nowIso();
  const projectId = payload.projectId ?? null;
  const workspaceSelection = payload.workspaceSelection
    ? normalizeWorkspaceSelection(payload.workspaceSelection)
    : undefined;
  if (
    projectId &&
    !store.projects.some((project) => project.id === projectId)
  ) {
    throw new Error(`Cannot create chat: project ${projectId} was not found.`);
  }
  const title = titleFromMessage(payload.message);
  const userMessage: ChatMessage = {
    id: crypto.randomUUID(),
    role: "user",
    content: payload.message,
    activeSkills: payload.options.activeSkills,
    activeTools: normalizedActiveTools(
      payload.options.activeTools,
      payload.options.webSearch,
    ),
    createdAt: timestamp,
    status: "complete",
  };
  const chat: ChatRecord = {
    id: `web-${crypto.randomUUID()}`,
    title,
    projectId,
    createdAt: timestamp,
    lastMessageAt: timestamp,
    lastMessagePreview: payload.message,
    model: payload.model,
    backendSessionId: null,
    ...(workspaceSelection ? { workspaceSelection } : {}),
    messages: [userMessage],
    activeRun: undefined,
    pendingTurn: {
      messageId: userMessage.id,
      content: payload.message,
      options: {
        ...payload.options,
        model: payload.model,
      },
    },
  };

  store.chats.unshift(chat);
  if (chat.projectId) {
    touchProjectInStore(store, chat.projectId);
  }
  return {
    chatId: chat.id,
    messageId: userMessage.id,
  };
}

export function beginStreamingMessage(
  ownerUserId: string,
  chatId: string,
  payload: {
    content: string;
    options?: ComposerOptions;
    pendingMessageId?: string;
  },
) {
  const store = getStore(ownerUserId);
  const chat = store.chats.find((item) => item.id === chatId);
  if (!chat) {
    return null;
  }
  if (chat.streamProjection?.writer && !chat.streamProjection.writer.signal.aborted &&
    chat.streamProjection.state.runLifecycle !== "finished") {
    throw new ChatStreamProjectionError("stream_projection_busy");
  }

  const timestamp = nowIso();
  const pendingUserMessage =
    payload.pendingMessageId &&
    chat.pendingTurn?.messageId === payload.pendingMessageId
      ? chat.messages.find(
          (item) =>
            item.id === payload.pendingMessageId && item.role === "user",
        )
      : undefined;
  if (payload.pendingMessageId && !pendingUserMessage) {
    return null;
  }
  const userMessage: ChatMessage = pendingUserMessage ?? {
    id: crypto.randomUUID(),
    role: "user",
    content: payload.content,
    activeSkills: payload.options?.activeSkills,
    activeTools: normalizedActiveTools(payload.options?.activeTools, payload.options?.webSearch),
    createdAt: timestamp,
    status: "complete",
  };
  if (pendingUserMessage && payload.options?.activeSkills?.length) {
    pendingUserMessage.activeSkills = payload.options.activeSkills;
  }
  const assistantMessage = streamingAssistantMessage(chat, crypto.randomUUID(), timestamp,
    { sessionId: chat.backendSessionId ?? "", nextEventIndex: 0 });

  if (pendingUserMessage) {
    chat.messages = [...chat.messages, assistantMessage];
    chat.pendingTurn = undefined;
  } else {
    chat.messages = [...chat.messages, userMessage, assistantMessage];
  }
  chat.lastMessageAt = timestamp;
  chat.lastMessagePreview = payload.content;
  commitChatMetadata(ownerUserId, chat, {
    title: chat.title ?? titleFromMessage(payload.content),
    model: chat.model ?? payload.options?.model ?? null,
  });
  if (chat.projectId) {
    touchProjectInStore(store, chat.projectId);
  }

  return {
    userMessage,
    assistantMessage,
    sessionId: chat.id,
  };
}

export function setChatActiveRun(
  ownerUserId: string,
  chatId: string,
  activeRun?: ChatDetail["activeRun"] | ChatActiveRunRecord,
) {
  const store = getStore(ownerUserId);
  const chat = store.chats.find((item) => item.id === chatId);
  if (!chat) {
    return null;
  }
  chat.activeRun = activeRun
    ? mergeRunStreamBinding(
        makeActiveRunRecord(
          activeRun,
          "source" in activeRun ? activeRun.source : "stream",
          "observedAt" in activeRun ? activeRun.observedAt : nowIso(),
        ),
        chat.activeRun,
      )
    : undefined;
  if (activeRun?.runId) {
    forgetLocallyStoppedRun(chat, activeRun.runId);
  }
  return chat.activeRun;
}

export { mergeStreamRunUpdate } from "@/lib/api/active-run-merge";

function deferredRunInputIdempotencyKey(runId: string, userMessageId: string) {
  return `web-deferred:${runId}:${userMessageId}`;
}

function streamingAssistantMessage(chat: ChatRecord, id: string, createdAt: string,
  binding: { sessionId: string; runId?: string; nextEventIndex: number }): ChatMessage {
  chat.settledRun = undefined;
  discardChatStreamProjection(chat);
  chat.streamProjection = { assistantMessageId: id, sessionId: binding.sessionId, state: {
    assistantText: "", assistantRawText: "", reasoningText: "", lastStatus: "streaming",
    protocolError: false, runLifecycle: "running", runId: binding.runId, nextEventIndex: binding.nextEventIndex,
  } };
  return {
    id,
    role: "assistant",
    content: "",
    createdAt,
    status: "streaming",
    reasoning: "",
    reasoningStatus: "streaming",
  };
}

function findAssistantMessageAfter(
  messages: ChatMessage[],
  userMessageId: string,
) {
  const userIndex = messages.findIndex(
    (message) => message.id === userMessageId,
  );
  if (userIndex === -1) {
    return undefined;
  }
  for (const message of messages.slice(userIndex + 1)) {
    if (message.role === "user") break;
    if (message.role === "assistant") return message;
  }
  return undefined;
}

// Input and Resume target the displayed root. The route has already hydrated
// this conversation. A directory refresh here could select a different run.
function selectedRun(chat: ChatRecord, requested: RunTarget) {
  const binding = storedRunBinding(chat);
  if (!binding || binding.runId !== requested.runId || binding.sessionId !== requested.sessionId) {
    throw runChanged("The selected run changed. Review this chat before trying again.");
  }
  return binding;
}

export function deferredInputTooLarge(content: string) {
  // Count code points only when the UTF-16 length is ambiguous.
  return content.length > MAX_DEFERRED_INPUT_CHARS &&
    (content.length > 2 * MAX_DEFERRED_INPUT_CHARS || [...content].length > MAX_DEFERRED_INPUT_CHARS);
}

export async function queueDeferredRunInput(
  ownerUserId: string,
  chatId: string,
  payload: QueueRunInputRequest,
  admittedClient?: WebRuntimeClient,
  signal?: AbortSignal,
) {
  if (deferredInputTooLarge(payload.content)) {
    throw new Error("Deferred input is too large.");
  }
  // Re-read chat after every async boundary to avoid TOCTOU races.
  function findChat(): ChatRecord | undefined {
    return getStore(ownerUserId).chats.find((item) => item.id === chatId);
  }

  let chat = findChat();
  if (!chat) {
    return null;
  }
  const target = selectedRun(chat, payload);

  const userMessageId =
    typeof payload.pendingMessageId === "string" &&
    payload.pendingMessageId.trim()
      ? payload.pendingMessageId.trim()
      : crypto.randomUUID();
  const existingResponse = (current: ChatRecord) => {
    const userMessage = current.messages.find(message => message.id === userMessageId && message.role === "user");
    const assistantMessage = userMessage && findAssistantMessageAfter(current.messages, userMessageId);
    // Idempotent acknowledgement must not reset a live projection or reselect an older message.
    return userMessage && assistantMessage ? { userMessage, assistantMessage, activeRun: publicActiveRun(current) } : undefined;
  };
  const previous = existingResponse(chat);
  if (previous) return previous;

  const activeRunId = target.runId;
  const client = admittedClient ?? await requireRuntimeClient({
    auth: "required",
    operation: `submit deferred run input for ${activeRunId}`,
  });

  // Verify chat hasn't changed after obtaining the client.
  chat = findChat();
  if (!chat?.activeRun || !sameChatRun(storedRunBinding(chat), target)) {
    throw runChanged("The run changed before input could be submitted.");
  }

  let runStatus: RunStatus;
  try {
    runStatus = await client.sdk.getRunStatus(activeRunId, signal);
  } catch (error) {
    signal?.throwIfAborted();
    if (
      error instanceof RuntimeClientError &&
      error.status &&
      [404, 409, 410].includes(error.status)
    ) {
      const current = findChat();
      if (current && sameChatRun(storedRunBinding(current), target)) current.activeRun = undefined;
      throw runChanged("The previous run is no longer active.");
    }
    throw error;
  }

  // Honour cancellation up to dispatch. Once submitted, the receipt still
  // belongs to this run even if the browser has disconnected.
  signal?.throwIfAborted();
  chat = findChat();
  if (!chat?.activeRun || !sameChatRun(storedRunBinding(chat), target)) {
    throw runChanged("The run changed during status check.");
  }

  if (
    runStatus.runId !== activeRunId || runStatus.sessionId !== backendSessionIdForChat(chat) ||
    !runBlocksChatTurn(runStatus.status)
  ) {
    chat.activeRun = undefined;
    throw runChanged("The previous run is no longer active.");
  }
  const bound = runWorkspace(runStatus);
  if (payload.workspace !== undefined) {
    const requested = messageWorkspace(payload.workspace);
    if (requested === undefined) {
      throw new WebApiError(400, "workspace must be a valid file environment selection", "invalid_workspace_selection");
    }
    if (bound === undefined || !sameWorkspaceSelection(requested, bound)) {
      throw new WebApiError(409,
        "An active run's workspace cannot be changed with deferred input. Stop the run, select the workspace, and start again.",
        "workspace_active_run_immutable");
    }
  }
  const error = validateWorkspaceAuthority(payload.content, bound);
  if (error) throw new WebApiError(error.status, error.error, error.code);

  const nextEventIndex = normalizeNextEventIndex(runStatus.eventsCount);
  if (nextEventIndex === null) throw new Error("The run did not supply a valid continuation cursor.");
  const accepted = existingResponse(chat);
  if (accepted) return accepted;
  chat.activeRun = makeActiveRunRecord(
    {
      runId: runStatus.runId,
      status: runStatus.status,
      waitingFor: runStatus.waitingFor ?? null,
      assistantMessageId: chat.activeRun.assistantMessageId ?? null,
      nextEventIndex: chat.activeRun.nextEventIndex ?? null,
    },
    "backend_poll",
  );

  const activeSkills = normalizedActiveSkills(payload.options?.activeSkills);
  const activeTools = normalizedActiveTools(
    payload.options?.activeTools,
    payload.options?.webSearch,
  );
  if (!chat.messages.some(message => message.id === userMessageId && message.role === "user")) {
    const submittedBinding = storedRunBinding(chat);
    try {
      await client.sdk.submitRunInput(activeRunId, {
        idempotencyKey: deferredRunInputIdempotencyKey(
          activeRunId,
          userMessageId,
        ),
        input: {
          content: payload.content,
          active_skills: activeSkills,
          active_tools: activeTools,
        },
      });
    } catch (error) {
      // The SDK reports terminal guidance races directly. Other 409s, such
      // as an intent identity conflict, do not establish that the run ended.
      if (
        (error instanceof AstraApiError && error.status === 409 && error.code === "run_intent_run_terminal") ||
        (error instanceof RuntimeClientError && error.status && [404, 409, 410].includes(error.status))
      ) {
        const current = findChat();
        if (current && sameRunBinding(storedRunBinding(current), submittedBinding)) {
          current.activeRun = undefined;
        }
        throw runChanged("The previous run is no longer active.");
      }
      throw error;
    }
  }

  // Final verification after submitRunInput.
  chat = findChat();
  if (!chat?.activeRun || !sameChatRun(storedRunBinding(chat), target)) {
    throw runChanged("The run changed after input submission.");
  }

  const concurrent = existingResponse(chat);
  if (concurrent) return concurrent;
  const existingUser = chat.messages.find(message => message.id === userMessageId && message.role === "user");
  if (existingUser && chat.messages.slice(chat.messages.indexOf(existingUser) + 1).some(message => message.role === "user")) {
    throw new Error("The queued input was superseded by a newer message.");
  }
  const timestamp = nowIso();
  const userMessage: ChatMessage = existingUser ?? {
    id: userMessageId, role: "user", content: payload.content,
    activeSkills: activeSkills.length ? activeSkills : undefined,
    activeTools: activeTools.length ? activeTools : undefined,
    createdAt: timestamp, status: "complete",
  };
  const assistantMessage = streamingAssistantMessage(chat, crypto.randomUUID(), timestamp,
    { sessionId: runStatus.sessionId, runId: activeRunId, nextEventIndex });
  if (!existingUser) chat.messages.push(userMessage);
  chat.messages.push(assistantMessage);
  chat.lastMessageAt = timestamp;
  chat.lastMessagePreview = payload.content;
  if (chat.projectId) {
    touchProjectInStore(getStore(ownerUserId), chat.projectId);
  }
  chat.activeRun = makeActiveRunRecord(
    {
      runId: chat.activeRun.runId,
      status: "input-queued",
      waitingFor: "user_input",
      assistantMessageId: assistantMessage.id,
      nextEventIndex,
    },
    "local_mutation",
  );

  return {
    userMessage,
    assistantMessage,
    activeRun: publicActiveRun(chat),
  };
}

function storedRunBinding(chat: ChatRecord): ChatRunBinding | null {
  return chat.activeRun?.runId ? {
    chatId: chat.id, sessionId: backendSessionIdForChat(chat), runId: chat.activeRun.runId,
    assistantMessageId: chat.activeRun.assistantMessageId ?? null,
  } : null;
}

export class StaleRunBindingError extends Error {
  constructor() { super("The selected run changed while Stop was in progress."); }
}

export async function stopActiveRun(
  ownerUserId: string,
  chatId: string,
  requested: StopRunRequest,
  options?: { skipSync?: boolean; cancelTimeoutMs?: number; client?: WebRuntimeClient },
) {
  if (!options?.skipSync) await syncBackendSessions(ownerUserId, options?.client);
  const findChat = () => getStore(ownerUserId).chats.find(item => item.id === chatId);
  if (!findChat()) return null;
  const binding: ChatRunBinding = { ...requested, chatId };
  const boundChat = () => {
    const chat = findChat();
    return chat && sameRunBinding(storedRunBinding(chat), binding) ? chat : undefined;
  };
  if (!boundChat()) throw new StaleRunBindingError();
  const client = options?.client ?? await requireRuntimeClient({
    auth: "required", operation: `cancel active run ${binding.runId}`,
  });
  const chat = boundChat();
  if (!chat) throw new StaleRunBindingError();
  const previousRun = chat.activeRun!;
  const cancellingRun = makeActiveRunRecord({ ...previousRun, status: "cancelling" }, "local_mutation");
  chat.activeRun = cancellingRun;
  rememberLocallyStoppedRun(chat, binding.runId);
  const ownedChat = () => {
    const current = boundChat();
    return current?.activeRun === cancellingRun ? current : undefined;
  };
  const message = stoppedAssistantMessageController(binding.assistantMessageId);
  const completeMessage = () => {
    const current = ownedChat();
    if (!current) return;
    if (message.complete(current)) {
      current.streamProjection?.writer?.abort();
      if (current.projectId) touchProjectInStore(getStore(ownerUserId), current.projectId);
    }
  };
  const restore = () => {
    const current = ownedChat();
    if (!current) return;
    forgetLocallyStoppedRun(current, binding.runId);
    message.restore(current);
    current.activeRun = previousRun;
  };
  let cancelPending: boolean;
  const responseDeadline = Date.now() + (options?.cancelTimeoutMs ?? 1_500);
  try {
    const cancellation = client.sdk.cancelRun(binding.runId).then(receipt => {
      const current = ownedChat();
      const assistant = current?.messages.find(item => item.id === binding.assistantMessageId && item.role === "assistant");
      if (assistant) {
        // The receipt observes this exact command. Missing evidence is not loss,
        // and a late response cannot modify a successor Run or assistant.
        if (!receipt || receipt.runId === binding.runId &&
          (receipt.status === "cancelled" || !receipt.executionSettled)) {
          assistant.contextNotSaved = receipt?.executionSettled ? receipt.contextNotSaved ?? null : null;
        }
      }
      return receipt;
    });
    cancelPending = await settleRuntimeCancel(cancellation, Math.max(1, responseDeadline - Date.now()),
      settled => {
        if (settled.status === "completed") {
          completeMessage();
          void reconcileStoppedRun(ownerUserId, binding.runId, ownedChat);
        } else restore();
      });
  } catch (error) {
    restore();
    throw error;
  }
  const current = ownedChat();
  if (cancelPending && current) cancellingRun.waitingFor = "cancel_requested";
  completeMessage();
  if (!cancelPending) {
    // Receipt observation shares the command's response budget. Its guarded
    // read may finish later, but cannot keep the Stop response waiting.
    const reconciliation = reconcileStoppedRun(ownerUserId, binding.runId, ownedChat, client);
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([reconciliation, new Promise<void>(resolve => {
        timeout = setTimeout(resolve, Math.max(0, responseDeadline - Date.now()));
      })]);
    } finally { if (timeout !== undefined) clearTimeout(timeout); }
  }
  const selected = findChat();
  const contextNotSaved = selected?.messages.find(item => item.role === "assistant" && item.contextNotSaved !== undefined &&
    (item.id === binding.assistantMessageId || item.runId === binding.runId))?.contextNotSaved;
  return selected ? { activeRun: publicActiveRun(selected), cancelPending,
    ...(contextNotSaved !== undefined ? { contextNotSaved } : {}) } : null;
}

export async function resumeActiveRun(
  ownerUserId: string,
  chatId: string,
  requested: RunTarget,
  admittedClient?: WebRuntimeClient,
) {
  const store = getStore(ownerUserId);
  const chat = store.chats.find((item) => item.id === chatId);
  if (!chat) {
    return null;
  }
  const binding = selectedRun(chat, requested);
  if (chat.activeRun?.status.trim().toLowerCase() !== "paused") {
    throw new WebApiError(409, "Only paused runs can be resumed.");
  }

  const { runId, sessionId, assistantMessageId } = binding;
  const currentChat = () => {
    const current = getStore(ownerUserId).chats.find(item => item.id === chatId);
    if (!current || !sameRunBinding(storedRunBinding(current), binding)) {
      throw runChanged("The run changed while resume was in progress.");
    }
    return current;
  };
  const client = admittedClient ?? await requireRuntimeClient({
    auth: "required",
    operation: `resume active run ${runId}`,
  });
  const beforeResume = currentChat();
  const previousRun = beforeResume.activeRun;
  const projection = beforeResume.streamProjection;
  const lifecycle = projection?.state.runLifecycle;
  const lastStatus = projection?.state.lastStatus;
  const terminalStatus = projection?.state.terminalStatus;
  const writer = projection?.writer;
  const resumed = await client.sdk.resumeRun(runId);
  const current = currentChat();
  // Child observations can advance the shared cursor. Only newer root facts
  // supersede this acknowledgement; metadata polling cannot retire parser state.
  if (current.streamProjection !== projection ||
    current.activeRun !== previousRun && current.activeRun?.source !== "backend_poll" ||
    projection && (projection.state.runLifecycle !== lifecycle ||
      projection.state.lastStatus !== lastStatus || projection.state.terminalStatus !== terminalStatus)) {
    return { activeRun: publicActiveRun(current) };
  }
  if (isArtifactPublicationV1(resumed.artifact_publication)) {
    const message = current.messages.find(item => item.id === assistantMessageId && item.role === "assistant");
    if (message) message.artifactPublication = resumed.artifact_publication;
  }
  current.activeRun = makeActiveRunRecord(
    {
      runId,
      status: resumed.status,
      waitingFor: null,
      assistantMessageId: assistantMessageId ?? null,
      nextEventIndex: current.activeRun!.nextEventIndex ?? null,
    },
    "local_mutation",
  );
  if (resumed.status === "running" && projection && !projection.state.protocolError &&
    projection.assistantMessageId === assistantMessageId && projection.sessionId === sessionId &&
    projection.state.runId === runId && projection.state.runLifecycle === "paused") {
    writer?.abort();
    resumeStreamProjection(projection.state);
    updateStreamingAssistantMessage(ownerUserId, chatId, projection.assistantMessageId, {
      status: "streaming", reasoningStatus: projection.state.reasoningText ? "streaming" : undefined,
    });
  }

  return { activeRun: publicActiveRun(current) };
}

export function updateStreamingAssistantMessage(
  ownerUserId: string,
  chatId: string,
  messageId: string,
  patch: {
    content?: string;
    reasoning?: string;
    reasoningStatus?: ChatMessage["reasoningStatus"];
    status?: ChatMessage["status"];
    contextNotSaved?: ChatMessage["contextNotSaved"];
    artifacts?: ChatMessage["artifacts"];
    artifactPublication?: ChatMessage["artifactPublication"];
    explainAnalyzeEvent?: NonNullable<ChatMessage["explainAnalyzeEvents"]>[number];
    explainAnalyzeDegraded?: boolean;
    explainAnalyzeUnrecoverable?: boolean;
    explainAnalyzeRepair?: { token: string; complete: boolean };
  },
) {
  const store = getStore(ownerUserId);
  const chat = store.chats.find((item) => item.id === chatId);
  if (!chat) {
    return null;
  }

  const message = chat.messages.find((item) => item.id === messageId);
  if (!message) {
    return null;
  }

  if (patch.content !== undefined) {
    message.content = patch.content;
    chat.lastMessagePreview = patch.content || chat.lastMessagePreview;
  }
  if ("reasoning" in patch) {
    message.reasoning = patch.reasoning;
  }
  if ("reasoningStatus" in patch) {
    message.reasoningStatus = patch.reasoningStatus;
  }
  if (patch.status !== undefined) {
    message.status = patch.status;
  }
  if ("contextNotSaved" in patch) message.contextNotSaved = patch.contextNotSaved;
  if (patch.artifacts !== undefined) {
    message.artifacts = mergeChatArtifacts(
      message.artifacts ?? [],
      patch.artifacts,
    );
  }
  if (patch.artifactPublication !== undefined) message.artifactPublication = patch.artifactPublication;
  if (patch.explainAnalyzeEvent !== undefined) {
    Object.assign(message, appendExplainFact(message, patch.explainAnalyzeEvent));
  }
  if (patch.explainAnalyzeDegraded === true) {
    Object.assign(message, markExplainGap(message, patch.explainAnalyzeUnrecoverable));
  }
  if (patch.explainAnalyzeRepair) {
    const { token, complete } = patch.explainAnalyzeRepair;
    Object.assign(message, complete ? finishExplainRepair(message, token) : beginExplainRepair(message, token));
  }
  // Observation repair must not reorder chats/projects or resemble new output.
  if (patch.content !== undefined || patch.reasoning !== undefined ||
    patch.reasoningStatus !== undefined || patch.status !== undefined ||
    patch.artifacts !== undefined) {
    chat.lastMessageAt = nowIso();
    if (chat.projectId) touchProjectInStore(store, chat.projectId);
  }
  return message;
}

// Metadata commits replace only the shell. In-flight readers keep the newer
// metadata while live Run/parser owners retain their existing references.
function commitChatMetadata(
  ownerUserId: string,
  original: Pick<ChatRecord, "id" | "backendSessionId">,
  patch: Partial<Pick<ChatRecord, "model" | "workspaceSelection" | "title" | "projectId" | "archivedAt" | "lastMessageAt" | "backendSessionId">>,
): boolean {
  const store = getStore(ownerUserId);
  const index = store.chats.findIndex(chat => chat.id === original.id &&
    chat.backendSessionId === original.backendSessionId);
  if (index < 0) return false;
  const current = store.chats[index];
  store.chats[index] = { ...current, ...patch, metadataRevision: (current.metadataRevision ?? 0) + 1 };
  return true;
}

// An in-flight Session insert already captured the old preferences. Wait
// for its binding before patching. An unsent chat carries edits on creation.
async function saveChatPreference(
  ownerUserId: string,
  chatId: string,
  edit: {
    metadata: Record<string, unknown>;
    fields: Pick<ChatRecord, "workspaceSelection"> | { projectId: string | null; lastMessageAt: string } | { model: string };
  },
  client?: WebRuntimeClient,
  signal?: AbortSignal,
) {
  const store = getStore(ownerUserId);
  const chat = store.chats.find(item => item.id === chatId);
  if (!chat) return null;
  signal?.throwIfAborted();
  const creating = store.pendingSessionCreations?.get(chatId);
  const sessionId = creating ? await observeSessionCreation(creating, signal) : chat.backendSessionId;
  if (sessionId) {
    if (creating && !store.chats.some(item => item.id === chatId && item.backendSessionId === sessionId)) return null;
    await patchSessionMetadata(sessionId, edit.metadata, client, signal);
  }
  const binding = { id: chatId, backendSessionId: sessionId };
  return commitChatMetadata(ownerUserId, binding, edit.fields) ? getChat(ownerUserId, chatId) : null;
}

export async function updateChatModel(
  ownerUserId: string,
  chatId: string,
  model: string,
  client?: WebRuntimeClient,
  signal = AbortSignal.timeout(WEB_SESSION_READ_TIMEOUT_MS),
) {
  const normalized = model.trim();
  if (!normalized) return null;
  return saveChatPreference(ownerUserId, chatId, {
    metadata: { current_model: normalized },
    fields: { model: normalized },
  }, client, signal);
}

export async function updateChatWorkspaceSelection(
  ownerUserId: string,
  chatId: string,
  selection: WorkspaceSelection | null,
  client?: WebRuntimeClient,
  signal?: AbortSignal,
) {
  const workspace = selection === null ? null : normalizeWorkspaceSelection(selection);
  if (workspace === undefined) return null;
  return saveChatPreference(ownerUserId, chatId, {
    metadata: { [WORKSPACE_SELECTION_METADATA_KEY]: workspace },
    fields: { workspaceSelection: workspace ?? undefined },
  }, client, signal);
}

export async function moveChat(
  ownerUserId: string,
  chatId: string,
  projectId: string | null,
  client?: WebRuntimeClient,
  signal?: AbortSignal,
) {
  if (projectId !== null && !getStore(ownerUserId).projects.some(project => project.id === projectId)) return null;
  return saveChatPreference(ownerUserId, chatId, {
    metadata: { project_id: projectId },
    fields: { projectId, lastMessageAt: nowIso() },
  }, client, signal);
}

export async function archiveChat(
  ownerUserId: string,
  chatId: string,
  archived: boolean,
  client?: WebRuntimeClient,
  signal?: AbortSignal,
) {
  const chat = getStore(ownerUserId).chats.find((item) => item.id === chatId);
  if (!chat) {
    return null;
  }
  const binding = { id: chat.id, backendSessionId: chat.backendSessionId };
  await updateBackendSessionArchive(chat, archived, client, signal);
  if (!commitChatMetadata(ownerUserId, binding, { archivedAt: archived ? nowIso() : null })) return null;
  return getChat(ownerUserId, chatId);
}

export async function deleteChat(
  ownerUserId: string,
  chatId: string,
  client?: WebRuntimeClient,
): Promise<boolean> {
  const store = getStore(ownerUserId);
  const chat = store.chats.find((item) => item.id === chatId);
  if (!chat) {
    return false;
  }
  const sessionId = backendSessionIdForChat(chat);
  await deleteBackendSession(chat, client);
  discardDeletedChats(store, new Map([[chatId, sessionId]]));
  return true;
}

function discardDeletedChats(store: Store, deleted: ReadonlyMap<string, string>) {
  if (!deleted.size) return;
  const touchedProjectIds = new Set<string>();
  store.chats = store.chats.filter((chat) => {
    if (deleted.get(chat.id) !== backendSessionIdForChat(chat)) return true;
    discardChatStreamProjection(chat);
    if (chat.projectId) touchedProjectIds.add(chat.projectId);
    return false;
  });
  for (const projectId of touchedProjectIds) {
    touchProjectInStore(store, projectId);
  }
}

export async function deleteArchivedChats(
  ownerUserId: string,
  client?: WebRuntimeClient,
): Promise<number> {
  await syncBackendSessions(ownerUserId, client);
  const store = getStore(ownerUserId);
  const candidates = store.chats.flatMap((chat, index) => chat.archivedAt
    ? [{ id: chat.id, sessionId: backendSessionIdForChat(chat), index }]
    : []);
  const deleted = new Map<string, string>();
  try {
    for (const { id, sessionId, index } of candidates) {
      // A concurrent sync may reorder rows, restore a chat or rebind its session.
      const row = store.chats[index];
      const current = row?.id === id ? row : store.chats.find((chat) => chat.id === id);
      if (!current?.archivedAt || backendSessionIdForChat(current) !== sessionId) continue;
      await deleteBackendSession(current, client);
      deleted.set(id, sessionId);
    }
  } finally {
    // Backend deletes are independent. Keep confirmed progress even on partial failure.
    discardDeletedChats(store, deleted);
  }
  return deleted.size;
}

export async function getSidebar(
  ownerUserId: string,
  client: WebRuntimeClient,
): Promise<Omit<SidebarData, "user">> {
  // Rendering navigation only needs the bounded Session metadata pages.
  const init = { signal: AbortSignal.timeout(WEB_SESSION_READ_TIMEOUT_MS) };
  const [recent, archived] = await Promise.all([
    client.sdk.listRuntimeSessions({
      source: WEB_CHAT_SOURCE, excludeSessionStatus: "archived", limit: SIDEBAR_RECENT_LIMIT,
    }, init),
    client.sdk.listRuntimeSessions({
      source: WEB_CHAT_SOURCE, sessionStatus: "archived", limit: SIDEBAR_ARCHIVED_LIMIT,
    }, init),
  ]);
  const store = globalThis.__astraWebStores?.[ownerUserId] ?? seedStore();
  const projects = new Map(store.projects.map((project) => [project.id, project]));
  const recentById = new Map<string, ChatRecord>();
  for (const session of recent.sessions) {
    const chat = chatRecordFromBackendSession(session);
    if (chat) recentById.set(chat.id, chat);
  }
  for (const chat of store.chats) {
    if (isUnpersistedLocalChat(chat) && !recentById.has(chat.id)) {
      recentById.set(chat.id, chat);
    }
  }

  const toItem = (chat: ChatRecord): RecentItem => {
    const projectId = chat.projectId && projects.has(chat.projectId) ? chat.projectId : null;
    return {
      kind: "chat",
      id: chat.id,
      title: chat.title ?? chat.lastMessagePreview?.slice(0, 48) ?? "Untitled",
      href: projectId ? `/projects/${projectId}/chats/${chat.id}` : `/chats/${chat.id}`,
      updatedAt: chat.lastMessageAt,
    };
  };

  const recentOtherChats: RecentItem[] = [];
  const untitled: RecentItem[] = [];
  const projectGroups = new Map<string, SidebarData["recentProjectGroups"][number]>();
  const recentChats = [...recentById.values()]
    .filter((chat) => !chat.archivedAt)
    .sort((a, b) => b.lastMessageAt.localeCompare(a.lastMessageAt));
  for (const chat of recentChats) {
    const item = toItem(chat);
    if (item.title === "Untitled" && untitled.length < 20) untitled.push(item);
    const project = chat.projectId ? projects.get(chat.projectId) : undefined;
    if (!project) {
      if (recentOtherChats.length < 20) recentOtherChats.push(item);
      continue;
    }
    const group = projectGroups.get(project.id);
    if (group) {
      if (group.chats.length < 8) group.chats.push(item);
    } else if (projectGroups.size < 10) {
      projectGroups.set(project.id, {
        project: {
          kind: "project", id: project.id, title: project.name,
          href: `/projects/${project.id}`, updatedAt: project.updatedAt,
        },
        chats: [item],
        updatedAt: item.updatedAt,
      });
    }
  }

  return {
    recentProjectGroups: [...projectGroups.values()],
    recentOtherChats,
    untitled,
    archivedChats: archived.sessions.flatMap((session) => {
      const chat = chatRecordFromBackendSession(session);
      return chat?.archivedAt ? [toItem(chat)] : [];
    }),
  };
}

export async function ensureChatBackendSession(
  ownerUserId: string,
  chatId: string,
  params: {
    model?: string | null;
    runtime?: WebRuntimeClient;
    signal?: AbortSignal;
  } = {},
): Promise<string> {
  const { signal } = params;
  signal?.throwIfAborted();
  const store = getStore(ownerUserId);
  const chat = store.chats.find((item) => item.id === chatId);
  if (!chat) {
    throw new Error(
      `Cannot create persisted session: chat ${chatId} was not found.`,
    );
  }
  if (chat.backendSessionId) {
    return chat.backendSessionId;
  }

  // A first turn can lose its observer while the Session insert is settling.
  // All callers for this chat share the write and its eventual binding.
  const pending = store.pendingSessionCreations ??= new Map();
  let creation = pending.get(chatId);
  if (!creation) {
    const binding = { id: chat.id, backendSessionId: chat.backendSessionId };
    const initialModel = requireSelectedOfferingId(params.model ?? chat.model);
    creation = createBackendSession({
      chatId: chat.id,
      title: chat.title,
      projectId: chat.projectId,
      initialModel,
      currentModel: chat.model ?? initialModel,
      workspaceSelection: chat.workspaceSelection,
      runtime: params.runtime,
    }).then(({ sessionId }) => {
      if (!commitChatMetadata(ownerUserId, binding, { backendSessionId: sessionId }) &&
        !store.chats.some(current => current.id === chatId && current.backendSessionId === sessionId)) {
        throw new Error("The chat was deleted or rebound while its Session was being created.");
      }
      return sessionId;
    }).finally(() => pending.delete(chatId));
    pending.set(chatId, creation);
  }
  return observeSessionCreation(creation, signal);
}

async function observeSessionCreation(creation: Promise<string>, signal?: AbortSignal) {
  if (!signal) return creation;

  let detach!: () => void;
  const detached = new Promise<never>((_, reject) => {
    detach = () => reject(signal.reason);
    signal.addEventListener("abort", detach, { once: true });
    if (signal.aborted) detach();
  });
  try {
    return await Promise.race([creation, detached]);
  } finally {
    signal.removeEventListener("abort", detach);
  }
}

export function searchData(ownerUserId: string, query: string): SearchResponse {
  const q = query.trim().toLowerCase();
  const store = getStore(ownerUserId);
  const projects = store.projects
    .filter(
      (project) =>
        !q ||
        `${project.name} ${project.description ?? ""}`
          .toLowerCase()
          .includes(q),
    )
    .sort((a, b) => b.updatedAt.localeCompare(a.updatedAt))
    .slice(0, 8)
    .map((project) => ({
      id: project.id,
      name: project.name,
      updatedAt: project.updatedAt,
    }));
  const chats = store.chats
    .filter((chat) => !chat.archivedAt)
    .filter(
      (chat) =>
        !q ||
        `${chat.title ?? ""} ${chat.lastMessagePreview ?? ""}`
          .toLowerCase()
          .includes(q),
    )
    .sort((a, b) => b.lastMessageAt.localeCompare(a.lastMessageAt))
    .slice(0, 12)
    .map((chat) => ({
      id: chat.id,
      title: chat.title,
      projectId: chat.projectId,
      updatedAt: chat.lastMessageAt,
    }));
  return { projects, chats };
}

function chatSummary(chat: ChatRecord): ChatSummary {
  return {
    id: chat.id,
    title: chat.title,
    lastMessageAt: chat.lastMessageAt,
    lastMessagePreview: chat.lastMessagePreview,
    projectId: chat.projectId,
    archivedAt: chat.archivedAt ?? null,
    model: chat.model ?? null,
  };
}

function metadataString(
  metadata: Record<string, unknown> | undefined,
  key: string,
): string | null {
  const value = metadata?.[key];
  return typeof value === "string" && value.trim() ? value : null;
}

function isWebSession(session: RuntimeSessionResponse): boolean {
  return metadataString(session.metadata, "source") === WEB_CHAT_SOURCE;
}

function isUnpersistedLocalChat(chat: ChatRecord): boolean {
  return (
    !chat.backendSessionId &&
    (Boolean(chat.pendingTurn) ||
      Boolean(chat.activeRun) ||
      chat.messages.some((message) => message.status === "streaming"))
  );
}

function chatRecordFromBackendSession(
  session: RuntimeSessionResponse,
  existing?: ChatRecord,
): ChatRecord | null {
  if (!session.session_id || !isWebSession(session)) {
    return null;
  }

  const createdAt = session.created_at ?? existing?.createdAt ?? nowIso();
  const updatedAt = session.updated_at ?? existing?.lastMessageAt ?? createdAt;
  const projectId = metadataString(session.metadata, "project_id");
  const model =
    metadataString(session.metadata, "current_model") ??
    metadataString(session.metadata, "initial_model") ??
    existing?.model ??
    null;
  const title = session.title ?? existing?.title ?? null;
  const archivedAt = session.status === "archived" ? updatedAt : null;
  // A null metadata patch removes the key. Its absence on a fresh Session
  // snapshot must clear an older Edge choice, including on a warm Web node.
  const workspaceSelection = normalizeWorkspaceSelection(session.metadata?.[WORKSPACE_SELECTION_METADATA_KEY]);

  if (existing?.streamProjection?.sessionId && existing.streamProjection.sessionId !== session.session_id) {
    discardChatStreamProjection(existing);
  }
  return {
    id:
      existing?.id ??
      metadataString(session.metadata, "web_chat_id") ??
      session.session_id,
    title,
    projectId,
    createdAt,
    lastMessageAt: updatedAt,
    lastMessagePreview: existing?.lastMessagePreview ?? title ?? undefined,
    archivedAt,
    model,
    backendSessionId: session.session_id,
    messages: existing?.messages ?? [],
    streamProjection: existing?.streamProjection,
    workspaceSelection,
    activeRun: existing?.activeRun,
    settledRun: existing?.backendSessionId === session.session_id ? existing.settledRun : undefined,
    metadataRevision: existing?.metadataRevision,
    locallyStoppedRuns: existing?.locallyStoppedRuns,
    pendingTurn: existing?.pendingTurn,
  };
}

async function listAllBackendRuns(
  client: WebRuntimeClient,
  ownerUserId: string,
): Promise<RunStatus[]> {
  const runs: RunStatus[] = [];
  let cursor: NonNullable<RunListResponse["nextCursor"]> | undefined;

  for (;;) {
    let parsed: RunListResponse;
    try {
      parsed = await client.sdk.listRuns({
        limit: RUN_SYNC_PAGE_SIZE,
        ...(cursor ? { cursor } : {}),
      });
    } catch (error) {
      throw runtimeOperationError(
        `Cannot sync active runs for user ${ownerUserId}`,
        error,
      );
    }

    const page = Array.isArray(parsed.runs) ? parsed.runs : [];
    runs.push(...page);

    const responseLimit =
      typeof parsed.limit === "number" && parsed.limit > 0
        ? parsed.limit
        : RUN_SYNC_PAGE_SIZE;
    cursor = parsed.nextCursor ?? undefined;

    if (page.length === 0 || page.length < responseLimit || !cursor) {
      break;
    }
  }

  return runs;
}

async function listAllBackendSessions(
  client: WebRuntimeClient,
  ownerUserId: string,
): Promise<RuntimeSessionResponse[]> {
  const sessions: RuntimeSessionResponse[] = [];
  let cursor: RuntimeSessionListCursor | undefined;

  for (;;) {
    let parsed: RuntimeSessionListResponse;
    try {
      parsed = await client.sdk.listRuntimeSessions({
        limit: SESSION_SYNC_PAGE_SIZE,
        cursor,
      });
    } catch (error) {
      throw runtimeOperationError(
        `Cannot sync persisted sessions for user ${ownerUserId}`,
        error,
      );
    }

    const page = Array.isArray(parsed.sessions) ? parsed.sessions : [];
    sessions.push(...page);

    cursor = parsed.next_cursor ?? undefined;
    if (page.length === 0 || !cursor) {
      break;
    }
  }

  return sessions;
}

async function syncBackendSessions(
  ownerUserId: string,
  admittedClient?: WebRuntimeClient,
): Promise<void> {
  const beforeRead = new Map(getStore(ownerUserId).chats.map(chat => [chat.id, chat]));
  const beforeBySession = new Map([...beforeRead.values()].filter(chat => chat.backendSessionId)
    .map(chat => [chat.backendSessionId!, chat]));
  const client = admittedClient ?? await getRuntimeClient({
    auth: "required",
    operation: `sync persisted sessions for user ${ownerUserId}`,
  });
  if (!client) {
    return;
  }

  const sessions = await listAllBackendSessions(client, ownerUserId);
  const runs = await listAllBackendRuns(client, ownerUserId);
  const syncStartedAt = nowIso();
  const store = getStore(ownerUserId);
  const byId = new Map(store.chats.map((chat) => [chat.id, chat]));
  const byBackendSessionId = new Map(
    store.chats
      .filter((chat) => chat.backendSessionId)
      .map((chat) => [chat.backendSessionId as string, chat]),
  );
  const backendChatIds = new Set<string>();
  const activeRunBySession = new Map<string, ChatActiveRunRecord>();
  const backendRunStatuses = new Map<string, string>();
  const syncNow = Date.now();

  for (const run of runs) {
    backendRunStatuses.set(run.runId, run.status);
    const existingForRun =
      byBackendSessionId.get(run.sessionId) ?? byId.get(run.sessionId);
    if (existingForRun && isTerminalChatRunStatus(run.status)) {
      forgetLocallyStoppedRun(existingForRun, run.runId);
    }
    if (isLocallyStoppedRun(existingForRun, run.runId, syncNow)) {
      continue;
    }
    // One chat owns one root run at a time. Child runs share its session but
    // are managed through the agent workbench; selecting one here makes Stop,
    // input routing, and refresh target the wrong execution.
    if (run.parentRunId !== null || run.depth !== 0) {
      continue;
    }
    if (!runBlocksChatTurn(run.status)) {
      continue;
    }
    const candidate = makeActiveRunRecord(
      {
        runId: run.runId,
        status: run.status,
        waitingFor: run.waitingFor ?? null,
      },
      "backend_poll",
      syncStartedAt,
    );
    const current = activeRunBySession.get(run.sessionId);
    if (!current || activeRunPriority(candidate) > activeRunPriority(current)) {
      activeRunBySession.set(run.sessionId, candidate);
    }
  }

  for (const session of sessions) {
    const existing = session.session_id
      ? (byBackendSessionId.get(session.session_id) ??
        byId.get(session.session_id))
      : undefined;
    const original = beforeBySession.get(session.session_id) ?? beforeRead.get(existing?.id ?? session.session_id);
    if (existing !== original) {
      if (existing) backendChatIds.add(existing.id);
      continue;
    }
    const record = chatRecordFromBackendSession(session, existing);
    if (!record) {
      continue;
    }
    const backendRun = session.session_id ? activeRunBySession.get(session.session_id) : undefined;
    // Polling may observe terminal before the live parser receives it. Keep
    // that exact continuation until its real terminal, unless a successor won.
    const preserveParser = existing && hasContinuingStream(existing) &&
      !backendRun && isTerminalChatRunStatus(backendRunStatuses.get(existing.activeRun!.runId));
    record.activeRun = preserveParser ? existing.activeRun : mergeActiveRunRecord({
      existing: existing?.activeRun,
      backend: backendRun,
      backendRunStatuses,
    });
    if (record.activeRun) record.settledRun = undefined;
    if (record.streamProjection?.state.runId && record.activeRun &&
      record.streamProjection.state.runId !== record.activeRun.runId) {
      discardChatStreamProjection(record);
    }
    backendChatIds.add(record.id);
    const index = store.chats.findIndex((chat) => chat.id === record.id);
    if (index >= 0) {
      store.chats[index] = record;
    } else {
      store.chats.push(record);
    }
  }

  // The runtime session table is the source of truth. Once a full paginated
  // sync succeeds, remove local web-chat shells whose persisted runtime session
  // disappeared (for example after a developer resets the MatrixOne database).
  // Keeping those shells lets the UI send messages to non-existent sessions and
  // turns a clean 404 into a fake assistant error message.
  store.chats = store.chats.filter((chat) => {
    const retained = backendChatIds.has(chat.id) || isUnpersistedLocalChat(chat) ||
      beforeRead.get(chat.id) !== chat;
    if (!retained) discardChatStreamProjection(chat);
    return retained;
  });
  normalizeCanonicalChatIds(store);
  store.chats.sort((a, b) => b.lastMessageAt.localeCompare(a.lastMessageAt));
}

function transcriptItemToMessage(
  chatId: string,
  item: RuntimeTranscriptItemResponse,
): ChatMessage | null {
  if (
    typeof item.item_seq !== "number" ||
    typeof item.role !== "string" ||
    typeof item.content !== "string"
  ) {
    return null;
  }
  if (
    item.role !== "user" &&
    item.role !== "assistant" &&
    item.role !== "system"
  ) {
    return null;
  }
  const reasoning =
    typeof item.reasoning === "string" ? item.reasoning.trim() : "";
  const artifacts = mergeChatArtifacts(
    [],
    artifactsFromValues(item.artifacts),
  );
  // Canonical transcripts retain assistant tool-call scaffolding even when it
  // has no user-visible text. It is valid replay state, but rendering it as a
  // blank chat message makes a cancelled/refreshed turn look like data loss.
  if (
    item.role === "assistant" &&
    !item.content.trim() &&
    !reasoning &&
    artifacts.length === 0
  ) {
    return null;
  }
  const reasoningStatus =
    item.reasoning_status === "streaming" ||
    item.reasoning_status === "complete"
      ? item.reasoning_status
      : reasoning
        ? "complete"
        : undefined;

  return {
    id: `${chatId}:${item.item_seq}`,
    runId: item.run_id ?? undefined,
    role: item.role,
    content: item.content,
    imageCount: item.image_count,
    reasoning: reasoning || undefined,
    reasoningStatus,
    artifacts: artifacts.length > 0 ? artifacts : undefined,
    createdAt: item.created_at ?? nowIso(),
    status: "complete",
  };
}

async function syncBackendTranscript(
  ownerUserId: string,
  chatId: string,
  admittedClient?: WebRuntimeClient,
  signal = AbortSignal.timeout(WEB_SESSION_READ_TIMEOUT_MS),
): Promise<string | undefined> {
  const currentChat = () => getStore(ownerUserId).chats.find(item =>
    item.id === chatId || item.backendSessionId === chatId);
  const original = currentChat();
  const sessionId = original?.backendSessionId;
  const { runId, assistantMessageId, status, waitingFor, source } = original?.activeRun ?? {};
  const projection = original?.streamProjection;
  const messages = original?.messages;
  const pendingTurn = original?.pendingTurn;
  // Directory refreshes can replace the shell while the conversation is unchanged.
  const sameProjection = (current: ChatRecord | undefined) =>
    current?.id === original?.id && current?.backendSessionId === sessionId &&
    current?.activeRun?.runId === runId && current?.activeRun?.assistantMessageId === assistantMessageId &&
    current?.activeRun?.status === status && current?.activeRun?.waitingFor === waitingFor &&
    current?.activeRun?.source === source &&
    current?.streamProjection === projection && current?.messages === messages && current?.pendingTurn === pendingTurn;
  // A directory hint has no conversation or local Run control to displace.
  const directoryOnly = (current: ChatRecord | undefined, resolvedSessionId = sessionId) =>
    !!current?.backendSessionId && (!resolvedSessionId || current.backendSessionId === resolvedSessionId) &&
    !projection && !pendingTurn && (!source || source === "backend_poll") &&
    !current.streamProjection && !current.pendingTurn &&
    (!current.activeRun || current.activeRun.source === "backend_poll" && !current.activeRun.assistantMessageId) &&
    (original ? current.id === original.id && current.messages === messages :
      current.messages.length === 0 && !current.settledRun);
  const client = admittedClient ?? await getRuntimeClient({ auth: "required", operation: "read selected conversation" });
  let current = currentChat();
  if (!client || (!sameProjection(current) && !directoryOnly(current))) return current?.id;

  let backendSessionId = sessionId;
  if (!backendSessionId) {
    // Resolve the exact owner-scoped Web identity on a cold pod. Two rows
    // suffice to reject ambiguous aliases, without loading the directory.
    const { sessions } = await client.sdk.listRuntimeSessions(
      { source: WEB_CHAT_SOURCE, webChatId: chatId, limit: 2 },
      { signal },
    ).catch((error) => {
      throw runtimeOperationError("Cannot resolve the selected Web chat", error);
    });
    const exact = sessions.find(session => session.session_id === chatId && isWebSession(session));
    const alias = sessions.length === 1 && isWebSession(sessions[0]) &&
      metadataString(sessions[0].metadata, "web_chat_id") === chatId ? sessions[0] : undefined;
    backendSessionId = (exact ?? alias)?.session_id;
    current = currentChat();
    if (!sameProjection(current) && (!backendSessionId || !directoryOnly(current, backendSessionId))) return current?.id;
    if (!backendSessionId) return;
  }
  let parsed;
  try {
    const reusable = original && runId && publicActiveRun(original)?.nextEventIndex !== undefined;
    parsed = await client.sdk.getSessionConversation(backendSessionId, CHAT_HISTORY_LIMIT,
      reusable ? { runId, preserveTerminal: !isLocallyStoppedRun(original, runId, Date.now()) &&
        hasContinuingStream(original) } : undefined, { signal });
  } catch (error) {
    signal.throwIfAborted();
    current = currentChat();
    const projectionUnchanged = sameProjection(current);
    if (!projectionUnchanged && !directoryOnly(current, backendSessionId)) return current?.id;
    if (error instanceof AstraApiError && error.status === 404 && error.code === "session_not_found") {
      if (current?.metadataRevision !== original?.metadataRevision) return current?.id;
      if (current?.backendSessionId === backendSessionId) {
        discardChatStreamProjection(current);
        const store = getStore(ownerUserId);
        store.chats = store.chats.filter(item => item !== current);
      }
      return;
    }
    throw runtimeOperationError(`Cannot sync persisted transcript for session ${backendSessionId}`, error);
  }
  signal.throwIfAborted();
  const existing = currentChat();
  const projectionUnchanged = sameProjection(existing);
  if (!projectionUnchanged && !directoryOnly(existing, backendSessionId)) return existing?.id;
  if (parsed.session.session_id !== backendSessionId) {
    throw new Error("Conversation response does not match the selected Session.");
  }
  if (!isWebSession(parsed.session)) return;
  const root = parsed.selected_root;
  const terminal = !!root && isTerminalChatRunStatus(root.status);
  if (!projectionUnchanged) {
    const listedRunId = existing?.activeRun?.runId;
    const expectedRunId = listedRunId ?? runId;
    if (expectedRunId && (root?.run_id !== expectedRunId || (!listedRunId && !terminal))) {
      // The two reads overlap. Keep the published hint until a fresh conversation resolves their order.
      throw new WebApiError(409, "The chat list changed during conversation recovery. Retry the read.", "stream_projection_busy");
    }
  }
  // A newly started POST has a parser before its Run identity arrives.
  const livePost = existing?.streamProjection;
  if (livePost?.writer && !livePost.writer.signal.aborted &&
    !livePost.state.runId && !livePost.state.protocolError) return existing?.id;
  const stopped = root && isLocallyStoppedRun(existing, root.run_id, Date.now());
  const continuing = existing && hasContinuingStream(existing);
  const warm = existing && root && root.run_id === runId && publicActiveRun(existing)?.nextEventIndex !== undefined &&
    (!terminal || !stopped && continuing);
  // An omitted history is only valid for the exact reusable continuation.
  // Never turn it into an empty cold transcript after a local Stop/expiry.
  if (!parsed.history_loaded && !warm) return existing?.id;
  if (existing && !warm) discardChatStreamProjection(existing);
  // A newer shell supplies metadata when the same conversation read completes.
  const record = existing && existing !== original
    ? { ...existing, backendSessionId }
    : chatRecordFromBackendSession(parsed.session, existing);
  if (!record) return;
  if (root && terminal) forgetLocallyStoppedRun(record, root.run_id);
  const active = root && runBlocksChatTurn(root.status) && !stopped
    ? makeActiveRunRecord({ runId: root.run_id, clientMessageId: root.client_message_id,
        status: root.status, waitingFor: normalizeRunWaitingFor(root.status, root.waiting_for) }, "backend_poll")
    : undefined;
  const reconciled = mergeActiveRunRecord({
    existing: root?.run_id === existing?.activeRun?.runId ? existing?.activeRun : undefined,
    backend: active, backendRunStatuses: new Map(root ? [[root.run_id, root.status]] : []),
  });
  if (warm) {
    // Stream terminal owns an unstopped continuation; cancellation keeps its
    // existing expiry rules even while the parser remains reusable.
    record.activeRun = terminal && !stopped && continuing
      ? existing.activeRun : reconciled;
    if (!record.activeRun) discardChatStreamProjection(record);
  } else {
    record.activeRun = reconciled;
    record.messages = parsed.items.flatMap(item => {
      if (item.kind === "opening") return [{ id: item.id, role: "user" as const,
        content: item.content, imageCount: item.image_count, createdAt: item.created_at, status: "complete" as const }];
      if (item.kind === "failure") return [{ id: item.id, runId: item.run_id, role: "assistant" as const,
        content: item.failure.message, createdAt: item.created_at, status: "failed" as const }];
      if (item.kind === "cancellation") return [{ id: item.id, runId: item.run_id, role: "assistant" as const,
        content: "Stopped.", contextNotSaved: item.context_not_saved, createdAt: item.created_at, status: "complete" as const }];
      const message = transcriptItemToMessage(record.id, item);
      if (message && item.context_not_saved !== undefined) message.contextNotSaved = item.context_not_saved;
      if (message && item.failure) {
        message.status = "failed";
        message.content = appendRunFailure(message.content, item.failure.message);
        message.reasoningStatus = undefined;
      }
      return message ? [message] : [];
    });
    if (record.activeRun) {
      const active = record.activeRun;
      const assistant = streamingAssistantMessage(record, `inflight:${active.runId}`, nowIso(), {
        sessionId: backendSessionId, runId: active.runId, nextEventIndex: 0,
      });
      record.messages.push(assistant);
      active.assistantMessageId = assistant.id;
    }
    const latest = record.messages.at(-1);
    record.lastMessageAt = latest?.createdAt ?? record.lastMessageAt;
    record.lastMessagePreview = latest?.content || record.lastMessagePreview;
  }
  record.settledRun = terminal && !record.activeRun && !record.pendingTurn
    ? { runId: root.run_id, clientMessageId: root.client_message_id } : undefined;
  const store = getStore(ownerUserId);
  const index = store.chats.findIndex(item => item.id === chatId || item.backendSessionId === backendSessionId);
  if (index < 0) store.chats.push(record);
  else store.chats[index] = record;
  return record.id;
}

async function createBackendSession(params: {
  chatId: string;
  title: string | null;
  projectId: string | null;
  initialModel: string;
  currentModel: string;
  workspaceSelection?: WorkspaceSelection;
  runtime?: WebRuntimeClient;
}): Promise<{ sessionId: string }> {
  const client =
    params.runtime ??
    (await requireRuntimeClient({
      auth: "required",
      operation: "create persisted session",
    }));
  let parsed: RuntimeSessionResponse;
  try {
    parsed = await client.sdk.createRuntimeSession({
      agent_id: null,
      title: params.title,
      metadata: {
        source: WEB_CHAT_SOURCE,
        web_chat_id: params.chatId,
        project_id: params.projectId,
        initial_model: params.initialModel,
        current_model: params.currentModel,
        ...(params.workspaceSelection ? { [WORKSPACE_SELECTION_METADATA_KEY]: params.workspaceSelection } : {}),
      },
    });
  } catch (error) {
    throw runtimeOperationError("Cannot create persisted session", error);
  }
  if (!parsed.session_id) {
    throw new Error(
      "Cannot create persisted session: runtime response did not include session_id.",
    );
  }

  return { sessionId: parsed.session_id };
}

async function deleteBackendSession(chat: ChatRecord, admittedClient?: WebRuntimeClient): Promise<void> {
  const sessionId = backendSessionIdForChat(chat);
  const client = admittedClient ?? await requireRuntimeClient({
    auth: "required",
    operation: `delete persisted session ${sessionId}`,
  });
  try {
    await client.sdk.deleteSession(sessionId);
  } catch (error) {
    throw runtimeOperationError(
      `Cannot delete persisted session ${sessionId}`,
      error,
    );
  }
}

async function updateBackendSessionArchive(
  chat: ChatRecord,
  archived: boolean,
  admittedClient?: WebRuntimeClient,
  signal?: AbortSignal,
): Promise<void> {
  const sessionId = backendSessionIdForChat(chat);
  const client = admittedClient ?? await requireRuntimeClient({
    auth: "required",
    operation: `update persisted session ${sessionId} archive state`,
  });
  try {
    signal?.throwIfAborted();
    await client.sdk.updateRuntimeSession(sessionId, { status: archived ? "archived" : "active" }, { signal });
  } catch (error) {
    throw runtimeOperationError(
      `Cannot update persisted session ${sessionId}`,
      error,
    );
  }
}

async function patchSessionMetadata(
  sessionId: string,
  patch: Record<string, unknown>,
  admittedClient?: WebRuntimeClient,
  signal?: AbortSignal,
): Promise<void> {
  const client = admittedClient ?? await requireRuntimeClient({
    auth: "required",
    operation: `update persisted session ${sessionId} metadata`,
  });
  try {
    signal?.throwIfAborted();
    await client.sdk.updateRuntimeSession(sessionId, { metadata_patch: patch }, { signal });
  } catch (error) {
    throw runtimeOperationError(`Cannot update persisted session ${sessionId} metadata`, error);
  }
}

function normalizeCanonicalChatIds(store: Store) {
  const seen = new Set<string>();
  const seenBackendSessionIds = new Set<string>();
  const normalized: ChatRecord[] = [];
  for (const chat of store.chats) {
    if (LEGACY_LOCAL_CHAT_IDS.has(chat.id)) {
      discardChatStreamProjection(chat);
      continue;
    }
    const backendSessionId =
      chat.backendSessionId ??
      (chat.id.startsWith("web-") ? undefined : chat.id);
    if (backendSessionId && seenBackendSessionIds.has(backendSessionId)) {
      discardChatStreamProjection(chat);
      continue;
    }
    if (seen.has(chat.id)) {
      discardChatStreamProjection(chat);
      continue;
    }
    seen.add(chat.id);
    if (backendSessionId) {
      seenBackendSessionIds.add(backendSessionId);
    }
    normalized.push(chat);
  }
  store.chats = normalized;
}

function projectSummary(project: ProjectRecord): ProjectSummary {
  return {
    id: project.id,
    name: project.name,
    description: project.description,
    updatedAt: project.updatedAt,
    starred: project.starred,
    visibility: project.visibility,
  };
}

function touchProjectInStore(store: Store, projectId: string) {
  const project = store.projects.find((item) => item.id === projectId);
  if (project) {
    project.updatedAt = nowIso();
  }
}

export async function resolveModelOfferingSelection(
  runtime: RuntimeConfig | WebRuntimeClient,
  offeringId: string,
): Promise<{ offeringId: string }> {
  if (!offeringId || offeringId.trim() !== offeringId) {
    throw new ModelOfferingSelectionError(
      "invalid_selection",
      "offeringId must be an exact non-empty identifier",
    );
  }

  const client =
    runtime instanceof WebRuntimeClient
      ? runtime
      : new WebRuntimeClient(runtime);
  const { accessToken } = client.sdk.getTokens();
  if (!accessToken) {
    throw new ModelOfferingSelectionError(
      "authentication_required",
      "authenticated model access is required",
    );
  }

  // The server is the authority for Offering existence, activity, scope, and
  // route revalidation at run admission. The SDK drains the complete
  // paginated catalog for browsing, but this helper still never invents an
  // admission allow-list: the exact Offering is revalidated at run admission.
  return { offeringId };
}
