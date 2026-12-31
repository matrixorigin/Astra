import { normalizeRunWaitingFor } from "./lifecycle-utils";
import { isWorkTurnEventType } from "./types";
import type {
  AstraClientConfig,
  AgentBindingCreateRequest,
  AgentBindingCreateResponse,
  AgentBindingRecord,
  ApprovalRespondRequestBody,
  AuthResult,
  ChatRequest,
  DelegationListResponse,
  DelegationMutationResponse,
  DelegationRequestBody,
  DelegationResponse,
  EdgeHeartbeatRequestBody,
  EdgeRegisterRequestBody,
  EdgeStatusResponse,
  EventListCursor,
  EventListFilters,
  EventListResponse,
  EventResponse,
  MemoryEntry,
  MemorySearchResult,
  ReflectQueryParams,
  ReflectReport,
  RegisterSkillBody,
  PublishSkillBody,
  RunInputRequestBody,
  RunInputResponse,
  RunCancellationResult,
  RunListCursor,
  RunListParams,
  RunListResponse,
  RunProjectionResponse,
  RunStatus,
  RuntimeChatResponse,
  RuntimeArtifactListParams,
  RuntimeArtifactListResponse,
  RuntimeModelListItem,
  RuntimeModelCatalogCursor,
  RuntimeModelListPageResponse,
  RuntimeModelAccessProjection,
  RuntimeSessionCreateBody,
  RuntimeSessionListCursor,
  RuntimeSessionListParams,
  RuntimeSkillListResponse,
  RuntimeSkillListParams,
  RuntimeSessionListResponse,
  RuntimeSessionResponse,
  RuntimeSessionCancellationResponse,
  RuntimeSessionUpdateBody,
  RuntimeTranscriptParams,
  RuntimeTranscriptResponse,
  RuntimeConversationResponse,
  ReauthenticationProof,
  ReauthenticationPurpose,
  SessionActivityCursor,
  SessionActivityResponse,
  SessionAuditSummary,
  SessionInfo,
  RuntimeSessionResumeResponse,
  SessionCancellationResult,
  SessionUpdateBody,
  SkillInfo,
  SkillRecord,
  StreamEvent,
  ConnectionState,
  ToolResultRequestBody,
  UserInfo,
  WorkCreateInput,
  WorkCatalogCursorV1,
  WorkCatalogPageV1,
  WorkBranchAttachmentV1,
  WorkAttachmentSurface,
  WorkArchivedBranchListParamsV1,
  WorkArchivedBranchPageV1,
  WorkBranchControlBasisV1,
  WorkBranchControlCommand,
  WorkBranchControlOperationV2,
  WorkBranchCreationInputV1,
  WorkBranchCreationOperationV1,
  WorkBranchDeletionInputV1,
  WorkBranchDeletionOperationV1,
  WorkBranchRetentionInputV1,
  WorkBranchRetentionReceiptV1,
  WorkBranchCatalogV1,
  WorkBranchComparisonReportV2,
  WorkDeliverySelectionInputV1,
  WorkDeliverySelectionReceiptV1,
  WorkTranscriptPageV1,
  WorkObservationReportV1,
  WorkEventPageV1,
  WorkTaskGraphCursorV1,
  WorkTaskGraphPageV2,
  WorkSessionBindingV1,
  WorkBranchActivityResponseV1,
  WorkExecutionSwitchInputV1,
  WorkExecutionViewV1,
  WorkExecutionTargetPageV1,
  WorkExecutionSwitchOperationV1,
  WorkTurnInput,
  WorkTurnStreamEvent,
  WorkBranchInteractionPageV1,
  WorkBranchInteractionReceiptV1,
  WorkBranchInteractionResponseInputV1,
} from "./types";
import {
  ASTRA_EDGE_ID_HEADER,
  ASTRA_MODEL_CATALOG_VERSION,
  ASTRA_MODEL_CATALOG_VERSION_HEADER,
  ASTRA_WORK_API_MAJOR,
  ASTRA_WORK_API_MAJOR_HEADER,
  PATH_AGENT_BINDINGS,
  PATH_AGENTS_EDGE,
  PATH_AGENTS_EDGE_HEARTBEAT,
  PATH_APPROVAL_RESPOND,
  PATH_AUTH_LOGIN,
  PATH_AUTH_LOGOUT,
  PATH_AUTH_ME,
  PATH_AUTH_REFRESH,
  PATH_AUTH_REAUTHENTICATE,
  PATH_AUTH_REGISTER,
  PATH_CHAT,
  PATH_CHAT_STREAM,
  PATH_EDGES_STATUS,
  PATH_EVENTS,
  PATH_MEMORY_PURGE,
  PATH_MEMORY_RETRIEVE,
  PATH_MEMORY_SEARCH,
  PATH_MEMORY_STORE,
  PATH_MODELS,
  PATH_MODEL_ACCESS,
  PATH_RUNS,
  PATH_SESSIONS,
  PATH_SKILLS,
  PATH_SKILLS_PUBLISH,
  PATH_TOOLS_RESULT,
  PATH_WORKS,
  agentBindingDisablePath,
  agentBindingPath,
  buildQueryString,
  chatRunDelegatePath,
  chatRunDelegationsPath,
  chatRunDelegationsPausePath,
  chatRunDelegationsResumePath,
  chatRunUserIntentsPath,
  chatRunPath,
  chatRunPausePath,
  chatRunProjectionPath,
  chatRunResumePath,
  chatRunStreamPath,
  chatSessionDecisionTracePath,
  chatSessionReflectPath,
  eventsCausalChainPath,
  eventsSessionPath,
  joinApiPath,
  sessionActivityPath,
  sessionArtifactsPath,
  sessionAuditSummaryPath,
  sessionCancelPath,
  sessionClosePath,
  sessionPath,
  sessionResumePath,
  sessionTranscriptPath,
  skillPath,
  skillUnpublishPath,
  workPath,
  workArchivedBranchesPath,
  workBranchesPath,
  workBranchComparisonsPath,
  workActionsPath,
  workEventsPath,
  workBranchTurnsPath,
  workBranchInteractionsPath,
  workBranchInteractionRespondPath,
  workBranchActionsPath,
  workBranchTranscriptPath,
  workBranchAttachmentPath,
  workBranchAttachmentsPath,
  workBranchControlOperationPath,
  workBranchControlOperationsPath,
  workBranchForkPath,
  workBranchForksPath,
  workBranchDeletionOperationPath,
  workBranchDeletionOperationsPath,
  workBranchTaskGraphPath,
  workBranchActivityPath,
  workBranchExecutionPath,
  workBranchExecutionTargetsPath,
  workBranchExecutionSwitchesPath,
  workBranchExecutionSwitchPath,
  workBranchExecutionSwitchRetryPath,
  workSessionBindingPath,
} from "./paths";
import {
  ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS,
  SSEClient,
  readSseReplay,
  readStreamHttpError,
  startSseIdleTimeout,
  waitForStreamHeaders,
} from "./sse-client";
import {
  decodeAstraError,
  headersInitToRecord,
  readAstraError,
} from "./http";
import { modelSelectionToWire } from "./wire";
import {
  decodeWorkObservationReportV1,
  decodeWorkArchivedBranchPageV1,
  decodeWorkCatalogPageV1,
  isOlderArchivedBranch,
  isOlderWorkCatalogEntry,
  workCursorTimestamp,
  decodeWorkBranchAttachmentV1,
  decodeWorkBranchControlOperationV2,
  decodeWorkBranchCreationOperationV1,
  decodeWorkBranchDeletionOperationV1,
  decodeWorkBranchRetentionReceiptV1,
  decodeWorkBranchCatalogV1,
  decodeWorkBranchComparisonReportV2,
  decodeWorkDeliverySelectionReceiptV1,
  decodeWorkConversationHeadV1,
  decodeWorkTranscriptPageV1,
  decodeWorkEventPageV1,
  decodeWorkTaskGraphPageV2,
  decodeWorkSessionBindingV1,
  decodeWorkBranchActivityResponseV1,
  decodeWorkExecutionViewV1,
  decodeWorkExecutionTargetPageV1,
  decodeWorkExecutionSwitchOperationV1,
  createWorkTurnDecoder,
  decodeWorkBranchInteractionPageV1,
  decodeWorkBranchInteractionReceiptV1,
} from "./work-wire";

type SessionWire = RuntimeSessionResponse;

function assertWorkRequestId(value: string): void {
  const bytes = new TextEncoder().encode(value).length;
  if (bytes === 0 || bytes > 256 || /[\u0000-\u001f\u007f-\u009f]/u.test(value)) {
    throw new TypeError(
      "requestId must be non-empty, control-free, and at most 256 UTF-8 bytes",
    );
  }
}

function assertWorkClientId(value: string): void {
  const bytes = new TextEncoder().encode(value).length;
  if (
    bytes === 0 ||
    bytes > 128 ||
    !/^[A-Za-z0-9._:-]+$/u.test(value)
  ) {
    throw new TypeError("clientId must be non-empty, canonical, and at most 128 UTF-8 bytes");
  }
}

function assertWorkExecutionExecutorId(value: string): void {
  if (
    value.length === 0 ||
    Array.from(value).length > 128 ||
    !/^[A-Za-z0-9._:-]+$/u.test(value)
  ) {
    throw new TypeError("executorId is not a canonical Work execution identity");
  }
}

function assertWorkCommitMessage(value: string): void {
  const bytes = new TextEncoder().encode(value).length;
  if (
    value.trim().length === 0 ||
    bytes > 4_096 ||
    /[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/u.test(value)
  ) {
    throw new TypeError(
      "message must be non-empty, control-free, and at most 4096 UTF-8 bytes",
    );
  }
}

type RunStatusWire = {
  explain_requested?: boolean;
  artifact_publication?: import("./types").ArtifactPublicationV1;
  run_id: string;
  session_id: string;
  parent_run_id?: string | null;
  root_run_id?: string | null;
  depth?: number;
  status: string;
  waiting_for?: string | null;
  events_count: number;
  workspace?: RunStatus["workspace"];
  executor?: RunStatus["executor"];
  transport?: string | null;
  fallback_policy?: string | null;
};

type RunListWire = {
  runs: RunStatusWire[];
  total?: number | null;
  limit: number;
  next_cursor?: RunListCursorWire | null;
};

type RunListCursorWire = {
  updated_at: string;
  run_id: string;
};

type RunInputResponseWire = {
  run_id: string;
  status: "accepted_local" | "accepted_remote" | "applied" | "returned";
  duplicate: boolean;
};

type ChatResponseWire = RuntimeChatResponse;

// The runtime projects write-only receipts and can return a provisional
// memory_id even for accepted writes. Match its remember completion rules.
function completedMemoryId(value: unknown): string | undefined {
  if (!value || typeof value !== "object" || Array.isArray(value)) return;
  const receipt = value as Record<string, unknown>;
  const { memory_id, id, status, success, skipped, error, is_active } = receipt;
  if (
    (status !== undefined && status !== "completed" && status !== "created" &&
      status !== "ok" && status !== "success") ||
    (success !== undefined && success !== true) ||
    (skipped !== undefined && skipped !== false) ||
    (is_active !== undefined && is_active !== true) ||
    error != null ||
    (memory_id !== undefined && id !== undefined && memory_id !== id)
  ) return;

  const key = memory_id === undefined ? id : memory_id;
  if (typeof key !== "string" || !key || key === "." || key === ".." ||
      key !== key.trim() || /\p{Cc}/u.test(key)) return;
  return key;
}

// Rust's str::trim uses Unicode White_Space, which differs from JS trim (e.g. U+0085/U+FEFF).
function trimServerWhitespace(value: string): string {
  return value.replace(/^\p{White_Space}+|\p{White_Space}+$/gu, "");
}

function decodeModelCatalogCursor(value: unknown): RuntimeModelCatalogCursor {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("Invalid model catalog cursor");
  }
  const { provider, model_name, model_id } = value as Record<string, unknown>;
  if (
    typeof provider !== "string" || !trimServerWhitespace(provider) ||
    typeof model_name !== "string" || !trimServerWhitespace(model_name) ||
    typeof model_id !== "string" || !trimServerWhitespace(model_id)
  ) {
    throw new Error("Invalid model catalog cursor");
  }
  return { provider, model_name, model_id };
}

function modelCatalogCursorKey(cursor: RuntimeModelCatalogCursor): string {
  return JSON.stringify([
    trimServerWhitespace(cursor.provider),
    trimServerWhitespace(cursor.model_name),
    trimServerWhitespace(cursor.model_id),
  ]);
}

function normalizeSession(w: SessionWire): SessionInfo {
  return {
    sessionId: w.session_id,
    userId: w.user_id,
    agentId: w.agent_id ?? undefined,
    title: w.title ?? undefined,
    status: w.status,
    createdAt: w.created_at,
    lastActive: w.updated_at ?? w.ended_at ?? w.created_at,
  };
}

function normalizeRunStatus(w: RunStatusWire): RunStatus {
  // Coercing null or false to zero can end polling before the final replay.
  if (!Number.isSafeInteger(w.events_count) || w.events_count < 0) {
    throw new Error("Invalid Run event watermark");
  }
  return {
    artifactPublication: w.artifact_publication,
    explainRequested: w.explain_requested === true,
    runId: w.run_id,
    sessionId: w.session_id,
    parentRunId: w.parent_run_id ?? null,
    rootRunId: w.root_run_id ?? w.run_id,
    depth: Number.isSafeInteger(w.depth) && Number(w.depth) >= 0 ? Number(w.depth) : 0,
    status: w.status as RunStatus["status"],
    eventsCount: w.events_count,
    waitingFor: normalizeRunWaitingFor(w.status, w.waiting_for),
    workspace: w.workspace,
    executor: w.executor,
    transport: w.transport ?? undefined,
    fallbackPolicy: w.fallback_policy ?? undefined,
  };
}

function normalizeRunList(w: RunListWire): RunListResponse {
  return {
    runs: w.runs.map(normalizeRunStatus),
    total: w.total ?? null,
    limit: w.limit,
    nextCursor: normalizeRunListCursor(w.next_cursor),
  };
}

function normalizeRunListCursor(
  cursor: RunListCursorWire | null | undefined,
): RunListCursor | null {
  if (!cursor) return null;
  return {
    updatedAt: cursor.updated_at,
    runId: cursor.run_id,
  };
}

function normalizeRunInputResponse(w: RunInputResponseWire): RunInputResponse {
  return {
    runId: w.run_id,
    accepted:
      w.status === "accepted_local" ||
      w.status === "accepted_remote" ||
      w.status === "applied",
    duplicate: Boolean(w.duplicate),
  };
}

function normalizeEventList(raw: EventListResponse): EventListResponse {
  return {
    ...raw,
    events: raw.events.map((ev) => ({
      ...ev,
      metadata:
        ev.metadata &&
        typeof ev.metadata === "object" &&
        !Array.isArray(ev.metadata)
          ? (ev.metadata as Record<string, unknown>)
          : {},
    })),
  };
}

/** Normalize the Memoria wire fields without inventing a ranking score. */
function normalizeMemorySearchResults(raw: unknown): MemorySearchResult[] {
  if (!Array.isArray(raw)) {
    throw new TypeError("Invalid memory recall response: expected an array");
  }
  return raw.map((value: unknown) => {
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      throw new TypeError("Invalid memory recall result: expected an object");
    }
    const row = value as Record<string, unknown>;
    const id = "memory_id" in row ? row.memory_id : row.id;
    const score = "retrieval_score" in row ? row.retrieval_score : row.score;
    if (
      typeof id !== "string" || !id.trim() ||
      typeof row.content !== "string" ||
      (score !== null && (typeof score !== "number" || !Number.isFinite(score)))
    ) {
      throw new TypeError("Invalid memory recall result: invalid id, content or score");
    }
    return { ...row, id, content: row.content, score };
  });
}

function normalizeReflectReport(
  raw: unknown,
  fallback: { sessionId: string; focus: string },
): ReflectReport {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error("Astra returned an invalid reflection report.");
  }
  const report = raw as Record<string, unknown>;
  const overview =
    report.overview &&
    typeof report.overview === "object" &&
    !Array.isArray(report.overview)
      ? (report.overview as Record<string, unknown>)
      : {};
  return {
    session_id:
      typeof report.session_id === "string" && report.session_id.trim()
        ? report.session_id
        : fallback.sessionId,
    focus:
      typeof report.focus === "string" && report.focus.trim()
        ? report.focus
        : fallback.focus,
    overview,
    diagnoses: Array.isArray(report.diagnoses) ? report.diagnoses : [],
    insights: Array.isArray(report.insights) ? report.insights : [],
    recommendations: Array.isArray(report.recommendations)
      ? report.recommendations.filter(
          (value): value is string =>
            typeof value === "string" && value.trim().length > 0,
        )
      : [],
    ...(report.reflection_context !== undefined
      ? { reflection_context: report.reflection_context }
      : {}),
    ...(typeof report.prompt_preview === "string" ||
    report.prompt_preview === null
      ? { prompt_preview: report.prompt_preview }
      : {}),
    ...(report.evidence_graph !== undefined
      ? { evidence_graph: report.evidence_graph }
      : {}),
  };
}

export function chatRequestToWire(req: ChatRequest): Record<string, unknown> {
  const body: Record<string, unknown> = {
    message: req.message,
  };
  if (req.modelSelection === "auto") {
    body.execution_policy = { model_routing: "auto" };
  } else {
    body.model_selection = modelSelectionToWire(req.modelSelection);
  }
  if (req.parts) body.parts = req.parts;
  if (req.completionChecks !== undefined) {
    body.completion_checks = req.completionChecks;
  }
  if (req.attachments) body.attachments = req.attachments;
  if (req.executionBudget) {
    body.execution_budget = {
      initial_turns: req.executionBudget.initialTurns,
      hard_turn_limit: req.executionBudget.hardTurnLimit,
    };
  }
  if (req.sessionId) body.session_id = req.sessionId;
  if (req.workBinding) {
    body.work_binding = {
      work_id: req.workBinding.workId,
      branch_id: req.workBinding.branchId,
    };
  }
  if (req.agentId) body.agent_id = req.agentId;
  if (req.agentBinding) {
    body.agent_binding = {
      id: req.agentBinding.id,
      capability_server_refs: {
        mcp: req.agentBinding.capabilityServerRefs.mcp,
        skills: req.agentBinding.capabilityServerRefs.skills,
      },
    };
  }
  if (req.runtimeAuth) {
    body.runtime_auth = {
      authorization: req.runtimeAuth.authorization,
    };
  }
  if (req.runtimeProfile) body.runtime_profile = req.runtimeProfile;
  if (req.context) body.context = req.context;
  if (req.explain !== undefined) body.explain = req.explain;
  if (req.planSubtaskId) body.plan_subtask_id = req.planSubtaskId;
  if (req.isPlanSubtask !== undefined) body.is_plan_subtask = req.isPlanSubtask;
  if (req.edgeExecutorId) body.edge_executor_id = req.edgeExecutorId;
  if (req.capabilities?.length) body.capabilities = req.capabilities;
  if (req.allowSkills?.length) body.allow_skills = req.allowSkills;
  if (req.allowTools?.length) body.allow_tools = req.allowTools;
  if (req.enabledTools !== undefined) body.enabled_tools = req.enabledTools;
  if (req.workspaceBinding) body.workspace_binding = req.workspaceBinding;
  if (req.executorBinding) body.executor_binding = req.executorBinding;
  if (req.skillSearch) {
    body.skill_search = {
      dynamic_surface: req.skillSearch.dynamicSurface,
      min_catalog_size: req.skillSearch.minCatalogSize,
      surface_cap: req.skillSearch.surfaceCap,
    };
  }
  return body;
}

/**
 * Astra HTTP + SSE client for server communication.
 *
 * Handles authentication (JWT with auto-refresh), REST endpoints for
 * sessions/runs, and SSE streaming for chat responses. Paths default to the
 * same layout as `astra-thin-client` / `astra-server`; set `pathPrefix` when a
 * gateway mounts the API under a prefix.
 */
type RefreshAttempt = {
  phase: "refreshing" | "notifying" | "done";
  result: boolean;
  waiters: Set<(result: boolean) => void>;
};

type TokenRevision = {
  accessToken: string | null;
  refreshToken: string | null;
  notification: "pending" | "succeeded" | "failed";
  attempt: RefreshAttempt | null;
};

function tokenRevision(accessToken: string | null, refreshToken: string | null): TokenRevision {
  return { accessToken, refreshToken, notification: "succeeded", attempt: null };
}

export class AstraClient {
  private config: AstraClientConfig;
  private tokens: TokenRevision;
  private authGeneration = 0;
  private authAttempt: object | null = null;

  constructor(config: AstraClientConfig) {
    this.config = config;
    this.tokens = tokenRevision(config.accessToken ?? null, config.refreshToken ?? null);
  }

  private apiPath(path: string): string {
    const base = this.config.baseUrl.replace(/\/$/, "");
    return `${base}${joinApiPath(this.config.pathPrefix, path)}`;
  }

  // ─── Auth ──────────────────────────────────────────────────────────

  /**
   * Register a new user account. The server requires `email`; if omitted,
   * a placeholder `{username}@users.local.astra` is sent.
   */
  async register(
    username: string,
    password: string,
    options?: { email?: string; displayName?: string },
  ): Promise<AuthResult> {
    const email = options?.email ?? `${username}@users.local.astra`;
    const body: Record<string, unknown> = { username, email, password };
    if (options?.displayName) body.display_name = options.displayName;
    return this.authenticate(PATH_AUTH_REGISTER, body);
  }

  /** Log in with username/password. Stores tokens automatically. */
  async login(username: string, password: string): Promise<AuthResult> {
    return this.authenticate(PATH_AUTH_LOGIN, {
      username,
      password,
    });
  }

  private async authenticate(path: string, body: unknown): Promise<AuthResult> {
    const attempt = {};
    this.authAttempt = attempt;
    try {
      const response = await this.request(path, {
        method: "POST",
        body: JSON.stringify(body),
      }, { auth: "none" });
      const result = await response.json() as AuthResult;
      if (this.authAttempt !== attempt) {
        throw new Error("Authentication attempt was superseded");
      }
      this.setTokens(result.access_token, result.refresh_token);
      return result;
    } finally {
      if (this.authAttempt === attempt) this.authAttempt = null;
    }
  }

  /** Log out and clear stored tokens. Requires refresh token in client state. */
  async logout(): Promise<void> {
    this.authGeneration++;
    this.authAttempt = null;
    const refreshToken = this.tokens.refreshToken;
    this.tokens = tokenRevision(null, null);
    if (refreshToken) {
      await this.request(PATH_AUTH_LOGOUT, {
        method: "POST",
        body: JSON.stringify({ refresh_token: refreshToken }),
      }, { auth: "none" });
    }
  }

  /** Get the current authenticated user's info. */
  async getMe(): Promise<UserInfo> {
    return this.fetch<UserInfo>(PATH_AUTH_ME);
  }

  async getReauthenticationOptions(): Promise<{ method: "password" } | { method: "memoria"; verification_url: string }> {
    const value = await this.fetch<{ method: string; verification_url?: unknown }>(PATH_AUTH_REAUTHENTICATE);
    if (value?.method === "password") return { method: "password" };
    if (value?.method === "memoria" && typeof value.verification_url === "string") {
      const url = new URL(value.verification_url);
      if (!url.username && !url.password && !url.hash && !url.search &&
          (url.protocol === "https:" || (url.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)))) {
        return { method: "memoria", verification_url: url.toString() };
      }
    }
    throw new TypeError("reauthentication options are invalid");
  }

  async reauthenticate(
    credential: string | { memoriaProof: string },
    purpose: ReauthenticationPurpose,
  ): Promise<ReauthenticationProof> {
    let evidence: { password: string } | { memoria_proof: string };
    if (typeof credential === "string") {
      if (credential.length === 0 || credential.length > 4096) {
        throw new TypeError("password must be non-empty and bounded");
      }
      evidence = { password: credential };
    } else {
      if (!credential || Object.keys(credential).join() !== "memoriaProof" || !/^msu_[a-f0-9]{64}$/.test(credential.memoriaProof)) {
        throw new TypeError("a fresh Memoria verification proof is required");
      }
      evidence = { memoria_proof: credential.memoriaProof };
    }
    const raw = await this.post<unknown>(PATH_AUTH_REAUTHENTICATE, { ...evidence, purpose });
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
      throw new TypeError("reauthentication response must be an object");
    }
    const object = raw as Record<string, unknown>;
    if (
      Object.keys(object).sort().join("\0") !== "expires_in\0proof\0purpose" ||
      typeof object.proof !== "string" ||
      object.proof.length === 0 ||
      object.proof.length > 160 ||
      object.proof.trim() !== object.proof ||
      object.purpose !== purpose ||
      !Number.isSafeInteger(object.expires_in) ||
      Number(object.expires_in) < 1
    ) {
      throw new TypeError("reauthentication response is invalid");
    }
    return {
      proof: object.proof,
      purpose,
      expires_in: Number(object.expires_in),
    };
  }

  setTokens(accessToken: string, refreshToken?: string): void {
    this.authGeneration++;
    this.authAttempt = null;
    this.tokens = tokenRevision(accessToken, refreshToken || null);
  }

  /** A detached snapshot of the credentials currently owned by this client. */
  getTokens(): Readonly<{ accessToken: string | null; refreshToken: string | null }> {
    return { accessToken: this.tokens.accessToken, refreshToken: this.tokens.refreshToken };
  }

  private tryRefreshToken(generation: number, revision: TokenRevision, signal?: AbortSignal | null): Promise<boolean> {
    if (signal?.aborted) return Promise.reject(signal.reason);
    if (generation !== this.authGeneration) return Promise.resolve(false);
    // Do not overlap notifications: an older async persistence callback could
    // otherwise overwrite the successor refresh token after rotation.
    if (this.tokens.notification === "pending") return Promise.resolve(false);
    let attempt = revision.attempt;
    if (attempt?.phase === "notifying") return Promise.resolve(false);
    if (attempt?.phase === "done") {
      const newerAttempt = this.tokens.attempt;
      if (newerAttempt?.phase === "refreshing") {
        // Join the newer rotation instead of retrying a token that another
        // request has already rejected.
        attempt = newerAttempt;
      } else {
        return Promise.resolve(
          (attempt.result || revision !== this.tokens) && this.tokens.notification === "succeeded",
        );
      }
    }
    if (!attempt) {
      if (revision !== this.tokens || !revision.refreshToken) return Promise.resolve(false);
      attempt = { phase: "refreshing", result: false, waiters: new Set() };
      revision.attempt = attempt;
      const current = attempt;
      const finish = (result: boolean) => {
        current.phase = "done";
        current.result = result;
        // Failed network/HTTP refreshes may be tried again later.
        if (revision === this.tokens) revision.attempt = null;
        for (const settle of current.waiters) settle(result);
      };
      void this.refreshTokens(generation, revision, current).then(
        result => {
          finish(result);
        },
        () => {
          finish(false);
        },
      );
    }
    const current = attempt;
    return new Promise<boolean>((resolve, reject) => {
      const cleanup = () => {
        current.waiters.delete(settle);
        signal?.removeEventListener("abort", abort);
      };
      const settle = (result: boolean) => { cleanup(); resolve(result); };
      const abort = () => { cleanup(); reject(signal?.reason); };
      current.waiters.add(settle);
      signal?.addEventListener("abort", abort, { once: true });
      if (signal?.aborted) abort();
    });
  }

  private async refreshTokens(generation: number, revision: TokenRevision, attempt: RefreshAttempt): Promise<boolean> {
    try {
      const res = await fetch(this.apiPath(PATH_AUTH_REFRESH), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ refresh_token: revision.refreshToken }),
        // A shared refresh has its own budget. Caller cancellation only removes that waiter.
        signal: AbortSignal.timeout(30_000),
        cache: "no-store",
        redirect: "error", // Never forward refresh credentials to a redirect target.
      });
      if (!res.ok) {
        void res.body?.cancel().catch(() => undefined);
        return false;
      }
      const data = (await res.json()) as AuthResult;
      if (
        generation !== this.authGeneration ||
        !data ||
        typeof data.access_token !== "string" ||
        typeof data.refresh_token !== "string"
      ) return false;
      const next = tokenRevision(data.access_token, data.refresh_token);
      this.tokens = next;
      if (this.config.onTokenRefresh) {
        next.notification = "pending";
        attempt.phase = "notifying";
        try {
          await this.config.onTokenRefresh({ accessToken: data.access_token, refreshToken: data.refresh_token });
          next.notification = "succeeded";
        } catch {
          next.notification = "failed";
          return false;
        }
      }
      return generation === this.authGeneration && this.tokens.notification === "succeeded";
    } catch {
      return false;
    }
  }

  private buildHeaders(auth: "optional" | "none"): Record<string, string> {
    const headers = new Headers(headersInitToRecord(this.config.headers ?? {}));
    if (auth === "none") headers.delete("Authorization");
    else if (this.tokens.accessToken) headers.set("Authorization", `Bearer ${this.tokens.accessToken}`);
    return headersInitToRecord({}, headers);
  }

  private streamHeaders(extra?: Record<string, string>): Record<string, string> {
    const headers = new Headers(headersInitToRecord(this.config.headers ?? {}));
    headers.delete("Authorization");
    return headersInitToRecord(headersInitToRecord({}, headers), extra);
  }

  // ─── HTTP helpers ──────────────────────────────────────────────────

  /** Raw, body-neutral transport; returns the final response without consuming it. */
  async fetchResponse(
    path: string,
    init?: RequestInit,
    options?: { auth?: "optional" | "none"; retryUnauthorized?: boolean },
  ): Promise<Response> {
    const auth = options?.auth ?? "optional";
    const url = this.apiPath(path);
    const generation = this.authGeneration;
    const revision = this.tokens;
    const accessToken = revision.accessToken;
    const requestHeaders = headersInitToRecord({}, init?.headers);
    const explicitAuthorization = new Headers(requestHeaders).has("Authorization")
      || (!accessToken && new Headers(headersInitToRecord(this.config.headers ?? {})).has("Authorization"));
    const method = (init?.method ?? "GET").toUpperCase();
    const replayable = !(typeof ReadableStream !== "undefined" && init?.body instanceof ReadableStream);
    const mayRetry = options?.retryUnauthorized ?? (method === "GET" || method === "HEAD");
    const send = () => fetch(url, {
      ...init,
      headers: headersInitToRecord(this.buildHeaders(auth), requestHeaders),
    });
    const res = await send();
    if (res.status === 401 && auth !== "none" && (accessToken || revision.refreshToken) && !explicitAuthorization && mayRetry && replayable && !init?.signal?.aborted) {
      try {
        const refreshed = await this.tryRefreshToken(generation, revision, init?.signal);
        init?.signal?.throwIfAborted();
        if (!refreshed || generation !== this.authGeneration || this.tokens.notification !== "succeeded") return res;
      } catch (error) {
        void res.body?.cancel().catch(() => undefined);
        throw error;
      }
      void res.body?.cancel().catch(() => undefined);
      return send();
    }
    return res;
  }

  private async request(
    path: string,
    init?: RequestInit,
    options?: { auth?: "optional" | "none"; stream?: boolean },
  ): Promise<Response> {
    const method = (init?.method ?? "GET").toUpperCase();
    const json = init?.body != null && ["POST", "PUT", "PATCH", "DELETE"].includes(method);
    const signal = options?.stream ? init?.signal ?? undefined : undefined;
    signal?.throwIfAborted();
    const request = this.fetchResponse(path, {
      ...init,
      headers: headersInitToRecord(json ? { "Content-Type": "application/json" } : {}, init?.headers),
    }, { auth: options?.auth, retryUnauthorized: true });

    const res = signal ? await waitForStreamHeaders(request, signal) : await request;
    // Cancellation can race the handoff from headers to either body reader.
    if (signal?.aborted) {
      void res.body?.cancel().catch(() => {});
      signal.throwIfAborted();
    }
    if (!res.ok) {
      const error = await readStreamHttpError(res, signal, readAstraError);
      signal?.throwIfAborted();
      throw new AstraApiError(
        res.status,
        error.detail,
        path,
        error.code,
        error.category,
        error.retryable,
        error.actionHints,
        error.requestId,
      );
    }

    return res;
  }

  async fetch<T>(path: string, init?: RequestInit): Promise<T> {
    const res = await this.request(path, init);

    if (res.status === 204 || res.headers.get("content-length") === "0") {
      return undefined as T;
    }

    const text = await res.text();
    if (!text) return undefined as T;
    try {
      return JSON.parse(text) as T;
    } catch (parseErr) {
      const msg =
        parseErr instanceof Error ? parseErr.message : String(parseErr);
      throw new AstraApiError(
        res.status,
        `Invalid JSON response: ${msg}; body starts: ${text.slice(0, 500)}`,
        path,
      );
    }
  }

  async post<T>(path: string, body?: unknown, init?: RequestInit): Promise<T> {
    return this.fetch<T>(path, {
      ...init,
      method: "POST",
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
  }

  async put<T>(path: string, body?: unknown, init?: RequestInit): Promise<T> {
    return this.fetch<T>(path, {
      ...init,
      method: "PUT",
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
  }

  // ─── Work ─────────────────────────────────────────────────────────

  /** List one bounded owner-scoped Work page in stable creation order. */
  async listWorks(
    options: { cursor?: WorkCatalogCursorV1; limit?: number; signal?: AbortSignal } = {},
  ): Promise<WorkCatalogPageV1> {
    const { limit, signal } = options;
    const cursor = options.cursor === undefined ? undefined : { ...options.cursor };
    if (
      limit !== undefined &&
      (!Number.isSafeInteger(limit) || limit < 1 || limit > 50)
    ) {
      throw new TypeError("limit must be a safe integer between 1 and 50");
    }
    if (cursor !== undefined) {
      workPath(cursor.work_id);
      if (
        !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$/u.test(
          cursor.created_at,
        ) ||
        !Number.isFinite(Date.parse(cursor.created_at))
      ) {
        throw new TypeError("cursor.created_at must be an RFC 3339 UTC timestamp");
      }
    }
    const raw = await this.fetch<unknown>(
      `${PATH_WORKS}${buildQueryString({
        before_created_at: cursor?.created_at,
        before_work_id: cursor?.work_id,
        limit,
      })}`,
      {
        cache: "no-store",
        headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
        signal,
      },
    );
    const page = decodeWorkCatalogPageV1(raw);
    if (limit !== undefined && page.entries.length > limit) {
      throw new TypeError("Work catalog page exceeds the requested limit");
    }
    // The decoder enforces page order; SQL binds the request cursor at microsecond precision.
    if (
      cursor && page.entries.length &&
      !isOlderWorkCatalogEntry(page.entries[0]!, {
        ...cursor, created_at: workCursorTimestamp(cursor.created_at),
      })
    ) {
      throw new TypeError("Work catalog page does not advance past the requested cursor");
    }
    return page;
  }

  /** Atomically start one Work with a server-owned branch and conversation. */
  async createWork(input: WorkCreateInput): Promise<WorkObservationReportV1> {
    assertWorkRequestId(input.requestId);
    const goalBytes = new TextEncoder().encode(input.goal).length;
    if (input.goal.trim().length === 0 || goalBytes > 8 * 1024) {
      throw new TypeError(
        "goal must be non-empty and at most 8192 UTF-8 bytes",
      );
    }
    const raw = await this.post<unknown>(
      PATH_WORKS,
      { request_id: input.requestId, goal: input.goal },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    return decodeWorkObservationReportV1(raw);
  }

  /** Read one canonical Work without exposing its internal session identity. */
  async getWorkOverview(workId: string): Promise<WorkObservationReportV1> {
    const raw = await this.fetch<unknown>(workPath(workId), {
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
    });
    return decodeWorkObservationReportV1(raw);
  }

  /** Read the complete bounded set of active alternatives for one Work. */
  async listWorkBranches(workId: string): Promise<WorkBranchCatalogV1> {
    const raw = await this.fetch<unknown>(workBranchesPath(workId), {
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
    });
    const catalog = decodeWorkBranchCatalogV1(raw);
    if (catalog.work_id !== workId) {
      throw new TypeError("Work branch catalog identity disagrees with the requested Work");
    }
    return catalog;
  }

  /** Read the owner-scoped root Run status for one branch without attaching it. */
  async getWorkBranchActivity(
    workId: string,
    branchId: string,
    options: { signal?: AbortSignal } = {},
  ): Promise<WorkBranchActivityResponseV1> {
    const raw = await this.fetch<unknown>(workBranchActivityPath(workId, branchId), {
      cache: "no-store",
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
      signal: options.signal,
    });
    const activity = decodeWorkBranchActivityResponseV1(raw);
    if (activity.work_id !== workId || activity.branch_id !== branchId) {
      throw new TypeError("Work branch activity identity disagrees with the request");
    }
    return activity;
  }

  /** Read the authoritative provider and generation for a Work branch. */
  async getWorkBranchExecution(
    workId: string,
    branchId: string,
  ): Promise<WorkExecutionViewV1> {
    const raw = await this.fetch<unknown>(workBranchExecutionPath(workId, branchId), {
      cache: "no-store",
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
    });
    const execution = decodeWorkExecutionViewV1(raw);
    if (execution.work_id !== workId || execution.branch_id !== branchId) {
      throw new TypeError("Work execution identity disagrees with the requested branch");
    }
    return execution;
  }

  /** List a bounded set of owner-scoped Edge targets for a Work branch. */
  async listWorkBranchExecutionTargets(
    workId: string,
    branchId: string,
  ): Promise<WorkExecutionTargetPageV1> {
    const raw = await this.fetch<unknown>(workBranchExecutionTargetsPath(workId, branchId), {
      cache: "no-store",
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
    });
    const page = decodeWorkExecutionTargetPageV1(raw);
    if (page.work_id !== workId || page.branch_id !== branchId) {
      throw new TypeError("Work execution target page identity disagrees with the request");
    }
    return page;
  }

  /** Request an Edge→Edge handoff using one controller attachment and CAS generation. */
  async switchWorkBranchExecution(
    workId: string,
    branchId: string,
    input: WorkExecutionSwitchInputV1,
  ): Promise<WorkExecutionSwitchOperationV1> {
    assertWorkRequestId(input.requestId);
    workBranchAttachmentPath(workId, branchId, input.attachmentId);
    assertWorkExecutionExecutorId(input.target.executorId);
    if (!Number.isSafeInteger(input.expectedGeneration) || input.expectedGeneration < 1) {
      throw new TypeError("expectedGeneration must be a positive safe integer");
    }
    const raw = await this.post<unknown>(
      workBranchExecutionSwitchesPath(workId, branchId),
      {
        request_id: input.requestId,
        attachment_id: input.attachmentId,
        expected_generation: input.expectedGeneration,
        target: { kind: "edge", executor_id: input.target.executorId },
      },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const operation = decodeWorkExecutionSwitchOperationV1(raw);
    if (operation.work_id !== workId || operation.branch_id !== branchId) {
      throw new TypeError("Work execution switch identity disagrees with the request");
    }
    return operation;
  }

  /** Observe one durable handoff without replaying its workspace proof. */
  async getWorkBranchExecutionSwitch(
    workId: string,
    branchId: string,
    operationId: string,
  ): Promise<WorkExecutionSwitchOperationV1> {
    const raw = await this.fetch<unknown>(
      workBranchExecutionSwitchPath(workId, branchId, operationId),
      { cache: "no-store", headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const operation = decodeWorkExecutionSwitchOperationV1(raw);
    if (
      operation.work_id !== workId ||
      operation.branch_id !== branchId ||
      operation.operation_id !== operationId
    ) {
      throw new TypeError("Work execution switch identity disagrees with the requested resource");
    }
    return operation;
  }

  /** Retry a failed or interrupted handoff with the caller's current controller attachment. */
  async retryWorkBranchExecutionSwitch(
    workId: string,
    branchId: string,
    operationId: string,
    attachmentId: string,
  ): Promise<WorkExecutionSwitchOperationV1> {
    workBranchAttachmentPath(workId, branchId, attachmentId);
    const raw = await this.post<unknown>(
      workBranchExecutionSwitchRetryPath(workId, branchId, operationId),
      { attachment_id: attachmentId },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const operation = decodeWorkExecutionSwitchOperationV1(raw);
    if (
      operation.work_id !== workId ||
      operation.branch_id !== branchId ||
      operation.operation_id !== operationId
    ) {
      throw new TypeError("Work execution retry identity disagrees with the requested resource");
    }
    return operation;
  }

  /** Read one bounded archive-time page without scanning active alternatives. */
  async listArchivedWorkBranches(
    workId: string,
    params: WorkArchivedBranchListParamsV1 = {},
  ): Promise<WorkArchivedBranchPageV1> {
    const { limit } = params;
    const before = params.before === undefined ? undefined : { ...params.before };
    if (
      limit !== undefined &&
      (!Number.isSafeInteger(limit) || limit < 1 || limit > 100)
    ) {
      throw new TypeError("limit must be a positive safe integer at most 100");
    }
    if (before !== undefined) {
      workBranchActionsPath(workId, before.branch_id);
      if (
        !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$/u.test(
          before.archived_at,
        ) ||
        !Number.isFinite(Date.parse(before.archived_at))
      ) {
        throw new TypeError("before.archived_at must be an RFC 3339 UTC timestamp");
      }
    }
    const raw = await this.fetch<unknown>(
      `${workArchivedBranchesPath(workId)}${buildQueryString({
        before_archived_at: before?.archived_at,
        before_branch_id: before?.branch_id,
        limit,
      })}`,
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const page = decodeWorkArchivedBranchPageV1(raw);
    if (page.work_id !== workId) {
      throw new TypeError("Archived Work branch page identity disagrees with the request");
    }
    if (limit !== undefined && page.branches.length > limit) {
      throw new TypeError("Archived Work branch page exceeds the requested limit");
    }
    if (
      before && page.branches.length &&
      !isOlderArchivedBranch(page.branches[0]!, {
        ...before, archived_at: workCursorTimestamp(before.archived_at),
      })
    ) {
      throw new TypeError("Archived Work branch page does not follow the requested cursor");
    }
    return page;
  }

  /** Compare two exact active branches without model ranking or inferred facts. */
  async compareWorkBranches(
    workId: string,
    leftBranchId: string,
    rightBranchId: string,
  ): Promise<WorkBranchComparisonReportV2> {
    if (leftBranchId === rightBranchId) {
      throw new TypeError("two distinct Work branches are required");
    }
    const raw = await this.post<unknown>(
      workBranchComparisonsPath(workId),
      { left_branch_id: leftBranchId, right_branch_id: rightBranchId },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const report = decodeWorkBranchComparisonReportV2(raw);
    if (
      report.work_id !== workId ||
      report.left.branch_id !== leftBranchId ||
      report.right.branch_id !== rightBranchId
    ) {
      throw new TypeError("Work branch comparison identity disagrees with the request");
    }
    return report;
  }

  /** Select one exact compared branch as the Work result with a pinned evidence basis. */
  async selectWorkDeliveryBranch(
    workId: string,
    input: WorkDeliverySelectionInputV1,
  ): Promise<WorkDeliverySelectionReceiptV1> {
    assertWorkRequestId(input.requestId);
    for (const [name, revision] of [
      ["expectedWorkRevision", input.expectedWorkRevision],
      ["expectedBranchRevision", input.expectedBranchRevision],
      ["expectedGoalRevision", input.expectedGoalRevision],
      ["expectedGraphRevision", input.expectedGraphRevision],
    ] as const) {
      if (!Number.isSafeInteger(revision) || revision < 1) {
        throw new TypeError(`${name} must be a positive safe integer`);
      }
    }
    if (
      input.expectedSubject !== null &&
      (!Number.isSafeInteger(input.expectedSubject.graphRevision) ||
        input.expectedSubject.graphRevision < 1)
    ) {
      throw new TypeError("expectedSubject.graphRevision must be a positive safe integer");
    }
    const raw = await this.post<unknown>(
      workActionsPath(workId),
      {
        request_id: input.requestId,
        expected_work_revision: input.expectedWorkRevision,
        action: {
          kind: "select_delivery_branch",
          branch_id: input.branchId,
          expected_branch_revision: input.expectedBranchRevision,
          expected_goal_revision: input.expectedGoalRevision,
          expected_graph_revision: input.expectedGraphRevision,
          expected_subject:
            input.expectedSubject === null
              ? null
              : {
                  graph_revision: input.expectedSubject.graphRevision,
                  subject_ref: input.expectedSubject.subjectRef,
                  subject_revision: input.expectedSubject.subjectRevision,
                },
        },
      },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const receipt = decodeWorkDeliverySelectionReceiptV1(raw);
    if (
      receipt.work_id !== workId ||
      receipt.request_id !== input.requestId ||
      receipt.delivery_branch_id !== input.branchId ||
      receipt.branch_revision !== input.expectedBranchRevision ||
      receipt.graph_revision !== input.expectedGraphRevision
    ) {
      throw new TypeError("Work delivery selection receipt disagrees with the request");
    }
    return receipt;
  }

  /** Hide a non-delivery branch while preserving its conversation and lineage. */
  async archiveWorkBranch(
    workId: string,
    branchId: string,
    input: WorkBranchRetentionInputV1,
  ): Promise<WorkBranchRetentionReceiptV1> {
    return this.changeWorkBranchRetention(workId, branchId, "archive", input);
  }

  /** Return an archived branch to the active Work branch set. */
  async restoreWorkBranch(
    workId: string,
    branchId: string,
    input: WorkBranchRetentionInputV1,
  ): Promise<WorkBranchRetentionReceiptV1> {
    return this.changeWorkBranchRetention(workId, branchId, "restore", input);
  }

  private async changeWorkBranchRetention(
    workId: string,
    branchId: string,
    kind: "archive" | "restore",
    input: WorkBranchRetentionInputV1,
  ): Promise<WorkBranchRetentionReceiptV1> {
    assertWorkRequestId(input.requestId);
    for (const [name, revision] of [
      ["expectedWorkRevision", input.expectedWorkRevision],
      ["expectedBranchRevision", input.expectedBranchRevision],
    ] as const) {
      if (!Number.isSafeInteger(revision) || revision < 1) {
        throw new TypeError(`${name} must be a positive safe integer`);
      }
    }
    const raw = await this.post<unknown>(
      workBranchActionsPath(workId, branchId),
      {
        request_id: input.requestId,
        expected_work_revision: input.expectedWorkRevision,
        expected_branch_revision: input.expectedBranchRevision,
        action: { kind },
      },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const receipt = decodeWorkBranchRetentionReceiptV1(raw);
    if (
      receipt.work_id !== workId ||
      receipt.branch_id !== branchId ||
      receipt.request_id !== input.requestId ||
      receipt.kind !== kind ||
      (receipt.outcome === "applied" &&
        (receipt.work_revision !== input.expectedWorkRevision + 1 ||
          receipt.branch_revision !== input.expectedBranchRevision + 1)) ||
      (receipt.outcome === "already_in_state" &&
        (receipt.work_revision !== input.expectedWorkRevision ||
          receipt.branch_revision !== input.expectedBranchRevision))
    ) {
      throw new TypeError("Work branch retention receipt disagrees with the request");
    }
    return receipt;
  }

  /** Durably observe the current branch head without acquiring control or history. */
  async attachWorkBranch(
    workId: string,
    branchId: string,
    input: {
      requestId: string;
      clientId?: string;
      surface: WorkAttachmentSurface;
    },
  ): Promise<WorkBranchAttachmentV1> {
    assertWorkRequestId(input.requestId);
    if (input.clientId !== undefined) {
      assertWorkClientId(input.clientId);
    }
    const body: {
      request_id: string;
      client_id?: string;
      surface: WorkAttachmentSurface;
    } = {
      request_id: input.requestId,
      surface: input.surface,
    };
    if (input.clientId !== undefined) {
      body.client_id = input.clientId;
    }
    const raw = await this.post<unknown>(
      workBranchAttachmentsPath(workId, branchId),
      body,
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const attachment = decodeWorkBranchAttachmentV1(raw);
    if (attachment.work_id !== workId || attachment.branch_id !== branchId) {
      throw new TypeError("Work attachment identity disagrees with the requested branch");
    }
    return attachment;
  }

  /** Release read continuity without changing branch control or execution. */
  async detachWorkBranch(
    workId: string,
    branchId: string,
    attachmentId: string,
  ): Promise<void> {
    await this.fetch<void>(workBranchAttachmentPath(workId, branchId, attachmentId), {
      method: "DELETE",
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
    });
  }

  /** Execute one explicit, revision-pinned conversation-control command. */
  async controlWorkBranch(
    workId: string,
    branchId: string,
    input: {
      requestId: string;
      expectedBranchRevision: number;
      expectedControlBasis: WorkBranchControlBasisV1;
      command: WorkBranchControlCommand;
    },
  ): Promise<WorkBranchControlOperationV2> {
    assertWorkRequestId(input.requestId);
    if (!Number.isSafeInteger(input.expectedBranchRevision) || input.expectedBranchRevision < 1) {
      throw new TypeError("expectedBranchRevision must be a positive safe integer");
    }
    if (
      !Number.isSafeInteger(input.expectedControlBasis.writer_epoch) ||
      input.expectedControlBasis.writer_epoch < 0
    ) {
      throw new TypeError("expected control writer epoch must be a non-negative safe integer");
    }
    const root = input.expectedControlBasis.canonical_root_hash;
    if (root !== null && !/^[0-9a-f]{64}$/u.test(root)) {
      throw new TypeError("expected canonical root must be a canonical SHA-256 hash");
    }
    const attachmentId = input.command.attachmentId;
    workBranchAttachmentPath(workId, branchId, attachmentId);
    const command =
      input.command.kind === "force_takeover"
        ? (() => {
            const proof = input.command.reauthenticationProof;
            if (proof.length === 0 || proof.trim() !== proof || proof.length > 160) {
              throw new TypeError("reauthenticationProof must be a bounded opaque credential");
            }
            return {
              kind: input.command.kind,
              attachment_id: attachmentId,
              reauthentication_proof: proof,
            };
          })()
        : { kind: input.command.kind, attachment_id: attachmentId };
    const raw = await this.post<unknown>(
      workBranchControlOperationsPath(workId, branchId),
      {
        request_id: input.requestId,
        expected_branch_revision: input.expectedBranchRevision,
        expected_writer_epoch: input.expectedControlBasis.writer_epoch,
        expected_canonical_root_hash: root,
        command,
      },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const operation = decodeWorkBranchControlOperationV2(raw);
    if (operation.work_id !== workId || operation.branch_id !== branchId) {
      throw new TypeError("Work control operation identity disagrees with the requested branch");
    }
    return operation;
  }

  /** Observe a durable branch-control result without replaying its command. */
  async getWorkBranchControlOperation(
    workId: string,
    branchId: string,
    operationId: string,
  ): Promise<WorkBranchControlOperationV2> {
    const raw = await this.fetch<unknown>(
      workBranchControlOperationPath(workId, branchId, operationId),
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const operation = decodeWorkBranchControlOperationV2(raw);
    if (
      operation.operation_id !== operationId ||
      operation.work_id !== workId ||
      operation.branch_id !== branchId
    ) {
      throw new TypeError("Work control operation identity disagrees with the requested resource");
    }
    return operation;
  }

  /** Request cancellation; terminal operations return the server's typed conflict. */
  async abortWorkBranchControlOperation(
    workId: string,
    branchId: string,
    operationId: string,
  ): Promise<void> {
    await this.fetch<void>(workBranchControlOperationPath(workId, branchId, operationId), {
      method: "DELETE",
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
    });
  }

  /** Create an isolated alternative from one exact committed conversation head. */
  async forkWorkBranch(
    workId: string,
    originBranchId: string,
    input: WorkBranchCreationInputV1,
  ): Promise<WorkBranchCreationOperationV1> {
    assertWorkRequestId(input.requestId);
    if (
      !Number.isSafeInteger(input.expectedBranchRevision) ||
      input.expectedBranchRevision < 1
    ) {
      throw new TypeError("expectedBranchRevision must be a positive safe integer");
    }
    const committedCursor = decodeWorkConversationHeadV1(input.committedCursor);
    const raw = await this.post<unknown>(
      workBranchForksPath(workId, originBranchId),
      {
        request_id: input.requestId,
        expected_branch_revision: input.expectedBranchRevision,
        committed_cursor: committedCursor,
      },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const operation = decodeWorkBranchCreationOperationV1(raw);
    if (
      operation.work_id !== workId ||
      operation.origin_branch_id !== originBranchId
    ) {
      throw new TypeError("Work fork operation identity disagrees with the requested branch");
    }
    return operation;
  }

  /** Observe the exact durable fork operation without replaying branch creation. */
  async getWorkBranchForkOperation(
    workId: string,
    originBranchId: string,
    operationId: string,
    options: { signal?: AbortSignal } = {},
  ): Promise<WorkBranchCreationOperationV1> {
    const raw = await this.fetch<unknown>(
      workBranchForkPath(workId, originBranchId, operationId),
      {
        cache: "no-store",
        headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
        signal: options.signal,
      },
    );
    const operation = decodeWorkBranchCreationOperationV1(raw);
    if (
      operation.operation_id !== operationId ||
      operation.work_id !== workId ||
      operation.origin_branch_id !== originBranchId
    ) {
      throw new TypeError("Work fork operation identity disagrees with the requested resource");
    }
    return operation;
  }

  /** Abort only a pending fork; visible child branches are never deleted here. */
  async abortWorkBranchForkOperation(
    workId: string,
    originBranchId: string,
    operationId: string,
  ): Promise<void> {
    await this.fetch<void>(workBranchForkPath(workId, originBranchId, operationId), {
      method: "DELETE",
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
    });
  }

  /** Irreversibly delete a non-delivery branch through its durable operation. */
  async deleteWorkBranch(
    workId: string,
    branchId: string,
    input: WorkBranchDeletionInputV1,
  ): Promise<WorkBranchDeletionOperationV1> {
    assertWorkRequestId(input.requestId);
    for (const [name, revision] of [
      ["expectedWorkRevision", input.expectedWorkRevision],
      ["expectedBranchRevision", input.expectedBranchRevision],
    ] as const) {
      if (!Number.isSafeInteger(revision) || revision < 1) {
        throw new TypeError(`${name} must be a positive safe integer`);
      }
    }
    const raw = await this.post<unknown>(
      workBranchDeletionOperationsPath(workId, branchId),
      {
        request_id: input.requestId,
        expected_work_revision: input.expectedWorkRevision,
        expected_branch_revision: input.expectedBranchRevision,
      },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const operation = decodeWorkBranchDeletionOperationV1(raw);
    if (operation.work_id !== workId || operation.branch_id !== branchId) {
      throw new TypeError("Work deletion operation identity disagrees with the requested branch");
    }
    return operation;
  }

  /** Observe deletion convergence without replaying the destructive request. */
  async getWorkBranchDeletionOperation(
    workId: string,
    branchId: string,
    operationId: string,
    options: { signal?: AbortSignal } = {},
  ): Promise<WorkBranchDeletionOperationV1> {
    const raw = await this.fetch<unknown>(
      workBranchDeletionOperationPath(workId, branchId, operationId),
      {
        cache: "no-store",
        headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
        signal: options.signal,
      },
    );
    const operation = decodeWorkBranchDeletionOperationV1(raw);
    if (
      operation.operation_id !== operationId ||
      operation.work_id !== workId ||
      operation.branch_id !== branchId
    ) {
      throw new TypeError("Work deletion operation identity disagrees with the requested resource");
    }
    return operation;
  }

  /** Read one bounded chronological page from the committed branch transcript. */
  async getWorkBranchTranscript(
    workId: string,
    branchId: string,
    options: { beforeItemSeq?: number; limit?: number } = {},
  ): Promise<WorkTranscriptPageV1> {
    const { beforeItemSeq, limit } = options;
    if (
      beforeItemSeq !== undefined &&
      (!Number.isSafeInteger(beforeItemSeq) || beforeItemSeq < 1)
    ) {
      throw new TypeError("beforeItemSeq must be a positive safe integer");
    }
    if (
      limit !== undefined &&
      (!Number.isSafeInteger(limit) || limit < 1 || limit > 50)
    ) {
      throw new TypeError("limit must be a safe integer between 1 and 50");
    }
    const query = new URLSearchParams();
    if (beforeItemSeq !== undefined) {
      query.set("before_item_seq", String(beforeItemSeq));
    }
    if (limit !== undefined) query.set("limit", String(limit));
    const suffix = query.size === 0 ? "" : `?${query.toString()}`;
    const raw = await this.fetch<unknown>(
      `${workBranchTranscriptPath(workId, branchId)}${suffix}`,
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const page = decodeWorkTranscriptPageV1(raw);
    if (page.work_id !== workId || page.branch_id !== branchId) {
      throw new TypeError("Work transcript identity disagrees with the requested branch");
    }
    if (beforeItemSeq !== undefined && page.items.some((item) => item.item_seq >= beforeItemSeq)) {
      throw new TypeError("Work transcript items must precede the requested beforeItemSeq");
    }
    if (limit !== undefined && page.items.length > limit) {
      throw new TypeError("Work transcript page exceeds the requested limit");
    }
    return page;
  }

  /** Read a bounded semantic event page. */
  async listWorkEvents(
    workId: string,
    options: { afterEventSeq?: number; limit?: number } = {},
  ): Promise<WorkEventPageV1> {
    const { afterEventSeq, limit } = options;
    if (
      afterEventSeq !== undefined &&
      (!Number.isSafeInteger(afterEventSeq) || afterEventSeq < 1)
    ) {
      throw new TypeError("afterEventSeq must be a positive safe integer");
    }
    if (
      limit !== undefined &&
      (!Number.isSafeInteger(limit) || limit < 1 || limit > 100)
    ) {
      throw new TypeError("limit must be a safe integer between 1 and 100");
    }
    const raw = await this.fetch<unknown>(
      `${workEventsPath(workId)}${buildQueryString({
        after_event_seq: afterEventSeq,
        limit,
      })}`,
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const page = decodeWorkEventPageV1(raw);
    if (page.work_id !== workId) {
      throw new TypeError("Work event page belongs to a different Work");
    }
    if (page.requested_after_event_seq !== (afterEventSeq ?? null)) {
      throw new TypeError("Work event page cursor does not match the request");
    }
    if (limit !== undefined && page.events.length > limit) {
      throw new TypeError("Work event page exceeds the requested limit");
    }
    return page;
  }

  /** Read one revision-pinned, bounded slice of declared Work items and dependencies. */
  async getWorkTaskGraph(
    workId: string,
    branchId: string,
    options: {
      cursor?: WorkTaskGraphCursorV1;
      itemLimit?: number;
      dependencyLimit?: number;
      signal?: AbortSignal;
    } = {},
  ): Promise<WorkTaskGraphPageV2> {
    const { itemLimit, dependencyLimit, signal } = options;
    const cursor = options.cursor === undefined ? undefined : { ...options.cursor };
    if (
      cursor !== undefined &&
      (!Number.isSafeInteger(cursor.graph_revision) ||
        cursor.graph_revision < 1 ||
        !Number.isSafeInteger(cursor.item_offset) ||
        cursor.item_offset < 0 ||
        cursor.item_offset > 256 ||
        !Number.isSafeInteger(cursor.dependency_offset) ||
        cursor.dependency_offset < 0 ||
        cursor.dependency_offset > 1024)
    ) {
      throw new TypeError("cursor is not a bounded canonical Task Graph cursor");
    }
    if (
      itemLimit !== undefined &&
      (!Number.isSafeInteger(itemLimit) || itemLimit < 1 || itemLimit > 8)
    ) {
      throw new TypeError("itemLimit must be a safe integer between 1 and 8");
    }
    if (
      dependencyLimit !== undefined &&
      (!Number.isSafeInteger(dependencyLimit) || dependencyLimit < 1 || dependencyLimit > 128)
    ) {
      throw new TypeError(
        "dependencyLimit must be a safe integer between 1 and 128",
      );
    }
    const raw = await this.fetch<unknown>(
      `${workBranchTaskGraphPath(workId, branchId)}${buildQueryString({
        graph_revision: cursor?.graph_revision,
        item_offset: cursor?.item_offset,
        item_limit: itemLimit,
        dependency_offset: cursor?.dependency_offset,
        dependency_limit: dependencyLimit,
      })}`,
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR }, signal },
    );
    const page = decodeWorkTaskGraphPageV2(raw);
    if (page.basis.work_id !== workId || page.basis.branch_id !== branchId) {
      throw new TypeError("Task Graph page belongs to a different Work branch");
    }
    if (
      (cursor !== undefined && page.cursor.graph_revision !== cursor.graph_revision) ||
      page.cursor.item_offset !== (cursor?.item_offset ?? 0) ||
      page.cursor.dependency_offset !== (cursor?.dependency_offset ?? 0)
    ) {
      throw new TypeError("Task Graph page does not continue the requested cursor");
    }
    if (
      (itemLimit !== undefined && page.items.entries.length > itemLimit) ||
      (dependencyLimit !== undefined && page.dependencies.entries.length > dependencyLimit)
    ) {
      throw new TypeError("Task Graph page exceeds the requested limits");
    }
    return page;
  }

  /** Resolve an already-known session to the public Work branch that owns it. */
  async getWorkSessionBinding(sessionId: string): Promise<WorkSessionBindingV1> {
    const raw = await this.fetch<unknown>(workSessionBindingPath(sessionId), {
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
    });
    return decodeWorkSessionBindingV1(raw);
  }

  /** Discover a pending approval or user question for a Work branch.  This
   * is read-only and can be called by an attached observer while another
   * surface owns execution. */
  async getWorkBranchInteractions(
    workId: string,
    branchId: string,
    options: { signal?: AbortSignal } = {},
  ): Promise<WorkBranchInteractionPageV1> {
    const raw = await this.fetch<unknown>(workBranchInteractionsPath(workId, branchId), {
      cache: "no-store",
      headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR },
      signal: options.signal,
    });
    const page = decodeWorkBranchInteractionPageV1(raw);
    if (page.work_id !== workId || page.branch_id !== branchId) {
      throw new TypeError("Work interaction page belongs to a different Work branch");
    }
    return page;
  }

  /** Answer one exact Work interaction without taking branch controller
   * ownership.  The run id is mandatory so a retry cannot drift to another
   * active run after the original one resumes. */
  async respondWorkBranchInteraction(
    workId: string,
    branchId: string,
    input: WorkBranchInteractionResponseInputV1,
  ): Promise<WorkBranchInteractionReceiptV1> {
    assertWorkRequestId(input.requestId);
    assertWorkRequestId(input.runId);
    workBranchAttachmentPath(workId, branchId, input.attachmentId);
    const response = input.response.kind === "approval"
      ? {
          kind: "approval" as const,
          decision: input.response.decision,
          ...(input.response.reason === undefined ? {} : { reason: input.response.reason }),
          ...(input.response.approvalKind === undefined ? {} : { approval_kind: input.response.approvalKind }),
        }
      : {
          kind: "user_prompt" as const,
          cancelled: input.response.cancelled,
          ...(input.response.answers === undefined ? {} : { answers: input.response.answers }),
        };
    const raw = await this.post<unknown>(
      workBranchInteractionRespondPath(workId, branchId),
      {
        attachment_id: input.attachmentId,
        run_id: input.runId,
        request_id: input.requestId,
        ...response,
      },
      { headers: { [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR } },
    );
    const receipt = decodeWorkBranchInteractionReceiptV1(raw);
    if (
      receipt.work_id !== workId ||
      receipt.branch_id !== branchId ||
      receipt.run_id !== input.runId ||
      receipt.request_id !== input.requestId
    ) {
      throw new TypeError("Work interaction receipt belongs to a different request");
    }
    return receipt;
  }

  /** Continue one idle Work branch without exposing its backing session. */
  continueWorkBranch(
    workId: string,
    branchId: string,
    input: WorkTurnInput,
    callbacks: {
      onEvent: (event: WorkTurnStreamEvent) => void;
      /** Transport closure only. Check the root receipt and any observation errors. */
      onDone?: () => void;
      onStateChange?: (state: ConnectionState) => void;
      onRawLine?: (line: string) => void;
      signal?: AbortSignal;
    },
  ): SSEClient {
    assertWorkRequestId(input.requestId);
    workBranchAttachmentPath(workId, branchId, input.attachmentId);
    const messageBytes = new TextEncoder().encode(input.message).length;
    if (
      input.message.trim().length === 0 ||
      messageBytes > 256 * 1024
    ) {
      throw new TypeError(
        "message must be non-empty and at most 262144 UTF-8 bytes",
      );
    }
    const url = this.apiPath(workBranchTurnsPath(workId, branchId));
    // Admission and text progress belong to one connection. A manual
    // reconnect must still observe the same durable run.
    let runId: string | undefined;
    let decode: ReturnType<typeof createWorkTurnDecoder>;
    const generation = this.authGeneration;
    let client: SSEClient;
    client = new SSEClient({
      url,
      method: "POST",
      body: JSON.stringify({
        request_id: input.requestId,
        attachment_id: input.attachmentId,
        message: input.message,
      }),
      transport: (_url, init) => {
        if (generation !== this.authGeneration) throw new Error("Authentication changed before stream connection");
        return this.fetchResponse(workBranchTurnsPath(workId, branchId), init, { retryUnauthorized: true });
      },
      headers: this.streamHeaders({
        [ASTRA_WORK_API_MAJOR_HEADER]: ASTRA_WORK_API_MAJOR,
      }),
      onEvent: (event) => {
        let decoded: WorkTurnStreamEvent | undefined;
        try {
          decoded = decode(event);
        } catch {
          client.close();
          callbacks.onEvent({
            type: "error",
            code: "WORK_PROTOCOL_ERROR",
            message: "Work stream protocol validation failed",
            retryable: false,
          });
          return;
        }
        if (!decoded) return;
        if (isWorkTurnEventType(decoded, "work_turn_started")) runId = decoded.run_id;
        callbacks.onEvent(decoded);
      },
      onDone: callbacks.onDone,
      onStateChange: state => {
        if (state === "connecting") decode = createWorkTurnDecoder({ workId, branchId, runId });
        callbacks.onStateChange?.(state);
      },
      onRawLine: callbacks.onRawLine,
      decodeHttpError: async (response) => {
        const error = decodeAstraError(response, await response.text());
        return {
          type: "error",
          ...(error.code ? { code: error.code, error_code: error.code } : {}),
          message: error.detail,
          ...(error.retryable !== undefined
            ? { retryable: error.retryable }
            : {}),
          http_status: response.status,
          ...(error.requestId ? { request_id: error.requestId } : {}),
          ...(error.category ? { category: error.category } : {}),
          ...(error.actionHints ? { action_hints: error.actionHints } : {}),
        };
      },
      maxRetries: 0,
      requireTerminalEvent: true,
      heartbeatTimeoutMs: ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS,
      signal: callbacks.signal,
    });
    client.connect().catch(() => {});
    return client;
  }

  // ─── Sessions ──────────────────────────────────────────────────────

  async createSession(body?: {
    agentId?: string;
    title?: string;
    metadata?: Record<string, unknown>;
  }): Promise<SessionInfo> {
    const wire: Record<string, unknown> = {};
    if (body?.agentId) wire.agent_id = body.agentId;
    if (body?.title) wire.title = body.title;
    if (body?.metadata) wire.metadata = body.metadata;
    const raw = await this.post<SessionWire>(PATH_SESSIONS, wire);
    return normalizeSession(raw);
  }

  /** Raw runtime session creation for clients that need metadata/status fields. */
  async createRuntimeSession(
    body: RuntimeSessionCreateBody = {},
  ): Promise<RuntimeSessionResponse> {
    return this.post<RuntimeSessionResponse>(PATH_SESSIONS, body);
  }

  async getSession(sessionId: string): Promise<SessionInfo> {
    const raw = await this.fetch<SessionWire>(sessionPath(sessionId));
    return normalizeSession(raw);
  }

  /** Raw runtime session read for clients that need metadata/status fields. */
  async getRuntimeSession(sessionId: string): Promise<RuntimeSessionResponse> {
    return this.fetch<RuntimeSessionResponse>(sessionPath(sessionId));
  }

  async listSessions(): Promise<SessionInfo[]> {
    const sessions: SessionInfo[] = [];
    const seen = new Set<string>();
    let cursor: RuntimeSessionListCursor | undefined;
    for (;;) {
      const page = await this.listRuntimeSessions({ cursor });
      for (const session of page.sessions) sessions.push(normalizeSession(session));
      const next = page.next_cursor;
      if (next == null) return sessions;

      // The cursor preserves microseconds that session.updated_at omits.
      if (
        page.sessions.length === 0 ||
        typeof next.updated_at !== "string" || !next.updated_at.trim() ||
        typeof next.session_id !== "string" || !next.session_id.trim()
      ) {
        throw new Error("Invalid session list cursor");
      }
      const key = JSON.stringify([next.updated_at, next.session_id]);
      if (seen.has(key)) throw new Error("Repeated session list cursor");
      seen.add(key);
      cursor = next;
    }
  }

  /** Raw runtime session list for clients that need pagination and metadata. */
  async listRuntimeSessions(
    params: RuntimeSessionListParams = {},
    init: Pick<RequestInit, "signal"> = {},
  ): Promise<RuntimeSessionListResponse> {
    const q = buildQueryString({
      limit: params.limit,
      session_status: params.sessionStatus,
      exclude_session_status: params.excludeSessionStatus,
      source: params.source,
      web_chat_id: params.webChatId,
      ...(params.cursor
        ? {
            after_updated_at: params.cursor.updated_at,
            after_session_id: params.cursor.session_id,
          }
        : {}),
    });
    return this.fetch<RuntimeSessionListResponse>(`${PATH_SESSIONS}${q}`, init);
  }

  async deleteSession(sessionId: string): Promise<void> {
    await this.fetch(sessionPath(sessionId), { method: "DELETE" });
  }

  /** Session audit summary (`GET /sessions/{id}/audit/summary`). */
  async getSessionAudit(sessionId: string): Promise<SessionAuditSummary> {
    return this.fetch<SessionAuditSummary>(sessionAuditSummaryPath(sessionId));
  }

  /** `PUT /sessions/{id}` — update title, metadata, and/or status. */
  async updateSession(
    sessionId: string,
    body: SessionUpdateBody,
  ): Promise<SessionInfo> {
    const wire: Record<string, unknown> = {};
    if (body.title !== undefined) wire.title = body.title;
    if (body.metadata !== undefined) wire.metadata = body.metadata;
    if (body.metadataPatch !== undefined) wire.metadata_patch = body.metadataPatch;
    if (body.status !== undefined) wire.status = body.status;
    const raw = await this.put<SessionWire>(sessionPath(sessionId), wire);
    return normalizeSession(raw);
  }

  /** Raw runtime session update for clients that need metadata/status fields. */
  async updateRuntimeSession(
    sessionId: string,
    body: RuntimeSessionUpdateBody,
    init: Pick<RequestInit, "signal"> = {},
  ): Promise<RuntimeSessionResponse> {
    return this.put<RuntimeSessionResponse>(sessionPath(sessionId), body, init);
  }

  /** Current root and bounded conversation facts from one database snapshot. */
  async getSessionConversation(sessionId: string, limit = 200,
    continuation?: { runId: string; preserveTerminal: boolean },
    init: Pick<RequestInit, "signal"> = {},
  ): Promise<RuntimeConversationResponse> {
    return this.fetch<RuntimeConversationResponse>(
      `${sessionTranscriptPath(sessionId)}${buildQueryString({ scope: "conversation", limit,
        ...(continuation ? { reuse_run_id: continuation.runId, reuse_terminal: String(continuation.preserveTerminal) } : {}) })}`,
      init,
    );
  }

  async getSessionTranscript(
    sessionId: string,
    params: RuntimeTranscriptParams = {},
    init: Pick<RequestInit, "signal"> = {},
  ): Promise<RuntimeTranscriptResponse> {
    const q = buildQueryString({
      ...(params.before_seq !== undefined
        ? { before_seq: params.before_seq }
        : {}),
      ...(params.limit !== undefined ? { limit: params.limit } : {}),
    });
    return this.fetch<RuntimeTranscriptResponse>(
      `${sessionTranscriptPath(sessionId)}${q}`,
      init,
    );
  }

  async listSessionArtifacts(
    sessionId: string,
    params: RuntimeArtifactListParams = {},
    init: Pick<RequestInit, "signal"> = {},
  ): Promise<RuntimeArtifactListResponse> {
    const q = buildQueryString({
      limit: params.limit,
      artifact_kind: params.artifact_kind,
      offset: params.offset,
      after_created_at: params.cursor?.created_at,
      after_artifact_id: params.cursor?.artifact_id,
    });
    return this.fetch<RuntimeArtifactListResponse>(
      `${sessionArtifactsPath(sessionId)}${q}`,
      init,
    );
  }

  /** `POST /sessions/{id}/close` */
  async closeSession(sessionId: string): Promise<SessionInfo> {
    const raw = await this.post<SessionWire>(sessionClosePath(sessionId), {});
    return normalizeSession(raw);
  }

  /** `POST /sessions/{id}/resume` */
  async resumeSession(sessionId: string): Promise<RuntimeSessionResumeResponse> {
    return this.post<RuntimeSessionResumeResponse>(sessionResumePath(sessionId), {});
  }

  /** `POST /sessions/{id}/cancel`. Pending cancellation returns executionSettled=false. */
  async cancelSession(sessionId: string): Promise<SessionCancellationResult> {
    const raw = await this.post<RuntimeSessionCancellationResponse>(
      sessionCancelPath(sessionId),
      {},
    );
    if (
      raw.session_id !== sessionId ||
      typeof raw.execution_settled !== "boolean" ||
      (raw.execution_blocker != null && typeof raw.execution_blocker !== "string") ||
      raw.status !== (raw.execution_settled ? "cancelled" : "cancellation_requested") ||
      !Array.isArray(raw.runs) ||
      raw.runs.some((run) =>
        run === null || typeof run !== "object" ||
        typeof run.run_id !== "string" || run.run_id.trim().length === 0 ||
        typeof run.status !== "string" || run.status.trim().length === 0 ||
        typeof run.execution_settled !== "boolean" ||
        (raw.execution_settled && !run.execution_settled)
      )
    ) {
      throw new Error(
        "Astra returned an invalid session cancellation response; execution settlement is unconfirmed.",
      );
    }
    return {
      ...normalizeSession(raw),
      executionSettled: raw.execution_settled,
      executionBlocker: raw.execution_blocker,
      runs: raw.runs.map((run) => ({
        runId: run.run_id,
        status: run.status,
        executionSettled: run.execution_settled,
      })),
    };
  }

  /** `GET /sessions/{id}/activity` */
  async getSessionActivity(
    sessionId: string,
    opts?: { limit?: number; cursor?: SessionActivityCursor },
  ): Promise<SessionActivityResponse> {
    const q = buildQueryString({
      ...(opts?.limit !== undefined ? { limit: opts.limit } : {}),
      ...(opts?.cursor
        ? {
            after_created_at: opts.cursor.created_at,
            after_log_id: opts.cursor.log_id,
          }
        : {}),
    });
    return this.fetch<SessionActivityResponse>(
      `${sessionActivityPath(sessionId)}${q}`,
    );
  }

  /** `GET /chat/session/{id}/reflect` */
  async getSessionReflect(
    sessionId: string,
    params?: ReflectQueryParams,
  ): Promise<ReflectReport> {
    const q = buildQueryString({
      ...(params?.focus !== undefined ? { focus: params.focus } : {}),
      ...(params?.last_n !== undefined ? { last_n: params.last_n } : {}),
      ...(params?.question !== undefined ? { question: params.question } : {}),
    });
    const raw = await this.fetch<unknown>(
      `${chatSessionReflectPath(sessionId)}${q}`,
    );
    return normalizeReflectReport(raw, {
      sessionId,
      focus: params?.focus ?? "auto",
    });
  }

  /** `GET /chat/session/{id}/decision-trace` (server uses focus `tool_surface`). */
  async getSessionDecisionTrace(
    sessionId: string,
    params?: ReflectQueryParams,
  ): Promise<ReflectReport> {
    const q = buildQueryString({
      ...(params?.focus !== undefined ? { focus: params.focus } : {}),
      ...(params?.last_n !== undefined ? { last_n: params.last_n } : {}),
      ...(params?.question !== undefined ? { question: params.question } : {}),
    });
    const raw = await this.fetch<unknown>(
      `${chatSessionDecisionTracePath(sessionId)}${q}`,
    );
    return normalizeReflectReport(raw, {
      sessionId,
      focus: params?.focus ?? "tool_surface",
    });
  }

  /** `GET /events/session/{session_id}` */
  async getSessionEvents(
    sessionId: string,
    opts?: { limit?: number; cursor?: EventListCursor },
  ): Promise<EventListResponse> {
    const q = buildQueryString({
      ...(opts?.limit !== undefined ? { limit: opts.limit } : {}),
      ...(opts?.cursor
        ? {
            after_created_at: opts.cursor.created_at,
            after_event_id: opts.cursor.event_id,
          }
        : {}),
    });
    const raw = await this.fetch<EventListResponse>(
      `${eventsSessionPath(sessionId)}${q}`,
    );
    return normalizeEventList(raw);
  }

  /** `GET /events` — cross-session filter. */
  async listEvents(filters?: EventListFilters): Promise<EventListResponse> {
    const q = buildQueryString({
      ...(filters?.sessionId ? { session_id: filters.sessionId } : {}),
      ...(filters?.eventType ? { event_type: filters.eventType } : {}),
      ...(filters?.agentId ? { agent_id: filters.agentId } : {}),
      ...(filters?.causalChainId
        ? { causal_chain_id: filters.causalChainId }
        : {}),
      ...(filters?.limit !== undefined ? { limit: filters.limit } : {}),
      ...(filters?.cursor
        ? {
            after_created_at: filters.cursor.created_at,
            after_event_id: filters.cursor.event_id,
          }
        : {}),
    });
    const raw = await this.fetch<EventListResponse>(`${PATH_EVENTS}${q}`);
    return normalizeEventList(raw);
  }

  /** `GET /events/causal-chain/{id}` */
  async getCausalChain(causalChainId: string): Promise<EventResponse[]> {
    const raw = await this.fetch<EventResponse[]>(
      eventsCausalChainPath(causalChainId),
    );
    return raw.map((ev) => ({
      ...ev,
      metadata:
        ev.metadata &&
        typeof ev.metadata === "object" &&
        !Array.isArray(ev.metadata)
          ? (ev.metadata as Record<string, unknown>)
          : {},
    }));
  }

  /** `GET /edges/status` — connected edge executors for the current user. */
  async getEdgesStatus(): Promise<EdgeStatusResponse> {
    return this.fetch<EdgeStatusResponse>(PATH_EDGES_STATUS);
  }

  // ─── Runs ──────────────────────────────────────────────────────────

  /** Non-streaming chat turn — `POST /chat`. */
  async createRun(
    request: ChatRequest,
    init?: RequestInit,
  ): Promise<RunStatus> {
    const raw = await this.post<ChatResponseWire>(
      PATH_CHAT,
      chatRequestToWire(request),
      init,
    );
    return {
      runId: raw.run_id,
      sessionId: raw.session_id,
      parentRunId: null,
      rootRunId: raw.run_id,
      depth: 0,
      status: raw.status,
      eventsCount: 0,
    };
  }

  async getRunStatus(runId: string, signal?: AbortSignal): Promise<RunStatus> {
    const raw = await this.fetch<RunStatusWire>(chatRunPath(runId), { signal });
    return normalizeRunStatus(raw);
  }

  /** null means the command was acknowledged but its receipt was invalid/unconfirmed. */
  async cancelRun(runId: string): Promise<RunCancellationResult | null> {
    const response = await this.request(chatRunPath(runId), { method: "DELETE" });
    let raw: Record<string, unknown>;
    try { raw = JSON.parse(await response.text()); } catch { return null; }
    if (!raw || raw.run_id !== runId || typeof raw.status !== "string" || !raw.status.trim() ||
      typeof raw.execution_settled !== "boolean" ||
      raw.context_not_saved !== undefined && typeof raw.context_not_saved !== "boolean") return null;
    return { runId, status: raw.status, executionSettled: raw.execution_settled,
      ...(raw.execution_settled && typeof raw.context_not_saved === "boolean"
        ? { contextNotSaved: raw.context_not_saved } : {}) };
  }

  async pauseRun(runId: string): Promise<void> {
    await this.post(chatRunPausePath(runId));
  }

  async submitRunInput(
    runId: string,
    body: RunInputRequestBody,
  ): Promise<RunInputResponse> {
    const raw = await this.post<RunInputResponseWire>(
      chatRunUserIntentsPath(runId),
      {
        intent_id: body.idempotencyKey,
        delivery: "guide_current_run",
        input: body.input,
      },
    );
    return normalizeRunInputResponse(raw);
  }

  async resumeRun(runId: string): Promise<{ status: string; artifact_publication?: import("./types").ArtifactPublicationV1 }> {
    return this.post(chatRunResumePath(runId));
  }

  /**
   * Fetch the durable replay from the inclusive `startIndex`.
   * Use `follow` to wait for live observation to finish.
   */
  async getRunEvents(
    runId: string,
    startIndex = 0,
    { follow = false, signal }: { follow?: boolean; signal?: AbortSignal } = {},
  ): Promise<StreamEvent[]> {
    return (await this.getRunEventReplay(runId, startIndex, { mode: follow ? "follow" : "replay", signal })).events;
  }

  /** Read a replay and the next durable index confirmed by its completion frame. */
  async getRunEventReplay(
    runId: string,
    startIndex: number,
    { mode = "replay", signal }:
      { mode?: "replay" | "follow" | "reconcile-pause"; signal?: AbortSignal } = {},
  ) {
    const query = new URLSearchParams({
      last_index: String(startIndex),
      replay_only: String(mode === "replay"),
    });
    if (mode === "reconcile-pause") query.set("reconcile_pause", "true");
    const path = `${chatRunStreamPath(runId)}?${query}`;
    const idle = new AbortController();
    const replaySignal = signal ? AbortSignal.any([signal, idle.signal]) : idle.signal;
    const timer = startSseIdleTimeout(60_000,
      () => idle.abort(new Error("Run replay made no progress for 60 seconds")));
    try {
      const response = await this.request(path, {
        headers: { Accept: "text/event-stream" },
        signal: replaySignal,
      }, { stream: true });
      if (!response.body) throw new Error("SSE response has no body");
      return await readSseReplay(response.body, timer.progress, replaySignal);
    } finally {
      timer.dispose();
    }
  }

  /**
   * Fetch the bounded canonical snapshot for a run without attaching to its
   * live SSE stream.
   */
  async getRunProjection(
    runId: string,
    opts?: { recentLimit?: number },
  ): Promise<RunProjectionResponse> {
    const q = buildQueryString({
      ...(opts?.recentLimit !== undefined
        ? { recent_limit: opts.recentLimit }
        : {}),
    });
    return this.fetch<RunProjectionResponse>(
      `${chatRunProjectionPath(runId)}${q}`,
    );
  }



  /** `GET /runs` — list durable runs for the current user. */
  async listRuns(opts: RunListParams = {}): Promise<RunListResponse> {
    const q = buildQueryString({
      ...(opts?.limit !== undefined ? { limit: opts.limit } : {}),
      ...(opts.cursor
        ? {
            after_updated_at: opts.cursor.updatedAt,
            after_run_id: opts.cursor.runId,
          }
        : {}),
    });
    const raw = await this.fetch<RunListWire>(`${PATH_RUNS}${q}`);
    return normalizeRunList(raw);
  }

  /** `POST /chat/runs/{run_id}/delegate` — multi-agent coordination. */
  async delegateRun(
    runId: string,
    body: DelegationRequestBody,
  ): Promise<DelegationResponse> {
    return this.post<DelegationResponse>(chatRunDelegatePath(runId), body);
  }

  /** `GET /chat/runs/{run_id}/delegations` — sub-run ids for this parent run. */
  async listDelegations(runId: string): Promise<DelegationListResponse> {
    return this.fetch<DelegationListResponse>(chatRunDelegationsPath(runId));
  }

  /** `POST /chat/runs/{run_id}/delegations/pause` */
  async pauseDelegations(runId: string): Promise<DelegationMutationResponse> {
    return this.post<DelegationMutationResponse>(
      chatRunDelegationsPausePath(runId),
    );
  }

  /** `POST /chat/runs/{run_id}/delegations/resume` */
  async resumeDelegations(runId: string): Promise<DelegationMutationResponse> {
    return this.post<DelegationMutationResponse>(
      chatRunDelegationsResumePath(runId),
    );
  }

  // ─── Memory ─────────────────────────────────────────────────────────

  async memoryStore(entry: MemoryEntry): Promise<{ id: string }> {
    const response = await this.request(PATH_MEMORY_STORE, {
      method: "POST",
      body: JSON.stringify(entry),
    });
    let id: string | undefined;
    if (response.status === 200 || response.status === 201) {
      id = completedMemoryId(await response.json().catch(() => null));
    } else {
      // A 202 cannot confirm persistence, even if the body supplies an ID.
      void response.body?.cancel().catch(() => undefined);
    }
    if (!id) {
      throw new AstraApiError(
        response.status,
        "Memory store completion is unconfirmed. Check the write before retrying.",
        PATH_MEMORY_STORE,
        "memory_store_unconfirmed",
        undefined,
        false,
      );
    }
    return { id };
  }

  async memorySearch(query: string, topK = 10): Promise<MemorySearchResult[]> {
    const raw = await this.post<unknown>(PATH_MEMORY_SEARCH, {
      query,
      top_k: topK,
    });
    return normalizeMemorySearchResults(raw);
  }

  async memoryRetrieve(query: string, topK = 5): Promise<MemorySearchResult[]> {
    const raw = await this.post<unknown>(PATH_MEMORY_RETRIEVE, {
      query,
      top_k: topK,
    });
    return normalizeMemorySearchResults(raw);
  }

  async memoryPurge(topic: string): Promise<void> {
    await this.post(PATH_MEMORY_PURGE, { topic });
  }

  // ─── Models ─────────────────────────────────────────────────────────

  async listModels(): Promise<RuntimeModelListItem[]> {
    const items: RuntimeModelListItem[] = [];
    let cursor: RuntimeModelCatalogCursor | null = null;
    let total: number | null = null;
    let revision: string | null = null;
    const seenCursors = new Set<string>();
    do {
      if (cursor) {
        const key = modelCatalogCursorKey(cursor);
        if (seenCursors.has(key)) {
          throw new Error("Model catalog cycled its continuation cursor");
        }
        seenCursors.add(key);
      }
      const query = new URLSearchParams({ limit: "200" });
      if (cursor) {
        query.set("after_provider", cursor.provider);
        query.set("after_name", cursor.model_name);
        query.set("after_offering_id", cursor.model_id);
      }
      const page = await this.fetch<RuntimeModelListPageResponse>(
        `${PATH_MODELS}?${query.toString()}`,
        { headers: { [ASTRA_MODEL_CATALOG_VERSION_HEADER]: ASTRA_MODEL_CATALOG_VERSION } },
      );
      if (page.limit <= 0 || page.limit > 200) {
        throw new Error("Invalid model catalog page limit");
      }
      if (total !== null && total !== page.total) {
        throw new Error("Model catalog total changed during pagination");
      }
      if (revision !== null && revision !== page.catalog_revision) {
        throw new Error("Model catalog revision changed during pagination");
      }
      total ??= page.total;
      revision ??= page.catalog_revision;
      items.push(...page.items);
      const next = page.next_cursor === null ? null : decodeModelCatalogCursor(page.next_cursor);
      if (next && page.items.length === 0) {
        throw new Error("Model catalog returned a cursor without items");
      }
      if (next && cursor && modelCatalogCursorKey(next) === modelCatalogCursorKey(cursor)) {
        throw new Error("Model catalog repeated its continuation cursor");
      }
      cursor = next;
    } while (cursor);
    if (total !== null && items.length !== total) {
      throw new Error(
        `Model catalog returned ${items.length} items but advertised ${total}`,
      );
    }
    return items;
  }

  async getModelAccess(): Promise<RuntimeModelAccessProjection> {
    let cursor: RuntimeModelCatalogCursor | null = null;
    let result: RuntimeModelAccessProjection | null = null;
    const seenCursors = new Set<string>();
    do {
      if (cursor) {
        const key = modelCatalogCursorKey(cursor);
        if (seenCursors.has(key)) {
          throw new Error("Model Access cycled its continuation cursor");
        }
        seenCursors.add(key);
      }
      const query = new URLSearchParams({ limit: "200" });
      if (cursor) {
        query.set("after_provider", cursor.provider);
        query.set("after_name", cursor.model_name);
        query.set("after_offering_id", cursor.model_id);
      }
      const page = await this.fetch<RuntimeModelAccessProjection>(
        `${PATH_MODEL_ACCESS}?${query.toString()}`,
        { headers: { [ASTRA_MODEL_CATALOG_VERSION_HEADER]: ASTRA_MODEL_CATALOG_VERSION } },
      );
      if (page.limit <= 0 || page.limit > 200) {
        throw new Error("Invalid Model Access page limit");
      }
      if (result && result.catalog_revision !== page.catalog_revision) {
        throw new Error(
          "Model Access catalog revision changed during pagination",
        );
      }
      if (result && result.total !== page.total) {
        throw new Error("Model Access total changed during pagination");
      }
      if (!result) {
        result = page;
      } else {
        if (
          JSON.stringify(result.accesses) !== JSON.stringify(page.accesses)
        ) {
          throw new Error(
            "Model Access declarations changed during pagination",
          );
        }
        result.offerings.push(...page.offerings);
        result.next_cursor = page.next_cursor;
      }
      const next = page.next_cursor === null ? null : decodeModelCatalogCursor(page.next_cursor);
      if (next && page.offerings.length === 0) {
        throw new Error("Model Access returned a cursor without offerings");
      }
      if (next && cursor && modelCatalogCursorKey(next) === modelCatalogCursorKey(cursor)) {
        throw new Error("Model Access repeated its continuation cursor");
      }
      cursor = next;
    } while (cursor);
    if (!result) {
      throw new Error("Model Access returned no page");
    }
    if (result.offerings.length !== result.total) {
      throw new Error(
        `Model Access returned ${result.offerings.length} offerings but advertised ${result.total}`,
      );
    }
    for (const access of result.accesses) {
      const count = result.offerings.filter(
        (offering) => offering.access_id === access.id,
      ).length;
      if (count !== access.available_model_count) {
        throw new Error(
          `Model Access count for ${access.id} advertised ${access.available_model_count} but drained ${count}`,
        );
      }
    }
    result.next_cursor = null;
    return result;
  }

  // ─── Agent Binding Registry ───────────────────────────────────────

  async createAgentBinding(
    body: AgentBindingCreateRequest,
  ): Promise<AgentBindingCreateResponse> {
    return this.post<AgentBindingCreateResponse>(PATH_AGENT_BINDINGS, body);
  }

  async getAgentBinding(agentBindingId: string): Promise<AgentBindingRecord> {
    return this.fetch<AgentBindingRecord>(agentBindingPath(agentBindingId));
  }

  async disableAgentBinding(
    agentBindingId: string,
  ): Promise<AgentBindingRecord> {
    return this.post<AgentBindingRecord>(
      agentBindingDisablePath(agentBindingId),
      {},
    );
  }

  // ─── Skills ─────────────────────────────────────────────────────────

  /** Raw runtime skill catalog list for clients that need pagination/source/category metadata. */
  async listRuntimeSkills(
    params: RuntimeSkillListParams = {},
  ): Promise<RuntimeSkillListResponse> {
    const q = buildQueryString({
      ...(params.limit !== undefined ? { limit: params.limit } : {}),
      ...(params.cursor
        ? {
            after_skill_name: params.cursor.skill_name,
            after_version: params.cursor.version,
            after_skill_id: params.cursor.skill_id,
          }
        : {}),
    });
    return this.fetch<RuntimeSkillListResponse>(`${PATH_SKILLS}${q}`);
  }

  async listSkills(): Promise<SkillInfo[]> {
    let page = await this.listRuntimeSkills();
    const skills = [...(page.skills ?? [])];
    const seenCursors = new Set<string>();
    while (page.next_cursor != null) {
      const cursor: unknown = page.next_cursor;
      if (!page.skills?.length) {
        throw new Error("Skill catalog returned a cursor without skills");
      }
      if (!cursor || typeof cursor !== "object" || Array.isArray(cursor)) {
        throw new Error("Invalid skill catalog cursor");
      }
      const { skill_name, version, skill_id } = cursor as Record<string, unknown>;
      if (
        typeof skill_name !== "string" || !trimServerWhitespace(skill_name) ||
        typeof version !== "string" || !trimServerWhitespace(version) ||
        typeof skill_id !== "string" || !trimServerWhitespace(skill_id)
      ) {
        throw new Error("Invalid skill catalog cursor");
      }
      // The server trims these three fields before applying the seek cursor.
      const key = JSON.stringify([
        trimServerWhitespace(skill_name),
        trimServerWhitespace(version),
        trimServerWhitespace(skill_id),
      ]);
      if (seenCursors.has(key)) {
        throw new Error("Skill catalog cycled its continuation cursor");
      }
      seenCursors.add(key);
      page = await this.listRuntimeSkills({ cursor: { skill_name, version, skill_id } });
      skills.push(...(page.skills ?? []));
    }
    return skills
      .map((s) => ({
        id: s.skill_id ?? s.skill_name ?? "",
        name: s.skill_name ?? s.skill_id ?? "",
        description: s.description ?? "",
        status: s.status ?? s.version ?? "",
      }))
      .filter((s) => s.name.length > 0);
  }

  /** `POST /skills` — register a skill draft (returns `SkillRecord`, HTTP 201). */
  async registerSkill(body: RegisterSkillBody): Promise<SkillRecord> {
    return this.post<SkillRecord>(PATH_SKILLS, body);
  }

  /** `POST /skills/publish` — publish a skill version (HTTP 201, JSON payload varies). */
  async publishSkill(body: PublishSkillBody): Promise<unknown> {
    return this.post(PATH_SKILLS_PUBLISH, body);
  }

  /** `GET /skills/{skill_id}` — optional `version` query. */
  async getSkill(
    skillId: string,
    opts?: { version?: string },
  ): Promise<SkillRecord> {
    const q = buildQueryString(
      opts?.version !== undefined ? { version: opts.version } : {},
    );
    return this.fetch<SkillRecord>(`${skillPath(skillId)}${q}`);
  }

  /** `POST /skills/{skill_name}/unpublish` */
  async unpublishSkill(skillName: string): Promise<unknown> {
    return this.post(skillUnpublishPath(skillName), {});
  }

  // ─── Streaming ─────────────────────────────────────────────────────

  /**
   * Stream a chat message via `POST /chat/stream` (JSON body, SSE response).
   *
   * Returns an SSEClient that can be closed to abort the stream.
   */
  streamChat(
    request: ChatRequest,
    callbacks: {
      onEvent: (event: StreamEvent) => void;
      onStateChange?: (state: ConnectionState) => void;
      onRawLine?: (line: string) => void;
      signal?: AbortSignal;
    },
  ): SSEClient {
    const url = this.apiPath(PATH_CHAT_STREAM);
    const generation = this.authGeneration;
    const client = new SSEClient({
      url,
      method: "POST",
      body: JSON.stringify(chatRequestToWire(request)),
      transport: (_url, init) => {
        if (generation !== this.authGeneration) throw new Error("Authentication changed before stream connection");
        return this.fetchResponse(PATH_CHAT_STREAM, init, { retryUnauthorized: true });
      },
      headers: this.streamHeaders(),
      onEvent: callbacks.onEvent,
      onStateChange: callbacks.onStateChange,
      onRawLine: callbacks.onRawLine,
      maxRetries: 0,
      heartbeatTimeoutMs: ASTRA_RUN_STREAM_IDLE_TIMEOUT_MS,
      requireTerminalEvent: true,
      signal: callbacks.signal,
    });

    client.connect().catch(() => {});
    return client;
  }

  // ─── §5.5 Edge callbacks ───────────────────────────────────────────

  async postToolResult(
    body: ToolResultRequestBody,
    options?: { edgeExecutorId?: string },
  ): Promise<unknown> {
    const headers: Record<string, string> = {};
    if (options?.edgeExecutorId) {
      headers[ASTRA_EDGE_ID_HEADER] = options.edgeExecutorId;
    }
    return this.fetch(PATH_TOOLS_RESULT, {
      method: "POST",
      body: JSON.stringify(body),
      headers,
    });
  }

  async postApprovalRespond(
    body: ApprovalRespondRequestBody,
  ): Promise<unknown> {
    return this.post(PATH_APPROVAL_RESPOND, body);
  }

  async registerEdge(
    body: EdgeRegisterRequestBody,
    options?: { edgeTransportId?: string },
  ): Promise<unknown> {
    const headers: Record<string, string> = {};
    if (options?.edgeTransportId) {
      headers[ASTRA_EDGE_ID_HEADER] = options.edgeTransportId;
    }
    return this.fetch(PATH_AGENTS_EDGE, {
      method: "POST",
      body: JSON.stringify(body),
      headers,
    });
  }

  async postEdgeHeartbeat(
    body: EdgeHeartbeatRequestBody,
    options?: { edgeTransportId?: string },
  ): Promise<unknown> {
    const headers: Record<string, string> = {};
    if (options?.edgeTransportId) {
      headers[ASTRA_EDGE_ID_HEADER] = options.edgeTransportId;
    }
    return this.fetch(PATH_AGENTS_EDGE_HEARTBEAT, {
      method: "POST",
      body: JSON.stringify(body),
      headers,
    });
  }
}

// ─── Errors ────────────────────────────────────────────────────────

export class AstraApiError extends Error {
  constructor(
    public readonly status: number,
    public readonly body: string,
    public readonly path: string,
    public readonly code?: string,
    public readonly category?: string,
    public readonly retryable?: boolean,
    public readonly actionHints?: string[],
    public readonly requestId?: string,
  ) {
    super(`Astra API error ${status} on ${path}: ${body.slice(0, 200)}`);
    this.name = "AstraApiError";
  }
}
