use astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity;
use astra_turn_core::tool_health_persistence::ToolHealthEntry;
use astra_turn_core::turn_event_sink::IncrementalTurnState;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

use crate::{ExplainMode, cli::permission_manager::PermissionManager};

/// Default session turn for newly constructed [`ChatTurnParams`].
/// The CLI uses a 1-based turn index so journal entries and rollback
/// scopes are clearly scoped to the user-visible turn.
pub(crate) const DEFAULT_TURN_INDEX: u32 = 1;

/// Monotonic source for the request-local execution-time budget sent to the
/// Server. The source retains the original process deadline; callers must not
/// rebuild it from a previously published `remaining_seconds` snapshot because
/// retries and later model rounds would then be able to extend the budget.
#[derive(Clone, Debug)]
pub(crate) struct ExecutionTimeBudgetClock {
    terminal_deadline: tokio::time::Instant,
    terminal_reserve: Duration,
    request_safety_margin: Duration,
    last_published_seconds: Arc<AtomicU64>,
}

impl ExecutionTimeBudgetClock {
    pub(crate) fn new(
        terminal_deadline: tokio::time::Instant,
        terminal_reserve: Duration,
        request_safety_margin: Duration,
    ) -> Self {
        Self {
            terminal_deadline,
            terminal_reserve,
            request_safety_margin,
            last_published_seconds: Arc::new(AtomicU64::new(u64::MAX)),
        }
    }

    /// Snapshot the execution slice still available at this request boundary.
    /// Flooring to whole seconds is deliberate: the wire value is an upper
    /// bound for new work, so a partial second must not be rounded up.
    pub(crate) fn remaining(&self) -> astra_services::runs::ExecutionTimeBudget {
        self.remaining_at(tokio::time::Instant::now())
    }

    /// Last instant at which a new Server admission may begin. Retries must
    /// not keep the user waiting through the final-answer reserve.
    pub(crate) fn admission_deadline(&self) -> tokio::time::Instant {
        self.terminal_deadline
            .checked_sub(
                self.terminal_reserve
                    .saturating_add(self.request_safety_margin)
                    .saturating_add(Duration::from_secs(1)),
            )
            .unwrap_or_else(tokio::time::Instant::now)
    }

    fn remaining_at(&self, now: tokio::time::Instant) -> astra_services::runs::ExecutionTimeBudget {
        let available = self
            .terminal_deadline
            .saturating_duration_since(now)
            .saturating_sub(self.terminal_reserve)
            .saturating_sub(self.request_safety_margin)
            .as_secs();
        let previous = self
            .last_published_seconds
            .fetch_min(available, Ordering::AcqRel);
        astra_services::runs::ExecutionTimeBudget {
            remaining_seconds: available.min(previous),
        }
    }
}

/// Atomic counter pair published by streaming tools (currently
/// bash) while they run. Consumers read `lines` / `bytes` on a
/// polling cadence (~200ms) and emit [`StreamEvent::ToolOutput`]
/// ticks so the TUI can render a real "N lines · K KB" status on
/// long-running tool cells. Non-streaming tools leave the sink
/// unset and the TUI falls back to an indeterminate animation.
#[derive(Debug, Default)]
pub struct ToolProgressSink {
    pub lines: AtomicU64,
    pub bytes: AtomicU64,
}

impl ToolProgressSink {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a chunk observed on the tool's stdout/stderr. We
    /// count both '\n' newlines (coarse but cheap — partial lines
    /// that never terminate won't show up until a newline arrives,
    /// which matches how shells usually flush).
    pub fn record_chunk(&self, chunk: &[u8]) {
        let newlines = chunk.iter().filter(|b| **b == b'\n').count() as u64;
        if newlines > 0 {
            self.lines.fetch_add(newlines, Ordering::Relaxed);
        }
        self.bytes.fetch_add(chunk.len() as u64, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.lines.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
        )
    }
}

// ─── Stream Event (fine-grained observer channel) ────────────────────────────

/// Fine-grained events emitted during an LLM turn for external observers
/// (e.g., plan executor forwarding to the REPL).
///
/// These are distinct from `PlanUpdate` — they represent raw SSE-level activity
/// without plan-specific context (subtask IDs, etc.).
#[derive(Debug, Clone)]
pub enum StreamEvent {
    /// An action-aware Server confirmed that the POST admitted this action.
    ChatActionAdmitted,
    /// The server assigned the canonical session identity for this execution.
    ///
    /// This is emitted only from an accepted SSE session binding. Consumers
    /// must never synthesize a session id before this fact arrives.
    SessionBound(String),
    /// The server assigned the durable run that owns the current continuation
    /// loop. Active-run guidance must target this identity, never the CLI's
    /// local orchestration id.
    RunBound(String),
    RunModelOutcome {
        run_id: String,
        session_id: String,
        outcome: astra_turn_types::RunModelOutcome,
    },
    /// Catalog-backed raw window and the exact usable input ceiling after
    /// deterministic output/summary/protocol reserves.
    ContextWindowPolicy {
        raw_window_tokens: u64,
        usable_input_tokens: u64,
    },
    /// Context occupancy for one request. CLI admission estimates exclude
    /// the system prompt until the runtime reports it. Server estimates
    /// already include all assembled input.
    ContextWindowEstimated(astra_turn_types::ContextWindowUsage),
    /// Exact system-prompt token count reported by the runtime's context
    /// assembler. Consumers add it only to a CLI admission estimate.
    ContextSystemPromptTokens(u32),
    /// Provider-confirmed input occupancy for the just-completed request.
    /// The number includes the canonical fresh/cache-read/cache-write input
    /// buckets exactly once.
    ContextWindowMeasured(Option<u64>),
    /// Provider-normalized lanes for the same physical request as
    /// `ContextWindowMeasured`.
    RequestTokenUsage(Option<astra_turn_types::RequestTokenUsage>),
    RecoveredRequestContext {
        window: Option<astra_turn_types::ContextWindowUsage>,
        usage: Option<astra_turn_types::RequestTokenUsage>,
    },
    /// Canonical, bounded runtime observation produced after one provider
    /// round. Consumers may display or persist it, but never treat this live
    /// projection as policy authority.
    RuntimeFeedback(Box<astra_turn_core::context_feedback::RuntimeFeedbackFrame>),
    /// LLM token chunk.
    Token {
        model_item_id: Option<String>,
        text: String,
    },
    /// Complete assistant text confirmed by the exact reattached run.
    RecoveredAnswer {
        model_item_id: Option<String>,
        text: String,
    },
    /// Model thinking/reasoning started or stopped.
    Thinking(bool),
    /// Thinking/reasoning preview chunk.
    ThinkingChunk {
        model_item_id: Option<String>,
        text: String,
    },
    /// Tool execution started. `tool_use_id` is a server-minted UUIDv7
    /// correlation key that round-trips through the tool's matching
    /// `ToolCompleted` and survives into SSE JSON. `parent_tool_use_id`
    /// is `Some` only when a sub-agent or nested tool produced this
    /// event — the TUI uses it to render child events inside the
    /// parent Task cell instead of in top-level scrollback.
    ToolStarted {
        name: String,
        description: String,
        tool_use_id: String,
        parent_tool_use_id: Option<String>,
    },
    /// Structured lifecycle for the `agent` control tool. This keeps
    /// user-facing agent rows keyed by child agent identity instead of
    /// parsing display labels such as "Spawn agent:".
    AgentControlStarted {
        action: String,
        label: String,
        tool_use_id: String,
        agent_id: Option<String>,
        fanout_slot: Option<AgentFanoutSlotIdentity>,
        fanout_title: Option<String>,
    },
    /// Tool execution completed. `tool_use_id` matches `ToolStarted` when
    /// execution began; a server pre-dispatch rejection has no start.
    /// `server_terminal` carries same-call evidence for that exception.
    ToolCompleted {
        run_id: Option<String>,
        name: String,
        description: String,
        status: String,
        duration_ms: u64,
        output_summary: Option<String>,
        output: Option<String>,
        tool_use_id: String,
        parent_tool_use_id: Option<String>,
        server_terminal: Option<serde_json::Value>,
    },
    /// Server-issued projection of a durable canonical Work mutation. This is
    /// a dedicated protocol event rather than an inference from a tool card,
    /// so a remote server-owned lifecycle change reaches the foreground as
    /// soon as it commits.
    WorkTaskBoardUpdate(serde_json::Value),
    /// Dedicated ask_user lifecycle event emitted when the native
    /// questionnaire UI is presented to the user.
    AskUserPrompted {
        request_id: String,
        prompt: serde_json::Value,
    },
    /// Dedicated ask_user lifecycle event emitted when the native
    /// questionnaire UI resolves.
    AskUserResolved {
        request_id: String,
        resolution: serde_json::Value,
    },
    AgentControlCompleted {
        action: String,
        label: String,
        status: String,
        duration_ms: u64,
        output: Option<String>,
        tool_use_id: String,
        agent_id: Option<String>,
    },
    /// Mid-flight progress signal for a running tool. Emitted at a
    /// coarse cadence (~200ms) while the tool produces output so the
    /// TUI can show real bytes/lines counters instead of a fake
    /// progress bar. `name` identifies the tool so the TUI can route
    /// to the right cell when multiple tools run serially.
    ToolOutput {
        name: String,
        lines: u64,
        bytes: u64,
    },
    /// Waiting for first SSE frame (TTFT gap).
    WaitingForModel,
    /// First SSE frame received — model is responding.
    ModelResponding,
    /// The agentic loop has accepted the final model output for this turn.
    /// No more assistant tokens or tool rounds will be produced, although
    /// local turn settlement (journaling, summaries, telemetry) can still be
    /// running. UI consumers use this as the accurate boundary between live
    /// generation and finalization.
    AssistantOutputSettled,
    /// Safe user-facing projection of a typed runtime interruption. This is
    /// deliberately separate from assistant text: partial provider output
    /// remains unchanged, while clients can render the lifecycle outcome as
    /// its own status without exposing `error_detail`.
    RunInterrupted {
        user_message: String,
    },
    /// Visible, non-terminal advisory; preserved independently of assistant text.
    SystemWarning(String),
    /// Informational notice about a settled interaction.
    SystemInfo(String),
    /// Disposable live observation for the currently bound root run.
    RuntimeWait {
        waiting: bool,
    },
    /// Status line from headless tool execution (diff, diagnostic, etc.).
    StatusLine(String),
    /// A mid-turn input reached the runtime's next safe model boundary.
    UserIntentApplied {
        intent_id: String,
        delivery: astra_turn_types::UserIntentDelivery,
        status: astra_turn_types::UserIntentStatus,
        event_index: usize,
        content: String,
    },
    /// The run terminated before applying a remotely accepted intent. The
    /// server has durably returned ownership to the client.
    UserIntentReturned {
        intent_id: String,
        delivery: astra_turn_types::UserIntentDelivery,
        status: astra_turn_types::UserIntentStatus,
        event_index: usize,
        content: String,
    },
    /// Live event from a spawned child agent. This travels on an
    /// app-level live lane, not the parent turn-completion lane.
    AgentLive(astra_turn_core::agent_live_event::AgentLiveEvent),
    /// The live agent transport skipped coalescible activity. Consumers must
    /// reconcile the affected run from durable state instead of treating the
    /// remaining live suffix as complete.
    AgentLiveGap(astra_turn_core::agent_live_event::AgentLiveGap),
    /// Typed, bounded evidence for an inter-agent message lifecycle.
    AgentCommunication(astra_turn_types::AgentCommunicationEvent),
    /// One canonical, versioned Explain Analyze fact as accepted from the runtime stream.
    ExplainAnalyze(astra_turn_types::ExplainAnalyzeEventV1),
    /// Terminal canonical snapshot for the Explain Analyze projection.
    ///
    /// Individual facts are intentionally delivered on a lossy live lane so
    /// a slow renderer cannot stall the SSE reader. This bounded snapshot is
    /// the repair boundary: consumers replace their live projection with the
    /// complete accumulator before treating the turn as settled.
    ExplainAnalyzeRecovery {
        run_id: String,
        events: Vec<astra_turn_types::ExplainAnalyzeEventV1>,
        complete: bool,
    },
    ExplainAnalyzeSnapshot {
        events: Vec<astra_turn_types::ExplainAnalyzeEventV1>,
        delivery_degraded: bool,
    },
    ArtifactPublication(astra_turn_types::ArtifactPublicationV1),
    /// The active Explain Analyze stream lost coverage and could not recover
    /// all durable facts after a delivery gap.
    ExplainAnalyzeGap,
    /// Local policy approved a tool without showing an interactive prompt.
    PermissionAutoApproved {
        tool: String,
        reason: String,
    },
    /// Verdict audit events from the turn.
    VerdictReport(Vec<crate::VerdictEvent>),
    /// Structured compaction event for real-time UX feedback.
    Compaction(astra_turn_core::compaction_types::CompactionEvent),
}

/// Per-consumer stream buffer. Backpressure must reach the producer instead
/// of moving an unbounded queue between the stream bridge and the UI.
pub const STREAM_EVENT_CHANNEL_CAPACITY: usize = 1024;
pub type StreamEventTx = mpsc::Sender<StreamEvent>;
pub type StreamEventRx = mpsc::Receiver<StreamEvent>;

pub fn stream_event_channel() -> (StreamEventTx, StreamEventRx) {
    mpsc::channel(STREAM_EVENT_CHANNEL_CAPACITY)
}

pub trait StreamEventSink: Send + Sync + std::fmt::Debug {
    fn send(&self, event: StreamEvent);
}

pub type SharedStreamEventSink = Arc<dyn StreamEventSink>;

/// User's response to an approval prompt.
///
/// Issue #326 P0 / R2 Minor 4: `AutoRunSession` was removed because
/// its semantics ("flip the whole session into Auto mode") clashed
/// with P3's per-fingerprint `AllowScope::RestOfSession`. Global mode
/// changes now go through the status line / `/mode auto` slash
/// command; this enum stays focused on per-call decisions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApprovalResponse {
    /// Allow this one invocation.
    AllowOnce,
    /// Deny this invocation.
    Deny,
    /// Always allow this tool pattern (persistent rule).
    AlwaysAllow,
}

/// The authoritative outcome of submitting a remote approval response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApprovalOutcome {
    Confirmed,
    Closed,
    Unconfirmed,
}

impl ApprovalResponse {
    pub fn is_approved(&self) -> bool {
        matches!(self, Self::AllowOnce | Self::AlwaysAllow)
    }

    pub fn always_scope(
        &self,
        default_scope: astra_turn_core::permission::scope::AllowScope,
    ) -> Option<astra_turn_core::permission::scope::AllowScope> {
        match self {
            Self::AlwaysAllow => Some(default_scope),
            _ => None,
        }
    }

    pub fn match_target(
        &self,
    ) -> Option<&astra_turn_core::permission::match_target::AllowMatchTarget> {
        None
    }
}

/// Approval request sent from the SSE stream host to the plan executor / REPL
/// when a tool requires interactive approval.
///
/// Issue #326 P3: optional `metadata` carries the source-agent /
/// host / risk-tag / will-save-preview / base-digest fields the
/// TUI uses to populate the approval card. Senders that compute
/// these fields attach them; senders that don't leave the field
/// `None` and the TUI falls back to the bare card.
pub struct ApprovalRequest {
    pub tool: String,
    pub header: String,
    pub detail: Option<String>,
    pub reason: String,
    /// Original tool-call arguments. Carried alongside the request
    /// so the approval queue can re-run `permission_engine::evaluate`
    /// when the user pivots permission modes (e.g. Edit → Auto)
    /// while the request is still pending. Without this we would
    /// have no way to ask "would this same call still need approval
    /// now?" without round-tripping through the model. `Value::Null`
    /// when the caller has no structured args (rare).
    pub args: serde_json::Value,
    pub response_tx: tokio::sync::oneshot::Sender<ApprovalResponse>,
    /// Present when the decision must also be confirmed by the Server.
    pub(crate) outcome_rx: Option<tokio::sync::oneshot::Receiver<ApprovalOutcome>>,
    /// Optional enriched metadata. Stored as `Option<Box<…>>` so
    /// the empty case stays cheap on the message channel.
    pub(crate) metadata: Option<Box<crate::tui::approval::queue::ApprovalMetadata>>,
}

impl ApprovalRequest {
    /// Convenience for senders that don't carry metadata.
    pub fn bare(
        tool: String,
        header: String,
        detail: Option<String>,
        reason: String,
        args: serde_json::Value,
        response_tx: tokio::sync::oneshot::Sender<ApprovalResponse>,
    ) -> Self {
        Self {
            tool,
            header,
            detail,
            reason,
            args,
            response_tx,
            outcome_rx: None,
            metadata: None,
        }
    }
}

/// Interactive requests are control boundaries, not a best-effort event lane.
/// Keep their queue finite so a stalled renderer cannot turn model output into
/// unbounded process memory. A full queue is reported to the caller as an
/// explicit busy state; it must never be silently treated as delivered.
pub const INTERACTIVE_REQUEST_CHANNEL_CAPACITY: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InteractiveRequestEnqueueError {
    /// The TUI is still presenting earlier requests.
    Busy,
    /// The interactive surface has gone away (for example, during shutdown).
    Unavailable,
}

impl std::fmt::Display for InteractiveRequestEnqueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy => f.write_str("interactive request queue is busy"),
            Self::Unavailable => f.write_str("interactive request surface is unavailable"),
        }
    }
}

/// Enqueue an interaction without allowing a producer to accumulate an
/// unbounded backlog. Callers surface the returned state in their tool result
/// rather than waiting forever or pretending that a prompt was shown.
pub fn enqueue_interactive_request<T>(
    tx: &mpsc::Sender<T>,
    request: T,
) -> Result<(), InteractiveRequestEnqueueError> {
    match tx.try_send(request) {
        Ok(()) => Ok(()),
        Err(mpsc::error::TrySendError::Full(_)) => Err(InteractiveRequestEnqueueError::Busy),
        Err(mpsc::error::TrySendError::Closed(_)) => {
            Err(InteractiveRequestEnqueueError::Unavailable)
        }
    }
}

pub type ApprovalRequestTx = mpsc::Sender<ApprovalRequest>;

pub(crate) type AskUserAnnotation = astra_tools::AskUserAnnotation;
pub(crate) type AskUserAnswers = astra_tools::AskUserAnswers;
pub(crate) type AskUserChoice = astra_tools::AskUserChoice;
pub(crate) type AskUserPrompt = astra_tools::AskUserPrompt;
pub(crate) type AskUserQuestion = astra_tools::AskUserQuestion;
pub(crate) type AskUserQuestionAnswer = astra_tools::AskUserQuestionAnswer;

/// User response from the native ask_user overlay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AskUserResponse {
    Submitted(AskUserAnswers),
    Cancelled,
}

pub struct AskUserRequest {
    pub prompt: AskUserPrompt,
    pub response_tx: tokio::sync::oneshot::Sender<AskUserResponse>,
}

pub type AskUserRequestTx = mpsc::Sender<AskUserRequest>;

/// Outcome of the plan-review overlay surfaced when the model calls
/// `exit_plan_mode` without an explicit `approved` field.
///
/// The CLI side maps the user's choice into a permission mode (or
/// keeps plan mode active) before the next turn boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanReviewDecision {
    /// User approved and chose an execution mode.
    Approve {
        mode: Option<crate::cli::permission_manager::PermissionMode>,
    },
    /// User wants to keep planning — provide feedback on next turn.
    KeepPlanning,
    /// Overlay was dismissed (Esc / channel closed).
    Cancelled,
}

pub struct PlanReviewRequest {
    /// Markdown body of the proposed plan, surfaced as scrollable
    /// read-only content in the overlay.
    pub plan_markdown: String,
    pub response_tx: tokio::sync::oneshot::Sender<PlanReviewDecision>,
}

pub type PlanReviewRequestTx = mpsc::Sender<PlanReviewRequest>;

use crate::cli::cli_config::cli_context::CliContext;

/// Request-local reference to the canonical ordinary executor, published once.
pub(crate) type CliExecutorObserver =
    Arc<std::sync::OnceLock<Arc<crate::edge_tools::ToolExecutor>>>;

/// Parameters for a single agentic chat turn — groups the many arguments
/// to `stream_chat_sse` into a named struct to reduce cognitive load.
pub(crate) struct ChatTurnParams<'a> {
    pub(crate) client_action_id: Option<uuid::Uuid>,
    pub(crate) api: &'a astra_thin_client::ThinClient,
    pub(crate) token: &'a str,
    /// Optional CLI owner snapshot used for in-turn auth refresh owner identity.
    pub(crate) auth_owner: Option<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    pub(crate) message: &'a str,
    /// Optional provider-compatible image content parts for this user turn.
    pub(crate) parts: Vec<serde_json::Value>,
    /// Raw user intent captured before CLI prompt wrapping/runtime scaffolding.
    /// Runtime decision judges read this, not the prompt-facing `message`.
    pub(crate) user_intent: &'a str,
    /// Runtime-owned per-turn control text that must reach the current model
    /// call while staying out of user content and prompt-facing history.
    pub(crate) input_runtime_required_texts: &'a [String],
    /// Dynamic text from external/session sources. Runtime-owned policy,
    /// guardrail, and telemetry signals use the typed injection lane instead.
    pub(crate) input_runtime_volatile_texts: &'a [String],
    /// Producer-owned asynchronous work truth captured for this model
    /// boundary. It seeds both the typed prompt lane and deterministic final
    /// answer settlement; prose/UI projections are never parsed as state.
    pub(crate) input_work_unit_observations: &'a [astra_core::work_unit::WorkUnitObservation],
    /// Structured semantic query derived before prompt wrapping when the CLI
    /// knows the message is an active-thread follow-up attachment.
    pub(crate) semantic_query_override: Option<&'a str>,
    pub(crate) session_id: Option<&'a str>,
    pub(crate) offering_id: Option<String>,
    /// Only set by a fresh catalog lookup for this request.
    pub(crate) preflight_context_window: Option<u32>,
    pub(crate) model: Option<&'a str>,
    /// Explicit provider hint for provider-specific cache/compaction behavior.
    /// Prefer this over model-name heuristics when the resolved provider is known.
    pub(crate) provider: Option<&'a str>,
    pub(crate) explain: ExplainMode,
    /// Configuration selected by the entrypoint and frozen for this execution.
    pub(crate) runtime_config: Arc<astra_config::RuntimeConfig>,
    pub(crate) render_md: bool,
    pub(crate) history: &'a [(String, String)],
    pub(crate) perm_manager: &'a mut PermissionManager,
    pub(crate) verbose_mode: bool,
    pub(crate) render_policy: crate::cli::stream::stream_render::RenderPolicy,
    /// Includes caller model intent and optional profile selection; resolved
    /// `model`/`offering_id` alone must never establish an explicit override.
    pub(crate) cli_context: Option<&'a CliContext>,

    pub(crate) recent_tools: &'a [String],
    pub(crate) deferred_tool_activations:
        Option<&'a mut Vec<astra_turn_types::DeferredToolActivation>>,
    pub(crate) tool_health_entries: &'a [ToolHealthEntry],
    pub(crate) resume_restricted_tools: &'a [String],
    /// Unified skill registry (single source of truth for all skill resolution).
    pub(crate) unified_skill_registry:
        &'a std::sync::Arc<astra_runtime::skills::UnifiedSkillRegistry>,
    /// When true, this turn is executing a plan subtask — `when: task_completed` stop hooks apply.
    pub(crate) is_plan_subtask: bool,
    /// Sent on `/chat/stream` JSON so cloud can classify the turn like local `is_plan_subtask`.
    pub(crate) plan_subtask_id: Option<&'a str>,
    /// Optional cancellation token for interrupting SSE streaming mid-flight.
    pub(crate) cancel_token: Option<Arc<tokio_util::sync::CancellationToken>>,
    /// Original-deadline-backed wall-clock budget source. Each physical Server
    /// request snapshots it immediately before POST; it is never rendered into
    /// the static runtime system prompt or another cache-stable prompt prefix.
    pub(crate) execution_time_budget: Option<ExecutionTimeBudgetClock>,
    /// Turn-scoped cancellation, pending runtime facts and remote guidance
    /// dispositions. Durable admission remains Server-owned.
    pub(crate) run_control: Option<Arc<crate::cli::turn::local_run_control::LocalRunControl>>,
    /// Incremental turn state for surviving interruptions.
    /// Written during streaming; snapped on force-exit to recover partial data.
    pub(crate) incremental_state: Option<Arc<IncrementalTurnState>>,
    /// Observe the exact ordinary SSE executor through request settlement.
    /// This carries a reference only, never a copied workspace or authority.
    pub(crate) executor_observer: Option<CliExecutorObserver>,
    /// Request-scoped execution authority. Headless fresh-session calls bind
    /// this from the first accepted Server session identity before any edge
    /// tool can execute, then retain it through canonical local persistence.
    pub(crate) request_session_execution_lease:
        Option<Arc<crate::cli::session::session_execution_lease::RequestSessionExecutionLease>>,
    /// Plan-only: set to `true` after HTTP 200 so the payload-phase stderr line spinner can exit
    /// before SSE (`Waiting for model` / reasoning preview).
    pub(crate) plan_assemble_line_release: Option<Arc<AtomicBool>>,
    /// Optional channel for streaming events (token, tool start/end, model status).
    /// When present, `CliSseStreamHost` forwards fine-grained events through this channel
    /// even when `quiet` / `suppress_intermediate_output` are true.
    pub(crate) stream_event_tx: Option<StreamEventTx>,
    /// Outer-turn integrity marker for the interactive TUI. When terminal
    /// Explain Analyze repair cannot reach the stream consumer, the host sets
    /// this marker so the owner can downgrade the projection before its
    /// direct TurnComplete barrier, even if every terminal stream event was
    /// lost under backpressure.
    pub(crate) explain_analyze_terminal_degraded: Option<&'a std::sync::atomic::AtomicBool>,
    /// Strict protocol observation sink used only by
    /// `--output-format stream-json`. Ordinary CLI/TUI turns leave this unset
    /// and do not clone or retain raw SSE events.
    pub(crate) stream_json_emitter: Option<Arc<crate::cli::stream::stream_json::StreamJsonEmitter>>,
    /// App-level live lane for spawned child agents. Unlike
    /// `stream_event_tx`, senders cloned into background children do
    /// not control the parent turn's `TurnComplete`.
    pub(crate) agent_live_event_sink:
        Option<astra_turn_core::agent_live_event::SharedAgentLiveEventSink>,
    /// Optional channel for async tool approval during plan execution.
    /// When an interactive permission check triggers, the approval request is sent
    /// through this channel instead of blocking on stdin.
    pub(crate) approval_request_tx: Option<ApprovalRequestTx>,
    /// Optional channel for native TUI ask_user prompts.
    pub(crate) ask_user_request_tx: Option<AskUserRequestTx>,
    /// Optional channel for the dedicated `exit_plan_mode` overlay
    /// (scrollable plan body + 4-way radio). Separate from
    /// `ask_user_request_tx` so plan markdown does not have to be
    /// shoehorned into the question/option layout.
    pub(crate) plan_review_request_tx: Option<PlanReviewRequestTx>,
    /// MCP client manager for external tool servers.
    pub(crate) mcp_manager:
        Option<std::sync::Arc<tokio::sync::RwLock<crate::mcp_client::McpClientManager>>>,
    /// Session-local child recovery and observation projection; execution is Server-owned.
    pub(crate) agent_spawner: Option<Arc<astra_runtime::orchestration::DynamicAgentSpawner>>,
    /// Optional logical root agent ID for this top-level turn when agent spawning is enabled.
    pub(crate) root_agent_id: Option<&'a str>,
    /// Optional observability hub for profiles, traces, and feedback signals.
    pub(crate) observability_hub: Option<Arc<astra_runtime::observability::ObservabilityHub>>,
    /// Optional observability session for per-session tracking.
    pub(crate) observability_session:
        Option<Arc<std::sync::RwLock<astra_runtime::observability::ObservabilitySession>>>,
    /// Session-scoped file edit journal — shared with ToolExecutors for undo support.
    pub(crate) file_journal: Option<
        std::sync::Arc<std::sync::Mutex<astra_turn_core::file_edit_journal::FileEditJournal>>,
    >,
    /// Session-scoped file-state cache — shared with ToolExecutors so
    /// read-before-write tracking survives across plan subtask turns.
    pub(crate) file_state: Option<crate::edge_tools::SharedFileState>,
    /// Session-scoped MatrixOne snapshot journal — shared with ToolExecutors for
    /// bounded database rollback support across turns.
    pub(crate) database_snapshot_journal: Option<
        std::sync::Arc<std::sync::Mutex<crate::edge_tools::DatabaseSnapshotRollbackJournal>>,
    >,

    /// Shared session workspace selection and transition guard.
    pub(crate) worktree_owner:
        Option<std::sync::Arc<std::sync::Mutex<crate::edge_tools::WorktreeSessionOwner>>>,
    /// Session-scoped session-state rollback journal — shared with ToolExecutors for
    /// bounded self-mod/task rollback across turns.
    pub(crate) session_state_journal:
        Option<std::sync::Arc<std::sync::Mutex<crate::edge_tools::SessionStateRollbackJournal>>>,
    /// Shared command queue for the TUI's BackgroundTaskRegistry.
    /// When present, tool executor pushes spawn/kill/output commands here.
    pub(crate) background_tasks:
        Option<crate::edge_tools::background_tasks::BackgroundTaskRegistry>,
    /// Shared background task list cache.
    /// When the TUI is active the event loop refreshes this every tick.
    /// [`ToolExecutor::task_list_bg`] reads it directly, bypassing the
    /// BG command queue and avoiding event-loop tick latency.
    pub(crate) bg_task_list_cache: Option<std::sync::Arc<tokio::sync::RwLock<String>>>,
    /// Detach slot for bash Ctrl+B promotion. When present, the
    /// executor pulls a fresh handle from this slot per tool call;
    /// the TUI refills between calls.
    pub(crate) foreground_wait_control: Option<astra_tools::detach::ForegroundWaitControl>,
    /// 1-based local journal turn currently in progress. Every local tool
    /// mutation, checkpoint, trace and rollback scope uses this clock. Server
    /// admission and Server feedback own an independent turn sequence.
    pub(crate) turn_index: u32,
    /// Pre-loaded CSL messages (from CslManager.load() in chat_turn).
    /// Restored pipeline state from a checkpoint (enables warm-start on resume).
    pub(crate) pipeline_state: Option<serde_json::Value>,
    /// Restored compaction-effectiveness tracker from a checkpoint.
    pub(crate) compaction_state: Option<serde_json::Value>,
    /// Restored consecutive context-window failures from a checkpoint.
    pub(crate) consecutive_context_window_errors: u32,
    /// Sticky workspace-observation safety state restored from a checkpoint.
    /// It is advisory safety state, never tool replay authority.
    pub(crate) workspace_observation_quarantine:
        Option<astra_pipeline::step_protocol::WorkspaceObservationQuarantineV1>,
    /// Restored tool replay guard rebuilt from step events on resume.
    pub(crate) idempotency_cache: Option<astra_pipeline::step_protocol::InMemoryIdempotencyCache>,
    /// When present, these are used instead of converting history pairs.
    pub(crate) attached_session_cursor: Option<(
        &'a mut astra_turn_types::SessionCursorV1,
        &'a crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    )>,
    pub(crate) pre_loaded_messages: Option<Vec<serde_json::Value>>,
    /// Extra context appended to the system prompt (gateway injects cron/session context here).
    pub(crate) append_system_prompt: Option<String>,
    /// Shared harness snapshot sink for /inspect command.
    #[cfg(feature = "harness")]
    pub(crate) harness_sink: Option<std::sync::Arc<astra_harness::InMemorySnapshotSink>>,

    /// Optional benchmark profile for one-shot/headless runs.
    #[cfg(feature = "harness")]
    pub(crate) benchmark_profile: Option<astra_harness::HarnessProfile>,
}

/// Bundle of "basic CLI" fields shared across one-shot CLI chat invocations
/// (non-REPL, non-plan-subtask paths). These are the fields that vary per
/// caller context but stay identical across auth-refresh / session-not-found
/// retries within the same call site.
///
/// Used via [`ChatTurnParams::basic_cli`] to avoid repeating ~30 default fields
/// at each retry site in `command_router.rs`.
pub(crate) struct BasicCliChatContext<'a> {
    /// Connected CLI MCP providers must survive the basic-turn adapter.
    pub mcp_manager: Option<Arc<tokio::sync::RwLock<crate::mcp_client::McpClientManager>>>,
    pub api: &'a astra_thin_client::ThinClient,
    /// Frozen owner captured once per basic CLI invocation. All retries and
    /// cancellation re-entries of the submitted turn share this single
    /// immutable snapshot; never recapture a later login mid-turn.
    pub auth_owner: Option<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    pub message: &'a str,
    pub offering_id: Option<&'a str>,
    pub preflight_context_window: Option<u32>,
    pub model: Option<&'a str>,
    pub provider: Option<&'a str>,
    pub explain: ExplainMode,
    pub runtime_config: Arc<astra_config::RuntimeConfig>,
    pub render_md: bool,
    pub verbose_mode: bool,
    pub render_policy: crate::cli::stream::stream_render::RenderPolicy,
    pub cli_context: Option<&'a CliContext>,

    pub unified_skill_registry: &'a std::sync::Arc<astra_runtime::skills::UnifiedSkillRegistry>,
    /// Optional local recovery projection for historical agent and fanout queries.
    /// Server admission owns new child execution on every CLI surface.
    pub agent_spawner: Option<Arc<astra_runtime::orchestration::DynamicAgentSpawner>>,
    /// Optional logical root agent id when `agent_spawner` is set.
    /// Passed through to `sse_loop::mod` for `AgentActionContext`
    /// wiring. When `agent_spawner` is None this is ignored.
    pub root_agent_id: Option<&'a str>,
    /// Shared command queue for the TUI's BackgroundTaskRegistry.
    pub(crate) background_tasks:
        Option<crate::edge_tools::background_tasks::BackgroundTaskRegistry>,
    /// Shared background task list cache for direct reads.
    pub bg_task_list_cache: Option<std::sync::Arc<tokio::sync::RwLock<String>>>,
    /// Shared detach slot for bash Ctrl+B promotion. The TUI refills
    /// this between tool calls; the bash runner takes from it on
    /// entry. `None` for headless paths.
    pub foreground_wait_control: Option<astra_tools::detach::ForegroundWaitControl>,
    /// Optional channel for forwarding stream events (used by --stream-events).
    pub stream_event_tx: Option<StreamEventTx>,
    /// Strict protocol observation sink used only by `stream-json`.
    pub stream_json_emitter: Option<Arc<crate::cli::stream::stream_json::StreamJsonEmitter>>,
    /// Shared harness snapshot sink for /inspect command (non-REPL one-shot paths).
    #[cfg(feature = "harness")]
    pub harness_sink: Option<std::sync::Arc<astra_harness::InMemorySnapshotSink>>,

    /// Optional benchmark profile for one-shot/headless runs.
    #[cfg(feature = "harness")]
    pub benchmark_profile: Option<astra_harness::HarnessProfile>,
}

impl<'a> ChatTurnParams<'a> {
    /// Build a `ChatTurnParams` for a basic one-shot CLI chat invocation with
    /// optional session identity, credentials and permission manager.
    /// Multi-agent, observability and journal fields default to `None`.
    pub(crate) fn basic_cli(
        ctx: &'a BasicCliChatContext<'a>,
        token: &'a str,
        session_id: Option<&'a str>,
        perm_manager: &'a mut PermissionManager,
    ) -> ChatTurnParams<'a> {
        ChatTurnParams {
            client_action_id: None,
            api: ctx.api,
            token,
            auth_owner: ctx.auth_owner.clone(),
            message: ctx.message,
            parts: Vec::new(),
            user_intent: ctx.message,
            input_runtime_required_texts: &[],
            input_runtime_volatile_texts: &[],
            input_work_unit_observations: &[],
            semantic_query_override: None,
            session_id,
            preflight_context_window: ctx.preflight_context_window,
            offering_id: ctx.offering_id.map(ToOwned::to_owned),
            model: ctx.model,
            provider: ctx.provider,
            explain: ctx.explain,
            runtime_config: ctx.runtime_config.clone(),
            render_md: ctx.render_md,
            history: &[],
            perm_manager,
            verbose_mode: ctx.verbose_mode,
            render_policy: ctx.render_policy,
            cli_context: ctx.cli_context,

            recent_tools: &[],
            deferred_tool_activations: None,
            tool_health_entries: &[],
            resume_restricted_tools: &[],

            unified_skill_registry: ctx.unified_skill_registry,
            is_plan_subtask: false,
            plan_subtask_id: None,
            cancel_token: None,
            execution_time_budget: None,
            run_control: None,
            incremental_state: None,
            executor_observer: None,
            request_session_execution_lease: None,
            plan_assemble_line_release: None,
            stream_event_tx: ctx.stream_event_tx.clone(),
            explain_analyze_terminal_degraded: None,
            stream_json_emitter: ctx.stream_json_emitter.clone(),
            agent_live_event_sink: None,
            approval_request_tx: None,
            ask_user_request_tx: None,
            plan_review_request_tx: None,
            mcp_manager: ctx.mcp_manager.clone(),
            agent_spawner: ctx.agent_spawner.clone(),
            root_agent_id: ctx.root_agent_id,
            observability_hub: None,
            observability_session: None,
            file_journal: None,
            file_state: None,
            database_snapshot_journal: None,

            worktree_owner: None,
            session_state_journal: None,
            background_tasks: ctx.background_tasks.clone(),
            bg_task_list_cache: ctx.bg_task_list_cache.clone(),
            foreground_wait_control: ctx.foreground_wait_control.clone(),
            turn_index: DEFAULT_TURN_INDEX,
            pipeline_state: None,
            compaction_state: None,
            consecutive_context_window_errors: 0,
            workspace_observation_quarantine: None,
            idempotency_cache: None,
            attached_session_cursor: None,
            pre_loaded_messages: None,
            append_system_prompt: None,
            #[cfg(feature = "harness")]
            harness_sink: ctx.harness_sink.clone(),

            #[cfg(feature = "harness")]
            benchmark_profile: ctx.benchmark_profile,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ExecutionTimeBudgetClock, InteractiveRequestEnqueueError, enqueue_interactive_request,
    };

    #[test]
    fn execution_time_budget_decreases_from_original_monotonic_deadline() {
        let start = tokio::time::Instant::now();
        let clock = ExecutionTimeBudgetClock::new(
            start + std::time::Duration::from_secs(100),
            std::time::Duration::from_secs(20),
            std::time::Duration::from_secs(2),
        );

        assert_eq!(clock.remaining_at(start).remaining_seconds, 78);
        assert_eq!(
            clock
                .remaining_at(start + std::time::Duration::from_secs(11))
                .remaining_seconds,
            67
        );
    }

    #[test]
    fn execution_time_budget_is_monotonic_across_clones_and_observation_order() {
        let start = tokio::time::Instant::now();
        let clock = ExecutionTimeBudgetClock::new(
            start + std::time::Duration::from_secs(100),
            std::time::Duration::from_secs(20),
            std::time::Duration::from_secs(2),
        );
        let retry = clock.clone();

        assert_eq!(clock.remaining_at(start).remaining_seconds, 78);
        assert_eq!(
            retry
                .remaining_at(start + std::time::Duration::from_secs(40))
                .remaining_seconds,
            38
        );
        assert_eq!(
            clock
                .remaining_at(start + std::time::Duration::from_secs(10))
                .remaining_seconds,
            38,
            "an out-of-order retry observation must not replenish time"
        );
    }

    #[test]
    fn execution_time_budget_saturates_at_zero_when_reserves_consume_deadline() {
        let start = tokio::time::Instant::now();
        let clock = ExecutionTimeBudgetClock::new(
            start + std::time::Duration::from_secs(21),
            std::time::Duration::from_secs(20),
            std::time::Duration::from_secs(2),
        );

        assert_eq!(clock.remaining_at(start).remaining_seconds, 0);
        assert_eq!(
            clock
                .remaining_at(start + std::time::Duration::from_secs(30))
                .remaining_seconds,
            0
        );
    }

    #[test]
    fn interactive_request_queue_is_bounded_and_reports_delivery_state() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        enqueue_interactive_request(&tx, "first").expect("first request is accepted");
        assert_eq!(
            enqueue_interactive_request(&tx, "second"),
            Err(InteractiveRequestEnqueueError::Busy),
            "a saturated interactive lane must be visible to the producer"
        );
        assert_eq!(rx.try_recv(), Ok("first"));

        drop(rx);
        assert_eq!(
            enqueue_interactive_request(&tx, "after-close"),
            Err(InteractiveRequestEnqueueError::Unavailable),
            "shutdown must not be mistaken for a queued prompt"
        );
    }
}
