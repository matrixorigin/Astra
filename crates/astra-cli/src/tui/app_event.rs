/// A rejected submission that must be returned to the matching composer.
/// Session identity prevents a late event from overwriting a draft after the
/// user has switched sessions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RestoreInputRequest {
    pub(crate) text: String,
    pub(crate) continuation: Option<crate::tui::event_loop::SessionContinuationTarget>,
    pub(crate) scope: Option<std::sync::Arc<crate::tui::bottom_pane::RootIntentScope>>,
    pub(crate) session_id: Option<String>,
    /// Stable identity for one rejected submission. The event loop uses it
    /// to make delivery idempotent when a queued event and the fallback lane
    /// overlap or when a late duplicate arrives after the composer changed.
    pub(crate) submission_id: String,
}

pub(crate) type RestoreInputQueue =
    std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<RestoreInputRequest>>>;

/// Events flowing from the SSE stream bridge and internal TUI actions
/// into the main TUI event loop.
#[derive(Debug, Clone)]
pub(crate) enum TuiAppEvent {
    /// Local installation notice; never a conversation/transcript event.
    ClientUpdateNotice(Option<String>),
    // ── Mapped from StreamEvent (one-layer bridge) ──────────────────────
    /// The accepted stream established the canonical session identity.
    ///
    /// This must reach the foreground reducer before any tool result from
    /// that stream: Work receipts are scoped to this durable session and
    /// cannot be safely projected against an unbound observer.
    SessionBound(String),
    RunBound(String),
    RunModelOutcome {
        run_id: String,
        session_id: String,
        outcome: astra_turn_types::RunModelOutcome,
    },
    ContextWindowPolicy {
        raw_window_tokens: u64,
        usable_input_tokens: u64,
    },
    ContextWindowEstimated(astra_turn_types::ContextWindowUsage),
    ContextSystemPromptTokens(u32),
    ContextWindowMeasured(Option<u64>),
    RequestTokenUsage(Option<astra_turn_types::RequestTokenUsage>),
    RecoveredRequestContext {
        window: Option<astra_turn_types::ContextWindowUsage>,
        usage: Option<astra_turn_types::RequestTokenUsage>,
    },
    ReportedRunUsage(astra_turn_core::token_accounting::TokenAccounting),
    Token {
        model_item_id: Option<String>,
        text: String,
    },
    /// Complete assistant text confirmed by the exact reattached run.
    RecoveredAnswer {
        model_item_id: Option<String>,
        text: String,
    },
    ThinkingStarted,
    ThinkingStopped,
    ThinkingChunk {
        model_item_id: Option<String>,
        text: String,
    },
    ToolStarted {
        name: String,
        description: String,
        tool_use_id: String,
        parent_tool_use_id: Option<String>,
    },
    AgentControlStarted {
        action: String,
        label: String,
        tool_use_id: String,
        agent_id: Option<String>,
        fanout_slot: Option<astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity>,
        fanout_title: Option<String>,
    },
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
    },
    /// Versioned server event for a durable canonical Work-board update.
    WorkTaskBoardUpdate(serde_json::Value),
    AgentControlCompleted {
        action: String,
        label: String,
        status: String,
        duration_ms: u64,
        output: Option<String>,
        tool_use_id: String,
        agent_id: Option<String>,
    },
    ToolOutput {
        name: String,
        lines: u64,
        bytes: u64,
    },
    WaitingForModel,
    ModelResponding,
    RuntimeWait {
        waiting: bool,
    },
    StatusLine(String),
    /// Restore a user submission that never reached admission. The TUI keeps
    /// it in the composer while the user chooses an explicit recovery action.
    RestoreInput(RestoreInputRequest),
    UserIntentApplied {
        intent_id: String,
        delivery: astra_turn_types::UserIntentDelivery,
        status: astra_turn_types::UserIntentStatus,
        event_index: usize,
        content: String,
    },
    UserIntentReturned {
        intent_id: String,
        delivery: astra_turn_types::UserIntentDelivery,
        status: astra_turn_types::UserIntentStatus,
        event_index: usize,
        content: String,
    },
    /// A durable disposition observed outside the foreground stream drain.
    /// The physical turn identity prevents a late result crossing turn ownership.
    ObservedUserIntent {
        turn_id: String,
        event: Box<TuiAppEvent>,
    },
    /// Child events belong to the session attachment that created their sink.
    ScopedAgentLive {
        scope: std::sync::Arc<crate::tui::bottom_pane::RootIntentScope>,
        event: Box<TuiAppEvent>,
    },
    AgentLive(astra_turn_core::agent_live_event::AgentLiveEvent),
    AgentLiveBatch(Vec<astra_turn_core::agent_live_event::AgentLiveEvent>),
    AgentLiveGap(astra_turn_core::agent_live_event::AgentLiveGap),
    AgentCommunication(astra_turn_types::AgentCommunicationEvent),
    PermissionAutoApproved {
        tool: String,
        reason: String,
    },

    // ── Turn lifecycle ──────────────────────────────────────────────────
    /// The agentic loop has settled its last model-visible output. Durable
    /// turn settlement may still be running, but the reply can no longer grow.
    AssistantOutputSettled,
    /// Safe foreground projection of an interrupted turn. The assistant's
    /// partial response remains a separate transcript cell.
    RunInterrupted {
        user_message: String,
    },
    /// The response event stream is closed. This freezes the mutable reply
    /// projection, but does not claim that durable turn settlement has
    /// completed yet.
    TurnStreamClosed,
    /// Every event produced for this turn has reached the foreground reducer.
    /// No token or tool event from this turn can arrive after this barrier.
    TurnProjectionDrained,
    TurnComplete,
    TurnError(String),
    /// Cloud sync access denial, bound to the login that observed it.
    CloudSyncAccessBlocked(crate::cli::cloud_sync::CloudAccessBlock),
    /// A current sync warning for the local account that observed it.
    CloudSyncIssue(crate::cli::cloud_sync::QueuedSyncWarning),
    SystemWarning(String),
    SystemInfo(String),
    /// One canonical measured Explain Analyze fact from the active run stream.
    ExplainAnalyze(astra_turn_types::ExplainAnalyzeEventV1),
    /// Terminal canonical Explain Analyze snapshot used to repair any lossy
    /// live projection before the turn is considered settled.
    ExplainAnalyzeRecovery {
        run_id: String,
        events: Vec<astra_turn_types::ExplainAnalyzeEventV1>,
        complete: bool,
    },
    ExplainAnalyzeSnapshot {
        events: Vec<astra_turn_types::ExplainAnalyzeEventV1>,
        delivery_degraded: bool,
    },
    /// Explain Analyze facts were truncated by an unrecovered stream gap.
    ExplainAnalyzeGap,
    VerdictReport(Vec<crate::VerdictEvent>),

    // ── Context compaction (real-time UX) ───────────────────────────────
    Compaction(astra_turn_core::compaction_types::CompactionEvent),
}
