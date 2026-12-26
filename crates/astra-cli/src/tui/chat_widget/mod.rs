//! `ChatWidget` — the single event router for the refactored TUI.
//!
//! Owns everything related to the scrollback + active stream:
//! the committed history (`Vec<Arc<dyn HistoryCell>>`), the
//! `active_cell: Option<Box<dyn HistoryCell>>` slot, and the
//! session identity. Does NOT own the composer / bottom pane /
//! popup menus — those stay in `BottomPane` because they're a
//! separate concern (input vs. output).
//!
//! The event flow is:
//!
//! ```text
//! AppEvent ──▶ ChatWidget::handle_event ──▶ mutate history/active_cell
//!                                         ──▶ (outer draws on next frame)
//! ```
//!
//! `handle_event` is deliberately one big `match` (§3.2 of the
//! design doc). A reducer abstraction was tried and failed — the
//! async HTTP stream + direct terminal IO don't map cleanly to pure
//! `State, Action -> State`. One readable match beats a reducer that
//! leaks `Effect`s everywhere.
//!
//! The event loop owns I/O and forwards typed view events here; this module
//! owns the resulting conversation projection.

mod agent_control_surface;
mod bridge;
mod resume;
#[cfg(test)]
mod turn_driver;

use self::agent_control_surface::{AgentControlOutcome, AgentControlSurface};
pub(crate) use bridge::{TurnContext, translate};
pub(crate) use resume::load as load_resume;

use std::{
    collections::{HashSet, VecDeque},
    sync::Arc,
};

use super::agent_run_projection::{
    AgentProjectionConfidence, AgentProjectionSource, AgentRunKind, AgentRunState, AgentRunStatus,
    AgentTranscriptTarget,
};
use super::history_cell::{
    HistoryCell, assistant::AssistantCell, explain_analyze::ExplainAnalyzeCell,
    reasoning::ReasoningCell, system::SystemCell, task::TaskCell, tool::ToolCell,
    turn_summary::TurnSummaryCell, user::UserCell,
};
use super::turn_event::TurnEvent;
use crate::VerdictEvent;
use astra_turn_core::{
    compaction_types::CompactionEvent,
    orchestration::agent_result_wire::{
        AgentFanoutControlReceiptKind, agent_control_result_value,
        agent_fanout_control_receipt_kind,
    },
};

/// Events the ChatWidget knows how to route. Grouped by origin so
/// `handle_event` can scale to more variants without bloating a
/// single match: user-originated input vs wire-originated streaming.
///
/// Self-contained — no borrowed references, no lifetimes — so it's
/// easy to buffer, replay in tests, and cross thread boundaries.
#[derive(Debug, Clone)]
pub(crate) enum AppEvent {
    /// A submitted message carries display metadata, never attachment bytes.
    User(UserCell),
    /// Wire-originated events from the SSE host / model stream.
    Wire(Box<WireEvent>),
}

impl AppEvent {
    pub(crate) fn user(text: String, image_count: usize) -> Self {
        Self::User(UserCell::submitted(text).with_image_count(image_count))
    }

    pub(crate) fn wire(event: WireEvent) -> Self {
        Self::Wire(Box::new(event))
    }
}

/// Wire-side sources. Streaming tokens, tool lifecycle, turn end.
#[derive(Debug, Clone)]
pub(crate) enum WireEvent {
    RunBound(String),
    /// Token streamed as part of the model's final reply body.
    AnswerDelta {
        model_item_id: Option<String>,
        text: String,
    },

    /// Complete assistant text confirmed by the exact reattached run.
    RecoveredAnswer {
        model_item_id: Option<String>,
        text: String,
    },
    /// Chunk of reasoning / thinking content. Separate from
    /// `AnswerDelta` so the cell types don't get muddled —
    /// ReasoningCell vs AssistantCell are different things.
    ReasoningDelta {
        model_item_id: Option<String>,
        text: String,
    },

    /// Server/host tells us reasoning has ended. Cells collapse
    /// into their finalised form on this signal.
    ReasoningDone,

    /// Server announced a new tool invocation starting.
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

    /// Tool finished. `status` mirrors the canonical string we receive on
    /// the wire (`"completed"`, `"failed"`, or `"skipped"`).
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
    AgentControlCompleted {
        action: String,
        label: String,
        status: String,
        duration_ms: u64,
        output: Option<String>,
        tool_use_id: String,
        agent_id: Option<String>,
    },

    /// Mid-flight progress signal for the active ToolCell —
    /// `lines`/`bytes` are cumulative counters since the tool
    /// started. Used to render real "streaming · N lines · K KB"
    /// status on long-running cells; the cell falls back to an
    /// indeterminate animation when this event never arrives (non-
    /// streaming tools like `read_file` / `list_dir`).
    ToolOutput {
        name: String,
        lines: u64,
        bytes: u64,
    },
    AgentLive(astra_turn_core::agent_live_event::AgentLiveEvent),
    AgentLiveBatch(Vec<astra_turn_core::agent_live_event::AgentLiveEvent>),
    AgentLiveGap(astra_turn_core::agent_live_event::AgentLiveGap),
    AgentCommunication(astra_turn_types::AgentCommunicationEvent),

    /// The runtime ended the turn with a typed interruption after emitting
    /// partial assistant output. The reducer commits that output first, then
    /// renders this safe lifecycle notice as a separate system cell.
    RunInterrupted(String),

    /// Turn ended cleanly; ChatWidget should emit a summary cell.
    TurnComplete(Box<TurnStats>),

    /// Turn ended with an error. Error text gets humanised by
    /// `SystemCell::error` before storage.
    TurnError(String),
    /// System-level warning (not necessarily turn-scoped). Rendered as `SystemCell::warning` in scrollback.
    SystemWarning(String),
    /// System-level informational message. Rendered as `SystemCell::info` in scrollback.
    SystemInfo(String),
    ExplainAnalyze(astra_turn_types::ExplainAnalyzeEventV1),
    ExplainAnalyzeRecovery {
        run_id: String,
        events: Vec<astra_turn_types::ExplainAnalyzeEventV1>,
        complete: bool,
    },
    ExplainAnalyzeSnapshot {
        events: Vec<astra_turn_types::ExplainAnalyzeEventV1>,
        delivery_degraded: bool,
    },
    ExplainAnalyzeGap,
    VerdictReport(Vec<crate::VerdictEvent>),
    /// Structured compaction event — renders as a system info cell
    /// so the user sees live context-health feedback in scrollback.
    Compaction(CompactionEvent),
}

/// Per-turn metrics the outer loop collects and hands to
/// `TurnComplete` for the summary band. Boxed in the event enum
/// so the enum stays small (clippy::large_enum_variant guard).
#[derive(Debug, Clone, Default)]
pub(crate) struct TurnStats {
    pub elapsed_ms: Option<u64>,
    pub ttft_ms: Option<u64>,
    /// Structured primary-provider metrics carried for diagnostics/replay and
    /// rendered compactly in the default completion marker.
    pub tokens_in: Option<u64>,
    pub tokens_out: Option<u64>,
    /// Cached input, separate from fresh `tokens_in`; `None` means unreported.
    pub cache_read_tokens: Option<u64>,
    pub cache_creation_tokens: Option<u64>,
    pub model_name: Option<String>,
    pub auxiliary_summary: Option<String>,
    pub measured_input_tokens: Option<u64>,
    pub usage_partial: bool,
    pub tools: u32,
    pub cumulative_tokens: Option<u64>,
    pub cumulative_cost_usd: Option<f64>,
}

/// Single source of truth for the chat-view scrollback.
///
/// `history` holds **committed** cells (finalised, persistable,
/// immutable). `active_cell` holds the **live** non-Task cell
/// (assistant streaming, reasoning, single-tool execution) — these
/// are mutually exclusive within a turn so one slot suffices.
///
#[derive(Clone, Copy)]
struct PendingAgentControl {
    from: AgentRunState,
    action: astra_thin_client::SessionRunAction,
    request_id: uuid::Uuid,
}

struct AgentRunProjection {
    kind: AgentRunKind,
    detail: Box<TaskCell>,
    label_kind: AgentRunLabelKind,
    state: AgentRunState,
    unconfirmed_notice_shown: bool,
    state_observed_at: std::time::Instant,
    terminal_at: Option<std::time::Instant>,
    reported_tool_calls: usize,
    reported_child_agents: usize,
    messages_sent: usize,
    messages_received: usize,
    run_id: Option<String>,
    parent_run_id: Option<String>,
    depth: u32,
    metadata_source: Option<AgentProjectionSource>,
    runtime_facts: astra_thin_client::SessionRunRuntimeFacts,
    runtime_sources: RuntimeFactSources,
    control_target: Option<crate::tui::agent_run_projection::AgentControlTarget>,
    available_actions: Vec<astra_thin_client::SessionRunAction>,
    control_source: Option<AgentProjectionSource>,
    transcript_target: Option<crate::tui::agent_run_projection::AgentTranscriptTarget>,
    transcript_source: Option<AgentProjectionSource>,
    durable_event_high_watermark: Option<i64>,
    pending_control: Option<PendingAgentControl>,
    /// Latest structured reason why this run needs attention. This is a
    /// projection field, never a prompt-facing transcript substitute: the
    /// full event remains in the run transcript with its stable identity.
    attention_summary: Option<String>,
    live_transcript_events:
        std::collections::VecDeque<astra_turn_core::agent_live_event::AgentLiveEvent>,
    live_transcript_bytes: usize,
    live_transcript_dropped: u64,
}

/// Display evidence is independent of lifecycle authority: a durable profile
/// name must not replace the description of the work that profile is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum AgentRunLabelKind {
    RoutingFallback,
    BindingName,
    TaskDescription,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct RuntimeFactSources {
    runtime_profile: Option<AgentProjectionSource>,
    offering_id: Option<AgentProjectionSource>,
    model_name: Option<AgentProjectionSource>,
    agent_binding_id: Option<AgentProjectionSource>,
    agent_binding_name: Option<AgentProjectionSource>,
    agent_binding_schema_version: Option<AgentProjectionSource>,
    background: Option<AgentProjectionSource>,
    permission: Option<AgentProjectionSource>,
}

impl AgentRunProjection {
    fn new(id: String, label: String, label_kind: AgentRunLabelKind, state: AgentRunState) -> Self {
        let fallback = agent_display_name(&id, None);
        let mut projection = Self {
            kind: AgentRunKind::Agent,
            detail: Box::new(TaskCell::new_running(id, fallback)),
            label_kind: AgentRunLabelKind::RoutingFallback,
            state,
            unconfirmed_notice_shown: false,
            state_observed_at: std::time::Instant::now(),
            terminal_at: None,
            reported_tool_calls: 0,
            reported_child_agents: 0,
            messages_sent: 0,
            messages_received: 0,
            run_id: None,
            parent_run_id: None,
            depth: 1,
            metadata_source: None,
            runtime_facts: Default::default(),
            runtime_sources: Default::default(),
            control_target: None,
            available_actions: Vec::new(),
            control_source: None,
            transcript_target: None,
            transcript_source: None,
            durable_event_high_watermark: None,
            pending_control: None,
            attention_summary: None,
            live_transcript_events: std::collections::VecDeque::new(),
            live_transcript_bytes: 0,
            live_transcript_dropped: 0,
        };
        projection.set_label(label, label_kind);
        projection.sync_detail_status();
        projection
    }

    fn set_label(&mut self, label: String, kind: AgentRunLabelKind) {
        if !label.trim().is_empty() && kind >= self.label_kind {
            self.detail.description = label;
            self.label_kind = kind;
        }
    }

    fn set_state(&mut self, state: AgentRunState) -> bool {
        if state.source != AgentProjectionSource::LocalIntent
            && matches!(
                self.state.status,
                AgentRunStatus::Pausing | AgentRunStatus::Resuming | AgentRunStatus::Cancelling
            )
            && let Some(pending) = self.pending_control
        {
            if state.status == pending.from.status {
                // A poll that still reports the pre-request state is older
                // than the pending local control operation. Keep the overlay
                // until an authoritative transition or rejection arrives.
                return false;
            }
        }
        if !should_accept_agent_state(self.state, state) {
            return false;
        }
        if state.source != AgentProjectionSource::LocalIntent {
            self.pending_control = None;
        }
        let lifecycle_changed = self.state.status != state.status;
        self.state = state;
        if lifecycle_changed {
            // A lifecycle receipt with no result is not an instruction to
            // discard the output accumulated by the live stream. Keep that
            // evidence while replacing the current error below; status-only
            // attention text is stored separately in `attention_summary`.
            self.detail.error = None;
        }
        if !matches!(
            state.status,
            AgentRunStatus::Waiting | AgentRunStatus::Paused
        ) {
            self.attention_summary = None;
        }
        self.state_observed_at = std::time::Instant::now();
        if state.status.is_terminal() {
            self.terminal_at.get_or_insert(self.state_observed_at);
        } else {
            self.terminal_at = None;
        }
        self.sync_detail_status();
        true
    }

    fn set_attention_summary(&mut self, summary: Option<String>) {
        self.attention_summary = summary.filter(|summary| !summary.trim().is_empty());
    }

    fn record_live_transcript_event(
        &mut self,
        event: &astra_turn_core::agent_live_event::AgentLiveEvent,
    ) {
        const MAX_LIVE_TRANSCRIPT_BYTES: usize = 512 * 1024;
        use astra_turn_core::agent_live_event::AgentLiveEventKind;

        let appended = match (
            self.live_transcript_events
                .back_mut()
                .map(|event| &mut event.kind),
            &event.kind,
        ) {
            (
                Some(AgentLiveEventKind::OutputDelta {
                    model_item_id: previous_id,
                    text: previous,
                }),
                AgentLiveEventKind::OutputDelta {
                    model_item_id: next_id,
                    text: next,
                },
            )
            | (
                Some(AgentLiveEventKind::ThinkingDelta {
                    model_item_id: previous_id,
                    text: previous,
                }),
                AgentLiveEventKind::ThinkingDelta {
                    model_item_id: next_id,
                    text: next,
                },
            ) if previous_id == next_id => {
                previous.push_str(next);
                self.live_transcript_bytes = self.live_transcript_bytes.saturating_add(next.len());
                true
            }
            _ => false,
        };
        if !appended {
            let bytes = agent_live_event_payload_bytes(event);
            self.live_transcript_events.push_back(event.clone());
            self.live_transcript_bytes = self.live_transcript_bytes.saturating_add(bytes);
        }
        while self.live_transcript_bytes > MAX_LIVE_TRANSCRIPT_BYTES {
            let Some(evicted) = self.live_transcript_events.pop_front() else {
                break;
            };
            self.live_transcript_bytes = self
                .live_transcript_bytes
                .saturating_sub(agent_live_event_payload_bytes(&evicted));
            self.live_transcript_dropped = self.live_transcript_dropped.saturating_add(1);
        }
    }

    fn set_controls(
        &mut self,
        source: AgentProjectionSource,
        target: crate::tui::agent_run_projection::AgentControlTarget,
        available_actions: Vec<astra_thin_client::SessionRunAction>,
    ) {
        if self.control_source.is_some_and(|current| {
            agent_projection_source_rank(current) > agent_projection_source_rank(source)
        }) {
            return;
        }
        self.control_source = Some(source);
        self.control_target = Some(target);
        self.available_actions = available_actions;
    }

    fn set_transcript_target(
        &mut self,
        source: AgentProjectionSource,
        target: crate::tui::agent_run_projection::AgentTranscriptTarget,
    ) {
        if self.transcript_source.is_some_and(|current| {
            agent_projection_source_rank(current) > agent_projection_source_rank(source)
        }) {
            return;
        }
        self.transcript_source = Some(source);
        self.transcript_target = Some(target);
    }

    #[allow(clippy::too_many_arguments)]
    fn set_runtime_metadata(
        &mut self,
        source: AgentProjectionSource,
        kind: AgentRunKind,
        run_id: String,
        parent_run_id: Option<String>,
        depth: u32,
        child_agents: usize,
    ) {
        if self.metadata_source.is_some_and(|current| {
            agent_projection_source_rank(current) > agent_projection_source_rank(source)
        }) {
            // A lower-confidence source must not replace durable/local
            // metadata, but a typed live event still carries the immutable
            // execution identity. Preserve that identity if the earlier
            // snapshot omitted it; otherwise the transcript cannot be opened.
            if self.run_id.is_none() {
                self.run_id = Some(run_id);
            }
            return;
        }
        self.metadata_source = Some(source);
        self.kind = kind;
        self.run_id = Some(run_id);
        self.parent_run_id = parent_run_id;
        self.depth = depth;
        self.reported_child_agents = child_agents;
    }

    fn set_runtime_facts(
        &mut self,
        source: AgentProjectionSource,
        mut facts: astra_thin_client::SessionRunRuntimeFacts,
    ) {
        fn accepts(
            current: Option<AgentProjectionSource>,
            incoming: AgentProjectionSource,
        ) -> bool {
            current.is_none_or(|current| {
                agent_projection_source_rank(incoming) >= agent_projection_source_rank(current)
            })
        }

        macro_rules! merge_fact {
            ($field:ident) => {
                if facts.$field.is_some() && accepts(self.runtime_sources.$field, source) {
                    self.runtime_facts.$field = facts.$field.take();
                    self.runtime_sources.$field = Some(source);
                }
            };
        }
        merge_fact!(runtime_profile);
        merge_fact!(offering_id);
        merge_fact!(model_name);
        merge_fact!(agent_binding_id);
        merge_fact!(agent_binding_name);
        merge_fact!(agent_binding_schema_version);
        merge_fact!(background);
        merge_fact!(permission);
    }

    fn activity_counts(
        &self,
        durable_snapshot_truncated: bool,
    ) -> crate::tui::agent_run_projection::AgentActivityCounts {
        crate::tui::agent_run_projection::AgentActivityCounts {
            tool_calls: self.detail.children.len(),
            reported_tool_calls: (self.reported_tool_calls > 0).then_some(self.reported_tool_calls),
            child_agents: self.reported_child_agents,
            messages_sent: self.messages_sent,
            messages_received: self.messages_received,
            child_agents_partial: durable_snapshot_truncated
                && self.metadata_source == Some(AgentProjectionSource::DurableServer),
        }
    }

    fn begin_control(&mut self, action: astra_thin_client::SessionRunAction) -> Option<uuid::Uuid> {
        if !self.state.is_actionable_active() || !self.available_control_actions().contains(&action)
        {
            return None;
        }
        let from = self.state;
        let status = match action {
            astra_thin_client::SessionRunAction::Pause => AgentRunStatus::Pausing,
            astra_thin_client::SessionRunAction::Resume
            | astra_thin_client::SessionRunAction::ContinueSession => AgentRunStatus::Resuming,
            astra_thin_client::SessionRunAction::Cancel => AgentRunStatus::Cancelling,
        };
        if !self.set_state(AgentRunState::local_intent(status)) {
            return None;
        }
        let request_id = uuid::Uuid::new_v4();
        self.pending_control = Some(PendingAgentControl {
            from,
            action,
            request_id,
        });
        Some(request_id)
    }

    fn available_control_actions(&self) -> &[astra_thin_client::SessionRunAction] {
        if self.pending_control.is_some() {
            &[]
        } else {
            &self.available_actions
        }
    }

    fn reject_control(&mut self) -> bool {
        let Some(pending) = self.pending_control.take() else {
            return false;
        };
        let mut previous = pending.from;
        if previous.status.is_active() {
            previous.confidence = AgentProjectionConfidence::Stale;
        }
        self.state = previous;
        self.state_observed_at = std::time::Instant::now();
        self.sync_detail_status();
        true
    }

    fn mark_unconfirmed_if_active(&mut self) {
        if matches!(
            self.state.source,
            AgentProjectionSource::LiveStream | AgentProjectionSource::LocalIntent
        ) && self.state.mark_unconfirmed_if_active()
        {
            // Losing confidence does not produce a new lifecycle observation.
            self.unconfirmed_notice_shown = false;
            self.sync_detail_status();
        }
    }

    fn mark_stale_if_active(&mut self) {
        if self.state.mark_stale_if_active() {
            self.state_observed_at = std::time::Instant::now();
            self.sync_detail_status();
        }
    }

    fn sync_detail_status(&mut self) {
        use crate::tui::history_cell::task::TaskStatus;

        self.detail.status = if self.state.status.is_active()
            && matches!(
                self.state.confidence,
                AgentProjectionConfidence::Stale | AgentProjectionConfidence::Unconfirmed
            ) {
            if self.detail.duration_ms.is_none() {
                self.detail.duration_ms = Some(self.detail.started_at.elapsed().as_millis() as u64);
            }
            TaskStatus::Unconfirmed
        } else {
            match self.state.status {
                AgentRunStatus::Starting
                | AgentRunStatus::Running
                | AgentRunStatus::Pausing
                | AgentRunStatus::Resuming
                | AgentRunStatus::Cancelling => {
                    self.detail.completed_at = None;
                    self.detail.duration_ms = None;
                    TaskStatus::Running
                }
                AgentRunStatus::Waiting | AgentRunStatus::Paused => {
                    self.detail.completed_at = None;
                    self.detail.duration_ms = None;
                    TaskStatus::Waiting
                }
                AgentRunStatus::Completed | AgentRunStatus::Delegated => TaskStatus::Completed,
                AgentRunStatus::Interrupted => TaskStatus::Interrupted,
                AgentRunStatus::Failed => TaskStatus::Failed,
                AgentRunStatus::Cancelled => TaskStatus::Cancelled,
            }
        };
    }
}

fn should_accept_agent_state(current: AgentRunState, incoming: AgentRunState) -> bool {
    let current_rank = current.source_rank();
    let incoming_rank = incoming.source_rank();

    // A fresh owning source can temporarily take over a stale projection even
    // when the durable server normally has the higher authority rank.
    if current.confidence == AgentProjectionConfidence::Stale
        && incoming.confidence == AgentProjectionConfidence::Confirmed
        && current.status == incoming.status
    {
        return true;
    }

    // Repeated lower-authority observations must not erase a confirmation.
    if current.status == incoming.status && incoming_rank < current_rank {
        return false;
    }
    if current.status.is_terminal() {
        // Confirmed terminal facts are monotonic for one immutable run id.
        // An observed live terminal may still be corrected by an owning
        // runtime before durable settlement (for example an interrupted live
        // stream that the local runtime proves is still running).
        return if incoming.status.is_terminal() {
            incoming_rank >= current_rank
        } else {
            current.confidence != AgentProjectionConfidence::Confirmed
                && incoming.confidence == AgentProjectionConfidence::Confirmed
        };
    }

    // A newer terminal stream event is useful immediately even before the
    // next runtime snapshot confirms it. Active-to-active observations are
    // also allowed to reflect newer work/wait/cancel activity.
    true
}

fn agent_projection_source_rank(source: AgentProjectionSource) -> u8 {
    AgentRunState {
        status: AgentRunStatus::Running,
        confidence: AgentProjectionConfidence::Observed,
        source,
    }
    .source_rank()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AgentControlAction {
    Spawn,
    GetResult,
}

impl AgentControlAction {
    fn from_wire(value: &str) -> Option<Self> {
        match value {
            "spawn" => Some(Self::Spawn),
            "get_result" => Some(Self::GetResult),
            _ => None,
        }
    }
}

struct AgentControlBinding {
    run_key: String,
    action: AgentControlAction,
}

#[derive(PartialEq, Eq)]
struct AgentRunSignature {
    kind: AgentRunKind,
    id: String,
    state: AgentRunState,
    description: String,
    label_kind: AgentRunLabelKind,
    reported_tool_calls: usize,
    reported_child_agents: usize,
    messages_sent: usize,
    messages_received: usize,
    run_id: Option<String>,
    parent_run_id: Option<String>,
    depth: u32,
    metadata_source: Option<AgentProjectionSource>,
    runtime_facts: astra_thin_client::SessionRunRuntimeFacts,
    runtime_sources: RuntimeFactSources,
    output: Option<(usize, u64)>,
    error: Option<(usize, u64)>,
    fanout: Option<crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership>,
    control_target: Option<crate::tui::agent_run_projection::AgentControlTarget>,
    transcript_target: Option<crate::tui::agent_run_projection::AgentTranscriptTarget>,
    available_actions: Vec<astra_thin_client::SessionRunAction>,
    durable_event_high_watermark: Option<i64>,
    attention: Option<(usize, u64)>,
}

fn agent_text_fingerprint(value: Option<&str>) -> Option<(usize, u64)> {
    use std::hash::{Hash, Hasher};

    value.map(|value| {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        value.hash(&mut hasher);
        (value.len(), hasher.finish())
    })
}

#[derive(Default)]
struct AgentRunRegistry {
    runs: std::collections::HashMap<String, AgentRunProjection>,
    order: Vec<String>,
    fanout_membership: std::collections::HashMap<
        String,
        crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership,
    >,
    /// Structured control-call identity. Generic tool descriptions are never
    /// parsed to recover either the action or run identity.
    control_bindings: std::collections::HashMap<String, AgentControlBinding>,
    /// A bounded durable snapshot proves the included rows, but it cannot
    /// prove that absent runs or child counts are complete.
    durable_snapshot_truncated: bool,
    /// Avoid replaying the same read when only its freshness changes.
    durable_snapshot_started_at: Option<std::time::Instant>,
    server_truth_state: crate::tui::server_agent_observer::ServerAgentTruthState,
}

impl AgentRunRegistry {
    fn prune_terminal_history(&mut self, max_recent_terminal: usize) {
        let mut keep = self
            .order
            .iter()
            .filter(|key| {
                self.runs
                    .get(*key)
                    .is_some_and(|projection| projection.state.status.is_active())
            })
            .cloned()
            .collect::<std::collections::HashSet<_>>();
        keep.extend(
            self.order
                .iter()
                .rev()
                .filter(|key| {
                    self.runs
                        .get(*key)
                        .is_some_and(|projection| projection.state.status.is_terminal())
                })
                .take(max_recent_terminal)
                .cloned(),
        );

        // Preserve ancestors of retained rows so the workbench tree never
        // turns recent grandchildren into unexplained roots.
        loop {
            let parents = keep
                .iter()
                .filter_map(|key| self.runs.get(key))
                .filter_map(|projection| projection.parent_run_id.as_deref())
                .filter_map(|parent_run_id| self.key_for_run_id(parent_run_id))
                .map(str::to_owned)
                .collect::<Vec<_>>();
            let before = keep.len();
            keep.extend(parents);
            if keep.len() == before {
                break;
            }
        }

        let evicted = self
            .order
            .iter()
            .filter(|key| !keep.contains(*key))
            .cloned()
            .collect::<Vec<_>>();
        for key in evicted {
            self.remove(&key);
        }
    }

    fn ids(&self) -> Vec<String> {
        self.order
            .iter()
            .filter(|key| {
                self.runs
                    .get(*key)
                    .is_some_and(|run| run.kind == AgentRunKind::Agent)
            })
            .cloned()
            .collect()
    }

    /// The compact status strip represents one current work surface, not the
    /// session archive. Prefer the newest live fanout and include its settled
    /// siblings; when no fanout is live, briefly retain only the newest group.
    fn status_strip_ids(&self) -> Vec<String> {
        let live_group = self.order.iter().rev().find_map(|id| {
            self.runs
                .get(id)
                .filter(|projection| {
                    projection.kind == AgentRunKind::Agent && projection.state.status.is_active()
                })
                .and_then(|_| self.fanout_membership.get(id))
                .map(|fanout| fanout.group_id.as_str())
        });
        if let Some(group_id) = live_group {
            return self
                .order
                .iter()
                .filter(|id| {
                    self.fanout_membership
                        .get(*id)
                        .is_some_and(|fanout| fanout.group_id == group_id)
                })
                .cloned()
                .collect();
        }

        let standalone_live = self
            .order
            .iter()
            .filter(|id| {
                self.runs.get(*id).is_some_and(|projection| {
                    projection.kind == AgentRunKind::Agent && projection.state.status.is_active()
                }) && !self.fanout_membership.contains_key(*id)
            })
            .cloned()
            .collect::<Vec<_>>();
        if !standalone_live.is_empty() {
            return standalone_live;
        }

        let newest_group = self
            .order
            .iter()
            .rev()
            .find_map(|id| self.fanout_membership.get(id))
            .map(|fanout| fanout.group_id.as_str());
        match newest_group {
            Some(group_id) => self
                .order
                .iter()
                .filter(|id| {
                    self.fanout_membership
                        .get(*id)
                        .is_some_and(|fanout| fanout.group_id == group_id)
                })
                .cloned()
                .collect(),
            None => self
                .order
                .iter()
                .rev()
                .find(|key| {
                    self.runs
                        .get(*key)
                        .is_some_and(|run| run.kind == AgentRunKind::Agent)
                })
                .cloned()
                .into_iter()
                .collect(),
        }
    }

    fn get(&self, id: &str) -> Option<&AgentRunProjection> {
        self.runs.get(id)
    }

    fn get_mut(&mut self, id: &str) -> Option<&mut AgentRunProjection> {
        self.runs.get_mut(id)
    }

    fn record_communication(&mut self, event: &astra_turn_types::AgentCommunicationEvent) -> bool {
        let key = self
            .order
            .iter()
            .find(|key| {
                self.runs.get(*key).is_some_and(|projection| {
                    projection.run_id.as_deref() == Some(event.observed_by.run_id.as_str())
                })
            })
            .cloned()
            .or_else(|| {
                self.runs
                    .contains_key(&event.observed_by.agent_id)
                    .then(|| event.observed_by.agent_id.clone())
            });
        let Some(projection) = key.and_then(|key| self.runs.get_mut(&key)) else {
            return false;
        };
        match event.direction {
            astra_turn_types::AgentCommunicationDirection::Sent => {
                projection.messages_sent = projection.messages_sent.saturating_add(1);
            }
            astra_turn_types::AgentCommunicationDirection::Received => {
                projection.messages_received = projection.messages_received.saturating_add(1);
            }
        }
        true
    }

    fn fanout_membership(
        &self,
        id: &str,
    ) -> Option<&crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership> {
        self.fanout_membership.get(id)
    }

    fn set_fanout_membership(
        &mut self,
        id: &str,
        fanout: Option<crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership>,
    ) {
        if let Some(fanout) = fanout {
            self.fanout_membership.insert(id.to_string(), fanout);
        }
    }

    fn reconcile_fanout_membership(
        &mut self,
        id: &str,
        fanout: Option<crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership>,
    ) {
        match fanout {
            Some(fanout) => {
                self.fanout_membership.insert(id.to_string(), fanout);
            }
            None => {
                self.fanout_membership.remove(id);
            }
        }
    }

    fn contains_key(&self, id: &str) -> bool {
        self.runs.contains_key(id)
    }

    /// Fetch the registry key bound to `tool_use_id`, if any.
    fn key_for_tool_use(&self, tool_use_id: &str) -> Option<&str> {
        self.control_bindings
            .get(tool_use_id)
            .map(|binding| binding.run_key.as_str())
    }

    /// A profile can own several concurrent or retried executions. Live
    /// streams therefore resolve by their immutable execution id, never by
    /// their display/profile id.
    fn key_for_run_id(&self, run_id: &str) -> Option<&str> {
        self.order.iter().find_map(|key| {
            self.runs
                .get(key)
                .is_some_and(|projection| projection.run_id.as_deref() == Some(run_id))
                .then_some(key.as_str())
        })
    }

    fn key_for_live_event(&self, agent_id: &str, run_id: &str) -> String {
        if let Some(key) = self.key_for_run_id(run_id) {
            return key.to_owned();
        }

        // Preserve an established local key when it is already bound to this
        // run. A second execution of the same profile gets its own run key,
        // rather than overwriting the first projection.
        match self.runs.get(agent_id) {
            None => agent_id.to_owned(),
            Some(projection)
                if projection.run_id.is_none() || projection.run_id.as_deref() == Some(run_id) =>
            {
                agent_id.to_owned()
            }
            Some(_) => run_id.to_owned(),
        }
    }

    /// A spawn receipt can arrive after the server has already projected the
    /// same run. Keep its existing row and bind the agent identity to it.
    fn reconcile_agent_identity(&mut self, agent_id: &str, run_id: &str) -> String {
        if self
            .runs
            .get(agent_id)
            .is_some_and(|projection| projection.run_id.as_deref() == Some(run_id))
        {
            return agent_id.to_owned();
        }
        let key = self.key_for_live_event(agent_id, run_id);
        if key == agent_id {
            return key;
        }
        if !self.can_bind_run(agent_id, run_id) {
            return key;
        }
        // Merge an identity-only row into the canonical run first, so the
        // latter's live transcript and pending controls survive the rename.
        self.rename(agent_id, key.clone());
        self.rename(&key, agent_id.to_owned());
        agent_id.to_owned()
    }

    fn can_bind_run(&self, key: &str, run_id: &str) -> bool {
        self.runs
            .get(key)
            .and_then(|projection| projection.run_id.as_deref())
            .is_none_or(|existing| existing == run_id)
    }

    fn key_for_control_target<'a>(
        &'a self,
        key: &'a str,
        target: &crate::tui::agent_run_projection::AgentControlTarget,
    ) -> Option<&'a str> {
        match target {
            crate::tui::agent_run_projection::AgentControlTarget::DurableRun { run_id } => {
                self.key_for_run_id(run_id)
            }
            crate::tui::agent_run_projection::AgentControlTarget::LocalAgent { .. } => {
                self.runs.contains_key(key).then_some(key)
            }
        }
    }

    fn action_for_tool_use(&self, tool_use_id: &str) -> Option<AgentControlAction> {
        self.control_bindings
            .get(tool_use_id)
            .map(|binding| binding.action)
    }

    fn spawn_tool_use_for_key(&self, key: &str) -> Option<String> {
        self.control_bindings
            .iter()
            .find(|(_, binding)| {
                binding.run_key == key && binding.action == AgentControlAction::Spawn
            })
            .map(|(tool_use_id, _)| tool_use_id.clone())
    }

    fn ensure_for_tool_use(
        &mut self,
        id: String,
        label: String,
        label_kind: AgentRunLabelKind,
        state: AgentRunState,
        tool_use_id: &str,
        action: AgentControlAction,
    ) {
        self.ensure(id.clone(), label, label_kind, state);
        self.bind_tool_use(tool_use_id, id, action);
    }

    fn bind_tool_use(&mut self, tool_use_id: &str, id: String, action: AgentControlAction) {
        self.control_bindings
            .entry(tool_use_id.to_string())
            .or_insert(AgentControlBinding {
                run_key: id,
                action,
            });
    }

    fn ensure(
        &mut self,
        id: String,
        label: String,
        label_kind: AgentRunLabelKind,
        state: AgentRunState,
    ) -> bool {
        let (projection, inserted) = self.ensure_labeled(id, label, label_kind, state);
        inserted || projection.set_state(state)
    }

    // Only an inserted row gets the initial state. Existing rows can accept
    // identity and display metadata independently of their lifecycle.
    fn ensure_labeled(
        &mut self,
        id: String,
        label: String,
        label_kind: AgentRunLabelKind,
        initial_state: AgentRunState,
    ) -> (&mut AgentRunProjection, bool) {
        use std::collections::hash_map::Entry;

        match self.runs.entry(id) {
            Entry::Occupied(entry) => {
                let projection = entry.into_mut();
                projection.set_label(label, label_kind);
                (projection, false)
            }
            Entry::Vacant(entry) => {
                let id = entry.key().clone();
                self.order.push(id.clone());
                let projection = AgentRunProjection::new(id, label, label_kind, initial_state);
                (entry.insert(projection), true)
            }
        }
    }

    fn rename(&mut self, old: &str, new: String) {
        if old == new || !self.runs.contains_key(old) {
            return;
        }
        if let Some(projection) = self.runs.remove(old) {
            if let Some(existing) = self.runs.get_mut(&new) {
                merge_agent_projections(existing, projection);
            } else {
                self.runs.insert(new.clone(), projection);
            }
        }
        if let Some(fanout) = self.fanout_membership.remove(old) {
            self.fanout_membership.entry(new.clone()).or_insert(fanout);
        }
        for id in &mut self.order {
            if id == old {
                *id = new.clone();
            }
        }
        let mut seen = std::collections::HashSet::new();
        self.order.retain(|id| seen.insert(id.clone()));
        // Re-point any tool_use_id bindings from `old` to `new` so
        // follow-up events still resolve.
        for binding in self.control_bindings.values_mut() {
            if binding.run_key == old {
                binding.run_key = new.clone();
            }
        }
    }

    fn remove(&mut self, id: &str) {
        self.runs.remove(id);
        self.order.retain(|candidate| candidate != id);
        self.fanout_membership.remove(id);
        self.control_bindings
            .retain(|_, binding| binding.run_key != id);
    }

    fn mark_active_unconfirmed(&mut self) {
        for projection in self.runs.values_mut() {
            projection.mark_unconfirmed_if_active();
        }
    }

    // A gap can be the first observation of a run. One notice covers every
    // uncertain live child, including those already unconfirmed at failure.
    fn take_unconfirmed_notice(&mut self) -> bool {
        let mut needed = false;
        for run in self.runs.values_mut() {
            if !run.unconfirmed_notice_shown
                && run.state.status.is_active()
                && run.state.confidence == AgentProjectionConfidence::Unconfirmed
                && matches!(
                    run.state.source,
                    AgentProjectionSource::LiveStream | AgentProjectionSource::LocalIntent
                )
            {
                run.unconfirmed_notice_shown = true;
                needed = true;
            }
        }
        needed
    }

    fn signature(
        &self,
    ) -> (
        Vec<AgentRunSignature>,
        bool,
        crate::tui::server_agent_observer::ServerAgentTruthState,
    ) {
        (
            self.order
                .iter()
                .filter_map(|id| {
                    self.runs.get(id).map(|projection| AgentRunSignature {
                        kind: projection.kind,
                        id: id.clone(),
                        state: projection.state,
                        description: projection.detail.description.clone(),
                        label_kind: projection.label_kind,
                        reported_tool_calls: projection.reported_tool_calls,
                        reported_child_agents: projection.reported_child_agents,
                        messages_sent: projection.messages_sent,
                        messages_received: projection.messages_received,
                        run_id: projection.run_id.clone(),
                        parent_run_id: projection.parent_run_id.clone(),
                        depth: projection.depth,
                        metadata_source: projection.metadata_source,
                        runtime_facts: projection.runtime_facts.clone(),
                        runtime_sources: projection.runtime_sources,
                        output: agent_text_fingerprint(projection.detail.output_summary.as_deref()),
                        error: agent_text_fingerprint(projection.detail.error.as_deref()),
                        fanout: self.fanout_membership.get(id).cloned(),
                        control_target: projection.control_target.clone(),
                        transcript_target: projection.transcript_target,
                        available_actions: projection.available_control_actions().to_vec(),
                        durable_event_high_watermark: projection.durable_event_high_watermark,
                        attention: agent_text_fingerprint(projection.attention_summary.as_deref()),
                    })
                })
                .collect(),
            self.durable_snapshot_truncated,
            self.server_truth_state,
        )
    }
}

fn merge_agent_projections(target: &mut AgentRunProjection, source: AgentRunProjection) {
    target.unconfirmed_notice_shown |= source.unconfirmed_notice_shown;
    target.set_label(source.detail.description.clone(), source.label_kind);
    let source_state = source.state;
    let source_state_observed_at = source.state_observed_at;
    let source_terminal_at = source.terminal_at;
    let source_reported_tool_calls = source.reported_tool_calls;
    let source_reported_child_agents = source.reported_child_agents;
    let source_messages_sent = source.messages_sent;
    let source_messages_received = source.messages_received;
    let source_run_id = source.run_id.clone();
    let source_parent_run_id = source.parent_run_id.clone();
    let source_depth = source.depth;
    let source_metadata_source = source.metadata_source;
    let source_runtime_facts = source.runtime_facts;
    let source_runtime_sources = source.runtime_sources;
    let source_control_target = source.control_target;
    let source_available_actions = source.available_actions;
    let source_control_source = source.control_source;
    let source_transcript_target = source.transcript_target;
    let source_transcript_source = source.transcript_source;
    let source_durable_event_high_watermark = source.durable_event_high_watermark;
    let source_attention_summary = source.attention_summary;
    let source_is_stronger = source_state.source_rank() > target.state.source_rank()
        || (!target.state.status.is_terminal() && source_state.status.is_terminal())
        || (matches!(
            target.state.confidence,
            AgentProjectionConfidence::Unconfirmed
        ) && !matches!(
            source_state.confidence,
            AgentProjectionConfidence::Unconfirmed
        ));
    let accept_lifecycle = should_accept_agent_state(target.state, source_state)
        && (source_is_stronger || source_state_observed_at > target.state_observed_at);
    let accept_content = accept_lifecycle || target.state.status == source_state.status;
    merge_agent_task_cells(
        target.detail.as_mut(),
        *source.detail,
        accept_lifecycle,
        accept_content,
    );
    target.reported_tool_calls = target.reported_tool_calls.max(source_reported_tool_calls);
    target.messages_sent = target.messages_sent.max(source_messages_sent);
    target.messages_received = target.messages_received.max(source_messages_received);

    if let (Some(metadata_source), Some(run_id)) = (source_metadata_source, source_run_id) {
        target.set_runtime_metadata(
            metadata_source,
            source.kind,
            run_id,
            source_parent_run_id,
            source_depth,
            source_reported_child_agents,
        );
    }
    macro_rules! merge_runtime_fact_from_projection {
        ($field:ident) => {
            if let Some(runtime_source) = source_runtime_sources.$field {
                let mut facts = astra_thin_client::SessionRunRuntimeFacts::default();
                facts.$field = source_runtime_facts.$field.clone();
                target.set_runtime_facts(runtime_source, facts);
            }
        };
    }
    merge_runtime_fact_from_projection!(runtime_profile);
    merge_runtime_fact_from_projection!(offering_id);
    merge_runtime_fact_from_projection!(model_name);
    merge_runtime_fact_from_projection!(agent_binding_id);
    merge_runtime_fact_from_projection!(agent_binding_name);
    merge_runtime_fact_from_projection!(agent_binding_schema_version);
    merge_runtime_fact_from_projection!(background);
    merge_runtime_fact_from_projection!(permission);

    if let (Some(control_source), Some(control_target)) =
        (source_control_source, source_control_target)
    {
        target.set_controls(control_source, control_target, source_available_actions);
    }
    if let (Some(transcript_source), Some(transcript_target)) =
        (source_transcript_source, source_transcript_target)
    {
        target.set_transcript_target(transcript_source, transcript_target);
    }
    target.durable_event_high_watermark = target
        .durable_event_high_watermark
        .max(source_durable_event_high_watermark);

    if accept_lifecycle {
        target.state = source_state;
        target.state_observed_at = source_state_observed_at;
        target.terminal_at = source_terminal_at;
    }
    if accept_content {
        target.attention_summary = source_attention_summary;
    }
    target.sync_detail_status();
}

fn merge_agent_task_cells(
    target: &mut TaskCell,
    source: crate::tui::history_cell::task::TaskCell,
    accept_lifecycle: bool,
    accept_content: bool,
) {
    use crate::tui::history_cell::task::ChildStatus;

    let crate::tui::history_cell::task::TaskCell {
        tool_use_id: _,
        description: _,
        status,
        started_at,
        completed_at,
        duration_ms,
        output_summary,
        children,
        error,
        ctrl_b_background_hint,
    } = source;
    let lifecycle_changed = target.status != status;

    if started_at < target.started_at {
        target.started_at = started_at;
    }
    if accept_lifecycle && lifecycle_changed {
        // A newer lifecycle snapshot supersedes status-scoped error detail.
        // Do not touch output_summary here: it may be the only copy of live
        // output when the snapshot carries no result text.
        target.error = None;
    }
    if accept_content && let Some(error) = error {
        target.error.get_or_insert(error);
    }
    target.ctrl_b_background_hint |= ctrl_b_background_hint;
    if accept_content
        && target
            .output_summary
            .as_ref()
            .map(|summary| summary.trim().is_empty())
            .unwrap_or(true)
    {
        if let Some(summary) = output_summary.filter(|summary| !summary.trim().is_empty()) {
            target.output_summary = Some(summary);
        }
    }
    for child in children {
        if let Some(existing) = target
            .children
            .iter_mut()
            .find(|existing| existing.tool_use_id == child.tool_use_id)
        {
            if matches!(existing.status, ChildStatus::Running)
                && !matches!(child.status, ChildStatus::Running)
            {
                existing.status = child.status;
                existing.duration_ms = child.duration_ms;
            } else if existing.duration_ms.is_none() {
                existing.duration_ms = child.duration_ms;
            }
        } else {
            target.children.push(child);
        }
    }
    if accept_lifecycle && !target.status.is_terminal() && status.is_terminal() {
        target.status = status;
        target.completed_at = completed_at;
        target.duration_ms = duration_ms;
    } else if accept_lifecycle && target.completed_at.is_none() {
        target.completed_at = completed_at;
        if target.duration_ms.is_none() {
            target.duration_ms = duration_ms;
        }
    }
}

fn agent_fanout_membership(
    slot: astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity,
    group_title: Option<&str>,
    slot_label: &str,
) -> crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership {
    let group_id = slot.group_id;
    let group_title = group_title
        .map(str::trim)
        .filter(|title| !title.is_empty())
        .unwrap_or(&group_id)
        .to_string();
    crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership {
        group_title,
        group_id,
        target_count: slot.target_count,
        slot_index: slot.slot_index,
        slot_label: slot_label.to_string(),
    }
}

fn agent_run_state_from_fanout_receipt(status: &str) -> Option<AgentRunStatus> {
    match status {
        "planned" | "spawn_accepted" => Some(AgentRunStatus::Starting),
        "launched" | "running" | "still_running" => Some(AgentRunStatus::Running),
        "waiting" | "waiting_for_input" => Some(AgentRunStatus::Waiting),
        "completed" => Some(AgentRunStatus::Completed),
        "interrupted" => Some(AgentRunStatus::Interrupted),
        "spawn_rejected" | "failed" => Some(AgentRunStatus::Failed),
        "cancelled" | "cancelled_by_user" | "cancelled_by_runtime" => {
            Some(AgentRunStatus::Cancelled)
        }
        "timeout" | "timed_out" => Some(AgentRunStatus::Failed),
        _ => None,
    }
}

fn transcript_target_from_wire(
    value: Option<&str>,
) -> Option<crate::tui::agent_run_projection::AgentTranscriptTarget> {
    match value {
        Some("local_journal") => {
            Some(crate::tui::agent_run_projection::AgentTranscriptTarget::LocalJournal)
        }
        Some("durable_server") => {
            Some(crate::tui::agent_run_projection::AgentTranscriptTarget::DurableServer)
        }
        _ => None,
    }
}

/// UI-side evidence check for a completed fanout control action. A transport
/// error may have non-empty display text, but only a typed receipt identifies
/// the group that the user can inspect or control.
fn fanout_completion_is_authoritative(output_summary: Option<&str>, output: Option<&str>) -> bool {
    [output, output_summary]
        .into_iter()
        .flatten()
        .any(|text| agent_fanout_control_receipt_kind(text).is_some())
}

/// Project a typed fanout admission failure into an actionable user-facing
/// summary. The raw tool payload remains protocol evidence upstream; dumping
/// it into the transcript makes a simple rejected launch look like a broken
/// JSON document and obscures the only user-relevant fact: no child ran.
fn fanout_start_summary(output_summary: Option<&str>, output: Option<&str>) -> Option<String> {
    [output, output_summary].into_iter().flatten().find_map(|text| {
        match agent_fanout_control_receipt_kind(text)? {
            AgentFanoutControlReceiptKind::RejectedBeforeAcceptance => {}
            _ => return None,
        }
        let payload = agent_control_result_value(text)?;
        let error = payload
            .get("error")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|error| !error.is_empty())?;
        if payload.get("error_kind").and_then(serde_json::Value::as_str)
            != Some("tool_invalid_args")
        {
            return Some(format!("Fanout request was rejected · {error}"));
        }
        let next_step = payload
            .get("advisory")
            .and_then(|advisory| advisory.get("next_step"))
            .and_then(serde_json::Value::as_str)
            .filter(|step| !step.trim().is_empty())
            .unwrap_or("Submit one complete request matching the advertised agent_fanout schema.");
        Some(format!(
            "Fanout did not start · its arguments were invalid, so no agents were launched. {next_step}"
        ))
    })
}

fn local_agent_run_status(
    status: &astra_turn_core::orchestration_types::AgentStatus,
) -> AgentRunStatus {
    use astra_turn_core::orchestration_types::AgentStatus;
    match status {
        AgentStatus::Initializing => AgentRunStatus::Starting,
        AgentStatus::Running { .. } => AgentRunStatus::Running,
        AgentStatus::Idle | AgentStatus::Waiting { .. } | AgentStatus::Paused { .. } => {
            AgentRunStatus::Waiting
        }
        AgentStatus::Completed { .. } => AgentRunStatus::Completed,
        AgentStatus::Interrupted { .. } => AgentRunStatus::Interrupted,
        AgentStatus::Failed { .. } => AgentRunStatus::Failed,
        AgentStatus::Cancelled { .. } => AgentRunStatus::Cancelled,
    }
}

fn local_agent_runtime_metadata(
    agents: &[astra_turn_core::orchestration_types::SpawnedAgentInfo],
) -> std::collections::HashMap<String, (u32, usize)> {
    let by_run_id = agents
        .iter()
        .map(|agent| (agent.run_id.as_str(), agent))
        .collect::<std::collections::HashMap<_, _>>();
    let child_counts = agents.iter().fold(
        std::collections::HashMap::<&str, usize>::new(),
        |mut counts, agent| {
            *counts.entry(agent.parent_run_id.as_str()).or_default() += 1;
            counts
        },
    );

    agents
        .iter()
        .map(|agent| {
            let mut depth = 1_u32;
            let mut parent_run_id = agent.parent_run_id.as_str();
            let mut seen = std::collections::HashSet::from([agent.run_id.as_str()]);
            while depth < 64 {
                let Some(parent) = by_run_id.get(parent_run_id) else {
                    break;
                };
                if !seen.insert(parent.run_id.as_str()) {
                    break;
                }
                depth += 1;
                parent_run_id = parent.parent_run_id.as_str();
            }
            (
                agent.run_id.clone(),
                (
                    depth,
                    child_counts
                        .get(agent.run_id.as_str())
                        .copied()
                        .unwrap_or(0),
                ),
            )
        })
        .collect()
}

fn append_agent_lineage_subtree(
    index: usize,
    rows: &[crate::tui::bottom_pane::in_flight_agents_view::AgentRow],
    children: &std::collections::HashMap<usize, Vec<usize>>,
    visited: &mut std::collections::HashSet<usize>,
    ordered: &mut Vec<crate::tui::bottom_pane::in_flight_agents_view::AgentRow>,
) {
    let mut pending = vec![index];
    while let Some(index) = pending.pop() {
        if !visited.insert(index) {
            continue;
        }
        ordered.push(rows[index].clone());
        if let Some(child_indices) = children.get(&index) {
            for child_index in child_indices.iter().rev() {
                pending.push(*child_index);
            }
        }
    }
}

/// Converts canonical run lineage into a visible forest. A child whose parent
/// was omitted by terminal filtering or a bounded server snapshot becomes a
/// visible root instead of being rendered with a misleading orphan indent.
fn order_agent_monitor_rows_by_lineage(
    rows: Vec<crate::tui::bottom_pane::in_flight_agents_view::AgentRow>,
) -> Vec<crate::tui::bottom_pane::in_flight_agents_view::AgentRow> {
    let run_indices = rows
        .iter()
        .enumerate()
        .filter_map(|(index, row)| row.run_id.as_deref().map(|run_id| (run_id, index)))
        .fold(
            std::collections::HashMap::<&str, usize>::new(),
            |mut indices, (run_id, index)| {
                indices.entry(run_id).or_insert(index);
                indices
            },
        );
    let mut children = std::collections::HashMap::<usize, Vec<usize>>::new();
    let mut roots = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        let parent_index = row
            .parent_run_id
            .as_deref()
            .and_then(|parent_run_id| run_indices.get(parent_run_id).copied())
            .filter(|parent_index| *parent_index != index);
        if let Some(parent_index) = parent_index {
            children.entry(parent_index).or_default().push(index);
        } else {
            roots.push(index);
        }
    }

    let mut visited = std::collections::HashSet::with_capacity(rows.len());
    let mut ordered = Vec::with_capacity(rows.len());
    for root in roots {
        append_agent_lineage_subtree(root, &rows, &children, &mut visited, &mut ordered);
    }
    // Malformed cycles have no root. Preserve every row as a visible root and
    // let the visited set break the cycle rather than dropping monitor data.
    for index in 0..rows.len() {
        append_agent_lineage_subtree(index, &rows, &children, &mut visited, &mut ordered);
    }
    ordered
}

fn local_agent_available_actions(
    status: AgentRunStatus,
) -> Vec<astra_thin_client::SessionRunAction> {
    if status.is_active() && status != AgentRunStatus::Cancelling {
        vec![astra_thin_client::SessionRunAction::Cancel]
    } else {
        Vec::new()
    }
}

fn server_agent_run_status(status: astra_thin_client::SessionRunLifecycleStatus) -> AgentRunStatus {
    use astra_thin_client::SessionRunLifecycleStatus;
    match status {
        SessionRunLifecycleStatus::Running => AgentRunStatus::Running,
        SessionRunLifecycleStatus::Waiting => AgentRunStatus::Waiting,
        SessionRunLifecycleStatus::Paused => AgentRunStatus::Paused,
        SessionRunLifecycleStatus::Completed => AgentRunStatus::Completed,
        SessionRunLifecycleStatus::Delegated => AgentRunStatus::Delegated,
        SessionRunLifecycleStatus::Interrupted => AgentRunStatus::Interrupted,
        SessionRunLifecycleStatus::Failed => AgentRunStatus::Failed,
        SessionRunLifecycleStatus::Cancelled => AgentRunStatus::Cancelled,
    }
}

fn parse_run_timestamp(value: &str) -> Option<std::time::SystemTime> {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|value| value.with_timezone(&chrono::Utc).into())
        .or_else(|_| {
            chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
                .map(|value| value.and_utc().into())
        })
        .ok()
}

fn apply_server_agent_detail(
    projection: &mut AgentRunProjection,
    node: &astra_thin_client::SessionRunNode,
    status: AgentRunStatus,
) {
    projection.detail.error = if status == AgentRunStatus::Failed {
        node.error_message
            .clone()
            .or_else(|| node.error_code.clone())
    } else {
        None
    };
    if matches!(status, AgentRunStatus::Waiting | AgentRunStatus::Paused) {
        let attention = node.waiting_for.as_deref().map(|reason| {
            let reason = reason.replace('_', " ");
            match status {
                AgentRunStatus::Waiting => format!("Waiting for {reason}"),
                AgentRunStatus::Paused => format!("Paused · {reason}"),
                _ => unreachable!(),
            }
        });
        projection.set_attention_summary(attention);
    }
}

fn restored_agent_run_status(status: &str) -> Option<AgentRunStatus> {
    match status {
        "pending" => Some(AgentRunStatus::Starting),
        "running" => Some(AgentRunStatus::Running),
        "waiting_for_input" => Some(AgentRunStatus::Waiting),
        "completed" => Some(AgentRunStatus::Completed),
        "interrupted" => Some(AgentRunStatus::Interrupted),
        "failed" => Some(AgentRunStatus::Failed),
        "cancelled" => Some(AgentRunStatus::Cancelled),
        "killed" => Some(AgentRunStatus::Cancelled),
        _ => None,
    }
}

fn restored_agent_depth(
    agent: &astra_services::session_workspace::BackgroundLocalAgentTaskProjection,
    restored: &[astra_services::session_workspace::BackgroundLocalAgentTaskProjection],
) -> u32 {
    let parents = restored
        .iter()
        .map(|candidate| (candidate.run_id.as_str(), candidate.parent_run_id.as_str()))
        .collect::<std::collections::HashMap<_, _>>();
    let mut depth = 1_u32;
    let mut parent = agent.parent_run_id.as_str();
    let mut visited = std::collections::HashSet::new();
    while !parent.is_empty() && parent != astra_runtime::orchestration::ROOT_RUN_ID {
        if !visited.insert(parent) {
            break;
        }
        let Some(next) = parents.get(parent).copied() else {
            break;
        };
        depth = depth.saturating_add(1);
        parent = next;
    }
    depth
}

fn align_projection_start_time(
    projection: &mut AgentRunProjection,
    started_at: std::time::SystemTime,
) {
    let Ok(elapsed) = started_at.elapsed() else {
        return;
    };
    if let Some(inferred) = std::time::Instant::now().checked_sub(elapsed)
        && inferred < projection.detail.started_at
    {
        projection.detail.started_at = inferred;
    }
}

fn align_projection_start_epoch_ms(projection: &mut AgentRunProjection, started_at_ms: u64) {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(started_at_ms);
    let elapsed = std::time::Duration::from_millis(now_ms.saturating_sub(started_at_ms));
    if let Some(inferred) = std::time::Instant::now().checked_sub(elapsed)
        && inferred < projection.detail.started_at
    {
        projection.detail.started_at = inferred;
    }
}

fn align_projection_end_time(
    projection: &mut AgentRunProjection,
    started_at: std::time::SystemTime,
    ended_at: Option<std::time::SystemTime>,
) {
    let Some(ended_at) = ended_at else {
        return;
    };
    if let Ok(duration) = ended_at.duration_since(started_at) {
        projection.detail.duration_ms = Some(duration.as_millis() as u64);
    }
    let elapsed_since_end = ended_at.elapsed().unwrap_or_default();
    let completed_at = std::time::Instant::now()
        .checked_sub(elapsed_since_end)
        .unwrap_or_else(std::time::Instant::now);
    projection.detail.completed_at = Some(completed_at);
    projection.terminal_at = Some(completed_at);
}

fn apply_local_agent_status(
    projection: &mut AgentRunProjection,
    status: &astra_turn_core::orchestration_types::AgentStatus,
) {
    use astra_turn_core::orchestration_types::AgentStatus;

    let elapsed_ms = projection.detail.started_at.elapsed().as_millis() as u64;
    match status {
        AgentStatus::Initializing => {}
        AgentStatus::Running { activity } => {
            if projection.detail.output_summary.is_none() && !activity.trim().is_empty() {
                projection.detail.output_summary = Some(activity.clone());
            }
        }
        AgentStatus::Idle => {
            projection.set_attention_summary(Some("Waiting for input".into()));
        }
        AgentStatus::Waiting { reason } | AgentStatus::Paused { reason } => {
            projection.set_attention_summary((!reason.trim().is_empty()).then(|| reason.clone()));
        }
        AgentStatus::Completed { result, .. } => {
            projection
                .detail
                .completed_at
                .get_or_insert_with(std::time::Instant::now);
            projection.detail.duration_ms = Some(elapsed_ms);
            if !result.trim().is_empty() {
                projection.detail.output_summary = Some(result.clone());
            }
            projection.detail.error = None;
        }
        AgentStatus::Interrupted {
            partial_result,
            finish_reason,
        } => {
            projection
                .detail
                .completed_at
                .get_or_insert_with(std::time::Instant::now);
            projection.detail.duration_ms = Some(elapsed_ms);
            if !partial_result.trim().is_empty() {
                projection.detail.output_summary = Some(partial_result.clone());
            }
            let interruption_kind =
                astra_turn_core::interruption::InterruptionKind::from_label(finish_reason);
            projection.detail.error = Some(interruption_kind.map_or_else(
                || "The agent stopped before completing its result.".to_string(),
                |kind| kind.user_description().to_string(),
            ));
            projection.set_attention_summary(Some(interruption_kind.map_or_else(
                || "Needs continuation".to_string(),
                |kind| kind.user_status().to_string(),
            )));
        }
        AgentStatus::Failed { error, .. } => {
            projection
                .detail
                .completed_at
                .get_or_insert_with(std::time::Instant::now);
            projection.detail.duration_ms = Some(elapsed_ms);
            projection.detail.error = Some(error.clone());
        }
        AgentStatus::Cancelled { reason, .. } => {
            projection
                .detail
                .completed_at
                .get_or_insert_with(std::time::Instant::now);
            projection.detail.duration_ms = Some(elapsed_ms);
            if !reason.trim().is_empty() {
                append_terminal_reason_preserving_output(&mut projection.detail, reason);
            }
            projection.detail.error = None;
        }
    }
}

/// A non-agent tool that is still running but is not the most recently
/// started tool in a parallel batch. The transcript viewport keeps one root
/// live cell, while this keyed register preserves every sibling's identity
/// until its own terminal event arrives.
struct ParkedToolCell {
    cell: Box<dyn HistoryCell>,
    cell_id: u64,
    run_id: Option<String>,
}

type RootToolCallKey = (Option<String>, String);

/// A reconnect can replay lifecycle boundaries from an earlier turn. Keep a
/// bounded identity tombstone so a late end (or a replayed start) cannot
/// manufacture a second transcript row after the original call was settled.
const RECENT_SETTLED_TOOL_USE_ID_LIMIT: usize = 512;

pub(crate) struct ChatWidget {
    session_id: String,
    /// Identity of the accepted stream that owns the current local suffix.
    active_root_run_id: Option<String>,
    root_stream_history_start: usize,
    history: Vec<Arc<dyn HistoryCell>>,
    /// UI projection identities parallel to `history`. IDs are allocated when
    /// a cell is created, not when it is committed, so a live cell keeps the
    /// same identity across mid-turn user insertions and live -> settled.
    history_cell_ids: Vec<u64>,
    pub(super) local_history_slot: std::sync::Arc<tokio::sync::Semaphore>,
    active_cell: Option<Box<dyn HistoryCell>>,
    active_cell_id: Option<u64>,
    /// Late reasoning for the active answer's explicit model item. Keep the
    /// answer editable until an actual transcript boundary, even if its next
    /// text delta consists of only a closing Markdown fence or punctuation.
    late_reasoning: Option<ReasoningCell>,
    /// Typed facts for the settled report and artifact. Do not build a graph
    /// on the event or draw path while the turn is still running.
    explain_analyze_events: Option<Vec<astra_turn_types::ExplainAnalyzeEventV1>>,
    /// Integrity failures reported by any confirmed snapshot of this turn.
    explain_analyze_delivery_degraded: bool,
    /// Physical streams that disconnected and need an exact-run replay.
    explain_analyze_detaches: std::collections::HashSet<String>,
    /// A streamed fact or gap has not been covered by a terminal snapshot.
    explain_analyze_snapshot_pending: bool,
    /// Whether Explain Analyze detail rows are expanded for the current UI
    /// mode. The measured graph itself is identical for `on` and `verbose`;
    /// only the presentation detail level changes.
    explain_analyze_verbose: bool,
    /// Derived local Explain Analyze artifact format for the next completed
    /// turn. The canonical JSON snapshot is written regardless of this view.
    explain_analyze_report_format: astra_config::runtime_config::ExplainReportFormat,
    /// Identity of the non-Task ToolCell in `active_cell`. Tool completion
    /// must match this id; a late completion for some other tool must never
    /// finalize the currently visible command by name or position alone.
    active_tool_use_id: Option<String>,
    active_tool_run_id: Option<String>,
    /// Earlier siblings in a parallel non-agent tool batch. A new start must
    /// never finalize the preceding call: only a matching terminal event owns
    /// that transition. The newest sibling remains in `active_cell` so the
    /// compact viewport still has one mutable root.
    parked_tools: std::collections::HashMap<String, ParkedToolCell>,
    /// Tool-start order for deterministic restoration and abnormal-turn drain.
    parked_tool_order: Vec<String>,
    /// Recently settled non-agent tool identities paired with their owning run.
    /// Reconnect/replay can deliver a terminal event after `TurnComplete`, and
    /// that must not manufacture a duplicate row; pairing with the run id also
    /// keeps a reused call id in a later run distinct.
    settled_tool_use_ids: std::collections::HashSet<RootToolCallKey>,
    settled_tool_use_order: VecDeque<RootToolCallKey>,
    /// History row owned by a settled top-level tool call. Boundary-finalized
    /// uncertain rows remain reconcilable when their authoritative terminal
    /// receipt arrives late; successful/failed terminals stay idempotent.
    settled_tool_cell_ids: std::collections::HashMap<RootToolCallKey, u64>,
    // Display hints `(run_id, tool_use_id)` for the current session, evicted
    // with the same settled calls.
    local_rtk_runs: std::collections::HashSet<(String, String)>,
    next_cell_id: u64,
    /// Live parallel TaskCells, keyed by their `tool_use_id`.
    /// Mutating directly (no `Arc`) so each parent can finalize independently.
    live_tasks: std::collections::HashMap<String, Box<TaskCell>>,
    /// Spawn-order of `live_tasks` keys, for deterministic rendering.
    /// Pruned when a key transitions to terminal status.
    live_task_order: Vec<String>,
    /// Logical background agents keyed by their returned `agent_id`.
    ///
    /// the agent spawn/get_result actions are control-plane tool calls. They
    /// should not be the thing Ctrl+G drills into; users expect the actual
    /// child agent. This registry is populated from those tool outputs and is
    /// the canonical source for the multi-agent strip/drilldown.
    agent_runs: AgentRunRegistry,
    /// Immutable run identities already known when an `agent_fanout` starts.
    /// A missing receipt can later be annotated only from newly observed
    /// canonical run identities, never from display text or a mutable active
    /// count. The evidence does not prove the tool receipt succeeded, so it
    /// produces an explicit uncertain outcome rather than a false success.
    fanout_launch_baselines: std::collections::HashMap<String, HashSet<String>>,
    /// Index into `history` marking cells that have already been
    /// flushed to the terminal scrollback. `drain_new_committed`
    /// returns everything past this index and advances it.
    committed_watermark: usize,
    /// `tool_use_id`s of agent cells spawned in the current turn that have not
    /// yet reached a terminal state. Used only for local UI projection; the
    /// owning run token controls execution. Cleared at turn boundaries.
    in_flight_agent_tool_use_ids: Vec<String>,
    /// Agent tool-use ids that have received a local cancel request but have
    /// not yet delivered their terminal event. Logical Agent cancellation is
    /// tracked in `AgentRunProjection::state`.
    cancelling_agent_tool_use_ids: std::collections::HashSet<String>,
    /// Current-turn UI capability for foreground bash promotion.
    /// Enabled by the interactive event loop only after it installs a
    /// detach handle that Ctrl+B can signal.
    bash_background_hint_enabled: bool,
    /// Parent-directed communication receipts already projected into the
    /// parent transcript. A local child stream can report the same message
    /// through an embedded live signal that the durable observer later
    /// reports as a standalone communication event; the message id is the
    /// only identity we need to make that projection idempotent.
    parent_communication_notice_ids: HashSet<String>,
    parent_communication_notice_order: VecDeque<String>,
}

impl ChatWidget {
    pub fn new(session_id: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            active_root_run_id: None,
            root_stream_history_start: 0,
            history: Vec::new(),
            history_cell_ids: Vec::new(),
            local_history_slot: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
            active_cell: None,
            active_cell_id: None,
            late_reasoning: None,
            explain_analyze_events: None,
            explain_analyze_delivery_degraded: false,
            explain_analyze_detaches: Default::default(),
            explain_analyze_snapshot_pending: false,
            explain_analyze_verbose: false,
            explain_analyze_report_format:
                astra_config::runtime_config::ExplainReportFormat::default(),
            active_tool_use_id: None,
            active_tool_run_id: None,
            parked_tools: std::collections::HashMap::new(),
            parked_tool_order: Vec::new(),
            settled_tool_use_ids: std::collections::HashSet::new(),
            settled_tool_use_order: VecDeque::new(),
            settled_tool_cell_ids: std::collections::HashMap::new(),
            local_rtk_runs: std::collections::HashSet::new(),
            next_cell_id: 1,
            live_tasks: std::collections::HashMap::new(),
            live_task_order: Vec::new(),
            agent_runs: AgentRunRegistry::default(),
            fanout_launch_baselines: std::collections::HashMap::new(),
            committed_watermark: 0,
            in_flight_agent_tool_use_ids: Vec::new(),
            cancelling_agent_tool_use_ids: std::collections::HashSet::new(),
            bash_background_hint_enabled: false,
            parent_communication_notice_ids: HashSet::new(),
            parent_communication_notice_order: VecDeque::new(),
        }
    }

    pub fn set_bash_background_hint_enabled(&mut self, enabled: bool) {
        self.bash_background_hint_enabled = enabled;
        if let Some(cell) = self.active_cell.as_mut()
            && let Some(tool) = cell.as_any_mut().downcast_mut::<ToolCell>()
            && tool.name == "bash"
        {
            tool.set_ctrl_b_background_hint(enabled);
        }
        for parked in self.parked_tools.values_mut() {
            if let Some(tool) = parked.cell.as_any_mut().downcast_mut::<ToolCell>()
                && tool.name == "bash"
            {
                tool.set_ctrl_b_background_hint(enabled);
            }
        }
    }

    /// IDs of currently-live parallel TaskCells in spawn order.
    /// Used by the renderer (multi-agent view) and by selection UIs.
    pub fn live_task_ids(&self) -> Vec<String> {
        self.live_task_order.clone()
    }

    /// Borrow a live TaskCell by id. `None` once the cell has
    /// completed and moved to history.
    pub fn live_task_cell(&self, id: &str) -> Option<&TaskCell> {
        self.live_tasks.get(id).map(|b| b.as_ref())
    }

    /// Logical agent rows currently known to the session. Unlike
    /// `live_task_ids`, these are child agent IDs returned by the spawn action,
    /// not transient control-plane tool call IDs such as `get_result`.
    pub fn agent_run_ids(&self) -> Vec<String> {
        self.agent_runs.ids()
    }

    pub(crate) fn agent_status_strip_ids(&self) -> Vec<String> {
        self.agent_runs.status_strip_ids()
    }

    pub fn agent_run_cell(&self, id: &str) -> Option<&TaskCell> {
        self.agent_runs
            .get(id)
            .map(|projection| projection.detail.as_ref())
    }

    pub(crate) fn agent_run_state(&self, id: &str) -> Option<AgentRunState> {
        self.agent_runs.get(id).map(|projection| projection.state)
    }

    /// Read the selected conversation's existing projection by execution
    /// identity. An agent profile can have multiple runs, so a bound tab
    /// must never fall back to another run with the same name or agent id.
    pub(crate) fn agent_run_for_workspace(
        &self,
        agent_id: &str,
        run_id: &str,
    ) -> Option<(&TaskCell, AgentRunState, Option<&str>)> {
        let key = if run_id.trim().is_empty() {
            self.agent_runs
                .order
                .iter()
                .find(|key| key.as_str() == agent_id)?
                .as_str()
        } else {
            self.agent_runs.key_for_run_id(run_id)?
        };
        let projection = self.agent_runs.get(key)?;
        Some((
            projection.detail.as_ref(),
            projection.state,
            projection.attention_summary.as_deref(),
        ))
    }

    pub(crate) fn agent_run_activity_counts(
        &self,
        id: &str,
    ) -> Option<crate::tui::agent_run_projection::AgentActivityCounts> {
        self.agent_runs.get(id).map(|projection| {
            projection.activity_counts(self.agent_runs.durable_snapshot_truncated)
        })
    }

    pub(crate) fn agent_run_terminal_at(&self, id: &str) -> Option<std::time::Instant> {
        self.agent_runs
            .get(id)
            .and_then(|projection| projection.terminal_at)
    }

    pub(crate) fn reconcile_local_agent_snapshot(
        &mut self,
        snapshot: &crate::tui::local_agent_snapshot::LocalAgentSnapshot,
        restored: &[astra_services::session_workspace::BackgroundLocalAgentTaskProjection],
    ) -> bool {
        let before = self.agent_runs.signature();
        let fanout_titles = snapshot.fanout_titles();
        let local_runtime_metadata = local_agent_runtime_metadata(&snapshot.agents);
        let mut present = std::collections::HashSet::new();

        if snapshot.available {
            for agent in &snapshot.agents {
                let run_key = self
                    .agent_runs
                    .reconcile_agent_identity(&agent.agent_id, &agent.run_id);
                if let Some(tool_use_id) = agent.spawn_tool_call_id.as_deref()
                    && let Some(provisional_key) = self
                        .agent_runs
                        .key_for_tool_use(tool_use_id)
                        .map(str::to_string)
                    && provisional_key != run_key
                    && self
                        .agent_runs
                        .can_bind_run(&provisional_key, &agent.run_id)
                {
                    self.agent_runs.rename(&provisional_key, run_key.clone());
                }
                present.insert(run_key.clone());
                let status = local_agent_run_status(&agent.status);
                let state = AgentRunState::confirmed_local(status);
                let (label, label_kind) = if agent.description.trim().is_empty() {
                    (agent.agent_type.clone(), AgentRunLabelKind::BindingName)
                } else {
                    (
                        agent.description.clone(),
                        AgentRunLabelKind::TaskDescription,
                    )
                };
                let accepted = self
                    .agent_runs
                    .ensure(run_key.clone(), label, label_kind, state);
                if let Some(projection) = self.agent_runs.get_mut(&run_key) {
                    let (depth, child_agents) = local_runtime_metadata
                        .get(agent.run_id.as_str())
                        .copied()
                        .unwrap_or((1, 0));
                    projection.set_runtime_metadata(
                        AgentProjectionSource::LocalRuntime,
                        AgentRunKind::Agent,
                        agent.run_id.clone(),
                        (!agent.parent_run_id.trim().is_empty())
                            .then(|| agent.parent_run_id.clone()),
                        depth,
                        child_agents,
                    );
                    projection.set_runtime_facts(
                        AgentProjectionSource::LocalRuntime,
                        astra_thin_client::SessionRunRuntimeFacts {
                            runtime_profile: Some("cli_local".into()),
                            agent_binding_name: Some(agent.agent_type.clone()),
                            background: Some(true),
                            permission: Some(astra_thin_client::SessionRunPermissionFacts {
                                has_issues: agent.has_permission_issues,
                                requests: agent.metrics.permission_requests,
                                approved: agent.metrics.permission_requests_approved,
                                tools_blocked: agent.metrics.tools_blocked,
                            }),
                            ..Default::default()
                        },
                    );
                    projection.set_controls(
                        AgentProjectionSource::LocalRuntime,
                        crate::tui::agent_run_projection::AgentControlTarget::LocalAgent {
                            agent_id: agent.agent_id.clone(),
                        },
                        local_agent_available_actions(status),
                    );
                    projection.set_transcript_target(
                        AgentProjectionSource::LocalRuntime,
                        crate::tui::agent_run_projection::AgentTranscriptTarget::LocalJournal,
                    );
                    if accepted {
                        projection.reported_tool_calls = agent.metrics.tool_calls as usize;
                        align_projection_start_time(projection, agent.started_at);
                        apply_local_agent_status(projection, &agent.status);
                        align_projection_end_time(projection, agent.started_at, agent.ended_at);
                    }
                }
                if accepted {
                    let fanout = agent.fanout_slot.clone().map(|slot| {
                        let title = fanout_titles.get(&slot.group_id).map(String::as_str);
                        agent_fanout_membership(slot, title, &agent.description)
                    });
                    self.agent_runs
                        .reconcile_fanout_membership(&run_key, fanout);
                }
            }

            for (id, projection) in &mut self.agent_runs.runs {
                if projection.state.source == AgentProjectionSource::LocalRuntime
                    && !present.contains(id)
                {
                    projection.mark_stale_if_active();
                }
            }
        }

        for restored_agent in restored {
            if self
                .agent_runs
                .get(&restored_agent.id)
                .is_some_and(|projection| {
                    projection.run_id.as_deref() == Some(restored_agent.run_id.as_str())
                })
                || self
                    .agent_runs
                    .key_for_run_id(&restored_agent.run_id)
                    .is_some()
            {
                continue;
            }
            let run_key = self
                .agent_runs
                .key_for_live_event(&restored_agent.id, &restored_agent.run_id);
            if self.agent_runs.contains_key(&run_key) {
                continue;
            }
            let Some(status) = restored_agent_run_status(&restored_agent.status) else {
                continue;
            };
            self.agent_runs.ensure(
                run_key.clone(),
                restored_agent.title.clone(),
                AgentRunLabelKind::TaskDescription,
                AgentRunState::stale_workspace(status),
            );
            if let Some(projection) = self.agent_runs.get_mut(&run_key) {
                projection.set_runtime_metadata(
                    AgentProjectionSource::WorkspaceSnapshot,
                    AgentRunKind::Agent,
                    restored_agent.run_id.clone(),
                    Some(restored_agent.parent_run_id.clone()),
                    restored_agent_depth(restored_agent, restored),
                    0,
                );
                projection.set_transcript_target(
                    AgentProjectionSource::WorkspaceSnapshot,
                    crate::tui::agent_run_projection::AgentTranscriptTarget::LocalJournal,
                );
                align_projection_start_epoch_ms(projection, restored_agent.started_at_ms);
                projection.detail.output_summary = restored_agent.output_tail.clone();
                if matches!(status, AgentRunStatus::Failed | AgentRunStatus::Interrupted) {
                    projection.detail.error = restored_agent.terminal_reason.clone();
                }
            }
            self.agent_runs.set_fanout_membership(
                &run_key,
                restored_agent.fanout.as_ref().map(|fanout| {
                    crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership {
                        group_id: fanout.group_id.clone(),
                        group_title: fanout.group_title.clone(),
                        target_count: fanout.target_count,
                        slot_index: fanout.slot_index,
                        slot_label: fanout.slot_label.clone(),
                    }
                }),
            );
        }

        before != self.agent_runs.signature()
    }

    /// Recover terminal local-agent rows from the canonical session journal.
    ///
    /// The dynamic spawner is an execution cache, not the ownership boundary
    /// for a completed conversation. Once a CLI restarts (or an old agent
    /// leaves the bounded in-memory archive), this path keeps `/agent` able to
    /// open the exact local transcript by its immutable run id.
    pub(crate) fn reconcile_local_agent_journal_runs(
        &mut self,
        runs: &[crate::tui::local_agent_journal::LocalJournalAgentRun],
    ) -> bool {
        let before = self.agent_runs.signature();
        for run in runs {
            let Some(status) = restored_agent_run_status(&run.status) else {
                continue;
            };
            let run_key = self
                .agent_runs
                .key_for_run_id(&run.run_id)
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    self.agent_runs
                        .key_for_live_event(&run.agent_id, &run.run_id)
                });
            let (label, label_kind) = if run.description.trim().is_empty() {
                (
                    agent_display_name(&run.agent_id, None),
                    AgentRunLabelKind::RoutingFallback,
                )
            } else {
                (run.description.clone(), AgentRunLabelKind::TaskDescription)
            };
            let accepted = self.agent_runs.ensure(
                run_key.clone(),
                label,
                label_kind,
                AgentRunState::confirmed_local_journal(status),
            );
            let Some(projection) = self.agent_runs.get_mut(&run_key) else {
                continue;
            };
            projection.set_runtime_metadata(
                AgentProjectionSource::LocalJournal,
                AgentRunKind::Agent,
                run.run_id.clone(),
                run.parent_run_id.clone(),
                1,
                0,
            );
            projection.set_transcript_target(
                AgentProjectionSource::LocalJournal,
                crate::tui::agent_run_projection::AgentTranscriptTarget::LocalJournal,
            );
            if accepted {
                projection.reported_tool_calls = run.tool_calls;
                projection.detail.duration_ms = Some(run.duration_ms);
                projection.detail.completed_at = Some(std::time::Instant::now());
            }
        }
        self.agent_runs
            .prune_terminal_history(crate::tui::local_agent_journal::RECENT_TERMINAL_RUN_LIMIT);
        before != self.agent_runs.signature()
    }

    pub(crate) fn reconcile_server_agent_projection(
        &mut self,
        server: &crate::tui::server_agent_observer::ServerAgentProjection,
    ) -> bool {
        use crate::tui::server_agent_observer::ServerAgentTruthState;

        let before = self.agent_runs.signature();
        self.agent_runs.server_truth_state = server.truth_state;
        match server.truth_state {
            ServerAgentTruthState::Confirmed | ServerAgentTruthState::Stale => {
                let stale = server.truth_state == ServerAgentTruthState::Stale;
                if let Some(snapshot) = server.snapshot.as_ref().filter(|_| {
                    !stale
                        || server.snapshot_started_at.is_some_and(|started| {
                            self.agent_runs.durable_snapshot_started_at != Some(started)
                        })
                }) {
                    self.agent_runs.durable_snapshot_started_at = server.snapshot_started_at;
                    self.agent_runs.durable_snapshot_truncated = snapshot.truncated;
                    let child_counts = snapshot.runs.iter().fold(
                        std::collections::HashMap::<&str, usize>::new(),
                        |mut counts, node| {
                            if node.is_agent_run()
                                && let Some(parent_run_id) = node.parent_run_id.as_deref()
                            {
                                *counts.entry(parent_run_id).or_default() += 1;
                            }
                            counts
                        },
                    );
                    let track_omitted_runs = !stale && !snapshot.truncated;
                    let mut present = HashSet::new();
                    for node in snapshot.runs.iter().filter(|node| {
                        node.is_agent_run()
                            || (node.parent_run_id.is_none()
                                && node.depth == 0
                                && !node.run_id.trim().is_empty()
                                && node.root_run_id.as_deref() == Some(node.run_id.as_str()))
                    }) {
                        if track_omitted_runs {
                            present.insert(node.run_id.as_str());
                        }
                        // The live stream/local runtime commonly keys a row
                        // by agent_id, while the durable server keys the same
                        // execution by run_id. Resolve the canonical run
                        // identity before calling `ensure`; otherwise the
                        // first server poll creates a second row for every
                        // already-visible child (live event + server record).
                        let run_key = self
                            .agent_runs
                            .key_for_run_id(&node.run_id)
                            .map(str::to_owned)
                            .unwrap_or_else(|| node.run_id.clone());
                        if self.agent_runs.get(&run_key).is_some_and(|projection| {
                            projection
                                .durable_event_high_watermark
                                .is_some_and(|watermark| watermark > node.run_event_high_watermark)
                                || (stale
                                    && projection.state.confidence
                                        == AgentProjectionConfidence::Confirmed
                                    && matches!(
                                        projection.state.source,
                                        AgentProjectionSource::LocalRuntime
                                            | AgentProjectionSource::LocalJournal
                                    ))
                        }) {
                            continue;
                        }

                        let status = server_agent_run_status(node.status);
                        let mut state = AgentRunState::confirmed_server(status);
                        if stale {
                            state.mark_stale_if_active();
                        }
                        let (label, label_kind) = node
                            .agent_name
                            .as_deref()
                            .filter(|label| !label.trim().is_empty())
                            .map(|label| (label.to_string(), AgentRunLabelKind::BindingName))
                            .unwrap_or_else(|| {
                                if !node.is_agent_run() {
                                    return (
                                        "Main conversation".into(),
                                        AgentRunLabelKind::BindingName,
                                    );
                                }
                                (
                                    agent_display_name(
                                        node.agent_id.as_deref().unwrap_or(&node.run_id),
                                        None,
                                    ),
                                    AgentRunLabelKind::RoutingFallback,
                                )
                            });
                        let (projection, inserted) = self
                            .agent_runs
                            .ensure_labeled(run_key, label, label_kind, state);

                        // Lineage and the transcript route belong to the run's
                        // identity, even when the snapshot predates live activity.
                        if !stale
                            || projection.transcript_target
                                != Some(AgentTranscriptTarget::LocalJournal)
                        {
                            projection.set_transcript_target(
                                AgentProjectionSource::DurableServer,
                                AgentTranscriptTarget::DurableServer,
                            );
                        }
                        projection.set_runtime_metadata(
                            AgentProjectionSource::DurableServer,
                            if node.is_agent_run() {
                                AgentRunKind::Agent
                            } else {
                                AgentRunKind::ConversationRoot
                            },
                            node.run_id.clone(),
                            node.parent_run_id.clone(),
                            node.depth,
                            child_counts.get(node.run_id.as_str()).copied().unwrap_or(0),
                        );

                        if stale
                            && (projection.pending_control.is_some()
                                || projection.state.source == AgentProjectionSource::LocalIntent
                                || (projection.state.source == AgentProjectionSource::LiveStream
                                    && matches!(
                                        projection.state.confidence,
                                        AgentProjectionConfidence::Observed
                                            | AgentProjectionConfidence::Unconfirmed
                                    )
                                    && server.snapshot_started_at.is_none_or(|started| {
                                        projection.state_observed_at > started
                                    })))
                        {
                            continue;
                        }
                        let accepted = inserted || projection.set_state(state);
                        if !stale {
                            projection.set_controls(
                                AgentProjectionSource::DurableServer,
                                crate::tui::agent_run_projection::AgentControlTarget::DurableRun {
                                    run_id: node.run_id.clone(),
                                },
                                node.available_actions.clone(),
                            );
                        }
                        projection.set_runtime_facts(
                            AgentProjectionSource::DurableServer,
                            node.runtime.clone(),
                        );
                        if !accepted
                            && projection.durable_event_high_watermark
                                == Some(node.run_event_high_watermark)
                        {
                            continue;
                        }
                        projection.durable_event_high_watermark =
                            Some(node.run_event_high_watermark);
                        projection.reported_tool_calls = node.total_tool_calls as usize;
                        if let Some(started_at) = parse_run_timestamp(&node.created_at) {
                            align_projection_start_time(projection, started_at);
                            if status.is_terminal() {
                                align_projection_end_time(
                                    projection,
                                    started_at,
                                    parse_run_timestamp(&node.updated_at),
                                );
                            }
                        }
                        apply_server_agent_detail(projection, node, status);
                    }

                    if track_omitted_runs {
                        for (registry_key, projection) in &mut self.agent_runs.runs {
                            let present_by_canonical_identity = present
                                .contains(registry_key.as_str())
                                || projection
                                    .run_id
                                    .as_deref()
                                    .is_some_and(|run_id| present.contains(run_id));
                            if !present_by_canonical_identity {
                                if projection.state.source == AgentProjectionSource::DurableServer {
                                    projection.mark_stale_if_active();
                                }
                                if projection.control_source
                                    == Some(AgentProjectionSource::DurableServer)
                                {
                                    projection.available_actions.clear();
                                }
                            }
                        }
                    }
                }
                if stale {
                    for projection in self.agent_runs.runs.values_mut() {
                        if projection.state.source == AgentProjectionSource::DurableServer {
                            projection.mark_stale_if_active();
                        }
                        // Live status can stay current while cached server actions expire.
                        if projection.control_source == Some(AgentProjectionSource::DurableServer) {
                            projection.available_actions.clear();
                        }
                    }
                }
            }
            ServerAgentTruthState::Unbound
            | ServerAgentTruthState::Loading
            | ServerAgentTruthState::Unavailable => {}
        }

        self.agent_runs
            .prune_terminal_history(crate::tui::local_agent_journal::RECENT_TERMINAL_RUN_LIMIT);
        before != self.agent_runs.signature()
    }

    pub(crate) fn reset_agent_scope(&mut self) {
        self.agent_runs = AgentRunRegistry::default();
        self.fanout_launch_baselines.clear();
        self.parent_communication_notice_ids.clear();
        self.parent_communication_notice_order.clear();
    }

    #[cfg(test)]
    pub(crate) fn set_agent_completed_at_for_test(
        &mut self,
        id: &str,
        completed_at: std::time::Instant,
    ) {
        if let Some(projection) = self.agent_runs.get_mut(id) {
            projection.detail.completed_at = Some(completed_at);
            projection.terminal_at = Some(completed_at);
        }
    }

    /// Look up a TaskCell by id in either the live register or in
    /// history. The agent transcript uses this only as a transient live
    /// fallback for activity that predates opening the transcript; canonical
    /// conversation is loaded separately. Live cells take priority because
    /// they have fresher elapsed/child counts; if a stale duplicate id ever
    /// lived in both places, the live one wins.
    pub fn task_cell_anywhere(&self, id: &str) -> Option<&TaskCell> {
        if let Some(tc) = self.agent_runs.get(id) {
            return Some(tc.detail.as_ref());
        }
        if let Some(tc) = self.live_tasks.get(id).map(|b| b.as_ref()) {
            return Some(tc);
        }
        self.history
            .iter()
            .filter_map(|cell| cell.as_any_ref().downcast_ref::<TaskCell>())
            .find(|tc| tc.tool_use_id == id)
    }

    /// Build rows for the `InFlightAgentsView` (Ctrl+G drill-in).
    /// Returns: live agents first (in spawn order), then up to
    /// `max_recent_completed` completed TaskCells from history
    /// (newest first within the completed group).
    ///
    /// Empty list ⇒ caller should show a "no agents" toast instead
    /// of opening the empty view. Recent completions are included so
    /// the user can drill into a finished sub-agent's output even
    /// after the live strip has dismissed (session 2a98814b: by the
    /// time the user pressed Ctrl+G, all 4 agents had completed and
    /// the strip was gone — pre-fix, Ctrl+G silently no-op'd).
    pub fn agent_monitor_snapshot(
        &self,
        max_recent_completed: usize,
    ) -> crate::tui::bottom_pane::in_flight_agents_view::AgentMonitorSnapshot {
        self.monitor_snapshot(max_recent_completed, false)
    }

    fn monitor_snapshot(
        &self,
        max_recent_completed: usize,
        include_conversation_roots: bool,
    ) -> crate::tui::bottom_pane::in_flight_agents_view::AgentMonitorSnapshot {
        use crate::tui::bottom_pane::in_flight_agents_view::{AgentMonitorSnapshot, AgentRow};

        let registry_rows: Vec<AgentRow> = self
            .agent_runs
            .order
            .iter()
            .filter(|id| {
                include_conversation_roots
                    || self
                        .agent_runs
                        .get(id)
                        .is_some_and(|run| run.kind == AgentRunKind::Agent)
            })
            .filter_map(|id| {
                self.agent_runs.get(id).map(|projection| AgentRow {
                    kind: projection.kind,
                    agent_id: id.clone(),
                    name: projection.detail.description.clone(),
                    spawn_tool_call_id: self.agent_runs.spawn_tool_use_for_key(id),
                    activity: projection
                        .activity_counts(self.agent_runs.durable_snapshot_truncated),
                    run_id: projection.run_id.clone(),
                    parent_run_id: projection.parent_run_id.clone(),
                    depth: projection.depth,
                    provenance: projection
                        .metadata_source
                        .unwrap_or(projection.state.source),
                    elapsed_ms: projection.detail.duration_ms.unwrap_or_else(|| {
                        projection.detail.started_at.elapsed().as_millis() as u64
                    }),
                    state: projection.state,
                    attention_summary: projection.attention_summary.clone(),
                    fanout: self.agent_runs.fanout_membership(id).cloned(),
                    control_target: projection.control_target.clone(),
                    transcript_target: projection.transcript_target,
                    available_actions: projection.available_control_actions().to_vec(),
                    runtime: projection.runtime_facts.clone(),
                })
            })
            .collect();

        let is_uncertain = |row: &AgentRow| {
            matches!(
                row.state.confidence,
                AgentProjectionConfidence::Stale | AgentProjectionConfidence::Unconfirmed
            )
        };
        let mut rows: Vec<AgentRow> = registry_rows
            .iter()
            .filter(|row| row.state.status.is_active() || is_uncertain(row))
            .cloned()
            .collect();
        // Preserve every confirmed terminal ancestor needed to explain the
        // visible forest. Display names are neither unique nor lineage: only
        // immutable run identities may connect a child to its parent.
        let rows_by_run_id = registry_rows
            .iter()
            .filter_map(|row| row.run_id.as_ref().map(|run_id| (run_id.as_str(), row)))
            .collect::<std::collections::HashMap<_, _>>();
        let mut retained_ids = rows
            .iter()
            .map(|row| row.agent_id.clone())
            .collect::<std::collections::HashSet<_>>();
        let mut visited_run_ids = std::collections::HashSet::new();
        let mut ancestors = rows
            .iter()
            .filter_map(|row| row.parent_run_id.clone())
            .collect::<Vec<_>>();
        while let Some(parent_run_id) = ancestors.pop() {
            if !visited_run_ids.insert(parent_run_id.clone()) {
                continue;
            }
            let Some(parent) = rows_by_run_id.get(parent_run_id.as_str()) else {
                continue;
            };
            if parent.state.status.is_terminal()
                && !is_uncertain(parent)
                && retained_ids.insert(parent.agent_id.clone())
            {
                rows.push((*parent).clone());
            }
            if let Some(grandparent_run_id) = parent.parent_run_id.clone() {
                ancestors.push(grandparent_run_id);
            }
        }
        if max_recent_completed > 0 {
            rows.extend(
                registry_rows
                    .into_iter()
                    .rev()
                    .filter(|row| {
                        row.state.status.is_terminal()
                            && !is_uncertain(row)
                            && !retained_ids.contains(&row.agent_id)
                    })
                    .take(max_recent_completed),
            );
        }
        AgentMonitorSnapshot {
            rows: order_agent_monitor_rows_by_lineage(rows),
            server_truth_state: self.agent_runs.server_truth_state,
            durable_snapshot_truncated: self.agent_runs.durable_snapshot_truncated,
        }
    }

    pub(crate) fn agent_live_transcript_replay(
        &self,
        agent_id: &str,
        run_id: &str,
    ) -> (Vec<astra_turn_core::agent_live_event::AgentLiveEvent>, u64) {
        let Some(key) = self.agent_runs.key_for_run_id(run_id).or_else(|| {
            self.agent_runs.order.iter().find_map(|key| {
                self.agent_runs
                    .get(key)
                    .filter(|projection| {
                        key.as_str() == agent_id && projection.run_id.as_deref() == Some(run_id)
                    })
                    .map(|_| key.as_str())
            })
        }) else {
            return (Vec::new(), 0);
        };
        let Some(projection) = self.agent_runs.get(key) else {
            return (Vec::new(), 0);
        };
        (
            projection.live_transcript_events.iter().cloned().collect(),
            projection.live_transcript_dropped,
        )
    }

    /// Full Agent Workbench projection for every row currently loaded from
    /// the local runtime, workspace recovery, and the bounded durable server
    /// snapshot. Active rows and a bounded recent terminal working set are
    /// retained; older durable history remains available from transcript
    /// paging instead of accumulating in the render model.
    pub(crate) fn agent_workbench_snapshot(
        &self,
    ) -> crate::tui::bottom_pane::in_flight_agents_view::AgentMonitorSnapshot {
        self.monitor_snapshot(
            crate::tui::local_agent_journal::RECENT_TERMINAL_RUN_LIMIT,
            true,
        )
    }

    /// Tool-use identities of agent cells still running in the current turn.
    /// These are local presentation/runtime identities, not durable work/task
    /// ids. The event loop uses them only to project cancellation immediately;
    /// the run cancellation token owns execution cancellation.
    pub fn in_flight_agent_tool_use_ids(&self) -> &[String] {
        &self.in_flight_agent_tool_use_ids
    }

    pub fn mark_agents_cancelling(&mut self, ids: &[String]) {
        for id in ids {
            self.cancelling_agent_tool_use_ids.insert(id.clone());
            if let Some(tc) = self.live_tasks.get_mut(id) {
                append_agent_live_output(tc, "\nCancelling…\n");
            }
            if self.agent_runs.action_for_tool_use(id) != Some(AgentControlAction::Spawn) {
                continue;
            }
            let Some(agent_key) = self.agent_runs.key_for_tool_use(id).map(str::to_owned) else {
                continue;
            };
            if let Some(projection) = self.agent_runs.get_mut(&agent_key) {
                if projection.set_state(AgentRunState::local_intent(AgentRunStatus::Cancelling)) {
                    append_agent_live_output(&mut projection.detail, "\nCancelling…\n");
                }
            }
        }
        // Drop projected ids so a follow-up Ctrl+C is a no-op (count=0,
        // no duplicate banner). Cancelling badges keep the strip visible
        // until structured terminal events settle each worker.
        let to_drop: std::collections::HashSet<&str> = ids.iter().map(String::as_str).collect();
        self.in_flight_agent_tool_use_ids
            .retain(|id| !to_drop.contains(id.as_str()));
    }

    pub fn begin_agent_control(
        &mut self,
        agent_id: &str,
        target: &crate::tui::agent_run_projection::AgentControlTarget,
        action: astra_thin_client::SessionRunAction,
    ) -> Option<uuid::Uuid> {
        let key = self
            .agent_runs
            .key_for_control_target(agent_id, target)?
            .to_owned();
        let projection = self.agent_runs.get_mut(&key)?;
        if projection.control_target.as_ref() != Some(target) {
            return None;
        }
        projection.begin_control(action)
    }

    pub fn agent_control_request_matches(
        &self,
        agent_id: &str,
        target: &crate::tui::agent_run_projection::AgentControlTarget,
        action: astra_thin_client::SessionRunAction,
        request_id: uuid::Uuid,
    ) -> bool {
        self.agent_runs
            .key_for_control_target(agent_id, target)
            .and_then(|key| self.agent_runs.get(key))
            .is_some_and(|projection| {
                projection.control_target.as_ref() == Some(target)
                    && projection.pending_control.is_some_and(|pending| {
                        pending.request_id == request_id && pending.action == action
                    })
            })
    }

    pub fn reject_agent_control(
        &mut self,
        agent_id: &str,
        target: &crate::tui::agent_run_projection::AgentControlTarget,
        action: astra_thin_client::SessionRunAction,
        request_id: uuid::Uuid,
    ) -> bool {
        if !self.agent_control_request_matches(agent_id, target, action, request_id) {
            return false;
        }
        let Some(key) = self
            .agent_runs
            .key_for_control_target(agent_id, target)
            .map(str::to_owned)
        else {
            return false;
        };
        self.agent_runs
            .get_mut(&key)
            .is_some_and(AgentRunProjection::reject_control)
    }

    /// Commit a single-line banner into scrollback confirming how many local
    /// agents received cancellation intent from the latest Ctrl+C.
    /// No-op when `count == 0` so a normal Ctrl+C (no live tasks)
    /// doesn't clutter the transcript. Terminal agent events remain the sole
    /// authority for claiming that an agent has actually stopped.
    pub fn commit_cancel_requested_banner(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        let noun = if count == 1 {
            "local agent"
        } else {
            "local agents"
        };
        let msg = format!("Stopping {count} {noun}…");
        self.commit_cell(Box::new(SystemCell::warning(msg)));
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub(crate) fn set_explain_verbose(&mut self, verbose: bool) {
        self.explain_analyze_verbose = verbose;
    }

    /// Restore every presentation preference when a session/login replaces the
    /// widget; report format must not silently revert to the constructor default.
    pub(crate) fn restore_explain_preferences(
        &mut self,
        verbose: bool,
        config: &astra_config::runtime_config::ExplainConfig,
    ) {
        self.set_explain_verbose(verbose);
        self.set_explain_report_format(config.effective_report_format());
    }

    pub(crate) fn set_explain_report_format(
        &mut self,
        format: astra_config::runtime_config::ExplainReportFormat,
    ) {
        self.explain_analyze_report_format = format;
    }

    #[cfg(test)]
    pub(crate) fn explain_report_format_for_test(
        &self,
    ) -> astra_config::runtime_config::ExplainReportFormat {
        self.explain_analyze_report_format
    }

    fn commit_explain_analyze_projection(&mut self) {
        let pending = std::mem::take(&mut self.explain_analyze_snapshot_pending);
        let detached = !std::mem::take(&mut self.explain_analyze_detaches).is_empty();
        let delivery_degraded =
            std::mem::take(&mut self.explain_analyze_delivery_degraded) || pending || detached;
        let events = self.explain_analyze_events.take();
        if events.is_none() && !delivery_degraded {
            return;
        }
        let events = events.unwrap_or_default();
        if events.is_empty() {
            let reason = if delivery_degraded {
                "Explain Analyze stream delivery was interrupted before runtime facts could be recovered."
            } else {
                "No Explain Analyze runtime facts were captured."
            };
            if let Err(error) = crate::explain_analyze_artifact::mark_unavailable(
                &self.session_id,
                None,
                None,
                reason,
            ) {
                tracing::warn!("failed to record unavailable Explain Analyze artifact: {error}");
            }
            if delivery_degraded {
                self.commit_cell(Box::new(SystemCell::warning(format!(
                    "Explain Analyze · incomplete · {reason}"
                ))));
            }
            return;
        }

        let mut graph = astra_turn_types::ExplainAnalyzeGraphV1::default();
        for fact in &events {
            graph.apply(fact.clone());
        }
        graph.finish_ingest();
        let mut publication_error = None;
        let publication = match crate::explain_analyze_artifact::persist_rendered_report(
            &self.session_id,
            &events,
            &graph,
            delivery_degraded,
            self.explain_analyze_report_format,
            self.explain_analyze_verbose,
        ) {
            Ok(publication) => publication,
            Err(error) => {
                tracing::warn!("failed to persist Explain Analyze artifact: {error}");
                publication_error = Some(error);
                None
            }
        };
        if !graph.nodes().is_empty() {
            self.commit_cell(Box::new(ExplainAnalyzeCell::new(
                graph,
                delivery_degraded,
                self.explain_analyze_verbose,
            )));
        }
        if let Some(publication) = publication {
            let notice = publication.user_notice();
            let cell = if publication.render_error.is_some() {
                SystemCell::warning(notice)
            } else {
                SystemCell::info(notice)
            };
            let cell = if let Some(link) = publication.user_link() {
                cell.with_link(link)
            } else {
                cell
            };
            self.commit_concurrent_system(cell);
        }
        if let Some(error) = publication_error {
            self.commit_concurrent_system(SystemCell::warning(format!(
                "Explain Analyze artifact unavailable: {error}"
            )));
        }
    }

    pub fn history(&self) -> &[Arc<dyn HistoryCell>] {
        &self.history
    }

    pub(crate) fn history_cell_id(&self, index: usize) -> u64 {
        debug_assert_eq!(self.history.len(), self.history_cell_ids.len());
        self.history_cell_ids[index]
    }

    pub fn active_cell(&self) -> Option<&dyn HistoryCell> {
        self.active_cell.as_deref()
    }

    /// The most recent root output can be visible before the session
    /// commits it. Do not walk past another tool, thought or user prompt.
    pub(crate) fn current_reply_body(&self) -> Option<String> {
        let cell = self.active_cell().or_else(|| {
            self.history
                .iter()
                .skip(self.root_stream_history_start)
                .rev()
                .map(Arc::as_ref)
                .find(|cell| cell_kind(*cell) != CellKind::System)
        })?;
        let text = cell
            .as_any_ref()
            .downcast_ref::<AssistantCell>()?
            .clipboard_body();
        (!text.trim().is_empty()).then_some(text)
    }

    pub(crate) fn latest_parked_tool(&self) -> Option<&dyn HistoryCell> {
        let id = self.parked_tool_order.last()?;
        self.parked_tools.get(id).map(|parked| parked.cell.as_ref())
    }

    pub(crate) fn active_cell_id(&self) -> Option<u64> {
        debug_assert_eq!(self.active_cell.is_some(), self.active_cell_id.is_some());
        self.active_cell_id
    }

    /// Drain cells added since the last call. The outer loop uses
    /// this to know which cells to flush into the terminal
    /// scrollback since the previous frame. Invariant: the
    /// returned cells are in the same order they were committed.
    ///
    /// Keeping a "consumed" watermark rather than a queue avoids
    /// copying; callers consume by iterating the returned slice.
    pub fn drain_new_committed(&mut self) -> Vec<Arc<dyn HistoryCell>> {
        let out = self.history[self.committed_watermark..].to_vec();
        self.committed_watermark = self.history.len();
        out
    }

    /// Reset the commit watermark to the current history length.
    /// Used on resume so replayed cells don't get reflushed.
    pub fn mark_all_flushed(&mut self) {
        self.committed_watermark = self.history.len();
    }

    /// Find the last committed `UserCell` and return its text, along
    /// with the number of history entries from that cell onward
    /// (caller may want to also truncate its own model-visible
    /// history, e.g. `state.history`, by the matching turn count).
    ///
    /// Does NOT mutate the widget — this is a pure query. The display
    /// scrollback is already painted to the terminal and cannot be
    /// unwritten; the caller decides what state (if any) to
    /// invalidate. Composer history search is owned by `ChatComposer`;
    /// this query remains scoped to the current widget transcript.
    pub fn last_user_text(&self) -> Option<String> {
        use super::history_cell::user::UserCell;
        self.history
            .iter()
            .rev()
            .find_map(|c| c.as_any_ref().downcast_ref::<UserCell>())
            .map(|cell| cell.text().to_string())
    }

    /// Swap the backing session id.
    ///
    /// Canonical transcript ownership is the session journal. The widget only
    /// uses this identity for live projection and never writes a competing
    /// per-cell transcript file.
    pub fn set_session_id(&mut self, sid: impl Into<String>) {
        let sid = sid.into();
        if self.session_id != sid {
            self.active_root_run_id = None;
            self.local_rtk_runs.clear();
            self.session_id = sid;
        }
    }

    pub(crate) fn local_rtk_runs(&self) -> &std::collections::HashSet<(String, String)> {
        &self.local_rtk_runs
    }

    pub(crate) fn active_root_binding(&self) -> Option<(&str, &str)> {
        Some((
            self.session_id.as_str(),
            self.active_root_run_id.as_deref()?,
        ))
        .filter(|(session_id, _)| !session_id.trim().is_empty())
    }

    pub(crate) fn begin_root_stream(&mut self) {
        self.active_root_run_id = None;
        self.root_stream_history_start = self.history.len();
    }

    pub(crate) fn root_suffix_cell(&self) -> Option<(u64, &dyn HistoryCell, Option<&str>)> {
        if let Some(cell) = self.active_cell() {
            return Some((
                self.active_cell_id()?,
                cell,
                self.active_tool_use_id.as_deref().or_else(|| {
                    cell.as_any_ref()
                        .downcast_ref::<TaskCell>()
                        .map(|task| task.tool_use_id.as_str())
                }),
            ));
        }
        let (index, cell) = self
            .history
            .iter()
            .enumerate()
            .skip(self.root_stream_history_start)
            .rev()
            .find(|(_, cell)| {
                cell.as_any_ref().is::<ToolCell>()
                    || cell.as_any_ref().is::<TaskCell>()
                    || cell.as_any_ref().is::<AssistantCell>()
                    || cell.as_any_ref().is::<ReasoningCell>()
            })?;
        if !cell.as_any_ref().is::<ToolCell>() && !cell.as_any_ref().is::<TaskCell>() {
            return None;
        }
        let id = self.history_cell_id(index);
        let call_id = self
            .settled_tool_cell_ids
            .iter()
            .find_map(|((_, call_id), cell_id)| (*cell_id == id).then_some(call_id.as_str()))
            .or_else(|| {
                cell.as_any_ref()
                    .downcast_ref::<TaskCell>()
                    .map(|task| task.tool_use_id.as_str())
            });
        Some((id, cell.as_ref(), call_id))
    }

    /// Replay a previously-persisted turn stream into `history`.
    /// Used by the Phase 4 resume path. Cells land already
    /// finalised — no live state, no further mutation.
    ///
    pub fn replay(&mut self, events: Vec<TurnEvent>) {
        for ev in events {
            if let Some(cell) = cell_from_persist(ev) {
                let id = self.allocate_cell_id();
                self.history.push(cell.into());
                self.history_cell_ids.push(id);
            }
        }
    }

    /// Commit a free-standing `SystemCell` — slash-command responses,
    /// info banners, inline errors, etc. Goes into local scrollback only;
    /// control-plane UI rows never become prompt-facing transcript history.
    ///
    pub fn commit_system(&mut self, cell: SystemCell) {
        self.commit_transcript_boundary(); // finalise anything live first
        self.commit_cell(Box::new(cell));
    }

    /// Commit a complete response produced by the explicit Work continuation
    /// surface. Work turns have their own canonical transcript and lifecycle;
    /// this method only projects the final Markdown into the current TUI and
    /// never changes the local Session identity or runs local tools.
    pub(crate) fn commit_work_response(&mut self, markdown: impl Into<String>) {
        self.commit_transcript_boundary();
        self.commit_cell(Box::new(AssistantCell::from_markdown(markdown)));
    }

    /// Append a runtime-owned lifecycle projection without claiming that the
    /// currently executing tool has ended. Use this for concurrent work
    /// receipts, handoffs and context notices. Conversational messages retain the
    /// serial `commit_system` boundary above.
    pub(crate) fn commit_concurrent_system(&mut self, cell: SystemCell) {
        self.commit_cell(Box::new(cell));
    }

    pub(crate) fn commit_recovered_guidance(
        &mut self,
        cell: super::history_cell::recovered_guidance::RecoveredGuidanceCell,
    ) {
        self.commit_cell(Box::new(cell));
    }

    /// Claim a parent-directed communication receipt before projecting it
    /// into the parent transcript. The same logical message may arrive first
    /// from a local child stream and later from a durable observer; both
    /// routes share the protocol message id and must produce one visible
    /// receipt. Empty ids are malformed/unrecoverable identities, so retain
    /// the event rather than collapsing unrelated messages together.
    pub(crate) fn claim_parent_communication_notice(&mut self, message_id: &str) -> bool {
        if message_id.trim().is_empty() {
            return true;
        }
        if !self
            .parent_communication_notice_ids
            .insert(message_id.to_string())
        {
            return false;
        }
        self.parent_communication_notice_order
            .push_back(message_id.to_string());
        while self.parent_communication_notice_order.len() > RECENT_SETTLED_TOOL_USE_ID_LIMIT {
            if let Some(expired) = self.parent_communication_notice_order.pop_front() {
                self.parent_communication_notice_ids.remove(&expired);
            }
        }
        true
    }

    /// Show a local warning without mixing a UI-health issue into canonical
    /// conversation history.
    pub(crate) fn commit_ephemeral_warning(&mut self, message: impl Into<String>) {
        let id = self.allocate_cell_id();
        self.history
            .push(box_into_arc(Box::new(SystemCell::ephemeral_warning(
                message,
            ))));
        self.history_cell_ids.push(id);
    }

    /// Preserve the conversational ordering of a mid-turn user message
    /// without treating any still-running tool as complete.
    pub fn commit_applied_user_intent(
        &mut self,
        _intent_id: impl Into<String>,
        _delivery: astra_turn_types::UserIntentDelivery,
        _status: astra_turn_types::UserIntentStatus,
        text: impl Into<String>,
        command_input: Option<String>,
    ) {
        if matches!(
            self.active_cell.as_deref().map(cell_kind),
            Some(CellKind::Assistant | CellKind::Reasoning)
        ) {
            self.commit_active();
        }
        let mut cell = UserCell::submitted(text);
        if let Some(command) = command_input {
            cell = cell.with_command_input(command);
        }
        self.commit_cell(Box::new(cell));
    }

    /// Single choke-point for routing events into state mutation.
    /// Any `AppEvent` emitted by the outer loop MUST go through
    /// here — nothing else in the TUI reaches into `history` or
    /// `active_cell`.
    pub fn handle_event(&mut self, ev: AppEvent) {
        match ev {
            AppEvent::User(cell) => self.on_user_submit(cell),
            AppEvent::Wire(we) => self.handle_wire(*we),
        }
    }

    fn handle_wire(&mut self, ev: WireEvent) {
        match ev {
            WireEvent::RunBound(run_id) => {
                if !run_id.trim().is_empty() && self.active_root_run_id.is_none() {
                    self.active_root_run_id = Some(run_id);
                }
            }
            WireEvent::RecoveredAnswer {
                model_item_id,
                text,
            } => self.on_recovered_answer(&text, model_item_id.as_deref()),
            WireEvent::AnswerDelta {
                model_item_id,
                text,
            } => self.on_answer_delta(&text, model_item_id.as_deref()),
            WireEvent::ReasoningDelta {
                model_item_id,
                text,
            } => self.on_reasoning_delta(&text, model_item_id.as_deref()),
            WireEvent::ReasoningDone => self.on_reasoning_done(),
            WireEvent::ToolStarted {
                name,
                description,
                tool_use_id,
                parent_tool_use_id,
            } => self.on_tool_started(name, description, tool_use_id, parent_tool_use_id),
            WireEvent::AgentControlStarted {
                action,
                label,
                tool_use_id,
                agent_id,
                fanout_slot,
                fanout_title,
            } => self.on_agent_control_started(
                action,
                label,
                tool_use_id,
                agent_id,
                fanout_slot,
                fanout_title,
            ),
            WireEvent::ToolCompleted {
                run_id,
                name,
                description,
                status,
                duration_ms,
                output_summary,
                output,
                tool_use_id,
                parent_tool_use_id,
            } => self.on_tool_completed(
                run_id,
                name,
                description,
                status,
                duration_ms,
                output_summary,
                output,
                tool_use_id,
                parent_tool_use_id,
            ),
            WireEvent::AgentControlCompleted {
                action,
                label,
                status,
                duration_ms,
                output,
                tool_use_id,
                agent_id,
            } => self.on_agent_control_completed(
                action,
                label,
                status,
                duration_ms,
                output.as_deref(),
                tool_use_id,
                agent_id,
            ),
            WireEvent::ToolOutput { name, lines, bytes } => {
                self.on_tool_output(&name, lines, bytes)
            }
            WireEvent::AgentLive(event) => self.on_agent_live_event(event),
            WireEvent::AgentLiveBatch(events) => {
                for event in events {
                    self.on_agent_live_event(event);
                }
            }
            WireEvent::AgentLiveGap(gap) => self.on_agent_live_gap(gap),
            WireEvent::AgentCommunication(event) => {
                self.agent_runs.record_communication(&event);
            }
            WireEvent::RunInterrupted(msg) => self.on_run_interrupted(msg),
            WireEvent::TurnComplete(stats) => self.on_turn_complete(*stats),
            WireEvent::TurnError(msg) => self.on_turn_error(msg),
            WireEvent::SystemWarning(msg) => self.on_system_warning(msg),
            WireEvent::SystemInfo(msg) => self.on_system_info(msg),
            WireEvent::ExplainAnalyze(fact) => self.on_explain_analyze(fact),
            WireEvent::ExplainAnalyzeRecovery {
                run_id,
                events,
                complete,
            } => {
                if complete {
                    let by_id: std::collections::HashMap<_, _> = events
                        .iter()
                        .map(|fact| (fact.event_id.as_str(), fact))
                        .collect();
                    let recovered = self.explain_analyze_events.as_ref().is_none_or(|existing| {
                        existing
                            .iter()
                            .filter(|fact| fact.run_id == run_id)
                            .all(|fact| by_id.get(fact.event_id.as_str()).copied() == Some(fact))
                    });
                    if recovered {
                        self.explain_analyze_detaches.remove(&run_id);
                    }
                } else {
                    self.explain_analyze_detaches.insert(run_id);
                }
                self.on_explain_analyze_snapshot(events, false);
            }
            WireEvent::ExplainAnalyzeSnapshot {
                events,
                delivery_degraded,
            } => self.on_explain_analyze_snapshot(events, delivery_degraded),
            WireEvent::ExplainAnalyzeGap => self.explain_analyze_snapshot_pending = true,
            WireEvent::VerdictReport(items) => self.on_verdict_report(items),
            WireEvent::Compaction(event) => {
                if let Some(notice) = event.user_notice() {
                    self.commit_concurrent_system(SystemCell::info(notice.to_owned()));
                }
            }
        }
    }

    // ── Event handlers ───────────────────────────────────────────

    fn on_user_submit(&mut self, cell: UserCell) {
        // A new user turn implicitly finalises any live cell — the
        // previous turn is over whether it committed itself cleanly
        // or not. This includes BOTH the single active_cell slot
        // (assistant streaming, reasoning, single tools) AND every
        // parallel TaskCell still living in `live_tasks` from an
        // abnormally-ended prior turn (server stream drop with no
        // TurnComplete). Without draining live_tasks here, those
        // orphans would persist into the new turn and be misattributed to
        // that turn's transcript snapshot.
        self.commit_transcript_boundary();
        self.commit_explain_analyze_projection();
        self.drain_all_live_tasks();
        self.end_turn_agent_observation();
        self.commit_cell(Box::new(cell));
    }

    /// Finalize and commit every still-live parallel TaskCell.
    /// Each is `finalize()`d (Running → Unconfirmed) and moved into
    /// history in spawn order. Used by both
    /// `on_user_submit` (orphan cleanup across abnormal turn ends)
    /// and `on_turn_complete` (normal end-of-turn drain).
    fn drain_all_live_tasks(&mut self) {
        let stuck_ids: Vec<String> = std::mem::take(&mut self.live_task_order);
        for id in stuck_ids {
            if let Some(mut tc) = self.live_tasks.remove(&id) {
                tc.finalize();
                self.commit_cell(tc);
            }
        }
        debug_assert!(self.live_tasks.is_empty());
        self.in_flight_agent_tool_use_ids.clear();
        self.cancelling_agent_tool_use_ids.clear();
    }

    /// Finalize tool calls whose terminal event never arrived. Absence of a
    /// receipt proves neither success nor failure, so `ToolCell::finalize`
    /// persists these as uncertain while retaining one row per call id.
    fn drain_all_parked_tools(&mut self) {
        let stuck_ids = std::mem::take(&mut self.parked_tool_order);
        for id in stuck_ids {
            if let Some(mut parked) = self.parked_tools.remove(&id) {
                parked.cell.finalize();
                self.commit_cell_with_id(parked.cell, parked.cell_id);
                self.remember_settled_tool_use_id(parked.run_id, id, Some(parked.cell_id));
            }
        }
        debug_assert!(self.parked_tools.is_empty());
    }

    fn end_turn_agent_observation(&mut self) {
        // A parent turn boundary says nothing about a child Agent's terminal
        // outcome. Keep the run projection, degrade only active live-stream
        // observations. Terminal history remains available to the Workbench;
        // the durable server snapshot is the only bounded authority.
        self.agent_runs.mark_active_unconfirmed();
    }

    fn on_recovered_answer(&mut self, text: &str, id: Option<&str>) {
        let mut remaining = text;
        if let Some(id) = id {
            // The durable projection preserves the model item identity. Only
            // reconcile bytes already rendered for that exact item.
            for cell in self.history.iter().skip(self.root_stream_history_start) {
                if let Some(answer) = cell.as_any_ref().downcast_ref::<AssistantCell>()
                    && answer.model_item_id.as_deref() == Some(id)
                {
                    remaining = remaining.strip_prefix(answer.source()).unwrap_or(remaining);
                }
            }
        } else if !text.is_empty()
            && self.active_cell.as_deref().is_some_and(|cell| {
                cell.as_any_ref().is::<AssistantCell>() && cell.model_item_id().is_none()
            })
        {
            // Without identity, preserve the partial cell and recovered answer
            // separately instead of guessing from their text.
            self.commit_active();
        }

        let active_reconciled = self
            .active_cell
            .as_mut()
            .and_then(|cell| cell.as_any_mut().downcast_mut::<AssistantCell>())
            .is_some_and(|answer| {
                let same_item = id.is_some_and(|id| answer.model_item_id.as_deref() == Some(id));
                if same_item {
                    answer.reconcile_text(remaining);
                    true
                } else {
                    false
                }
            });
        if !active_reconciled && !remaining.is_empty() {
            self.on_answer_delta(remaining, id);
        }
    }

    fn on_answer_delta(&mut self, delta: &str, model_item_id: Option<&str>) {
        // A tool can remain live while the model speaks. Keep its existing
        // keyed projection rather than hiding the answer or finalizing it.
        self.park_active_tool();
        // Tokens can begin flowing while another stream-owned cell is still
        // live. The single active-cell slot is type-stable: append to an
        // AssistantCell, or commit the old lane before opening the answer.
        if self
            .active_cell
            .as_deref()
            .map(cell_kind)
            .is_some_and(|kind| kind != CellKind::Assistant)
            || self
                .active_cell
                .as_deref()
                .is_some_and(|cell| cell.model_item_id() != model_item_id)
        {
            self.commit_active();
        }

        // Create the AssistantCell on first delta if needed.
        if !matches!(
            self.active_cell.as_deref().map(cell_kind),
            Some(CellKind::Assistant)
        ) {
            let cell = AssistantCell::new_streaming().with_model_item(model_item_id, || {
                chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            });
            self.install_active_cell(Box::new(cell));
        }

        if let Some(cell) = self.active_cell.as_mut()
            && let Some(ac) = cell.as_any_mut().downcast_mut::<AssistantCell>()
        {
            ac.push_delta(delta);
        }
    }

    fn on_reasoning_delta(&mut self, delta: &str, model_item_id: Option<&str>) {
        if let Some(id) = model_item_id.filter(|id| !id.trim().is_empty())
            && self.active_cell.as_deref().is_some_and(|cell| {
                cell_kind(cell) == CellKind::Assistant && cell.model_item_id() == Some(id)
            })
        {
            let reasoning = self
                .late_reasoning
                .get_or_insert_with(|| ReasoningCell::for_interleaved_answer(id));
            reasoning.push_delta(delta);
            return;
        }
        self.park_active_tool();
        // Reasoning can resume or arrive after visible answer/tool output from
        // providers that interleave lanes. Keep the active-cell slot type-stable
        // instead of asserting on a legitimate ordering variant.
        if self
            .active_cell
            .as_deref()
            .map(cell_kind)
            .is_some_and(|kind| kind != CellKind::Reasoning)
            || self
                .active_cell
                .as_deref()
                .is_some_and(|cell| cell.model_item_id() != model_item_id)
        {
            self.commit_active();
        }

        if !matches!(
            self.active_cell.as_deref().map(cell_kind),
            Some(CellKind::Reasoning)
        ) {
            let mut cell = ReasoningCell::new_streaming();
            cell.model_item_id = model_item_id.map(str::to_owned);
            self.install_active_cell(Box::new(cell));
        }

        if let Some(cell) = self.active_cell.as_mut()
            && let Some(rc) = cell.as_any_mut().downcast_mut::<ReasoningCell>()
        {
            rc.push_delta(delta);
        }
    }

    fn commit_late_reasoning(&mut self) {
        if let Some(mut reasoning) = self.late_reasoning.take()
            && !reasoning.text().trim().is_empty()
        {
            reasoning.finalize();
            self.commit_cell(Box::new(reasoning));
        }
    }

    fn on_reasoning_done(&mut self) {
        // A text delta can also stop the spinner. Keep any late reasoning with
        // its active answer until the model item is committed.
        if matches!(
            self.active_cell.as_deref().map(cell_kind),
            Some(CellKind::Tool)
        ) {
            return;
        }
        // Only flips the reasoning cell's live flag; the cell
        // stays in `active_cell` because the model might still
        // emit the answer, and keeping it there avoids an extra
        // commit+rebuild round-trip if it does.
        if let Some(cell) = self.active_cell.as_mut()
            && let Some(rc) = cell.as_any_mut().downcast_mut::<ReasoningCell>()
        {
            rc.finalize();
            // Reasoning is done — commit it so the answer can land
            // as its own cell. Keeps the scrollback readable as
            // discrete turns rather than one blob.
            self.commit_active();
            self.restore_latest_parked_tool();
        }
    }

    fn on_tool_started(
        &mut self,
        name: String,
        description: String,
        tool_use_id: String,
        parent_tool_use_id: Option<String>,
    ) {
        let current_key = (self.active_root_run_id.clone(), tool_use_id.clone());
        if !is_agent_tool(&name) && self.settled_tool_use_ids.contains(&current_key) {
            return;
        }
        // Nested calls belong to the execution that emitted them. Child
        // agents have their own AgentLive transcript; projecting these events
        // into the root transcript creates duplicate rows and leaks child
        // activity before (or without) structured agent metadata.
        if parent_tool_use_id.is_some() {
            return;
        }
        if name == "agent_fanout" {
            self.fanout_launch_baselines.insert(
                tool_use_id.clone(),
                self.agent_runs.runs.keys().cloned().collect(),
            );
        }
        // Agent lifecycle is populated only by the structured
        // AgentControl* events. Generic tool descriptions remain display
        // text and are never parsed as a control protocol.
        let agent_spawn_backgroundable = name == "agent"
            && self.agent_runs.action_for_tool_use(&tool_use_id) == Some(AgentControlAction::Spawn);

        if is_agent_tool(&name) {
            // PARALLEL-SAFE: each task tool gets its OWN live slot
            // keyed by tool_use_id. Spawning agent B no longer
            // commits agent A — both stay live concurrently. The
            // renderer handles multi-display via `live_task_ids()`.
            if !self
                .in_flight_agent_tool_use_ids
                .iter()
                .any(|s| s == &tool_use_id)
            {
                self.in_flight_agent_tool_use_ids.push(tool_use_id.clone());
            }
            // Idempotent on duplicate ToolStarted (replay / retry):
            // first event wins on identity; subsequent events for the
            // same id update the description. Children/status are
            // preserved (a duplicate ToolStarted never resets them).
            if let Some(existing) = self.live_tasks.get_mut(&tool_use_id) {
                existing.description = description;
                existing.set_ctrl_b_background_hint(agent_spawn_backgroundable);
            } else {
                let mut task = TaskCell::new_running(tool_use_id.clone(), description);
                task.set_ctrl_b_background_hint(agent_spawn_backgroundable);
                self.live_task_order.push(tool_use_id.clone());
                self.live_tasks.insert(tool_use_id.clone(), Box::new(task));
            }
        } else {
            // Duplicate starts can be produced by replay/reconnect or by two
            // observations of the same execution boundary. They update the
            // existing projection and must not manufacture a failed row.
            if self.active_tool_use_id.as_deref() == Some(tool_use_id.as_str())
                && let Some(cell) = self.active_cell.as_mut()
                && let Some(tool) = cell.as_any_mut().downcast_mut::<ToolCell>()
            {
                tool.name = name;
                tool.description = description;
                return;
            }
            if let Some(parked) = self.parked_tools.get_mut(&tool_use_id)
                && let Some(tool) = parked.cell.as_any_mut().downcast_mut::<ToolCell>()
            {
                tool.name = name;
                tool.description = description;
                return;
            }

            // Parallel batches emit all starts before any completion. Park the
            // preceding live tool by identity instead of finalizing it merely
            // because another sibling became the compact viewport tail.
            let parked_tool = self.park_active_tool();
            // An assistant/reasoning lane cannot overlap the first tool start;
            // close it only after the tool-specific parking path had a chance
            // to preserve a still-running call.
            if !parked_tool {
                self.commit_active();
            }
            let mut cell = ToolCell::new_running(name, description);
            if cell.name == "bash" && self.bash_background_hint_enabled {
                cell.set_ctrl_b_background_hint(true);
            }
            self.install_active_cell(Box::new(cell));
            self.active_tool_use_id = Some(tool_use_id);
            self.active_tool_run_id = self.active_root_run_id.clone();
        }
    }

    /// Route a `ToolOutput` progress tick to the currently active
    /// ToolCell.
    fn on_tool_output(&mut self, name: &str, lines: u64, bytes: u64) {
        if let Some(cell) = self.active_cell.as_mut()
            && let Some(tc) = cell.as_any_mut().downcast_mut::<ToolCell>()
            && tc.name == name
        {
            tc.set_progress(lines, bytes);
        }
        for parked in self.parked_tools.values_mut() {
            if let Some(tc) = parked.cell.as_any_mut().downcast_mut::<ToolCell>()
                && tc.name == name
            {
                tc.set_progress(lines, bytes);
            }
        }
    }

    fn on_agent_control_started(
        &mut self,
        action: String,
        label: String,
        tool_use_id: String,
        agent_id: Option<String>,
        fanout_slot: Option<astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity>,
        fanout_title: Option<String>,
    ) {
        let Some(action) = AgentControlAction::from_wire(&action) else {
            return;
        };
        if action == AgentControlAction::GetResult {
            // Waiting for a result observes a run; it does not create one.
            return;
        }
        let fanout_membership =
            fanout_slot.map(|slot| agent_fanout_membership(slot, fanout_title.as_deref(), &label));
        let provisional = provisional_agent_key(&tool_use_id);
        let existing_key = self
            .agent_runs
            .key_for_tool_use(&tool_use_id)
            .map(str::to_string);
        let key = agent_id
            .or_else(|| existing_key.clone())
            .unwrap_or_else(|| provisional.clone());
        if let Some(existing) = self
            .agent_runs
            .key_for_tool_use(&tool_use_id)
            .map(str::to_string)
            && existing != key
        {
            self.agent_runs.rename(&existing, key.clone());
        }
        let label_kind = AgentRunLabelKind::TaskDescription;
        if self.agent_runs.contains_key(&key) {
            if let Some(projection) = self.agent_runs.get_mut(&key) {
                projection.set_label(label, label_kind);
            }
            self.agent_runs
                .bind_tool_use(&tool_use_id, key.clone(), action);
        } else {
            self.agent_runs.ensure_for_tool_use(
                key.clone(),
                label,
                label_kind,
                AgentRunState::observed(AgentRunStatus::Starting),
                &tool_use_id,
                action,
            );
        }
        self.agent_runs
            .set_fanout_membership(&key, fanout_membership);
    }

    #[allow(clippy::too_many_arguments)]
    fn on_agent_control_completed(
        &mut self,
        action: String,
        label: String,
        status: String,
        duration_ms: u64,
        output: Option<&str>,
        tool_use_id: String,
        event_agent_id: Option<String>,
    ) {
        let Some(control_action) = AgentControlAction::from_wire(&action) else {
            return;
        };
        let parsed = output.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
        let canonical_run_id = parsed
            .as_ref()
            .and_then(|value| value.get("run_id"))
            .and_then(serde_json::Value::as_str)
            .filter(|run_id| !run_id.trim().is_empty())
            .map(ToString::to_string);
        let transcript_target = parsed
            .as_ref()
            .and_then(|value| value.get("transcript_location"))
            .and_then(serde_json::Value::as_str)
            .and_then(|value| transcript_target_from_wire(Some(value)));
        let surface = AgentControlSurface::from_wire(&action, &status, parsed.as_ref());
        let agent_id = event_agent_id.or_else(|| surface.agent_id().map(str::to_string));
        let provisional = provisional_agent_key(&tool_use_id);
        if control_action == AgentControlAction::GetResult && canonical_run_id.is_none() {
            self.agent_runs.control_bindings.remove(&tool_use_id);
            // Without execution identity, do not assign the result to a run.
            return;
        }
        let key = match (agent_id.as_deref(), canonical_run_id.as_deref()) {
            (agent_id, Some(run_id)) if control_action == AgentControlAction::GetResult => self
                .agent_runs
                .key_for_run_id(run_id)
                .map(str::to_owned)
                .unwrap_or_else(|| match agent_id {
                    Some(id) if !self.agent_runs.contains_key(id) => id.to_owned(),
                    _ => run_id.to_owned(),
                }),
            (Some(agent_id), Some(run_id)) => {
                self.agent_runs.reconcile_agent_identity(agent_id, run_id)
            }
            _ => agent_id
                .clone()
                .or_else(|| {
                    self.agent_runs
                        .key_for_tool_use(&tool_use_id)
                        .map(str::to_string)
                })
                .unwrap_or_else(|| provisional.clone()),
        };
        if control_action == AgentControlAction::Spawn
            && agent_id.is_none()
            && matches!(
                surface.outcome(),
                AgentControlOutcome::Failed(
                    agent_control_surface::AgentControlFailureKind::ToolFailed
                )
            )
        {
            self.agent_runs.remove(&provisional);
            return;
        }
        if control_action == AgentControlAction::Spawn
            && key != provisional
            && self.agent_runs.contains_key(&provisional)
            && canonical_run_id
                .as_deref()
                .is_none_or(|run_id| self.agent_runs.can_bind_run(&provisional, run_id))
        {
            self.agent_runs.rename(&provisional, key.clone());
        }
        let (label, label_kind) = if let Some(description) = parsed
            .as_ref()
            .and_then(|value| value.get("description"))
            .and_then(serde_json::Value::as_str)
            .filter(|description| !description.trim().is_empty())
        {
            (description.to_string(), AgentRunLabelKind::TaskDescription)
        } else if control_action == AgentControlAction::Spawn {
            (label, AgentRunLabelKind::TaskDescription)
        } else {
            (
                agent_display_name(&key, surface.display_name_hint()),
                AgentRunLabelKind::RoutingFallback,
            )
        };
        if !self.agent_runs.contains_key(&key) {
            // A failed spawn control call without an assigned Agent identity
            // never created an Agent run. Its generic ToolCell carries the
            // failure; the Agent monitor must not synthesize a failed child.
            self.agent_runs.ensure(
                key.clone(),
                label.clone(),
                label_kind,
                AgentRunState::unconfirmed(AgentRunStatus::Running),
            );
        }
        if control_action == AgentControlAction::GetResult {
            // Bind the observation to the exact run named by the receipt.
            self.agent_runs.control_bindings.insert(
                tool_use_id.clone(),
                AgentControlBinding {
                    run_key: key.clone(),
                    action: control_action,
                },
            );
        } else {
            self.agent_runs
                .bind_tool_use(&tool_use_id, key.clone(), control_action);
        }
        let Some(projection) = self.agent_runs.get_mut(&key) else {
            return;
        };
        projection.set_label(label, label_kind);
        if let Some(run_id) = canonical_run_id {
            projection.set_runtime_metadata(
                AgentProjectionSource::LiveStream,
                AgentRunKind::Agent,
                run_id,
                projection.parent_run_id.clone(),
                projection.depth,
                projection.reported_child_agents,
            );
        }
        if let Some(transcript_target) = transcript_target {
            projection.set_transcript_target(AgentProjectionSource::LiveStream, transcript_target);
        }

        match surface.outcome() {
            AgentControlOutcome::Completed => {
                if projection.set_state(AgentRunState::observed(AgentRunStatus::Completed)) {
                    complete_agent_cell(
                        &mut projection.detail,
                        duration_ms,
                        parsed.as_ref(),
                        output,
                    );
                }
            }
            AgentControlOutcome::Failed(kind) => {
                use agent_control_surface::AgentControlFailureKind;
                let message = surface.failure_message();
                match kind {
                    AgentControlFailureKind::AgentFailed => {
                        if projection.set_state(AgentRunState::observed(AgentRunStatus::Failed)) {
                            fail_agent_cell(
                                &mut projection.detail,
                                duration_ms,
                                parsed.as_ref(),
                                message.as_deref().unwrap_or("agent failed"),
                            );
                        }
                    }
                    AgentControlFailureKind::Interrupted => {
                        if projection
                            .set_state(AgentRunState::observed(AgentRunStatus::Interrupted))
                        {
                            let message =
                                message.unwrap_or_else(|| "agent interrupted".to_string());
                            let summary = crate::tui::agent_control_status::agent_control_result_output_summary(
                                parsed.as_ref(),
                                output,
                            )
                            .or_else(|| Some(message.clone()));
                            projection.detail.complete(
                                "interrupted",
                                duration_ms,
                                summary,
                                Some(message),
                            );
                        }
                    }
                    AgentControlFailureKind::TimedOut | AgentControlFailureKind::ToolFailed => {
                        projection.mark_unconfirmed_if_active();
                        if let Some(message) = message {
                            append_agent_live_output(
                                &mut projection.detail,
                                &format!("\n{message}\n"),
                            );
                        }
                    }
                }
            }
            AgentControlOutcome::Cancelled => {
                let fallback = surface
                    .cancelled_reason()
                    .unwrap_or("agent cancelled")
                    .to_string();
                if projection.set_state(AgentRunState::observed(AgentRunStatus::Cancelled)) {
                    projection.detail.complete(
                        "cancelled",
                        duration_ms,
                        Some(fallback.clone()),
                        Some(fallback),
                    );
                }
            }
            AgentControlOutcome::Running => {
                if projection.set_state(AgentRunState::observed(AgentRunStatus::Running))
                    && let Some(preview) = surface.running_preview()
                {
                    if projection
                        .detail
                        .output_summary
                        .as_deref()
                        .is_some_and(|s| !s.is_empty())
                    {
                        append_agent_live_output(&mut projection.detail, &format!("\n{preview}\n"));
                    } else {
                        projection.detail.output_summary = Some(preview);
                    }
                }
            }
            AgentControlOutcome::NoChange => {}
        }
    }

    /// Project a structured fanout launch receipt into the same run registry
    /// used by direct agent spawns. A group receipt carries the canonical
    /// `run_id` for every child; reducing it to a fanout summary would make
    /// live agents visible but their conversations unreachable.
    ///
    /// This consumes only typed receipt fields. A malformed or partial receipt
    /// creates no guessed run, and later live/server evidence can still fill
    /// any missing child independently.
    fn on_agent_fanout_launch_receipt(&mut self, output: &str) {
        let Some(receipt) =
            astra_turn_core::orchestration::agent_result_wire::agent_control_result_value(output)
        else {
            return;
        };
        let Some(group_id) = receipt
            .get("group_id")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.trim().is_empty())
        else {
            return;
        };
        let Some(target_count) = receipt
            .get("target_count")
            .and_then(serde_json::Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value > 0)
        else {
            return;
        };
        // Each response has one canonical per-child list: `agents` for launch
        // receipts and `results` for result collection. The fanout object is
        // aggregate-only, so it cannot duplicate children in the registry.
        let agents = receipt
            .get("agents")
            .and_then(serde_json::Value::as_array)
            .filter(|entries| !entries.is_empty())
            .or_else(|| {
                receipt
                    .get("results")
                    .and_then(serde_json::Value::as_array)
                    .filter(|entries| !entries.is_empty())
            });
        let Some(agents) = agents else {
            return;
        };
        let group_title = receipt
            .get("title")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .unwrap_or(group_id)
            .to_string();
        let parent_run_id = receipt
            .get("fanout")
            .and_then(|fanout| fanout.get("parent_run_id"))
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .map(ToString::to_string);
        let receipt_transcript_target = receipt
            .get("transcript_location")
            .and_then(serde_json::Value::as_str)
            .and_then(|value| transcript_target_from_wire(Some(value)));

        for agent in agents {
            let Some(agent_id) = agent
                .get("agent_id")
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .map(ToString::to_string)
            else {
                continue;
            };
            let Some(run_id) = agent
                .get("run_id")
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .map(ToString::to_string)
            else {
                continue;
            };
            let Some(state) = agent
                .get("status")
                .and_then(serde_json::Value::as_str)
                .or_else(|| {
                    agent
                        .get("result")
                        .and_then(|result| result.get("status"))
                        .and_then(serde_json::Value::as_str)
                })
                .and_then(agent_run_state_from_fanout_receipt)
            else {
                continue;
            };
            let transcript_target = agent
                .get("transcript_location")
                .and_then(serde_json::Value::as_str)
                .and_then(|value| transcript_target_from_wire(Some(value)))
                .or(receipt_transcript_target);
            let slot_index = agent
                .get("slot_index")
                .and_then(serde_json::Value::as_u64)
                .and_then(|value| usize::try_from(value).ok());
            let Some(slot_index) = slot_index.filter(|index| *index < target_count) else {
                continue;
            };
            let requested_description = agent
                .get("requested_description")
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.trim().is_empty());
            let slot_label = requested_description
                .or_else(|| {
                    agent
                        .get("id")
                        .and_then(serde_json::Value::as_str)
                        .filter(|value| !value.trim().is_empty())
                })
                .unwrap_or(agent_id.as_str());
            let membership =
                crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership {
                    group_id: group_id.to_string(),
                    group_title: group_title.clone(),
                    target_count,
                    slot_index,
                    slot_label: slot_label.to_string(),
                };
            let run_key = self.agent_runs.key_for_live_event(&agent_id, &run_id);
            let state_accepted = self.agent_runs.ensure(
                run_key.clone(),
                slot_label.to_string(),
                if requested_description.is_some() {
                    AgentRunLabelKind::TaskDescription
                } else {
                    AgentRunLabelKind::RoutingFallback
                },
                AgentRunState::observed(state),
            );
            self.agent_runs
                .set_fanout_membership(&run_key, Some(membership));
            let Some(projection) = self.agent_runs.get_mut(&run_key) else {
                continue;
            };
            projection.set_runtime_metadata(
                AgentProjectionSource::LiveStream,
                AgentRunKind::Agent,
                run_id,
                parent_run_id.clone(),
                1,
                0,
            );
            if let Some(transcript_target) = transcript_target {
                projection
                    .set_transcript_target(AgentProjectionSource::LiveStream, transcript_target);
            }
            if state_accepted
                && let Some(reason) = [
                    agent.get("terminal_reason"),
                    agent.get("finish_reason"),
                    agent.get("reason"),
                    agent.get("error"),
                    agent
                        .get("result")
                        .and_then(|result| result.get("finish_reason")),
                    agent.get("result").and_then(|result| result.get("reason")),
                    agent.get("result").and_then(|result| result.get("error")),
                ]
                .into_iter()
                .flatten()
                .filter_map(serde_json::Value::as_str)
                .map(str::trim)
                .find(|reason| !reason.is_empty())
            {
                match state {
                    AgentRunStatus::Waiting => {
                        let attention = format!("Waiting for {reason}");
                        projection.set_attention_summary(Some(attention));
                    }
                    AgentRunStatus::Failed | AgentRunStatus::Interrupted => {
                        projection.detail.error = Some(reason.to_string());
                    }
                    AgentRunStatus::Cancelled => {
                        append_terminal_reason_preserving_output(&mut projection.detail, reason);
                    }
                    _ => {}
                }
            }
        }
    }

    fn on_agent_live_event(&mut self, event: astra_turn_core::agent_live_event::AgentLiveEvent) {
        use astra_turn_core::agent_live_event::AgentLiveEventKind;

        // A control call is visible before the child runtime has allocated its
        // canonical identities. The typed start correlation closes that gap at
        // the first live boundary, so Ctrl+G opens one real conversation
        // instead of a provisional row that can never receive child output.
        if let AgentLiveEventKind::Signal(
            astra_turn_core::agent_live_event::AgentLiveSignal::RunStarted {
                spawn_tool_call_id: Some(tool_call_id),
                ..
            },
        ) = &event.kind
        {
            let run_key = self
                .agent_runs
                .reconcile_agent_identity(&event.agent_id, &event.run_id);
            if let Some(provisional_key) = self
                .agent_runs
                .key_for_tool_use(tool_call_id)
                .map(str::to_owned)
            {
                if self
                    .agent_runs
                    .can_bind_run(&provisional_key, &event.run_id)
                {
                    self.agent_runs.rename(&provisional_key, run_key);
                }
            } else {
                self.agent_runs
                    .bind_tool_use(tool_call_id, run_key, AgentControlAction::Spawn);
            }
        }

        let (routing_agent_id, routing_run_id) = if let AgentLiveEventKind::Signal(
            astra_turn_core::agent_live_event::AgentLiveSignal::AgentCommunication(communication),
        ) = &event.kind
        {
            (
                communication.observed_by.agent_id.as_str(),
                communication.observed_by.run_id.as_str(),
            )
        } else {
            (event.agent_id.as_str(), event.run_id.as_str())
        };
        let run_key = self
            .agent_runs
            .key_for_live_event(routing_agent_id, routing_run_id);
        let is_terminal_event = matches!(event.kind, AgentLiveEventKind::AgentTerminated { .. });
        if !is_terminal_event
            && self
                .agent_runs
                .get(&run_key)
                .is_some_and(|projection| projection.state.status.is_terminal())
        {
            return;
        }

        let observed_status = match &event.kind {
            AgentLiveEventKind::AgentTerminated { termination, .. } => {
                use astra_turn_core::agent_live_event::AgentLiveTermination;
                match termination {
                    AgentLiveTermination::Completed => AgentRunStatus::Completed,
                    AgentLiveTermination::Delegated => AgentRunStatus::Delegated,
                    AgentLiveTermination::Failed => AgentRunStatus::Failed,
                    AgentLiveTermination::Interrupted => AgentRunStatus::Interrupted,
                    AgentLiveTermination::Cancelled => AgentRunStatus::Cancelled,
                }
            }
            // Attention is a lifecycle fact, not just another line of live
            // output. Until the agent receives the requested input or
            // approval, the run is waiting and the workbench must make that
            // distinct from model/tool activity.
            AgentLiveEventKind::Signal(
                astra_turn_core::agent_live_event::AgentLiveSignal::AskUserPrompted { .. }
                | astra_turn_core::agent_live_event::AgentLiveSignal::ApprovalRequired { .. }
                | astra_turn_core::agent_live_event::AgentLiveSignal::ExecutionWaiting { .. },
            ) => AgentRunStatus::Waiting,
            AgentLiveEventKind::OutputDelta { .. }
            | AgentLiveEventKind::ThinkingDelta { .. }
            | AgentLiveEventKind::Status { .. }
            | AgentLiveEventKind::Signal(_)
            | AgentLiveEventKind::ToolStarted { .. }
            | AgentLiveEventKind::ToolCompleted { .. } => AgentRunStatus::Running,
        };
        let state_accepted = self.agent_runs.ensure(
            run_key.clone(),
            agent_display_name(routing_agent_id, None),
            AgentRunLabelKind::RoutingFallback,
            AgentRunState::observed(observed_status),
        );
        if is_terminal_event && !state_accepted {
            return;
        }
        {
            let Some(projection) = self.agent_runs.get_mut(&run_key) else {
                return;
            };
            projection.record_live_transcript_event(&event);
            let (event_parent_run_id, event_depth) = match &event.kind {
                AgentLiveEventKind::Signal(
                    astra_turn_core::agent_live_event::AgentLiveSignal::RunStarted {
                        parent_run_id,
                        depth,
                        ..
                    },
                ) => (parent_run_id.clone(), *depth),
                _ => (projection.parent_run_id.clone(), projection.depth),
            };
            // Every typed live event is scoped to an immutable execution run.
            // `RunStarted` is useful lineage enrichment, but it is not a
            // prerequisite for transcript identity: token/tool events can
            // legitimately arrive first or be the only events delivered.
            if projection.run_id.is_none() {
                projection.set_runtime_metadata(
                    AgentProjectionSource::LiveStream,
                    AgentRunKind::Agent,
                    routing_run_id.to_string(),
                    event_parent_run_id,
                    event_depth,
                    projection.reported_child_agents,
                );
                // A live envelope proves an execution identity, not where
                // durable history lives or who owns a control lease. Local,
                // Edge and server streams share this type, so guessing a
                // local journal or Cancel capability here would make a
                // remote run look controllable and addressable through the
                // wrong boundary. Those facts arrive through the typed start
                // event, launch receipt, local-runtime snapshot, journal
                // recovery, or durable server projection.
            }
            if let AgentLiveEventKind::Signal(
                astra_turn_core::agent_live_event::AgentLiveSignal::AgentCommunication(
                    communication,
                ),
            ) = &event.kind
            {
                match communication.direction {
                    astra_turn_types::AgentCommunicationDirection::Sent => {
                        projection.messages_sent = projection.messages_sent.saturating_add(1);
                    }
                    astra_turn_types::AgentCommunicationDirection::Received => {
                        projection.messages_received =
                            projection.messages_received.saturating_add(1);
                    }
                }
            }
            if let AgentLiveEventKind::Signal(
                astra_turn_core::agent_live_event::AgentLiveSignal::RunStarted {
                    parent_run_id,
                    depth,
                    spawn_tool_call_id: _,
                    transcript_location,
                },
            ) = &event.kind
            {
                projection.set_runtime_metadata(
                    AgentProjectionSource::LiveStream,
                    AgentRunKind::Agent,
                    event.run_id.clone(),
                    parent_run_id.clone(),
                    *depth,
                    0,
                );
                projection.set_transcript_target(
                    AgentProjectionSource::LiveStream,
                    match transcript_location {
                        astra_turn_types::AgentTranscriptLocation::LocalJournal => {
                            crate::tui::agent_run_projection::AgentTranscriptTarget::LocalJournal
                        }
                        astra_turn_types::AgentTranscriptLocation::DurableServer => {
                            crate::tui::agent_run_projection::AgentTranscriptTarget::DurableServer
                        }
                    },
                );
            }
            if let AgentLiveEventKind::Signal(signal) = &event.kind
                && matches!(
                    signal,
                    astra_turn_core::agent_live_event::AgentLiveSignal::AskUserPrompted { .. }
                        | astra_turn_core::agent_live_event::AgentLiveSignal::ApprovalRequired { .. }
                        | astra_turn_core::agent_live_event::AgentLiveSignal::ExecutionWaiting { .. }
                )
            {
                projection.set_attention_summary(Some(agent_live_signal_summary(signal)));
            }
            let cell = &mut projection.detail;
            match event.kind {
                AgentLiveEventKind::OutputDelta { text, .. }
                | AgentLiveEventKind::ThinkingDelta { text, .. } => {
                    append_agent_live_output(cell, &text);
                }
                AgentLiveEventKind::Status { text } => {
                    append_agent_live_output(cell, &format!("\n{text}\n"));
                }
                AgentLiveEventKind::Signal(signal) => {
                    if !matches!(
                        signal,
                        astra_turn_core::agent_live_event::AgentLiveSignal::RunStarted { .. }
                            | astra_turn_core::agent_live_event::AgentLiveSignal::AskUserPrompted {
                                ..
                            }
                            | astra_turn_core::agent_live_event::AgentLiveSignal::ApprovalRequired {
                                ..
                            }
                            | astra_turn_core::agent_live_event::AgentLiveSignal::ExecutionWaiting {
                                ..
                            }
                    ) {
                        append_agent_live_output(
                            cell,
                            &format!("\n{}\n", agent_live_signal_summary(&signal)),
                        );
                    }
                }
                AgentLiveEventKind::ToolStarted {
                    name,
                    description,
                    tool_use_id,
                } => {
                    cell.push_child_started(tool_use_id.clone(), name.clone(), description.clone());
                }
                AgentLiveEventKind::ToolCompleted {
                    name: _,
                    description: _,
                    status,
                    duration_ms,
                    output_summary,
                    output,
                    tool_use_id,
                } => {
                    cell.push_child_completed(&tool_use_id, &status, duration_ms);
                    if let Some(text) = output_summary.or(output).filter(|s| !s.trim().is_empty()) {
                        append_agent_live_output(cell, &format!("\n{text}\n"));
                    }
                }
                AgentLiveEventKind::AgentTerminated {
                    termination,
                    duration_ms,
                    reason,
                } => {
                    use astra_turn_core::agent_live_event::AgentLiveTermination;
                    let status_str = match termination {
                        AgentLiveTermination::Completed => "completed",
                        AgentLiveTermination::Delegated => "delegated",
                        AgentLiveTermination::Failed => "failed",
                        AgentLiveTermination::Interrupted => "interrupted",
                        AgentLiveTermination::Cancelled => "cancelled",
                    };
                    // Success/delegation/cancellation reasons are terminal
                    // status detail, not errors. Keep them visible in the
                    // summary without replacing findings already streamed by
                    // the run. Failure/interruption reasons stay in the
                    // dedicated error field and never duplicate the output.
                    let (summary, error) = match termination {
                        AgentLiveTermination::Completed
                        | AgentLiveTermination::Delegated
                        | AgentLiveTermination::Cancelled => {
                            if let Some(reason) = reason.as_deref() {
                                append_terminal_reason_preserving_output(cell, reason);
                            }
                            (cell.output_summary.clone(), None)
                        }
                        AgentLiveTermination::Failed | AgentLiveTermination::Interrupted => {
                            (cell.output_summary.clone(), reason)
                        }
                    };
                    let elapsed = cell.started_at.elapsed().as_millis() as u64;
                    cell.complete(status_str, elapsed.max(duration_ms), summary, error);
                }
            }
        }
        if is_terminal_event {
            self.agent_runs
                .prune_terminal_history(crate::tui::local_agent_journal::RECENT_TERMINAL_RUN_LIMIT);
        }
    }

    fn on_agent_live_gap(&mut self, gap: astra_turn_core::agent_live_event::AgentLiveGap) {
        let run_key = self
            .agent_runs
            .key_for_live_event(&gap.agent_id, &gap.run_id);
        // A gap identifies the run but says nothing about its lifecycle.
        let (projection, _) = self.agent_runs.ensure_labeled(
            run_key,
            agent_display_name(&gap.agent_id, None),
            AgentRunLabelKind::RoutingFallback,
            AgentRunState::unconfirmed(AgentRunStatus::Running),
        );
        if projection.run_id.is_none() {
            projection.set_runtime_metadata(
                AgentProjectionSource::LiveStream,
                AgentRunKind::Agent,
                gap.run_id,
                projection.parent_run_id.clone(),
                projection.depth,
                projection.reported_child_agents,
            );
        }
        if projection.state.status.is_terminal()
            || (matches!(
                projection.state.status,
                AgentRunStatus::Waiting | AgentRunStatus::Paused
            ) && projection.attention_summary.is_some())
        {
            return;
        }
        projection.set_attention_summary(Some(format!(
            "Live activity incomplete · {} update{} skipped · syncing durable state",
            gap.dropped_event_count,
            if gap.dropped_event_count == 1 {
                ""
            } else {
                "s"
            }
        )));
    }

    #[allow(clippy::too_many_arguments)]
    fn on_tool_completed(
        &mut self,
        run_id: Option<String>,
        name: String,
        description: String,
        status: String,
        duration_ms: u64,
        output_summary: Option<String>,
        output: Option<String>,
        tool_use_id: String,
        parent_tool_use_id: Option<String>,
    ) {
        // Match the start boundary: nested lifecycle events are rendered only
        // by their owning child transcript, never as root-level tool rows.
        if parent_tool_use_id.is_some() {
            return;
        }
        // A previous run may finish after a new run has reused the call ID.
        // Only its own settled row can accept that receipt.
        if let Some(owner) = &run_id {
            if self.active_root_run_id.as_ref() != Some(owner) {
                self.reconcile_settled_tool_terminal(
                    (run_id, tool_use_id),
                    &status,
                    duration_ms,
                    &description,
                    output_summary.as_deref(),
                    output.as_deref(),
                );
                return;
            }
        } else if self.settled_tool_use_order.iter().any(|key| {
            key.0 != self.active_root_run_id
                && key.1 == tool_use_id
                && self.is_uncertain_settled_tool(key)
        }) {
            return;
        }
        if name == "agent_fanout"
            && let Some(output) = output.as_deref()
        {
            self.on_agent_fanout_launch_receipt(output);
        }
        let fanout_baseline = (name == "agent_fanout").then(|| {
            self.fanout_launch_baselines
                .remove(&tool_use_id)
                .unwrap_or_default()
        });
        let receipt_missing = name == "agent_fanout"
            && !fanout_completion_is_authoritative(output_summary.as_deref(), output.as_deref());
        let delegation_summary = matches!(name.as_str(), "agent" | "agent_fanout").then(|| {
            crate::tui::agent_control_status::compact_delegation_result(
                Some(&status),
                output.as_deref().or(output_summary.as_deref()),
            )
        });
        let fanout_notice = (name == "agent_fanout")
            .then(|| fanout_start_summary(output_summary.as_deref(), output.as_deref()))
            .flatten();
        let observed_new_runs = fanout_baseline
            .filter(|_| status == "failed" && receipt_missing)
            .map(|baseline| {
                self.agent_runs
                    .runs
                    .iter()
                    .filter(|(run_key, projection)| {
                        projection.kind == AgentRunKind::Agent && !baseline.contains(*run_key)
                    })
                    .count()
            })
            .filter(|count| *count > 0);
        let (status, output_summary, output) = match observed_new_runs {
            Some(count) => (
                "uncertain".to_string(),
                Some(format!(
                    "Observed {count} new agent run{} while the launch receipt was unavailable · Shift+↓ opens background work.",
                    if count == 1 { "" } else { "s" }
                )),
                None,
            ),
            None if name == "agent_fanout" => {
                if let Some(summary) =
                    fanout_start_summary(output_summary.as_deref(), output.as_deref())
                {
                    (status, Some(summary), None)
                } else if status == "failed" && receipt_missing {
                    // A transport-side completion without a typed receipt is
                    // not lifecycle authority.  The local/server task
                    // registry may already own accepted children (and can
                    // arrive one observer tick later), so painting a red
                    // terminal failure here creates a contradictory UI. A
                    // typed admission rejection above remains a real failure.
                    (
                        "uncertain".to_string(),
                        Some(
                            "Launch confirmation is delayed · Astra is checking the task registry · Shift+↓ inspect."
                                .to_string(),
                        ),
                        None,
                    )
                } else {
                    (status, output_summary, output)
                }
            }
            None => (status, output_summary, output),
        };
        let (output_summary, output) = if let Some(summary) = delegation_summary {
            let summary = if status == "uncertain" {
                output_summary.unwrap_or(summary)
            } else {
                if summary.contains("partial failure") {
                    summary
                } else {
                    fanout_notice.unwrap_or(summary)
                }
            };
            (Some(summary), None)
        } else {
            (output_summary, output)
        };
        // Task parent completion → always prune the in-flight set
        // (committed-then-completed tasks still need cleanup). Then
        // finalize only this agent in the keyed live_tasks register.
        if is_agent_tool(&name) {
            self.in_flight_agent_tool_use_ids
                .retain(|s| s != &tool_use_id);
            self.cancelling_agent_tool_use_ids.remove(&tool_use_id);
            // Multi-slot path: finalize and commit just THIS agent,
            // leaving other parallel agents live and undisturbed.
            if let Some(mut tc) = self.live_tasks.remove(&tool_use_id) {
                self.live_task_order.retain(|s| s != &tool_use_id);
                tc.complete(&status, duration_ms, output_summary, None);
                self.commit_cell(tc);
                return;
            }
            // Late ToolCompleted: parent already drained by
            // `on_turn_complete` / `on_user_submit` orphan cleanup.
            // Do NOT fall through and synthesize a ToolCell — that
            // would render the task TWICE in scrollback (once as
            // its finalized TaskCell from drain_all_live_tasks,
            // again as a fresh ToolCell here). Silent no-op is the
            // right behavior; the user already saw the parent
            // completed via the prior drain.
            return;
        }

        // Update the in-flight tool cell if one exists; otherwise
        // synthesize a new completed cell (happens when the model
        // emits a ToolCompleted without a paired ToolStarted —
        // e.g. replayed from journal mid-turn).
        if self.active_tool_use_id.as_deref() == Some(tool_use_id.as_str())
            && let Some(cell) = self.active_cell.as_mut()
            && let Some(tc) = cell.as_any_mut().downcast_mut::<ToolCell>()
        {
            let run_id = self
                .active_tool_run_id
                .clone()
                .or_else(|| self.active_root_run_id.clone());
            let rtk_marked = description
                .starts_with(crate::cli::cli_config::cli_formatting::RTK_DESCRIPTION_PREFIX);
            tc.complete(&status, duration_ms, description, output_summary, output);
            if rtk_marked {
                self.record_local_rtk_run(
                    &name,
                    crate::cli::cli_config::cli_formatting::RTK_DESCRIPTION_PREFIX,
                    &tool_use_id,
                    run_id.as_deref(),
                );
            }
            self.commit_active();
            self.restore_latest_parked_tool();
            return;
        }

        if let Some(mut parked) = self.parked_tools.remove(&tool_use_id) {
            self.parked_tool_order.retain(|id| id != &tool_use_id);
            let run_id = parked
                .run_id
                .clone()
                .or_else(|| self.active_root_run_id.clone());
            self.record_local_rtk_run(&name, &description, &tool_use_id, run_id.as_deref());
            if let Some(tc) = parked.cell.as_any_mut().downcast_mut::<ToolCell>() {
                tc.complete(&status, duration_ms, description, output_summary, output);
            }
            self.commit_cell_with_id(parked.cell, parked.cell_id);
            self.remember_settled_tool_use_id(run_id, tool_use_id, Some(parked.cell_id));
            return;
        }

        if self.reconcile_settled_tool_terminal(
            (self.active_root_run_id.clone(), tool_use_id.clone()),
            &status,
            duration_ms,
            &description,
            output_summary.as_deref(),
            output.as_deref(),
        ) {
            return;
        }

        let run_id = self.active_root_run_id.clone();
        self.record_local_rtk_run(&name, &description, &tool_use_id, run_id.as_deref());
        let mut synth = ToolCell::new_running(name, description);
        synth.complete(&status, duration_ms, String::new(), output_summary, output);
        let cell_id = self.allocate_cell_id();
        self.commit_cell_with_id(Box::new(synth), cell_id);
        self.remember_settled_tool_use_id(run_id, tool_use_id, Some(cell_id));
    }

    fn on_turn_complete(&mut self, stats: TurnStats) {
        // Any live cell at turn-complete time gets committed
        // unconditionally (the model ended the turn, so any
        // dangling stream is done). Same for parallel TaskCells:
        // finalize and commit. `drain_all_live_tasks` also clears
        // in_flight_agent_tool_use_ids — single source of truth for that
        // sequence (shared with on_user_submit).
        self.commit_transcript_boundary();
        self.drain_all_live_tasks();
        self.end_turn_agent_observation();
        self.commit_explain_analyze_projection();

        let summary = TurnSummaryCell {
            elapsed_ms: stats.elapsed_ms,
            ttft_ms: stats.ttft_ms,
            tokens_in: stats.tokens_in,
            tokens_out: stats.tokens_out,
            cache_read_tokens: stats.cache_read_tokens,
            cache_creation_tokens: stats.cache_creation_tokens,
            model_name: stats.model_name,
            auxiliary_summary: stats.auxiliary_summary,
            measured_input_tokens: stats.measured_input_tokens,
            usage_partial: stats.usage_partial,
            tools: stats.tools,
            cumulative_tokens: stats.cumulative_tokens,
            cumulative_cost_usd: stats.cumulative_cost_usd,
            ts: None,
        };
        self.commit_cell(Box::new(summary));
    }

    /// Freeze the stream-owned cell when the transport closes, without
    /// claiming that the complete turn (durability, summary, background
    /// settlement) has finished. This keeps a completed answer from retaining
    /// live typing affordances while the turn owner finishes its own work.
    /// A running tool outlives the model SSE segment that requested it; only
    /// its typed completion/cancellation or the terminal turn boundary owns
    /// that lifecycle transition.
    pub(crate) fn finish_stream_projection(&mut self) {
        if self.active_tool_use_id.is_some() {
            return;
        }
        self.commit_active();
        self.restore_latest_parked_tool();
    }

    pub(crate) fn has_live_tool_projection(&self) -> bool {
        self.active_cell.as_ref().is_some_and(|cell| {
            matches!(cell_kind(cell.as_ref()), CellKind::Tool) && cell.is_live()
        }) || !self.parked_tools.is_empty()
            || !self.live_tasks.is_empty()
    }

    fn on_turn_error(&mut self, msg: String) {
        self.commit_transcript_boundary();
        self.drain_all_live_tasks();
        self.end_turn_agent_observation();
        self.commit_explain_analyze_projection();
        self.commit_cell(Box::new(SystemCell::error(msg)));
    }

    pub(super) fn notify_unconfirmed_agents(&mut self) {
        if self.agent_runs.take_unconfirmed_notice() {
            self.on_system_info("Some agent results are unconfirmed. Use /agent to check their status and output before restarting work.".into());
        }
    }

    fn on_run_interrupted(&mut self, msg: String) {
        self.commit_transcript_boundary();
        self.commit_cell(Box::new(SystemCell::warning(msg)));
    }

    fn on_system_warning(&mut self, msg: String) {
        self.commit_cell(Box::new(SystemCell::warning(msg)));
    }

    fn on_system_info(&mut self, msg: String) {
        self.commit_cell(Box::new(SystemCell::info(msg)));
    }

    fn on_explain_analyze(&mut self, fact: astra_turn_types::ExplainAnalyzeEventV1) {
        if fact.is_valid() {
            self.explain_analyze_snapshot_pending = true;
            self.explain_analyze_events
                .get_or_insert_default()
                .push(fact);
        }
    }

    fn on_explain_analyze_snapshot(
        &mut self,
        events: Vec<astra_turn_types::ExplainAnalyzeEventV1>,
        delivery_degraded: bool,
    ) {
        // The terminal snapshot is authoritative for the facts it carries.
        // Merge by event id because one logical turn can span several
        // physical SSE exchanges around Edge tool rounds; replacing the
        // previous snapshot would discard an earlier round. A later snapshot
        // can still repair a lossy live suffix because conflicting ids are
        // replaced and the graph is rebuilt from this canonical set.
        let mut canonical = self.explain_analyze_events.take().unwrap_or_default();
        let mut by_id = std::collections::HashMap::with_capacity(canonical.len());
        for (index, fact) in canonical.iter().enumerate() {
            by_id.insert(fact.event_id.clone(), index);
        }
        let mut snapshot_degraded = delivery_degraded;
        for fact in events {
            if !fact.is_valid() {
                snapshot_degraded = true;
                continue;
            }
            if let Some(index) = by_id.get(&fact.event_id).copied() {
                if canonical[index] != fact {
                    snapshot_degraded = true;
                    canonical[index] = fact;
                }
            } else {
                by_id.insert(fact.event_id.clone(), canonical.len());
                canonical.push(fact);
            }
        }
        self.explain_analyze_events = Some(canonical);
        // A later snapshot repairs stream gaps, while a snapshot that
        // declares degraded delivery stays degraded for the whole turn.
        self.explain_analyze_snapshot_pending = false;
        self.explain_analyze_delivery_degraded |= snapshot_degraded;
    }

    fn on_verdict_report(&mut self, items: Vec<VerdictEvent>) {
        if items.is_empty() {
            return;
        }
        let mut parts = Vec::new();
        for item in &items {
            let severity: &str = &item.severity;
            let icon = match severity {
                "error" => "❌",
                "warn" => "⚠️",
                _ => "ℹ️",
            };
            let mut desc = format!("{} severity={}", icon, severity);
            if item.advisory_threshold_reached {
                desc.push_str(" strong_advisory");
            }
            if item.total_errors > 0 {
                desc.push_str(&format!(" errors={}", item.total_errors));
            }
            if item.nudge_count > 0 {
                desc.push_str(&format!(" nudges={}", item.nudge_count));
            }
            if !item.avoid_tools.is_empty() {
                desc.push_str(&format!(" avoid=[{}]", item.avoid_tools.join(", ")));
            }
            parts.push(desc);
        }
        let text = format!("Verdict report\n{}", parts.join("\n"));
        self.commit_cell(Box::new(SystemCell::info(text)));
    }

    // ── Invariant-preserving mutators ────────────────────────────

    fn allocate_cell_id(&mut self) -> u64 {
        let id = self.next_cell_id;
        self.next_cell_id = self
            .next_cell_id
            .checked_add(1)
            .expect("transcript cell identity space exhausted");
        id
    }

    fn install_active_cell(&mut self, cell: Box<dyn HistoryCell>) {
        debug_assert!(self.active_cell.is_none());
        debug_assert!(self.active_cell_id.is_none());
        debug_assert!(self.active_tool_use_id.is_none());
        self.active_cell_id = Some(self.allocate_cell_id());
        self.active_cell = Some(cell);
    }

    /// Move the currently visible non-agent tool into the keyed in-flight
    /// register. Returns false when the active lane is not a tool and should
    /// be closed as an ordinary transcript boundary instead.
    fn park_active_tool(&mut self) -> bool {
        let Some(tool_use_id) = self.active_tool_use_id.take() else {
            return false;
        };
        let Some(cell) = self.active_cell.take() else {
            self.active_tool_use_id = Some(tool_use_id);
            return false;
        };
        if !matches!(cell_kind(cell.as_ref()), CellKind::Tool) {
            self.active_cell = Some(cell);
            self.active_tool_use_id = Some(tool_use_id);
            return false;
        }
        let cell_id = self
            .active_cell_id
            .take()
            .unwrap_or_else(|| self.allocate_cell_id());
        let run_id = self.active_tool_run_id.take();
        self.parked_tool_order.push(tool_use_id.clone());
        self.parked_tools.insert(
            tool_use_id,
            ParkedToolCell {
                cell,
                cell_id,
                run_id,
            },
        );
        true
    }

    /// When the newest sibling completes first, bring the most recently
    /// parked sibling back into the compact live viewport without changing
    /// its transcript identity.
    fn restore_latest_parked_tool(&mut self) {
        if self.active_cell.is_some() {
            return;
        }
        while let Some(tool_use_id) = self.parked_tool_order.pop() {
            let Some(parked) = self.parked_tools.remove(&tool_use_id) else {
                continue;
            };
            self.active_cell = Some(parked.cell);
            self.active_cell_id = Some(parked.cell_id);
            self.active_tool_use_id = Some(tool_use_id);
            self.active_tool_run_id = parked.run_id;
            return;
        }
    }

    /// Close every top-level live lane at a real transcript boundary. Parallel
    /// tools are first normalized into their start-ordered keyed register, so
    /// missing terminals cannot reorder siblings.
    fn commit_transcript_boundary(&mut self) {
        let active_is_tool = self.active_cell.as_ref().is_some_and(|cell| {
            matches!(cell_kind(cell.as_ref()), CellKind::Tool) && self.active_tool_use_id.is_some()
        });
        if active_is_tool {
            self.park_active_tool();
        }
        self.drain_all_parked_tools();
        self.commit_active();
    }

    /// Take the currently-live cell, finalise it, append to
    /// history, and persist. No-op when `active_cell` is None.
    fn commit_active(&mut self) {
        self.commit_late_reasoning();
        let Some(mut cell) = self.active_cell.take() else {
            debug_assert!(self.active_cell_id.is_none());
            debug_assert!(self.active_tool_use_id.is_none());
            return;
        };
        let settled_tool_use_id = self.active_tool_use_id.take();
        let settled_tool_run_id = self.active_tool_run_id.take();
        let is_tool = matches!(cell_kind(cell.as_ref()), CellKind::Tool);
        let id = self
            .active_cell_id
            .take()
            .unwrap_or_else(|| self.allocate_cell_id());
        cell.finalize();
        // Box → Arc: the scrollback index shares cells with
        // long-lived render paths (e.g. Ctrl+O overlay) without
        // forcing everyone onto `&dyn`.
        self.history.push(box_into_arc(cell));
        self.history_cell_ids.push(id);
        if is_tool && let Some(tool_use_id) = settled_tool_use_id {
            self.remember_settled_tool_use_id(settled_tool_run_id, tool_use_id, Some(id));
        }
    }

    fn record_local_rtk_run(
        &mut self,
        name: &str,
        description: &str,
        tool_use_id: &str,
        run_id: Option<&str>,
    ) {
        if name == "bash"
            && !tool_use_id.is_empty()
            && description
                .starts_with(crate::cli::cli_config::cli_formatting::RTK_DESCRIPTION_PREFIX)
            && let Some(run_id) = run_id
        {
            self.local_rtk_runs
                .insert((run_id.to_owned(), tool_use_id.to_owned()));
        }
    }

    fn remember_settled_tool_use_id(
        &mut self,
        run_id: Option<String>,
        tool_use_id: String,
        cell_id: Option<u64>,
    ) {
        if tool_use_id.is_empty() {
            return;
        }
        let key = (run_id, tool_use_id);
        if let Some(cell_id) = cell_id {
            self.settled_tool_cell_ids
                .entry(key.clone())
                .or_insert(cell_id);
        }
        if !self.settled_tool_use_ids.insert(key.clone()) {
            return;
        }
        self.settled_tool_use_order.push_back(key);
        while self.settled_tool_use_order.len() > RECENT_SETTLED_TOOL_USE_ID_LIMIT {
            if let Some(expired) = self.settled_tool_use_order.pop_front() {
                self.settled_tool_use_ids.remove(&expired);
                self.settled_tool_cell_ids.remove(&expired);
                if let (Some(run_id), tool_use_id) = expired {
                    self.local_rtk_runs.remove(&(run_id, tool_use_id));
                }
            }
        }
    }

    fn is_uncertain_settled_tool(&self, key: &RootToolCallKey) -> bool {
        let Some(cell_id) = self.settled_tool_cell_ids.get(key).copied() else {
            return false;
        };
        let Some(index) = self.history_cell_ids.iter().position(|id| *id == cell_id) else {
            return false;
        };
        matches!(
            self.history[index].to_persist(),
            Some(TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Uncertain,
                ..
            })
        )
    }

    /// Reconcile a boundary-finalized uncertain row with a late authoritative
    /// terminal receipt. A terminal row is never duplicated, and an already
    /// terminal success/failure is not rewritten by a conflicting replay.
    fn reconcile_settled_tool_terminal(
        &mut self,
        key: RootToolCallKey,
        status: &str,
        duration_ms: u64,
        description: &str,
        output_summary: Option<&str>,
        output: Option<&str>,
    ) -> bool {
        if !self.settled_tool_use_ids.contains(&key) {
            return false;
        }
        let tool_use_id = key.1.as_str();
        let Some(cell_id) = self.settled_tool_cell_ids.get(&key).copied() else {
            return true;
        };
        let Some(index) = self.history_cell_ids.iter().position(|id| *id == cell_id) else {
            return true;
        };
        let Some(TurnEvent::Tool {
            status: crate::tui::turn_event::ToolStatus::Uncertain,
            name,
            ..
        }) = self.history[index].to_persist()
        else {
            return true;
        };
        let Some(mut tool) = self.history[index]
            .to_persist()
            .and_then(ToolCell::from_persist)
        else {
            return true;
        };
        self.record_local_rtk_run(&name, description, tool_use_id, key.0.as_deref());
        tool.complete(
            status,
            duration_ms,
            description.to_string(),
            output_summary.map(str::to_owned),
            output.map(str::to_owned),
        );
        self.history[index] = box_into_arc(Box::new(tool));
        true
    }

    /// Append an already-finalised cell. Used for UserCell /
    /// synthesised ToolCell / TurnSummary etc. — things built
    /// whole rather than streamed.
    fn commit_cell(&mut self, cell: Box<dyn HistoryCell>) {
        let id = self.allocate_cell_id();
        self.commit_cell_with_id(cell, id);
    }

    fn commit_cell_with_id(&mut self, cell: Box<dyn HistoryCell>, id: u64) {
        self.history.push(box_into_arc(cell));
        self.history_cell_ids.push(id);
    }
}

// ── Helpers ─────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CellKind {
    User,
    Assistant,
    Reasoning,
    Tool,
    System,
    TurnSummary,
    Other,
}

/// Protocol-boundary discriminator for the canonical agent tool. This is an
/// exact tool identity, not natural-language intent classification.
fn is_agent_tool(name: &str) -> bool {
    name == "agent"
}

fn agent_display_name(agent_id: &str, fallback: Option<&str>) -> String {
    agent_id
        .split_once('@')
        .map(|(name, _)| name)
        .filter(|name| !name.is_empty())
        .or(fallback)
        .unwrap_or(agent_id)
        .to_string()
}

fn provisional_agent_key(tool_use_id: &str) -> String {
    format!("pending:{tool_use_id}")
}

fn complete_agent_cell(
    cell: &mut TaskCell,
    duration_ms: u64,
    parsed: Option<&serde_json::Value>,
    raw_output: Option<&str>,
) {
    let result =
        crate::tui::agent_control_status::agent_control_result_output_summary(parsed, raw_output);
    let elapsed = cell.started_at.elapsed().as_millis() as u64;
    cell.complete("completed", elapsed.max(duration_ms), result, None);
}

pub(crate) fn agent_live_signal_summary(
    signal: &astra_turn_core::agent_live_event::AgentLiveSignal,
) -> String {
    use astra_turn_core::agent_live_event::AgentLiveSignal;
    match signal {
        AgentLiveSignal::RunStarted { .. } => "Run started".into(),
        AgentLiveSignal::WaitingForModel => "Waiting for model".into(),
        AgentLiveSignal::ExecutionWaiting { reason } => format!("Waiting · {reason}"),
        AgentLiveSignal::ModelResponding => "Model responding".into(),
        AgentLiveSignal::OutputSettled => "Reply ready".into(),
        AgentLiveSignal::TranscriptCommitted {
            transcript_location,
            ..
        } => format!("Transcript committed · {transcript_location:?}"),
        AgentLiveSignal::AskUserPrompted { prompt, .. } => {
            let count = prompt
                .get("prompt")
                .and_then(|value| value.get("question_count"))
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            format!("Input requested · {count} question(s)")
        }
        AgentLiveSignal::AskUserResolved { resolution, .. } => {
            let outcome = resolution
                .get("audit")
                .and_then(|value| value.get("response"))
                .and_then(|value| value.get("outcome"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or("resolved");
            format!("Input request · {outcome}")
        }
        AgentLiveSignal::UserIntentApplied {
            status, content, ..
        } => format!("Guidance {status:?} · {content}"),
        AgentLiveSignal::UserIntentReturned { content, .. } => {
            format!("Guidance returned · {content}")
        }
        AgentLiveSignal::AgentCommunication(event) => {
            let peer = match event.direction {
                astra_turn_types::AgentCommunicationDirection::Sent => match &event.to {
                    astra_turn_types::AgentCommunicationTarget::Direct { address } => {
                        address.agent_id.as_str()
                    }
                    astra_turn_types::AgentCommunicationTarget::Broadcast { delegation_id } => {
                        delegation_id.as_str()
                    }
                    astra_turn_types::AgentCommunicationTarget::Parent => "parent",
                },
                astra_turn_types::AgentCommunicationDirection::Received => {
                    event.from.agent_id.as_str()
                }
            };
            let direction = match event.direction {
                astra_turn_types::AgentCommunicationDirection::Sent => "sent to",
                astra_turn_types::AgentCommunicationDirection::Received => "received from",
            };
            format!("Message {direction} {peer} · {}", event.payload_kind)
        }
        AgentLiveSignal::PermissionAutoApproved { tool, reason } => {
            astra_turn_core::permission::notice::format_auto_approved_permission(tool, reason)
                .trim()
                .to_string()
        }
        AgentLiveSignal::ApprovalRequired {
            tool,
            display_label,
            detail,
            ..
        } => format!(
            "Approval required · {}",
            display_label
                .as_deref()
                .or(detail.as_deref())
                .unwrap_or(tool)
        ),
        AgentLiveSignal::AgentControlStarted { label, .. } => {
            format!("Agent control started · {label}")
        }
        AgentLiveSignal::AgentControlCompleted { label, status, .. } => {
            format!("Agent control {status} · {label}")
        }
        AgentLiveSignal::ToolProgress { name, lines, bytes } => {
            format!("{name} · {lines} lines · {bytes} bytes")
        }
    }
}

const MAX_AGENT_LIVE_OUTPUT_CHARS: usize = 100_000;

fn append_agent_live_output(cell: &mut TaskCell, text: &str) {
    if text.is_empty() {
        return;
    }
    let mut next = cell.output_summary.take().unwrap_or_default();
    next.push_str(text);
    if next.len() > MAX_AGENT_LIVE_OUTPUT_CHARS {
        let keep_from = next.len().saturating_sub(MAX_AGENT_LIVE_OUTPUT_CHARS);
        let safe_keep_from = next
            .char_indices()
            .map(|(idx, _)| idx)
            .find(|idx| *idx >= keep_from)
            .unwrap_or(keep_from);
        next = format!(
            "[older live output truncated]\n{}",
            next.split_off(safe_keep_from)
        );
    }
    cell.output_summary = Some(next);
}

fn append_terminal_reason_preserving_output(cell: &mut TaskCell, reason: &str) {
    let reason = reason.trim();
    if reason.is_empty() {
        return;
    }
    let already_present = cell
        .output_summary
        .as_deref()
        .is_some_and(|output| output.lines().any(|line| line.trim() == reason));
    if already_present {
        return;
    }
    if cell
        .output_summary
        .as_deref()
        .is_some_and(|output| !output.trim().is_empty())
    {
        append_agent_live_output(cell, &format!("\n{reason}"));
    } else {
        cell.output_summary = Some(reason.to_owned());
    }
}

fn agent_live_event_payload_bytes(
    event: &astra_turn_core::agent_live_event::AgentLiveEvent,
) -> usize {
    use astra_turn_core::agent_live_event::AgentLiveEventKind;
    match &event.kind {
        AgentLiveEventKind::OutputDelta {
            model_item_id,
            text,
        }
        | AgentLiveEventKind::ThinkingDelta {
            model_item_id,
            text,
        } => text.len() + model_item_id.as_ref().map_or(0, String::len),
        AgentLiveEventKind::Status { text } => text.len(),
        AgentLiveEventKind::ToolStarted {
            name,
            description,
            tool_use_id,
        } => name.len() + description.len() + tool_use_id.len(),
        AgentLiveEventKind::ToolCompleted {
            name,
            description,
            output_summary,
            output,
            tool_use_id,
            ..
        } => {
            name.len()
                + description.len()
                + output_summary.as_deref().map_or(0, str::len)
                + output.as_deref().map_or(0, str::len)
                + tool_use_id.len()
        }
        AgentLiveEventKind::Signal(_) | AgentLiveEventKind::AgentTerminated { .. } => 256,
    }
}

fn fail_agent_cell(
    cell: &mut TaskCell,
    duration_ms: u64,
    parsed: Option<&serde_json::Value>,
    fallback: &str,
) {
    let output_summary =
        crate::tui::agent_control_status::agent_control_result_output_summary(parsed, None);
    let error = crate::tui::agent_control_status::agent_control_error_message(parsed, fallback);
    let elapsed = cell.started_at.elapsed().as_millis() as u64;
    cell.complete(
        "failed",
        elapsed.max(duration_ms),
        output_summary.or_else(|| Some(error.clone())),
        Some(error),
    );
}

fn cell_kind(c: &dyn HistoryCell) -> CellKind {
    let a = c.as_any_ref();
    if a.is::<UserCell>() {
        CellKind::User
    } else if a.is::<AssistantCell>() {
        CellKind::Assistant
    } else if a.is::<ReasoningCell>() {
        CellKind::Reasoning
    } else if a.is::<ToolCell>() {
        CellKind::Tool
    } else if a.is::<SystemCell>() {
        CellKind::System
    } else if a.is::<TurnSummaryCell>() {
        CellKind::TurnSummary
    } else {
        CellKind::Other
    }
}

/// Dispatch a persisted `TurnEvent` to the matching cell builder.
/// Unknown events land as `None` — caller drops them, preserving
/// the "skip, don't crash" contract.
fn cell_from_persist(ev: TurnEvent) -> Option<Box<dyn HistoryCell>> {
    match ev {
        TurnEvent::User { .. } => {
            UserCell::from_persist(ev).map(|c| Box::new(c) as Box<dyn HistoryCell>)
        }
        TurnEvent::Assistant { .. } => {
            AssistantCell::from_persist(ev).map(|c| Box::new(c) as Box<dyn HistoryCell>)
        }
        TurnEvent::Thinking { .. } => {
            ReasoningCell::from_persist(ev).map(|c| Box::new(c) as Box<dyn HistoryCell>)
        }
        TurnEvent::Tool { .. } => {
            ToolCell::from_persist(ev).map(|c| Box::new(c) as Box<dyn HistoryCell>)
        }
        TurnEvent::System { .. } => {
            SystemCell::from_persist(ev).map(|c| Box::new(c) as Box<dyn HistoryCell>)
        }
        TurnEvent::TurnSummary { .. } => {
            TurnSummaryCell::from_persist(ev).map(|c| Box::new(c) as Box<dyn HistoryCell>)
        }
        TurnEvent::ExplainAnalyze {
            events,
            delivery_degraded,
        } => {
            let mut graph = astra_turn_types::ExplainAnalyzeGraphV1::default();
            for event in events {
                graph.apply(event);
            }
            graph.finish_ingest();
            (!graph.nodes().is_empty()).then(|| {
                Box::new(ExplainAnalyzeCell::new(graph, delivery_degraded, false))
                    as Box<dyn HistoryCell>
            })
        }
    }
}

/// `Box<dyn HistoryCell>` → `Arc<dyn HistoryCell>` without
/// re-boxing the payload. Safe because `Arc::from` consumes the
/// box.
fn box_into_arc(b: Box<dyn HistoryCell>) -> Arc<dyn HistoryCell> {
    Arc::from(b)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::agent_run_projection::{
        AgentProjectionConfidence, AgentProjectionSource, AgentRunState, AgentRunStatus,
    };
    use crate::tui::history_cell::tool::ToolStatus;
    use astra_services::SessionArtifactStore;

    fn fresh() -> ChatWidget {
        // A local widget has no durable transcript until the runtime commits
        // canonical journal items. This keeps reducer tests filesystem-free.
        ChatWidget::new("")
    }

    #[test]
    fn replacement_widget_restores_all_explain_preferences() {
        use astra_config::runtime_config::{ExplainConfig, ExplainReportFormat};
        for format in [
            ExplainReportFormat::Html,
            ExplainReportFormat::Markdown,
            ExplainReportFormat::Text,
        ] {
            let config = ExplainConfig {
                report_format: Some(format),
            };
            let mut widget = fresh();
            widget.restore_explain_preferences(true, &config);
            assert_eq!(widget.explain_analyze_report_format, format);
            assert!(widget.explain_analyze_verbose);
        }
    }

    fn explain_turn_start() -> astra_turn_types::ExplainAnalyzeEventV1 {
        astra_turn_types::ExplainAnalyzeEventV1 {
            auxiliary_usage: None,
            auxiliary_details: None,
            schema_version: astra_turn_types::EXPLAIN_ANALYZE_SCHEMA_VERSION,
            event_id: "clock-1:turn-start".into(),
            run_id: "run-1".into(),
            turn_id: "turn-1".into(),
            node_id: "turn-1".into(),
            parent_node_id: None,
            dependency_node_ids: Vec::new(),
            producer_id: "server-loop".into(),
            clock_domain_id: "clock-1".into(),
            kind: astra_turn_types::ExplainAnalyzeNodeKindV1::Turn,
            round_index: None,
            attempt_index: None,
            label: "User turn".into(),
            transition: astra_turn_types::ExplainAnalyzeTransitionV1::Started,
            elapsed_ms: 0,
            start_elapsed_ms: None,
            duration_ms: None,
            outcome: None,
            decision_detail: None,
            usage: None,
            context: None,
            coverage_gaps: Vec::new(),
        }
    }

    fn explain_turn_finish() -> astra_turn_types::ExplainAnalyzeEventV1 {
        let mut event = explain_turn_start();
        event.event_id = "clock-1:turn-finish".into();
        event.transition = astra_turn_types::ExplainAnalyzeTransitionV1::Finished;
        event.elapsed_ms = 15;
        event.start_elapsed_ms = Some(0);
        event.duration_ms = Some(15);
        event.outcome = Some(astra_turn_types::ExplainAnalyzeOutcomeV1::Completed);
        event
    }

    fn history_cell_text(cell: &dyn HistoryCell, width: u16) -> String {
        cell.display_lines(width)
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect::<Vec<_>>()
                    .join("")
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn explain_tree_appears_only_after_the_answer_and_commits_once() {
        let mut widget = fresh();
        let fact = explain_turn_start();
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "answer in progress".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyze(fact.clone())));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyze(fact)));

        let answer = widget
            .active_cell()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .expect("Explain Analyze must leave the streamed answer active");
        assert_eq!(answer.source(), "answer in progress");
        assert!(widget.history().is_empty());

        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        assert_eq!(
            widget.history.len(),
            3,
            "answer, explain graph, then turn summary"
        );
        assert!(widget.history[0].as_any_ref().is::<AssistantCell>());
        let explain = widget.history[1]
            .as_any_ref()
            .downcast_ref::<ExplainAnalyzeCell>()
            .expect("typed facts commit as the Explain Analyze history cell");
        let frozen = history_cell_text(explain, 100);
        assert!(frozen.contains("incomplete"), "{frozen}");
        assert!(frozen.contains("End not recorded"), "{frozen}");
        assert_eq!(
            frozen.matches("User turn").count(),
            1,
            "duplicate replay is idempotent"
        );
        assert!(widget.history[2].as_any_ref().is::<TurnSummaryCell>());
    }

    #[test]
    fn terminal_explain_snapshot_replaces_lossy_live_suffix_before_freeze() {
        let mut widget = fresh();
        let started = explain_turn_start();
        let finished = explain_turn_finish();

        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyze(started.clone())));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeGap));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeSnapshot {
            events: vec![started],
            delivery_degraded: false,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeSnapshot {
            events: vec![finished],
            delivery_degraded: false,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let explain = widget
            .history
            .iter()
            .find_map(|cell| cell.as_any_ref().downcast_ref::<ExplainAnalyzeCell>())
            .expect("the canonical snapshot should freeze an Explain Analyze cell");
        let frozen = history_cell_text(explain, 100);
        assert!(frozen.contains("User turn"), "{frozen}");
        assert!(
            frozen.contains("End recorded") || frozen.contains("15ms"),
            "the terminal finish fact must be retained: {frozen}"
        );
        assert!(!frozen.contains("incomplete"), "{frozen}");
        assert!(
            !frozen.contains("stream gap"),
            "stale live gap leaked: {frozen}"
        );
    }

    #[test]
    fn recovered_explain_snapshot_repairs_only_the_matching_detach() {
        for detach_run in ["run-1", "different-run"] {
            let mut widget = fresh();
            let started = explain_turn_start();
            let finished = explain_turn_finish();

            widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyze(started.clone())));
            widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeRecovery {
                run_id: detach_run.into(),
                events: vec![started.clone()],
                complete: false,
            }));
            widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeRecovery {
                run_id: "run-1".into(),
                events: vec![started, finished],
                complete: true,
            }));
            widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
            let explain = widget
                .history
                .iter()
                .find_map(|cell| cell.as_any_ref().downcast_ref::<ExplainAnalyzeCell>())
                .expect("recovered facts are committed to the transcript");
            let frozen = history_cell_text(explain, 100);
            assert!(
                frozen.contains("End recorded") || frozen.contains("15ms"),
                "{frozen}"
            );
            assert_eq!(
                frozen.contains("incomplete"),
                detach_run != "run-1",
                "{frozen}"
            );
        }
    }

    #[test]
    fn explain_snapshot_integrity_failure_is_sticky_across_physical_rounds() {
        let mut widget = fresh();
        let started = explain_turn_start();
        let finished = explain_turn_finish();

        // The first physical exchange has an unrepairable canonical gap. A
        // later healthy exchange must add facts without clearing that
        // logical-turn integrity marker.
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeSnapshot {
            events: vec![started],
            delivery_degraded: true,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeSnapshot {
            events: vec![finished],
            delivery_degraded: false,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let explain = widget
            .history
            .iter()
            .find_map(|cell| cell.as_any_ref().downcast_ref::<ExplainAnalyzeCell>())
            .expect("the canonical snapshot should freeze an Explain Analyze cell");
        let frozen = history_cell_text(explain, 100);
        assert!(
            frozen.contains("incomplete"),
            "a later healthy physical round cannot erase an earlier integrity gap: {frozen}"
        );
        assert!(
            frozen.contains("End recorded") || frozen.contains("15ms"),
            "the later round's facts still belong in the report: {frozen}"
        );
    }

    #[test]
    fn later_live_round_invalidates_an_earlier_snapshot_confirmation() {
        let mut widget = fresh();
        let started = explain_turn_start();
        let finished = explain_turn_finish();

        // A healthy first physical exchange confirms its snapshot. A later
        // live fact starts a new logical projection obligation; if that
        // exchange loses both its snapshot and gap marker, TurnComplete must
        // still freeze the report as incomplete.
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeSnapshot {
            events: vec![started],
            delivery_degraded: false,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyze(finished)));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let explain = widget
            .history
            .iter()
            .find_map(|cell| cell.as_any_ref().downcast_ref::<ExplainAnalyzeCell>())
            .expect("the live graph should remain visible at turn end");
        let frozen = history_cell_text(explain, 100);
        assert!(
            frozen.contains("incomplete"),
            "an earlier physical snapshot cannot confirm a later live suffix: {frozen}"
        );
        assert!(
            frozen.contains("End recorded") || frozen.contains("15ms"),
            "the later live fact remains visible even though the capture is incomplete: {frozen}"
        );
    }

    #[test]
    fn missing_terminal_explain_snapshot_freezes_as_incomplete() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyze(
            explain_turn_start(),
        )));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let explain = widget
            .history
            .iter()
            .find_map(|cell| cell.as_any_ref().downcast_ref::<ExplainAnalyzeCell>())
            .expect("the live Explain Analyze prefix should remain visible");
        let frozen = history_cell_text(explain, 100);
        assert!(
            frozen.contains("incomplete"),
            "without terminal canonical confirmation the report must stay incomplete: {frozen}"
        );
    }

    #[test]
    fn recovered_answer_reconciles_displayed_prefix_using_model_identity() {
        let mut widget = fresh();
        for (id, text) in [("first", "Checking"), ("last", "Che")] {
            widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
                model_item_id: Some(id.into()),
                text: text.into(),
            }));
        }
        for _ in 0..2 {
            let event = crate::tui::stream_bridge::map_stream_event(
                crate::cli::chat_stream::StreamEvent::RecoveredAnswer {
                    model_item_id: Some("last".into()),
                    text: "Checks finished".into(),
                },
            )
            .unwrap();
            widget.handle_event(translate(event, TurnContext::default()).unwrap());
        }
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        let answers: Vec<_> = widget
            .history
            .iter()
            .filter_map(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .map(|cell| cell.source())
            .collect();
        assert_eq!(answers, ["Checking", "Checks finished"]);
    }

    #[test]
    fn recovered_answer_reconciles_same_item_after_reasoning() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "Check".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        widget.begin_root_stream();
        let root_start = widget.root_stream_history_start;

        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("item-1".into()),
            text: "Che".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: None,
            text: "late reasoning".into(),
        }));
        for _ in 0..2 {
            let event = crate::tui::stream_bridge::map_stream_event(
                crate::cli::chat_stream::StreamEvent::RecoveredAnswer {
                    model_item_id: Some("item-1".into()),
                    text: "Checks finished".into(),
                },
            )
            .unwrap();
            widget.handle_event(translate(event, TurnContext::default()).unwrap());
        }
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let answer: String = widget
            .history
            .iter()
            .skip(root_start)
            .filter_map(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .map(|cell| cell.source())
            .collect();
        assert_eq!(answer, "Checks finished");
    }

    #[test]
    fn recovered_answer_reconciles_keyed_active_prefix() {
        let mut widget = fresh();
        widget.begin_root_stream();
        let root_start = widget.root_stream_history_start;
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("item-1".into()),
            text: "Che".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::RecoveredAnswer {
            model_item_id: Some("item-1".into()),
            text: "Checks finished".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let answers: Vec<_> = widget
            .history
            .iter()
            .skip(root_start)
            .filter_map(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .map(|cell| cell.source())
            .collect();
        assert_eq!(answers, ["Checks finished"]);
    }

    #[test]
    fn recovered_answer_reconciles_keyed_committed_prefix() {
        let mut widget = fresh();
        widget.begin_root_stream();
        let root_start = widget.root_stream_history_start;
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("item-1".into()),
            text: "Che".into(),
        }));
        widget.commit_active();
        widget.handle_event(AppEvent::wire(WireEvent::RecoveredAnswer {
            model_item_id: Some("item-1".into()),
            text: "Checks finished".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let answers: Vec<_> = widget
            .history
            .iter()
            .skip(root_start)
            .filter_map(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .map(|cell| cell.source())
            .collect();
        assert_eq!(answers.concat(), "Checks finished");
    }

    #[test]
    fn recovered_answer_does_not_trim_across_agent_task() {
        let mut widget = fresh();
        widget.begin_root_stream();
        let root_start = widget.root_stream_history_start;
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("item-1".into()),
            text: "Check".into(),
        }));
        widget.commit_active();
        widget.commit_cell(Box::new(TaskCell::new_running("task-1", "Agent")));
        widget.handle_event(AppEvent::wire(WireEvent::RecoveredAnswer {
            model_item_id: Some("item-2".into()),
            text: "Checks finished".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let answers: Vec<_> = widget
            .history
            .iter()
            .skip(root_start)
            .filter_map(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .map(|cell| cell.source())
            .collect();
        assert_eq!(answers, ["Check", "Checks finished"]);
    }

    #[test]
    fn recovered_answer_does_not_trim_prior_item_across_tool() {
        let mut widget = fresh();
        widget.begin_root_stream();
        let root_start = widget.root_stream_history_start;
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("item-1".into()),
            text: "Check".into(),
        }));
        widget.handle_event(AppEvent::wire(tool_started("read_file", "before tool")));
        widget.handle_event(AppEvent::wire(tool_completed(
            "read_file",
            "",
            "completed",
            1,
            Some("done"),
        )));
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("item-2".into()),
            text: "Che".into(),
        }));

        let event = crate::tui::stream_bridge::map_stream_event(
            crate::cli::chat_stream::StreamEvent::RecoveredAnswer {
                model_item_id: Some("item-2".into()),
                text: "Checks finished".into(),
            },
        )
        .unwrap();
        widget.handle_event(translate(event, TurnContext::default()).unwrap());
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let answers: Vec<_> = widget
            .history
            .iter()
            .skip(root_start)
            .filter_map(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .map(|cell| cell.source())
            .collect();
        assert_eq!(answers, ["Check", "Checks finished"]);
    }

    #[test]
    fn recovered_answer_reconciles_same_item_after_tool_and_reasoning() {
        let mut widget = fresh();
        widget.begin_root_stream();
        let root_start = widget.root_stream_history_start;
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("item-1".into()),
            text: "Check".into(),
        }));
        widget.handle_event(AppEvent::wire(tool_started("read_file", "before tool")));
        widget.handle_event(AppEvent::wire(tool_completed(
            "read_file",
            "",
            "completed",
            1,
            Some("done"),
        )));
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("item-2".into()),
            text: "Che".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: None,
            text: "late reasoning".into(),
        }));

        let event = crate::tui::stream_bridge::map_stream_event(
            crate::cli::chat_stream::StreamEvent::RecoveredAnswer {
                model_item_id: Some("item-2".into()),
                text: "Checks finished".into(),
            },
        )
        .unwrap();
        widget.handle_event(translate(event, TurnContext::default()).unwrap());
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let answers: Vec<_> = widget
            .history
            .iter()
            .skip(root_start)
            .filter_map(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .map(|cell| cell.source())
            .collect();
        assert_eq!(answers.first(), Some(&"Check"));
        assert_eq!(
            answers.get(1..).unwrap_or_default().concat(),
            "Checks finished"
        );
    }

    #[test]
    fn anonymous_recovery_does_not_infer_identity_from_matching_prefix() {
        let mut widget = fresh();
        widget.begin_root_stream();
        let root_start = widget.root_stream_history_start;
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "Che".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::RecoveredAnswer {
            model_item_id: None,
            text: "Checks finished".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let answers: Vec<_> = widget
            .history
            .iter()
            .skip(root_start)
            .filter_map(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .map(|cell| cell.source())
            .collect();
        assert_eq!(answers, ["Che", "Checks finished"]);
    }

    #[test]
    fn deferred_token_reconciliation_reaches_the_final_tui_answer() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "prefix ".into(),
        }));

        // The stream host coalesces the suffix after its bounded observer
        // queue starts sampling. It re-enters the same typed Token →
        // AnswerDelta consumer path immediately before the settled marker.
        let reconciled = crate::tui::stream_bridge::map_stream_event(
            crate::cli::chat_stream::StreamEvent::Token {
                model_item_id: None,
                text: "reconciled tail".into(),
            },
        )
        .expect("token reconciliation remains a normal TUI event");
        let translated = crate::tui::chat_widget::translate(
            reconciled,
            crate::tui::chat_widget::TurnContext::default(),
        )
        .expect("token reconciliation reaches ChatWidget");
        widget.handle_event(translated);
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let answer = widget
            .history
            .iter()
            .find_map(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .expect("final answer cell remains visible after reconciliation");
        assert_eq!(answer.source(), "prefix reconciled tail");
    }

    #[test]
    fn explain_gap_without_facts_is_reported_at_turn_end() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeGap));

        assert!(widget.history().is_empty());

        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        assert!(widget.history[0].as_any_ref().is::<SystemCell>());
        let warning = history_cell_text(widget.history[0].as_ref(), 100);
        assert!(warning.contains("incomplete"), "{warning}");
        assert!(widget.history[1].as_any_ref().is::<TurnSummaryCell>());
    }

    #[test]
    fn completed_explain_artifact_survives_the_next_user_submit() {
        let temp = tempfile::tempdir().expect("temporary sessions directory");
        let _guard = astra_services::session_journal::JournalDirGuard::new(temp.path());
        let session_id = "3f2a5b5d-9c0a-4bf4-a2aa-5d4f6a7b8c90";
        let mut widget = ChatWidget::new(session_id);
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyze(
            explain_turn_start(),
        )));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyze(
            explain_turn_finish(),
        )));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyzeSnapshot {
            events: vec![explain_turn_start(), explain_turn_finish()],
            delivery_degraded: false,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let store = astra_services::local_session_artifact_store();
        let session_dir = store.session_dir(session_id).expect("session directory");
        let handle = crate::explain_analyze_artifact::artifact_handle("run-1", "turn-1");
        let before = crate::explain_analyze_artifact::latest_notice(&session_dir)
            .expect("latest artifact notice")
            .expect("completed artifact notice");
        assert!(before.contains(&handle), "{before}");
        assert!(before.contains("status=complete"), "{before}");

        widget.handle_event(AppEvent::user("next turn".into(), 0));

        let after = crate::explain_analyze_artifact::latest_notice(&session_dir)
            .expect("latest artifact notice after submit")
            .expect("completed artifact remains discoverable");
        assert!(after.contains(&handle), "{after}");
        assert!(after.contains("status=complete"), "{after}");
        let page = crate::explain_analyze_artifact::resolve_request(
            &session_dir,
            &serde_json::json!({"artifact": handle, "offset": 0}),
        )
        .expect("Explain artifact handle recognized")
        .expect("artifact remains readable");
        assert!(page.contains("explain_analyze"), "{page}");
    }

    #[test]
    fn explain_tree_survives_turn_error_without_fabricating_a_terminal_fact() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "partial answer".into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ExplainAnalyze(
            explain_turn_start(),
        )));

        widget.handle_event(AppEvent::wire(WireEvent::TurnError(
            "provider disconnected".into(),
        )));

        assert_eq!(widget.history.len(), 3, "partial answer, graph, and error");
        assert!(widget.history[0].as_any_ref().is::<AssistantCell>());
        let explain = widget.history[1]
            .as_any_ref()
            .downcast_ref::<ExplainAnalyzeCell>()
            .expect("failed turns keep the measurement tree");
        let rendered = history_cell_text(explain, 100);
        assert!(rendered.contains("End not recorded"), "{rendered}");
        assert!(!rendered.contains("Completed"), "{rendered}");
    }

    fn local_agent_info(
        agent_id: &str,
        status: astra_turn_core::orchestration_types::AgentStatus,
    ) -> astra_turn_core::orchestration_types::SpawnedAgentInfo {
        let ended_at = status.is_terminal().then(std::time::SystemTime::now);
        astra_turn_core::orchestration_types::SpawnedAgentInfo {
            agent_id: agent_id.to_string(),
            run_id: format!("run-{agent_id}"),
            parent_run_id: "root-run".to_string(),
            agent_type: "reviewer".to_string(),
            description: "Review the runtime contract".to_string(),
            status,
            started_at: std::time::SystemTime::now() - std::time::Duration::from_millis(250),
            ended_at,
            metrics: astra_turn_core::orchestration_types::SpawnedAgentMetrics::default(),
            has_permission_issues: false,
            spawn_tool_call_id: None,
            fanout_slot: None,
        }
    }

    fn local_agent_snapshot(
        agents: Vec<astra_turn_core::orchestration_types::SpawnedAgentInfo>,
    ) -> crate::tui::local_agent_snapshot::LocalAgentSnapshot {
        crate::tui::local_agent_snapshot::LocalAgentSnapshot {
            available: true,
            agents,
            fanout_groups: Vec::new(),
        }
    }

    fn server_run_node(
        run_id: &str,
        status: astra_thin_client::SessionRunLifecycleStatus,
        event_high_watermark: i64,
    ) -> astra_thin_client::SessionRunNode {
        astra_thin_client::SessionRunNode {
            run_id: run_id.into(),
            parent_run_id: Some("root-run".into()),
            root_run_id: Some("root-run".into()),
            depth: 1,
            agent_id: Some("reviewer".into()),
            agent_name: Some("Durable reviewer".into()),
            status,
            waiting_for: None,
            error_code: None,
            error_message: None,
            run_event_high_watermark: event_high_watermark,
            total_tool_calls: 2,
            runtime: astra_thin_client::SessionRunRuntimeFacts {
                runtime_profile: Some("agent_binding_registry".into()),
                model_name: Some("gpt-5".into()),
                agent_binding_id: Some("reviewer-v2".into()),
                ..Default::default()
            },
            available_actions: vec![astra_thin_client::SessionRunAction::Cancel],
            created_at: "2026-07-11T00:00:00Z".into(),
            updated_at: "2026-07-11T00:00:01Z".into(),
        }
    }

    fn server_agent_projection(
        truth_state: crate::tui::server_agent_observer::ServerAgentTruthState,
        runs: Vec<astra_thin_client::SessionRunNode>,
        truncated: bool,
    ) -> crate::tui::server_agent_observer::ServerAgentProjection {
        crate::tui::server_agent_observer::ServerAgentProjection {
            sequence: 1,
            truth_state,
            snapshot_started_at: Some(std::time::Instant::now()),
            snapshot: Some(astra_thin_client::SessionRunTreeSnapshot {
                schema_version: astra_thin_client::SESSION_RUN_TREE_SCHEMA_VERSION,
                session_id: "session-1".into(),
                snapshot_revision: "revision-1".into(),
                observed_at: "2026-07-11T00:00:02Z".into(),
                node_limit: 200,
                truncated,
                run_execution_active: None,
                runs,
            }),
        }
    }

    fn restored_local_agent(
        id: &str,
        status: &str,
    ) -> astra_services::session_workspace::BackgroundLocalAgentTaskProjection {
        astra_services::session_workspace::BackgroundLocalAgentTaskProjection {
            id: id.to_string(),
            run_id: format!("run-{id}"),
            parent_run_id: "root".to_string(),
            status: status.to_string(),
            title: "Restored review".to_string(),
            started_at_ms: 1,
            ended_at_ms: None,
            output_tail: Some("last persisted output".to_string()),
            terminal_reason: None,
            fanout: None,
        }
    }

    fn tool_started(name: &str, description: &str) -> WireEvent {
        WireEvent::ToolStarted {
            name: name.into(),
            description: description.into(),
            tool_use_id: "tu_test".into(),
            parent_tool_use_id: None,
        }
    }

    fn tool_completed(
        name: &str,
        description: &str,
        status: &str,
        duration_ms: u64,
        summary: Option<&str>,
    ) -> WireEvent {
        WireEvent::ToolCompleted {
            run_id: None,
            name: name.into(),
            description: description.into(),
            status: status.into(),
            duration_ms,
            output_summary: summary.map(str::to_string),
            output: None,
            tool_use_id: "tu_test".into(),
            parent_tool_use_id: None,
        }
    }

    fn agent_control_started(
        action: &str,
        label: &str,
        tool_use_id: &str,
        agent_id: Option<&str>,
    ) -> WireEvent {
        WireEvent::AgentControlStarted {
            action: action.into(),
            label: label.into(),
            tool_use_id: tool_use_id.into(),
            agent_id: agent_id.map(str::to_string),
            fanout_slot: None,
            fanout_title: None,
        }
    }

    fn agent_control_completed(
        action: &str,
        label: &str,
        status: &str,
        duration_ms: u64,
        output: Option<&str>,
        tool_use_id: &str,
        agent_id: Option<&str>,
    ) -> WireEvent {
        WireEvent::AgentControlCompleted {
            action: action.into(),
            label: label.into(),
            status: status.into(),
            duration_ms,
            output: output.map(str::to_string),
            tool_use_id: tool_use_id.into(),
            agent_id: agent_id.map(str::to_string),
        }
    }

    fn child_result_wire(
        agent_id: &str,
        status: &str,
        result: Option<&str>,
        finish_reason: Option<&str>,
    ) -> String {
        let mut value = serde_json::json!({
            "result_family": "child_result",
            "status": status,
            "agent_id": agent_id,
        });
        if let Some(result) = result {
            value["result"] = serde_json::json!(result);
        }
        if let Some(finish_reason) = finish_reason {
            value["finish_reason"] = serde_json::json!(finish_reason);
        }
        value.to_string()
    }

    fn spawn_receipt_wire(agent_id: &str, run_id: &str) -> String {
        serde_json::json!({
            "result_family": "control_receipt",
            "action": "spawn",
            "success": true,
            "status": "launched",
            "parent_run_id": "run-root",
            "agent_id": agent_id,
            "run_id": run_id,
        })
        .to_string()
    }

    fn still_running_result_wire(agent_id: &str, waited_secs: u64, hint: &str) -> String {
        serde_json::json!({
            "result_family": "child_result",
            "status": "still_running",
            "agent_id": agent_id,
            "current_status": "running",
            "waited_secs": waited_secs,
            "hint": hint,
        })
        .to_string()
    }

    fn result_for_run(result: String, run_id: &str) -> String {
        let mut value: serde_json::Value = serde_json::from_str(&result).unwrap();
        value["run_id"] = serde_json::json!(run_id);
        value.to_string()
    }

    // ── UserSubmit ───────────────────────────────────────────────

    #[test]
    fn user_submit_appends_usercell_and_clears_active() {
        let mut w = fresh();
        // Simulate a prior live assistant cell that never got
        // finalised (e.g. turn got interrupted).
        w.active_cell = Some(Box::new(AssistantCell::new_streaming()));
        w.handle_event(AppEvent::user("hello".into(), 0));
        assert!(
            w.active_cell.is_none(),
            "UserSubmit must finalise any dangling live cell"
        );
        assert_eq!(w.history.len(), 2, "committed assistant + user");
        // Final entry is the user cell with the exact text.
        let last = w.history.last().unwrap();
        let persisted = last.to_persist().expect("user cell persists");
        assert!(matches!(&persisted, TurnEvent::User { text, .. } if text == "hello"));
    }

    #[test]
    fn applied_user_intent_follows_prior_answer_and_preserves_live_tool() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("before".into()),
            text: "old answer".into(),
        }));

        w.commit_applied_user_intent(
            "intent-1",
            astra_turn_types::UserIntentDelivery::GuideCurrentRun,
            astra_turn_types::UserIntentStatus::Applied,
            "stop after this tool",
            None,
        );

        assert_eq!(w.history.len(), 2);
        assert!(matches!(
            w.history[0].to_persist(),
            Some(TurnEvent::Assistant { .. })
        ));
        let persisted = w.history[1].to_persist().expect("user cell persists");
        assert!(matches!(
            &persisted,
            TurnEvent::User { text, .. } if text == "stop after this tool"
        ));
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("after".into()),
            text: "new answer".into(),
        }));
        assert_eq!(
            w.active_cell.as_deref().map(cell_kind),
            Some(CellKind::Assistant)
        );

        let mut tool = fresh();
        tool.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "bash".into(),
            description: "running".into(),
            tool_use_id: "live".into(),
            parent_tool_use_id: None,
        }));
        tool.commit_applied_user_intent(
            "intent-2",
            astra_turn_types::UserIntentDelivery::GuideCurrentRun,
            astra_turn_types::UserIntentStatus::Applied,
            "new direction",
            None,
        );
        assert!(tool.has_live_tool_projection());
        assert_eq!(tool.active_tool_use_id.as_deref(), Some("live"));
    }

    #[test]
    fn active_cell_identity_survives_mid_turn_history_insertion_and_commit() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: None,
            text: "visible reasoning".into(),
        }));
        let live_id = w.active_cell_id().expect("live reasoning identity");

        w.commit_applied_user_intent(
            "intent-2",
            astra_turn_types::UserIntentDelivery::GuideCurrentRun,
            astra_turn_types::UserIntentStatus::Applied,
            "new guidance",
            None,
        );

        assert!(w.active_cell_id().is_none());
        assert_eq!(w.history_cell_id(0), live_id);
        assert_ne!(w.history_cell_id(1), live_id);

        w.handle_event(AppEvent::wire(WireEvent::ReasoningDone));

        assert!(w.active_cell().is_none());
        assert_eq!(w.history_cell_id(0), live_id);
        assert_eq!(w.history.len(), w.history_cell_ids.len());
    }

    // ── AnswerDelta ──────────────────────────────────────────────

    #[test]
    fn answer_delta_creates_assistant_then_accumulates() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "Hello ".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "world".into(),
        }));
        let cell = w
            .active_cell
            .as_ref()
            .expect("active_cell should be live")
            .as_any_ref()
            .downcast_ref::<AssistantCell>()
            .expect("should be AssistantCell");
        assert_eq!(cell.source(), "Hello world");
        assert!(cell.is_live());
    }

    #[test]
    fn copy_reads_only_the_current_visible_answer_even_between_thought_deltas() {
        let mut w = fresh();
        w.commit_work_response("previous work");
        w.begin_root_stream();
        assert_eq!(w.current_reply_body(), None);
        for (delta, expected) in [
            ("结果<think>private", "结果"),
            (" draft</think>", "结果"),
            ("正文", "结果正文"),
        ] {
            w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
                model_item_id: None,
                text: delta.into(),
            }));
            assert_eq!(w.current_reply_body().as_deref(), Some(expected));
        }
        w.finish_stream_projection();
        w.commit_concurrent_system(SystemCell::info("status"));
        assert_eq!(w.current_reply_body().as_deref(), Some("结果正文"));
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: None,
            text: "private reasoning".into(),
        }));
        assert_eq!(w.current_reply_body(), None);
    }

    #[test]
    fn stream_close_freezes_reply_without_emitting_turn_summary() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "Complete reply".into(),
        }));

        w.finish_stream_projection();

        assert!(w.active_cell().is_none(), "the live projection must close");
        assert_eq!(w.history.len(), 1, "transport close must not add a summary");
        let assistant = w.history[0]
            .as_any_ref()
            .downcast_ref::<AssistantCell>()
            .expect("the reply is committed as an assistant cell");
        assert!(
            !assistant.is_live(),
            "a closed stream cannot retain typing state"
        );
    }

    #[test]
    fn stream_close_does_not_finalize_a_runtime_owned_tool() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent_fanout".into(),
            description: "three reviews".into(),
            tool_use_id: "fanout-call-live".into(),
            parent_tool_use_id: None,
        }));

        w.finish_stream_projection();

        assert!(w.has_live_tool_projection());
        assert!(w.history.is_empty(), "transport close is not tool failure");
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent_fanout".into(),
            description: "three reviews".into(),
            status: "completed".into(),
            duration_ms: 6_000,
            output_summary: None,
            output: Some(
                serde_json::json!({
                    "status": "completed",
                    "group_id": "review-group",
                    "target_count": 3,
                })
                .to_string(),
            ),
            tool_use_id: "fanout-call-live".into(),
            parent_tool_use_id: None,
        }));
        assert!(!w.has_live_tool_projection());
        assert_eq!(w.history.len(), 1, "one tool call has one visible cell");
        assert!(matches!(
            w.history[0].to_persist(),
            Some(TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Success,
                ..
            })
        ));
    }

    #[test]
    fn parallel_non_agent_tools_settle_by_call_id_without_false_failure() {
        let mut w = fresh();
        for (id, name) in [("call-a", "bash"), ("call-b", "read_file")] {
            w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
                name: name.into(),
                description: format!("running {name}"),
                tool_use_id: id.into(),
                parent_tool_use_id: None,
            }));
        }

        assert_eq!(w.parked_tools.len(), 1);
        assert_eq!(w.active_tool_use_id.as_deref(), Some("call-b"));
        assert!(
            w.history.is_empty(),
            "a sibling start is not a terminal fact"
        );

        for (id, name) in [("call-a", "bash"), ("call-b", "read_file")] {
            w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
                run_id: None,
                name: name.into(),
                description: format!("running {name}"),
                status: "completed".into(),
                duration_ms: 42,
                output_summary: Some("ok".into()),
                output: None,
                tool_use_id: id.into(),
                parent_tool_use_id: None,
            }));
        }

        assert!(!w.has_live_tool_projection());
        assert_eq!(w.history.len(), 2);
        assert!(w.history.iter().all(|cell| matches!(
            cell.to_persist(),
            Some(TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Success,
                ..
            })
        )));
    }

    #[test]
    fn duplicate_non_agent_start_and_completion_are_idempotent() {
        let mut w = fresh();
        for description in ["first projection", "replayed projection"] {
            w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
                name: "skill".into(),
                description: description.into(),
                tool_use_id: "skill-call".into(),
                parent_tool_use_id: None,
            }));
        }
        assert!(w.history.is_empty());

        let completion = WireEvent::ToolCompleted {
            run_id: None,
            name: "skill".into(),
            description: "Running skill: review".into(),
            status: "completed".into(),
            duration_ms: 54,
            output_summary: Some("skill loaded".into()),
            output: None,
            tool_use_id: "skill-call".into(),
            parent_tool_use_id: None,
        };
        w.handle_event(AppEvent::wire(completion.clone()));
        w.handle_event(AppEvent::wire(completion));

        assert_eq!(w.history.len(), 1, "one call id owns one transcript row");
        assert!(matches!(
            w.history[0].to_persist(),
            Some(TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Success,
                duration_ms: 54,
                ..
            })
        ));
    }

    #[test]
    fn parallel_failures_flush_once_per_call_even_when_replayed() {
        let mut w = fresh();
        for id in ["first", "second"] {
            w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
                name: "tool_search".into(),
                description: "Load tools".into(),
                tool_use_id: id.into(),
                parent_tool_use_id: None,
            }));
        }
        for id in ["first", "second"] {
            let failure = WireEvent::ToolCompleted {
                run_id: None,
                name: "tool_search".into(),
                description: "Load tools".into(),
                status: "failed".into(),
                duration_ms: 71,
                output_summary: Some("invalid names".into()),
                output: None,
                tool_use_id: id.into(),
                parent_tool_use_id: None,
            };
            w.handle_event(AppEvent::wire(failure.clone()));
            let rows = w.drain_new_committed();
            assert_eq!(rows.len(), 1);
            assert!(matches!(
                rows[0].to_persist(),
                Some(TurnEvent::Tool {
                    status: crate::tui::turn_event::ToolStatus::Failed,
                    ..
                })
            ));
            w.handle_event(AppEvent::wire(failure));
            assert!(w.drain_new_committed().is_empty());
        }
        assert_eq!(w.history.len(), 2);
    }

    #[test]
    fn late_bash_rtk_receipt_belongs_to_original_run() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::RunBound("first".into())));
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "bash".into(),
            description: "$ cargo check".into(),
            tool_use_id: "late-bash".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        w.begin_root_stream();
        w.handle_event(AppEvent::wire(WireEvent::RunBound("second".into())));
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "bash".into(),
            description: "$ cargo test".into(),
            tool_use_id: "late-bash".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: Some("first".into()),
            name: "bash".into(),
            description: format!(
                "{}$ cargo check",
                crate::cli::cli_config::cli_formatting::RTK_DESCRIPTION_PREFIX
            ),
            status: "completed".into(),
            duration_ms: 42,
            output_summary: None,
            output: None,
            tool_use_id: "late-bash".into(),
            parent_tool_use_id: None,
        }));
        assert_eq!(w.active_tool_use_id.as_deref(), Some("late-bash"));
        assert!(
            w.local_rtk_runs()
                .contains(&("first".to_string(), "late-bash".to_string()))
        );
        assert!(
            !w.local_rtk_runs()
                .contains(&("second".to_string(), "late-bash".to_string()))
        );
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: Some("second".into()),
            name: "bash".into(),
            description: "$ cargo test".into(),
            status: "failed".into(),
            duration_ms: 55,
            output_summary: None,
            output: None,
            tool_use_id: "late-bash".into(),
            parent_tool_use_id: None,
        }));
        assert!(w.active_tool_use_id.is_none());
        assert_eq!(w.local_rtk_runs().len(), 1);
    }

    #[test]
    fn reused_tool_call_id_across_runs_preserves_rtk_for_both_runs() {
        let mut w = fresh();
        for run in ["first", "second"] {
            w.begin_root_stream();
            w.handle_event(AppEvent::wire(WireEvent::RunBound(run.into())));
            w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
                name: "bash".into(),
                description: "$ cargo test".into(),
                tool_use_id: "call_0".into(),
                parent_tool_use_id: None,
            }));
            w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
                run_id: Some(run.into()),
                name: "bash".into(),
                description: format!(
                    "{}$ cargo test",
                    crate::cli::cli_config::cli_formatting::RTK_DESCRIPTION_PREFIX
                ),
                status: "completed".into(),
                duration_ms: 12,
                output_summary: None,
                output: None,
                tool_use_id: "call_0".into(),
                parent_tool_use_id: None,
            }));
            w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        }
        assert!(
            w.local_rtk_runs()
                .contains(&("first".to_string(), "call_0".to_string())),
            "{:?}",
            w.local_rtk_runs()
        );
        assert!(
            w.local_rtk_runs()
                .contains(&("second".to_string(), "call_0".to_string())),
            "{:?}",
            w.local_rtk_runs()
        );
        // Both runs produced distinct committed Bash rows (the second run's
        // reused call_0 was not dropped by the first run's tombstone).
        let bash_rows = w
            .history
            .iter()
            .filter(|cell| {
                matches!(
                    cell.to_persist(),
                    Some(TurnEvent::Tool { ref name, .. }) if name == "bash"
                )
            })
            .count();
        assert_eq!(bash_rows, 2);
    }

    #[test]
    fn late_non_agent_terminal_reconciles_without_duplicating_the_row() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "skill".into(),
            description: "Running skill: review".into(),
            tool_use_id: "late-skill-call".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        assert_eq!(w.history.len(), 2, "uncertain tool plus turn summary");
        assert!(matches!(
            w.history[0].to_persist(),
            Some(TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Uncertain,
                ..
            })
        ));

        let late_completion = WireEvent::ToolCompleted {
            run_id: None,
            name: "skill".into(),
            description: "Running skill: review".into(),
            status: "completed".into(),
            duration_ms: 54,
            output_summary: Some("skill loaded".into()),
            output: None,
            tool_use_id: "late-skill-call".into(),
            parent_tool_use_id: None,
        };
        w.handle_event(AppEvent::wire(late_completion));
        assert_eq!(w.history.len(), 2, "late end is not a second tool call");
        assert!(matches!(
            w.history[0].to_persist(),
            Some(TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Success,
                duration_ms: 54,
                output_summary: Some(ref summary),
                ..
            }) if summary == "skill loaded"
        ));

        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "skill".into(),
            description: "replayed start".into(),
            tool_use_id: "late-skill-call".into(),
            parent_tool_use_id: None,
        }));
        assert!(!w.has_live_tool_projection());
        assert_eq!(w.history.len(), 2, "replayed start is also idempotent");
    }

    #[test]
    fn boundary_drains_parallel_tools_before_live_answer_in_start_order() {
        let mut w = fresh();
        for (id, name) in [("call-a", "bash"), ("call-b", "read_file")] {
            w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
                name: name.into(),
                description: format!("running {name}"),
                tool_use_id: id.into(),
                parent_tool_use_id: None,
            }));
        }
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "answer".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        assert_eq!(w.history.len(), 4, "two tools, answer, then summary");
        for (index, expected_name) in [(0, "bash"), (1, "read_file")] {
            assert!(matches!(
                w.history[index].to_persist(),
                Some(TurnEvent::Tool {
                    name,
                    status: crate::tui::turn_event::ToolStatus::Uncertain,
                    ..
                }) if name == expected_name
            ));
        }
        assert!(matches!(
            w.history[2].to_persist(),
            Some(TurnEvent::Assistant { .. })
        ));
        assert!(matches!(
            w.history[3].to_persist(),
            Some(TurnEvent::TurnSummary { .. })
        ));
    }

    #[test]
    fn missing_tool_terminal_is_uncertain_not_failed() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "skill".into(),
            description: "Running skill: review".into(),
            tool_use_id: "missing-terminal".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        assert!(matches!(
            w.history[0].to_persist(),
            Some(TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Uncertain,
                ..
            })
        ));
    }

    #[test]
    fn server_compaction_preserves_a_live_tool_until_completion() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(tool_started("bash", "build")));
        w.handle_event(AppEvent::wire(WireEvent::Compaction(CompactionEvent::new(
            astra_turn_core::compaction_types::CompactionKind::PressureWarning,
            0.7,
            0,
            7000,
            10000,
            0,
            4,
            vec![],
        ))));
        assert!(w.has_live_tool_projection());
        assert!(matches!(
            w.history[0].to_persist(),
            Some(TurnEvent::System { text, .. }) if text.contains("context pressure 70%")
        ));
        w.handle_event(AppEvent::wire(tool_completed(
            "bash",
            "build",
            "completed",
            10,
            Some("built"),
        )));
        assert!(matches!(
            w.history[1].to_persist(),
            Some(TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Success,
                ..
            })
        ));
        assert!(!w.has_live_tool_projection());
    }

    #[test]
    fn concurrent_runtime_receipt_does_not_finalize_a_live_tool() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent_fanout".into(),
            description: "three reviews".into(),
            tool_use_id: "fanout-call-receipt".into(),
            parent_tool_use_id: None,
        }));

        w.commit_concurrent_system(SystemCell::runtime_work(
            "Three reviews · 3 agents started · parent waits",
        ));

        assert!(w.has_live_tool_projection());
        assert_eq!(w.history.len(), 1, "only the receipt is committed");
        assert!(matches!(
            w.history[0].to_persist(),
            Some(TurnEvent::System { .. })
        ));
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent_fanout".into(),
            description: "three reviews".into(),
            status: "completed".into(),
            duration_ms: 6_000,
            output_summary: None,
            output: Some(
                serde_json::json!({
                    "status": "completed",
                    "group_id": "review-group",
                    "target_count": 3,
                })
                .to_string(),
            ),
            tool_use_id: "fanout-call-receipt".into(),
            parent_tool_use_id: None,
        }));
        assert_eq!(w.history.len(), 2);
        assert!(matches!(
            w.history[1].to_persist(),
            Some(TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Success,
                ..
            })
        ));
    }

    #[test]
    fn answer_delta_finalises_live_reasoning_cell() {
        let mut w = fresh();
        // Begin a reasoning cell then jump straight to answer —
        // models that don't emit ReasoningDone rely on this
        // transition.
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: None,
            text: "thinking".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "answer".into(),
        }));
        // Reasoning must be committed before the assistant cell
        // takes over.
        assert_eq!(w.history.len(), 1);
        let reasoning = &w.history[0];
        let ev = reasoning.to_persist().unwrap();
        assert!(matches!(ev, TurnEvent::Thinking { .. }));
        // Active cell is now the Assistant one.
        assert!(
            matches!(
                w.active_cell.as_deref().map(cell_kind),
                Some(CellKind::Assistant)
            ),
            "answer should supplant reasoning"
        );
    }

    #[test]
    fn reasoning_delta_finalises_live_answer_cell() {
        let mut w = fresh();

        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "answer".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: None,
            text: "late reasoning".into(),
        }));

        assert_eq!(w.history.len(), 1);
        assert!(
            matches!(
                w.history[0].as_any_ref().downcast_ref::<AssistantCell>(),
                Some(assistant) if !assistant.is_live()
            ),
            "the answer lane must be committed before reasoning reopens"
        );
        assert!(matches!(
            w.active_cell.as_deref().map(cell_kind),
            Some(CellKind::Reasoning)
        ));
    }

    #[test]
    fn answer_is_visible_while_tool_remains_live() {
        let mut w = fresh();

        w.handle_event(AppEvent::wire(tool_started("read_file", "Cargo.toml")));
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "answer".into(),
        }));

        assert!(w.history.is_empty(), "running tool must remain live");
        assert!(matches!(
            w.latest_parked_tool()
                .and_then(|cell| cell.as_any_ref().downcast_ref::<ToolCell>()),
            Some(tool) if tool.status == ToolStatus::Running
        ));
        assert!(matches!(
            w.active_cell.as_deref().and_then(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>()),
            Some(answer) if answer.source() == "answer"
        ));
        w.handle_event(AppEvent::wire(tool_completed(
            "read_file",
            "",
            "completed",
            8,
            Some("read 12 lines"),
        )));

        assert_eq!(w.history.len(), 1);
        assert!(matches!(
            w.history[0].as_any_ref().downcast_ref::<ToolCell>(),
            Some(tool) if tool.status == ToolStatus::Success
        ));
        assert!(matches!(
            w.active_cell.as_deref().map(cell_kind),
            Some(CellKind::Assistant)
        ));
        let answer = w
            .active_cell
            .as_deref()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .unwrap();
        assert_eq!(answer.source(), "answer");
    }

    #[test]
    fn interleaved_reasoning_and_answer_remain_visible_while_tool_runs() {
        let mut w = fresh();

        w.handle_event(AppEvent::wire(tool_started("bash", "cargo metadata")));
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: None,
            text: "checking metadata".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDone));
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "metadata is valid".into(),
        }));
        assert!(w.has_live_tool_projection());
        assert!(matches!(
            w.active_cell.as_deref().and_then(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>()),
            Some(answer) if answer.source() == "metadata is valid"
        ));
        w.handle_event(AppEvent::wire(tool_completed(
            "bash",
            "",
            "completed",
            12,
            Some("ok"),
        )));

        assert_eq!(w.history.len(), 2, "reasoning and tool should be settled");
        assert!(matches!(
            w.history[1].as_any_ref().downcast_ref::<ToolCell>(),
            Some(tool) if tool.status == ToolStatus::Success
        ));
        assert!(
            w.history[0]
                .as_any_ref()
                .downcast_ref::<ReasoningCell>()
                .is_some()
        );
        let answer = w
            .active_cell
            .as_deref()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .unwrap();
        assert_eq!(answer.source(), "metadata is valid");
    }

    // ── Reasoning lifecycle ──────────────────────────────────────

    #[test]
    fn reasoning_done_commits_reasoning_cell() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: None,
            text: "step 1".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDone));
        assert_eq!(w.history.len(), 1, "reasoning cell committed");
        assert!(w.active_cell.is_none(), "active cleared after done");
    }

    #[test]
    fn reasoning_done_without_reasoning_is_noop() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDone));
        assert_eq!(w.history.len(), 0);
        assert!(w.active_cell.is_none());
    }

    // ── Tool lifecycle ───────────────────────────────────────────

    #[test]
    fn tool_started_then_completed_commits_cell() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(tool_started("bash", "ls /tmp")));
        assert!(matches!(
            w.active_cell.as_deref().map(cell_kind),
            Some(CellKind::Tool)
        ));
        w.handle_event(AppEvent::wire(tool_completed(
            "bash",
            "",
            "completed",
            42,
            Some("3 entries"),
        )));
        assert_eq!(w.history.len(), 1);
        assert!(w.active_cell.is_none());

        let cell = w.history[0]
            .as_any_ref()
            .downcast_ref::<ToolCell>()
            .unwrap();
        assert_eq!(cell.status, ToolStatus::Success);
        assert_eq!(cell.duration_ms, Some(42));
    }

    #[test]
    fn bash_tool_started_carries_ctrl_b_hint_only_when_enabled() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(tool_started("bash", "sleep 60")));
        let cell = w
            .active_cell
            .as_deref()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<ToolCell>())
            .unwrap();
        assert!(!cell.ctrl_b_background_hint);

        let mut w = fresh();
        w.set_bash_background_hint_enabled(true);
        w.handle_event(AppEvent::wire(tool_started("bash", "sleep 60")));
        let cell = w
            .active_cell
            .as_deref()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<ToolCell>())
            .unwrap();
        assert!(cell.ctrl_b_background_hint);
    }

    #[test]
    fn bash_ctrl_b_hint_updates_existing_active_cell() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(tool_started("bash", "sleep 60")));

        w.set_bash_background_hint_enabled(true);
        let cell = w
            .active_cell
            .as_deref()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<ToolCell>())
            .unwrap();
        assert!(cell.ctrl_b_background_hint);

        w.set_bash_background_hint_enabled(false);
        let cell = w
            .active_cell
            .as_deref()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<ToolCell>())
            .unwrap();
        assert!(!cell.ctrl_b_background_hint);
    }

    #[test]
    fn non_bash_tool_started_ignores_ctrl_b_hint_capability() {
        let mut w = fresh();
        w.set_bash_background_hint_enabled(true);
        w.handle_event(AppEvent::wire(tool_started("read_file", "src/main.rs")));
        let cell = w
            .active_cell
            .as_deref()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<ToolCell>())
            .unwrap();
        assert!(!cell.ctrl_b_background_hint);
    }

    #[test]
    fn agent_spawn_task_started_carries_ctrl_b_hint_but_get_result_does_not() {
        let mut spawn = fresh();
        spawn.handle_event(AppEvent::wire(agent_control_started(
            "spawn", "reviewer", "tu_test", None,
        )));
        spawn.handle_event(AppEvent::wire(tool_started("agent", "reviewer")));
        let spawn_cell = spawn
            .live_task_cell("tu_test")
            .expect("agent spawn should render as a live TaskCell");
        assert!(spawn_cell.ctrl_b_background_hint);

        let mut get_result = fresh();
        get_result.handle_event(AppEvent::wire(agent_control_started(
            "get_result",
            "reviewer",
            "tu_test",
            Some("reviewer@abc"),
        )));
        get_result.handle_event(AppEvent::wire(tool_started("agent", "reviewer")));
        let get_result_cell = get_result
            .live_task_cell("tu_test")
            .expect("agent get_result should render as a live TaskCell");
        assert!(!get_result_cell.ctrl_b_background_hint);
    }

    #[test]
    fn unpaired_tool_completed_synthesises_cell() {
        // A bare ToolCompleted (no preceding ToolStarted) still
        // yields a committed cell. Defensive: journals can
        // sometimes replay events out of order.
        let mut w = fresh();
        w.handle_event(AppEvent::wire(tool_completed(
            "bash",
            "echo hi",
            "completed",
            10,
            None,
        )));
        assert_eq!(w.history.len(), 1);
    }

    // ── Task tool + child routing (P1 of TUI/task UX) ────────────

    fn task_started(tool_use_id: &str, description: &str) -> WireEvent {
        WireEvent::ToolStarted {
            name: "agent".into(),
            description: description.into(),
            tool_use_id: tool_use_id.into(),
            parent_tool_use_id: None,
        }
    }

    fn task_completed(tool_use_id: &str, status: &str, duration_ms: u64) -> WireEvent {
        WireEvent::ToolCompleted {
            run_id: None,
            name: "agent".into(),
            description: String::new(),
            status: status.into(),
            duration_ms,
            output_summary: None,
            output: None,
            tool_use_id: tool_use_id.into(),
            parent_tool_use_id: None,
        }
    }

    fn child_started(parent: &str, id: &str, name: &str, description: &str) -> WireEvent {
        WireEvent::ToolStarted {
            name: name.into(),
            description: description.into(),
            tool_use_id: id.into(),
            parent_tool_use_id: Some(parent.into()),
        }
    }

    fn child_completed(parent: &str, id: &str, status: &str, duration_ms: u64) -> WireEvent {
        WireEvent::ToolCompleted {
            run_id: None,
            name: "bash".into(),
            description: String::new(),
            status: status.into(),
            duration_ms,
            output_summary: None,
            output: None,
            tool_use_id: id.into(),
            parent_tool_use_id: Some(parent.into()),
        }
    }

    use crate::tui::history_cell::task::{TaskCell, TaskStatus};

    #[test]
    fn task_started_creates_taskcell_in_live_slot() {
        // Post multi-slot rework: a Task tool no longer occupies
        // `active_cell` (reserved for non-Task live cells). It goes
        // into `live_tasks` keyed by `tool_use_id`. Verifies the
        // multi-slot register accepts new agents.
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started("tu_parent", "audit cache")));
        let tc = w
            .live_task_cell("tu_parent")
            .expect("task tool must materialise into the live_tasks register");
        assert_eq!(tc.tool_use_id, "tu_parent");
        assert_eq!(tc.description, "audit cache");
        assert_eq!(tc.status, TaskStatus::Running);
    }

    #[test]
    fn nested_tool_start_stays_out_of_parent_transcript() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started("tu_parent", "run things")));
        w.handle_event(AppEvent::wire(child_started(
            "tu_parent",
            "tu_child_1",
            "bash",
            "ls",
        )));
        let tc = w
            .live_task_cell("tu_parent")
            .expect("parent should still be live");
        assert!(tc.children.is_empty(), "parent row remains compact");
        assert!(w.active_cell().is_none(), "nested tool is not a root cell");
        assert!(
            w.history().is_empty(),
            "nested tool is not committed at root"
        );
    }

    #[test]
    fn nested_tool_completion_stays_out_of_parent_transcript() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started("tu_parent", "run")));
        w.handle_event(AppEvent::wire(child_started(
            "tu_parent",
            "tu_child",
            "bash",
            "ls",
        )));
        w.handle_event(AppEvent::wire(child_completed(
            "tu_parent",
            "tu_child",
            "completed",
            50,
        )));
        let tc = w
            .live_task_cell("tu_parent")
            .expect("parent should still be live");
        assert!(tc.children.is_empty(), "child details belong to child view");
        assert!(w.active_cell().is_none());
        assert!(w.history().is_empty());
    }

    #[test]
    fn nested_tool_with_unknown_parent_is_not_guessed_into_root() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(child_started(
            "tu_missing_parent",
            "tu_orphan",
            "bash",
            "ls",
        )));
        assert!(w.active_cell().is_none());
        assert!(w.history().is_empty());
    }

    #[test]
    fn task_completed_transitions_taskcell_and_commits() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started("tu_parent", "run")));
        w.handle_event(AppEvent::wire(child_started(
            "tu_parent",
            "tu_child",
            "bash",
            "ls",
        )));
        w.handle_event(AppEvent::wire(child_completed(
            "tu_parent",
            "tu_child",
            "completed",
            10,
        )));
        w.handle_event(AppEvent::wire(task_completed(
            "tu_parent",
            "completed",
            100,
        )));
        assert!(w.active_cell.is_none(), "task completion commits the cell");
        assert_eq!(w.history.len(), 1);
        let tc = w.history[0]
            .as_any_ref()
            .downcast_ref::<TaskCell>()
            .expect("committed cell must be the TaskCell");
        assert_eq!(tc.status, TaskStatus::Completed);
        assert!(tc.children.is_empty());
    }

    // ── In-flight agent projection for cancellation UI ──────────

    #[test]
    fn agent_tool_started_registers_in_flight_tool_use_id() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started("tu_1", "first")));
        w.handle_event(AppEvent::wire(task_started("tu_2", "second")));
        // Two starts, neither completed — both ids must be
        // projected so Ctrl+C can immediately mark each as cancelling.
        assert_eq!(
            w.in_flight_agent_tool_use_ids(),
            &["tu_1".to_string(), "tu_2".to_string()],
            "both in-flight agent tool-use ids must be tracked in insertion order"
        );
    }

    /// Structured agent lifecycle and live-cell projection must be populated
    /// by the same event without conflating either identity with durable work.
    #[test]
    fn agent_spawn_tool_started_populates_monitor_and_live_projection() {
        let mut w = fresh();
        // Three parallel spawns, like a typical multi-angle review
        // turn. None has completed yet.
        w.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "reviewer-A",
            "spawn-a",
            Some("reviewer-A@a"),
        )));
        w.handle_event(AppEvent::wire(task_started("spawn-a", "reviewer-A")));
        w.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "reviewer-B",
            "spawn-b",
            Some("reviewer-B@b"),
        )));
        w.handle_event(AppEvent::wire(task_started("spawn-b", "reviewer-B")));
        w.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "reviewer-C",
            "spawn-c",
            Some("reviewer-C@c"),
        )));
        w.handle_event(AppEvent::wire(task_started("spawn-c", "reviewer-C")));

        let in_flight = w.in_flight_agent_tool_use_ids().to_vec();
        assert_eq!(
            in_flight.len(),
            3,
            "all in-flight `agent` tool calls must be projected; got {in_flight:?}"
        );
        for expected in ["spawn-a", "spawn-b", "spawn-c"] {
            assert!(
                in_flight.iter().any(|s| s == expected),
                "missing {expected}: {in_flight:?}"
            );
        }

        // The agent_runs registry (logical row UI) should ALSO have
        // entries — they are independent populations of data that
        // serve different presentation concerns. Both must be
        // populated by the same ToolStarted event.
        assert!(
            !w.agent_run_ids().is_empty(),
            "agent_runs registry must mirror live agents so the multi_agent \
             strip and Ctrl+G drilldown surface the same activity"
        );
    }

    #[test]
    fn agent_tool_completed_removes_tool_use_id_from_in_flight() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started("tu_1", "first")));
        w.handle_event(AppEvent::wire(task_started("tu_2", "second")));
        // Completing tu_1 leaves only tu_2 pending.
        w.handle_event(AppEvent::wire(task_completed("tu_1", "completed", 50)));
        assert_eq!(w.in_flight_agent_tool_use_ids(), &["tu_2".to_string()]);
    }

    #[test]
    fn delegation_control_does_not_expose_child_prompt_or_result_in_parent_history() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started(
            "spawn-1",
            "Spawn agent: research",
        )));
        let live = w.live_task_cell("spawn-1").unwrap();
        assert_eq!(live.description, "Spawn agent: research");
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent".into(),
            description: "Spawn agent: research".into(),
            status: "launched".into(),
            duration_ms: 12,
            output_summary: Some("private child result".into()),
            output: Some("private child result".into()),
            tool_use_id: "spawn-1".into(),
            parent_tool_use_id: None,
        }));
        let cell = w
            .history
            .last()
            .unwrap()
            .as_any_ref()
            .downcast_ref::<TaskCell>()
            .unwrap();
        assert_eq!(cell.description, "Spawn agent: research");
        assert!(
            !cell
                .output_summary
                .as_deref()
                .unwrap_or_default()
                .contains("private child result")
        );
    }

    #[test]
    fn rejected_fanout_slot_keeps_reason_but_not_child_payload() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent_fanout".into(),
            description: "Launch agents".into(),
            tool_use_id: "fanout-1".into(),
            parent_tool_use_id: None,
        }));
        let receipt = serde_json::json!({
            "status": "started",
            "group_id": "review-1",
            "agents": [{"slot_index": 0, "status": "failed", "error": "model denied", "result": "private child result"}]
        })
        .to_string();
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent_fanout".into(),
            description: "Launch agents".into(),
            status: "completed".into(),
            duration_ms: 12,
            output_summary: None,
            output: Some(receipt),
            tool_use_id: "fanout-1".into(),
            parent_tool_use_id: None,
        }));
        let cell = w
            .history
            .iter()
            .find_map(|item| item.as_any_ref().downcast_ref::<ToolCell>())
            .expect("fanout task cell");
        let summary = cell.output_summary.as_deref().unwrap_or_default();
        assert!(summary.contains("model denied"), "{summary}");
        assert!(!summary.contains("private child result"), "{summary}");
    }

    #[test]
    fn turn_complete_clears_in_flight_task_set() {
        // Defensive: even if a task completion event is lost,
        // turn_complete MUST reset the set so the next turn's
        // Ctrl+C doesn't target a stale id from the previous
        // conversation.
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started("tu_1", "first")));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        assert!(
            w.in_flight_agent_tool_use_ids().is_empty(),
            "turn boundary must reset cancel bookkeeping: {:?}",
            w.in_flight_agent_tool_use_ids()
        );
    }

    #[test]
    fn turn_complete_preserves_explicit_terminal_agent_projection() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            tool_use_id: "spawn-tu-1".into(),
            agent_id: Some("reviewer-A@abc".into()),
            fanout_slot: None,
            fanout_title: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentControlCompleted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            status: "completed".into(),
            duration_ms: 10,
            output: Some(child_result_wire("reviewer-A@abc", "cancelled", None, None)),
            tool_use_id: "spawn-tu-1".into(),
            agent_id: Some("reviewer-A@abc".into()),
        }));
        assert_eq!(w.agent_run_ids(), vec!["reviewer-A@abc".to_string()]);
        assert_eq!(
            w.agent_run_state("reviewer-A@abc").unwrap().status,
            AgentRunStatus::Cancelled
        );

        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        assert_eq!(w.agent_run_ids(), vec!["reviewer-A@abc".to_string()]);
        assert_eq!(
            w.agent_run_state("reviewer-A@abc").unwrap(),
            AgentRunState::observed(AgentRunStatus::Cancelled),
            "a parent turn boundary must not erase or reinterpret an explicit child terminal event"
        );
    }

    #[test]
    fn later_completed_result_reconciles_cancelled_projection() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentControlCompleted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            status: "completed".into(),
            duration_ms: 10,
            output: Some(result_for_run(
                child_result_wire("reviewer-A@abc", "cancelled", None, None),
                "run-reviewer-A",
            )),
            tool_use_id: "spawn-tu-lifecycle".into(),
            agent_id: Some("reviewer-A@abc".into()),
        }));
        assert_eq!(
            w.agent_run_state("reviewer-A@abc").unwrap().status,
            AgentRunStatus::Cancelled
        );

        w.handle_event(AppEvent::wire(WireEvent::AgentControlCompleted {
            action: "get_result".into(),
            label: "reviewer-A".into(),
            status: "completed".into(),
            duration_ms: 42,
            output: Some(result_for_run(
                child_result_wire("reviewer-A@abc", "completed", Some("done"), Some("normal")),
                "run-reviewer-A",
            )),
            tool_use_id: "result-tu-lifecycle".into(),
            agent_id: Some("reviewer-A@abc".into()),
        }));

        assert_eq!(
            w.agent_run_state("reviewer-A@abc").unwrap().status,
            AgentRunStatus::Completed
        );
        let detail = w.task_cell_anywhere("reviewer-A@abc").unwrap();
        assert!(matches!(
            detail.status,
            crate::tui::history_cell::task::TaskStatus::Completed
        ));
    }

    #[test]
    fn duplicate_agent_tool_started_does_not_double_register() {
        // Replay path: a ToolStarted fired twice for the same id
        // must not inflate the cancel list (otherwise Ctrl+C
        // would cancel twice and risk cancelling the retry).
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started("tu_1", "first")));
        w.handle_event(AppEvent::wire(task_started("tu_1", "first")));
        assert_eq!(w.in_flight_agent_tool_use_ids(), &["tu_1".to_string()]);
    }

    /// A single Ctrl+C must take all projected ids out of the in-flight set so
    /// a follow-up press cannot duplicate the cancellation acknowledgement.
    #[test]
    fn mark_agents_cancelling_drains_in_flight_projection() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(task_started("tu_1", "first")));
        w.handle_event(AppEvent::wire(task_started("tu_2", "second")));
        w.handle_event(AppEvent::wire(task_started("tu_3", "third")));
        assert_eq!(w.in_flight_agent_tool_use_ids().len(), 3);

        let ids = w.in_flight_agent_tool_use_ids().to_vec();
        w.mark_agents_cancelling(&ids);

        assert!(
            w.in_flight_agent_tool_use_ids().is_empty(),
            "after marking cancelling, those ids must NOT appear in the \
             in-flight set or a follow-up Ctrl+C would re-cancel them; got {:?}",
            w.in_flight_agent_tool_use_ids()
        );
        // Cancelling state itself is preserved so the strip can show
        // a "Cancelling…" badge until the worker acks.
        assert!(w.cancelling_agent_tool_use_ids.contains("tu_1"));
        assert!(w.cancelling_agent_tool_use_ids.contains("tu_2"));
        assert!(w.cancelling_agent_tool_use_ids.contains("tu_3"));
    }

    // ── Cancel banner after Ctrl+C ───────────────────────────────

    #[test]
    fn cancel_requested_banner_reports_pending_agents() {
        let mut w = fresh();
        w.commit_cancel_requested_banner(2);
        assert_eq!(w.history.len(), 1);
        let sys = w.history[0]
            .as_any_ref()
            .downcast_ref::<SystemCell>()
            .expect("cancel banner must be a SystemCell");
        assert!(
            sys.message().contains("Stopping 2 local agents"),
            "banner must name the plural count: {}",
            sys.message()
        );
    }

    #[test]
    fn cancel_requested_banner_uses_singular_copy() {
        let mut w = fresh();
        w.commit_cancel_requested_banner(1);
        let sys = w.history[0]
            .as_any_ref()
            .downcast_ref::<SystemCell>()
            .unwrap();
        assert!(
            sys.message().contains("Stopping 1 local agent…"),
            "singular copy required: {}",
            sys.message()
        );
    }

    #[test]
    fn cancel_requested_banner_is_noop_when_count_is_zero() {
        // A bare Ctrl+C with no live sub-agents must NOT add
        // scrollback noise — the interrupt is already visible via
        // rustyline-style feedback in the footer.
        let mut w = fresh();
        w.commit_cancel_requested_banner(0);
        assert!(
            w.history.is_empty(),
            "no banner for zero-cancel Ctrl+C: {:?}",
            w.history.len()
        );
    }

    // ── Turn lifecycle ───────────────────────────────────────────

    #[test]
    fn turn_complete_emits_summary() {
        let mut w = fresh();
        w.handle_event(AppEvent::user("hi".into(), 0));
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "answer".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::new(
            TurnStats {
                elapsed_ms: Some(1_500),
                tokens_in: Some(50),
                tokens_out: Some(10),
                tools: 0,
                ..Default::default()
            },
        ))));
        assert!(w.active_cell.is_none());
        // Expect: user cell + assistant cell + summary cell.
        assert_eq!(w.history.len(), 3);
        assert!(
            w.history
                .last()
                .unwrap()
                .as_any_ref()
                .downcast_ref::<TurnSummaryCell>()
                .is_some()
        );
    }

    #[test]
    fn turn_error_commits_system_error_cell() {
        let mut w = fresh();
        w.handle_event(AppEvent::user("hi".into(), 0));
        w.handle_event(AppEvent::wire(WireEvent::TurnError(
            "<error>rate limited</error>".into(),
        )));
        assert_eq!(w.history.len(), 2);
        let err = w
            .history
            .last()
            .unwrap()
            .as_any_ref()
            .downcast_ref::<SystemCell>()
            .expect("last cell should be SystemCell");
        // Humanisation strips the tag.
        assert_eq!(err.message(), "rate limited");
    }

    // ── Invariant: at most one live cell ─────────────────────────

    #[test]
    fn tool_started_mid_stream_commits_assistant_first() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "first half ".into(),
        }));
        w.handle_event(AppEvent::wire(tool_started("bash", "ls")));
        // Assistant should have been committed before the tool
        // took the active slot. Two cells in history: partial
        // assistant + (nothing else yet).
        assert!(matches!(
            w.active_cell.as_deref().map(cell_kind),
            Some(CellKind::Tool)
        ));
        assert_eq!(w.history.len(), 1);
        let ev = w.history[0].to_persist().unwrap();
        assert!(matches!(ev, TurnEvent::Assistant { .. }));
    }

    // ── Watermark / flush tracking ──────────────────────────────

    #[test]
    fn drain_new_committed_returns_only_unflushed_cells() {
        let mut w = fresh();
        w.handle_event(AppEvent::user("a".into(), 0));
        w.handle_event(AppEvent::user("b".into(), 0));
        // First drain returns both new cells.
        let first = w.drain_new_committed();
        assert_eq!(first.len(), 2, "first drain covers all so far");

        // Second drain returns nothing new.
        let second = w.drain_new_committed();
        assert!(second.is_empty(), "no new cells since first drain");

        // After another commit, only the delta.
        w.handle_event(AppEvent::user("c".into(), 0));
        let third = w.drain_new_committed();
        assert_eq!(third.len(), 1);
    }

    #[test]
    fn mark_all_flushed_suppresses_existing_cells() {
        // Used by resume: after loading history we don't want to
        // reflush it into the terminal, the caller paints it once
        // and advances the watermark.
        let mut w = fresh();
        w.handle_event(AppEvent::user("existing".into(), 0));
        w.mark_all_flushed();
        let out = w.drain_new_committed();
        assert!(out.is_empty(), "marked-flushed cells must not redraw");

        // New cells after the mark still surface.
        w.handle_event(AppEvent::user("new".into(), 0));
        let out = w.drain_new_committed();
        assert_eq!(out.len(), 1);
    }

    #[serial_test::serial]
    #[test]
    fn set_session_id_swaps_without_losing_history() {
        let mut w = fresh();
        w.handle_event(AppEvent::user("before".into(), 0));
        assert_eq!(w.history().len(), 1);
        w.set_session_id("new-sid");
        assert_eq!(w.session_id(), "new-sid");
        assert_eq!(w.history().len(), 1, "history survives sid swap");
    }

    #[test]
    fn ephemeral_warning_is_visible_without_becoming_canonical_history() {
        let mut widget = ChatWidget::new("");
        widget.handle_event(AppEvent::user("pending identity".into(), 0));

        widget.commit_ephemeral_warning("history write failed");

        assert_eq!(widget.history().len(), 2);
        assert!(matches!(
            widget.history()[0].to_persist(),
            Some(TurnEvent::User { .. })
        ));
        assert!(widget.history()[1].to_persist().is_none());
        assert_eq!(widget.history.len(), widget.history_cell_ids.len());
    }

    // ── Last user text lookup ───────────────────────────────────

    #[test]
    fn last_user_text_walks_back_past_trailing_cells() {
        // History ends with non-User cells (assistant + summary);
        // lookup must still surface the most recent user message.
        let mut w = fresh();
        w.handle_event(AppEvent::user("first".into(), 0));
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "reply 1".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        w.handle_event(AppEvent::user("second".into(), 0));
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "reply 2".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        assert_eq!(w.last_user_text().as_deref(), Some("second"));
    }

    #[test]
    fn last_user_text_none_on_empty_history() {
        let w = fresh();
        assert!(w.last_user_text().is_none());
    }

    // ── Replay ──────────────────────────────────────────────────

    #[test]
    fn replay_reconstructs_history_in_order() {
        let mut w = fresh();
        let events = vec![
            TurnEvent::User {
                image_count: 0,
                ts: None,
                text: "hi".into(),
            },
            TurnEvent::Assistant {
                ts: None,
                markdown: "hello".into(),
            },
            TurnEvent::TurnSummary {
                ts: None,
                elapsed_ms: Some(100),
                ttft_ms: None,
                tokens_in: Some(10),
                tokens_out: Some(5),
                cache_read_tokens: None,
                cache_creation_tokens: None,
                model_name: None,
                auxiliary_summary: None,
                measured_input_tokens: None,
                usage_partial: false,
                tools: 0,
                cumulative_tokens: Some(15),
                cumulative_cost_usd: None,
            },
        ];
        w.replay(events);
        assert_eq!(w.history.len(), 3);
        assert!(
            w.history[0].as_any_ref().is::<UserCell>(),
            "first should be User"
        );
        assert!(
            w.history[1].as_any_ref().is::<AssistantCell>(),
            "second should be Assistant"
        );
        assert!(
            w.history[2].as_any_ref().is::<TurnSummaryCell>(),
            "third should be TurnSummary"
        );
    }

    // ── Multi-agent parallel TaskCells ──────────────────────────────

    /// Two parallel agent spawn calls (reference-agent pattern: single
    /// assistant turn, multiple Agent tool uses) must produce TWO
    /// live TaskCells, not one + one-committed-to-scrollback.
    #[test]
    fn two_parallel_task_tools_keep_both_live() {
        let mut w = fresh();
        // Spawn agent A
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "review module X".into(),
            tool_use_id: "agent-A".into(),
            parent_tool_use_id: None,
        }));
        // Spawn agent B (parallel, before A completes)
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "review module Y".into(),
            tool_use_id: "agent-B".into(),
            parent_tool_use_id: None,
        }));

        // Both must be live. New API:
        let live_ids = w.live_task_ids();
        assert!(
            live_ids.contains(&"agent-A".to_string()),
            "agent-A must be live, got {live_ids:?}"
        );
        assert!(
            live_ids.contains(&"agent-B".to_string()),
            "agent-B must be live, got {live_ids:?}"
        );
        assert_eq!(live_ids.len(), 2, "exactly 2 live agents: {live_ids:?}");

        // Neither should have been committed to scrollback yet.
        for cell in w.history() {
            assert!(
                cell.as_any_ref().downcast_ref::<TaskCell>().is_none(),
                "no TaskCell should be in history while parents still live"
            );
        }
    }

    /// Child internals belong to the child transcript. Even when generic
    /// nested tool events arrive on the parent stream, they must not turn the
    /// parent TaskCell into a live tool log or create top-level noise.
    #[test]
    fn agent_child_events_do_not_pollute_parent_taskcells() {
        let mut w = fresh();
        // Structured control bindings prove that A and B have independent
        // child transcripts. Nested events stay isolated even if this
        // metadata arrives later or is unavailable.
        for (id, label) in [("agent-A", "A"), ("agent-B", "B")] {
            w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
                action: "spawn".into(),
                label: label.into(),
                tool_use_id: id.into(),
                agent_id: Some(format!("{label}@test")),
                fanout_slot: None,
                fanout_title: None,
            }));
        }
        // Spawn A and B
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "A".into(),
            tool_use_id: "agent-A".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "B".into(),
            tool_use_id: "agent-B".into(),
            parent_tool_use_id: None,
        }));
        // A generic child event belongs to A, but the parent transcript must
        // stay a compact delegation row. The child AgentLive stream is the
        // canonical place for its details.
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "read_file".into(),
            description: "src/foo.rs".into(),
            tool_use_id: "child-A1".into(),
            parent_tool_use_id: Some("agent-A".into()),
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(
            astra_turn_core::agent_live_event::AgentLiveEvent {
                run_id: "run-A".into(),
                agent_id: "A@test".into(),
                kind: astra_turn_core::agent_live_event::AgentLiveEventKind::ToolStarted {
                    name: "read_file".into(),
                    description: "src/foo.rs".into(),
                    tool_use_id: "child-A1".into(),
                },
            },
        )));

        // The child must not show up under A, under B, or at top level.
        let cell_a = w.live_task_cell("agent-A").expect("A still live");
        assert_eq!(cell_a.children.len(), 0, "A remains a compact parent row");

        let cell_b = w.live_task_cell("agent-B").expect("B still live");
        assert_eq!(cell_b.children.len(), 0, "B must have 0 children");
        assert!(w.active_cell().is_none(), "no child ToolCell at the root");
        assert!(w.history().is_empty(), "no child row in scrollback");
        let child_cell = w.agent_run_cell("A@test").expect("child projection exists");
        assert_eq!(
            child_cell.children.len(),
            1,
            "child tools stay in child view"
        );
        let (child_events, dropped) = w.agent_live_transcript_replay("A@test", "run-A");
        assert_eq!(dropped, 0);
        assert!(matches!(
            child_events.as_slice(),
            [event] if matches!(&event.kind, astra_turn_core::agent_live_event::AgentLiveEventKind::ToolStarted { .. })
        ));
    }

    #[test]
    fn fanout_child_events_do_not_create_root_agent_rows() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent_fanout".into(),
            description: "three reviews".into(),
            tool_use_id: "fanout-call".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "slot 1".into(),
            tool_use_id: "fanout-slot-1".into(),
            parent_tool_use_id: Some("fanout-call".into()),
        }));
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent".into(),
            description: "slot 1".into(),
            status: "completed".into(),
            duration_ms: 10,
            output_summary: Some("slot complete".into()),
            output: None,
            tool_use_id: "fanout-slot-1".into(),
            parent_tool_use_id: Some("fanout-call".into()),
        }));

        assert!(
            w.live_task_ids().is_empty(),
            "fanout slots are not root rows"
        );
        assert!(
            w.agent_run_ids().is_empty(),
            "no guessed child run is created"
        );
        assert!(
            w.history().is_empty(),
            "fanout is still one live parent call"
        );
        assert!(w.has_live_tool_projection());

        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent_fanout".into(),
            description: "three reviews".into(),
            status: "completed".into(),
            duration_ms: 20,
            output_summary: None,
            output: Some(
                r#"{"status":"started","group_id":"review-group","target_count":1}"#.into(),
            ),
            tool_use_id: "fanout-call".into(),
            parent_tool_use_id: None,
        }));
        assert_eq!(w.history().len(), 1, "only the fanout parent is visible");

        // Child transport can lag behind the launch receipt and can replay
        // the same boundary. It must remain hidden after the parent settles.
        for _ in 0..2 {
            w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
                name: "agent".into(),
                description: "late slot 1".into(),
                tool_use_id: "late-fanout-slot-1".into(),
                parent_tool_use_id: Some("fanout-call".into()),
            }));
        }
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent".into(),
            description: "late slot 1".into(),
            status: "completed".into(),
            duration_ms: 5,
            output_summary: Some("late slot complete".into()),
            output: None,
            tool_use_id: "late-fanout-slot-1".into(),
            parent_tool_use_id: Some("fanout-call".into()),
        }));
        assert!(w.live_task_ids().is_empty());
        assert_eq!(
            w.history().len(),
            1,
            "late fanout children stay out of root history"
        );
    }

    #[test]
    fn nested_child_before_agent_metadata_never_blocks_parent_answer() {
        let mut w = fresh();
        // Nested tool ownership is explicit in the event. It must not depend
        // on a later structured control event to stay out of the root view.
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "read_file".into(),
            description: "child.rs".into(),
            tool_use_id: "early-child".into(),
            parent_tool_use_id: Some("late-parent".into()),
        }));
        assert!(!w.has_live_tool_projection());

        // Structured ownership can arrive later without repairing a
        // speculative root tool cell.
        w.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "late child",
            "late-parent",
            Some("late-child@test"),
        )));
        assert!(!w.has_live_tool_projection());

        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "parent answer is immediately visible".into(),
        }));
        let answer = w
            .active_cell()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<AssistantCell>())
            .expect("the parent answer must not remain buffered behind the child");
        assert_eq!(answer.source(), "parent answer is immediately visible");

        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "read_file".into(),
            description: "child.rs".into(),
            status: "completed".into(),
            duration_ms: 10,
            output_summary: Some("ok".into()),
            output: None,
            tool_use_id: "early-child".into(),
            parent_tool_use_id: Some("late-parent".into()),
        }));
        assert!(
            w.history().is_empty(),
            "the late child never becomes root history"
        );
    }

    /// When agent A completes while B is still running, only A is
    /// committed to scrollback. B continues live with no disruption.
    #[test]
    fn completing_one_parallel_agent_leaves_others_live() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "A".into(),
            tool_use_id: "agent-A".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "B".into(),
            tool_use_id: "agent-B".into(),
            parent_tool_use_id: None,
        }));
        // Complete A
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent".into(),
            description: "A".into(),
            status: "completed".into(),
            duration_ms: 100,
            output_summary: Some("done".into()),
            output: None,
            tool_use_id: "agent-A".into(),
            parent_tool_use_id: None,
        }));

        // A is gone from live, in history. B still live.
        let live = w.live_task_ids();
        assert_eq!(live, vec!["agent-B".to_string()], "only B live: {live:?}");
        let task_cells_in_history: Vec<&TaskCell> = w
            .history()
            .iter()
            .filter_map(|c| c.as_any_ref().downcast_ref::<TaskCell>())
            .collect();
        assert_eq!(
            task_cells_in_history.len(),
            1,
            "exactly A should be in history"
        );
    }

    /// Once all parallel agents complete, history holds them all in
    /// completion order. No ghost live entries.
    #[test]
    fn all_parallel_agents_complete_into_history() {
        let mut w = fresh();
        for id in ["agent-A", "agent-B", "agent-C"] {
            w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
                name: "agent".into(),
                description: id.into(),
                tool_use_id: id.into(),
                parent_tool_use_id: None,
            }));
        }
        for id in ["agent-B", "agent-A", "agent-C"] {
            // out-of-order completions
            w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
                run_id: None,
                name: "agent".into(),
                description: id.into(),
                status: "completed".into(),
                duration_ms: 50,
                output_summary: None,
                output: None,
                tool_use_id: id.into(),
                parent_tool_use_id: None,
            }));
        }
        assert_eq!(w.live_task_ids().len(), 0, "no live agents left");
        let task_cells: Vec<&TaskCell> = w
            .history()
            .iter()
            .filter_map(|c| c.as_any_ref().downcast_ref::<TaskCell>())
            .collect();
        assert_eq!(task_cells.len(), 3, "all 3 in history");
    }

    /// Cancellation projection sees every parallel agent, not just the most
    /// recent one.
    #[test]
    fn in_flight_agent_tool_use_ids_include_all_parallel_agents() {
        let mut w = fresh();
        for id in ["agent-A", "agent-B", "agent-C"] {
            w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
                name: "agent".into(),
                description: id.into(),
                tool_use_id: id.into(),
                parent_tool_use_id: None,
            }));
        }
        let ids = w.in_flight_agent_tool_use_ids();
        assert_eq!(ids.len(), 3, "all 3 in flight: {ids:?}");
        for id in ["agent-A", "agent-B", "agent-C"] {
            assert!(ids.iter().any(|s| s == id), "{id} missing: {ids:?}");
        }
    }

    /// CRITICAL regression: a new user submit must drain any live
    /// parallel agents from the previous turn. Otherwise an
    /// abnormally-ended turn (server stream drop with no
    /// TurnComplete) leaks live_tasks across turns and
    /// `on_turn_complete` of the NEXT turn snapshots them as though
    /// they belonged to that turn.
    #[test]
    fn user_submit_drains_live_tasks_from_prior_turn() {
        let mut w = fresh();
        // Spawn 2 parallel agents in the implicit prior turn.
        for id in ["agent-A", "agent-B"] {
            w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
                name: "agent".into(),
                description: id.into(),
                tool_use_id: id.into(),
                parent_tool_use_id: None,
            }));
        }
        // Server drops without TurnComplete. User types a new message.
        w.handle_event(AppEvent::user("next request".into(), 0));
        // Live register must be empty; the orphan agents are now in
        // history (finalized as Failed via TaskCell::finalize()).
        assert_eq!(
            w.live_task_ids().len(),
            0,
            "user submit must drain live_tasks: {:?}",
            w.live_task_ids()
        );
        assert_eq!(
            w.in_flight_agent_tool_use_ids().len(),
            0,
            "user submit must clear in-flight agent projection: {:?}",
            w.in_flight_agent_tool_use_ids()
        );
        // Both orphan agents should appear in history as finalized
        // TaskCells (Failed status from finalize()).
        let task_cells_in_history: Vec<&TaskCell> = w
            .history()
            .iter()
            .filter_map(|c| c.as_any_ref().downcast_ref::<TaskCell>())
            .collect();
        assert_eq!(
            task_cells_in_history.len(),
            2,
            "orphan agents must end up in history, got {}",
            task_cells_in_history.len()
        );
    }

    #[test]
    fn user_submit_preserves_terminal_agent_runs_with_bounded_registry() {
        let mut w = fresh();
        // Turn 1: spawn two agents, both finish.
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            tool_use_id: "spawn-tu-1".into(),
            agent_id: Some("reviewer-A@abc".into()),
            fanout_slot: None,
            fanout_title: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentControlCompleted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            status: "completed".into(),
            duration_ms: 10,
            output: Some(r#"{"status":"completed","agent_id":"reviewer-A@abc"}"#.into()),
            tool_use_id: "spawn-tu-1".into(),
            agent_id: Some("reviewer-A@abc".into()),
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "reviewer-B".into(),
            tool_use_id: "spawn-tu-2".into(),
            agent_id: Some("reviewer-B@def".into()),
            fanout_slot: None,
            fanout_title: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentControlCompleted {
            action: "spawn".into(),
            label: "reviewer-B".into(),
            status: "failed".into(),
            duration_ms: 5,
            output: Some(r#"{"status":"failed","agent_id":"reviewer-B@def"}"#.into()),
            tool_use_id: "spawn-tu-2".into(),
            agent_id: Some("reviewer-B@def".into()),
        }));
        assert_eq!(
            w.agent_run_ids().len(),
            2,
            "both completed agents present at end of prior turn"
        );

        // Starting the next parent turn does not change child outcomes.
        w.handle_event(AppEvent::user("next".into(), 0));
        assert_eq!(
            w.agent_run_ids().len(),
            2,
            "terminal child projections remain inspectable across parent turns: {:?}",
            w.agent_run_ids()
        );
    }

    #[test]
    fn user_submit_degrades_live_agent_to_unconfirmed_without_erasing_it() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "stuck-agent".into(),
            tool_use_id: "spawn-tu-x".into(),
            agent_id: Some("stuck@id".into()),
            fanout_slot: None,
            fanout_title: None,
        }));
        // No AgentControlCompleted — the stream dropped.
        assert_eq!(w.agent_run_ids().len(), 1, "agent is live");

        w.handle_event(AppEvent::user("next".into(), 0));
        assert_eq!(w.agent_run_ids(), vec!["stuck@id".to_string()]);
        let state = w.agent_run_state("stuck@id").unwrap();
        assert_eq!(state.status, AgentRunStatus::Starting);
        assert_eq!(
            state.confidence,
            AgentProjectionConfidence::Unconfirmed,
            "a missing terminal event is uncertainty, not completion or failure"
        );
    }

    /// HIGH regression: a duplicate `ToolStarted` for an existing
    /// live task should update the description (in case the model
    /// emits the started event with extra detail on retry/replay),
    /// not silently drop it. This pins the documented "first wins,
    /// additional events update description" policy.
    #[test]
    fn duplicate_tool_started_updates_description() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "initial".into(),
            tool_use_id: "agent-A".into(),
            parent_tool_use_id: None,
        }));
        // Same id, different description (e.g. server retry with
        // a more detailed task description).
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "refined description".into(),
            tool_use_id: "agent-A".into(),
            parent_tool_use_id: None,
        }));
        // Still exactly one live entry — not duplicated into history.
        assert_eq!(w.live_task_ids().len(), 1);
        let tc = w.live_task_cell("agent-A").unwrap();
        // The description was updated, not discarded.
        assert_eq!(
            tc.description, "refined description",
            "duplicate ToolStarted should update description"
        );
    }

    /// HIGH regression: a parent `ToolCompleted` arriving AFTER
    /// `on_turn_complete` already drained the live_tasks must NOT
    /// synthesize a duplicate ToolCell or otherwise misrender. The
    /// in-flight agent projection was cleared, the live cell was finalized
    /// and committed; the late ToolCompleted is a no-op.
    #[test]
    fn late_tool_completed_after_turn_complete_is_noop() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "agent-A".into(),
            tool_use_id: "agent-A".into(),
            parent_tool_use_id: None,
        }));
        let history_len_before_turn_complete = w.history().len();
        // Turn ends — agent-A finalized as Failed and committed.
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::new(
            TurnStats {
                elapsed_ms: None,
                ttft_ms: None,
                tokens_in: None,
                tokens_out: None,
                cache_read_tokens: None,
                cache_creation_tokens: None,
                model_name: None,
                auxiliary_summary: None,
                measured_input_tokens: None,
                usage_partial: false,
                tools: 0,
                cumulative_tokens: None,
                cumulative_cost_usd: None,
            },
        ))));
        let history_len_after_turn_complete = w.history().len();
        assert!(
            history_len_after_turn_complete > history_len_before_turn_complete,
            "agent-A and turn summary should land in history"
        );

        // Late ToolCompleted for agent-A — must be a no-op, not
        // synthesize a new cell.
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent".into(),
            description: "agent-A".into(),
            status: "completed".into(),
            duration_ms: 100,
            output_summary: Some("done".into()),
            output: None,
            tool_use_id: "agent-A".into(),
            parent_tool_use_id: None,
        }));

        let history_len_after_late_event = w.history().len();
        assert_eq!(
            history_len_after_late_event, history_len_after_turn_complete,
            "late ToolCompleted must NOT add a new cell to history"
        );
    }

    #[test]
    fn late_agent_control_completed_reconciles_retained_projection() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            tool_use_id: "spawn-tu-late".into(),
            agent_id: Some("reviewer-A@late".into()),
            fanout_slot: None,
            fanout_title: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        assert_eq!(
            w.agent_run_state("reviewer-A@late").unwrap().confidence,
            AgentProjectionConfidence::Unconfirmed
        );

        w.handle_event(AppEvent::wire(WireEvent::AgentControlCompleted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            status: "completed".into(),
            duration_ms: 10,
            output: Some(child_result_wire(
                "reviewer-A@late",
                "cancelled",
                None,
                None,
            )),
            tool_use_id: "spawn-tu-late".into(),
            agent_id: Some("reviewer-A@late".into()),
        }));

        assert_eq!(w.agent_run_ids(), vec!["reviewer-A@late".to_string()]);
        assert_eq!(
            w.agent_run_state("reviewer-A@late").unwrap().status,
            AgentRunStatus::Cancelled
        );
    }

    #[test]
    fn agent_live_gap_marks_projection_incomplete_without_fabricating_output() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentLiveGap(
            astra_turn_core::agent_live_event::AgentLiveGap {
                run_id: "run-reviewer".into(),
                agent_id: "reviewer".into(),
                dropped_event_count: 2,
            },
        )));

        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].state.confidence,
            AgentProjectionConfidence::Unconfirmed
        );
        assert_eq!(rows[0].run_id.as_deref(), Some("run-reviewer"));
        assert_eq!(
            rows[0].attention_summary.as_deref(),
            Some("Live activity incomplete · 2 updates skipped · syncing durable state")
        );
        assert!(
            w.history().is_empty(),
            "a transport gap must not become a synthetic conversation message"
        );

        let notices = |widget: &ChatWidget| {
            widget
                .history()
                .iter()
                .filter_map(|cell| cell.as_any_ref().downcast_ref::<SystemCell>())
                .filter(|cell| cell.message().contains("/agent"))
                .count()
        };
        w.handle_event(AppEvent::wire(WireEvent::TurnError("stopped".into())));
        w.notify_unconfirmed_agents();
        assert_eq!(notices(&w), 1);

        // Reconciling two identities for this run must preserve the notice.
        w.agent_runs.ensure_labeled(
            "run-reviewer".into(),
            "reviewer".into(),
            AgentRunLabelKind::RoutingFallback,
            AgentRunState::unconfirmed(AgentRunStatus::Running),
        );
        w.agent_runs.rename("reviewer", "run-reviewer".into());
        assert_eq!(w.agent_run_ids(), ["run-reviewer"]);
        w.handle_event(AppEvent::wire(WireEvent::TurnError("stopped again".into())));
        w.notify_unconfirmed_agents();
        assert_eq!(notices(&w), 1);
    }

    #[test]
    fn turn_error_points_to_agent_output_only_when_observation_is_lost() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};
        let mut w = fresh();
        for id in ["a", "b"] {
            w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
                run_id: id.into(),
                agent_id: id.into(),
                kind: AgentLiveEventKind::OutputDelta {
                    model_item_id: None,
                    text: "partial findings".into(),
                },
            })));
        }
        w.handle_event(AppEvent::wire(WireEvent::TurnError("stopped".into())));
        let last_message = |widget: &ChatWidget| {
            widget
                .history
                .last()
                .unwrap()
                .as_any_ref()
                .downcast_ref::<SystemCell>()
                .unwrap()
                .message()
                .to_owned()
        };
        w.notify_unconfirmed_agents();
        assert!(last_message(&w).contains("/agent"));
        for id in ["a", "b"] {
            assert_eq!(
                w.agent_run_state(id).unwrap().confidence,
                AgentProjectionConfidence::Unconfirmed
            );
        }
        w.handle_event(AppEvent::wire(WireEvent::TurnError(
            "second failure".into(),
        )));
        w.notify_unconfirmed_agents();
        assert_eq!(last_message(&w), "second failure");
    }

    #[test]
    fn late_agent_terminated_reconciles_unconfirmed_projection() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveTermination,
        };

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@late-term".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "running".into(),
            },
        })));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        assert_eq!(
            w.agent_run_state("reviewer@late-term").unwrap().confidence,
            AgentProjectionConfidence::Unconfirmed
        );

        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@late-term".into(),
            kind: AgentLiveEventKind::AgentTerminated {
                termination: AgentLiveTermination::Cancelled,
                duration_ms: 20,
                reason: Some("late termination".into()),
            },
        })));

        assert_eq!(
            w.agent_run_state("reviewer@late-term").unwrap().status,
            AgentRunStatus::Cancelled
        );
    }

    /// REGRESSION (session 2a98814b): pressing Ctrl+G after sub-agents
    /// have completed used to silently no-op. The user lost any way to
    /// drill into the agents' output. Now `agent_monitor_snapshot`
    /// returns the most-recent completed Task cells too.
    #[test]
    fn agents_drilldown_includes_recent_completed_after_strip_dismissed() {
        let mut w = fresh();
        // Spawn 3 parallel agents, complete all of them.
        for id in ["agent-A", "agent-B", "agent-C"] {
            let tool_use_id = format!("spawn-{id}");
            w.handle_event(AppEvent::wire(agent_control_started(
                "spawn",
                id,
                &tool_use_id,
                Some(id),
            )));
            let output = child_result_wire(id, "completed", Some(&format!("done-{id}")), None);
            w.handle_event(AppEvent::wire(agent_control_completed(
                "spawn",
                id,
                "completed",
                12_000,
                Some(&output),
                &tool_use_id,
                Some(id),
            )));
        }

        // Live strip is empty (all completed) — the pre-fix Ctrl+G path.
        assert_eq!(
            w.live_task_ids().len(),
            0,
            "all agents completed, live strip should be empty"
        );

        // New behavior: drilldown rows include the recent completions.
        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(
            rows.len(),
            3,
            "Ctrl+G must surface the 3 completed agents so the user \
             can still drill into their output"
        );
        // All 3 should be flagged as not-live so the view renders the
        // ✓ icon instead of the spinner.
        assert!(
            rows.iter()
                .all(|r| r.state.status == AgentRunStatus::Completed),
            "completed-only rows must report completed status"
        );
        let ids: Vec<&str> = rows.iter().map(|r| r.agent_id.as_str()).collect();
        for id in ["agent-A", "agent-B", "agent-C"] {
            assert!(
                ids.contains(&id),
                "missing completed agent {id}; rows={ids:?}"
            );
        }
    }

    /// `max_recent_completed=0` ⇒ live-only behaviour (pre-fix
    /// shape). Used by callers that explicitly want the strip-mirror.
    #[test]
    fn agents_drilldown_with_zero_recent_returns_only_live() {
        let mut w = fresh();
        // Spawn one agent and complete it.
        w.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "live-only check",
            "spawn-X",
            Some("agent-X"),
        )));
        w.handle_event(AppEvent::wire(agent_control_completed(
            "spawn",
            "live-only check",
            "completed",
            1_000,
            Some(r#"{"status":"completed","agent_id":"agent-X","result":"done"}"#),
            "spawn-X",
            Some("agent-X"),
        )));

        let rows = w.agent_monitor_snapshot(0);
        assert!(
            rows.is_empty(),
            "max_recent_completed=0 must NOT surface completed rows"
        );
    }

    #[test]
    fn agent_workbench_does_not_inherit_compact_strip_terminal_limit() {
        let mut widget = fresh();
        for index in 0..8 {
            let agent_id = format!("reviewer-{index}");
            let tool_use_id = format!("spawn-{index}");
            widget.handle_event(AppEvent::wire(agent_control_started(
                "spawn",
                &agent_id,
                &tool_use_id,
                Some(&agent_id),
            )));
            let output = child_result_wire(
                &agent_id,
                "completed",
                Some(&format!("finding-{index}")),
                None,
            );
            widget.handle_event(AppEvent::wire(agent_control_completed(
                "spawn",
                &format!("reviewer-{index}"),
                "completed",
                1_000,
                Some(&output),
                &tool_use_id,
                Some(&format!("reviewer-{index}")),
            )));
        }

        assert_eq!(widget.agent_monitor_snapshot(5).len(), 5);
        assert_eq!(widget.agent_workbench_snapshot().len(), 8);
    }

    /// `task_cell_anywhere` finds completed agents in history so
    /// Ctrl+G drill-in still works after the live strip is gone.
    #[test]
    fn task_cell_anywhere_finds_completed_in_history() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "find me".into(),
            tool_use_id: "completed-id".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent".into(),
            description: "find me".into(),
            status: "completed".into(),
            duration_ms: 250,
            output_summary: Some("done".into()),
            output: None,
            tool_use_id: "completed-id".into(),
            parent_tool_use_id: None,
        }));
        // No longer in live register.
        assert!(w.live_task_cell("completed-id").is_none());
        // But still findable in history.
        let found = w
            .task_cell_anywhere("completed-id")
            .expect("completed cell must be findable in history");
        assert_eq!(found.tool_use_id, "completed-id");
        assert_eq!(found.description, "find me");
        // Unknown id returns None.
        assert!(w.task_cell_anywhere("nope").is_none());
    }

    /// Live agents come BEFORE completed ones — the user's mental
    /// model is "what's running now first, history second."
    #[test]
    fn agents_drilldown_orders_live_before_completed() {
        let mut w = fresh();
        // Complete one, then start a new live one.
        w.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "old completed",
            "spawn-old",
            Some("old"),
        )));
        w.handle_event(AppEvent::wire(agent_control_completed(
            "spawn",
            "old completed",
            "completed",
            500,
            Some(&child_result_wire("old", "completed", Some("done"), None)),
            "spawn-old",
            Some("old"),
        )));
        w.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "new live",
            "spawn-new",
            Some("new"),
        )));
        w.handle_event(AppEvent::wire(agent_control_completed(
            "spawn",
            "new live",
            "completed",
            0,
            Some(&spawn_receipt_wire("new", "run-new")),
            "spawn-new",
            Some("new"),
        )));

        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].agent_id, "new", "live must come first");
        assert_eq!(rows[0].state.status, AgentRunStatus::Running);
        assert_eq!(rows[1].agent_id, "old", "completed must come second");
        assert_eq!(rows[1].state.status, AgentRunStatus::Completed);
    }

    #[test]
    fn agent_spawn_control_tool_creates_logical_agent_row() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "Review architecture",
            "spawn-arch",
            None,
        )));
        w.handle_event(AppEvent::wire(agent_control_completed(
            "spawn",
            "Review architecture",
            "completed",
            0,
            Some(&spawn_receipt_wire(
                "arch-reviewer@abc12345",
                "run-arch-reviewer",
            )),
            "spawn-arch",
            Some("arch-reviewer@abc12345"),
        )));

        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(
            rows.len(),
            1,
            "spawn control cell must not appear as its own agent row"
        );
        assert_eq!(rows[0].agent_id, "arch-reviewer@abc12345");
        assert_eq!(rows[0].name, "Review architecture");
        assert_eq!(rows[0].state.status, AgentRunStatus::Running);

        let detail = w
            .task_cell_anywhere("arch-reviewer@abc12345")
            .expect("logical agent row should be drillable");
        assert_eq!(detail.description, "Review architecture");

        // Routing-only activity and the durable binding name describe the
        // same execution, but neither replaces its explicit task description.
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(
            astra_turn_core::agent_live_event::AgentLiveEvent {
                run_id: "run-arch-reviewer".into(),
                agent_id: "arch-reviewer@abc12345".into(),
                kind: astra_turn_core::agent_live_event::AgentLiveEventKind::OutputDelta {
                    model_item_id: Some("answer".into()),
                    text: "review evidence".into(),
                },
            },
        )));
        assert_eq!(w.agent_monitor_snapshot(5)[0].name, "Review architecture");
        w.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![server_run_node(
                "run-arch-reviewer",
                astra_thin_client::SessionRunLifecycleStatus::Completed,
                4,
            )],
            false,
        ));
        assert_eq!(w.agent_monitor_snapshot(5)[0].name, "Review architecture");
        w.handle_event(AppEvent::wire(agent_control_started(
            "get_result",
            "Wait for review",
            "wait-arch",
            Some("arch-reviewer@abc12345"),
        )));
        w.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "Wait for review",
            "completed",
            42,
            Some(&result_for_run(
                child_result_wire(
                    "arch-reviewer@abc12345",
                    "completed",
                    Some("review evidence"),
                    None,
                ),
                "run-arch-reviewer",
            )),
            "wait-arch",
            Some("arch-reviewer@abc12345"),
        )));
        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].name, "Review architecture");
        assert_eq!(rows[0].run_id.as_deref(), Some("run-arch-reviewer"));
        assert_eq!(
            rows[0].state,
            AgentRunState::confirmed_server(AgentRunStatus::Completed)
        );
        assert_eq!(
            rows[0].control_target,
            Some(
                crate::tui::agent_run_projection::AgentControlTarget::DurableRun {
                    run_id: "run-arch-reviewer".into(),
                }
            )
        );
        assert_eq!(
            rows[0].transcript_target,
            Some(crate::tui::agent_run_projection::AgentTranscriptTarget::DurableServer)
        );
    }

    #[test]
    fn get_result_updates_logical_agent_detail() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(agent_control_completed(
            "spawn",
            "ux-reviewer",
            "completed",
            0,
            Some(&spawn_receipt_wire(
                "ux-reviewer@def67890",
                "run-ux-reviewer",
            )),
            "spawn-ux",
            Some("ux-reviewer@def67890"),
        )));
        w.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "ux-reviewer",
            "completed",
            123,
            Some(&result_for_run(
                child_result_wire(
                    "ux-reviewer@def67890",
                    "completed",
                    Some("finding one\nfinding two"),
                    Some("normal"),
                ),
                "run-ux-reviewer",
            )),
            "result-ux",
            Some("ux-reviewer@def67890"),
        )));

        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state.status, AgentRunStatus::Completed);
        let detail = w.task_cell_anywhere("ux-reviewer@def67890").unwrap();
        assert_eq!(
            detail.output_summary.as_deref(),
            Some("finding one\nfinding two")
        );
    }

    #[test]
    fn malformed_get_result_does_not_complete_agent() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "reviewer",
            "completed",
            77,
            Some(r#"{"agent_id":"reviewer@abc12345","finish_reason":"normal","result":"done"}"#),
            "result-reviewer",
            Some("reviewer@abc12345"),
        )));

        let rows = w.agent_monitor_snapshot(5);
        assert!(rows.is_empty());
    }

    #[test]
    fn still_running_agent_detail_shows_wait_status() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "reviewer",
            "completed",
            120_000,
            Some(&result_for_run(
                still_running_result_wire("reviewer@abc12345", 120, "call again"),
                "test-run",
            )),
            "result-reviewer",
            Some("reviewer@abc12345"),
        )));

        let detail = w.task_cell_anywhere("reviewer@abc12345").unwrap();
        assert!(matches!(
            detail.status,
            crate::tui::history_cell::task::TaskStatus::Running
        ));
        assert_eq!(
            detail.output_summary.as_deref(),
            Some("Agent is running after 120s. call again")
        );
    }

    #[test]
    fn still_running_agent_result_appends_without_clobbering_live_output() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@abc12345".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "live token".into(),
            },
        })));
        w.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "reviewer",
            "completed",
            120_000,
            Some(&result_for_run(
                still_running_result_wire("reviewer@abc12345", 120, "call again"),
                "test-run",
            )),
            "result-reviewer",
            Some("reviewer@abc12345"),
        )));

        let detail = w.task_cell_anywhere("reviewer@abc12345").unwrap();
        let output = detail.output_summary.as_deref().unwrap_or("");
        assert!(output.contains("live token"));
        assert!(output.contains("Agent is running after 120s. call again"));
    }

    #[test]
    fn live_run_start_binds_transcript_location_without_inventing_control_ownership() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal,
        };

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-child-1".into(),
            agent_id: "reviewer@run-child-1".into(),
            kind: AgentLiveEventKind::Signal(AgentLiveSignal::RunStarted {
                parent_run_id: Some("run-root".into()),
                depth: 2,
                spawn_tool_call_id: None,
                transcript_location: astra_turn_types::AgentTranscriptLocation::DurableServer,
            }),
        })));

        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.agent_id, "reviewer@run-child-1");
        assert_eq!(row.run_id.as_deref(), Some("run-child-1"));
        assert_eq!(row.parent_run_id.as_deref(), Some("run-root"));
        assert_eq!(
            row.depth, 2,
            "canonical depth is preserved even when the parent is not visible"
        );
        assert!(row.available_actions.is_empty());
        assert!(row.control_target.is_none());
        assert_eq!(
            row.transcript_target,
            Some(crate::tui::agent_run_projection::AgentTranscriptTarget::DurableServer)
        );
        assert!(
            widget
                .agent_run_cell("reviewer@run-child-1")
                .unwrap()
                .output_summary
                .is_none()
        );
    }

    #[test]
    fn live_agent_attention_is_waiting_not_generic_running_output() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal,
        };

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-attention".into(),
            agent_id: "reviewer@attention".into(),
            kind: AgentLiveEventKind::Signal(AgentLiveSignal::ApprovalRequired {
                request_id: "approval-1".into(),
                tool: "bash".into(),
                approval_kind: "explicit".into(),
                path: None,
                detail: Some("git status".into()),
                display_label: None,
            }),
        })));

        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state.status, AgentRunStatus::Waiting);
        assert_eq!(
            rows[0].attention_summary.as_deref(),
            Some("Approval required · git status")
        );
        assert!(matches!(
            widget
                .agent_run_cell("reviewer@attention")
                .map(|cell| cell.status),
            Some(crate::tui::history_cell::task::TaskStatus::Waiting)
        ));
        assert_eq!(
            widget
                .agent_run_cell("reviewer@attention")
                .and_then(|cell| cell.output_summary.as_deref()),
            None,
            "attention text belongs to the typed attention field, not the live output buffer"
        );

        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-attention".into(),
            agent_id: "reviewer@attention".into(),
            kind: AgentLiveEventKind::ToolStarted {
                name: "bash".into(),
                description: "git status".into(),
                tool_use_id: "tool-after-approval".into(),
            },
        })));
        assert_eq!(
            widget.agent_monitor_snapshot(0).rows[0].state.status,
            AgentRunStatus::Running,
            "a post-approval tool event resumes the run"
        );
        assert!(
            widget.agent_monitor_snapshot(0).rows[0]
                .attention_summary
                .is_none(),
            "a resumed run must not retain an old attention reason"
        );
    }

    #[test]
    fn live_output_survives_attention_and_resume_transitions() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal,
        };

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-attention-output".into(),
            agent_id: "reviewer@attention-output".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "finding before approval".into(),
            },
        })));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-attention-output".into(),
            agent_id: "reviewer@attention-output".into(),
            kind: AgentLiveEventKind::Signal(AgentLiveSignal::ApprovalRequired {
                request_id: "approval-output".into(),
                tool: "bash".into(),
                approval_kind: "explicit".into(),
                path: None,
                detail: Some("git status".into()),
                display_label: None,
            }),
        })));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-attention-output".into(),
            agent_id: "reviewer@attention-output".into(),
            kind: AgentLiveEventKind::ToolStarted {
                name: "bash".into(),
                description: "git status".into(),
                tool_use_id: "tool-after-output-approval".into(),
            },
        })));

        let output = widget
            .agent_run_cell("reviewer@attention-output")
            .and_then(|cell| cell.output_summary.as_deref())
            .unwrap_or_default();
        assert_eq!(output, "finding before approval");
        assert_eq!(
            widget
                .agent_monitor_snapshot(0)
                .rows
                .first()
                .map(|row| row.state.status),
            Some(AgentRunStatus::Running)
        );
    }

    #[test]
    fn waiting_for_model_is_activity_without_user_attention() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal,
        };

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-model".into(),
            agent_id: "reviewer@model".into(),
            kind: AgentLiveEventKind::Signal(AgentLiveSignal::WaitingForModel),
        })));

        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state.status, AgentRunStatus::Running);
        assert!(rows[0].attention_summary.is_none());
        assert!(matches!(
            widget
                .agent_run_cell("reviewer@model")
                .map(|cell| cell.status),
            Some(crate::tui::history_cell::task::TaskStatus::Running)
        ));
    }

    #[test]
    fn execution_waiting_is_recoverable_attention_not_termination() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal,
        };

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-waiting".into(),
            agent_id: "reviewer@waiting".into(),
            kind: AgentLiveEventKind::Signal(AgentLiveSignal::ExecutionWaiting {
                reason: "executor_offline".into(),
            }),
        })));

        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state.status, AgentRunStatus::Waiting);
        assert_eq!(
            rows[0].attention_summary.as_deref(),
            Some("Waiting · executor_offline")
        );
        assert!(!rows[0].state.status.is_terminal());
    }

    #[test]
    fn first_live_tool_event_binds_run_identity_without_run_started_signal() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-fanout-slot-1".into(),
            agent_id: "reviewer@slot-1".into(),
            kind: AgentLiveEventKind::ToolStarted {
                name: "read".into(),
                description: "inspect the scheduler".into(),
                tool_use_id: "tool-read-1".into(),
            },
        })));

        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.run_id.as_deref(), Some("run-fanout-slot-1"));
        assert_eq!(row.depth, 1);
        assert_eq!(row.activity.tool_calls, 1);
        assert!(row.control_target.is_none());
        assert!(row.transcript_target.is_none());
        assert!(row.available_actions.is_empty());
    }

    #[test]
    fn fanout_with_new_canonical_run_and_no_typed_receipt_is_uncertain() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent_fanout".into(),
            description: "start parallel review".into(),
            tool_use_id: "fanout-call-1".into(),
            parent_tool_use_id: None,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-fanout-slot-1".into(),
            agent_id: "reviewer@slot-1".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "reviewing".into(),
            },
        })));
        widget.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent_fanout".into(),
            description: "start parallel review".into(),
            status: "failed".into(),
            duration_ms: 3,
            output_summary: Some("control tool report failed".into()),
            output: Some("transport completed without a structured result".into()),
            tool_use_id: "fanout-call-1".into(),
            parent_tool_use_id: None,
        }));

        let persisted = widget
            .history()
            .last()
            .and_then(|cell| cell.to_persist())
            .expect("fanout cell is committed");
        assert!(matches!(
            persisted,
            TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Uncertain,
                ..
            }
        ));
        let rows = widget.agent_monitor_snapshot(0);
        assert!(rows.iter().any(|row| {
            row.run_id.as_deref() == Some("run-fanout-slot-1")
                && row.control_target.is_none()
                && row.transcript_target.is_none()
                && row.available_actions.is_empty()
        }));
    }

    #[test]
    fn fanout_receipt_after_server_projection_keeps_one_row_per_run() {
        use crate::tui::server_agent_observer::ServerAgentTruthState;
        use astra_thin_client::SessionRunLifecycleStatus;
        let mut widget = fresh();
        let runs = vec![
            server_run_node("run-one", SessionRunLifecycleStatus::Running, 2),
            server_run_node("run-two", SessionRunLifecycleStatus::Completed, 3),
        ];
        widget.reconcile_server_agent_projection(&server_agent_projection(
            ServerAgentTruthState::Confirmed,
            runs,
            false,
        ));
        let receipt = serde_json::json!({"group_id":"group", "target_count":2,
        "fanout":{"parent_run_id":"root-run"}, "transcript_location":"durable_server",
        "agents":[
            {"agent_id":"reviewer", "run_id":"run-one", "slot_index":0, "status":"launched"},
            {"agent_id":"reviewer", "run_id":"run-two", "slot_index":1, "status":"launched"}
        ]})
        .to_string();
        widget.on_agent_fanout_launch_receipt(&receipt);
        widget.on_agent_fanout_launch_receipt(&receipt);
        let rows = widget.agent_monitor_snapshot(5);
        assert_eq!(
            rows.len(),
            2,
            "late receipt must enrich existing runs, including reused agent profiles"
        );
        for (index, run_id) in ["run-one", "run-two"].iter().enumerate() {
            let row = rows
                .iter()
                .find(|row| row.run_id.as_deref() == Some(*run_id))
                .unwrap();
            assert_eq!(row.fanout.as_ref().unwrap().slot_index, index);
            assert_eq!(row.fanout.as_ref().unwrap().group_id, "group");
        }
        assert_eq!(
            widget.agent_run_cell("run-two").unwrap().status,
            TaskStatus::Completed
        );
    }

    #[test]
    fn fanout_launch_receipt_makes_each_child_transcript_addressable() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent_fanout".into(),
            description: "start parallel review".into(),
            tool_use_id: "fanout-call-addressable".into(),
            parent_tool_use_id: None,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent_fanout".into(),
            description: "start parallel review".into(),
            status: "completed".into(),
            duration_ms: 3,
            output_summary: None,
            output: Some(
                serde_json::json!({
                    "status": "started",
                    "group_id": "review-42",
                    "title": "multi-angle review",
                    "target_count": 2,
                    "transcript_location": "durable_server",
                    "fanout": {"parent_run_id": "root-run"},
                    "agents": [
                        {
                            "slot_index": 0,
                            "id": "correctness",
                            "requested_description": "Correctness boundary review",
                            "agent_id": "reviewer@one",
                            "run_id": "run-review-one",
                            "status": "launched",
                            "transcript_location": "durable_server"
                        },
                        {
                            "slot_index": 1,
                            "id": "performance",
                            "requested_description": "Performance boundary review",
                            "agent_id": "reviewer@two",
                            "run_id": "run-review-two",
                            "status": "launched",
                            "transcript_location": "durable_server"
                        }
                    ]
                })
                .to_string()
                    + "\nUse the agent monitor to inspect each child.",
            ),
            tool_use_id: "fanout-call-addressable".into(),
            parent_tool_use_id: None,
        }));

        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| {
            row.run_id
                .as_deref()
                .is_some_and(|run_id| matches!(run_id, "run-review-one" | "run-review-two"))
                && row.parent_run_id.as_deref() == Some("root-run")
                && row.fanout.as_ref().is_some_and(|fanout| {
                    fanout.group_id == "review-42" && fanout.target_count == 2
                })
                && row.transcript_target
                    == Some(crate::tui::agent_run_projection::AgentTranscriptTarget::DurableServer)
                && row.control_target.is_none()
                && row.available_actions.is_empty()
        }));
        assert_eq!(
            widget
                .agent_run_cell("reviewer@one")
                .map(|cell| cell.description.as_str()),
            Some("Correctness boundary review")
        );
    }

    #[test]
    fn canonical_fanout_slot_statuses_remain_visible_after_receipt_replay() {
        let cases = [
            ("planned", AgentRunStatus::Starting),
            ("spawn_accepted", AgentRunStatus::Starting),
            ("running", AgentRunStatus::Running),
            ("waiting_for_input", AgentRunStatus::Waiting),
            ("completed", AgentRunStatus::Completed),
            ("interrupted", AgentRunStatus::Interrupted),
            ("failed", AgentRunStatus::Failed),
            ("cancelled_by_user", AgentRunStatus::Cancelled),
            ("cancelled_by_runtime", AgentRunStatus::Cancelled),
            ("timed_out", AgentRunStatus::Failed),
            ("spawn_rejected", AgentRunStatus::Failed),
        ];

        for (wire_status, expected) in cases {
            assert_eq!(
                agent_run_state_from_fanout_receipt(wire_status),
                Some(expected),
                "canonical receipt status {wire_status} must project to a visible lifecycle"
            );
        }
        assert_eq!(agent_run_state_from_fanout_receipt("future_status"), None);
        for (wire_status, expected) in [
            ("launched", AgentRunStatus::Running),
            ("still_running", AgentRunStatus::Running),
            ("timeout", AgentRunStatus::Failed),
            ("waiting", AgentRunStatus::Waiting),
            ("cancelled", AgentRunStatus::Cancelled),
        ] {
            assert_eq!(
                agent_run_state_from_fanout_receipt(wire_status),
                Some(expected)
            );
        }
    }

    #[test]
    fn accepted_fanout_completion_clears_an_earlier_failure() {
        let receipt = |status: &str, reason: Option<&str>| {
            let mut agent = serde_json::json!({
                "slot_index": 0,
                "agent_id": "reviewer@failure-replay",
                "run_id": "run-failure-replay",
                "status": status,
            });
            if let Some(reason) = reason {
                agent["terminal_reason"] = serde_json::json!(reason);
            }
            serde_json::json!({
                "group_id": "failure-replay",
                "target_count": 1,
                "agents": [agent],
            })
            .to_string()
        };

        let mut widget = fresh();
        widget.on_agent_fanout_launch_receipt(&receipt("failed", Some("boom")));
        let failed = widget
            .agent_run_cell("reviewer@failure-replay")
            .expect("failed receipt creates a projection");
        assert_eq!(failed.status, TaskStatus::Failed);
        assert_eq!(failed.error.as_deref(), Some("boom"));

        widget.on_agent_fanout_launch_receipt(&receipt("completed", None));
        let completed = widget
            .agent_run_cell("reviewer@failure-replay")
            .expect("completed receipt keeps the projection");
        assert_eq!(completed.status, TaskStatus::Completed);
        assert_eq!(completed.error, None);
        assert_eq!(completed.output_summary, None);
        assert_eq!(
            widget
                .agent_runs
                .get("reviewer@failure-replay")
                .unwrap()
                .label_kind,
            AgentRunLabelKind::RoutingFallback
        );
        widget.agent_runs.ensure(
            "reviewer@failure-replay".into(),
            "Arithmetic checkpoint".into(),
            AgentRunLabelKind::TaskDescription,
            AgentRunState::observed(AgentRunStatus::Completed),
        );
        widget.on_agent_fanout_launch_receipt(&receipt("completed", None));
        assert_eq!(
            widget
                .agent_run_cell("reviewer@failure-replay")
                .unwrap()
                .description,
            "Arithmetic checkpoint"
        );
    }

    #[test]
    fn accepted_fanout_completion_clears_an_earlier_waiting_message() {
        let receipt = |status: &str, reason: Option<&str>| {
            let mut agent = serde_json::json!({
                "slot_index": 0,
                "agent_id": "reviewer@waiting-replay",
                "run_id": "run-waiting-replay",
                "status": status,
            });
            if let Some(reason) = reason {
                agent["terminal_reason"] = serde_json::json!(reason);
            }
            serde_json::json!({
                "group_id": "waiting-replay",
                "target_count": 1,
                "agents": [agent],
            })
            .to_string()
        };

        let mut widget = fresh();
        widget.on_agent_fanout_launch_receipt(&receipt("waiting_for_input", Some("approval")));
        let waiting = widget
            .agent_run_cell("reviewer@waiting-replay")
            .expect("waiting receipt creates a projection");
        assert_eq!(waiting.status, TaskStatus::Waiting);
        assert_eq!(
            widget
                .agent_monitor_snapshot(0)
                .rows
                .first()
                .and_then(|row| row.attention_summary.as_deref()),
            Some("Waiting for approval")
        );
        assert_eq!(waiting.output_summary, None);

        widget.on_agent_fanout_launch_receipt(&receipt("completed", None));
        let completed = widget
            .agent_run_cell("reviewer@waiting-replay")
            .expect("completed receipt keeps the projection");
        assert_eq!(completed.status, TaskStatus::Completed);
        assert_eq!(completed.output_summary, None);
        assert_eq!(completed.error, None);
    }

    #[test]
    fn canonical_fanout_receipt_replay_keeps_terminal_reason_and_lifecycle() {
        let cases = [
            ("spawn_accepted", AgentRunStatus::Starting, None),
            (
                "waiting_for_input",
                AgentRunStatus::Waiting,
                Some("approval"),
            ),
            (
                "cancelled_by_runtime",
                AgentRunStatus::Cancelled,
                Some("owner released"),
            ),
            (
                "timed_out",
                AgentRunStatus::Failed,
                Some("deadline exceeded"),
            ),
        ];
        let slots = cases
            .iter()
            .enumerate()
            .map(|(slot_index, (status, _, reason))| {
                let mut slot = serde_json::json!({
                    "slot_index": slot_index,
                    "id": format!("slot-{slot_index}"),
                    "agent_id": format!("reviewer@{slot_index}"),
                    "run_id": format!("run-{slot_index}"),
                    "status": status,
                });
                if let Some(reason) = reason {
                    if *status == "timed_out" {
                        slot["terminal_reason"] = serde_json::Value::Null;
                        slot["finish_reason"] = serde_json::json!("");
                        slot["result"] = serde_json::json!({
                            "status": status,
                            "finish_reason": reason
                        });
                    } else {
                        slot["terminal_reason"] = serde_json::json!(reason);
                    }
                }
                slot
            })
            .collect::<Vec<_>>();

        let mut widget = fresh();
        widget.on_agent_fanout_launch_receipt(
            &serde_json::json!({
                "status": "incomplete",
                "group_id": "canonical-statuses",
                "target_count": cases.len(),
                "fanout": {"parent_run_id": "run-root"},
                "agents": slots
            })
            .to_string(),
        );

        let rows = widget.agent_monitor_snapshot(10);
        assert_eq!(rows.len(), cases.len());
        for (slot_index, (_, expected, reason)) in cases.iter().enumerate() {
            let agent_id = format!("reviewer@{slot_index}");
            let row = rows
                .iter()
                .find(|row| row.agent_id == agent_id)
                .expect("receipt slot should remain visible");
            assert_eq!(row.state.status, *expected);
            if let Some(reason) = reason {
                let detail = widget
                    .agent_run_cell(&agent_id)
                    .expect("receipt slot has a detail cell");
                let rendered_reason = detail
                    .error
                    .as_deref()
                    .or(detail.output_summary.as_deref())
                    .or(row.attention_summary.as_deref())
                    .unwrap_or_default();
                assert!(rendered_reason.contains(reason), "{rendered_reason}");
            }
        }

        // A durable terminal projection must win over a delayed receipt from
        // an earlier lifecycle state. The stale receipt may still refresh
        // membership, but it must not rewrite the user's terminal reason or
        // make the run look actionable again.
        {
            let projection = widget
                .agent_runs
                .get_mut("reviewer@3")
                .expect("timeout slot exists");
            assert!(
                projection.set_state(AgentRunState::confirmed_server(AgentRunStatus::Completed,))
            );
            projection.detail.output_summary = Some("authoritative result".into());
            projection.detail.error = None;
        }
        widget.on_agent_fanout_launch_receipt(
            &serde_json::json!({
                "status": "incomplete",
                "group_id": "canonical-statuses",
                "target_count": cases.len(),
                "fanout": {"parent_run_id": "run-root"},
                "agents": [{
                    "slot_index": 3,
                    "id": "slot-3",
                    "agent_id": "reviewer@3",
                    "run_id": "run-3",
                    "status": "waiting_for_input",
                    "terminal_reason": "late approval request"
                }]
            })
            .to_string(),
        );
        let terminal = widget
            .agent_runs
            .get("reviewer@3")
            .expect("terminal projection remains present");
        assert_eq!(terminal.state.status, AgentRunStatus::Completed);
        assert_eq!(
            terminal.detail.output_summary.as_deref(),
            Some("authoritative result")
        );
        assert_eq!(terminal.detail.error, None);
        assert_eq!(terminal.attention_summary, None);
    }

    #[test]
    fn large_terminal_fanout_receipt_settles_every_child_before_turn_end() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent_fanout".into(),
            description: "review from three angles".into(),
            tool_use_id: "fanout-terminal-large".into(),
            parent_tool_use_id: None,
        }));
        let slots = (0..3)
            .map(|slot| {
                serde_json::json!({
                    "slot_index": slot,
                    "id": format!("review-{slot}"),
                    "requested_description": format!("Review boundary {slot}"),
                    "agent_id": format!("reviewer@{slot}"),
                    "run_id": format!("run-review-{slot}"),
                    "status": "completed",
                    "transcript_location": "durable_server"
                })
            })
            .collect::<Vec<_>>();
        let launched_agents = slots
            .iter()
            .cloned()
            .map(|mut slot| {
                slot["status"] = serde_json::json!("launched");
                slot
            })
            .collect::<Vec<_>>();
        widget.on_agent_fanout_launch_receipt(
            &serde_json::json!({
                "status": "started",
                "group_id": "review-large-terminal",
                "title": "three-angle review",
                "target_count": 3,
                "transcript_location": "durable_server",
                "fanout": {"parent_run_id": "root-run"},
                "agents": launched_agents
            })
            .to_string(),
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
        let results = slots
            .iter()
            .map(|slot| {
                serde_json::json!({
                    "slot_index": slot["slot_index"],
                    "id": slot["id"],
                    "agent_id": slot["agent_id"],
                    "run_id": slot["run_id"],
                    "result": {
                        "result_family": "child_result",
                        "status": "completed",
                        "result": "x".repeat(2_000)
                    }
                })
            })
            .collect::<Vec<_>>();
        let raw = serde_json::json!({
            "status": "completed",
            "group_id": "review-large-terminal",
            "title": "three-angle review",
            "target_count": 3,
            "transcript_location": "durable_server",
            "fanout": {"parent_run_id": "root-run"},
            "results": results,
            "work_unit_observation": {
                "id": "review-large-terminal",
                "kind": "agent_fanout",
                "status": "completed",
                "revision": 3,
                "mode": "transition",
                "wake_policy": "none"
            }
        })
        .to_string();
        assert!(
            raw.len() > 5_000,
            "regression requires the old truncation boundary"
        );
        let event_output =
            crate::cli::stream::stream_render::tool_output_event_text("agent_fanout", &raw);
        serde_json::from_str::<serde_json::Value>(&event_output)
            .expect("the CLI/UI boundary must preserve valid terminal JSON");

        widget.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent_fanout".into(),
            description: "review from three angles".into(),
            status: "completed".into(),
            duration_ms: 34_000,
            output_summary: None,
            output: Some(event_output),
            tool_use_id: "fanout-terminal-large".into(),
            parent_tool_use_id: None,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

        let rows = widget.agent_monitor_snapshot(3);
        assert_eq!(rows.len(), 3);
        assert!(
            rows.iter().all(|row| {
                row.state.status == AgentRunStatus::Completed
                    && row.state.confidence == AgentProjectionConfidence::Observed
                    && row.elapsed_ms > 0
            }),
            "terminal children must not degrade to new 0ms unconfirmed placeholders"
        );
    }

    #[test]
    fn compact_agent_strip_scopes_history_to_the_current_fanout_group() {
        use crate::tui::bottom_pane::in_flight_agents_view::AgentFanoutMembership;

        let mut registry = AgentRunRegistry::default();
        for (group, state) in [
            ("old", AgentRunStatus::Completed),
            ("current", AgentRunStatus::Running),
        ] {
            for slot in 0..3 {
                let id = format!("{group}-{slot}");
                registry.ensure(
                    id.clone(),
                    format!("{group} slot {slot}"),
                    AgentRunLabelKind::TaskDescription,
                    AgentRunState::observed(state),
                );
                registry.set_fanout_membership(
                    &id,
                    Some(AgentFanoutMembership {
                        group_id: group.into(),
                        group_title: group.into(),
                        target_count: 3,
                        slot_index: slot,
                        slot_label: format!("slot-{slot}"),
                    }),
                );
            }
        }

        assert_eq!(
            registry.status_strip_ids(),
            vec!["current-0", "current-1", "current-2"]
        );
        assert_eq!(registry.ids().len(), 6, "workbench retains session history");
    }

    #[test]
    fn recovered_fanout_registry_slots_restore_each_child_transcript_identity() {
        let mut widget = fresh();
        widget.on_agent_fanout_launch_receipt(
            &serde_json::json!({
                "status": "incomplete",
                "group_id": "review-recovered",
                "title": "recovered review",
                "target_count": 1,
                "transcript_location": "local_journal",
                "fanout": {"parent_run_id": "root-run"},
                "agents": [{
                    "slot_index": 0,
                    "id": "correctness",
                    "requested_description": "Review correctness",
                    "agent_id": "reviewer@one",
                    "run_id": "run-review-one",
                    "status": "running"
                }]
            })
            .to_string(),
        );

        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.agent_id, "reviewer@one");
        assert_eq!(row.run_id.as_deref(), Some("run-review-one"));
        assert_eq!(row.parent_run_id.as_deref(), Some("root-run"));
        assert_eq!(
            row.transcript_target,
            Some(crate::tui::agent_run_projection::AgentTranscriptTarget::LocalJournal)
        );
        assert!(row.fanout.as_ref().is_some_and(|fanout| {
            fanout.group_id == "review-recovered" && fanout.slot_label == "Review correctness"
        }));
    }

    #[test]
    fn aggregate_fanout_summary_does_not_create_child_rows() {
        let mut widget = fresh();
        widget.on_agent_fanout_launch_receipt(
            &serde_json::json!({
                "status": "started",
                "group_id": "summary-only",
                "target_count": 2,
                "fanout": {
                    "parent_run_id": "root-run",
                    "agent_count": 2,
                    "per_agent_projection": "agents_or_results"
                }
            })
            .to_string(),
        );

        assert!(widget.agent_monitor_snapshot(0).is_empty());
    }

    #[test]
    fn canonical_fanout_results_restore_each_child() {
        let mut widget = fresh();
        widget.on_agent_fanout_launch_receipt(
            &serde_json::json!({
                "status": "completed",
                "group_id": "review-results",
                "title": "result projection",
                "target_count": 2,
                "transcript_location": "durable_server",
                "fanout": {
                    "parent_run_id": "root-run",
                    "agent_count": 2,
                    "per_agent_projection": "agents_or_results"
                },
                "results": [
                    {
                        "slot_index": 0,
                        "id": "correctness",
                        "agent_id": "reviewer@one",
                        "run_id": "run-review-one",
                        "result": {"status": "completed"}
                    },
                    {
                        "slot_index": 1,
                        "id": "performance",
                        "agent_id": "reviewer@two",
                        "run_id": "run-review-two",
                        "result": {"status": "completed"}
                    }
                ]
            })
            .to_string(),
        );

        let rows = widget.agent_monitor_snapshot(2);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| {
            row.state.status == AgentRunStatus::Completed
                && row.transcript_target
                    == Some(crate::tui::agent_run_projection::AgentTranscriptTarget::DurableServer)
        }));
        let mut run_ids = rows
            .iter()
            .filter_map(|row| row.run_id.as_deref())
            .collect::<Vec<_>>();
        run_ids.sort_unstable();
        assert_eq!(run_ids, vec!["run-review-one", "run-review-two"]);
    }

    #[test]
    fn malformed_fanout_payload_becomes_an_actionable_rejection_without_raw_json() {
        let payload = astra_turn_core::orchestration::agent_result_wire::render_agent_tool_malformed_arguments_error("agent_fanout", None);

        let summary = fanout_start_summary(None, Some(&payload))
            .expect("typed fanout admission failure should have a user surface");
        assert!(summary.starts_with(
            "Fanout did not start · its arguments were invalid, so no agents were launched."
        ));
        assert!(summary.contains("one complete JSON argument object"));
    }

    #[test]
    fn typed_deadline_skip_has_a_user_facing_summary_without_raw_json() {
        let payload = r#"{"status":"rejected","error":"No child run was accepted within the remaining execution window.","reason_code":"insufficient_time_to_delegate","executed":false}"#;
        let summary = fanout_start_summary(None, Some(payload))
            .expect("typed deadline skip should have a user surface");
        assert!(summary.contains("Fanout request was rejected"));
        assert!(summary.contains("No child run was accepted"));
        assert!(!summary.contains("delegation_skipped"));
    }

    #[test]
    fn fanout_completion_authority_requires_a_typed_group_or_rejection() {
        assert!(!fanout_completion_is_authoritative(
            Some("transport completed without a structured result"),
            None,
        ));
        assert!(!fanout_completion_is_authoritative(
            None,
            Some(r#"{"status":"started"}"#),
        ));
        assert!(fanout_completion_is_authoritative(
            None,
            Some(r#"{"status":"started","group_id":"review-42"}"#),
        ));
        assert!(!fanout_completion_is_authoritative(
            None,
            Some(r#"{"status":"failed","error":"capacity unavailable"}"#),
        ));
        assert!(!fanout_completion_is_authoritative(
            None,
            Some(
                "{\"status\":\"failed\",\"error\":\"capacity unavailable\"}\nRetry after capacity returns."
            ),
        ));
        let rejection =
            astra_turn_core::orchestration::agent_result_wire::render_agent_tool_admission_error(
                "capacity unavailable",
            );
        assert!(fanout_completion_is_authoritative(None, Some(&rejection)));
        let unknown = r#"{"status":"unknown","executed":null,"group_id":"review-42","error":"acknowledgement lost"}"#;
        assert!(fanout_completion_is_authoritative(None, Some(unknown)));
    }

    #[test]
    fn typed_fanout_rejection_remains_failed_instead_of_becoming_uncertain() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent_fanout".into(),
            description: "start parallel review".into(),
            tool_use_id: "fanout-rejected".into(),
            parent_tool_use_id: None,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent_fanout".into(),
            description: "start parallel review".into(),
            status: "failed".into(),
            duration_ms: 3,
            output_summary: None,
            output: Some(
                astra_turn_core::orchestration::agent_result_wire::render_agent_tool_admission_error("No execution slots are available."),
            ),
            tool_use_id: "fanout-rejected".into(),
            parent_tool_use_id: None,
        }));

        let tool = widget
            .history
            .last()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<ToolCell>())
            .expect("fanout rejection remains visible in history");
        assert_eq!(
            tool.status,
            crate::tui::history_cell::tool::ToolStatus::Failed
        );
        assert_eq!(
            tool.output_summary.as_deref(),
            Some("Fanout request was rejected · No execution slots are available.")
        );
    }

    #[test]
    fn fanout_without_receipt_is_uncertain_until_the_registry_confirms_it() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent_fanout".into(),
            description: "start parallel review".into(),
            tool_use_id: "fanout-call-2".into(),
            parent_tool_use_id: None,
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent_fanout".into(),
            description: "start parallel review".into(),
            status: "failed".into(),
            duration_ms: 3,
            output_summary: None,
            output: None,
            tool_use_id: "fanout-call-2".into(),
            parent_tool_use_id: None,
        }));

        let persisted = widget
            .history()
            .last()
            .and_then(|cell| cell.to_persist())
            .expect("fanout cell is committed");
        assert!(matches!(
            persisted,
            TurnEvent::Tool {
                status: crate::tui::turn_event::ToolStatus::Uncertain,
                output_summary: Some(ref summary),
                ..
            } if summary.contains("checking the task registry")
        ));
    }

    #[test]
    fn concurrent_runs_of_one_profile_keep_independent_live_projections() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal, AgentLiveTermination,
        };

        let mut widget = fresh();
        for (run_id, parent_run_id) in [("run-one", "root-one"), ("run-two", "root-two")] {
            widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
                run_id: run_id.into(),
                // Server-side profiles are intentionally reusable. The run id,
                // not this label, separates their conversations.
                agent_id: "reviewer".into(),
                kind: AgentLiveEventKind::Signal(AgentLiveSignal::RunStarted {
                    parent_run_id: Some(parent_run_id.into()),
                    depth: 1,
                    spawn_tool_call_id: None,
                    transcript_location: astra_turn_types::AgentTranscriptLocation::DurableServer,
                }),
            })));
        }
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-one".into(),
            agent_id: "reviewer".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "first run finding".into(),
            },
        })));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-two".into(),
            agent_id: "reviewer".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "second run finding".into(),
            },
        })));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-one".into(),
            agent_id: "reviewer".into(),
            kind: AgentLiveEventKind::AgentTerminated {
                termination: AgentLiveTermination::Completed,
                duration_ms: 1,
                reason: None,
            },
        })));

        // Keep the just-completed first run alongside the still-live second
        // run. `0` intentionally means active/uncertain rows only.
        let rows = widget.agent_monitor_snapshot(1);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().any(|row| {
            row.run_id.as_deref() == Some("run-one")
                && row.state.status == AgentRunStatus::Completed
        }));
        assert!(rows.iter().any(|row| {
            row.run_id.as_deref() == Some("run-two") && row.state.status == AgentRunStatus::Running
        }));
        assert!(
            widget
                .agent_run_cell("reviewer")
                .unwrap()
                .output_summary
                .as_deref()
                .unwrap_or_default()
                .contains("first run finding")
        );
        let second = widget.agent_run_cell("run-two").unwrap();
        assert!(
            second
                .output_summary
                .as_deref()
                .unwrap_or_default()
                .contains("second run finding")
        );
        assert!(
            !second
                .output_summary
                .as_deref()
                .unwrap_or_default()
                .contains("first run finding")
        );
    }

    #[test]
    fn result_timeout_degrades_confidence_without_poisoning_agent_lifecycle() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@abc12345".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "working".into(),
            },
        })));
        w.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "reviewer",
            "completed",
            120_000,
            Some(
                &serde_json::json!({
                    "result_family": "child_result",
                    "status": "timeout",
                    "agent_id": "reviewer@abc12345",
                    "run_id": "test-run",
                    "waited_secs": 120
                })
                .to_string(),
            ),
            "result-reviewer",
            Some("reviewer@abc12345"),
        )));

        let state = w.agent_run_state("reviewer@abc12345").unwrap();
        assert_eq!(state.status, AgentRunStatus::Running);
        assert_eq!(state.confidence, AgentProjectionConfidence::Unconfirmed);
        let detail = w.task_cell_anywhere("reviewer@abc12345").unwrap();
        assert_eq!(
            detail.status,
            crate::tui::history_cell::task::TaskStatus::Unconfirmed
        );
        assert!(
            detail
                .output_summary
                .as_deref()
                .is_some_and(|output| output.contains("timed out"))
        );
    }

    #[test]
    fn interrupted_get_result_preserves_interrupted_lifecycle() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "reviewer",
            "completed",
            77,
            Some(&result_for_run(
                child_result_wire(
                    "reviewer@abc12345",
                    "interrupted",
                    None,
                    Some("budget_exhausted"),
                ),
                "test-run",
            )),
            "result-reviewer",
            Some("reviewer@abc12345"),
        )));

        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].agent_id, "reviewer@abc12345");
        assert_eq!(rows[0].state.status, AgentRunStatus::Interrupted);

        let detail = w.task_cell_anywhere("reviewer@abc12345").unwrap();
        assert!(matches!(
            detail.status,
            crate::tui::history_cell::task::TaskStatus::Interrupted
        ));
        assert_eq!(
            detail.error.as_deref(),
            Some("Needs continuation: The run reached its execution budget.")
        );
    }

    #[test]
    fn interrupted_get_result_preserves_partial_result_text() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "reviewer",
            "completed",
            77,
            Some(&result_for_run(
                child_result_wire(
                    "reviewer@abc12345",
                    "interrupted",
                    Some("partial draft"),
                    Some("budget_exhausted"),
                ),
                "test-run",
            )),
            "result-reviewer",
            Some("reviewer@abc12345"),
        )));

        let detail = w.task_cell_anywhere("reviewer@abc12345").unwrap();
        assert!(matches!(
            detail.status,
            crate::tui::history_cell::task::TaskStatus::Interrupted
        ));
        assert_eq!(detail.output_summary.as_deref(), Some("partial draft"));
        assert_eq!(
            detail.error.as_deref(),
            Some("Needs continuation: The run reached its execution budget.")
        );
    }

    #[test]
    fn agent_live_events_append_output_and_child_tools() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@abc12345".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "hello ".into(),
            },
        })));
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@abc12345".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "world".into(),
            },
        })));
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@abc12345".into(),
            kind: AgentLiveEventKind::ToolStarted {
                name: "bash".into(),
                description: "Run checks".into(),
                tool_use_id: "child-tool".into(),
            },
        })));
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@abc12345".into(),
            kind: AgentLiveEventKind::ToolCompleted {
                name: "bash".into(),
                description: "Run checks".into(),
                status: "completed".into(),
                duration_ms: 42,
                output_summary: Some("ok".into()),
                output: None,
                tool_use_id: "child-tool".into(),
            },
        })));

        let detail = w.task_cell_anywhere("reviewer@abc12345").unwrap();
        assert_eq!(detail.output_summary.as_deref(), Some("hello world\nok\n"));
        assert_eq!(detail.children.len(), 1);
        assert!(matches!(
            detail.children[0].status,
            crate::tui::history_cell::task::ChildStatus::Success
        ));
    }

    #[test]
    fn failed_spawn_without_agent_id_stays_in_control_tool_history_only() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "broken-reviewer",
            "spawn-broken",
            None,
        )));
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "broken-reviewer".into(),
            tool_use_id: "spawn-broken".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(agent_control_completed(
            "spawn",
            "broken-reviewer",
            "rejected",
            0,
            Some(r#"{"status":"failed","error_kind":"delegation_model_scope_unresolved","retryable":false,"advisory":{"executed":false},"error":"model scope is ambiguous"}"#),
            "spawn-broken",
            None,
        )));
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            run_id: None,
            name: "agent".into(),
            description: "broken-reviewer".into(),
            status: "rejected".into(),
            duration_ms: 0,
            output_summary: None,
            output: Some(r#"{"status":"failed","error_kind":"delegation_model_scope_unresolved","retryable":false,"advisory":{"executed":false},"error":"model scope is ambiguous"}"#.into()),
            tool_use_id: "spawn-broken".into(),
            parent_tool_use_id: None,
        }));

        let rows = w.agent_monitor_snapshot(5);
        assert!(
            rows.is_empty(),
            "a failed control call with no Agent identity must not synthesize an Agent run"
        );
        let control = w
            .task_cell_anywhere("spawn-broken")
            .expect("the failed control call remains visible in transcript history");
        assert_eq!(
            control.status,
            crate::tui::history_cell::task::TaskStatus::Failed
        );
    }

    #[test]
    fn generic_tool_description_never_drives_agent_identity_or_lifecycle() {
        let mut generic_only = fresh();
        generic_only.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "Spawn agent: looks-like-a-protocol".into(),
            tool_use_id: "generic-only".into(),
            parent_tool_use_id: None,
        }));
        assert!(generic_only.agent_run_ids().is_empty());

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            tool_use_id: "spawn-tu-1".into(),
            agent_id: Some("reviewer-A@abc12345".into()),
            fanout_slot: None,
            fanout_title: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "Spawn agent: reviewer-A (code-review)".into(),
            tool_use_id: "spawn-tu-1".into(),
            parent_tool_use_id: None,
        }));

        let rows = w.agent_monitor_snapshot(5);
        let ids: Vec<&str> = rows.iter().map(|r| r.agent_id.as_str()).collect();
        assert_eq!(ids.len(), 1, "spawn lifecycle must produce one logical row");
        assert!(
            ids.contains(&"reviewer-A@abc12345"),
            "only the structured agent_id may surface as the row id; got {ids:?}"
        );
        assert!(
            !ids.iter().any(|id| id.starts_with("pending:")),
            "no row should fall back to the provisional `pending:<tool_use_id>` key \
             once the structured event has provided a real agent_id; got {ids:?}"
        );
    }

    #[test]
    fn agent_live_child_events_stay_out_of_parent_task_cell() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "Spawn agent: reviewer-A (code-review)".into(),
            tool_use_id: "spawn-tu-1".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            tool_use_id: "spawn-tu-1".into(),
            agent_id: Some("reviewer-A@abc12345".into()),
            fanout_slot: None,
            fanout_title: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer-A@abc12345".into(),
            kind: AgentLiveEventKind::ToolStarted {
                name: "bash".into(),
                description: "cargo test".into(),
                tool_use_id: "child-tu-1".into(),
            },
        })));
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer-A@abc12345".into(),
            kind: AgentLiveEventKind::ToolCompleted {
                name: "bash".into(),
                description: "cargo test".into(),
                status: "completed".into(),
                duration_ms: 25,
                output_summary: None,
                output: None,
                tool_use_id: "child-tu-1".into(),
            },
        })));

        let parent_task = w.live_task_cell("spawn-tu-1").expect("live parent task");
        assert_eq!(
            parent_task.children.len(),
            0,
            "the parent transcript stays a compact delegation row"
        );
        let child_detail = w
            .agent_run_cell("reviewer-A@abc12345")
            .expect("child transcript projection");
        assert_eq!(
            child_detail.children.len(),
            1,
            "the child transcript keeps its tool detail"
        );
        assert!(matches!(
            child_detail.children[0].status,
            crate::tui::history_cell::task::ChildStatus::Success
        ));
    }

    #[test]
    fn agent_completion_merges_provisional_row_into_existing_live_row() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "agent".into(),
            description: "Spawn agent: reviewer-A (code-review)".into(),
            tool_use_id: "spawn-tu-1".into(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer-A@abc12345".into(),
            kind: AgentLiveEventKind::ToolStarted {
                name: "bash".into(),
                description: "cargo test".into(),
                tool_use_id: "child-tu-1".into(),
            },
        })));
        w.handle_event(AppEvent::wire(WireEvent::AgentControlCompleted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            status: "completed".into(),
            duration_ms: 30,
            output: Some(
                r#"{"status":"completed","agent_id":"reviewer-A@abc12345","result":"done"}"#.into(),
            ),
            tool_use_id: "spawn-tu-1".into(),
            agent_id: Some("reviewer-A@abc12345".into()),
        }));

        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].agent_id, "reviewer-A@abc12345");
        let detail = w
            .task_cell_anywhere("reviewer-A@abc12345")
            .expect("merged live row");
        assert_eq!(
            detail.children.len(),
            1,
            "existing live child state must survive rename"
        );
        assert!(
            !detail.tool_use_id.starts_with("pending:"),
            "the merged row must keep the canonical id"
        );
        assert_eq!(
            w.live_task_cell("spawn-tu-1")
                .expect("parent control row")
                .children
                .len(),
            0,
            "renaming a child projection must not mirror its tools into the parent"
        );
    }

    #[test]
    fn live_spawn_identity_merges_provisional_control_before_child_output() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal,
        };

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "Mock child review",
            "call-spawn-child",
            None,
        )));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-child".into(),
            agent_id: "agent-child".into(),
            kind: AgentLiveEventKind::Signal(AgentLiveSignal::RunStarted {
                parent_run_id: Some("run-root".into()),
                depth: 1,
                spawn_tool_call_id: Some("call-spawn-child".into()),
                transcript_location: astra_turn_types::AgentTranscriptLocation::LocalJournal,
            }),
        })));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-child".into(),
            agent_id: "agent-child".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "child evidence".into(),
            },
        })));

        let rows = widget.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].agent_id, "agent-child");
        assert_eq!(rows[0].name, "Mock child review");
        let (events, dropped) = widget.agent_live_transcript_replay("agent-child", "run-child");
        assert_eq!(dropped, 0);
        assert!(events.iter().any(|event| matches!(
            &event.kind,
            AgentLiveEventKind::OutputDelta { text, .. } if text == "child evidence"
        )));
    }

    #[test]
    fn live_spawn_identity_before_control_start_binds_late_control_to_canonical_row() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal,
        };

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-child".into(),
            agent_id: "agent-child".into(),
            kind: AgentLiveEventKind::Signal(AgentLiveSignal::RunStarted {
                parent_run_id: Some("run-root".into()),
                depth: 1,
                spawn_tool_call_id: Some("call-spawn-child".into()),
                transcript_location: astra_turn_types::AgentTranscriptLocation::LocalJournal,
            }),
        })));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-child".into(),
            agent_id: "agent-child".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "early child evidence".into(),
            },
        })));
        assert_eq!(widget.agent_monitor_snapshot(5)[0].name, "agent-child");
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![server_run_node(
                "run-child",
                astra_thin_client::SessionRunLifecycleStatus::Completed,
                4,
            )],
            false,
        ));
        assert_eq!(widget.agent_monitor_snapshot(5)[0].name, "Durable reviewer");
        widget.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "Mock child review",
            "call-spawn-child",
            None,
        )));

        let rows = widget.agent_monitor_snapshot(5);
        assert_eq!(
            rows.len(),
            1,
            "late control start must not add a pending row"
        );
        assert_eq!(rows[0].agent_id, "agent-child");
        assert_eq!(rows[0].name, "Mock child review");
        assert_eq!(rows[0].run_id.as_deref(), Some("run-child"));
        assert_eq!(
            rows[0].state,
            AgentRunState::confirmed_server(AgentRunStatus::Completed)
        );
        assert_eq!(
            widget.agent_runs.key_for_tool_use("call-spawn-child"),
            Some("agent-child")
        );
        let (events, dropped) = widget.agent_live_transcript_replay("agent-child", "run-child");
        assert_eq!(dropped, 0);
        assert!(events.iter().any(|event| matches!(
            &event.kind,
            AgentLiveEventKind::OutputDelta { text, .. } if text == "early child evidence"
        )));
    }

    #[test]
    fn first_tool_use_binding_wins_until_explicit_rename() {
        let mut registry = AgentRunRegistry::default();
        registry.ensure_for_tool_use(
            "pending:spawn-tu-1".into(),
            "reviewer-A".into(),
            AgentRunLabelKind::TaskDescription,
            AgentRunState::observed(AgentRunStatus::Starting),
            "spawn-tu-1",
            AgentControlAction::Spawn,
        );
        registry.ensure_for_tool_use(
            "late-other-key".into(),
            "reviewer-B".into(),
            AgentRunLabelKind::TaskDescription,
            AgentRunState::observed(AgentRunStatus::Starting),
            "spawn-tu-1",
            AgentControlAction::Spawn,
        );

        assert_eq!(
            registry.key_for_tool_use("spawn-tu-1"),
            Some("pending:spawn-tu-1"),
            "late duplicate binds must not clobber the first tool_use -> row mapping"
        );

        registry.rename("pending:spawn-tu-1", "reviewer-A@abc12345".into());
        assert_eq!(
            registry.key_for_tool_use("spawn-tu-1"),
            Some("reviewer-A@abc12345"),
            "explicit rename is the only path that should re-point the mapping"
        );
    }

    #[test]
    fn ctrlc_renders_cancelling_state_before_agent_terminated_arrives() {
        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "reviewer-A".into(),
            tool_use_id: "spawn-tu-1".into(),
            agent_id: Some("reviewer-A@abc12345".into()),
            fanout_slot: None,
            fanout_title: None,
        }));

        w.mark_agents_cancelling(&["spawn-tu-1".to_string()]);

        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state.status, AgentRunStatus::Cancelling);
        assert!(
            w.task_cell_anywhere("reviewer-A@abc12345")
                .and_then(|tc| tc.output_summary.as_deref())
                .is_some_and(|output| output.contains("Cancelling…")),
            "detail output should show an immediate cancelling marker"
        );
        w.agent_runs
            .get_mut("reviewer-A@abc12345")
            .expect("logical row")
            .detail
            .output_summary = Some("x".repeat(100_000));
        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(
            rows[0].state.status,
            AgentRunStatus::Cancelling,
            "cancelling status must be structural, not parsed from truncated output text"
        );
    }

    #[test]
    fn agent_control_started_projects_fanout_membership_to_drilldown_rows_after_rename() {
        use astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity;

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "auth reviewer".into(),
            tool_use_id: "spawn-tu-fanout".into(),
            agent_id: None,
            fanout_slot: Some(AgentFanoutSlotIdentity::new("review-1", 3, 0, None).unwrap()),
            fanout_title: Some("review fanout".into()),
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentControlCompleted {
            action: "spawn".into(),
            label: "auth reviewer".into(),
            status: "completed".into(),
            duration_ms: 25,
            output: Some(r#"{"status":"completed","agent_id":"auth@abc12345"}"#.into()),
            tool_use_id: "spawn-tu-fanout".into(),
            agent_id: Some("auth@abc12345".into()),
        }));

        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].agent_id, "auth@abc12345");
        let fanout = rows[0].fanout.as_ref().expect("fanout membership");
        assert_eq!(fanout.group_id, "review-1");
        assert_eq!(fanout.group_title, "review fanout");
        assert_eq!(fanout.target_count, 3);
        assert_eq!(fanout.slot_index, 0);
        assert_eq!(fanout.slot_label, "auth reviewer");
    }

    #[test]
    fn fanout_membership_survives_merge_into_live_agent_row() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};
        use astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity;

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "storage reviewer".into(),
            tool_use_id: "spawn-tu-fanout".into(),
            agent_id: None,
            fanout_slot: Some(
                AgentFanoutSlotIdentity::new("review-1", 3, 1, Some("storage".into())).unwrap(),
            ),
            fanout_title: Some("review fanout".into()),
        }));
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "storage@abc12345".into(),
            kind: AgentLiveEventKind::ToolStarted {
                name: "bash".into(),
                description: "cargo test".into(),
                tool_use_id: "child-tu-1".into(),
            },
        })));
        w.handle_event(AppEvent::wire(WireEvent::AgentControlCompleted {
            action: "spawn".into(),
            label: "storage reviewer".into(),
            status: "completed".into(),
            duration_ms: 25,
            output: Some(r#"{"status":"completed","agent_id":"storage@abc12345"}"#.into()),
            tool_use_id: "spawn-tu-fanout".into(),
            agent_id: Some("storage@abc12345".into()),
        }));

        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].agent_id, "storage@abc12345");
        let fanout = rows[0].fanout.as_ref().expect("fanout membership");
        assert_eq!(fanout.group_id, "review-1");
        assert_eq!(fanout.group_title, "review fanout");
        assert_eq!(fanout.slot_index, 1);
        let detail = w
            .task_cell_anywhere("storage@abc12345")
            .expect("merged live row");
        assert_eq!(detail.children.len(), 1);
    }

    /// REGRESSION (reviewer L2-5): a sub-agent that crashes / times
    /// out / is cancelled MUST flip its multi_agent strip row out of
    /// the `live` state. Pre-fix the live bridge had no terminal
    /// event variant, so the row stayed visually `live` forever.
    #[test]
    fn agent_terminated_failed_flips_row_to_failed() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveTermination,
        };

        let mut w = fresh();
        // Establish a live row first.
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@def01234".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "starting".into(),
            },
        })));
        let row = w
            .agent_run_cell("reviewer@def01234")
            .expect("live event must establish row");
        assert!(matches!(
            row.status,
            crate::tui::history_cell::task::TaskStatus::Running
        ));

        // Sub-agent crashes.
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@def01234".into(),
            kind: AgentLiveEventKind::AgentTerminated {
                termination: AgentLiveTermination::Failed,
                duration_ms: 500,
                reason: Some("subprocess panicked".into()),
            },
        })));

        let row = w
            .agent_run_cell("reviewer@def01234")
            .expect("row must persist after termination");
        assert!(
            matches!(
                row.status,
                crate::tui::history_cell::task::TaskStatus::Failed
            ),
            "Failed termination must flip status to Failed; got {:?}",
            row.status
        );
        assert_eq!(
            row.error.as_deref(),
            Some("subprocess panicked"),
            "reason must be preserved as error so the user can see what crashed"
        );

        let rows = w.agent_monitor_snapshot(5);
        let target = rows
            .iter()
            .find(|r| r.agent_id == "reviewer@def01234")
            .unwrap();
        assert_eq!(
            target.state.status,
            AgentRunStatus::Failed,
            "drilldown row must report failed status"
        );
    }

    #[test]
    fn agent_terminated_interrupted_preserves_resumable_status() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveTermination,
        };

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@paused".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "partial findings".into(),
            },
        })));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@paused".into(),
            kind: AgentLiveEventKind::AgentTerminated {
                termination: AgentLiveTermination::Interrupted,
                duration_ms: 500,
                reason: Some("paused".into()),
            },
        })));

        let row = widget
            .agent_run_cell("reviewer@paused")
            .expect("interrupted row remains inspectable");
        assert_eq!(
            row.status,
            crate::tui::history_cell::task::TaskStatus::Interrupted
        );
        assert_eq!(
            widget.agent_monitor_snapshot(5)[0].state.status,
            AgentRunStatus::Interrupted
        );
    }

    #[test]
    fn durable_server_interrupted_status_stays_interrupted_in_agent_monitor() {
        assert_eq!(
            server_agent_run_status(astra_thin_client::SessionRunLifecycleStatus::Interrupted),
            AgentRunStatus::Interrupted
        );
    }

    /// Cancelled sub-agents also flip out of the live state and keep a
    /// distinct row status even though TaskCell itself has no Cancelled
    /// variant.
    #[test]
    fn agent_terminated_cancelled_flips_row_terminal() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveTermination,
        };

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@cancel01".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "running".into(),
            },
        })));
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@cancel01".into(),
            kind: AgentLiveEventKind::AgentTerminated {
                termination: AgentLiveTermination::Cancelled,
                duration_ms: 200,
                reason: Some("user cancellation".into()),
            },
        })));

        let row = w.agent_run_cell("reviewer@cancel01").unwrap();
        assert_eq!(
            row.status,
            crate::tui::history_cell::task::TaskStatus::Cancelled,
            "list and detail must agree that user cancellation is not failure"
        );
        assert_eq!(
            row.output_summary.as_deref(),
            Some("running\nuser cancellation")
        );
        assert_eq!(row.error, None);
        let rows = w.agent_monitor_snapshot(5);
        assert_eq!(rows[0].state.status, AgentRunStatus::Cancelled);
    }

    /// Completed termination is the happy path: just confirm the
    /// row is no longer Running and that the `reason` populates the
    /// summary cleanly.
    #[test]
    fn agent_terminated_completed_marks_row_done() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveTermination,
        };

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@done7777".into(),
            kind: AgentLiveEventKind::AgentTerminated {
                termination: AgentLiveTermination::Completed,
                duration_ms: 1_000,
                reason: Some("normal".into()),
            },
        })));

        let row = w.agent_run_cell("reviewer@done7777").unwrap();
        assert!(matches!(
            row.status,
            crate::tui::history_cell::task::TaskStatus::Completed
        ));
    }

    #[test]
    fn terminal_reason_does_not_replace_live_output() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveTermination,
        };

        for (index, termination) in [
            AgentLiveTermination::Completed,
            AgentLiveTermination::Delegated,
            AgentLiveTermination::Failed,
            AgentLiveTermination::Interrupted,
            AgentLiveTermination::Cancelled,
        ]
        .into_iter()
        .enumerate()
        {
            let agent_id = format!("reviewer@terminal-{index}");
            let mut widget = fresh();
            widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
                run_id: format!("run-terminal-{index}"),
                agent_id: agent_id.clone(),
                kind: AgentLiveEventKind::OutputDelta {
                    model_item_id: Some("test-model-item".into()),
                    text: "live finding".into(),
                },
            })));
            widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
                run_id: format!("run-terminal-{index}"),
                agent_id: agent_id.clone(),
                kind: AgentLiveEventKind::AgentTerminated {
                    termination,
                    duration_ms: 1,
                    reason: Some("terminal reason".into()),
                },
            })));

            let detail = widget
                .agent_run_cell(&agent_id)
                .expect("terminal projection remains inspectable");
            let expected_output = match termination {
                AgentLiveTermination::Failed | AgentLiveTermination::Interrupted => "live finding",
                AgentLiveTermination::Completed
                | AgentLiveTermination::Delegated
                | AgentLiveTermination::Cancelled => "live finding\nterminal reason",
            };
            assert_eq!(
                detail.output_summary.as_deref(),
                Some(expected_output),
                "{termination:?} must retain live output"
            );
            let expected_error = match termination {
                AgentLiveTermination::Failed | AgentLiveTermination::Interrupted => {
                    Some("terminal reason")
                }
                AgentLiveTermination::Completed
                | AgentLiveTermination::Delegated
                | AgentLiveTermination::Cancelled => None,
            };
            assert_eq!(detail.error.as_deref(), expected_error, "{termination:?}");
            if matches!(
                termination,
                AgentLiveTermination::Completed | AgentLiveTermination::Delegated
            ) {
                assert_eq!(detail.status, TaskStatus::Completed);
            }
        }
    }

    #[test]
    fn fanout_cancelled_reason_preserves_live_output() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let receipt = |status: &str, reason: Option<&str>| {
            let mut agent = serde_json::json!({
                "slot_index": 0,
                "agent_id": "reviewer@cancelled-receipt",
                "run_id": "run-cancelled-receipt",
                "status": status,
            });
            if let Some(reason) = reason {
                agent["terminal_reason"] = serde_json::json!(reason);
            }
            serde_json::json!({
                "group_id": "cancelled-receipt",
                "target_count": 1,
                "agents": [agent],
            })
            .to_string()
        };

        let mut widget = fresh();
        widget.on_agent_fanout_launch_receipt(&receipt("running", None));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-cancelled-receipt".into(),
            agent_id: "reviewer@cancelled-receipt".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "live finding".into(),
            },
        })));
        widget.on_agent_fanout_launch_receipt(&receipt("cancelled_by_user", Some("user stopped")));

        let detail = widget
            .agent_run_cell("reviewer@cancelled-receipt")
            .expect("cancelled fanout projection remains inspectable");
        assert_eq!(detail.status, TaskStatus::Cancelled);
        assert_eq!(
            detail.output_summary.as_deref(),
            Some("live finding\nuser stopped")
        );
    }

    #[test]
    fn late_live_delta_after_termination_does_not_reopen_agent_row() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveTermination,
        };

        let mut w = fresh();
        w.handle_event(AppEvent::wire(WireEvent::AgentLiveBatch(vec![
            AgentLiveEvent {
                run_id: "test-run".into(),
                agent_id: "reviewer@done7777".into(),
                kind: AgentLiveEventKind::AgentTerminated {
                    termination: AgentLiveTermination::Completed,
                    duration_ms: 1_000,
                    reason: Some("normal".into()),
                },
            },
            AgentLiveEvent {
                run_id: "test-run".into(),
                agent_id: "reviewer@done7777".into(),
                kind: AgentLiveEventKind::OutputDelta {
                    model_item_id: Some("test-model-item".into()),
                    text: "late token".into(),
                },
            },
        ])));

        let row = w.agent_run_cell("reviewer@done7777").unwrap();
        assert!(matches!(
            row.status,
            crate::tui::history_cell::task::TaskStatus::Completed
        ));
        assert_eq!(row.output_summary.as_deref(), Some("normal"));
    }

    #[test]
    fn server_lane_truth_updates_even_without_agent_rows() {
        use crate::tui::server_agent_observer::{ServerAgentProjection, ServerAgentTruthState};

        let mut widget = fresh();
        let loading = ServerAgentProjection {
            sequence: 0,
            truth_state: ServerAgentTruthState::Loading,
            snapshot: None,
            snapshot_started_at: None,
        };
        assert!(widget.reconcile_server_agent_projection(&loading));
        let snapshot = widget.agent_monitor_snapshot(5);
        assert!(snapshot.is_empty());
        assert_eq!(snapshot.server_truth_state, ServerAgentTruthState::Loading);
        assert!(snapshot.should_open());
        assert!(!widget.reconcile_server_agent_projection(&loading));

        let unavailable = ServerAgentProjection {
            sequence: 1,
            truth_state: ServerAgentTruthState::Unavailable,
            snapshot: None,
            snapshot_started_at: None,
        };
        assert!(widget.reconcile_server_agent_projection(&unavailable));
        assert_eq!(
            widget.agent_monitor_snapshot(5).server_truth_state,
            ServerAgentTruthState::Unavailable
        );
    }

    #[test]
    fn server_only_snapshot_projects_child_run_with_durable_controls() {
        use astra_thin_client::{
            SessionRunAction, SessionRunLifecycleStatus, SessionRunTreeSnapshot,
        };

        let mut widget = fresh();
        let mut root = server_run_node("root-run", SessionRunLifecycleStatus::Running, 1);
        root.parent_run_id = None;
        root.depth = 0;
        root.agent_id = None;
        root.agent_name = None;
        let mut child = server_run_node("child-run", SessionRunLifecycleStatus::Paused, 4);
        child.waiting_for = Some("user_resume".into());
        child.available_actions = vec![SessionRunAction::Resume, SessionRunAction::Cancel];
        let projection = crate::tui::server_agent_observer::ServerAgentProjection {
            sequence: 1,
            truth_state: crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            snapshot_started_at: Some(std::time::Instant::now()),
            snapshot: Some(SessionRunTreeSnapshot {
                schema_version: astra_thin_client::SESSION_RUN_TREE_SCHEMA_VERSION,
                session_id: "session-1".into(),
                snapshot_revision: "revision-paused".into(),
                observed_at: "2026-07-11T00:00:02Z".into(),
                node_limit: 200,
                truncated: false,
                run_execution_active: Some(true),
                runs: vec![child, root],
            }),
        };

        assert!(widget.reconcile_server_agent_projection(&projection));
        let rows = widget.agent_monitor_snapshot(5);
        assert_eq!(
            rows.len(),
            1,
            "root conversation run is not a sub-agent row"
        );
        assert_eq!(rows[0].agent_id, "child-run");
        assert_eq!(rows[0].name, "Durable reviewer");
        assert_eq!(rows[0].state.status, AgentRunStatus::Paused);
        assert_eq!(rows[0].state.source, AgentProjectionSource::DurableServer);
        assert_eq!(
            rows[0].control_target,
            Some(
                crate::tui::agent_run_projection::AgentControlTarget::DurableRun {
                    run_id: "child-run".into(),
                }
            )
        );
        assert_eq!(
            rows[0].available_actions,
            vec![SessionRunAction::Resume, SessionRunAction::Cancel]
        );
        assert_eq!(
            rows[0].runtime.runtime_profile.as_deref(),
            Some("agent_binding_registry")
        );
        assert_eq!(rows[0].runtime.model_name.as_deref(), Some("gpt-5"));
        assert_eq!(
            rows[0].runtime.agent_binding_id.as_deref(),
            Some("reviewer-v2")
        );
        assert!(rows[0].runtime.permission.is_none());
        assert_eq!(widget.agent_runs.ids(), vec!["child-run"]);
        assert_eq!(widget.agent_runs.status_strip_ids(), vec!["child-run"]);
        let workbench = widget.agent_workbench_snapshot();
        assert_eq!(workbench.rows.len(), 2);
        let root = &workbench.rows[0];
        assert_eq!(root.kind, AgentRunKind::ConversationRoot);
        assert_eq!(root.name, "Main conversation");
        assert_eq!(root.run_id.as_deref(), Some("root-run"));
        assert_eq!(root.depth, 0);
        assert_eq!(
            root.control_target,
            Some(
                crate::tui::agent_run_projection::AgentControlTarget::DurableRun {
                    run_id: "root-run".into(),
                }
            )
        );
        assert_eq!(
            root.transcript_target,
            Some(crate::tui::agent_run_projection::AgentTranscriptTarget::DurableServer)
        );
        assert_eq!(workbench.rows[1].agent_id, "child-run");
    }

    #[test]
    fn ordinary_roots_require_exact_lineage_and_never_become_child_agents() {
        use astra_thin_client::SessionRunLifecycleStatus;

        let mut widget = fresh();
        let mut nodes = Vec::new();
        for run_id in [
            "root-a",
            "root-b",
            "wrong-root",
            "wrong-depth",
            "has-parent",
        ] {
            let mut node = server_run_node(run_id, SessionRunLifecycleStatus::Running, 1);
            node.agent_id = None;
            node.agent_name = None;
            node.parent_run_id = None;
            node.root_run_id = Some(run_id.into());
            node.depth = 0;
            match run_id {
                "wrong-root" => node.root_run_id = Some("other-root".into()),
                "wrong-depth" => node.depth = 1,
                "has-parent" => node.parent_run_id = Some("parent".into()),
                _ => {}
            }
            nodes.push(node);
        }
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            nodes,
            false,
        ));
        let workbench = widget.agent_workbench_snapshot();
        assert_eq!(
            workbench
                .rows
                .iter()
                .map(|row| row.run_id.as_deref())
                .collect::<Vec<_>>(),
            vec![Some("root-a"), Some("root-b")]
        );
        assert!(workbench.should_open());
        assert!(widget.agent_monitor_snapshot(5).is_empty());
        assert!(widget.agent_runs.ids().is_empty());
        assert!(widget.agent_runs.status_strip_ids().is_empty());
    }

    #[test]
    fn durable_server_poll_reconciles_with_live_row_by_run_id() {
        use astra_thin_client::SessionRunLifecycleStatus;
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        let local = local_agent_info(
            "local-reviewer",
            AgentStatus::Running {
                activity: "reviewing".into(),
            },
        );
        let canonical_run_id = local.run_id.clone();
        widget.reconcile_local_agent_snapshot(&local_agent_snapshot(vec![local]), &[]);

        let server = server_run_node(&canonical_run_id, SessionRunLifecycleStatus::Running, 3);
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![server],
            false,
        ));

        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(
            rows.len(),
            1,
            "one execution must produce one navigator row"
        );
        assert_eq!(rows[0].agent_id, "local-reviewer");
        assert_eq!(rows[0].run_id.as_deref(), Some(canonical_run_id.as_str()));
        assert_eq!(rows[0].state.source, AgentProjectionSource::DurableServer);
        assert_eq!(
            rows[0].state.confidence,
            AgentProjectionConfidence::Confirmed
        );
    }

    #[test]
    fn spawn_receipt_merges_a_prior_server_snapshot_and_keeps_terminal_truth() {
        use astra_thin_client::SessionRunLifecycleStatus;
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        for terminal_before_receipt in [false, true] {
            let mut widget = fresh();
            widget.handle_event(AppEvent::wire(agent_control_started(
                "spawn",
                "Review",
                "spawn-call",
                None,
            )));
            let mut child = server_run_node("child-run", SessionRunLifecycleStatus::Running, 1);
            child.agent_id = Some("child-agent".into());
            let mut sibling = server_run_node("sibling-run", SessionRunLifecycleStatus::Running, 1);
            sibling.agent_id = Some("sibling-agent".into());
            widget.reconcile_server_agent_projection(&server_agent_projection(
                crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
                vec![child.clone(), sibling.clone()],
                false,
            ));
            widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
                run_id: "child-run".into(),
                agent_id: "child-agent".into(),
                kind: AgentLiveEventKind::OutputDelta {
                    model_item_id: Some("answer".into()),
                    text: "child evidence".into(),
                },
            })));
            child.status = SessionRunLifecycleStatus::Completed;
            child.run_event_high_watermark = 2;
            if terminal_before_receipt {
                widget.reconcile_server_agent_projection(&server_agent_projection(
                    crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
                    vec![child.clone(), sibling.clone()],
                    false,
                ));
            }
            widget.handle_event(AppEvent::wire(agent_control_completed(
                "spawn", "Review", "completed", 1,
                Some(r#"{"action":"spawn","result_family":"control_receipt","status":"launched","agent_id":"child-agent","run_id":"child-run","transcript_location":"durable_server"}"#),
                "spawn-call", Some("child-agent"),
            )));
            widget.reconcile_server_agent_projection(&server_agent_projection(
                crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
                vec![child, sibling],
                false,
            ));

            let rows = widget.agent_monitor_snapshot(5);
            assert_eq!(rows.len(), 2, "one row per run");
            assert_eq!(
                rows.iter()
                    .find(|row| row.run_id.as_deref() == Some("child-run"))
                    .unwrap()
                    .state
                    .status,
                AgentRunStatus::Completed,
            );
            assert_eq!(
                rows.iter()
                    .find(|row| row.run_id.as_deref() == Some("sibling-run"))
                    .unwrap()
                    .state
                    .status,
                AgentRunStatus::Running,
            );
            assert_eq!(widget.agent_status_strip_ids().len(), 1);
            let (events, _) = widget.agent_live_transcript_replay("child-agent", "child-run");
            assert!(events.iter().any(|event| matches!(
                &event.kind, AgentLiveEventKind::OutputDelta { text, .. } if text == "child evidence"
            )), "merging identities must preserve the live transcript");
        }
    }

    #[test]
    fn recovered_result_wait_uses_exact_run_identity() {
        use astra_thin_client::SessionRunLifecycleStatus;
        use astra_turn_core::orchestration_types::AgentStatus;

        for snapshot_first in [false, true] {
            let mut widget = fresh();
            let mut child = server_run_node("child-run", SessionRunLifecycleStatus::Running, 1);
            child.agent_id = Some("reviewer".into());
            let mut sibling = server_run_node("sibling-run", SessionRunLifecycleStatus::Running, 1);
            sibling.agent_id = Some("reviewer".into());
            let snapshot = |child, sibling| {
                server_agent_projection(
                    crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
                    vec![child, sibling],
                    false,
                )
            };
            if snapshot_first {
                widget.reconcile_server_agent_projection(&snapshot(child.clone(), sibling.clone()));
            }
            widget.handle_event(AppEvent::wire(agent_control_started(
                "get_result",
                "Review",
                "get-call",
                Some("reviewer"),
            )));
            let payload =
                astra_turn_core::orchestration::agent_result_wire::render_wait_timeout_outcome(
                    "reviewer",
                    Some(&AgentStatus::Running {
                        activity: "working".into(),
                    }),
                    std::time::Duration::from_millis(1),
                    Some("child-run"),
                );
            widget.handle_event(AppEvent::wire(agent_control_completed(
                "get_result",
                "Review",
                "completed",
                1,
                Some(&payload),
                "get-call",
                Some("reviewer"),
            )));
            child.status = SessionRunLifecycleStatus::Completed;
            child.run_event_high_watermark = 2;
            widget.reconcile_server_agent_projection(&snapshot(child, sibling));
            let rows = widget.agent_monitor_snapshot(5);
            assert_eq!(rows.len(), 2);
            assert_eq!(
                rows.iter()
                    .find(|r| r.run_id.as_deref() == Some("child-run"))
                    .unwrap()
                    .state
                    .status,
                AgentRunStatus::Completed
            );
            assert_eq!(
                rows.iter()
                    .find(|r| r.run_id.as_deref() == Some("sibling-run"))
                    .unwrap()
                    .state
                    .status,
                AgentRunStatus::Running
            );
        }
    }

    #[test]
    fn result_receipt_binds_only_the_exact_run_without_cancelling_others() {
        use astra_thin_client::SessionRunLifecycleStatus;
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "first-run".into(),
            agent_id: "reviewer".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("answer".into()),
                text: "first run".into(),
            },
        })));
        let mut second = server_run_node("second-run", SessionRunLifecycleStatus::Running, 1);
        second.agent_id = Some("reviewer".into());
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![second],
            false,
        ));
        widget.handle_event(AppEvent::wire(agent_control_started(
            "get_result",
            "Review",
            "get-call",
            Some("reviewer"),
        )));
        assert!(widget.agent_runs.key_for_tool_use("get-call").is_none());
        widget.mark_agents_cancelling(&["get-call".into()]);

        let payload =
            astra_turn_core::orchestration::agent_result_wire::render_wait_timeout_outcome(
                "reviewer",
                Some(&AgentStatus::Running {
                    activity: "working".into(),
                }),
                std::time::Duration::from_millis(1),
                Some("second-run"),
            );
        widget.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "Review",
            "completed",
            1,
            Some(&payload),
            "get-call",
            Some("reviewer"),
        )));
        let after = widget.agent_runs.key_for_tool_use("get-call").unwrap();
        assert_eq!(
            widget.agent_runs.get(after).unwrap().run_id.as_deref(),
            Some("second-run")
        );
        widget.mark_agents_cancelling(&["get-call".into()]);
        let rows = widget.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .all(|row| row.state.status == AgentRunStatus::Running)
        );
    }

    #[test]
    fn unknown_result_wait_does_not_create_a_running_child() {
        use astra_thin_client::SessionRunLifecycleStatus;

        for payload in [
            astra_turn_core::orchestration::agent_result_wire::render_wait_timeout_outcome(
                "reviewer",
                None,
                std::time::Duration::from_secs(1),
                None,
            ),
            still_running_result_wire("reviewer", 1, "working"),
            child_result_wire("reviewer", "completed", Some("done"), None),
        ] {
            let mut widget = fresh();
            let mut child = server_run_node("child-run", SessionRunLifecycleStatus::Running, 1);
            child.agent_id = Some("reviewer".into());
            let mut sibling = server_run_node("sibling-run", SessionRunLifecycleStatus::Running, 1);
            sibling.agent_id = Some("reviewer".into());
            let snapshot = |child, sibling| {
                server_agent_projection(
                    crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
                    vec![child, sibling],
                    false,
                )
            };
            widget.reconcile_server_agent_projection(&snapshot(child.clone(), sibling.clone()));
            widget.handle_event(AppEvent::wire(agent_control_started(
                "get_result",
                "Review",
                "get-call",
                Some("reviewer"),
            )));
            widget.handle_event(AppEvent::wire(agent_control_completed(
                "get_result",
                "Review",
                "completed",
                1,
                Some(&payload),
                "get-call",
                Some("reviewer"),
            )));
            child.status = SessionRunLifecycleStatus::Completed;
            child.run_event_high_watermark = 2;
            widget.reconcile_server_agent_projection(&snapshot(child, sibling));
            let rows = widget.agent_monitor_snapshot(5);
            assert_eq!(rows.len(), 2);
            assert!(
                rows.iter()
                    .any(|row| row.run_id.as_deref() == Some("child-run")
                        && row.state.status == AgentRunStatus::Completed)
            );
            assert!(
                rows.iter()
                    .any(|row| row.run_id.as_deref() == Some("sibling-run")
                        && row.state.status == AgentRunStatus::Running)
            );
        }
    }

    #[test]
    fn result_without_run_identity_does_not_complete_a_same_name_run() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "first-run".into(),
            agent_id: "reviewer".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: None,
                text: "working".into(),
            },
        })));
        widget.handle_event(AppEvent::wire(agent_control_started(
            "get_result",
            "Review",
            "get-call",
            Some("reviewer"),
        )));
        let payload = child_result_wire("reviewer", "completed", Some("other result"), None);
        widget.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "Review",
            "completed",
            1,
            Some(&payload),
            "get-call",
            Some("reviewer"),
        )));
        let rows = widget.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].run_id.as_deref(), Some("first-run"));
        assert_eq!(rows[0].state.status, AgentRunStatus::Running);
    }

    #[test]
    fn unknown_result_preserves_an_existing_spawn_and_cleans_its_own_placeholder() {
        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "Review",
            "spawn-call",
            Some("reviewer"),
        )));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        widget.handle_event(AppEvent::wire(agent_control_started(
            "get_result",
            "Review",
            "get-call",
            Some("reviewer"),
        )));
        let payload = still_running_result_wire("reviewer", 1, "working");
        widget.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "Review",
            "completed",
            1,
            Some(&payload),
            "get-call",
            Some("reviewer"),
        )));
        assert!(widget.agent_runs.key_for_tool_use("spawn-call").is_some());
        assert!(widget.agent_runs.key_for_tool_use("get-call").is_none());
        widget.handle_event(AppEvent::wire(agent_control_completed(
            "spawn",
            "Review",
            "completed",
            1,
            Some(&spawn_receipt_wire("reviewer", "child-run")),
            "spawn-call",
            Some("reviewer"),
        )));
        assert_eq!(
            widget.agent_monitor_snapshot(5)[0].run_id.as_deref(),
            Some("child-run")
        );

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(agent_control_started(
            "get_result",
            "Review",
            "get-call",
            None,
        )));
        widget.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "Review",
            "completed",
            1,
            Some(&payload),
            "get-call",
            Some("reviewer"),
        )));
        assert!(widget.agent_monitor_snapshot(5).is_empty());
    }

    #[test]
    fn result_for_another_run_does_not_claim_a_pending_spawn() {
        use astra_thin_client::SessionRunLifecycleStatus;
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "Pending review",
            "spawn-call",
            Some("reviewer"),
        )));
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        let mut other = server_run_node("other-run", SessionRunLifecycleStatus::Running, 1);
        other.agent_id = Some("reviewer".into());
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![other],
            false,
        ));
        widget.handle_event(AppEvent::wire(agent_control_started(
            "get_result",
            "Review",
            "get-call",
            Some("reviewer"),
        )));
        let payload =
            astra_turn_core::orchestration::agent_result_wire::render_wait_timeout_outcome(
                "reviewer",
                Some(&AgentStatus::Running {
                    activity: "working".into(),
                }),
                std::time::Duration::from_millis(1),
                Some("other-run"),
            );
        widget.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "Review",
            "completed",
            1,
            Some(&payload),
            "get-call",
            Some("reviewer"),
        )));
        let spawn = widget.agent_runs.key_for_tool_use("spawn-call").unwrap();
        assert_eq!(widget.agent_runs.get(spawn).unwrap().run_id, None);
        let result = widget.agent_runs.key_for_tool_use("get-call").unwrap();
        assert_eq!(
            widget.agent_runs.get(result).unwrap().run_id.as_deref(),
            Some("other-run")
        );

        widget.handle_event(AppEvent::wire(agent_control_completed(
            "spawn",
            "Pending review",
            "completed",
            1,
            Some(&spawn_receipt_wire("reviewer", "spawn-run")),
            "spawn-call",
            Some("reviewer"),
        )));
        let rows = widget.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .any(|row| row.run_id.as_deref() == Some("spawn-run"))
        );
        assert!(
            rows.iter()
                .any(|row| row.run_id.as_deref() == Some("other-run"))
        );
    }

    #[test]
    fn correlated_live_start_merges_a_prior_snapshot_without_waiting_for_receipt() {
        use astra_thin_client::SessionRunLifecycleStatus;
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal,
        };

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "Review",
            "spawn-call",
            None,
        )));
        let mut child = server_run_node("child-run", SessionRunLifecycleStatus::Running, 1);
        child.agent_id = Some("child-agent".into());
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![child],
            false,
        ));
        let target = crate::tui::agent_run_projection::AgentControlTarget::DurableRun {
            run_id: "child-run".into(),
        };
        let action = astra_thin_client::SessionRunAction::Cancel;
        let request_id = widget
            .begin_agent_control("child-run", &target, action)
            .unwrap();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "child-run".into(),
            agent_id: "child-agent".into(),
            kind: AgentLiveEventKind::Signal(AgentLiveSignal::RunStarted {
                parent_run_id: Some("root-run".into()),
                depth: 1,
                spawn_tool_call_id: Some("spawn-call".into()),
                transcript_location: astra_turn_types::AgentTranscriptLocation::DurableServer,
            }),
        })));
        assert_eq!(widget.agent_monitor_snapshot(5).len(), 1);
        assert!(widget.agent_control_request_matches("child-run", &target, action, request_id));
        assert!(!widget.reject_agent_control("child-run", &target, action, uuid::Uuid::new_v4()));
        assert!(widget.reject_agent_control("child-run", &target, action, request_id));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "child-run".into(),
            agent_id: "child-agent".into(),
            kind: AgentLiveEventKind::AgentTerminated {
                termination: astra_turn_core::agent_live_event::AgentLiveTermination::Completed,
                duration_ms: 1,
                reason: None,
            },
        })));
        let rows = widget.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state.status, AgentRunStatus::Completed);
    }

    #[test]
    fn local_and_restored_snapshots_keep_one_row_per_run_even_for_reused_agent_ids() {
        use astra_thin_client::SessionRunLifecycleStatus;
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        let mut first = local_agent_info(
            "reviewer",
            AgentStatus::Running {
                activity: "first".into(),
            },
        );
        first.run_id = "run-first".into();
        first.spawn_tool_call_id = Some("first-call".into());
        widget.handle_event(AppEvent::wire(agent_control_started(
            "spawn",
            "First",
            "first-call",
            None,
        )));
        let mut server = server_run_node("run-first", SessionRunLifecycleStatus::Running, 1);
        server.agent_id = Some("reviewer".into());
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![server],
            false,
        ));
        let mut second = local_agent_info(
            "reviewer",
            AgentStatus::Running {
                activity: "second".into(),
            },
        );
        second.run_id = "run-second".into();
        second.parent_run_id = "run-first".into();
        let mut restored = restored_local_agent("reviewer", "running");
        restored.run_id = "run-first".into();
        let snapshot = local_agent_snapshot(vec![first, second]);
        widget.reconcile_local_agent_snapshot(&snapshot, &[restored]);
        let rows = widget.agent_monitor_snapshot(5);
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows.iter()
                .filter_map(|row| row.run_id.as_deref())
                .collect::<std::collections::HashSet<_>>(),
            std::collections::HashSet::from(["run-first", "run-second"])
        );
        let mut local_only = fresh();
        local_only.reconcile_local_agent_snapshot(&snapshot, &[]);
        let rows = local_only.agent_monitor_snapshot(5);
        let first = rows
            .iter()
            .find(|row| row.run_id.as_deref() == Some("run-first"))
            .unwrap();
        let second = rows
            .iter()
            .find(|row| row.run_id.as_deref() == Some("run-second"))
            .unwrap();
        assert_eq!((first.depth, first.activity.child_agents), (1, 1));
        assert_eq!((second.depth, second.activity.child_agents), (2, 0));

        let mut finished = snapshot.clone();
        finished.agents[0].status = AgentStatus::Completed {
            result: "first result".into(),
            finish_reason: None,
        };
        local_only.reconcile_local_agent_snapshot(&finished, &[]);
        let rows = local_only.agent_monitor_snapshot(5);
        assert_eq!(
            rows.iter()
                .find(|row| row.run_id.as_deref() == Some("run-first"))
                .unwrap()
                .state
                .status,
            AgentRunStatus::Completed
        );
        assert_eq!(
            rows.iter()
                .find(|row| row.run_id.as_deref() == Some("run-second"))
                .unwrap()
                .state
                .status,
            AgentRunStatus::Running
        );
    }

    #[test]
    fn durable_agent_membership_does_not_infer_from_parentage() {
        use astra_thin_client::SessionRunLifecycleStatus;

        let mut ordinary_child =
            server_run_node("ordinary-child-run", SessionRunLifecycleStatus::Running, 1);
        ordinary_child.agent_id = None;
        ordinary_child.agent_name = Some("not sufficient identity".into());
        let mut root_agent =
            server_run_node("orchestrator-run", SessionRunLifecycleStatus::Running, 1);
        root_agent.parent_run_id = None;
        root_agent.root_run_id = Some(root_agent.run_id.clone());
        root_agent.depth = 0;
        root_agent.agent_id = Some("orchestrator".into());

        let mut widget = fresh();
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![ordinary_child, root_agent],
            false,
        ));

        let snapshot = widget.agent_monitor_snapshot(0);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].agent_id, "orchestrator-run");
        assert_eq!(snapshot[0].depth, 0);
        assert_eq!(snapshot[0].kind, AgentRunKind::Agent);
    }

    #[test]
    fn durable_tree_preserves_lineage_and_separates_tools_from_child_agents() {
        use astra_thin_client::SessionRunLifecycleStatus;

        let mut widget = fresh();
        let mut parent = server_run_node("parent-run", SessionRunLifecycleStatus::Running, 2);
        parent.total_tool_calls = 3;
        let mut child = server_run_node("nested-run", SessionRunLifecycleStatus::Running, 1);
        child.parent_run_id = Some("parent-run".into());
        child.root_run_id = Some("root-run".into());
        child.depth = 2;
        child.total_tool_calls = 1;

        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![child, parent],
            false,
        ));
        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(
            rows.iter()
                .map(|row| row.agent_id.as_str())
                .collect::<Vec<_>>(),
            vec!["parent-run", "nested-run"],
            "visible hierarchy is parent-first even when snapshots arrive in another order"
        );
        let parent = rows
            .iter()
            .find(|row| row.agent_id == "parent-run")
            .unwrap();
        assert_eq!(parent.activity.reported_tool_calls.unwrap_or(0), 3);
        assert_eq!(parent.activity.child_agents, 1);
        assert!(!parent.activity.child_agents_partial);
        assert_eq!(parent.depth, 1);
        assert_eq!(parent.provenance, AgentProjectionSource::DurableServer);
        let child = rows
            .iter()
            .find(|row| row.agent_id == "nested-run")
            .unwrap();
        assert_eq!(child.activity.reported_tool_calls.unwrap_or(0), 1);
        assert_eq!(child.activity.child_agents, 0);
        assert_eq!(child.parent_run_id.as_deref(), Some("parent-run"));
        assert_eq!(child.depth, 2);
    }

    #[test]
    fn visible_forest_preserves_terminal_parent_for_lineage() {
        use astra_thin_client::SessionRunLifecycleStatus;

        let mut parent = server_run_node("parent-run", SessionRunLifecycleStatus::Completed, 2);
        parent.agent_id = Some("parent-agent".into());
        parent.agent_name = Some("Planning parent".into());
        parent.available_actions.clear();
        let mut child = server_run_node("nested-run", SessionRunLifecycleStatus::Running, 1);
        child.agent_id = Some("child-agent".into());
        child.agent_name = Some("Implementation child".into());
        child.parent_run_id = Some("parent-run".into());
        child.depth = 2;
        let mut same_name_decoy = server_run_node(
            "unrelated-terminal-run",
            SessionRunLifecycleStatus::Completed,
            3,
        );
        same_name_decoy.agent_id = Some("unrelated-agent".into());
        same_name_decoy.agent_name = Some("Implementation child".into());
        same_name_decoy.parent_run_id = Some("another-root".into());
        same_name_decoy.available_actions.clear();
        let mut widget = fresh();
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![same_name_decoy, parent, child],
            false,
        ));

        let visible = widget.agent_monitor_snapshot(0);
        assert_eq!(visible.len(), 2);
        assert_eq!(visible[0].agent_id, "parent-run");
        assert_eq!(visible[0].depth, 1);
        assert_eq!(visible[1].agent_id, "nested-run");
        assert_eq!(visible[1].parent_run_id.as_deref(), Some("parent-run"));
        assert!(
            visible
                .iter()
                .all(|row| row.agent_id != "unrelated-terminal-run"),
            "an unrelated terminal row with the child's display name is not lineage"
        );
        assert_eq!(
            visible[1].depth, 2,
            "a retained child keeps its visible ancestor instead of becoming an unexplained root"
        );
    }

    #[test]
    fn older_server_snapshot_cannot_regress_a_terminal_run() {
        use astra_thin_client::SessionRunLifecycleStatus;

        let mut widget = fresh();
        let mut completed = server_run_node("child-run", SessionRunLifecycleStatus::Completed, 9);
        completed.available_actions.clear();
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![completed],
            false,
        ));
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![server_run_node(
                "child-run",
                SessionRunLifecycleStatus::Running,
                8,
            )],
            false,
        ));

        let state = widget.agent_run_state("child-run").unwrap();
        assert_eq!(state.status, AgentRunStatus::Completed);
        assert_eq!(state.source, AgentProjectionSource::DurableServer);
    }

    #[test]
    fn server_failure_marks_durable_rows_stale_but_keeps_local_capacity_confirmed() {
        use astra_thin_client::SessionRunLifecycleStatus;
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.reconcile_local_agent_snapshot(
            &local_agent_snapshot(vec![local_agent_info(
                "local-child",
                AgentStatus::Running {
                    activity: "reviewing".into(),
                },
            )]),
            &[],
        );
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![server_run_node(
                "server-child",
                SessionRunLifecycleStatus::Running,
                3,
            )],
            false,
        ));
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Stale,
            vec![server_run_node(
                "server-child",
                SessionRunLifecycleStatus::Running,
                3,
            )],
            false,
        ));

        assert_eq!(
            widget.agent_run_state("server-child").unwrap().confidence,
            AgentProjectionConfidence::Stale
        );
        assert_eq!(
            widget.agent_run_state("local-child").unwrap().confidence,
            AgentProjectionConfidence::Confirmed
        );
        let monitor = widget.agent_monitor_snapshot(5);
        assert_eq!(monitor.len(), 2);
        let local = monitor
            .iter()
            .find(|row| row.agent_id == "local-child")
            .unwrap();
        let cancel = astra_thin_client::SessionRunAction::Cancel;
        assert!(local.available_actions.contains(&cancel));
        assert!(
            widget
                .begin_agent_control(
                    &local.agent_id,
                    local.control_target.as_ref().unwrap(),
                    cancel
                )
                .is_some()
        );
    }

    #[test]
    fn stale_server_snapshot_keeps_newer_live_and_local_run_facts() {
        use astra_thin_client::SessionRunLifecycleStatus;
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveSignal,
        };
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![server_run_node(
                "server-child",
                SessionRunLifecycleStatus::Running,
                3,
            )],
            false,
        ));
        let read_started = std::time::Instant::now()
            .checked_sub(std::time::Duration::from_millis(1))
            .unwrap();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "server-child".into(),
            agent_id: "reviewer".into(),
            kind: AgentLiveEventKind::Signal(AgentLiveSignal::ExecutionWaiting {
                reason: "executor_offline".into(),
            }),
        })));
        let read_after_waiting = std::time::Instant::now();
        widget.reconcile_local_agent_snapshot(
            &local_agent_snapshot(vec![local_agent_info(
                "local-child",
                AgentStatus::Running {
                    activity: "working".into(),
                },
            )]),
            &[],
        );
        widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        let mut stale = server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Stale,
            vec![
                server_run_node("server-child", SessionRunLifecycleStatus::Running, 3),
                server_run_node("run-local-child", SessionRunLifecycleStatus::Completed, 4),
                server_run_node("other-child", SessionRunLifecycleStatus::Completed, 4),
            ],
            false,
        );
        stale.snapshot.as_mut().unwrap().snapshot_revision = "revision-2".into();
        stale.snapshot_started_at = Some(read_started);
        widget.reconcile_server_agent_projection(&stale);

        let monitor = widget.agent_monitor_snapshot(5);
        let waiting = monitor
            .iter()
            .find(|row| row.run_id.as_deref() == Some("server-child"))
            .unwrap();
        assert_eq!(waiting.state.status, AgentRunStatus::Waiting);
        assert_eq!(
            waiting.state.confidence,
            AgentProjectionConfidence::Unconfirmed
        );
        assert_eq!(
            waiting.attention_summary.as_deref(),
            Some("Waiting · executor_offline")
        );
        let local = widget.agent_run_state("local-child").unwrap();
        assert_eq!(local.status, AgentRunStatus::Running);
        assert_eq!(local.source, AgentProjectionSource::LocalRuntime);
        assert_eq!(local.confidence, AgentProjectionConfidence::Confirmed);
        assert!(monitor.iter().any(|row| {
            row.run_id.as_deref() == Some("run-local-child")
                && row.transcript_target == Some(AgentTranscriptTarget::LocalJournal)
        }));
        assert_eq!(
            widget.agent_run_state("other-child").unwrap().status,
            AgentRunStatus::Completed
        );
        assert!(
            !widget.reconcile_server_agent_projection(&stale),
            "replaying a stale snapshot must be idempotent"
        );

        // This read started after the Waiting event, before TurnComplete.
        // The confidence change must not make the Waiting event newer.
        let mut newer = stale;
        newer.snapshot_started_at = Some(read_after_waiting);
        widget.reconcile_server_agent_projection(&newer);
        let server = widget.agent_run_state("server-child").unwrap();
        assert_eq!(server.status, AgentRunStatus::Running);
        assert_eq!(server.confidence, AgentProjectionConfidence::Stale);

        assert_eq!(widget.agent_run_state("local-child").unwrap(), local);
    }

    #[test]
    fn stale_server_snapshot_does_not_settle_an_inflight_control() {
        use crate::tui::agent_run_projection::AgentControlTarget;
        use crate::tui::server_agent_observer::ServerAgentTruthState;
        use astra_thin_client::{SessionRunAction, SessionRunLifecycleStatus};

        let mut widget = fresh();
        let mut running = server_run_node("server-child", SessionRunLifecycleStatus::Running, 3);
        running.available_actions = vec![SessionRunAction::Pause];
        widget.reconcile_server_agent_projection(&server_agent_projection(
            ServerAgentTruthState::Confirmed,
            vec![running],
            false,
        ));
        let target = AgentControlTarget::DurableRun {
            run_id: "server-child".into(),
        };
        let request = widget
            .begin_agent_control("server-child", &target, SessionRunAction::Pause)
            .unwrap();
        let mut paused = server_run_node("server-child", SessionRunLifecycleStatus::Paused, 4);
        paused.available_actions = vec![SessionRunAction::Resume];
        let mut stale = server_agent_projection(ServerAgentTruthState::Stale, vec![paused], false);
        stale.snapshot.as_mut().unwrap().snapshot_revision = "revision-2".into();
        widget.reconcile_server_agent_projection(&stale);
        assert_eq!(
            widget.agent_run_state("server-child").unwrap().status,
            AgentRunStatus::Pausing
        );
        assert!(widget.agent_control_request_matches(
            "server-child",
            &target,
            SessionRunAction::Pause,
            request
        ));

        stale.truth_state = ServerAgentTruthState::Confirmed;
        widget.reconcile_server_agent_projection(&stale);
        assert_eq!(
            widget.agent_run_state("server-child").unwrap().status,
            AgentRunStatus::Paused
        );
        assert!(!widget.agent_control_request_matches(
            "server-child",
            &target,
            SessionRunAction::Pause,
            request
        ));
    }

    #[test]
    fn stale_snapshot_can_change_status_without_a_new_child_event() {
        use crate::tui::server_agent_observer::ServerAgentTruthState;
        use astra_thin_client::SessionRunLifecycleStatus;

        let mut widget = fresh();
        widget.reconcile_server_agent_projection(&server_agent_projection(
            ServerAgentTruthState::Confirmed,
            vec![server_run_node(
                "server-child",
                SessionRunLifecycleStatus::Running,
                3,
            )],
            false,
        ));
        let mut paused = server_agent_projection(
            ServerAgentTruthState::Stale,
            vec![server_run_node(
                "server-child",
                SessionRunLifecycleStatus::Paused,
                3,
            )],
            false,
        );
        paused.snapshot.as_mut().unwrap().snapshot_revision = "revision-2".into();
        widget.reconcile_server_agent_projection(&paused);
        let state = widget.agent_run_state("server-child").unwrap();
        assert_eq!(state.status, AgentRunStatus::Paused);
        assert_eq!(state.confidence, AgentProjectionConfidence::Stale);

        paused.truth_state = ServerAgentTruthState::Confirmed;
        widget.reconcile_server_agent_projection(&paused);
        assert_eq!(
            widget.agent_run_state("server-child").unwrap().confidence,
            AgentProjectionConfidence::Confirmed
        );
    }

    #[test]
    fn complete_snapshot_omission_degrades_active_run_but_truncation_does_not() {
        use astra_thin_client::SessionRunLifecycleStatus;

        let confirmed = server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![server_run_node(
                "server-child",
                SessionRunLifecycleStatus::Running,
                3,
            )],
            false,
        );
        let mut complete_widget = fresh();
        complete_widget.reconcile_server_agent_projection(&confirmed);
        complete_widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            Vec::new(),
            false,
        ));
        assert_eq!(
            complete_widget
                .agent_run_state("server-child")
                .unwrap()
                .confidence,
            AgentProjectionConfidence::Stale
        );

        let mut truncated_widget = fresh();
        truncated_widget.reconcile_server_agent_projection(&confirmed);
        truncated_widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            Vec::new(),
            true,
        ));
        assert_eq!(
            truncated_widget
                .agent_run_state("server-child")
                .unwrap()
                .confidence,
            AgentProjectionConfidence::Confirmed
        );
        let snapshot = truncated_widget.agent_monitor_snapshot(5);
        assert!(snapshot.durable_snapshot_truncated);
        assert!(snapshot[0].activity.child_agents_partial);
    }

    #[test]
    fn rejected_cancel_restores_last_lifecycle_as_stale_instead_of_sticking() {
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.reconcile_local_agent_snapshot(
            &local_agent_snapshot(vec![local_agent_info(
                "local-child",
                AgentStatus::Running {
                    activity: "reviewing".into(),
                },
            )]),
            &[],
        );
        let target = crate::tui::agent_run_projection::AgentControlTarget::LocalAgent {
            agent_id: "local-child".into(),
        };
        let request_id = widget
            .begin_agent_control(
                "local-child",
                &target,
                astra_thin_client::SessionRunAction::Cancel,
            )
            .unwrap();
        assert_eq!(
            widget.agent_run_state("local-child").unwrap().status,
            AgentRunStatus::Cancelling
        );

        assert!(widget.reject_agent_control(
            "local-child",
            &target,
            astra_thin_client::SessionRunAction::Cancel,
            request_id
        ));
        let restored = widget.agent_run_state("local-child").unwrap();
        assert_eq!(restored.status, AgentRunStatus::Running);
        assert_eq!(restored.confidence, AgentProjectionConfidence::Stale);
    }

    #[test]
    fn pause_and_resume_have_typed_pending_states_and_authoritative_reconciliation() {
        use astra_thin_client::{SessionRunAction, SessionRunLifecycleStatus};

        let mut widget = fresh();
        let mut running = server_run_node("server-child", SessionRunLifecycleStatus::Running, 3);
        running.available_actions = vec![SessionRunAction::Pause, SessionRunAction::Cancel];
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![running],
            false,
        ));

        let target = crate::tui::agent_run_projection::AgentControlTarget::DurableRun {
            run_id: "server-child".into(),
        };
        let wrong_target = crate::tui::agent_run_projection::AgentControlTarget::DurableRun {
            run_id: "different-run".into(),
        };
        assert!(
            widget
                .begin_agent_control("server-child", &wrong_target, SessionRunAction::Pause)
                .is_none()
        );
        assert_eq!(
            widget.agent_run_state("server-child").unwrap().status,
            AgentRunStatus::Running
        );
        let first_request = widget
            .begin_agent_control("server-child", &target, SessionRunAction::Pause)
            .unwrap();
        assert!(widget.agent_control_request_matches(
            "server-child",
            &target,
            SessionRunAction::Pause,
            first_request
        ));
        assert!(
            widget
                .begin_agent_control("server-child", &target, SessionRunAction::Pause)
                .is_none()
        );
        assert_eq!(
            widget.agent_run_state("server-child").unwrap().status,
            AgentRunStatus::Pausing
        );
        widget
            .agent_runs
            .get_mut("server-child")
            .unwrap()
            .mark_stale_if_active();
        assert!(widget.agent_control_request_matches(
            "server-child",
            &target,
            SessionRunAction::Pause,
            first_request
        ));
        assert!(widget.reject_agent_control(
            "server-child",
            &target,
            SessionRunAction::Pause,
            first_request
        ));
        assert_eq!(
            widget.agent_run_state("server-child").unwrap(),
            AgentRunState {
                status: AgentRunStatus::Running,
                confidence: AgentProjectionConfidence::Stale,
                source: AgentProjectionSource::DurableServer,
            }
        );

        let mut paused = server_run_node("server-child", SessionRunLifecycleStatus::Paused, 4);
        paused.available_actions = vec![SessionRunAction::Resume, SessionRunAction::Cancel];
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![paused],
            false,
        ));
        let resume_request = widget
            .begin_agent_control("server-child", &target, SessionRunAction::Resume)
            .unwrap();
        assert_eq!(
            widget.agent_run_state("server-child").unwrap().status,
            AgentRunStatus::Resuming
        );

        let mut resumed = server_run_node("server-child", SessionRunLifecycleStatus::Running, 5);
        resumed.available_actions = vec![SessionRunAction::Pause, SessionRunAction::Cancel];
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![resumed],
            false,
        ));
        let state = widget.agent_run_state("server-child").unwrap();
        assert_eq!(state.status, AgentRunStatus::Running);
        assert_eq!(state.confidence, AgentProjectionConfidence::Confirmed);
        assert!(!widget.reject_agent_control(
            "server-child",
            &target,
            SessionRunAction::Resume,
            resume_request
        ));
        let second_request = widget
            .begin_agent_control("server-child", &target, SessionRunAction::Pause)
            .unwrap();
        assert_ne!(first_request, second_request);
        assert!(!widget.reject_agent_control(
            "server-child",
            &target,
            SessionRunAction::Pause,
            first_request
        ));
        assert!(widget.agent_control_request_matches(
            "server-child",
            &target,
            SessionRunAction::Pause,
            second_request
        ));
        widget.reconcile_server_agent_projection(&server_agent_projection(
            crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
            vec![server_run_node(
                "server-child",
                SessionRunLifecycleStatus::Completed,
                6,
            )],
            false,
        ));
        assert!(!widget.reject_agent_control(
            "server-child",
            &target,
            SessionRunAction::Pause,
            second_request
        ));
        assert_eq!(
            widget.agent_run_state("server-child").unwrap().status,
            AgentRunStatus::Completed
        );
    }

    #[test]
    fn runtime_profile_does_not_masquerade_as_execution_provenance() {
        use astra_thin_client::{SessionRunAction, SessionRunLifecycleStatus};

        for runtime_profile in ["request_scoped_runtime_mcp", "agent_binding_registry"] {
            let mut widget = fresh();
            let mut node = server_run_node(
                &format!("{runtime_profile}-child"),
                SessionRunLifecycleStatus::Running,
                1,
            );
            node.runtime.runtime_profile = Some(runtime_profile.into());
            node.available_actions = vec![SessionRunAction::Pause, SessionRunAction::Cancel];
            widget.reconcile_server_agent_projection(&server_agent_projection(
                crate::tui::server_agent_observer::ServerAgentTruthState::Confirmed,
                vec![node],
                false,
            ));

            let row = widget.agent_monitor_snapshot(1).into_iter().next().unwrap();
            assert_eq!(row.state.source, AgentProjectionSource::DurableServer);
            assert_eq!(row.provenance, AgentProjectionSource::DurableServer);
            assert_eq!(
                row.available_actions,
                vec![SessionRunAction::Pause, SessionRunAction::Cancel]
            );
            assert_eq!(
                row.control_target,
                Some(
                    crate::tui::agent_run_projection::AgentControlTarget::DurableRun {
                        run_id: format!("{runtime_profile}-child"),
                    }
                )
            );
        }
    }

    #[test]
    fn local_runtime_derives_nested_lineage_without_counting_children_as_tools() {
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut parent = local_agent_info(
            "parent-agent",
            AgentStatus::Running {
                activity: "delegating".into(),
            },
        );
        parent.metrics.tool_calls = 4;
        let mut child = local_agent_info(
            "child-agent",
            AgentStatus::Running {
                activity: "reviewing".into(),
            },
        );
        child.parent_run_id = parent.run_id.clone();
        child.metrics.tool_calls = 1;

        let mut widget = fresh();
        widget.reconcile_local_agent_snapshot(&local_agent_snapshot(vec![child, parent]), &[]);
        let rows = widget.agent_monitor_snapshot(0);
        assert_eq!(
            rows.iter()
                .map(|row| row.agent_id.as_str())
                .collect::<Vec<_>>(),
            vec!["parent-agent", "child-agent"]
        );
        let parent = rows
            .iter()
            .find(|row| row.agent_id == "parent-agent")
            .unwrap();
        assert_eq!(parent.activity.reported_tool_calls.unwrap_or(0), 4);
        assert_eq!(parent.activity.child_agents, 1);
        assert!(!parent.activity.child_agents_partial);
        assert_eq!(parent.depth, 1);
        assert_eq!(parent.provenance, AgentProjectionSource::LocalRuntime);
        let child = rows
            .iter()
            .find(|row| row.agent_id == "child-agent")
            .unwrap();
        assert_eq!(child.activity.reported_tool_calls.unwrap_or(0), 1);
        assert_eq!(child.activity.child_agents, 0);
        assert_eq!(child.parent_run_id, parent.run_id);
        assert_eq!(child.depth, 2);
    }

    #[test]
    fn local_control_intent_keeps_runtime_provenance() {
        use astra_thin_client::SessionRunAction;
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.reconcile_local_agent_snapshot(
            &local_agent_snapshot(vec![local_agent_info(
                "local-agent",
                AgentStatus::Running {
                    activity: "working".into(),
                },
            )]),
            &[],
        );
        assert!(
            widget
                .begin_agent_control(
                    "local-agent",
                    &crate::tui::agent_run_projection::AgentControlTarget::LocalAgent {
                        agent_id: "local-agent".into()
                    },
                    SessionRunAction::Cancel
                )
                .is_some()
        );

        let snapshot = widget.agent_monitor_snapshot(0);
        assert_eq!(snapshot[0].state.source, AgentProjectionSource::LocalIntent);
        assert_eq!(snapshot[0].provenance, AgentProjectionSource::LocalRuntime);
    }

    #[test]
    fn local_runtime_snapshot_confirms_live_agent_and_authoritative_result() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@local".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "streaming finding".into(),
            },
        })));
        assert_eq!(
            widget
                .agent_run_state("reviewer@local")
                .expect("live projection")
                .confidence,
            AgentProjectionConfidence::Observed
        );

        let mut agent = local_agent_info(
            "reviewer@local",
            AgentStatus::Completed {
                result: "authoritative result".into(),
                finish_reason: Some("normal".into()),
            },
        );
        agent.run_id = "test-run".into();
        agent.metrics.tool_calls = 4;
        agent.metrics.permission_requests = 3;
        agent.metrics.permission_requests_approved = 2;
        agent.metrics.tools_blocked = 1;
        agent.has_permission_issues = true;
        assert!(widget.reconcile_local_agent_snapshot(&local_agent_snapshot(vec![agent]), &[]));

        let state = widget
            .agent_run_state("reviewer@local")
            .expect("reconciled projection");
        assert_eq!(state.status, AgentRunStatus::Completed);
        assert_eq!(state.confidence, AgentProjectionConfidence::Confirmed);
        assert_eq!(state.source, AgentProjectionSource::LocalRuntime);
        let detail = widget
            .agent_run_cell("reviewer@local")
            .expect("reconciled detail");
        assert_eq!(
            detail.output_summary.as_deref(),
            Some("authoritative result")
        );
        let monitor = widget.agent_monitor_snapshot(5);
        let row = &monitor[0];
        assert_eq!(
            row.activity.reported_tool_calls.unwrap_or(0),
            4,
            "producer-reported metrics remain visible when start events were missed"
        );
        assert_eq!(row.runtime.runtime_profile.as_deref(), Some("cli_local"));
        assert_eq!(row.runtime.agent_binding_name.as_deref(), Some("reviewer"));
        assert_eq!(row.runtime.background, Some(true));
        assert_eq!(
            row.runtime.permission,
            Some(astra_thin_client::SessionRunPermissionFacts {
                has_issues: true,
                requests: 3,
                approved: 2,
                tools_blocked: 1,
            })
        );
        assert_eq!(
            row.activity.tool_calls, 0,
            "missing start events must not become observed starts"
        );
    }

    #[test]
    fn parent_turn_boundary_does_not_downgrade_runtime_confirmation() {
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        let snapshot = local_agent_snapshot(vec![local_agent_info(
            "reviewer@running",
            AgentStatus::Running {
                activity: "reviewing".into(),
            },
        )]);
        widget.reconcile_local_agent_snapshot(&snapshot, &[]);

        widget.handle_event(AppEvent::user("continue".into(), 0));

        let state = widget.agent_run_state("reviewer@running").unwrap();
        assert_eq!(state.status, AgentRunStatus::Running);
        assert_eq!(state.confidence, AgentProjectionConfidence::Confirmed);
        assert_eq!(state.source, AgentProjectionSource::LocalRuntime);
    }

    #[test]
    fn missing_agent_in_available_runtime_snapshot_becomes_stale_not_failed() {
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.reconcile_local_agent_snapshot(
            &local_agent_snapshot(vec![local_agent_info(
                "reviewer@missing",
                AgentStatus::Running {
                    activity: "reviewing".into(),
                },
            )]),
            &[],
        );

        assert!(widget.reconcile_local_agent_snapshot(&local_agent_snapshot(Vec::new()), &[]));

        let state = widget.agent_run_state("reviewer@missing").unwrap();
        assert_eq!(state.status, AgentRunStatus::Running);
        assert_eq!(state.confidence, AgentProjectionConfidence::Stale);
        assert!(!state.is_actionable_active());
        assert_eq!(
            widget.agent_run_cell("reviewer@missing").unwrap().status,
            crate::tui::history_cell::task::TaskStatus::Unconfirmed
        );
    }

    #[test]
    fn agent_live_transcript_replay_preserves_events_observed_before_open() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};

        let mut widget = fresh();
        for kind in [
            AgentLiveEventKind::ThinkingDelta {
                model_item_id: Some("test-model-item".into()),
                text: "inspect ".into(),
            },
            AgentLiveEventKind::ThinkingDelta {
                model_item_id: Some("test-model-item".into()),
                text: "ownership".into(),
            },
            AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "finding ".into(),
            },
            AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "one".into(),
            },
            AgentLiveEventKind::ToolStarted {
                name: "read_file".into(),
                description: "src/lib.rs".into(),
                tool_use_id: "call-1".into(),
            },
            AgentLiveEventKind::AgentTerminated {
                termination: astra_turn_core::agent_live_event::AgentLiveTermination::Completed,
                duration_ms: 42,
                reason: Some("review complete".into()),
            },
        ] {
            widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
                run_id: "run-review".into(),
                agent_id: "reviewer".into(),
                kind,
            })));
        }

        let (events, dropped) = widget.agent_live_transcript_replay("reviewer", "run-review");
        assert_eq!(dropped, 0);
        assert_eq!(events.len(), 4, "adjacent deltas should be coalesced");
        assert!(matches!(
            &events[0].kind,
            AgentLiveEventKind::ThinkingDelta { text, .. } if text == "inspect ownership"
        ));
        assert!(matches!(
            &events[1].kind,
            AgentLiveEventKind::OutputDelta { text, .. } if text == "finding one"
        ));
        assert!(matches!(
            &events[2].kind,
            AgentLiveEventKind::ToolStarted { tool_use_id, .. } if tool_use_id == "call-1"
        ));
        assert!(matches!(
            &events[3].kind,
            AgentLiveEventKind::AgentTerminated { reason: Some(reason), .. }
                if reason == "review complete"
        ));
    }

    #[test]
    fn workspace_projection_is_stale_evidence_and_unknown_status_is_not_invented() {
        let mut widget = fresh();
        let restored = vec![
            restored_local_agent("reviewer@restored", "running"),
            restored_local_agent("reviewer@unknown", "future_status"),
        ];

        assert!(widget.reconcile_local_agent_snapshot(
            &crate::tui::local_agent_snapshot::LocalAgentSnapshot::default(),
            &restored,
        ));

        let state = widget.agent_run_state("reviewer@restored").unwrap();
        assert_eq!(state.status, AgentRunStatus::Running);
        assert_eq!(state.confidence, AgentProjectionConfidence::Stale);
        assert_eq!(state.source, AgentProjectionSource::WorkspaceSnapshot);
        assert!(!state.is_actionable_active());
        assert!(widget.agent_run_state("reviewer@unknown").is_none());

        let row = widget
            .agent_monitor_snapshot(10)
            .rows
            .into_iter()
            .find(|row| row.agent_id == "reviewer@restored")
            .expect("restored agent row");
        assert_eq!(row.run_id.as_deref(), Some("run-reviewer@restored"));
        assert_eq!(row.parent_run_id.as_deref(), Some("root"));
        assert_eq!(row.depth, 1);
        assert_eq!(
            row.transcript_target,
            Some(crate::tui::agent_run_projection::AgentTranscriptTarget::LocalJournal)
        );
        assert!(row.available_actions.is_empty());
    }

    #[test]
    fn restored_workspace_rebuilds_nested_run_lineage_for_transcript_navigation() {
        let mut widget = fresh();
        let parent = restored_local_agent("reviewer@parent", "completed");
        let mut child = restored_local_agent("reviewer@child", "running");
        child.parent_run_id = parent.run_id.clone();

        widget.reconcile_local_agent_snapshot(
            &crate::tui::local_agent_snapshot::LocalAgentSnapshot::default(),
            &[parent.clone(), child],
        );

        let rows = widget.agent_monitor_snapshot(10).rows;
        let parent_row = rows
            .iter()
            .find(|row| row.run_id.as_deref() == Some(parent.run_id.as_str()))
            .expect("parent row");
        let child_row = rows
            .iter()
            .find(|row| row.agent_id == "reviewer@child")
            .expect("child row");
        assert_eq!(parent_row.depth, 1);
        assert_eq!(
            child_row.parent_run_id.as_deref(),
            Some(parent.run_id.as_str())
        );
        assert_eq!(child_row.depth, 2);
        assert_eq!(
            child_row.transcript_target,
            Some(crate::tui::agent_run_projection::AgentTranscriptTarget::LocalJournal)
        );
    }

    #[test]
    fn state_authority_prevents_regression_but_allows_owner_repair() {
        let mut projection = AgentRunProjection::new(
            "agent".into(),
            "agent".into(),
            AgentRunLabelKind::RoutingFallback,
            AgentRunState::confirmed_local(AgentRunStatus::Completed),
        );
        projection.set_state(AgentRunState::observed(AgentRunStatus::Failed));
        assert_eq!(
            projection.state,
            AgentRunState::confirmed_local(AgentRunStatus::Completed),
            "late stream terminal state must not replace the runtime terminal state"
        );
        projection.set_state(AgentRunState::confirmed_server(AgentRunStatus::Running));
        assert_eq!(
            projection.state,
            AgentRunState::confirmed_local(AgentRunStatus::Completed),
            "a stale higher-ranked server poll must not reopen a confirmed terminal run"
        );

        let mut repaired = AgentRunProjection::new(
            "agent".into(),
            "agent".into(),
            AgentRunLabelKind::RoutingFallback,
            AgentRunState::observed(AgentRunStatus::Completed),
        );
        repaired.set_state(AgentRunState::confirmed_local(AgentRunStatus::Running));
        assert_eq!(
            repaired.state,
            AgentRunState::confirmed_local(AgentRunStatus::Running),
            "the owning runtime may reopen an incorrect live-stream terminal projection"
        );

        repaired.set_state(AgentRunState::observed(AgentRunStatus::Running));
        assert_eq!(
            repaired.state.confidence,
            AgentProjectionConfidence::Confirmed,
            "same-status live events must not erase owner confirmation"
        );
    }

    #[test]
    fn accepted_projection_merge_clears_old_error_but_keeps_live_output() {
        for task_first in [false, true] {
            let task = ("Review architecture", AgentRunLabelKind::TaskDescription);
            let binding = ("Reviewer", AgentRunLabelKind::BindingName);
            let (target_label, source_label) = if task_first {
                (task, binding)
            } else {
                (binding, task)
            };
            let mut target = AgentRunProjection::new(
                "agent".into(),
                target_label.0.into(),
                target_label.1,
                AgentRunState::observed(AgentRunStatus::Running),
            );
            target.detail.output_summary = Some("finding from the live stream".into());
            target.detail.error = Some("stale failure".into());

            let source = AgentRunProjection::new(
                "agent".into(),
                source_label.0.into(),
                source_label.1,
                AgentRunState::confirmed_server(AgentRunStatus::Completed),
            );
            merge_agent_projections(&mut target, source);
            target.set_label("  ".into(), AgentRunLabelKind::TaskDescription);

            assert_eq!(target.detail.description, "Review architecture");
            assert_eq!(target.label_kind, AgentRunLabelKind::TaskDescription);
            assert_eq!(
                target.state,
                AgentRunState::confirmed_server(AgentRunStatus::Completed)
            );
            assert_eq!(
                target.detail.output_summary.as_deref(),
                Some("finding from the live stream")
            );
            assert_eq!(target.detail.error, None);
        }
    }

    #[test]
    fn sparse_runtime_facts_merge_per_field_without_erasing_local_evidence() {
        let mut projection = AgentRunProjection::new(
            "agent".into(),
            "agent".into(),
            AgentRunLabelKind::RoutingFallback,
            AgentRunState::confirmed_local(AgentRunStatus::Running),
        );
        projection.set_runtime_facts(
            AgentProjectionSource::LocalRuntime,
            astra_thin_client::SessionRunRuntimeFacts {
                background: Some(true),
                permission: Some(astra_thin_client::SessionRunPermissionFacts {
                    has_issues: true,
                    requests: 2,
                    approved: 1,
                    tools_blocked: 1,
                }),
                ..Default::default()
            },
        );
        projection.set_runtime_facts(
            AgentProjectionSource::DurableServer,
            astra_thin_client::SessionRunRuntimeFacts {
                offering_id: Some("offer-gpt-5".into()),
                model_name: Some("gpt-5".into()),
                ..Default::default()
            },
        );

        assert_eq!(projection.runtime_facts.background, Some(true));
        assert!(projection.runtime_facts.permission.is_some());
        assert_eq!(
            projection.runtime_facts.offering_id.as_deref(),
            Some("offer-gpt-5")
        );
        assert_eq!(
            projection.runtime_facts.model_name.as_deref(),
            Some("gpt-5")
        );
    }

    #[test]
    fn stale_poll_does_not_clear_pending_control_overlay() {
        let mut projection = AgentRunProjection::new(
            "agent".into(),
            "agent".into(),
            AgentRunLabelKind::RoutingFallback,
            AgentRunState::confirmed_server(AgentRunStatus::Running),
        );
        projection.available_actions = vec![astra_thin_client::SessionRunAction::Pause];
        assert!(
            projection
                .begin_control(astra_thin_client::SessionRunAction::Pause)
                .is_some()
        );
        assert_eq!(projection.state.status, AgentRunStatus::Pausing);

        assert!(!projection.set_state(AgentRunState::confirmed_server(AgentRunStatus::Running)));
        assert_eq!(projection.state.status, AgentRunStatus::Pausing);
        assert!(projection.pending_control.is_some());

        assert!(projection.set_state(AgentRunState::confirmed_server(AgentRunStatus::Paused)));
        assert_eq!(projection.state.status, AgentRunStatus::Paused);
        assert!(projection.pending_control.is_none());
    }

    #[test]
    fn rejected_late_terminal_event_cannot_corrupt_authoritative_detail() {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveTermination,
        };
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.reconcile_local_agent_snapshot(
            &local_agent_snapshot(vec![local_agent_info(
                "reviewer@authoritative",
                AgentStatus::Completed {
                    result: "verified result".into(),
                    finish_reason: Some("normal".into()),
                },
            )]),
            &[],
        );

        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "test-run".into(),
            agent_id: "reviewer@authoritative".into(),
            kind: AgentLiveEventKind::AgentTerminated {
                termination: AgentLiveTermination::Failed,
                duration_ms: 999,
                reason: Some("late stream failure".into()),
            },
        })));

        assert_eq!(
            widget.agent_run_state("reviewer@authoritative").unwrap(),
            AgentRunState::confirmed_local(AgentRunStatus::Completed)
        );
        let detail = widget.agent_run_cell("reviewer@authoritative").unwrap();
        assert_eq!(
            detail.status,
            crate::tui::history_cell::task::TaskStatus::Completed
        );
        assert_eq!(detail.output_summary.as_deref(), Some("verified result"));
        assert!(detail.error.is_none());
    }

    #[test]
    fn rejected_control_result_cannot_corrupt_authoritative_detail() {
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.reconcile_local_agent_snapshot(
            &local_agent_snapshot(vec![local_agent_info(
                "reviewer@control",
                AgentStatus::Completed {
                    result: "verified result".into(),
                    finish_reason: Some("normal".into()),
                },
            )]),
            &[],
        );
        widget.handle_event(AppEvent::wire(agent_control_completed(
            "get_result",
            "reviewer",
            "completed",
            999,
            Some(
                r#"{"status":"failed","agent_id":"reviewer@control","error":"late control failure"}"#,
            ),
            "late-result-tool",
            Some("reviewer@control"),
        )));

        assert_eq!(
            widget.agent_run_state("reviewer@control").unwrap(),
            AgentRunState::confirmed_local(AgentRunStatus::Completed)
        );
        let detail = widget.agent_run_cell("reviewer@control").unwrap();
        assert_eq!(
            detail.status,
            crate::tui::history_cell::task::TaskStatus::Completed
        );
        assert_eq!(detail.output_summary.as_deref(), Some("verified result"));
        assert!(detail.error.is_none());
    }

    #[test]
    fn reconciliation_detects_equal_length_result_changes() {
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        let first = local_agent_snapshot(vec![local_agent_info(
            "reviewer@repair",
            AgentStatus::Completed {
                result: "done".into(),
                finish_reason: Some("normal".into()),
            },
        )]);
        assert!(widget.reconcile_local_agent_snapshot(&first, &[]));

        let repaired = local_agent_snapshot(vec![local_agent_info(
            "reviewer@repair",
            AgentStatus::Completed {
                result: "over".into(),
                finish_reason: Some("normal".into()),
            },
        )]);
        assert!(widget.reconcile_local_agent_snapshot(&repaired, &[]));
        assert_eq!(
            widget
                .agent_run_cell("reviewer@repair")
                .unwrap()
                .output_summary
                .as_deref(),
            Some("over")
        );
    }

    #[test]
    fn local_waiting_state_remains_live_but_is_not_rendered_as_working() {
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.reconcile_local_agent_snapshot(
            &local_agent_snapshot(vec![local_agent_info(
                "reviewer@waiting",
                AgentStatus::Waiting {
                    reason: "needs input".into(),
                },
            )]),
            &[],
        );

        let state = widget.agent_run_state("reviewer@waiting").unwrap();
        assert_eq!(state.status, AgentRunStatus::Waiting);
        assert!(state.is_actionable_active());
        assert_eq!(
            widget.agent_run_cell("reviewer@waiting").unwrap().status,
            crate::tui::history_cell::task::TaskStatus::Waiting
        );
    }

    #[test]
    fn local_cancelled_reason_preserves_live_output() {
        use astra_turn_core::agent_live_event::{AgentLiveEvent, AgentLiveEventKind};
        use astra_turn_core::orchestration_types::AgentStatus;

        let mut widget = fresh();
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(AgentLiveEvent {
            run_id: "run-reviewer@local-cancel".into(),
            agent_id: "reviewer@local-cancel".into(),
            kind: AgentLiveEventKind::OutputDelta {
                model_item_id: Some("test-model-item".into()),
                text: "live finding".into(),
            },
        })));
        widget.reconcile_local_agent_snapshot(
            &local_agent_snapshot(vec![local_agent_info(
                "reviewer@local-cancel",
                AgentStatus::Cancelled {
                    by_user: true,
                    reason: "user stopped".into(),
                    partial_result: String::new(),
                },
            )]),
            &[],
        );

        let detail = widget
            .agent_run_cell("reviewer@local-cancel")
            .expect("cancelled local projection remains inspectable");
        assert_eq!(detail.status, TaskStatus::Cancelled);
        assert_eq!(
            detail.output_summary.as_deref(),
            Some("live finding\nuser stopped")
        );
    }

    #[test]
    fn typed_communication_updates_the_matching_agent_activity() {
        let mut widget = fresh();
        widget.agent_runs.ensure(
            "reviewer".into(),
            "Review patch".into(),
            AgentRunLabelKind::TaskDescription,
            AgentRunState::observed(AgentRunStatus::Running),
        );
        widget
            .agent_runs
            .get_mut("reviewer")
            .unwrap()
            .set_runtime_metadata(
                AgentProjectionSource::LiveStream,
                AgentRunKind::Agent,
                "run-review".into(),
                Some("run-root".into()),
                1,
                0,
            );

        let base = astra_turn_types::AgentCommunicationEvent {
            schema_version: astra_turn_types::AGENT_COMMUNICATION_SCHEMA_VERSION.into(),
            observed_by: astra_turn_types::AgentCommunicationParty {
                run_id: "run-review".into(),
                agent_id: "reviewer".into(),
            },
            direction: astra_turn_types::AgentCommunicationDirection::Sent,
            message_id: "msg-1".into(),
            from: astra_turn_types::AgentCommunicationParty {
                run_id: "run-review".into(),
                agent_id: "reviewer".into(),
            },
            to: astra_turn_types::AgentCommunicationTarget::Parent,
            payload_kind: astra_turn_types::AgentCommunicationPayloadKind::Progress,
            summary: Some("review started".into()),
            response_accepted: None,
            related_message_id: None,
            timestamp_ms: 42,
            correlation_id: None,
        };
        widget.handle_event(AppEvent::wire(WireEvent::AgentCommunication(base.clone())));
        widget.handle_event(AppEvent::wire(WireEvent::AgentCommunication(
            astra_turn_types::AgentCommunicationEvent {
                direction: astra_turn_types::AgentCommunicationDirection::Received,
                message_id: "msg-2".into(),
                ..base.clone()
            },
        )));
        widget.handle_event(AppEvent::wire(WireEvent::AgentLive(
            astra_turn_core::agent_live_event::AgentLiveEvent {
                run_id: "test-run".into(),
                agent_id: "reviewer".into(),
                kind: astra_turn_core::agent_live_event::AgentLiveEventKind::Signal(
                    astra_turn_core::agent_live_event::AgentLiveSignal::AgentCommunication(
                        astra_turn_types::AgentCommunicationEvent {
                            message_id: "msg-3".into(),
                            ..base
                        },
                    ),
                ),
            },
        )));

        let rows = widget.agent_workbench_snapshot();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].activity.messages_sent, 2);
        assert_eq!(rows[0].activity.messages_received, 1);
    }

    #[test]
    fn durable_local_journal_restores_completed_agent_as_inspectable_transcript() {
        let mut widget = fresh();
        let restored = crate::tui::local_agent_journal::LocalJournalAgentRun {
            agent_id: "reviewer@archive".into(),
            run_id: "run-archived-review".into(),
            parent_run_id: Some("root-run".into()),
            description: "Review the storage patch".into(),
            status: "completed".into(),
            duration_ms: 4_200,
            tool_calls: 7,
        };

        assert!(widget.reconcile_local_agent_journal_runs(&[restored]));

        let rows = widget.agent_workbench_snapshot();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state.status, AgentRunStatus::Completed);
        assert_eq!(rows[0].provenance, AgentProjectionSource::LocalJournal);
        assert_eq!(rows[0].run_id.as_deref(), Some("run-archived-review"));
        assert_eq!(
            rows[0].transcript_target,
            Some(crate::tui::agent_run_projection::AgentTranscriptTarget::LocalJournal)
        );
        assert_eq!(rows[0].activity.reported_tool_calls.unwrap_or(0), 7);
        assert_eq!(rows[0].elapsed_ms, 4_200);
    }

    #[test]
    fn terminal_journal_cancelled_status_stays_cancelled() {
        assert_eq!(
            restored_agent_run_status("cancelled"),
            Some(AgentRunStatus::Cancelled)
        );
    }

    #[test]
    fn terminal_working_set_preserves_active_runs_and_recent_lineage() {
        let mut registry = AgentRunRegistry::default();
        for (key, status, parent) in [
            ("parent", AgentRunStatus::Completed, None),
            ("evict", AgentRunStatus::Completed, None),
            ("child", AgentRunStatus::Completed, Some("run-parent")),
            ("latest", AgentRunStatus::Completed, None),
            ("active", AgentRunStatus::Running, None),
        ] {
            registry.ensure(
                key.to_string(),
                key.to_string(),
                AgentRunLabelKind::RoutingFallback,
                AgentRunState::observed(status),
            );
            registry.get_mut(key).unwrap().set_runtime_metadata(
                AgentProjectionSource::LiveStream,
                AgentRunKind::Agent,
                format!("run-{key}"),
                parent.map(str::to_string),
                u32::from(parent.is_some()),
                0,
            );
        }

        registry.prune_terminal_history(2);

        assert!(registry.contains_key("active"));
        assert!(registry.contains_key("child"));
        assert!(registry.contains_key("latest"));
        assert!(registry.contains_key("parent"));
        assert!(!registry.contains_key("evict"));
    }
}
