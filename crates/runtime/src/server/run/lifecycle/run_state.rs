//! Run status, state, and event-persistence helpers extracted from lifecycle.
//!
//! This module defines [`RunStatus`] (the state machine for an individual agentic
//! run) and [`RunState`] (per-run in-memory bookkeeping). The helper functions
//! classify persisted and streaming events, merge terminal events, and enforce
//! the active-run live-event budget.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use serde_json::{Map, Value, json};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_util::sync::CancellationToken;

use astra_core::{
    STATUS_CANCELLED, STATUS_COMPLETED, STATUS_DELEGATED, STATUS_FAILED, STATUS_PAUSED,
    STATUS_RUNNING, STATUS_WAITING,
};
use astra_runtime_env::CleanupReason as RuntimeCleanupReason;
use astra_services::runs::{
    DurableRunRecord, DurableRunStatusKind, durable_run_status_blocks_session,
    durable_run_status_kind,
};

use super::MAX_ACTIVE_RUN_LIVE_EVENTS;
use crate::server::run::engine::RunEngine;

pub const MAX_DURABLE_RUN_EVENT_BATCH_ROWS: usize = MAX_ACTIVE_RUN_LIVE_EVENTS;
pub const MAX_DURABLE_RUN_EVENT_BATCH_BYTES: usize = 2 * 1024 * 1024;
pub const MIN_DURABLE_RUN_EVENT_BATCH_ROWS: usize = 16;
pub const MIN_DURABLE_RUN_EVENT_BATCH_BYTES: usize = 64 * 1024;
const DURABLE_RUN_EVENT_COMPACTION_SUMMARY_BYTES_RESERVE: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableRunEventBatchBudget {
    pub row_budget: usize,
    pub byte_budget: usize,
}

impl Default for DurableRunEventBatchBudget {
    fn default() -> Self {
        Self {
            row_budget: MAX_DURABLE_RUN_EVENT_BATCH_ROWS,
            byte_budget: MAX_DURABLE_RUN_EVENT_BATCH_BYTES,
        }
    }
}

impl DurableRunEventBatchBudget {
    pub fn new(row_budget: usize, byte_budget: usize) -> Self {
        Self {
            row_budget: row_budget.max(MIN_DURABLE_RUN_EVENT_BATCH_ROWS),
            byte_budget: byte_budget.max(MIN_DURABLE_RUN_EVENT_BATCH_BYTES),
        }
    }
}

/// Status of a single agentic run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStatus {
    Running,
    Paused,
    Waiting,
    Completed,
    Delegated,
    Failed,
    Cancelled,
}

/// Explicit controls a client may request for a durable run.
///
/// This intentionally distinguishes user controls from every legal state
/// transition: for example, a waiting run can return to `Running` when its
/// required input arrives, but that is not a generic user-facing Resume
/// control.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunControlAction {
    Pause,
    Resume,
    Cancel,
}

impl RunStatus {
    #[cfg(test)]
    pub const ALL: [Self; 7] = [
        Self::Running,
        Self::Paused,
        Self::Waiting,
        Self::Completed,
        Self::Delegated,
        Self::Failed,
        Self::Cancelled,
    ];

    pub const TERMINAL: [Self; 4] = [
        Self::Completed,
        Self::Delegated,
        Self::Failed,
        Self::Cancelled,
    ];

    /// Legal state-machine edges for an agentic run.
    ///
    /// Terminal states intentionally have no outgoing edges. A paused run does
    /// not transition to `Completed` during loop finalization; the terminal
    /// completion is buffered and promoted only by an explicit resume path.
    pub const TRANSITION_EDGES: [(Self, Self); 13] = [
        (Self::Running, Self::Paused),
        (Self::Running, Self::Waiting),
        (Self::Running, Self::Completed),
        (Self::Running, Self::Delegated),
        (Self::Running, Self::Failed),
        (Self::Running, Self::Cancelled),
        (Self::Paused, Self::Running),
        (Self::Paused, Self::Waiting),
        (Self::Paused, Self::Failed),
        (Self::Paused, Self::Cancelled),
        (Self::Waiting, Self::Running),
        (Self::Waiting, Self::Failed),
        (Self::Waiting, Self::Cancelled),
    ];

    /// User-requestable transitions. This is the single source of truth for
    /// both server control admission and the controls published in a run-tree
    /// snapshot.
    const CONTROL_TRANSITIONS: [(RunControlAction, Self, Self); 5] = [
        (RunControlAction::Pause, Self::Running, Self::Paused),
        (RunControlAction::Resume, Self::Paused, Self::Running),
        (RunControlAction::Cancel, Self::Running, Self::Cancelled),
        (RunControlAction::Cancel, Self::Paused, Self::Cancelled),
        (RunControlAction::Cancel, Self::Waiting, Self::Cancelled),
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Running => STATUS_RUNNING,
            Self::Paused => STATUS_PAUSED,
            Self::Waiting => STATUS_WAITING,
            Self::Completed => STATUS_COMPLETED,
            Self::Delegated => STATUS_DELEGATED,
            Self::Failed => STATUS_FAILED,
            Self::Cancelled => STATUS_CANCELLED,
        }
    }

    pub fn from_durable_status(status: &str) -> Option<Self> {
        match durable_run_status_kind(status) {
            DurableRunStatusKind::Running => Some(Self::Running),
            DurableRunStatusKind::Paused => Some(Self::Paused),
            DurableRunStatusKind::Waiting => Some(Self::Waiting),
            DurableRunStatusKind::Completed => Some(Self::Completed),
            DurableRunStatusKind::Delegated => Some(Self::Delegated),
            DurableRunStatusKind::Failed => Some(Self::Failed),
            DurableRunStatusKind::Cancelled => Some(Self::Cancelled),
            DurableRunStatusKind::Other => None,
        }
    }

    pub fn is_resumable(&self) -> bool {
        matches!(self, Self::Paused | Self::Waiting)
    }

    pub fn is_terminal(&self) -> bool {
        Self::TERMINAL.contains(self)
    }

    pub fn blocks_session(&self, waiting_for: Option<&str>) -> bool {
        match self {
            Self::Running | Self::Waiting => true,
            Self::Paused => waiting_for.is_some(),
            Self::Completed | Self::Delegated | Self::Failed | Self::Cancelled => false,
        }
    }

    pub fn can_transition_to(&self, next: &RunStatus) -> bool {
        Self::TRANSITION_EDGES
            .iter()
            .any(|(from, to)| from == self && to == next)
    }

    /// Whether this durable state admits a user-requested control.
    pub fn can_apply_control_action(&self, action: RunControlAction) -> bool {
        Self::CONTROL_TRANSITIONS
            .iter()
            .any(|(candidate, from, _)| *candidate == action && from == self)
    }

    /// Nominal target state for a valid control. Completion requires the
    /// execution owner's terminal transaction, never a cached event.
    pub fn control_action_target(&self, action: RunControlAction) -> Option<Self> {
        Self::CONTROL_TRANSITIONS
            .iter()
            .find_map(|(candidate, from, target)| {
                (*candidate == action && from == self).then_some(*target)
            })
    }

    pub fn available_control_actions(&self) -> impl Iterator<Item = RunControlAction> + '_ {
        [
            RunControlAction::Pause,
            RunControlAction::Resume,
            RunControlAction::Cancel,
        ]
        .into_iter()
        .filter(|action| self.can_apply_control_action(*action))
    }

    /// Validate a status transition. Returns `Err` if the transition is illegal.
    pub fn try_transition(&self, next: &RunStatus) -> Result<(), String> {
        if self.can_transition_to(next) {
            Ok(())
        } else {
            Err(format!(
                "invalid run status transition: {:?} → {:?}",
                self, next
            ))
        }
    }
}

pub fn cleanup_reason_for_terminal_run_status(status: &RunStatus) -> Option<RuntimeCleanupReason> {
    match status {
        RunStatus::Completed => Some(RuntimeCleanupReason::Completed),
        RunStatus::Delegated => Some(RuntimeCleanupReason::Delegated),
        RunStatus::Failed => Some(RuntimeCleanupReason::Failed),
        RunStatus::Cancelled => Some(RuntimeCleanupReason::Cancelled),
        RunStatus::Running | RunStatus::Paused | RunStatus::Waiting => None,
    }
}

pub fn is_run_finished_event(event: &Value) -> bool {
    event.get("event_type").and_then(Value::as_str) == Some("run_finished")
}

pub fn user_intent_text_len(input: &Value) -> usize {
    input
        .get("content")
        .or_else(|| input.get("text"))
        .and_then(Value::as_str)
        .map(|text| text.chars().count())
        .unwrap_or(0)
}

/// Whether another live process can still observe a durable pause/resume
/// transition. A stored owner id without an unexpired lease is historical
/// metadata, not evidence that an executor exists.
pub fn durable_run_owner_lease_is_live(run: &DurableRunRecord) -> bool {
    durable_execution_fields_are_live(
        &run.status,
        run.waiting_for.as_deref(),
        run.owner_pod_id.as_deref(),
        run.owner_lease_expires_at.as_deref(),
    )
}

/// Match the Run-side admission fence, including a terminal Run whose
/// executor still owns a live lease. Admission remains authoritative.
pub(crate) fn durable_run_occupies_session(run: &DurableRunRecord) -> bool {
    durable_run_status_blocks_session(&run.status, run.waiting_for.as_deref())
        || owner_lease_fields_are_live(
            run.owner_pod_id.as_deref(),
            run.owner_lease_expires_at.as_deref(),
        )
}

fn durable_execution_fields_are_live(
    status: &str,
    waiting_for: Option<&str>,
    owner_pod_id: Option<&str>,
    owner_lease_expires_at: Option<&str>,
) -> bool {
    if !durable_run_status_blocks_session(status, waiting_for) {
        return false;
    }
    owner_lease_fields_are_live(owner_pod_id, owner_lease_expires_at)
}

pub(super) fn owner_lease_fields_are_live(
    owner_pod_id: Option<&str>,
    expires_at: Option<&str>,
) -> bool {
    if owner_pod_id.is_none_or(|owner| owner.trim().is_empty()) {
        return false;
    }
    let Some(expires_at) = expires_at else {
        return false;
    };
    let expires_at = chrono::DateTime::parse_from_rfc3339(expires_at)
        .map(|value| value.with_timezone(&chrono::Utc))
        .or_else(|_| {
            chrono::NaiveDateTime::parse_from_str(expires_at, "%Y-%m-%d %H:%M:%S%.f")
                .map(|value| value.and_utc())
        });
    expires_at.is_ok_and(|expires_at| expires_at > chrono::Utc::now())
}

pub fn should_preserve_manual_pause_on_completion(
    current_status: &RunStatus,
    waiting_for: Option<&str>,
    final_status: &RunStatus,
) -> bool {
    // A paused run without a wait reason is an interrupted/session-continuation
    // checkpoint, not a user-held pause. In particular, `/resume` may have
    // released its session slot while a former executor is still unwinding.
    // That late executor must not recreate a local blocking pause.
    *current_status == RunStatus::Paused
        && waiting_for.is_some()
        && *final_status == RunStatus::Completed
}

pub fn merge_run_finished_event_data(target: &mut Value, source: &Value) {
    let source_data = source
        .get("data")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let Some(target_obj) = target.as_object_mut() else {
        return;
    };
    let target_data = target_obj
        .entry("data".to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    let Some(target_data_obj) = target_data.as_object_mut() else {
        return;
    };
    for (key, value) in source_data {
        target_data_obj.insert(key, value);
    }
}

pub fn merge_cancelled_run_events(run: &mut RunState, mut finalized_events: Vec<Value>) {
    let terminal_event = finalized_events
        .last()
        .filter(|event| is_run_finished_event(event))
        .cloned();
    if terminal_event.is_some() {
        finalized_events.pop();
    }

    let insert_at = run
        .events
        .last()
        .filter(|event| is_run_finished_event(event))
        .map(|_| run.events.len().saturating_sub(1))
        .unwrap_or(run.events.len());
    run.events.splice(insert_at..insert_at, finalized_events);

    if let Some(terminal_event) = terminal_event {
        if let Some(existing_terminal) = run
            .events
            .last_mut()
            .filter(|event| is_run_finished_event(event))
        {
            merge_run_finished_event_data(existing_terminal, &terminal_event);
        } else {
            run.events.push(terminal_event);
        }
    }
}

pub fn durable_event_type(event: &Value) -> Option<&str> {
    event
        .get("event_type")
        .or_else(|| event.get("type"))
        .and_then(Value::as_str)
}

pub fn terminal_events_for_persistence(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .filter(|event| {
            matches!(
                durable_event_type(event),
                Some(
                    "text_done"
                        | "runtime.control.handoff.requested"
                        | "runtime.control.handoff.rejected"
                        | "run_error"
                        | "run_interrupted"
                        | "run_waiting"
                        | "run_finished"
                        // Keep reasoning/thinking completion markers, not raw
                        // chain-of-thought content or incremental deltas.
                        | "reasoning_done"
                        | "thinking_done"
                )
            )
        })
        .cloned()
        .map(|mut event| {
            if let Some(object) = event.as_object_mut() {
                object.remove(TOOL_TERMINAL_LIVE_EMITTED_FIELD);
            }
            event
        })
        .collect()
}

pub fn streaming_final_event_for_replay(event: &Value) -> bool {
    matches!(
        durable_event_type(event),
        Some("text_done" | "run_error" | "run_interrupted" | "run_waiting" | "run_finished")
    )
}

/// Process-local delivery watermark on retained copies only. It suppresses
/// duplicate attached-stream delivery, never authorizes execution or proves
/// durable effect settlement. Persisted and wire copies must be clean.
pub(crate) const TOOL_TERMINAL_LIVE_EMITTED_FIELD: &str = "_astra_tool_terminal_live_emitted";

pub fn tool_terminal_requires_live_repair(event: &Value) -> bool {
    durable_event_type(event) == Some("tool_call_end")
        && event
            .get(TOOL_TERMINAL_LIVE_EMITTED_FIELD)
            .and_then(Value::as_bool)
            != Some(true)
}

/// Events that must converge on an attached observer before the terminal run
/// markers close the stream.
///
/// Tool progress is delivered incrementally and may be coalesced when an
/// observer falls behind. A tool terminal is different from ordinary
/// progress: convergence repairs it unless the ordered fanout emitted it.
/// Replaying an already emitted terminal on the same
/// attached stream is not idempotence; it is a duplicate public event.
pub fn streaming_convergence_event_for_replay(event: &Value) -> bool {
    streaming_final_event_for_replay(event) || tool_terminal_requires_live_repair(event)
}

pub fn streaming_event_for_persistence(event: &Value) -> bool {
    streaming_final_event_for_replay(event) || live_delta_event_for_persistence(event)
}

fn durable_agent_communication(event: &Value) -> bool {
    event
        .get("data")
        .unwrap_or(event)
        .get("payload_kind")
        .cloned()
        .and_then(|kind| {
            serde_json::from_value::<astra_turn_types::AgentCommunicationPayloadKind>(kind).ok()
        })
        .is_some_and(astra_turn_types::AgentCommunicationPayloadKind::is_durable)
}

pub(super) fn durable_replay_boundary_event(event: &Value) -> bool {
    if durable_event_type(event) == Some("agent_communication") {
        return durable_agent_communication(event);
    }
    matches!(
        durable_event_type(event),
        Some(
            "tool_call"
                | "tool_call_start"
                | "tool_call_end"
                | "tool_result"
                | "run_blocked"
                | "workspace_bound"
                | "executor_bound"
                | "executor_status_changed"
                | "work_task_board_update"
                | "explain_analyze"
                | "tool_routing_decision"
                | "tool_transport_started"
                | "tool_transport_completed"
                | "tool_transport_failed"
                | "approval_request"
                | "approval_required"
                | "approval_batch_required"
                | "ask_user_prompted"
                | "user_prompt_required"
                | "provider_interaction_required"
                | "provider_interaction_resolved"
                | "user_input"
                | "user_intent"
                | "compaction"
                | "agent_communication"
                | "agent_delegated"
                | "agent_spawned"
                | "agent_completed"
                | "agent_failed"
                | "agent_waiting"
                | "agent_cancelled"
                | "agent_interrupted"
                // Keep completion markers as replay boundaries. Raw
                // reasoning_message_content remains live-only.
                | "reasoning_done"
                | "thinking_done"
        )
    )
}

pub fn durable_run_event_estimated_bytes(event: &Value) -> usize {
    serde_json::to_vec(event)
        .map(|bytes| bytes.len())
        .unwrap_or_else(|_| event.to_string().len())
}

fn retain_budgeted_events(
    events: &[Value],
    event_bytes: &[usize],
    keep: &mut [bool],
    row_budget: usize,
    byte_budget: usize,
    retained_rows: &mut usize,
    retained_bytes: &mut usize,
    predicate: impl Fn(&Value) -> bool,
) {
    for idx in (0..events.len()).rev() {
        if keep[idx] || !predicate(&events[idx]) {
            continue;
        }
        if *retained_rows >= row_budget {
            continue;
        }
        let bytes = event_bytes[idx];
        if retained_bytes.saturating_add(bytes) > byte_budget {
            continue;
        }
        keep[idx] = true;
        *retained_rows += 1;
        *retained_bytes += bytes;
    }
}

pub fn enforce_durable_run_event_batch_budget(events: Vec<Value>) -> Vec<Value> {
    enforce_durable_run_event_batch_budget_with_budget(
        events,
        DurableRunEventBatchBudget::default(),
        |_, summary| summary,
    )
}

pub fn enforce_durable_run_event_batch_budget_with_budget(
    events: Vec<Value>,
    budget: DurableRunEventBatchBudget,
    map_compaction: impl FnOnce(&[Value], Value) -> Value,
) -> Vec<Value> {
    let budget = DurableRunEventBatchBudget::new(budget.row_budget, budget.byte_budget);
    if events.is_empty() {
        return events;
    }

    let event_bytes: Vec<usize> = events
        .iter()
        .map(durable_run_event_estimated_bytes)
        .collect();
    let original_bytes = event_bytes.iter().sum::<usize>();
    if events.len() <= budget.row_budget && original_bytes <= budget.byte_budget {
        return events;
    }

    let critical_events: Vec<bool> = events
        .iter()
        .map(|event| {
            streaming_final_event_for_replay(event)
                || (durable_event_type(event) == Some("agent_communication")
                    && durable_agent_communication(event))
                || matches!(
                    durable_event_type(event),
                    Some("tool_call_end" | "stream_gap")
                )
        })
        .collect();
    let critical_count = critical_events.iter().filter(|keep| **keep).count();
    let critical_bytes = event_bytes
        .iter()
        .zip(critical_events.iter())
        .filter_map(|(bytes, critical)| critical.then_some(*bytes))
        .sum::<usize>();

    let max_noncritical_rows = budget
        .row_budget
        .saturating_sub(critical_count)
        .saturating_sub(1);
    let max_noncritical_bytes = budget
        .byte_budget
        .saturating_sub(critical_bytes)
        .saturating_sub(DURABLE_RUN_EVENT_COMPACTION_SUMMARY_BYTES_RESERVE);

    let mut keep = critical_events;
    let mut kept_noncritical_rows = 0usize;
    let mut kept_noncritical_bytes = 0usize;
    retain_budgeted_events(
        &events,
        &event_bytes,
        &mut keep,
        max_noncritical_rows,
        max_noncritical_bytes,
        &mut kept_noncritical_rows,
        &mut kept_noncritical_bytes,
        durable_replay_boundary_event,
    );
    retain_budgeted_events(
        &events,
        &event_bytes,
        &mut keep,
        max_noncritical_rows,
        max_noncritical_bytes,
        &mut kept_noncritical_rows,
        &mut kept_noncritical_bytes,
        |_| true,
    );

    let dropped_count = keep.iter().filter(|keep| !**keep).count();
    if dropped_count == 0 {
        return events;
    }
    let dropped_bytes = event_bytes
        .iter()
        .zip(keep.iter())
        .filter_map(|(bytes, keep)| (!*keep).then_some(*bytes))
        .sum::<usize>();
    let summary = json!({
        "event_type": "durable_events_compacted",
        "data": {
            "reason": "durable_run_event_batch_budget_exceeded",
            "original_events": events.len(),
            "retained_events": events.len() - dropped_count,
            "dropped_events": dropped_count,
            "original_bytes_estimate": original_bytes,
            "dropped_bytes_estimate": dropped_bytes,
            "row_budget": budget.row_budget,
            "byte_budget": budget.byte_budget
        }
    });

    let summary = map_compaction(&events, summary);
    let mut out = Vec::with_capacity(events.len() - dropped_count + 1);
    let mut summary_inserted = false;
    for (idx, event) in events.into_iter().enumerate() {
        if keep[idx] {
            out.push(event);
        } else if !summary_inserted {
            out.push(summary.clone());
            summary_inserted = true;
        }
    }
    if !summary_inserted {
        out.push(summary);
    }
    out
}

pub fn live_delta_event_for_persistence(event: &Value) -> bool {
    let Some(event_type) = durable_event_type(event) else {
        return false;
    };
    if event_type == "run_blocked" {
        return true;
    }
    if event_type == "agent_live_event" {
        return !matches!(
            event.get("event_kind").and_then(Value::as_str),
            Some("output_delta" | "thinking_delta")
        );
    }
    if event_type == "agent_communication" {
        return durable_agent_communication(event);
    }
    matches!(
        event_type,
        // Reasoning/thinking deltas and raw reasoning_message_content are
        // live transport only; durable replay keeps completion markers.
        "reasoning_done"
            | "thinking_done"
            | "runtime.control.handoff.requested"
            | "runtime.control.handoff.rejected"
            | "workspace_bound"
            | "executor_bound"
            | "executor_status_changed"
            // The task board is a versioned lifecycle projection, not an
            // ephemeral rendering hint. Persist it on the ordered live lane
            // so an attached client, reconnect, or another observer sees the
            // same canonical Work state.
            | "work_task_board_update"
            | "explain_analyze"
            | "compaction"
            | "agent_delegated"
            | "agent_spawned"
            | "agent_completed"
            | "agent_failed"
            | "agent_waiting"
            | "agent_cancelled"
            | "agent_interrupted"
    )
}

pub fn push_active_run_live_event(run: &mut RunState, event: Value) {
    // Keep bounded presentation for same-process reconnects. Cold observers
    // use the canonical invocation outcome; tool presentation frames are not
    // durable replay promises.
    fn retained(event: &Value) -> bool {
        live_delta_event_for_persistence(event)
            || durable_event_type(event) == Some("tool_call_end")
    }
    if let Some(text) = run.live_text.as_mut()
        && event.get("type").and_then(Value::as_str) == Some("text_delta")
        && event
            .get("run_id")
            .and_then(Value::as_str)
            .is_none_or(|id| id == run.run_id)
        && event.get("parent_tool_use_id").is_none_or(Value::is_null)
        && let Some(content) = event.get("content").and_then(Value::as_str)
    {
        text.append(event.get("model_item_id").and_then(Value::as_str), content);
    }
    if !retained(&event) {
        return;
    }
    run.events.push(event);
    while run.events.iter().filter(|event| retained(event)).count() > MAX_ACTIVE_RUN_LIVE_EVENTS {
        let Some(oldest_live_event) = run.events.iter().position(retained) else {
            break;
        };
        run.events.remove(oldest_live_event);
    }
}

/// Display preview retained on the owner pod. The canonical answer is stored
/// with the durable terminal. Streaming tokens never go through SQL.
#[derive(Default)]
pub struct LiveRunText {
    prefix: String,
    model_item_id: Option<String>,
    revision: u64,
    truncated: bool,
}

impl LiveRunText {
    fn append(&mut self, model_item_id: Option<&str>, text: &str) {
        const MAX_BYTES: usize = 128 * 1024;
        if let Some(id) = model_item_id
            && self.model_item_id.as_deref() != Some(id)
        {
            if self.model_item_id.is_some() {
                self.prefix.clear();
                self.truncated = false;
            }
            self.model_item_id = Some(id.to_owned());
            self.revision = self.revision.wrapping_add(1);
        }
        if self.truncated {
            return;
        }
        let count = text.floor_char_boundary(MAX_BYTES - self.prefix.len());
        self.prefix.push_str(&text[..count]);
        self.truncated = count < text.len();
    }

    /// Replace a newly observed item once, then send only its unsent suffix.
    pub(super) fn update(&self, run_id: &str, cursor: &mut Option<(u64, usize)>) -> Option<Value> {
        let replace = cursor.is_none_or(|(revision, offset)| {
            revision != self.revision || !self.prefix.is_char_boundary(offset)
        });
        let offset = if replace { 0 } else { cursor.as_ref()?.1 };
        if self.prefix.len() == offset && (!replace || cursor.is_none()) {
            return None;
        }
        let text = &self.prefix[offset..];
        *cursor = Some((self.revision, self.prefix.len()));
        Some(if replace {
            json!({"type":"text_snapshot", "run_id":run_id,
                "model_item_id":self.model_item_id, "text":text})
        } else {
            json!({"type":"text_delta", "run_id":run_id,
                "model_item_id":self.model_item_id, "content":text})
        })
    }
}

/// Per-run state held in the lifecycle service.
pub struct RunState {
    pub run_id: String,
    pub user_id: String,
    pub session_id: String,
    pub status: RunStatus,
    pub events: Vec<Value>,
    pub cancel_flag: Arc<AtomicBool>,
    pub pause_flag: Arc<AtomicBool>,
    /// Cancelled together with `cancel_flag` on `cancel_run` for low-latency LLM abort.
    pub llm_cancel_token: Arc<CancellationToken>,
    /// Process-local wake hint for newly committed current-run guidance.
    pub input_wake: watch::Sender<i64>,
    /// Advisory notification for a committed user-intent source event.
    pub guidance_wake: watch::Sender<i64>,
    /// Live fanout for clients that reattach to an active run after navigating away.
    pub live_tx: Option<broadcast::Sender<Value>>,
    pub live_text: Option<LiveRunText>,
    /// Weak reference to the original POST stream's delivery lane.
    ///
    /// Durable terminal control facts use this lane after their storage CAS has
    /// committed. Keeping this weak is important: process-local control must not
    /// keep an otherwise completed HTTP stream or its fanout task alive.
    pub attached_event_tx: Option<mpsc::WeakSender<Value>>,
    pub waiting_for: Option<String>,
    /// The execution task and its canonical terminal attempt are still alive.
    /// This remains true through settlement; durable status alone never proves
    /// that a process-local executor survived.
    pub execution_live: bool,
}

impl RunState {
    /// Retire process-local execution state after settlement.
    ///
    /// Only an owner-fenced durable terminal commit may replace the cached
    /// status and clear its wait fanout. A superseded or uncommitted attempt
    /// must preserve the local waiting projection for the current owner.
    pub fn settle_execution_projection(&mut self, committed_terminal: Option<RunStatus>) {
        self.execution_live = false;
        if let Some(status) = committed_terminal.filter(RunStatus::is_terminal) {
            self.status = status;
            self.waiting_for = None;
            self.live_tx = None;
            self.live_text = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn waiting_run_state() -> RunState {
        let (input_wake, _) = watch::channel(-1);
        let (guidance_wake, _) = watch::channel(-1);
        let (live_tx, _) = broadcast::channel(1);
        RunState {
            run_id: "waiting-run".into(),
            user_id: "user-1".into(),
            session_id: "session-1".into(),
            status: RunStatus::Waiting,
            events: Vec::new(),
            cancel_flag: Arc::new(AtomicBool::new(false)),
            pause_flag: Arc::new(AtomicBool::new(false)),
            llm_cancel_token: Arc::new(CancellationToken::new()),
            input_wake,
            guidance_wake,
            live_tx: Some(live_tx),
            live_text: None,
            attached_event_tx: None,
            waiting_for: Some("ask_user".into()),
            execution_live: true,
        }
    }

    #[test]
    fn live_chat_preview_tracks_model_items_and_sends_only_new_text() {
        let mut run = waiting_run_state();
        run.live_text = Some(LiveRunText::default());
        let mut fast = None;
        let mut slow = None;
        let mut transferred = 0;
        for chunk in 0..128 {
            push_active_run_live_event(
                &mut run,
                json!({
                    "type":"text_delta", "run_id":"waiting-run", "model_item_id":"A",
                    "content":"x".repeat(1024),
                }),
            );
            let text = run.live_text.as_ref().unwrap();
            let update = text.update("waiting-run", &mut fast).unwrap();
            let field = if chunk == 0 { "text" } else { "content" };
            assert_eq!(
                update["type"],
                if chunk == 0 {
                    "text_snapshot"
                } else {
                    "text_delta"
                }
            );
            assert_eq!(update["model_item_id"], "A");
            transferred += update[field].as_str().unwrap().len();
            if chunk == 31 {
                assert_eq!(
                    text.update("waiting-run", &mut slow).unwrap()["text"]
                        .as_str()
                        .unwrap()
                        .len(),
                    32 * 1024
                );
            }
        }
        assert_eq!(transferred, 128 * 1024);
        let text = run.live_text.as_ref().unwrap();
        assert_eq!(
            text.update("waiting-run", &mut slow).unwrap()["content"]
                .as_str()
                .unwrap()
                .len(),
            96 * 1024
        );
        assert!(text.update("waiting-run", &mut fast).is_none());

        // Truncation never splits UTF-8 and does not prevent the next item
        // from using the buffer again.
        push_active_run_live_event(
            &mut run,
            json!({
                "type":"text_delta", "run_id":"waiting-run", "model_item_id":"A", "content":"中",
            }),
        );
        assert!(
            run.live_text
                .as_ref()
                .unwrap()
                .update("waiting-run", &mut fast)
                .is_none()
        );

        for event in [
            json!({"type":"text_delta", "run_id":"other-run", "model_item_id":"B", "content":"foreign"}),
            json!({"type":"text_delta", "run_id":"waiting-run", "parent_tool_use_id":"child", "model_item_id":"B", "content":"child"}),
        ] {
            push_active_run_live_event(&mut run, event);
        }
        assert!(
            run.live_text
                .as_ref()
                .unwrap()
                .update("waiting-run", &mut fast)
                .is_none()
        );

        // A new message gets its own full budget, even when an observer
        // missed an intervening item with the same eventual identity.
        for (id, content) in [("B", "中"), ("A", "new answer")] {
            push_active_run_live_event(
                &mut run,
                json!({
                    "type":"text_delta", "run_id":"waiting-run", "model_item_id":id, "content":content,
                }),
            );
        }
        let text = run.live_text.as_ref().unwrap();
        let replacement = text.update("waiting-run", &mut fast).unwrap();
        assert_eq!(replacement["type"], "text_snapshot");
        assert_eq!(replacement["model_item_id"], "A");
        assert_eq!(replacement["text"], "new answer");
        assert_eq!(text.update("waiting-run", &mut slow).unwrap(), replacement);

        push_active_run_live_event(
            &mut run,
            json!({
                "type":"text_delta", "run_id":"waiting-run", "model_item_id":"A", "content":" ✓",
            }),
        );
        assert_eq!(
            run.live_text
                .as_ref()
                .unwrap()
                .update("waiting-run", &mut fast)
                .unwrap()["content"],
            " ✓"
        );

        // A replaced local owner can have a shorter buffer than an old
        // observer's cursor. Restart with a snapshot instead of slicing it.
        let mut replacement_owner = LiveRunText::default();
        replacement_owner.append(Some("A"), "中");
        let replacement = replacement_owner.update("waiting-run", &mut fast).unwrap();
        assert_eq!(replacement["type"], "text_snapshot");
        assert_eq!(replacement["text"], "中");
    }

    #[test]
    fn owner_committed_terminal_retires_waiting_local_projection() {
        let mut run = waiting_run_state();

        run.settle_execution_projection(Some(RunStatus::Completed));

        assert_eq!(run.status, RunStatus::Completed);
        assert_eq!(run.waiting_for, None);
        assert!(run.live_tx.is_none());
        assert!(!run.execution_live);
        assert!(!run.status.blocks_session(run.waiting_for.as_deref()));
    }

    #[test]
    fn missing_or_nonterminal_commit_keeps_waiting_projection_blocking() {
        for committed in [None, Some(RunStatus::Running)] {
            let mut run = waiting_run_state();

            run.settle_execution_projection(committed);

            assert_eq!(run.status, RunStatus::Waiting);
            assert_eq!(run.waiting_for.as_deref(), Some("ask_user"));
            assert!(run.live_tx.is_some());
            assert!(!run.execution_live);
            assert!(run.status.blocks_session(run.waiting_for.as_deref()));
        }
    }

    #[test]
    fn durable_execution_liveness_requires_blocking_state_and_live_owner_lease() {
        let future = (chrono::Utc::now() + chrono::Duration::minutes(2)).to_rfc3339();
        let expired = (chrono::Utc::now() - chrono::Duration::minutes(2))
            .naive_utc()
            .format("%Y-%m-%d %H:%M:%S%.f")
            .to_string();

        assert!(owner_lease_fields_are_live(Some("pod-a"), Some(&future)));
        assert!(!owner_lease_fields_are_live(None, Some(&future)));
        assert!(!owner_lease_fields_are_live(Some(" "), Some(&future)));
        assert!(!owner_lease_fields_are_live(Some("pod-a"), None));
        assert!(!owner_lease_fields_are_live(
            Some("pod-a"),
            Some("not-a-timestamp")
        ));
        assert!(!owner_lease_fields_are_live(Some("pod-a"), Some(&expired)));

        assert!(durable_execution_fields_are_live(
            STATUS_RUNNING,
            None,
            Some("pod-a"),
            Some(&future)
        ));
        assert!(durable_execution_fields_are_live(
            STATUS_PAUSED,
            Some("user_resume"),
            Some("pod-a"),
            Some(&future)
        ));
        assert!(!durable_execution_fields_are_live(
            STATUS_PAUSED,
            None,
            Some("pod-a"),
            Some(&future)
        ));
        assert!(!durable_execution_fields_are_live(
            STATUS_COMPLETED,
            None,
            Some("pod-a"),
            Some(&future)
        ));
    }

    #[test]
    fn run_status_transition_matrix_is_exhaustive() {
        for from in RunStatus::ALL {
            for to in RunStatus::ALL {
                let expected = RunStatus::TRANSITION_EDGES
                    .iter()
                    .any(|(edge_from, edge_to)| *edge_from == from && *edge_to == to);
                assert_eq!(
                    from.can_transition_to(&to),
                    expected,
                    "can_transition_to mismatch for {from:?} -> {to:?}"
                );
                assert_eq!(
                    from.try_transition(&to).is_ok(),
                    expected,
                    "try_transition mismatch for {from:?} -> {to:?}"
                );
            }
        }
    }

    #[test]
    fn user_controls_are_derived_from_their_legal_transitions() {
        let cases = [
            (
                RunStatus::Running,
                vec![RunControlAction::Pause, RunControlAction::Cancel],
            ),
            (RunStatus::Waiting, vec![RunControlAction::Cancel]),
            (
                RunStatus::Paused,
                vec![RunControlAction::Resume, RunControlAction::Cancel],
            ),
            (RunStatus::Completed, vec![]),
            (RunStatus::Failed, vec![]),
            (RunStatus::Cancelled, vec![]),
        ];

        for (status, expected_actions) in cases {
            let actual_actions = status.available_control_actions().collect::<Vec<_>>();
            assert_eq!(actual_actions, expected_actions, "controls for {status:?}");
            for action in actual_actions {
                let target = status
                    .control_action_target(action)
                    .expect("published control has a target state");
                assert!(
                    status.can_transition_to(&target),
                    "control {action:?} must follow a legal transition: {status:?} -> {target:?}"
                );
            }
        }
    }

    #[test]
    fn terminal_run_statuses_have_no_outgoing_edges() {
        for from in RunStatus::TERMINAL {
            assert!(from.is_terminal(), "{from:?} must be terminal");
            for to in RunStatus::ALL {
                assert!(
                    !from.can_transition_to(&to),
                    "terminal state {from:?} must not transition to {to:?}"
                );
            }
        }
    }

    #[test]
    fn run_status_transition_matrix_has_no_duplicate_edges() {
        for (idx, edge) in RunStatus::TRANSITION_EDGES.iter().enumerate() {
            assert!(
                RunStatus::ALL.contains(&edge.0),
                "edge {idx} has unknown source {:?}",
                edge.0
            );
            assert!(
                RunStatus::ALL.contains(&edge.1),
                "edge {idx} has unknown target {:?}",
                edge.1
            );
            let duplicates = RunStatus::TRANSITION_EDGES
                .iter()
                .filter(|candidate| *candidate == edge)
                .count();
            assert_eq!(duplicates, 1, "duplicate transition edge {edge:?}");
        }
    }

    #[test]
    fn durable_run_event_batch_budget_compacts_old_semantic_rows() {
        let mut events: Vec<Value> = (0..(MAX_DURABLE_RUN_EVENT_BATCH_ROWS + 10))
            .map(|idx| json!({"type": "agent_progress", "seq": idx}))
            .collect();
        events.push(json!({"event_type": "text_done", "data": {"full_text": "answer"}}));
        events.push(json!({"event_type": "run_finished", "data": {"prompt_tokens": 1}}));

        let budgeted = enforce_durable_run_event_batch_budget_with_budget(
            events,
            DurableRunEventBatchBudget::default(),
            |_, summary| summary,
        );

        assert_eq!(budgeted.len(), MAX_DURABLE_RUN_EVENT_BATCH_ROWS);
        assert_eq!(
            durable_event_type(&budgeted[0]),
            Some("durable_events_compacted")
        );
        assert_eq!(budgeted[0]["data"]["dropped_events"], json!(13));
        assert_eq!(
            durable_event_type(&budgeted[budgeted.len() - 2]),
            Some("text_done")
        );
        assert_eq!(
            durable_event_type(&budgeted[budgeted.len() - 1]),
            Some("run_finished")
        );
    }

    #[test]
    fn durable_run_event_batch_budget_prioritizes_replay_boundaries_over_progress() {
        let mut events = vec![
            json!({"type": "tool_call", "tool_call": {"id": "call-1", "name": "bash"}}),
            json!({"type": "tool_call_end", "call_id": "call-1", "result": "ok"}),
        ];
        events.extend(
            (0..(MAX_DURABLE_RUN_EVENT_BATCH_ROWS + 20))
                .map(|idx| json!({"type": "agent_progress", "seq": idx})),
        );
        events.push(json!({"event_type": "text_done", "data": {"full_text": "answer"}}));
        events.push(json!({"event_type": "run_finished", "data": {"prompt_tokens": 1}}));

        let budgeted = enforce_durable_run_event_batch_budget_with_budget(
            events,
            DurableRunEventBatchBudget::default(),
            |_, summary| summary,
        );

        assert_eq!(budgeted.len(), MAX_DURABLE_RUN_EVENT_BATCH_ROWS);
        assert!(
            budgeted
                .iter()
                .any(|event| durable_event_type(event) == Some("durable_events_compacted"))
        );
        assert!(
            budgeted
                .iter()
                .any(|event| durable_event_type(event) == Some("tool_call"))
        );
        assert!(
            budgeted
                .iter()
                .any(|event| durable_event_type(event) == Some("tool_call_end"))
        );
        assert_eq!(
            durable_event_type(&budgeted[budgeted.len() - 2]),
            Some("text_done")
        );
        assert_eq!(
            durable_event_type(&budgeted[budgeted.len() - 1]),
            Some("run_finished")
        );
        let retained_progress = budgeted
            .iter()
            .filter(|event| durable_event_type(event) == Some("agent_progress"))
            .count();
        assert!(retained_progress < MAX_DURABLE_RUN_EVENT_BATCH_ROWS);
    }

    #[test]
    fn durable_run_event_batch_budget_never_compacts_tool_terminals_or_messages() {
        let terminal_count = 40;
        let mut events = (0..terminal_count)
            .map(|idx| json!({"type": "tool_call_end", "call_id": format!("call-{idx}")}))
            .collect::<Vec<_>>();
        let messages = [
            json!({"type":"agent_communication", "payload_kind":"request"}),
            json!({"event_type":"agent_communication", "data":{"payload_kind":"response"}}),
        ];
        events.extend(messages.iter().cloned());
        events.push(json!({"type":"agent_communication", "payload_kind":"progress"}));
        events.extend((0..40).map(|idx| json!({"type": "agent_progress", "seq": idx})));
        events.push(json!({"event_type": "run_finished", "data": {"prompt_tokens": 1}}));

        let budgeted = enforce_durable_run_event_batch_budget_with_budget(
            events,
            DurableRunEventBatchBudget::new(16, MAX_DURABLE_RUN_EVENT_BATCH_BYTES),
            |_, summary| summary,
        );

        assert_eq!(
            budgeted
                .iter()
                .filter(|event| durable_event_type(event) == Some("tool_call_end"))
                .count(),
            terminal_count,
            "authoritative tool outcomes may exceed the advisory compaction budget but may never disappear"
        );
        assert!(
            budgeted
                .iter()
                .any(|event| durable_event_type(event) == Some("run_finished"))
        );
        assert!(messages.iter().all(|message| budgeted.contains(message)));
        assert_eq!(
            budgeted
                .iter()
                .filter(|event| durable_event_type(event) == Some("agent_communication"))
                .count(),
            messages.len(),
            "transient progress must not consume the protected message budget"
        );
        let terminals = budgeted
            .into_iter()
            .filter(|event| durable_event_type(event) == Some("tool_call_end"))
            .collect::<Vec<_>>();
        for count in [1, terminal_count] {
            let retained = enforce_durable_run_event_batch_budget_with_budget(
                terminals.iter().take(count).cloned().collect(),
                DurableRunEventBatchBudget::new(16, MIN_DURABLE_RUN_EVENT_BATCH_BYTES),
                |_, _| panic!("no dropped facts means no compaction work"),
            );
            assert_eq!(retained.len(), count);
        }
    }

    #[test]
    fn durable_run_event_batch_budget_compacts_oversized_noncritical_bytes() {
        let huge_payload = "x".repeat(MAX_DURABLE_RUN_EVENT_BATCH_BYTES);
        let events = vec![
            json!({"type": "agent_progress", "payload": huge_payload}),
            json!({"event_type": "text_done", "data": {"full_text": "answer"}}),
            json!({"event_type": "run_finished", "data": {"prompt_tokens": 1}}),
        ];

        let budgeted = enforce_durable_run_event_batch_budget_with_budget(
            events,
            DurableRunEventBatchBudget::default(),
            |_, summary| summary,
        );

        assert_eq!(budgeted.len(), 3);
        assert_eq!(
            durable_event_type(&budgeted[0]),
            Some("durable_events_compacted")
        );
        assert_eq!(budgeted[0]["data"]["dropped_events"], json!(1));
        assert_eq!(durable_event_type(&budgeted[1]), Some("text_done"));
        assert_eq!(durable_event_type(&budgeted[2]), Some("run_finished"));
        let total_bytes = budgeted
            .iter()
            .map(durable_run_event_estimated_bytes)
            .sum::<usize>();
        assert!(total_bytes < MAX_DURABLE_RUN_EVENT_BATCH_BYTES);
    }

    #[test]
    fn durable_run_event_batch_budget_accepts_custom_row_budget() {
        let row_budget = 32;
        let mut events: Vec<Value> = (0..(row_budget + 10))
            .map(|idx| json!({"type": "agent_progress", "seq": idx}))
            .collect();
        events.push(json!({"event_type": "text_done", "data": {"full_text": "answer"}}));
        events.push(json!({"event_type": "run_finished", "data": {"prompt_tokens": 1}}));

        let budgeted = enforce_durable_run_event_batch_budget_with_budget(
            events,
            DurableRunEventBatchBudget::new(row_budget, MAX_DURABLE_RUN_EVENT_BATCH_BYTES),
            |_, summary| summary,
        );

        assert_eq!(budgeted.len(), row_budget);
        assert_eq!(
            durable_event_type(&budgeted[0]),
            Some("durable_events_compacted")
        );
        assert_eq!(budgeted[0]["data"]["row_budget"], json!(row_budget));
        assert_eq!(
            durable_event_type(&budgeted[budgeted.len() - 2]),
            Some("text_done")
        );
        assert_eq!(
            durable_event_type(&budgeted[budgeted.len() - 1]),
            Some("run_finished")
        );
    }

    #[test]
    fn llm_round_completed_is_excluded_from_client_sse_and_hot_run_event_sql() {
        let round_event = json!({
            "type": "llm_round_completed",
            "round": 3,
            "attempt": 0,
            "model": "gpt-4o",
            "purpose": "primary_agent",
            "status": "succeeded",
            "duration_ms": 420,
            "input_tokens": 12000,
            "output_tokens": 350,
            "tool_names": ["read_file", "grep"],
        });
        assert!(
            !live_delta_event_for_persistence(&round_event),
            "per-round telemetry must not add a per-round agent_run_events SQL transaction (run-level llm_rounds lives in durable terminal accounting and per-round records live in the step journal)"
        );
        let projected = astra_services::runs::transform_run_event_for_client(round_event);
        assert!(
            projected.is_null(),
            "internal per-round telemetry must not alter public client SSE streams: {projected}"
        );
    }
}
