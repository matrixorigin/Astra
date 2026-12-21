//! Pure accounting model for sub-agent fanout groups.
//!
//! The runtime may still execute `agent(action='spawn')` as separate tool
//! calls, but user intent is a group with a fixed target count and slots. This
//! module keeps that invariant explicit so retries, failed spawns, user
//! cancellations, and budget cancellations do not inflate or blur the group.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::SystemTime;

use astra_core::work_unit::{
    WorkUnitObservation, WorkUnitObservationMode, WorkUnitStatus, WorkUnitWakePolicy,
};

/// Leave room for the durable cancellation-event idempotency-key prefix in
/// `agent_run_events.idempotency_key` (VARCHAR(128)).
pub const MAX_FANOUT_GROUP_ID_BYTES: usize = 96;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentFanoutSlotIdentity {
    pub group_id: String,
    pub target_count: usize,
    pub slot_index: usize,
    pub slot_id: Option<String>,
}

impl AgentFanoutSlotIdentity {
    pub fn new(
        group_id: impl Into<String>,
        target_count: usize,
        slot_index: usize,
        slot_id: Option<String>,
    ) -> Result<Self, String> {
        let group_id = group_id.into();
        let group_id = group_id.trim();
        if group_id.is_empty() {
            return Err("fanout metadata requires non-empty fanout_group_id".to_string());
        }
        if group_id.len() > MAX_FANOUT_GROUP_ID_BYTES {
            return Err(format!(
                "fanout_group_id exceeds the {}-byte limit",
                MAX_FANOUT_GROUP_ID_BYTES
            ));
        }
        if target_count == 0 {
            return Err(format!(
                "fanout group '{group_id}' requires fanout_target_count >= 1"
            ));
        }
        if target_count > astra_tools::agent_tool_contract::AGENT_FANOUT_MAX_TARGET_COUNT as usize {
            return Err(format!(
                "fanout group '{group_id}' target_count {target_count} exceeds maximum of {}",
                astra_tools::agent_tool_contract::AGENT_FANOUT_MAX_TARGET_COUNT
            ));
        }
        if slot_index >= target_count {
            return Err(format!(
                "fanout slot_index {slot_index} is outside target_count {target_count}"
            ));
        }
        let slot_id = match slot_id {
            Some(slot_id) => {
                let slot_id = slot_id.trim();
                if slot_id.is_empty() {
                    return Err("fanout metadata requires non-empty fanout_slot_id".to_string());
                }
                Some(slot_id.to_string())
            }
            None => None,
        };
        Ok(Self {
            group_id: group_id.to_string(),
            target_count,
            slot_index,
            slot_id,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentFanoutGroupProjection {
    pub group_id: String,
    pub title: String,
    pub target_count: usize,
    pub created_by_tool_use_id: Option<String>,
    pub parent_run_id: Option<String>,
    /// Hash of the original fanout start request (excluding its transport
    /// tool-call ID), kept in-memory to validate idempotent replay without
    /// persisting prompts or adding database I/O.
    pub start_request_fingerprint: Option<String>,
    pub slots: Vec<AgentFanoutSlot>,
    pub status: AgentFanoutStatus,
    /// Producer-owned material-state revision. Reads and LRU touches never
    /// change it; every accepted projection mutation does.
    pub revision: u64,
    /// Monotonic timestamp of last mutation or access.  Used for
    /// LRU eviction when the fanout-groups map exceeds its cap.
    pub last_touched: SystemTime,
    /// Once cancellation or a runtime deadline wins the group-level admission
    /// fence, no later retry may reuse a rejected slot. The group can remain
    /// non-terminal while accepted children finish durable reconciliation.
    spawn_admission_closed: bool,
    summary_cache: AgentFanoutSummary,
    agent_slot_index: HashMap<String, usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentFanoutSlot {
    pub slot_index: usize,
    pub slot_id: Option<String>,
    pub role: String,
    pub requested_description: String,
    pub agent_id: Option<String>,
    /// Immutable execution identity assigned when the child spawn is accepted.
    /// This keeps a recovered fanout receipt able to reopen the exact child
    /// conversation when the original tool-result delivery was lost.
    pub run_id: Option<String>,
    pub status: AgentFanoutSlotStatus,
    pub result_collected: bool,
    pub terminal_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentFanoutStatus {
    Planned,
    Running,
    Finished,
    Incomplete,
}

impl AgentFanoutStatus {
    /// Lowercase snake_case label for JSON/API output.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Running => "running",
            Self::Finished => "finished",
            Self::Incomplete => "incomplete",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentFanoutSlotStatus {
    Planned,
    SpawnAccepted,
    SpawnRejected,
    Running,
    WaitingForInput,
    Completed,
    Interrupted,
    Failed,
    CancelledByUser,
    CancelledByRuntime,
    TimedOut,
}

impl AgentFanoutSlotStatus {
    /// Lowercase snake_case label for JSON/API output.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::SpawnAccepted => "spawn_accepted",
            Self::SpawnRejected => "spawn_rejected",
            Self::Running => "running",
            Self::WaitingForInput => "waiting_for_input",
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
            Self::Failed => "failed",
            Self::CancelledByUser => "cancelled_by_user",
            Self::CancelledByRuntime => "cancelled_by_runtime",
            Self::TimedOut => "timed_out",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AgentFanoutSummary {
    pub target_count: usize,
    pub planned: usize,
    pub accepted: usize,
    pub active: usize,
    pub waiting_for_input: usize,
    pub terminal: usize,
    pub completed: usize,
    pub interrupted: usize,
    pub failed: usize,
    pub cancelled_by_user: usize,
    pub cancelled_by_runtime: usize,
    pub timed_out: usize,
    pub spawn_rejected: usize,
    pub collected: usize,
    pub uncollected: usize,
}

impl AgentFanoutGroupProjection {
    pub fn new(group_id: impl Into<String>, title: impl Into<String>, target_count: usize) -> Self {
        let target_count = target_count.max(1);
        let slots = (0..target_count)
            .map(|idx| AgentFanoutSlot {
                slot_index: idx,
                slot_id: None,
                role: String::new(),
                requested_description: String::new(),
                agent_id: None,
                run_id: None,
                status: AgentFanoutSlotStatus::Planned,
                result_collected: false,
                terminal_reason: None,
            })
            .collect();
        Self {
            group_id: group_id.into(),
            title: title.into(),
            target_count,
            created_by_tool_use_id: None,
            parent_run_id: None,
            start_request_fingerprint: None,
            slots,
            status: AgentFanoutStatus::Planned,
            revision: 1,
            last_touched: SystemTime::now(),
            spawn_admission_closed: false,
            summary_cache: AgentFanoutSummary {
                target_count,
                planned: target_count,
                ..AgentFanoutSummary::default()
            },
            agent_slot_index: HashMap::new(),
        }
    }

    /// Bump the `last_touched` timestamp.  Call on every access path
    /// that reads or mutates the group so LRU eviction has a consistent
    /// ordering signal.
    pub fn touch(&mut self) {
        self.last_touched = SystemTime::now();
    }

    /// True when the fixed-size group is settled: every slot has either
    /// reached a terminal status or the group can no longer make progress.
    /// Planned slots are not terminal; they still belong to the launch
    /// contract and must be allowed to transition.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.status,
            AgentFanoutStatus::Finished | AgentFanoutStatus::Incomplete
        )
    }

    /// Whether this group has permanently stopped accepting new child
    /// admissions. This is distinct from group terminality: an accepted child
    /// may still need durable cancellation reconciliation.
    pub fn spawn_admission_closed(&self) -> bool {
        self.spawn_admission_closed
    }

    /// Close the group-level admission fence. Rejected slots remain rejected
    /// for reporting, but cannot be retried after cancellation/deadline.
    pub fn close_spawn_admission(&mut self) {
        if !self.spawn_admission_closed {
            self.spawn_admission_closed = true;
            self.revision = self.revision.saturating_add(1);
        }
    }

    fn ensure_spawn_admission_open(&self) -> Result<(), String> {
        if self.spawn_admission_closed {
            Err(format!(
                "fanout group '{}' no longer accepts child admissions",
                self.group_id
            ))
        } else {
            Ok(())
        }
    }

    /// Canonical lifecycle projection shared by runtime, CLI, and UI lanes.
    ///
    /// A fanout is one fixed-size work unit. Individual child failures,
    /// interruptions, cancellations, timeouts, or rejected spawns therefore
    /// settle the group *with issues*; they do not turn the same group into
    /// `failed` on one surface and `completed` on another. Consumers must use
    /// this producer-owned projection instead of re-counting slot causes.
    pub fn work_unit_status(&self) -> WorkUnitStatus {
        if !self.is_terminal() {
            return if self.summary_cache.waiting_for_input > 0 {
                WorkUnitStatus::WaitingForInput
            } else if self.summary_cache.active > 0 {
                WorkUnitStatus::Running
            } else {
                WorkUnitStatus::Pending
            };
        }
        if self.summary_cache.completed == self.target_count {
            WorkUnitStatus::Completed
        } else {
            WorkUnitStatus::CompletedWithIssues
        }
    }

    /// Producer-owned lifecycle observation for this fanout as one work unit.
    ///
    /// Consumers must carry this value across model/UI boundaries instead of
    /// rebuilding lifecycle truth from child events, XML projections, or
    /// hand-copied agent IDs. The group revision is the opaque material-state
    /// revision and the runtime owns attention-required and terminal updates.
    pub fn work_unit_observation(&self) -> Option<WorkUnitObservation> {
        WorkUnitObservation::new(
            &self.group_id,
            "agent_fanout",
            self.work_unit_status(),
            self.revision,
            WorkUnitObservationMode::Current,
        )
        .map(|observation| observation.with_wake_policy(WorkUnitWakePolicy::OnAttentionOrTerminal))
    }

    pub fn set_slot_request(
        &mut self,
        slot_index: usize,
        slot_id: Option<String>,
        role: impl Into<String>,
        requested_description: impl Into<String>,
    ) -> Result<(), String> {
        self.set_slot_request_inner(slot_index, slot_id, role, requested_description, true)
    }

    fn set_slot_request_inner(
        &mut self,
        slot_index: usize,
        slot_id: Option<String>,
        role: impl Into<String>,
        requested_description: impl Into<String>,
        require_open_admission: bool,
    ) -> Result<(), String> {
        if require_open_admission {
            self.ensure_spawn_admission_open()?;
        }
        let slot = self.slot_mut(slot_index)?;
        // An accepted slot owns an immutable execution identity. Validate it
        // before touching request metadata; otherwise a duplicate retry can
        // return an error while silently replacing the original slot label or
        // description.
        if slot.agent_id.is_some() {
            return Err(format!(
                "fanout slot {slot_index} already accepted an agent"
            ));
        }
        if slot.status.is_terminal() && slot.status != AgentFanoutSlotStatus::SpawnRejected {
            return Err(format!(
                "fanout slot {slot_index} already reached terminal status {:?}",
                slot.status
            ));
        }
        slot.slot_id = slot_id;
        slot.role = role.into();
        slot.requested_description = requested_description.into();
        self.revision = self.revision.saturating_add(1);
        Ok(())
    }

    pub fn record_spawn_rejected(
        &mut self,
        slot_index: usize,
        reason: impl Into<String>,
    ) -> Result<(), String> {
        self.ensure_spawn_admission_open()?;
        let old_status = {
            let slot = self.slot_mut(slot_index)?;
            if slot.agent_id.is_some() {
                return Err(format!(
                    "fanout slot {slot_index} already has an accepted agent; reject cannot replace it"
                ));
            }
            if slot.status.is_terminal() && slot.status != AgentFanoutSlotStatus::SpawnRejected {
                return Err(format!(
                    "fanout slot {slot_index} already reached terminal status {:?}",
                    slot.status
                ));
            }
            let old_status = slot.status;
            slot.status = AgentFanoutSlotStatus::SpawnRejected;
            slot.terminal_reason = Some(reason.into());
            old_status
        };
        self.apply_slot_status_transition(
            old_status,
            AgentFanoutSlotStatus::SpawnRejected,
            false,
            false,
        );
        self.recompute_status_from_cache();
        self.revision = self.revision.saturating_add(1);
        Ok(())
    }

    /// Terminalize a declared slot that never completed spawn ownership.
    ///
    /// Only the runtime's group deadline/cancellation owner may use this
    /// transition. It closes the gap where a spawn future is dropped before
    /// an agent identity is attached, without inventing a child identity.
    pub fn record_unassigned_terminal(
        &mut self,
        slot_index: usize,
        status: AgentFanoutSlotStatus,
        reason: impl Into<String>,
    ) -> Result<(), String> {
        if !status.is_terminal() {
            return Err("unassigned fanout settlement requires a terminal status".to_string());
        }
        let old_status = {
            let slot = self.slot_mut(slot_index)?;
            if slot.agent_id.is_some() {
                return Err(format!(
                    "fanout slot {slot_index} has an accepted agent and must settle by identity"
                ));
            }
            if slot.status.is_terminal() {
                if slot.status == status {
                    return Ok(());
                }
                return Err(format!(
                    "fanout slot {slot_index} already recorded terminal status {:?}",
                    slot.status
                ));
            }
            let old_status = slot.status;
            slot.status = status;
            slot.terminal_reason = Some(reason.into());
            old_status
        };
        self.apply_slot_status_transition(old_status, status, false, false);
        self.recompute_status_from_cache();
        self.revision = self.revision.saturating_add(1);
        Ok(())
    }

    /// Record an accepted child with its immutable execution identity.
    /// Runtime callers use this form because an accepted fanout slot is a
    /// durable conversation address, not merely a display label.
    pub fn record_spawn_accepted(
        &mut self,
        slot_index: usize,
        agent_id: impl Into<String>,
        run_id: &str,
    ) -> Result<(), String> {
        self.ensure_spawn_admission_open()?;
        if run_id.trim().is_empty() {
            return Err(format!("fanout slot {slot_index} requires a child run id"));
        }
        let agent_id = agent_id.into();
        let old_status = {
            let slot = self.slot_mut(slot_index)?;
            if let Some(existing) = slot.agent_id.as_ref() {
                return Err(format!(
                    "fanout slot {slot_index} already accepted agent {existing}; explicit replacement is required"
                ));
            }
            if slot.status.is_terminal() && slot.status != AgentFanoutSlotStatus::SpawnRejected {
                return Err(format!(
                    "fanout slot {slot_index} already reached terminal status {:?}",
                    slot.status
                ));
            }
            let old_status = slot.status;
            slot.agent_id = Some(agent_id.clone());
            slot.run_id = Some(run_id.to_owned());
            slot.status = AgentFanoutSlotStatus::Running;
            slot.terminal_reason = None;
            old_status
        };
        self.finish_accepted_slot(slot_index, agent_id, old_status);
        Ok(())
    }

    /// Restore an already accepted child from durable execution evidence.
    /// Recovery may rebuild a group whose admission fence is closed, but it
    /// must never use that authority to admit a new provider execution.
    pub fn restore_spawn_accepted_with_run(
        &mut self,
        slot_index: usize,
        agent_id: impl Into<String>,
        run_id: Option<String>,
        slot_id: Option<String>,
        role: impl Into<String>,
        requested_description: impl Into<String>,
    ) -> Result<(), String> {
        let agent_id = agent_id.into();
        let closed = self.spawn_admission_closed;
        let old_status = {
            let slot = self.slot_mut(slot_index)?;
            if let Some(existing) = slot.agent_id.as_ref() {
                return Err(format!(
                    "fanout slot {slot_index} already accepted agent {existing}; explicit replacement is required"
                ));
            }
            let cancelled_placeholder = closed
                && matches!(
                    slot.status,
                    AgentFanoutSlotStatus::CancelledByUser
                        | AgentFanoutSlotStatus::CancelledByRuntime
                );
            if slot.status.is_terminal()
                && slot.status != AgentFanoutSlotStatus::SpawnRejected
                && !cancelled_placeholder
            {
                return Err(format!(
                    "fanout slot {slot_index} already reached terminal status {:?}",
                    slot.status
                ));
            }
            let old_status = slot.status;
            slot.slot_id = slot_id;
            slot.role = role.into();
            slot.requested_description = requested_description.into();
            slot.agent_id = Some(agent_id.clone());
            slot.run_id = run_id;
            slot.status = AgentFanoutSlotStatus::Running;
            slot.terminal_reason = None;
            old_status
        };
        self.finish_accepted_slot(slot_index, agent_id, old_status);
        Ok(())
    }

    fn finish_accepted_slot(
        &mut self,
        slot_index: usize,
        agent_id: String,
        old_status: AgentFanoutSlotStatus,
    ) {
        self.summary_cache.accepted += 1;
        // No agent owned the old slot, including a durable cancellation
        // placeholder. An unrelated terminal child may be uncollected.
        adjust_summary_for_status(&mut self.summary_cache, old_status, false, false, -1);
        adjust_summary_for_status(
            &mut self.summary_cache,
            AgentFanoutSlotStatus::Running,
            true,
            false,
            1,
        );
        self.agent_slot_index.insert(agent_id, slot_index);
        self.recompute_status_from_cache();
        self.revision = self.revision.saturating_add(1);
    }

    pub fn mark_result_collected(&mut self, agent_id: &str, run_id: &str) -> bool {
        let Some(slot_index) = self.agent_slot_index.get(agent_id).copied() else {
            return false;
        };
        let Some(slot) = self.slots.get_mut(slot_index) else {
            self.agent_slot_index.remove(agent_id);
            return false;
        };
        if slot.run_id.as_deref() != Some(run_id) || !slot.status.is_terminal() {
            return false;
        }
        if !slot.result_collected {
            slot.result_collected = true;
            self.summary_cache.collected += 1;
            self.summary_cache.uncollected = self.summary_cache.uncollected.saturating_sub(1);
            self.revision = self.revision.saturating_add(1);
        }
        true
    }

    pub fn record_terminal_by_agent(
        &mut self,
        agent_id: &str,
        status: AgentFanoutSlotStatus,
        reason: Option<String>,
    ) -> Result<(), String> {
        self.record_terminal_by_agent_with_authority(agent_id, status, reason, false)
    }

    /// Refine an accepted slot from the durable run's terminal truth. Ordinary
    /// executor notifications cannot revise a terminal slot; a later durable
    /// winner can, without reopening admission or changing result collection.
    pub fn refine_durable_terminal_by_agent(
        &mut self,
        agent_id: &str,
        status: AgentFanoutSlotStatus,
        reason: Option<String>,
    ) -> Result<(), String> {
        self.record_terminal_by_agent_with_authority(agent_id, status, reason, true)
    }

    fn record_terminal_by_agent_with_authority(
        &mut self,
        agent_id: &str,
        status: AgentFanoutSlotStatus,
        reason: Option<String>,
        durable_authority: bool,
    ) -> Result<(), String> {
        if !status.is_terminal() {
            return Err("fanout terminal update requires a terminal slot status".to_string());
        }
        let Some(slot_index) = self.agent_slot_index.get(agent_id).copied() else {
            return Err(format!("fanout agent {agent_id} is not assigned to a slot"));
        };
        let Some(slot) = self.slots.get_mut(slot_index) else {
            self.agent_slot_index.remove(agent_id);
            return Err(format!("fanout agent {agent_id} is not assigned to a slot"));
        };
        if slot.status.is_terminal() {
            // Terminal lifecycle delivery is at-least-once across the child
            // executor, completion waiter, and durable reconciliation paths.
            // An exact replay is a successful no-op. Only durable recovery
            // may correct a conflicting terminal fact; ordinary callbacks
            // cannot overturn the accepted slot's terminal truth.
            if slot.status == status && slot.terminal_reason == reason {
                return Ok(());
            }
            if !durable_authority {
                return Err(format!(
                    "fanout agent {agent_id} already recorded terminal status {:?}",
                    slot.status
                ));
            }
        }
        let (old_status, result_collected) = {
            let old_status = slot.status;
            slot.status = status;
            slot.terminal_reason = reason;
            (old_status, slot.result_collected)
        };
        self.apply_slot_status_transition(old_status, status, true, result_collected);
        self.recompute_status_from_cache();
        self.revision = self.revision.saturating_add(1);
        Ok(())
    }

    /// Apply the producer-owned lifecycle state for an accepted slot. Waiting
    /// is non-terminal but attention-worthy; terminal states remain absorbing.
    pub fn record_status_by_agent(
        &mut self,
        agent_id: &str,
        status: AgentFanoutSlotStatus,
        reason: Option<String>,
    ) -> Result<(), String> {
        if status.is_terminal() {
            return self.record_terminal_by_agent(agent_id, status, reason);
        }
        let Some(slot_index) = self.agent_slot_index.get(agent_id).copied() else {
            return Err(format!("fanout agent {agent_id} is not assigned to a slot"));
        };
        let Some(slot) = self.slots.get_mut(slot_index) else {
            self.agent_slot_index.remove(agent_id);
            return Err(format!("fanout agent {agent_id} is not assigned to a slot"));
        };
        if slot.status.is_terminal() {
            return Err(format!(
                "fanout agent {agent_id} already recorded terminal status {:?}",
                slot.status
            ));
        }
        if slot.status == status && slot.terminal_reason == reason {
            return Ok(());
        }
        let old_status = slot.status;
        slot.status = status;
        slot.terminal_reason = reason;
        self.apply_slot_status_transition(old_status, status, true, false);
        self.recompute_status_from_cache();
        self.revision = self.revision.saturating_add(1);
        Ok(())
    }

    pub fn summary(&self) -> AgentFanoutSummary {
        self.summary_cache
    }

    pub fn summary_sentence(&self) -> String {
        let summary = self.summary();
        let label = if summary.spawn_rejected > 0 {
            "fanout failed to start fully"
        } else if summary.cancelled_by_runtime > 0 {
            "fanout interrupted by runtime cancellation"
        } else if (summary.active > 0 || summary.waiting_for_input > 0) && summary.terminal > 0 {
            "fanout incomplete"
        } else {
            match self.status {
                AgentFanoutStatus::Finished => "fanout finished",
                AgentFanoutStatus::Incomplete => "fanout incomplete",
                AgentFanoutStatus::Running => "fanout running",
                AgentFanoutStatus::Planned => "fanout planned",
            }
        };
        let parts = summary_sentence_parts(label, summary);
        format!(
            "{}-agent {}: {}.",
            summary.target_count,
            label,
            parts.join(", ")
        )
    }

    fn slot_mut(&mut self, slot_index: usize) -> Result<&mut AgentFanoutSlot, String> {
        self.slots.get_mut(slot_index).ok_or_else(|| {
            format!(
                "fanout slot {slot_index} is outside target_count {}",
                self.target_count
            )
        })
    }

    fn apply_slot_status_transition(
        &mut self,
        old_status: AgentFanoutSlotStatus,
        new_status: AgentFanoutSlotStatus,
        has_agent: bool,
        result_collected: bool,
    ) {
        adjust_summary_for_status(
            &mut self.summary_cache,
            old_status,
            has_agent,
            result_collected,
            -1,
        );
        adjust_summary_for_status(
            &mut self.summary_cache,
            new_status,
            has_agent,
            result_collected,
            1,
        );
    }

    fn recompute_status_from_cache(&mut self) {
        let summary = self.summary_cache;
        self.status = if summary.terminal == self.target_count {
            AgentFanoutStatus::Finished
        } else if summary.active > 0
            || summary.waiting_for_input > 0
            || (summary.terminal > 0 && summary.planned > 0)
        {
            AgentFanoutStatus::Running
        } else if summary.terminal > 0 {
            AgentFanoutStatus::Incomplete
        } else {
            AgentFanoutStatus::Planned
        };
    }
}

fn adjust_summary_value(value: &mut usize, delta: i8) {
    match delta.cmp(&0) {
        std::cmp::Ordering::Greater => *value += delta as usize,
        std::cmp::Ordering::Less => *value = value.saturating_sub((-delta) as usize),
        std::cmp::Ordering::Equal => {}
    }
}

fn adjust_summary_for_status(
    summary: &mut AgentFanoutSummary,
    status: AgentFanoutSlotStatus,
    has_agent: bool,
    result_collected: bool,
    delta: i8,
) {
    if matches!(status, AgentFanoutSlotStatus::Planned) {
        adjust_summary_value(&mut summary.planned, delta);
    }
    if matches!(
        status,
        AgentFanoutSlotStatus::Running
            | AgentFanoutSlotStatus::WaitingForInput
            | AgentFanoutSlotStatus::SpawnAccepted
    ) {
        adjust_summary_value(&mut summary.active, delta);
    }
    if status == AgentFanoutSlotStatus::WaitingForInput {
        adjust_summary_value(&mut summary.waiting_for_input, delta);
    }
    if status.is_terminal() {
        adjust_summary_value(&mut summary.terminal, delta);
        if has_agent && !result_collected {
            adjust_summary_value(&mut summary.uncollected, delta);
        }
    }
    match status {
        AgentFanoutSlotStatus::Completed => adjust_summary_value(&mut summary.completed, delta),
        AgentFanoutSlotStatus::Interrupted => {
            adjust_summary_value(&mut summary.interrupted, delta);
        }
        AgentFanoutSlotStatus::Failed => adjust_summary_value(&mut summary.failed, delta),
        AgentFanoutSlotStatus::CancelledByUser => {
            adjust_summary_value(&mut summary.cancelled_by_user, delta);
        }
        AgentFanoutSlotStatus::CancelledByRuntime => {
            adjust_summary_value(&mut summary.cancelled_by_runtime, delta);
        }
        AgentFanoutSlotStatus::TimedOut => adjust_summary_value(&mut summary.timed_out, delta),
        AgentFanoutSlotStatus::SpawnRejected => {
            adjust_summary_value(&mut summary.spawn_rejected, delta);
        }
        AgentFanoutSlotStatus::Planned
        | AgentFanoutSlotStatus::SpawnAccepted
        | AgentFanoutSlotStatus::Running
        | AgentFanoutSlotStatus::WaitingForInput => {}
    }
}

impl AgentFanoutSlotStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed
                | Self::Interrupted
                | Self::Failed
                | Self::CancelledByUser
                | Self::CancelledByRuntime
                | Self::TimedOut
                | Self::SpawnRejected
        )
    }
}

fn format_count(count: usize, label: &str) -> String {
    format!("{count} {label}")
}

fn summary_sentence_parts(label: &str, summary: AgentFanoutSummary) -> Vec<String> {
    if label == "fanout failed to start fully" {
        let mut parts = Vec::new();
        if summary.accepted > 0 {
            parts.push(format_count(summary.accepted, "accepted"));
        }
        if summary.spawn_rejected > 0 {
            parts.push(format_count(summary.spawn_rejected, "spawn rejected"));
        }
        if summary.uncollected > 0 {
            parts.push(format_count(summary.uncollected, "uncollected"));
        }
        return parts;
    }

    let mut parts = Vec::new();
    if summary.completed > 0 {
        parts.push(format_count(summary.completed, "completed"));
    }
    if summary.interrupted > 0 {
        parts.push(format_count(summary.interrupted, "interrupted"));
    }
    if summary.cancelled_by_user > 0 {
        parts.push(format_count(summary.cancelled_by_user, "stopped by user"));
    }
    if summary.cancelled_by_runtime > 0 {
        parts.push(format_count(
            summary.cancelled_by_runtime,
            "cancelled by runtime",
        ));
    }
    if summary.failed > 0 {
        parts.push(format_count(summary.failed, "failed"));
    }
    if summary.spawn_rejected > 0 {
        parts.push(format_count(summary.spawn_rejected, "spawn rejected"));
    }
    if summary.timed_out > 0 {
        parts.push(format_count(summary.timed_out, "timed out"));
    }
    if summary.active > 0 {
        parts.push(format_count(summary.active, "still running"));
    }
    if summary.uncollected > 0 {
        parts.push(format_count(summary.uncollected, "uncollected"));
    }
    if parts.is_empty() {
        parts.push(format_count(summary.planned, "planned"));
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_target_count_creates_fixed_slots() {
        let group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 3);

        assert_eq!(group.target_count, 3);
        assert_eq!(group.slots.len(), 3);
        assert_eq!(group.slots[2].slot_index, 2);
    }

    #[test]
    fn slot_identity_rejects_target_count_above_tool_contract_cap() {
        let target_count =
            astra_tools::agent_tool_contract::AGENT_FANOUT_MAX_TARGET_COUNT as usize + 1;
        let error = AgentFanoutSlotIdentity::new("review-1", target_count, 0, None)
            .expect_err("fanout identities must share the bounded tool contract");

        assert!(error.contains("exceeds maximum of 50"), "{error}");
    }

    #[test]
    fn slot_identity_accepts_the_contract_boundary() {
        let target_count = astra_tools::agent_tool_contract::AGENT_FANOUT_MAX_TARGET_COUNT as usize;
        let identity =
            AgentFanoutSlotIdentity::new("review-1", target_count, target_count - 1, None)
                .expect("the documented fanout boundary must remain usable");

        assert_eq!(identity.target_count, target_count);
        assert_eq!(identity.slot_index, target_count - 1);
    }

    #[test]
    fn slot_identity_rejects_group_ids_that_cannot_fit_durable_keys() {
        let group_id = "x".repeat(MAX_FANOUT_GROUP_ID_BYTES + 1);
        let error = AgentFanoutSlotIdentity::new(group_id, 1, 0, None)
            .expect_err("durable cancellation keys must fit their storage column");

        assert!(error.contains("byte limit"), "{error}");
    }

    #[test]
    fn revision_changes_only_for_material_projection_mutations() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 1);
        assert_eq!(group.revision, 1);

        group.touch();
        assert_eq!(group.revision, 1, "reads and LRU touches are not progress");

        group
            .set_slot_request(0, None, "reviewer", "Review auth")
            .unwrap();
        assert_eq!(group.revision, 2);
        assert!(
            group
                .record_spawn_accepted(0, "reviewer@run-1", " ")
                .is_err()
        );
        group
            .record_spawn_accepted(0, "reviewer@run-1", "run-1")
            .unwrap();
        assert_eq!(group.revision, 3);
        group
            .record_terminal_by_agent("reviewer@run-1", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        assert_eq!(group.revision, 4);
        assert!(group.mark_result_collected("reviewer@run-1", "run-1"));
        assert_eq!(group.revision, 5);
        assert!(group.mark_result_collected("reviewer@run-1", "run-1"));
        assert_eq!(
            group.revision, 5,
            "idempotent collection cannot manufacture progress"
        );
    }

    #[test]
    fn duplicate_slot_request_cannot_mutate_accepted_slot_metadata() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 1);
        group
            .set_slot_request(0, Some("original".into()), "reviewer", "Review auth")
            .unwrap();
        group
            .record_spawn_accepted(0, "reviewer@run-1", "run-1")
            .unwrap();
        let before = group.clone();

        let error = group
            .set_slot_request(
                0,
                Some("replacement".into()),
                "different-role",
                "mutated description",
            )
            .expect_err("accepted slot must reject duplicate metadata");

        assert!(error.contains("already accepted"), "{error}");
        assert_eq!(group, before, "rejected duplicate must be side-effect free");
    }

    #[test]
    fn spawn_reject_does_not_inflate_target_and_allows_same_slot_retry() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 3);

        group.record_spawn_rejected(1, "model denied").unwrap();
        let summary = group.summary();
        assert_eq!(summary.spawn_rejected, 1);
        assert_eq!(summary.planned, 2);
        assert_eq!(summary.terminal, 1);
        assert_eq!(group.target_count, 3);
        assert_eq!(group.slots.len(), 3);
        assert_eq!(group.status, AgentFanoutStatus::Running);
        assert!(
            !group.is_terminal(),
            "unattempted planned slots mean the fixed fanout group is still launchable"
        );

        group
            .record_spawn_accepted(1, "storage@abc", "abc")
            .unwrap();
        let summary = group.summary();
        assert_eq!(summary.target_count, 3);
        assert_eq!(summary.accepted, 1);
        assert_eq!(summary.spawn_rejected, 0);
        assert_eq!(summary.planned, 2);
        assert_eq!(group.slots[1].agent_id.as_deref(), Some("storage@abc"));
    }

    #[test]
    fn accepted_slot_rejects_silent_replacement() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 3);
        group
            .record_spawn_accepted(1, "storage@abc", "abc")
            .unwrap();

        let err = group
            .record_spawn_accepted(1, "storage@replacement", "replacement")
            .expect_err("accepted slot must not be silently replaced");
        assert!(err.contains("explicit replacement"), "{err}");
        assert_eq!(group.summary().accepted, 1);
        assert_eq!(group.target_count, 3);
    }

    #[test]
    fn cancelled_unassigned_slot_cannot_be_reopened_by_late_spawn() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 2);
        group
            .record_unassigned_terminal(
                1,
                AgentFanoutSlotStatus::CancelledByUser,
                "user stopped fanout",
            )
            .unwrap();

        let error = group
            .record_spawn_accepted(1, "late-child", "late-child")
            .expect_err("a cancellation terminal must be absorbing");
        assert!(error.contains("terminal status"), "{error}");
        assert_eq!(
            group.slots[1].status,
            AgentFanoutSlotStatus::CancelledByUser
        );
        assert!(group.slots[1].agent_id.is_none());
    }

    #[test]
    fn durable_child_replaces_only_a_closed_unassigned_cancellation_placeholder() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 1);
        group.close_spawn_admission();
        group
            .record_unassigned_terminal(0, AgentFanoutSlotStatus::CancelledByUser, "cancelled")
            .unwrap();
        assert!(group.is_terminal());
        assert!(
            group
                .record_spawn_accepted(0, "late-live-child", "late-live-child")
                .is_err()
        );

        group
            .restore_spawn_accepted_with_run(
                0,
                "durable-child",
                Some("durable-run".into()),
                Some("slot".into()),
                "reviewer",
                "Recovered child",
            )
            .expect("durable child evidence replaces the unassigned placeholder");
        assert!(group.spawn_admission_closed());
        assert_eq!(group.summary().accepted, 1);
        assert_eq!(group.summary().cancelled_by_user, 0);
        assert_eq!(group.summary().active, 1);
        assert_eq!(group.summary().terminal, 0);
        assert_eq!(group.slots[0].run_id.as_deref(), Some("durable-run"));
        assert!(
            group
                .restore_spawn_accepted_with_run(
                    0,
                    "duplicate",
                    Some("other-run".into()),
                    None,
                    "reviewer",
                    "Duplicate",
                )
                .is_err()
        );
        assert_eq!(group.slots[0].agent_id.as_deref(), Some("durable-child"));
    }

    #[test]
    fn replacing_cancelled_placeholder_keeps_other_child_uncollected() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 2);
        group
            .record_spawn_accepted(0, "completed-child", "completed-child")
            .unwrap();
        group
            .record_terminal_by_agent("completed-child", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        group.close_spawn_admission();
        group
            .record_unassigned_terminal(1, AgentFanoutSlotStatus::CancelledByUser, "cancelled")
            .unwrap();
        assert_eq!(group.summary().uncollected, 1);

        group
            .restore_spawn_accepted_with_run(
                1,
                "late-durable-child",
                Some("durable-run".into()),
                None,
                "reviewer",
                "Recovered",
            )
            .unwrap();
        assert_eq!(group.summary().uncollected, 1);
        assert_eq!(group.summary().accepted, 2);
        assert_eq!(group.summary().cancelled_by_user, 0);
    }

    #[test]
    fn closed_group_cannot_retry_a_rejected_slot() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 2);
        group
            .record_spawn_rejected(1, "provider unavailable")
            .unwrap();
        group.close_spawn_admission();

        let error = group
            .record_spawn_accepted(1, "late-child", "late-child")
            .expect_err("a closed group must reject late retries");
        assert!(error.contains("no longer accepts"), "{error}");
        assert_eq!(group.slots[1].status, AgentFanoutSlotStatus::SpawnRejected);
        assert!(group.spawn_admission_closed());
    }

    #[test]
    fn accepted_slot_retains_its_canonical_run_identity() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 1);

        group
            .record_spawn_accepted(0, "storage@agent-run-1", "agent-run-1")
            .unwrap();

        assert_eq!(
            group.slots[0].agent_id.as_deref(),
            Some("storage@agent-run-1")
        );
        assert_eq!(group.slots[0].run_id.as_deref(), Some("agent-run-1"));
    }

    #[test]
    fn user_cancel_counts_as_intentional_not_missing() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 3);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group
            .record_spawn_accepted(1, "storage@bbb", "bbb")
            .unwrap();
        group.record_spawn_accepted(2, "api@ccc", "ccc").unwrap();

        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        group
            .record_terminal_by_agent(
                "storage@bbb",
                AgentFanoutSlotStatus::CancelledByUser,
                Some("Ctrl+G x".to_string()),
            )
            .unwrap();
        group
            .record_terminal_by_agent("api@ccc", AgentFanoutSlotStatus::Completed, None)
            .unwrap();

        let summary = group.summary();
        assert_eq!(summary.completed, 2);
        assert_eq!(summary.cancelled_by_user, 1);
        assert_eq!(summary.active, 0);
        assert_eq!(group.status, AgentFanoutStatus::Finished);
        let sentence = group.summary_sentence();
        assert!(sentence.contains("2 completed"), "{sentence}");
        assert!(sentence.contains("1 stopped by user"), "{sentence}");
        assert!(!sentence.contains("partial agents returned"), "{sentence}");
    }

    #[test]
    fn runtime_cancel_is_distinct_from_user_cancel() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 3);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group
            .record_spawn_accepted(1, "storage@bbb", "bbb")
            .unwrap();
        group.record_spawn_accepted(2, "api@ccc", "ccc").unwrap();

        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        group
            .record_terminal_by_agent(
                "storage@bbb",
                AgentFanoutSlotStatus::CancelledByRuntime,
                Some("turn budget exhausted".to_string()),
            )
            .unwrap();

        let summary = group.summary();
        assert_eq!(summary.completed, 1);
        assert_eq!(summary.cancelled_by_runtime, 1);
        assert_eq!(summary.cancelled_by_user, 0);
        assert_eq!(summary.active, 1);
        let sentence = group.summary_sentence();
        assert!(sentence.contains("1 cancelled by runtime"), "{sentence}");
        assert!(!sentence.contains("stopped by user"), "{sentence}");
    }

    #[test]
    fn summary_sentence_names_runtime_cancellation() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 3);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group
            .record_spawn_accepted(1, "storage@bbb", "bbb")
            .unwrap();
        group.record_spawn_accepted(2, "api@ccc", "ccc").unwrap();

        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        group
            .record_terminal_by_agent(
                "storage@bbb",
                AgentFanoutSlotStatus::CancelledByRuntime,
                Some("turn budget exhausted".to_string()),
            )
            .unwrap();
        group
            .record_terminal_by_agent(
                "api@ccc",
                AgentFanoutSlotStatus::CancelledByRuntime,
                Some("turn budget exhausted".to_string()),
            )
            .unwrap();

        assert_eq!(
            group.summary_sentence(),
            "3-agent fanout interrupted by runtime cancellation: 1 completed, 2 cancelled by runtime, 3 uncollected."
        );
    }

    #[test]
    fn summary_sentence_names_spawn_rejected_start_failure() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 3);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group.record_spawn_accepted(2, "api@ccc", "ccc").unwrap();
        group
            .record_spawn_rejected(1, "concurrency cap reached")
            .unwrap();

        assert_eq!(
            group.summary_sentence(),
            "3-agent fanout failed to start fully: 2 accepted, 1 spawn rejected."
        );
    }

    #[test]
    fn work_unit_status_is_one_canonical_projection_for_every_slot_outcome() {
        let planned = AgentFanoutGroupProjection::new("planned", "Planned", 1);
        assert_eq!(planned.work_unit_status(), WorkUnitStatus::Pending);
        let planned_observation = planned.work_unit_observation().unwrap();
        assert_eq!(planned_observation.id, "planned");
        assert_eq!(planned_observation.kind, "agent_fanout");
        assert_eq!(planned_observation.status, WorkUnitStatus::Pending);
        assert_eq!(planned_observation.revision, planned.revision);
        assert_eq!(
            planned_observation.wake_policy,
            WorkUnitWakePolicy::OnAttentionOrTerminal
        );

        let mut completed = AgentFanoutGroupProjection::new("completed", "Completed", 1);
        completed
            .record_spawn_accepted(0, "reviewer", "reviewer")
            .unwrap();
        assert_eq!(completed.work_unit_status(), WorkUnitStatus::Running);
        completed
            .record_terminal_by_agent("reviewer", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        assert_eq!(completed.work_unit_status(), WorkUnitStatus::Completed);

        for (index, terminal_status) in [
            AgentFanoutSlotStatus::Interrupted,
            AgentFanoutSlotStatus::Failed,
            AgentFanoutSlotStatus::CancelledByUser,
            AgentFanoutSlotStatus::CancelledByRuntime,
            AgentFanoutSlotStatus::TimedOut,
        ]
        .into_iter()
        .enumerate()
        {
            let agent_id = format!("reviewer-{index}");
            let mut group =
                AgentFanoutGroupProjection::new(format!("issue-{index}"), "Terminal issue", 1);
            group.record_spawn_accepted(0, &agent_id, "run-1").unwrap();
            group
                .record_terminal_by_agent(&agent_id, terminal_status, Some("cause".into()))
                .unwrap();
            assert_eq!(
                group.work_unit_status(),
                WorkUnitStatus::CompletedWithIssues,
                "{terminal_status:?} must not change meaning across consumers"
            );
        }

        let mut rejected = AgentFanoutGroupProjection::new("rejected", "Rejected", 1);
        rejected.record_spawn_rejected(0, "quota").unwrap();
        assert_eq!(
            rejected.work_unit_status(),
            WorkUnitStatus::CompletedWithIssues
        );
    }

    #[test]
    fn summary_sentence_names_partial_running_as_incomplete() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 3);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group
            .record_spawn_accepted(1, "storage@bbb", "bbb")
            .unwrap();
        group.record_spawn_accepted(2, "api@ccc", "ccc").unwrap();
        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        group
            .record_terminal_by_agent("storage@bbb", AgentFanoutSlotStatus::Completed, None)
            .unwrap();

        assert_eq!(
            group.summary_sentence(),
            "3-agent fanout incomplete: 2 completed, 1 still running, 2 uncollected."
        );
    }

    #[test]
    fn pending_planned_slots_keep_group_launchable_after_terminal_slot() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 2);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .unwrap();

        let summary = group.summary();
        assert_eq!(summary.terminal, 1);
        assert_eq!(summary.active, 0);
        assert_eq!(summary.planned, 1);
        assert_eq!(group.status, AgentFanoutStatus::Running);
        assert!(
            !group.is_terminal(),
            "planned slots have not been attempted, so the group must still accept them"
        );

        group
            .record_spawn_accepted(1, "storage@bbb", "bbb")
            .unwrap();
        assert_eq!(group.summary().planned, 0);
        assert_eq!(group.summary().active, 1);
    }

    #[test]
    fn result_collection_is_tracked_separately_from_terminal_status() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 2);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group.record_spawn_accepted(1, "api@bbb", "bbb").unwrap();
        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .unwrap();

        assert!(!group.mark_result_collected("auth@aaa", "other"));
        assert_eq!(group.summary().collected, 0);
        assert!(group.mark_result_collected("auth@aaa", "aaa"));
        assert!(!group.mark_result_collected("missing@id", "id"));
        let summary = group.summary();
        assert_eq!(summary.completed, 1);
        assert_eq!(summary.collected, 1);
        assert_eq!(summary.uncollected, 0);
        assert_eq!(summary.active, 1);
    }

    #[test]
    fn running_slots_cannot_be_marked_result_collected() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 2);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();

        assert!(
            !group.mark_result_collected("auth@aaa", "aaa"),
            "result collection must only apply after a slot is terminal"
        );
        let summary = group.summary();
        assert_eq!(summary.active, 1);
        assert_eq!(summary.collected, 0);
        assert_eq!(summary.uncollected, 0);
    }

    #[test]
    fn uncollected_terminal_slots_are_first_class_summary_state() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 2);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group.record_spawn_accepted(1, "api@bbb", "bbb").unwrap();
        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        group
            .record_terminal_by_agent("api@bbb", AgentFanoutSlotStatus::Failed, None)
            .unwrap();

        let summary = group.summary();
        assert_eq!(summary.terminal, 2);
        assert_eq!(summary.collected, 0);
        assert_eq!(summary.uncollected, 2);
        assert_eq!(
            group.summary_sentence(),
            "2-agent fanout finished: 1 completed, 1 failed, 2 uncollected."
        );

        group.mark_result_collected("auth@aaa", "aaa");
        let summary = group.summary();
        assert_eq!(summary.collected, 1);
        assert_eq!(summary.uncollected, 1);
        assert_eq!(
            group.summary_sentence(),
            "2-agent fanout finished: 1 completed, 1 failed, 1 uncollected."
        );
    }

    #[test]
    fn spawn_rejected_slots_are_terminal_but_not_uncollected_results() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 2);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        group.record_spawn_rejected(1, "quota").unwrap();

        let summary = group.summary();
        assert_eq!(summary.terminal, 2);
        assert_eq!(summary.spawn_rejected, 1);
        assert_eq!(summary.uncollected, 1);
    }

    #[test]
    fn durable_terminal_refinement_keeps_slot_and_collection_ownership() {
        let mut group = AgentFanoutGroupProjection::new("review", "Review", 1);
        group.record_spawn_accepted(0, "child", "run").unwrap();
        group
            .record_terminal_by_agent("child", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        assert!(group.mark_result_collected("child", "run"));
        let revision = group.revision;

        group
            .refine_durable_terminal_by_agent(
                "child",
                AgentFanoutSlotStatus::Failed,
                Some("provider failed".into()),
            )
            .unwrap();
        assert_eq!(group.revision, revision + 1);
        let summary = group.summary();
        assert_eq!(
            (
                summary.active,
                summary.terminal,
                summary.completed,
                summary.failed
            ),
            (0, 1, 0, 1)
        );
        assert_eq!((summary.collected, summary.uncollected), (1, 0));
        assert_eq!(group.slots[0].agent_id.as_deref(), Some("child"));
        assert_eq!(group.slots[0].run_id.as_deref(), Some("run"));
        assert_eq!(
            group.work_unit_status(),
            WorkUnitStatus::CompletedWithIssues
        );

        group
            .refine_durable_terminal_by_agent(
                "child",
                AgentFanoutSlotStatus::Failed,
                Some("provider failed".into()),
            )
            .unwrap();
        assert_eq!(group.revision, revision + 1);
        assert!(
            group
                .record_terminal_by_agent("child", AgentFanoutSlotStatus::Completed, None)
                .is_err()
        );
        assert!(
            group
                .refine_durable_terminal_by_agent("child", AgentFanoutSlotStatus::Running, None)
                .is_err()
        );
        assert_eq!(group.summary(), summary);
    }

    #[test]
    fn repeated_terminal_or_collection_updates_do_not_double_count_summary() {
        let mut group = AgentFanoutGroupProjection::new("review-1", "Review fanout", 2);
        group.record_spawn_accepted(0, "auth@aaa", "aaa").unwrap();
        group.record_spawn_accepted(1, "api@bbb", "bbb").unwrap();
        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .unwrap();
        let terminal_revision = group.revision;
        group
            .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Completed, None)
            .expect("an exact at-least-once terminal replay is idempotent");
        assert_eq!(group.revision, terminal_revision);
        assert!(
            group
                .record_terminal_by_agent("auth@aaa", AgentFanoutSlotStatus::Failed, None)
                .is_err()
        );
        assert!(group.mark_result_collected("auth@aaa", "aaa"));
        assert!(group.mark_result_collected("auth@aaa", "aaa"));

        let summary = group.summary();
        assert_eq!(summary.accepted, 2);
        assert_eq!(summary.active, 1);
        assert_eq!(summary.terminal, 1);
        assert_eq!(summary.completed, 1);
        assert_eq!(summary.failed, 0);
        assert_eq!(summary.collected, 1);
        assert_eq!(summary.uncollected, 0);
    }
}
