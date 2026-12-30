//! Local, disposable fanout lookup. Only locations survive indexing; keep one
//! redacted group for paging. No task authority is reconstructed here.
use super::{BgTaskOutputSnapshot, FanoutTaskOutputProjection, ToolExecutor, WorkUnitStatus};
use astra_core::ErrorKind;
use astra_runtime::orchestration::agent_tool::{
    FanoutResultReadOptions, cache_fanout_result_versions,
};
use astra_services::session_journal::{
    JournalEvent, JournalEventType, is_journal_content_marker,
    projection::{LocalJournalSource, ProjectionCursor, RecordPosition},
};
use astra_text_utils::credential_redaction::{
    SafeOutputProjection, redact_credentials_for_display,
};
use astra_tools::agent_tool_contract::AgentToolResultFamily;
use astra_turn_core::orchestration::agent_result_wire::{
    agent_tool_error_body, agent_tool_normal_result_available,
};
use astra_turn_core::orchestration::types::agent_completion_is_interrupted;
use astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::Arc;

enum ReadError {
    Identity,
    Read(io::ErrorKind),
}

impl From<io::Error> for ReadError {
    fn from(error: io::Error) -> Self {
        Self::Read(error.kind())
    }
}

impl ReadError {
    fn render(self) -> String {
        let (kind, message, retryable) = match self {
            Self::Identity => (ErrorKind::ContractViolation, "Ambiguous or invalid fanout identity in session history".to_owned(), false),
            Self::Read(io::ErrorKind::WouldBlock) => (ErrorKind::ToolUnavailable, "Session history changed during observation. Retry the same read; do not restart children.".to_owned(), true),
            Self::Read(reason) => (ErrorKind::ToolUnavailable, format!("Cannot read session history ({reason}). No child was restarted."), !matches!(reason, io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput)),
        };
        let mut body = agent_tool_error_body(None, &message, Some(kind));
        body["retryable"] = json!(retryable);
        body.to_string()
    }
}

use tokio_util::sync::CancellationToken;

#[cfg(test)]
#[path = "journal_fanout_limits.rs"]
mod limits;

const MAX_SLOTS: usize = astra_tools::agent_tool_contract::AGENT_FANOUT_MAX_TARGET_COUNT as usize;
const MAX_CACHED_GROUP_BYTES: u64 = 8 * 1024 * 1024;
const MAX_CACHED_ENTRIES: usize = 8192;
// Allow transient headroom for one-pass reads, not an unbounded cold index.
const MAX_SCAN_ENTRIES: usize = 2 * MAX_CACHED_ENTRIES;
const MAX_INDEX_KEY_BYTES: usize = 512;
const MAX_FOCUSED_KEY_BYTES: usize = 16 * 1024;

fn fanout_event(ty: JournalEventType) -> bool {
    matches!(
        ty,
        JournalEventType::AgentSpawned
            | JournalEventType::AgentTerminated
            | JournalEventType::TranscriptItem
    )
}

type Child = (String, String);
type Latest = HashMap<Child, (String, RecordPosition)>;

#[derive(Default)]
struct Index {
    groups: HashMap<String, Vec<(Child, RecordPosition)>>,
    aliases: HashMap<String, Option<String>>,
    terminal: Latest,
    transcripts: Latest,
    // A focused index is complete only for its retained group.
    focused: bool,
    // After overflow only the requested alias is still authoritative.
    overflow: bool,
    oversized_key: bool,
    spawns: usize,
    last: Option<Group>,
}

struct Group {
    positions: Vec<RecordPosition>,
    id: String,
    status: WorkUnitStatus,
    output: Value,
    task_view: Option<SafeOutputProjection>,
}

impl Index {
    fn focus(&mut self, id: &str) {
        let Some(slots) = self.groups.remove(id) else {
            return;
        };
        // Rebuild small maps rather than retaining the cold scan's capacity.
        let mut small = Self {
            focused: true,
            spawns: slots.len(),
            ..Self::default()
        };
        for (child, _) in &slots {
            for key in [child.0.as_str(), child.1.as_str(), id] {
                if let Some(alias) = self.aliases.get(key) {
                    small.aliases.insert(key.to_owned(), alias.clone());
                }
            }
            if let Some(entry) = self.terminal.remove(child) {
                small.terminal.insert(child.clone(), entry);
            }
            if let Some(entry) = self.transcripts.remove(child) {
                small.transcripts.insert(child.clone(), entry);
            }
        }
        small.groups.insert(id.to_owned(), slots);
        small.last = self.last.take();
        *self = small;
    }

    fn entries(&self) -> usize {
        self.spawns + self.aliases.len() + self.terminal.len() + self.transcripts.len()
    }

    fn admit(&mut self, task: &str, bytes: usize, entries: usize) -> bool {
        if self.overflow {
            return false;
        }
        self.oversized_key |= bytes > MAX_INDEX_KEY_BYTES;
        if self.focused {
            self.overflow = bytes > MAX_FOCUSED_KEY_BYTES;
        } else if self.oversized_key || self.entries() + entries > MAX_SCAN_ENTRIES {
            // Drop the partial maps (including capacity) immediately. Keep
            // only the alias we still have to resolve across the whole scan.
            let owner = self.aliases.remove_entry(task);
            *self = Self {
                overflow: true,
                ..Self::default()
            };
            self.aliases.extend(owner);
        }
        !self.overflow
    }

    fn record_alias(&mut self, alias: &str, id: &str) {
        let known = self
            .aliases
            .entry(alias.to_owned())
            .or_insert_with(|| Some(id.into()));
        if known.as_deref() != Some(id) {
            *known = None;
        }
    }

    fn insert(&mut self, position: RecordPosition, event: JournalEvent, task: &str) {
        let transcript = event.event_type == JournalEventType::TranscriptItem;
        let latest = |index: &mut Self, key: Child| {
            if index.focused
                && !index
                    .groups
                    .values()
                    .flatten()
                    .any(|(child, _)| child == &key)
            {
                return;
            }
            if !index.admit(task, key.0.len() + key.1.len() + event.ts.len(), 1) {
                return;
            }
            let map = if transcript {
                &mut index.transcripts
            } else {
                &mut index.terminal
            };
            // Match the stable chronological ordering of read_journal, even
            // when transcript and completion batches arrive out of order.
            if map.get(&key).is_none_or(|(ts, _)| ts <= &event.ts) {
                map.insert(key, (event.ts, position));
            }
        };
        if transcript {
            if let Some(item) = event.transcript_item
                && item.message["role"] == "assistant"
            {
                latest(self, (item.run_id, item.agent_id));
            }
            return;
        }
        let Some(meta) = event.metadata else { return };
        let (Some(run), Some(agent)) = (meta["run_id"].as_str(), meta["agent_id"].as_str()) else {
            return;
        };
        if event.event_type == JournalEventType::AgentTerminated {
            latest(self, (run.to_owned(), agent.to_owned()));
        } else if let Some(id) = meta["fanout_slot"]["group_id"].as_str() {
            // Unrelated membership cannot affect a focused group except through
            // a collision with one of its retained identities. Never index a
            // partial history for a different group.
            if self.focused && !self.groups.contains_key(id) {
                for key in [run, agent, id] {
                    if let Some(alias) = self.aliases.get_mut(key) {
                        *alias = None;
                    }
                }
                return;
            }
            // The requested alias may first appear after overflow. No other
            // part of a truncated index is ever used for lookup.
            if !self.admit(task, run.len() + agent.len() + id.len(), 4) {
                if !self.focused && [run, agent, id].contains(&task) {
                    self.record_alias(task, id);
                }
                return;
            }
            // Once a focused group is overfull it is invalid. Do not let
            // more spawns grow its aliases after the slot vector is capped.
            if self.focused && self.spawns > MAX_SLOTS {
                return;
            }
            for alias in [run, agent, id] {
                self.record_alias(alias, id);
            }
            // One extra entry permanently marks an overfull group as invalid.
            let slots = self.groups.entry(id.into()).or_default();
            if slots.len() <= MAX_SLOTS {
                slots.push(((run.to_owned(), agent.to_owned()), position));
                self.spawns += 1;
            }
        }
    }

    // Recover against the exact prefix just scanned, not a reopened path or
    // an unbounded retry loop. First establish complete membership (an alias
    // need not name the first slot), then join even pre-spawn receipts and
    // collisions. New members on a warm focused index need only the join.
    fn recover_focus(
        &mut self,
        cursor: &mut ProjectionCursor,
        session: &str,
        task: &str,
        alias: bool,
        cancel: &CancellationToken,
    ) -> Result<(), ReadError> {
        if !self.focused {
            let owner = self.aliases.remove(task);
            *self = Self {
                focused: true,
                ..Self::default()
            };
            let id = if alias {
                match owner {
                    Some(Some(id)) => id,
                    Some(None) => return Err(ReadError::Identity),
                    None => return Ok(()),
                }
            } else {
                task.to_owned()
            };
            self.groups.insert(id, Vec::new());
            cursor.replay(
                cancel,
                |ty| ty == JournalEventType::AgentSpawned,
                |pos, event| {
                    if event.session_id.as_deref() == Some(session) {
                        self.insert(pos, event, task);
                    }
                },
            )?;
        }
        if self.overflow {
            return Err(ReadError::Read(io::ErrorKind::InvalidData));
        }
        if self.spawns > MAX_SLOTS {
            return Err(ReadError::Identity);
        }
        if self.spawns == 0 {
            self.groups.clear();
            return Ok(());
        }
        cursor.replay(cancel, fanout_event, |pos, event| {
            if event.session_id.as_deref() != Some(session) {
                return;
            }
            if event.event_type == JournalEventType::AgentSpawned
                && event
                    .metadata
                    .as_ref()
                    .and_then(|m| m["fanout_slot"]["group_id"].as_str())
                    .is_some_and(|id| self.groups.contains_key(id))
            {
                return;
            }
            self.insert(pos, event, task);
        })?;
        if self.overflow {
            return Err(ReadError::Read(io::ErrorKind::InvalidData));
        }
        Ok(())
    }

    fn lookup(
        &mut self,
        cursor: &mut ProjectionCursor,
        task: &str,
        alias: bool,
    ) -> Result<Option<&mut Group>, ReadError> {
        let id = if alias {
            let Some(known) = self.aliases.get(task) else {
                return Ok(None);
            };
            known.as_deref().ok_or(ReadError::Identity)?
        } else {
            task
        };
        let Some(slots) = self.groups.get(id) else {
            return Ok(None);
        };
        if slots.len() > MAX_SLOTS {
            return Err(ReadError::Identity);
        }
        let mut positions = Vec::new();
        for (key, spawn) in slots {
            // An appended conflicting spawn must also invalidate a warm group.
            if self.aliases.get(&key.0).and_then(Option::as_deref) != Some(id) {
                return Err(ReadError::Identity);
            }
            positions.push(*spawn);
            if let Some((_, terminal)) = self.terminal.get(key) {
                positions.push(*terminal);
                if let Some((_, text)) = self.transcripts.get(key) {
                    positions.push(*text);
                }
            }
        }
        if !self
            .last
            .as_ref()
            .is_some_and(|last| last.positions == positions)
        {
            self.last = self.materialize(cursor, id, positions)?;
        }
        Ok(self.last.as_mut())
    }

    fn materialize(
        &self,
        cursor: &mut ProjectionCursor,
        group_id: &str,
        positions: Vec<RecordPosition>,
    ) -> Result<Option<Group>, ReadError> {
        let mut owner = None;
        let mut recovered = Vec::new();
        let mut observed = 0;
        let mut seen = HashSet::new();
        let mut runs = HashSet::new();
        for (key, pos) in &self.groups[group_id] {
            let (run_id, agent_id) = key;
            let metadata = cursor
                .read_record(*pos)?
                .metadata
                .ok_or(ReadError::Identity)?;
            let identity = metadata.get("fanout_slot").ok_or(ReadError::Identity)?;
            let slot: AgentFanoutSlotIdentity =
                serde_json::from_value(identity.clone()).map_err(|_| ReadError::Identity)?;
            let slot = AgentFanoutSlotIdentity::new(
                slot.group_id,
                slot.target_count,
                slot.slot_index,
                slot.slot_id,
            )
            .map_err(|_| ReadError::Identity)?;
            let parent = metadata["parent_run_id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or(ReadError::Identity)?;
            let owner_key = (parent.to_owned(), slot.target_count);
            if owner
                .replace(owner_key.clone())
                .is_some_and(|known| known != owner_key)
                || !seen.insert(slot.slot_index)
                || !runs.insert(run_id)
            {
                return Err(ReadError::Identity);
            }
            let terminal = match self.terminal.get(key) {
                Some((_, pos)) => Some(
                    cursor
                        .read_record(*pos)?
                        .metadata
                        .ok_or(ReadError::Identity)?,
                ),
                None => None,
            };
            let status = match &terminal {
                Some(meta) => meta["status"].as_str().ok_or(ReadError::Identity)?,
                None => WorkUnitStatus::Unavailable.as_str(),
            };
            // Resumable observations are not delivery evidence, even when
            // a transcript contains progress text. Keep confirmed siblings.
            if terminal.is_none() || matches!(status, "paused" | "waiting") {
                recovered.push(json!({
                    "slot_index": slot.slot_index, "id": slot.slot_id,
                    "agent_id": agent_id, "run_id": run_id,
                    "result": {"result_family": AgentToolResultFamily::ChildResult,
                        "status": status, "agent_id": agent_id, "run_id": run_id},
                }));
                continue;
            }
            let terminal = terminal.as_ref().ok_or(ReadError::Identity)?;
            if !matches!(status, "completed" | "failed" | "cancelled" | "interrupted") {
                return Err(ReadError::Identity);
            }
            observed += 1;
            let usable = |text: &&str| !text.trim().is_empty() && !is_journal_content_marker(text);
            let transcript;
            let result = if let Some(text) = terminal["full_text"].as_str().filter(usable) {
                Some(text)
            } else if let Some((_, pos)) = self.transcripts.get(key) {
                transcript = cursor
                    .read_record(*pos)?
                    .transcript_item
                    .ok_or(ReadError::Identity)?;
                transcript.message["content"].as_str().filter(usable)
            } else {
                None
            };
            let reason = terminal["finish_reason"].as_str();
            let status = if status == "completed" && agent_completion_is_interrupted(reason) {
                "interrupted"
            } else {
                status
            };
            let mut row = json!({
                "slot_index": slot.slot_index, "id": slot.slot_id,
                "agent_id": agent_id, "run_id": run_id,
                "result": {
                    "result_family": AgentToolResultFamily::ChildResult,
                    "agent_id": agent_id, "run_id": run_id,
                    "status": status, "finish_reason": reason,
                    "metrics_completeness": terminal["metrics_completeness"].as_str().unwrap_or("recorded"),
                },
            });
            if let Some(body) = result {
                row["result"]["result"] = json!(body);
            }
            recovered.push(row);
        }
        let (_, target_count) = owner.ok_or(ReadError::Identity)?;
        recovered.sort_by_key(|slot| slot["slot_index"].as_u64());
        if observed == 0 {
            return Ok(None);
        }
        let mut output = json!({
            "type": "agent_fanout_group",
            "group_id": group_id,
            "title": group_id,
            "target_count": target_count,
            "recovery": {
                "source": "session_journal",
                "runtime_binding_required": false,
                "get_results_call": format!("agent_fanout(action='get_results', group_id={})", json!(group_id)),
                "do_not_rerun_when_user_asks_for_results": true,
            },
            "observed_terminal_slots": observed,
            "hint": "Read-only session history, not a live control handle. Unavailable slots have no confirmed terminal result.",
        });
        output["results"] = Value::Array(recovered);
        // Govern the complete historical group before any result or task-output
        // window. Both routes share the same safety owner as live fanout.
        let _ = astra_turn_core::safety_middleware::sanitize_tool_json_for_llm(&mut output);
        cache_fanout_result_versions(&mut output);
        // Missing history is not evidence that the entire group has stopped.
        if observed == target_count {
            output["active"] = json!(0);
            output["terminal"] = json!(observed);
        }
        // Count governed bodies before paging. A terminal event can outlive
        // its text (for example when journal privacy is enabled).
        let delivered = output["results"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| agent_tool_normal_result_available(&row["result"]))
            .count();
        output["provenance"] = json!({"source": "session_journal", "target_count": target_count,
            "normal_results_available": delivered, "slots_without_normal_result": target_count - delivered});
        let status = if observed < target_count {
            WorkUnitStatus::Unavailable
        } else if delivered == target_count {
            WorkUnitStatus::Completed
        } else {
            WorkUnitStatus::CompletedWithIssues
        };
        output["status"] = json!(status.as_str());
        output["incomplete_results"] = json!(target_count - delivered);
        Ok(Some(Group {
            positions,
            id: group_id.to_owned(),
            status,
            output,
            task_view: None,
        }))
    }
}

#[derive(Default)]
struct SessionIndex {
    cursor: ProjectionCursor,
    index: Index,
}

struct SharedResultCache {
    state: tokio::sync::Mutex<Option<(LocalJournalSource, SessionIndex)>>,
    worker: Arc<tokio::sync::Semaphore>,
}

impl Default for SharedResultCache {
    fn default() -> Self {
        Self {
            state: tokio::sync::Mutex::new(None),
            worker: Arc::new(tokio::sync::Semaphore::new(1)),
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct ResultCache(
    Arc<SharedResultCache>,
    #[cfg(test)] pub(super) Arc<std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>>,
);

#[cfg(test)]
impl ResultCache {
    pub(super) async fn lock_for_test(&self) -> impl Drop + '_ {
        self.0.state.lock().await
    }
}

impl ToolExecutor {
    // Check access on every call, even when the last projection is warm.
    async fn read_journal_group<T: Send + 'static>(
        &self,
        task: String,
        alias: bool,
        render: impl FnOnce(&mut Group) -> T + Send + 'static,
    ) -> Result<Option<T>, ReadError> {
        let Some(session) = self.active_session_id() else {
            return Ok(None);
        };
        let session = session.trim().to_owned();
        if self.read_only_execution
            || self
                .spawn_context
                .as_ref()
                .and_then(|ctx| ctx.spawner.current_session_id())
                .is_some_and(|bound| bound != session)
        {
            return Ok(None);
        }
        let source = LocalJournalSource::new(&session)?;
        #[cfg(test)]
        let on_record = self.journal_results.1.clone();
        // Hold the permit until the blocking worker exits, even if its async
        // observer times out. Otherwise retries can accumulate orphan workers.
        let worker_permit = self
            .journal_results
            .0
            .worker
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ReadError::Read(io::ErrorKind::Other))?;
        // Acquire before scheduling so concurrent readers don't occupy the
        // blocking pool while waiting for the first cold read.
        let mut cache = self.journal_results.0.state.lock().await;
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        // Only the async observer holds the lock and publishes the finished index.
        // Leave an empty, source-bound marker in the cache while scanning. If
        // the observer is cancelled or any read fails, the invalid index is
        // discarded but a previously observed journal is not forgotten.
        let existing = cache.as_mut().filter(|(key, _)| *key == source);
        let had_snapshot = existing.is_some();
        let mut state = existing
            .map(|(_, state)| std::mem::take(state))
            .unwrap_or_default();
        if !had_snapshot {
            *cache = None;
        }
        let (result, next) = tokio::task::spawn_blocking(move || {
            let _worker_permit = worker_permit;
            let covered = if alias {
                state.index.aliases.contains_key(&task)
            } else {
                state.index.groups.contains_key(&task)
            };
            if state.index.focused && !covered {
                state = SessionIndex::default();
            }
            let previous_spawns = state.index.spawns;
            let scan = source.refresh(
                &mut state.cursor,
                &mut state.index,
                &cancel,
                fanout_event,
                |index, pos, event| {
                    #[cfg(test)]
                    if let Some(hook) = on_record.get() {
                        hook();
                    }
                    if event.session_id.as_deref() == Some(&session) {
                        index.insert(pos, event, &task);
                    }
                },
            );
            match scan {
                Err(e) if e.kind() == io::ErrorKind::NotFound && !had_snapshot => {
                    return Ok((Ok(None), None));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Ok((
                        Err(ReadError::Read(io::ErrorKind::WouldBlock)),
                        Some((source, state)),
                    ));
                }
                other => other?,
            }
            if cancel.is_cancelled() {
                return Err(ReadError::Read(io::ErrorKind::Interrupted));
            }
            let index = &mut state.index;
            let recovery = if index.overflow || (index.focused && index.spawns != previous_spawns) {
                index.recover_focus(&mut state.cursor, &session, &task, alias, &cancel)
            } else {
                Ok(())
            };
            let group = recovery.and_then(|()| index.lookup(&mut state.cursor, &task, alias));
            if let Err(error) = source.validate(&state.cursor) {
                // Keep only the fact that this session previously had a journal;
                // never reuse the invalid snapshot after a failed validation.
                return Ok((Err(error.into()), Some((source, SessionIndex::default()))));
            }
            let result = match group {
                Ok(group) => group.map(render),
                Err(error) => {
                    return Ok((Err(error), Some((source, SessionIndex::default()))));
                }
            };
            if index.oversized_key {
                return Ok((Ok(result), Some((source, SessionIndex::default()))));
            }
            if index.entries() > MAX_CACHED_ENTRIES {
                let Some(id) = index.last.as_ref().map(|g| g.id.clone()) else {
                    return Ok((Ok(result), Some((source, SessionIndex::default()))));
                };
                index.focus(&id);
            }
            if index.last.as_ref().is_some_and(|g| {
                g.positions.iter().map(|p| p.bytes()).sum::<u64>() > MAX_CACHED_GROUP_BYTES
                    || g.task_view
                        .as_ref()
                        .is_some_and(|view| view.heap_bytes() as u64 > MAX_CACHED_GROUP_BYTES)
            }) {
                index.last = None;
            }
            Ok((Ok(result), Some((source, state))))
        })
        .await
        .map_err(|_| ReadError::Read(io::ErrorKind::Other))??;
        *cache = next;
        result
    }

    pub(super) async fn journal_result_page(
        &self,
        id: String,
        options: FanoutResultReadOptions,
    ) -> Option<String> {
        self.read_journal_group(id, false, move |group| {
            options
                .render_page(&group.output)
                .unwrap_or_else(|error| error)
        })
        .await
        .unwrap_or_else(|error| Some(error.render()))
    }

    pub(super) async fn journal_fanout_task_output_snapshot(
        &self,
        task_id: &str,
        offset: u64,
        max_bytes: usize,
    ) -> Result<Option<FanoutTaskOutputProjection>, String> {
        self.read_journal_group(task_id.to_owned(), true, move |group| {
            let view = group.task_view.get_or_insert_with(|| {
                SafeOutputProjection::new(
                    redact_credentials_for_display(&group.output.to_string()).0,
                )
            });
            let (chunk, end, total_bytes, total_lines) = view.window(offset as usize, max_bytes);
            let group_id = &group.id;
            FanoutTaskOutputProjection {
                group_id: group_id.clone(),
                live_revision: None,
                snapshot: BgTaskOutputSnapshot {
                    kind: "agent fanout".into(),
                    title: Some(group_id.clone()),
                    output: chunk,
                    end_offset: end as u64,
                    total_bytes: total_bytes as u64,
                    total_lines: total_lines as u64,
                    status: group.status,
                    output_ref: format!("agent_fanout:{group_id}"),
                    output_revision: None,
                    projection: Default::default(),
                    output_complete: None,
                },
            }
        })
        .await
        .map_err(ReadError::render)
    }
}
