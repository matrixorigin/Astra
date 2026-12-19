//! Local, disposable fanout lookup. Only locations survive indexing; keep one
//! redacted group for paging. No task authority is reconstructed here.
use super::{BgTaskOutputSnapshot, FanoutTaskOutputProjection, ToolExecutor, WorkUnitStatus};
use astra_core::ErrorKind;
use astra_runtime::orchestration::agent_tool::FanoutResultReadOptions;
use astra_services::session_journal::{
    JournalEvent, JournalEventType, is_journal_content_marker,
    projection::{LocalJournalSource, ProjectionCursor, RecordPosition},
};
use astra_text_utils::credential_redaction::{
    SafeOutputProjection, redact_credentials_for_display,
};
use astra_turn_core::orchestration::agent_result_wire::agent_tool_error_body;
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

const MAX_SLOTS: usize = astra_tools::agent_tool_contract::AGENT_FANOUT_MAX_TARGET_COUNT as usize;
const MAX_CACHED_GROUP_BYTES: u64 = 8 * 1024 * 1024;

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

    fn insert(&mut self, position: RecordPosition, event: JournalEvent) {
        let latest = |map: &mut Latest, key: Child| {
            self.oversized_key |= key.0.len() + key.1.len() + event.ts.len() > 512;
            // Match the stable chronological ordering of read_journal, even
            // when transcript and completion batches arrive out of order.
            if map.get(&key).is_none_or(|(ts, _)| ts <= &event.ts) {
                map.insert(key, (event.ts, position));
            }
        };
        if event.event_type == JournalEventType::TranscriptItem {
            if let Some(item) = event.transcript_item
                && item.message["role"] == "assistant"
            {
                latest(&mut self.transcripts, (item.run_id, item.agent_id));
            }
            return;
        }
        let Some(meta) = event.metadata else { return };
        let (Some(run), Some(agent)) = (meta["run_id"].as_str(), meta["agent_id"].as_str()) else {
            return;
        };
        let child = (run.to_owned(), agent.to_owned());
        if event.event_type == JournalEventType::AgentTerminated {
            latest(&mut self.terminal, child);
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
            self.oversized_key |= run.len() + agent.len() + id.len() > 512;
            for alias in [run, agent, id] {
                let known = self
                    .aliases
                    .entry(alias.to_owned())
                    .or_insert_with(|| Some(id.into()));
                if known.as_deref() != Some(id) {
                    *known = None;
                }
            }
            // One extra entry permanently marks an overfull group as invalid.
            let slots = self.groups.entry(id.into()).or_default();
            if slots.len() <= MAX_SLOTS {
                slots.push((child, position));
                self.spawns += 1;
            }
        }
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
                    "status": status, "result": null,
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
            recovered.push(json!({
                "slot_index": slot.slot_index,
                "id": slot.slot_id,
                "agent_id": agent_id,
                "run_id": run_id,
                "status": status,
                "terminal_reason": terminal["finish_reason"].as_str(),
                "metrics_completeness": terminal["metrics_completeness"].as_str().unwrap_or("recorded"),
                "result": result,
            }));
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
            "recovered_slots": recovered,
            "recovery": {
                "source": "session_journal",
                "runtime_binding_required": false,
                "get_results_call": format!("agent_fanout(action='get_results', group_id={})", json!(group_id)),
                "do_not_rerun_when_user_asks_for_results": true,
            },
            "observed_terminal_slots": observed,
            "hint": "Read-only session history, not a live control handle. Unavailable slots have no confirmed terminal result.",
        });
        // Govern the complete historical group before any result or task-output
        // window. Both routes share the same safety owner as live fanout.
        let _ = astra_turn_core::safety_middleware::sanitize_tool_json_for_llm(&mut output);
        // Count governed bodies before paging. A terminal event can outlive
        // its text (for example when journal privacy is enabled).
        let delivered = output["recovered_slots"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|slot| {
                slot["status"] == "completed"
                    && !astra_turn_core::orchestration::types::agent_completion_is_interrupted(
                        slot["terminal_reason"].as_str(),
                    )
                    && slot["result"]
                        .as_str()
                        .is_some_and(|text| !text.trim().is_empty())
            })
            .count();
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
            loop {
                let previous_spawns = state.index.spawns;
                let scan = source.refresh(
                    &mut state.cursor,
                    &mut state.index,
                    &cancel,
                    |ty| {
                        matches!(
                            ty,
                            JournalEventType::AgentSpawned
                                | JournalEventType::AgentTerminated
                                | JournalEventType::TranscriptItem
                        )
                    },
                    |index, pos, event| {
                        #[cfg(test)]
                        if let Some(hook) = on_record.get() {
                            hook();
                        }
                        if event.session_id.as_deref() == Some(&session) {
                            index.insert(pos, event);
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
                if !state.index.focused || state.index.spawns == previous_spawns {
                    break;
                }
                // New membership requires checking discarded aliases and earlier receipts.
                state = SessionIndex::default();
            }
            if cancel.is_cancelled() {
                return Err(ReadError::Read(io::ErrorKind::Interrupted));
            }
            let index = &mut state.index;
            let group = index.lookup(&mut state.cursor, &task, alias);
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
            if index.spawns + index.aliases.len() + index.terminal.len() + index.transcripts.len()
                > 8192
            {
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
            let rows = group.output["recovered_slots"].as_array().unwrap();
            let slots = match options.window_recovered_slots(&group.id, rows) {
                Ok(slots) => slots,
                Err(error) => return error,
            };
            let mut out = json!({});
            for (key, value) in group.output.as_object().unwrap() {
                if key != "recovered_slots" {
                    out[key] = value.clone();
                }
            }
            out["recovered_slots"] = Value::Array(slots);
            let page = out.to_string();
            if page.len() > 65_536 {
                return agent_tool_error_body(
                    None,
                    "Fanout page metadata exceeds the delivery limit",
                    Some(ErrorKind::ResourceLimit),
                )
                .to_string();
            }
            page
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
                    output_complete: None,
                },
            }
        })
        .await
        .map_err(ReadError::render)
    }
}
