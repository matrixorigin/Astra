//! Local, disposable fanout lookup. Only locations survive indexing; keep one
//! redacted group for paging. No task authority is reconstructed here.
use super::{BgTaskOutputSnapshot, FanoutTaskOutputProjection, ToolExecutor, WorkUnitStatus};
use astra_runtime::orchestration::agent_tool::FanoutResultReadOptions;
use astra_services::session_journal::{
    JournalEvent, JournalEventType, is_journal_content_marker,
    projection::{LocalJournalSource, ProjectionCursor, RecordPosition},
};
use astra_text_utils::credential_redaction::{
    SafeOutputProjection, redact_credentials_for_display,
};
use astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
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
    ) -> Option<&mut Group> {
        let id = if alias {
            self.aliases.get(task)?.as_deref()?
        } else {
            task
        };
        let slots = self.groups.get(id)?;
        if slots.len() > MAX_SLOTS {
            return None;
        }
        let mut positions = Vec::new();
        for (key, spawn) in slots {
            // An appended conflicting spawn must also invalidate a warm group.
            if self.aliases.get(&key.0)?.as_deref() != Some(id) {
                return None;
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
            self.last = Some(self.materialize(cursor, id, positions)?);
        }
        self.last.as_mut()
    }

    fn materialize(
        &self,
        cursor: &mut ProjectionCursor,
        group_id: &str,
        positions: Vec<RecordPosition>,
    ) -> Option<Group> {
        let mut owner = None;
        let mut recovered = Vec::new();
        let mut observed = 0;
        let mut seen = HashSet::new();
        let mut runs = HashSet::new();
        for (key, pos) in self.groups.get(group_id)? {
            let (run_id, agent_id) = key;
            let metadata = cursor.read_record(*pos).ok()?.metadata?;
            let identity = metadata.get("fanout_slot")?;
            let slot: AgentFanoutSlotIdentity = serde_json::from_value(identity.clone()).ok()?;
            let slot = AgentFanoutSlotIdentity::new(
                slot.group_id,
                slot.target_count,
                slot.slot_index,
                slot.slot_id,
            )
            .ok()?;
            let parent = metadata["parent_run_id"]
                .as_str()
                .filter(|id| !id.is_empty())?;
            let owner_key = (parent.to_owned(), slot.target_count);
            if owner
                .replace(owner_key.clone())
                .is_some_and(|known| known != owner_key)
                || !seen.insert(slot.slot_index)
                || !runs.insert(run_id)
            {
                return None;
            }
            let terminal = match self.terminal.get(key) {
                Some((_, pos)) => Some(cursor.read_record(*pos).ok()?.metadata?),
                None => None,
            };
            let status = match &terminal {
                Some(meta) => meta["status"].as_str()?,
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
            let terminal = terminal.as_ref()?;
            if !matches!(status, "completed" | "failed" | "cancelled" | "interrupted") {
                return None;
            }
            observed += 1;
            let usable = |text: &&str| !text.trim().is_empty() && !is_journal_content_marker(text);
            let transcript;
            let result = if let Some(text) = terminal["full_text"].as_str().filter(usable) {
                Some(text)
            } else if let Some((_, pos)) = self.transcripts.get(key) {
                transcript = cursor.read_record(*pos).ok()?.transcript_item?;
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
        let (_, target_count) = owner?;
        recovered.sort_by_key(|slot| slot["slot_index"].as_u64());
        if observed == 0 {
            return None;
        }
        let status = if observed < target_count {
            WorkUnitStatus::Unavailable
        } else if recovered.iter().all(|slot| slot["status"] == "completed") {
            WorkUnitStatus::Completed
        } else {
            WorkUnitStatus::CompletedWithIssues
        };
        let mut output = json!({
            "type": "agent_fanout_group",
            "group_id": group_id,
            "title": group_id,
            "status": status.as_str(),
            "target_count": target_count,
            "recovered_slots": recovered,
            "recovery": {
                "source": "session_journal",
                "runtime_binding_required": false,
                "get_results_call": format!("agent_fanout(action='get_results', group_id='{group_id}')"),
                "do_not_rerun_when_user_asks_for_results": true,
            },
            "observed_terminal_slots": observed,
            "hint": "Read-only session history, not a live control handle. Unavailable slots have no confirmed terminal result.",
        });
        // Before any cursor or JSON escaping: a credential may straddle pages.
        astra_text_utils::credential_redaction::redact_credentials_in_json_with_embedded_json(
            &mut output,
        );
        Some(Group {
            positions,
            id: group_id.to_owned(),
            status,
            output,
            task_view: None,
        })
    }
}

#[derive(Default)]
struct SessionIndex {
    cursor: ProjectionCursor,
    index: Index,
}

#[derive(Clone, Default)]
pub(super) struct ResultCache(Arc<tokio::sync::Mutex<Option<(LocalJournalSource, SessionIndex)>>>);

impl ToolExecutor {
    // Check access on every call, even when the last projection is warm.
    async fn read_journal_group<T: Send + 'static>(
        &self,
        task: String,
        alias: bool,
        render: impl FnOnce(&mut Group) -> T + Send + 'static,
    ) -> Option<T> {
        let session = self.active_session_id()?.trim().to_owned();
        if self.read_only_execution
            || self
                .spawn_context
                .as_ref()
                .and_then(|ctx| ctx.spawner.current_session_id())
                .is_some_and(|bound| bound != session)
        {
            return None;
        }
        let source = LocalJournalSource::new(&session).ok()?;
        // Acquire before scheduling so concurrent readers don't occupy the
        // blocking pool while waiting for the first cold read.
        let mut cache = self.journal_results.0.lock().await;
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        // Only the async observer holds the lock and publishes the finished index.
        let mut state = cache
            .take()
            .filter(|(key, _)| *key == source)
            .map(|(_, s)| s)
            .unwrap_or_default();
        let (result, next) = tokio::task::spawn_blocking(move || {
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
                source
                    .refresh(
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
                            if event.session_id.as_deref() == Some(&session) {
                                index.insert(pos, event);
                            }
                        },
                    )
                    .ok()?;
                if !state.index.focused || state.index.spawns == previous_spawns {
                    break;
                }
                // New membership requires checking discarded aliases and earlier receipts.
                state = SessionIndex::default();
            }
            if cancel.is_cancelled() {
                return None;
            }
            let index = &mut state.index;
            let result = index.lookup(&mut state.cursor, &task, alias).map(render);
            source.validate(&state.cursor).ok()?;
            if index.oversized_key {
                return Some((result, None));
            }
            if index.spawns + index.aliases.len() + index.terminal.len() + index.transcripts.len()
                > 8192
            {
                let Some(id) = index.last.as_ref().map(|g| g.id.clone()) else {
                    return Some((result, None));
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
            Some((result, Some((source, state))))
        })
        .await
        .ok()??;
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
            out.to_string()
        })
        .await
    }

    pub(super) async fn journal_fanout_task_output_snapshot(
        &self,
        task_id: &str,
        offset: u64,
        max_bytes: usize,
    ) -> Option<FanoutTaskOutputProjection> {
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
    }
}
