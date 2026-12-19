//! Request-local projection of a grant-checked session index. Optional reads
//! overlap normal request preparation and never hold up model dispatch.
use super::{AgenticLoopState, BUILTIN_TOOL_CONTRACTS, ServerAgenticLoopHost, tool_schema_name};
use crate::turn::cloud::memoria_compact::OPTIONAL_MEMORY_READS;
use astra_tools::memoria::{IndexError, OpeningIndex};
use astra_turn_core::{
    cache_placement::CacheCapability, context_assembly_trace::PromptMemoryLookup,
    context_sources::MemoryEntry,
};
use astra_turn_types::MemoryRetrievalOutcome;
use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::sync::Arc;
use tokio_util::task::AbortOnDropHandle;

pub(super) type Read = Shared<BoxFuture<'static, Snapshot>>;

/// A normal request samples the optional read at bind time. A compaction
/// pass already has the exact set of entries to rebind.
pub(super) enum Input<'a> {
    Current(&'a mut Snapshot),
    Bound(&'a [MemoryEntry]),
}

#[derive(Clone, Default)]
pub(super) struct Snapshot {
    pub entries: Arc<[MemoryEntry]>,
    pub issue: Option<String>,
    pub trace: PromptMemoryLookup,
    index: Option<Arc<astra_memoria::ContextIndex>>,
}

impl Snapshot {
    fn skipped(outcome: MemoryRetrievalOutcome, reason: impl ToString) -> Self {
        Self {
            issue: Some(reason.to_string()),
            trace: PromptMemoryLookup {
                outcome,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn failed(reason: IndexError) -> Self {
        let outcome = match reason {
            IndexError::Changed => MemoryRetrievalOutcome::Invalidated,
            _ => MemoryRetrievalOutcome::Unavailable,
        };
        Self::skipped(outcome, reason)
    }

    pub fn is_current(&self) -> bool {
        self.index
            .as_deref()
            .is_none_or(astra_memoria::ContextIndex::is_current)
    }

    /// A continuation can cross a local write while waiting for the provider.
    /// Drop the retired projection without starting another grant or list read.
    pub(super) fn check_retry(
        &self,
        messages: &mut Vec<serde_json::Value>,
        prompt: &mut astra_turn_core::context_assembly_trace::SystemPromptBreakdown,
    ) {
        if !self.is_current() {
            remove_projection(messages);
            let changed = Self::failed(IndexError::Changed);
            prompt.memory_opening_issue = changed.issue;
            prompt.memory_index = changed.trace;
        }
    }

    fn from_index(result: Result<OpeningIndex, IndexError>) -> Self {
        let index = match result {
            Ok(index) => index,
            Err(reason) => return Self::failed(reason),
        };
        let issue = index
            .partial
            .map(|(page, reason)| format!("{page} · {reason}"));
        let entries = index
            .notes
            .iter()
            .map(|note| {
                let excerpt = if note.truncated { " excerpt" } else { "" };
                let (text, source) = match (note.is_topic, &note.project) {
                    (true, project) => {
                        let scope = if project.is_some() {
                            "Project"
                        } else {
                            "Preference"
                        };
                        (
                            format!("{scope} topic: {}", note.content),
                            MemoryEntry::TOPIC,
                        )
                    }
                    (false, Some(name)) => (
                        format!("Saved project{excerpt} ({name}): {}", note.content),
                        MemoryEntry::PROJECT,
                    ),
                    (false, None) => (
                        format!("Saved preference{excerpt}: {}", note.content),
                        MemoryEntry::PROFILE,
                    ),
                };
                let mut entry = MemoryEntry::new(text)
                    .with_memory_identity(&note.memory_id, &note.memory_type)
                    .with_source(source);
                entry.preview_range.start = entry.content.len() - note.content.len();
                entry.profile_cursor = note.profile_cursor;
                entry
            })
            .collect();
        Self {
            entries,
            trace: PromptMemoryLookup {
                outcome: if issue.is_some() {
                    MemoryRetrievalOutcome::Partial
                } else {
                    MemoryRetrievalOutcome::Complete
                },
                available: index.notes.len(),
                reused: index.reused,
            },
            issue,
            index: Some(index.index),
        }
    }
}

impl ServerAgenticLoopHost {
    /// Start alongside the normal run setup only after execution admission.
    /// Auto routing and later steering can still start at model selection.
    pub(in crate::server) fn prefetch_admitted_memory(&mut self, state: &AgenticLoopState) {
        if self.admitted_model_execution.is_some() {
            self.start_memory_read(state);
        }
    }

    /// Both the reusable index and one-off compaction notes are optional.
    /// Never read them through a disabled tool or a required-only provider.
    pub(super) fn allows_memory_context(
        &self,
        state: &AgenticLoopState,
        capability: Option<CacheCapability>,
    ) -> bool {
        self.memoria_client.is_some()
            && !state.skills.request_constraints.memory_disabled
            && !state.restricted_tools.contains("memory")
            && !self.organizing_memory(state)
            && capability
                .is_none_or(|cap| cap.should_inject_volatile_on_round(state.current_round_index))
            && crate::turn::agentic::tool_interception::runtime_allows_tool(state, "memory")
    }

    pub(super) fn start_memory_read(&mut self, state: &AgenticLoopState) {
        let (Some(runtime), Some(executor)) = (&self.opening_memory, &state.runtime_tool_executor)
        else {
            return;
        };
        // One attempt per human input, including failures and eviction. A
        // busy server must not turn tool continuations into a refresh loop.
        if self.memory_read.is_some() {
            return;
        }
        let capability = self.admitted_model_execution.as_ref().map(|model| {
            CacheCapability::from_explicit_or_provider(
                crate::turn::llm::context::cache_capability_from_model_metadata(
                    model.cache_capability,
                ),
                &model.provider,
            )
        });
        if !self.allows_memory_context(state, capability) || !executor.tool_runtime_ready("memory")
        {
            return;
        }
        let Some(schema) = self
            .admission_tool_schemas
            .iter()
            .chain(&self.tool_schemas)
            .chain(&self.deferred_tool_schemas)
            .find(|schema| tool_schema_name(schema) == Some("memory"))
        else {
            return;
        };
        let registry =
            BUILTIN_TOOL_CONTRACTS.get_or_init(astra_runtime_env::ToolRegistry::builtins);
        if !self
            .admission_snapshot(std::slice::from_ref(schema), registry)
            .decision("memory")
            .visible
        {
            return;
        }
        let runtime = runtime.clone();
        let executor = executor.clone();
        self.memory_read = Some(schedule_read(&OPTIONAL_MEMORY_READS, async move {
            executor.opening_memory(&runtime).await
        }));
    }

    pub(super) fn memory_for_request(
        &mut self,
        state: &AgenticLoopState,
        allowed: bool,
    ) -> Snapshot {
        // A temporary tool restriction suppresses this projection. Only a
        // new user input starts a new lookup, even if the surface reopens.
        if !allowed {
            return Snapshot::default();
        }
        self.start_memory_read(state);
        let Some(read) = &self.memory_read else {
            return Snapshot::default();
        };
        let reused = read.peek().is_some();
        let Some(mut snapshot) = read.clone().now_or_never() else {
            return Snapshot::skipped(
                MemoryRetrievalOutcome::Pending,
                "Memory check still in progress. This request continued without it.",
            );
        };
        if !snapshot.is_current() {
            return Snapshot::failed(IndexError::Changed);
        }
        snapshot.trace.reused |= reused && snapshot.index.is_some();
        snapshot
    }
}

fn schedule_read(
    capacity: &'static tokio::sync::Semaphore,
    read: impl Future<Output = Result<OpeningIndex, IndexError>> + Send + 'static,
) -> Read {
    let Ok(permit) = capacity.try_acquire() else {
        return futures_util::future::ready(Snapshot {
            issue: Some("Skipped the memory check while the server was busy.".into()),
            ..Default::default()
        })
        .boxed()
        .shared();
    };
    let task = AbortOnDropHandle::new(tokio::spawn(async move {
        let _permit = permit;
        Snapshot::from_index(read.await)
    }));
    task.map(|result| result.unwrap_or_else(|_| Snapshot::failed(IndexError::Unavailable)))
        .boxed()
        .shared()
}

pub(super) fn remove_projection(messages: &mut Vec<serde_json::Value>) {
    messages.retain(|m| crate::turn::wire_assembly::memory_context_text(m).is_none());
}

/// Observe the selected wire candidate after all compaction and retries. A
/// candidate from the binder alone is insufficient evidence of delivery.
pub(super) fn record_visible_memory(
    messages: &[serde_json::Value],
    expected: Option<&str>,
    organization: Option<&super::memory_organization::Input>,
    prompt: &mut astra_turn_core::context_assembly_trace::SystemPromptBreakdown,
    manifest: Option<&mut serde_json::Value>,
) {
    use crate::turn::wire_assembly::memory_context_text;
    use serde_json::json;
    let mut delivered = messages.iter().filter_map(memory_context_text);
    match (expected, delivered.next()) {
        (Some(expected), Some(text)) if text == expected && delivered.next().is_none() => {}
        (_, None) => prompt.repository_memories.clear(),
        _ => {
            prompt.repository_memories.clear();
            prompt.memory_admission_recorded = false;
        }
    }
    if let Some(input) = organization {
        input.record_excerpts(messages, prompt);
    }
    prompt.memory_history = visible_tool_evidence(messages);
    if let Some(context) = manifest.and_then(|m| m.get_mut("memory_context")) {
        let notes = prompt.admitted_memories();
        context["prompt_entry_count"] = json!(notes.map(<[_]>::len));
        let entries = notes.map(|notes| {
            notes
                .iter()
                .map(|note| {
                    json!({
                        "id": note.memory_id,
                        "type": note.memory_type,
                        "tokens": note.tokens,
                        "is_topic": note.is_topic,
                    })
                })
                .collect::<Vec<_>>()
        });
        context["prompt_entries"] = json!(entries);
        context["index"] = json!(prompt.memory_index);
        context["compaction"] = json!(prompt.compaction_memory);
        context["history"] = json!(prompt.memory_history);
        if organization.is_some() {
            context["delivery"] = json!(if prompt.memory_organization.is_some() {
                "organization_snapshot"
            } else {
                "unconfirmed"
            });
            context["organization"] = json!(prompt.memory_organization);
        }
    }
}

fn visible_tool_evidence(
    messages: &[serde_json::Value],
) -> astra_turn_core::context_assembly_trace::MemoryToolEvidence {
    use astra_turn_core::tool_result_storage::TOOL_RESULT_TOOL_NAME_FIELD;
    use serde_json::Value;
    let mut evidence = astra_turn_core::context_assembly_trace::MemoryToolEvidence::default();
    // Prefer the newest results. Never parse arbitrary user text, scan a
    // persisted artifact or rerun a tool to reconstruct a missing result.
    let mut budget = 64 * 1024;
    for message in messages.iter().rev().filter(|m| {
        m.get(TOOL_RESULT_TOOL_NAME_FIELD).and_then(Value::as_str) == Some("memory")
            && m["role"] == "tool"
    }) {
        evidence.results += 1;
        let Some(text) = message["content"]
            .as_str()
            .filter(|text| text.len() <= budget)
        else {
            evidence.incomplete = true;
            continue;
        };
        budget -= text.len();
        let Ok(data) = serde_json::from_str::<Value>(text) else {
            evidence.incomplete = true;
            continue;
        };
        let rows = match astra_memoria::strict_recall_entries(&data) {
            Ok(rows) => rows,
            Err(_) if astra_memoria::usable_read(&data) => std::slice::from_ref(&data),
            Err(_) => continue,
        };
        for row in rows {
            // Mutation receipts can name an ID without showing the note.
            if !row["content"]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty())
            {
                continue;
            }
            let Some(id) = astra_memoria::memory_result_id(row)
                .filter(|id| astra_tools::memoria::safe_memory_context_id(id))
            else {
                evidence.incomplete = true;
                continue;
            };
            if evidence.ids.iter().any(|seen| seen == id) {
                continue;
            }
            if evidence.ids.len() >= 16 {
                evidence.incomplete = true;
                break;
            }
            evidence.ids.push(id.to_owned());
        }
    }
    evidence
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turn::wire_assembly::memory_context_message;
    use astra_turn_core::context_assembly_trace::{MemoryInjection, SystemPromptBreakdown};
    use serde_json::json;

    #[tokio::test]
    async fn surplus_reads_are_never_queued_and_cancelled_turns_release_capacity() {
        static CAPACITY: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let blocked = schedule_read(&CAPACITY, std::future::pending());
        assert!(blocked.clone().now_or_never().is_none());
        for _ in 0..10_000 {
            let skipped = schedule_read(&CAPACITY, async {
                panic!("overload must skip the resolver")
            })
            .now_or_never()
            .expect("no waiting queue");
            assert_eq!(skipped.trace.outcome, MemoryRetrievalOutcome::NotAttempted);
            assert!(skipped.issue.is_some());
        }
        drop(blocked);
        let released = tokio::time::timeout(std::time::Duration::from_secs(2), CAPACITY.acquire())
            .await
            .expect("cancel must release the permit")
            .unwrap();
        drop(released);
        let denied = schedule_read(&CAPACITY, async { Err(IndexError::Access) }).await;
        assert_eq!(denied.trace.outcome, MemoryRetrievalOutcome::Unavailable);
        let changed = schedule_read(&CAPACITY, async { Err(IndexError::Changed) }).await;
        assert_eq!(changed.trace.outcome, MemoryRetrievalOutcome::Invalidated);
        assert!(changed.index.is_none());
        assert_eq!(CAPACITY.available_permits(), 1);
    }

    #[test]
    fn trace_requires_the_exact_final_projection_and_separates_tool_evidence() {
        let note = "Saved preference: private excerpt";
        let block = memory_context_message(note).unwrap();
        let user = json!({"role":"user", "content":note});
        let result = json!({"role":"tool", "_tool_name":"memory", "content":json!({
            "items":[{"memory_id":"historical","content":"earlier detail"}]
        }).to_string()});
        for (mut messages, admitted) in [
            (vec![block.clone()], Some(1)),
            (vec![user], Some(0)),
            (vec![block.clone(), block], None),
            (vec![memory_context_message("changed").unwrap()], None),
        ] {
            messages.push(result.clone());
            let mut manifest = json!({"memory_context":{}});
            let mut prompt = SystemPromptBreakdown {
                memory_admission_recorded: true,
                repository_memories: vec![MemoryInjection::from_excerpt(
                    "current", "profile", note, 0.,
                )],
                ..Default::default()
            };
            record_visible_memory(
                &messages,
                Some(note),
                None,
                &mut prompt,
                Some(&mut manifest),
            );
            assert_eq!(prompt.admitted_memories().map(<[_]>::len), admitted);
            assert_eq!(prompt.memory_history.ids, ["historical"]);
            assert_eq!(
                manifest["memory_context"]["prompt_entry_count"],
                json!(admitted)
            );
            if admitted == Some(1) {
                assert_eq!(
                    manifest["memory_context"]["prompt_entries"][0]["id"],
                    "current"
                );
            }
            assert!(!manifest.to_string().contains("private excerpt"));
            assert!(!manifest.to_string().contains("earlier detail"));
        }
    }

    #[test]
    fn tool_evidence_is_bounded_and_never_promotes_an_id_only_receipt() {
        let tool = |content: String| json!({"role":"tool","_tool_name":"memory","content":content});
        let note = json!({"memory_id":"shown", "content":"The actual note"}).to_string();
        let mut messages = vec![
            json!({"role":"user", "_tool_name":"memory", "content":note}),
            json!({"role":"tool", "_tool_name":"bash", "content":note}),
            tool(json!({"memory_id":"updated","success":true}).to_string()),
            tool(json!({"memory_id":"inactive","is_active":false,"content":"old"}).to_string()),
            tool(note.clone()),
            tool(note),
        ];
        let evidence = visible_tool_evidence(&messages);
        assert_eq!(evidence.ids, ["shown"]);
        assert_eq!(evidence.results, 4);
        assert!(!evidence.incomplete);
        messages.push(tool("x".repeat(65_537)));
        messages.push(tool("truncated JSON…".into()));
        let evidence = visible_tool_evidence(&messages);
        assert_eq!(evidence.results, 6);
        assert_eq!(evidence.ids, ["shown"]);
        assert!(evidence.incomplete);
        let many = (0..40)
            .map(|id| json!({"memory_id":format!("id-{id}"),"content":"text"}))
            .collect::<Vec<_>>();
        let evidence = visible_tool_evidence(&[tool(json!(many).to_string())]);
        assert_eq!(evidence.ids.len(), 16);
        assert!(evidence.incomplete);
    }
}
