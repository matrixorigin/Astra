//! One explicit command on the ordinary agent loop. Only the disposable
//! provider view changes. The WAL and the next user turn keep the real history.
use super::{
    AgenticLoopState, ServerAgenticLoopHost, remove_tool_action_branches, tool_schema_name,
};
use crate::turn::agentic_loop::host::{RejectedToolCall, ToolCallAdmission};
use astra_prompts::memory_types::{ORGANIZE_MEMORY_COMMAND, ORGANIZE_MEMORY_REQUEST};
use astra_services::session_journal::ToolCallRecord;
use astra_turn_core::cloud::history_summary::{history_summary_message, history_summary_text};
use astra_turn_core::context_assembly_trace::MemoryOrganizationCoverage;
use astra_turn_core::prompt_facing::extract_text_content;
use astra_turn_core::tool::args::shape::{tool_call_arguments_value, tool_call_name};
use astra_turn_core::tool::deferred_activation::{
    DEFERRED_TOOL_INVOCATION_CARRIER, parse_deferred_tool_invocation,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

const EXCLUDED_ACTIONS: &[&str] = &["forget", "feedback", "reflect"];

impl ServerAgenticLoopHost {
    pub(super) fn organizing_memory(&self, state: &AgenticLoopState) -> bool {
        use astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_MEMORY_ORGANIZATION;
        let constraints = &state.skills.request_constraints;
        self.edge_profile.get(EDGE_PROFILE_KEY_MEMORY_ORGANIZATION) == Some(&Value::Bool(true))
            && constraints
                .allowed_tools
                .as_ref()
                .is_some_and(|tools| tools.len() == 1 && tools.contains("memory"))
            && constraints
                .allowed_skills
                .as_ref()
                .is_some_and(|skills| skills.is_empty())
    }

    /// Use the full authorized memory contract directly, without exposing the
    /// generic discovery carrier or operations unrelated to reconciliation.
    pub(super) fn organization_tools(&self, state: &AgenticLoopState) -> Vec<Value> {
        let mut tools = self.current_deferred_tool_contract_schemas(state);
        tools.retain_mut(|schema| {
            if tool_schema_name(schema) != Some("memory")
                || !remove_tool_action_branches(schema, EXCLUDED_ACTIONS)
            {
                return false;
            }
            let Some(parameters) = schema["function"]["parameters"].as_object_mut() else {
                return false;
            };
            let Some(props) = parameters
                .get_mut("properties")
                .and_then(Value::as_object_mut)
            else {
                return false;
            };
            for name in [
                "memory_ids",
                "selection_id",
                "signal",
                "context",
                "agent_type",
            ] {
                props.remove(name);
            }
            if let Some(reason) = props.get_mut("reason") {
                reason["description"] = json!("Required for update.");
            }
            astra_tools::schemas::project_action_fields(parameters);
            true
        });
        tools
    }
}

/// A deletion is a conservative boundary for extracting old topics. In
/// particular, never recreate an old note just because its lookup is now empty.
fn forget_call(call: &Value) -> bool {
    match tool_call_name(call) {
        Some("memory") => tool_call_arguments_value(call)["action"] == "forget",
        Some(DEFERRED_TOOL_INVOCATION_CARRIER) => {
            parse_deferred_tool_invocation(&tool_call_arguments_value(call)).is_ok_and(|target| {
                target.name == "memory" && target.arguments["action"] == "forget"
            })
        }
        _ => false,
    }
}

// Budget Unicode characters, including the ellipsis and per-message overhead.
fn excerpt(
    mut text: String,
    remaining: &mut usize,
    per_item: usize,
    limited: &mut bool,
) -> Option<String> {
    const OVERHEAD: usize = 32;
    let limit = per_item.min(remaining.saturating_sub(OVERHEAD));
    if limit == 0
        || text.trim().is_empty()
        || astra_tools::memoria::contains_sensitive_memory_content(&text)
    {
        *limited = true;
        return None;
    }
    if let Some((end, _)) = text.char_indices().nth(limit) {
        *limited = true;
        // Preserve late corrections and exceptions. Keep the gap explicit
        // so the fragments never look like a single complete statement.
        if limit < 16 {
            *remaining = 0;
            return None;
        }
        let tail = (limit - 5) / 2;
        let start = text[..end].char_indices().nth(limit - 5 - tail)?.0;
        let end = text.char_indices().rev().nth(tail - 1)?.0;
        text.replace_range(start..end, "\n[…]\n");
    }
    *remaining -= text.chars().count() + OVERHEAD;
    if *remaining <= OVERHEAD + 1 {
        *remaining = 0;
    }
    Some(text)
}

fn recent_evidence(messages: &[Value]) -> (Vec<Value>, bool) {
    // Keep the answers with their original request. This excludes earlier
    // organization reports and acknowledgements that repeat a forgotten fact.
    let turns = messages.chunk_by(|_, next| !astra_turn_types::is_human_user_message(next));
    let mut users = 6000;
    let mut answers = 2400;
    let mut summaries = 2400;
    let mut evidence = Vec::new();
    let mut limited = false;
    for turn in turns.rev() {
        if turn.iter().any(|message| {
            message
                .get("tool_calls")
                .and_then(Value::as_array)
                .is_some_and(|calls| calls.iter().any(forget_call))
        }) {
            limited = true;
            break;
        }
        // Keep answers only if their human request survives filtering. A
        // reply can quote a secret without repeating its field name.
        let user = if astra_turn_types::is_human_user_message(&turn[0]) {
            if users == 0 {
                limited = true;
                continue;
            }
            let Some(text) = extract_text_content(&turn[0]) else {
                limited = true;
                continue;
            };
            if text == ORGANIZE_MEMORY_REQUEST {
                continue;
            }
            let Some(text) = excerpt(text, &mut users, 1800, &mut limited) else {
                continue;
            };
            Some(text)
        } else {
            None
        };

        // Rebuild plain messages in their original roles. Never replay calls,
        // images, private reasoning or runtime-owned instructions.
        for message in turn.iter().rev() {
            if summaries > 0
                && let Some(text) = history_summary_text(message)
            {
                limited = true;
                if let Some(summary) = excerpt(text.to_owned(), &mut summaries, 2400, &mut limited)
                {
                    evidence.push(history_summary_message(summary));
                }
            } else if user.is_some()
                && message["role"] == "assistant"
                && !astra_turn_types::is_runtime_owned_message(message)
                && message
                    .get("tool_calls")
                    .and_then(Value::as_array)
                    .is_none_or(Vec::is_empty)
            {
                if answers == 0 {
                    limited = true;
                } else if let Some(text) = extract_text_content(message)
                    && let Some(answer) = excerpt(text, &mut answers, 800, &mut limited)
                {
                    evidence.push(json!({"role":"assistant","content":answer}));
                }
            }
        }
        if let Some(text) = user {
            evidence.push(json!({"role":"user","content":text}));
        }
        if users == 0 && summaries == 0 {
            limited = true;
            break;
        }
    }
    evidence.reverse();
    (evidence, limited)
}

fn command_start(state: &AgenticLoopState) -> Result<usize, astra_core::ClassifiedError> {
    state.messages.iter().rposition(|message| {
        astra_turn_types::run_user_input_provenance(message).is_some_and(|input| {
            input.opening && Some(input.run_id) == state.current_run_id.as_deref()
        })
    }).ok_or_else(|| astra_core::ClassifiedError::new(
        astra_core::ErrorKind::InvalidRequest,
        "Could not identify the current memory command. Run /memory organize again in this session.",
    ))
}

impl ServerAgenticLoopHost {
    pub(super) async fn prepare_memory_organization(
        &mut self,
        state: &AgenticLoopState,
        tools: &[Value],
    ) -> Result<(), astra_core::ClassifiedError> {
        let start = command_start(state)?;
        let unavailable = || {
            astra_core::ClassifiedError::new(
                astra_core::ErrorKind::ToolUnavailable,
                "Could not check saved memories. Nothing was changed. Check memory in /config and try /memory organize again when available.",
            )
        };
        let executor = state
            .runtime_tool_executor
            .as_deref()
            .filter(|executor| {
                !state.skills.request_constraints.memory_disabled
                    && executor.tool_runtime_ready("memory")
                    && tools
                        .iter()
                        .any(|tool| tool_schema_name(tool) == Some("memory"))
            })
            .ok_or_else(unavailable)?;
        let page = executor.session_memory_index().await.map_err(|reason| {
            tracing::warn!(target:"astra::memory", session_id = %self.session_id, ?reason, "memory organization could not check saved notes");
            astra_core::ClassifiedError::new(astra_core::ErrorKind::ToolUnavailable,
                format!("{reason} No changes were sent. Check /memory before trying again."))
        })?;
        let prior = &state.messages[..start];
        let notes = page.notes;
        let (mut snapshot, history_limited) = recent_evidence(prior);
        let coverage = MemoryOrganizationCoverage {
            user_messages: snapshot
                .iter()
                .filter(|m| astra_turn_types::is_human_user_message(m))
                .count(),
            history_limited,
            notes_limited: page.limited,
        };
        tracing::debug!(target:"astra::memory", session_id = %self.session_id, notes = notes.len(), sources = snapshot.len(), "prepared memory organization");
        // Keep the fresh read next to the command. A prior organization
        // request proves neither that it succeeded nor that every topic was saved.
        let repeated = prior
            .iter()
            .rev()
            .find(|m| astra_turn_types::is_human_user_message(m))
            .and_then(extract_text_content)
            .as_deref()
            == Some(ORGANIZE_MEMORY_REQUEST);
        let recency = if repeated {
            "No new conversation since the previous organization request.\n"
        } else {
            ""
        };
        snapshot.push(history_summary_message(format!(
            "{recency}Review window: {} recent user messages{}, {} session notes{}.\nCurrent saved notes from this session (up to eight previews)\n{}",
            coverage.user_messages,
            if coverage.history_limited { " (partial history)" } else { "" },
            notes.len(),
            if coverage.notes_limited { " (partial view)" } else { "" },
            json!(notes)
        )));
        self.organization_input = Some(Input {
            repository: page.repository,
            snapshot,
            notes,
            coverage,
        });
        Ok(())
    }
}

/// One immutable snapshot. Current-run tool receipts, never the prompt,
/// establish what else the model has actually inspected.
pub(super) struct Input {
    repository: Option<String>,
    snapshot: Vec<Value>,
    notes: Vec<astra_tools::memoria::ContextNote>,
    coverage: MemoryOrganizationCoverage,
}

impl Input {
    pub(super) fn history(
        &self,
        state: &AgenticLoopState,
    ) -> Result<Vec<Value>, astra_core::ClassifiedError> {
        // Keep the immutable evidence ahead of volatile turn state on both
        // the initial request and every tool continuation.
        let start = command_start(state)?;
        let mut view = Vec::with_capacity(self.snapshot.len() + state.messages.len() - start);
        view.extend_from_slice(&self.snapshot);
        view.extend_from_slice(&state.messages[start..]);
        view[self.snapshot.len()]["content"] = Value::String(ORGANIZE_MEMORY_COMMAND.into());
        Ok(view)
    }

    /// Only report an intact snapshot in this command's final wire view.
    /// A compaction may have removed it since preparation.
    pub(super) fn record_excerpts(
        &self,
        messages: &[Value],
        prompt: &mut astra_turn_core::context_assembly_trace::SystemPromptBreakdown,
    ) {
        use astra_turn_core::{
            cloud::history_summary::summary_evidence_message,
            context_assembly_trace::MemoryInjection,
        };
        prompt.memory_organization = None;
        if let Some(position) = self
            .snapshot
            .last()
            .and_then(summary_evidence_message)
            .and_then(|snapshot| messages.iter().rposition(|m| m == &snapshot))
        {
            // The provider may have compacted the earlier evidence while
            // retaining the final list. Count only surviving original turns.
            let mut selected = self
                .snapshot
                .iter()
                .rev()
                .filter(|m| astra_turn_types::is_human_user_message(m));
            let user_messages = messages[..position]
                .iter()
                .rev()
                .filter(|m| astra_turn_types::is_human_user_message(m))
                .filter(|m| selected.any(|old| old["content"] == m["content"]))
                .count();
            prompt.memory_organization = Some(MemoryOrganizationCoverage {
                user_messages,
                history_limited: self.coverage.history_limited
                    || user_messages != self.coverage.user_messages,
                ..self.coverage
            });
            prompt
                .repository_memories
                .extend(self.notes.iter().map(|note| {
                    MemoryInjection::from_excerpt(
                        &note.memory_id,
                        &note.memory_type,
                        &note.content,
                        0.0,
                    )
                }));
        } else {
            prompt.memory_admission_recorded = false;
        }
    }

    pub(super) fn check_changes(
        &self,
        records: &[ToolCallRecord],
        admission: &mut ToolCallAdmission,
    ) {
        // Parallel calls cannot depend on results from their own batch.
        let arguments: Vec<_> = admission
            .admitted
            .iter()
            .map(|invocation| tool_call_arguments_value(invocation.logical_target_call()))
            .collect();
        let reading = arguments.iter().any(|args| {
            matches!(
                args["action"].as_str(),
                Some("recall" | "profile" | "expand")
            )
        });
        // Read-only and mixed batches need no receipt replay at all.
        let view = std::cell::LazyCell::new(|| self.batch_view(records));
        // Only prior batches have receipts. Keep reads parallel, but wait
        // for each write's outcome before admitting another change.
        let mut write_admitted = false;
        let mut accepted = Vec::with_capacity(admission.admitted.len());
        for (invocation, args) in admission.admitted.drain(..).zip(arguments) {
            let call = invocation.logical_target_call();
            let action = args["action"].as_str();
            let reason = if tool_call_name(invocation.physical_provider_call()) != Some("memory")
                || tool_call_name(call) != Some("memory")
                || action.is_some_and(|action| EXCLUDED_ACTIONS.contains(&action))
            {
                Some("Use only the memory actions offered for this command.")
            } else if !matches!(action, Some("remember" | "update")) {
                None
            } else if reading {
                Some("Wait for the memory reads in this batch before deciding what to change.")
            } else if view.uncertain {
                Some(
                    "An earlier memory check or write is unconfirmed. Stop changing memories and report what remains uncertain.",
                )
            } else if write_admitted {
                Some(
                    "This change was not sent. Check the first write's receipt before making another change.",
                )
            } else if action == Some("remember") && view.already_saved(&args) {
                Some(
                    "This note is already saved. No write was sent. Reuse the matching note or write receipt.",
                )
            } else if action == Some("update") && !view.inspected(&args["memory_id"]) {
                Some("Read the complete current note with expand before updating its exact ID.")
            } else {
                write_admitted = true;
                None
            };
            if let Some(error) = reason {
                admission.rejected.push(RejectedToolCall {
                    invocation,
                    result: json!({"status":"rejected","error":error}).to_string(),
                });
            } else {
                accepted.push(invocation);
            }
        }
        admission.admitted = accepted;
    }

    // Only this admission batch uses the derived indexes. No cursor or
    // authority survives a change to the underlying run records.
    fn batch_view(&self, records: &[ToolCallRecord]) -> BatchView<'_> {
        let mut notes = HashMap::new();
        for note in self
            .notes
            .iter()
            .filter(|note| !note.different_project_scope)
        {
            notes.insert(
                note.memory_id.clone(),
                NoteState {
                    scope: Some(Scope {
                        kind: note.memory_type.clone(),
                        project: note.project.clone(),
                    }),
                    content: (!note.truncated).then(|| note.content.clone()),
                    inspected: !note.truncated,
                },
            );
        }
        for record in records {
            match receipt(record) {
                Receipt::Ignored => continue,
                Receipt::Uncertain => {
                    return BatchView {
                        uncertain: true,
                        ..Default::default()
                    };
                }
                Receipt::Read(value) => {
                    if let Some(old) = value["replaces_memory_id"].as_str() {
                        notes.remove(old);
                    }
                    if let Ok(rows) = astra_memoria::strict_recall_entries(&value) {
                        // Preserve the first ranked hit for duplicate IDs.
                        for row in rows.iter().rev() {
                            NoteState::observe(&mut notes, row);
                        }
                    }
                    NoteState::observe(&mut notes, &value);
                }
                Receipt::Write { id, args } => {
                    // Corrections inherit scope across ID replacements. A write
                    // confirms its text but does not constitute a fresh read.
                    let scope = if args["action"] == "update" {
                        args["memory_id"]
                            .as_str()
                            .and_then(|old| notes.remove(old))
                            .and_then(|note| note.scope)
                    } else {
                        Some(Scope::from_args(&args, self.repository.as_deref()))
                    };
                    notes.insert(
                        id,
                        NoteState {
                            scope,
                            content: args["content"].as_str().map(str::to_owned),
                            inspected: false,
                        },
                    );
                }
            }
        }
        let mut view = BatchView {
            repository: self.repository.as_deref(),
            ..Default::default()
        };
        for (id, note) in notes {
            if note.inspected {
                view.inspected.insert(id);
            }
            if let (Some(scope), Some(content)) = (note.scope, note.content) {
                view.saved.insert((scope, content));
            }
        }
        view
    }
}

#[derive(Hash, PartialEq, Eq)]
struct Scope {
    kind: String,
    project: Option<String>,
}

impl Scope {
    fn from_args(args: &Value, repository: Option<&str>) -> Self {
        Self {
            kind: args["memory_type"]
                .as_str()
                .unwrap_or("semantic")
                .to_owned(),
            project: args["project"]
                .as_str()
                .map(|name| astra_tools::memoria::project_selector(name, repository).to_owned()),
        }
    }
}

#[derive(Default)]
struct NoteState {
    // Only the session index and confirmed writes establish scoped facts.
    scope: Option<Scope>,
    content: Option<String>,
    inspected: bool,
}

impl NoteState {
    fn observe(notes: &mut HashMap<String, Self>, row: &Value) {
        let Some(id) = row["memory_id"].as_str() else {
            return;
        };
        let note = notes.entry(id.to_owned()).or_default();
        let content = row["content"].as_str().filter(|_| {
            row.get("truncated").is_none_or(|flag| flag == false) && astra_memoria::usable_read(row)
        });
        note.inspected = content.is_some();
        // A complete read replaces the preview, but never grants a storage scope.
        note.content = content.filter(|_| note.scope.is_some()).map(str::to_owned);
    }
}

#[derive(Default)]
struct BatchView<'a> {
    repository: Option<&'a str>,
    uncertain: bool,
    inspected: HashSet<String>,
    saved: HashSet<(Scope, String)>,
}

impl BatchView<'_> {
    // Optional labels do not turn the same fact into a new one.
    fn already_saved(&self, args: &Value) -> bool {
        args["content"].as_str().is_some_and(|content| {
            self.saved
                .contains(&(Scope::from_args(args, self.repository), content.to_owned()))
        })
    }

    fn inspected(&self, id: &Value) -> bool {
        id.as_str().is_some_and(|id| self.inspected.contains(id))
    }
}

fn observation(record: &ToolCallRecord) -> Option<Value> {
    serde_json::from_str(record.runtime_model_result_full.as_deref()?).ok()
}

fn arguments(record: &ToolCallRecord) -> Option<Value> {
    serde_json::from_str(record.authoritative_args_full()?).ok()
}

fn written_id(value: &Value) -> Option<&str> {
    if value["status"] != "completed" || !astra_memoria::usable_read(value) {
        return None;
    }
    astra_memoria::memory_result_id(value).filter(|_| value.get("memory_id").is_some())
}

enum Receipt {
    Ignored,
    Uncertain,
    Read(Value),
    Write { id: String, args: Value },
}

// Admission and the final warning use the same confirmation rules. Parse
// the authoritative arguments and model-visible result at most once each.
fn receipt(record: &ToolCallRecord) -> Receipt {
    if record.name != "memory" {
        return Receipt::Ignored;
    }
    if record.outcome_is_unknown() {
        return Receipt::Uncertain;
    }
    if !record.was_executed() {
        return Receipt::Ignored;
    }
    let Some(value) = observation(record) else {
        return Receipt::Uncertain;
    };
    let args = arguments(record);
    if !record.ok {
        // A rejected argument can be corrected only when the action agrees
        // with the gateway's structured error and execution did not succeed.
        return if !record.execution_succeeded()
            && args.is_some_and(|args| {
                astra_tools::memoria::memory_write_arguments_rejected(&args, &value)
            }) {
            Receipt::Ignored
        } else {
            Receipt::Uncertain
        };
    }
    if !record.execution_succeeded() {
        return Receipt::Uncertain;
    }
    if let Some(args) = args
        && matches!(args["action"].as_str(), Some("remember" | "update"))
    {
        let Some(id) = written_id(&value) else {
            return Receipt::Uncertain;
        };
        let previous = value.get("replaces_memory_id");
        if args["action"] == "update" {
            let Some(old) = args["memory_id"].as_str() else {
                return Receipt::Uncertain;
            };
            if previous.map_or(old != id, |replaced| replaced != old) {
                return Receipt::Uncertain;
            }
        } else if previous.is_some() {
            return Receipt::Uncertain;
        }
        return Receipt::Write {
            id: id.to_owned(),
            args,
        };
    }
    if !astra_memoria::usable_read(&value) || astra_memoria::working_recall_incomplete(&value) {
        return Receipt::Uncertain;
    }
    Receipt::Read(value)
}

pub(super) fn incomplete(records: &[ToolCallRecord]) -> bool {
    records
        .iter()
        .any(|record| matches!(receipt(record), Receipt::Uncertain))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turn::agentic::tool_interception::admit_tool_calls;
    use astra_services::session_journal::ToolCallDisposition;

    #[test]
    fn old_tool_data_and_withdrawn_or_sensitive_text_cannot_become_organization_evidence() {
        for (name, args) in [
            ("memory", json!({"action":"forget","memory_id":"old"})),
            (
                "invoke_tool",
                json!({"name":"memory","arguments":{"action":"forget","memory_id":"old"}}),
            ),
        ] {
            let messages = vec![
                history_summary_message("withdrawn summary".into()),
                json!({"role":"user","content":"withdrawn fact"}),
                json!({"role":"assistant","tool_calls":[{"type":"function","function":{"name":name,"arguments":args.to_string()}}]}),
                json!({"role":"tool","content":"successful removal, hidden payload"}),
                json!({"role":"assistant","content":"Removed the withdrawn fact."}),
                json!({"role":"user","content":ORGANIZE_MEMORY_REQUEST}),
                json!({"role":"assistant","content":"An old organization report."}),
                json!({"role":"user","content":"password: hidden value"}),
                json!({"role":"assistant","content":"Your code was hidden value."}),
                history_summary_message("Repetition of hidden value.".into()),
                json!({"role":"user","content":"What was suggested?"}),
                json!({"role":"assistant","content":"A possible approach.", "reasoning_content":"hidden reasoning"}),
                json!({"role":"user","content":[{"type":"text","text":"Correction: use violet."},{"type":"image_url","image_url":{"url":"hidden-image"}}]}),
            ];
            let (evidence, limited) = recent_evidence(&messages);
            assert!(limited);
            assert_eq!(
                evidence,
                vec![
                    json!({"role":"user","content":"What was suggested?"}),
                    json!({"role":"assistant","content":"A possible approach."}),
                    json!({"role":"user","content":"Correction: use violet."})
                ]
            );
        }
    }

    fn saved_note_fixture() -> Input {
        Input {
            repository: None,
            coverage: Default::default(),
            snapshot: vec![history_summary_message("saved notes".into())],
            notes: vec![astra_tools::memoria::ContextNote {
                memory_id: "old".into(),
                memory_type: "profile".into(),
                content: "saved notes".into(),
                truncated: false,
                project: None,
                different_project_scope: false,
                is_topic: false,
                profile_cursor: false,
            }],
        }
    }

    #[test]
    fn repository_aliases_match_without_absorbing_other_named_projects() {
        let mut input = saved_note_fixture();
        input.repository = Some("Spruce".into());
        input.notes[0].project = Some(".".into());
        let view = input.batch_view(&[]);
        for project in [".", "spruce", "Spruce", "Spruce2"] {
            assert_eq!(
                view.already_saved(
                    &json!({"project":project,"content":"saved notes","memory_type":"profile"})
                ),
                project != "Spruce2"
            );
        }
    }

    #[test]
    fn corrections_preserve_scope_for_later_remember() {
        let input = saved_note_fixture();
        let remember = json!({"action":"remember","content":"edited","memory_type":"profile"});
        let edit = |old: &str, id: &str, content: &str| ToolCallRecord {
            name: "memory".into(),
            ok: true,
            runtime_args_full: Some(
                json!({"action":"update","memory_id":old,"content":content}).to_string(),
            ),
            runtime_model_result_full: Some(
                json!({"status":"completed","memory_id":id,"replaces_memory_id":old}).to_string(),
            ),
            ..Default::default()
        };
        let edits = [
            edit("old", "new", "intermediate"),
            edit("new", "next", "edited"),
        ];
        let view = input.batch_view(&edits);
        assert!(view.already_saved(&remember));
        assert!(!view.already_saved(&json!({"content":"edited","memory_type":"semantic"})));
        assert!(!view.already_saved(&json!({"content":"intermediate","memory_type":"profile"})));
        for id in ["old", "new", "next"] {
            assert!(!view.inspected(&json!(id)));
        }
        assert!(
            input
                .batch_view(&[edit("old", "old", "edited")])
                .already_saved(&remember)
        );
        assert!(
            !input
                .batch_view(&[edit("unknown", "new", "edited")])
                .already_saved(&remember)
        );
    }

    #[test]
    fn a_complete_current_match_prevents_duplicate_writes_even_with_new_metadata() {
        let mut input = saved_note_fixture();
        let args = json!({"action":"remember","memory_type":"profile","content":"saved notes"});
        let row = |data: Value| ToolCallRecord {
            name: "memory".into(),
            ok: true,
            runtime_model_result_full: Some(data.to_string()),
            ..Default::default()
        };
        let snapshot = input.batch_view(&[]);
        assert!(snapshot.already_saved(&args));
        let current = row(json!({"memory_id":"old","content":"saved notes","freshness":"older"}));
        assert!(
            input
                .batch_view(std::slice::from_ref(&current))
                .already_saved(&args)
        );
        for change in [
            json!({"memory_id":"old","content":"saved notes","truncated":true}),
            json!({"memory_id":"old","content":"corrected"}),
            json!({"memory_id":"new","replaces_memory_id":"old","status":"completed"}),
        ] {
            assert!(!input.batch_view(&[row(change)]).already_saved(&args));
        }
        let mut labeled = args.clone();
        labeled["tags"] = json!(["release"]);
        labeled["importance"] = json!(0.8);
        assert!(snapshot.already_saved(&labeled));
        for (key, value) in [
            ("memory_type", json!("semantic")),
            ("project", json!("release")),
        ] {
            let mut different = args.clone();
            different[key] = value;
            assert!(!snapshot.already_saved(&different));
        }
        input.notes[0].different_project_scope = true;
        let other = input.batch_view(&[]);
        assert!(!other.already_saved(&args));
        assert!(!other.inspected(&json!("old")));
        let expanded = input.batch_view(std::slice::from_ref(&current));
        assert!(expanded.inspected(&json!("old")));
        assert!(!expanded.already_saved(&args));
        input.notes[0].different_project_scope = false;
        input.notes[0].truncated = true;
        assert!(!input.batch_view(&[]).already_saved(&args));
        let full = input.batch_view(&[current]);
        assert!(full.inspected(&json!("old")));
        assert!(full.already_saved(&args));
        let corrected = input.batch_view(&[row(json!({"memory_id":"old","content":"corrected"}))]);
        assert!(corrected.already_saved(&json!({"memory_type":"profile","content":"corrected"})));
        assert!(!corrected.already_saved(&args));
        let written = ToolCallRecord {
            runtime_args_full: Some(labeled.to_string()),
            ..row(json!({"status":"completed","memory_id":"saved"}))
        };
        assert!(
            input
                .batch_view(std::slice::from_ref(&written))
                .already_saved(&args)
        );
        let updated =
            row(json!({"status":"completed","memory_id":"new","replaces_memory_id":"saved"}));
        assert!(!input.batch_view(&[written, updated]).already_saved(&args));
    }

    #[test]
    fn matching_notes_are_superseded_per_id_not_per_fact() {
        let mut input = saved_note_fixture();
        let mut second = input.notes[0].clone();
        second.memory_id = "second".into();
        input.notes.push(second);
        let args = json!({"memory_type":"profile","content":"saved notes"});
        let read = |data: Value| ToolCallRecord {
            name: "memory".into(),
            ok: true,
            runtime_model_result_full: Some(data.to_string()),
            ..Default::default()
        };
        let records = [
            read(json!({"memory_id":"old","content":"corrected"})),
            read(
                json!({"items":[{"memory_id":"second","content":"saved notes","truncated":true}]}),
            ),
            read(json!({"memory_id":"second","content":"saved notes"})),
        ];
        let one_match = input.batch_view(&records[..1]);
        assert!(one_match.inspected(&json!("old")));
        assert!(one_match.already_saved(&args));
        let preview = input.batch_view(&records[..2]);
        assert!(!preview.inspected(&json!("second")));
        assert!(!preview.already_saved(&args));
        let full = input.batch_view(&records);
        assert!(full.inspected(&json!("second")));
        assert!(full.already_saved(&args));
    }

    #[test]
    fn organization_does_not_report_a_snapshot_lost_to_compaction() {
        let input = saved_note_fixture();
        let mut prompt = astra_turn_core::context_assembly_trace::SystemPromptBreakdown {
            memory_admission_recorded: true,
            ..Default::default()
        };
        input.record_excerpts(
            &[json!({"role":"user","content":"saved notes"})],
            &mut prompt,
        );
        assert!(prompt.admitted_memories().is_none());
    }

    #[test]
    fn coverage_matches_the_final_user_evidence_even_when_the_session_page_is_empty() {
        use astra_turn_core::cloud::history_summary::summary_evidence_message;
        let mut input = saved_note_fixture();
        input.notes.clear();
        input.coverage.user_messages = 2;
        input
            .snapshot
            .insert(0, json!({"role":"user","content":"earlier"}));
        input
            .snapshot
            .insert(1, json!({"role":"user","content":"correction"}));
        let list = summary_evidence_message(input.snapshot.last().unwrap()).unwrap();
        let mut prompt = astra_turn_core::context_assembly_trace::SystemPromptBreakdown {
            memory_admission_recorded: true,
            ..Default::default()
        };
        let mut messages = vec![
            input.snapshot[0].clone(),
            astra_turn_types::runtime_owned_message(
                "user",
                "Runtime context",
                astra_turn_types::RuntimeMessageDelivery::Projection,
            ),
            input.snapshot[1].clone(),
            json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"r","content":"ok"}]}),
            list,
        ];
        input.record_excerpts(&messages, &mut prompt);
        assert!(prompt.admitted_memories().unwrap().is_empty());
        let scope = prompt.memory_organization.unwrap();
        assert_eq!(scope.user_messages, 2);
        assert!(!scope.history_limited && !scope.notes_limited);
        messages.remove(0);
        input.record_excerpts(&messages, &mut prompt);
        let scope = prompt.memory_organization.unwrap();
        assert_eq!(scope.user_messages, 1);
        assert!(scope.history_limited && !scope.notes_limited);
        input.record_excerpts(&[], &mut prompt);
        assert!(prompt.memory_organization.is_none());
        assert!(prompt.admitted_memories().is_none());
    }

    #[test]
    fn a_long_request_keeps_its_last_correction_without_rejoining_separate_statements() {
        let request = format!(
            "以后总是使用红色。{} 更正，此要求仅限今天。",
            "材料".repeat(2000)
        );
        let (view, limited) = recent_evidence(&[json!({"role":"user","content":request})]);
        let text = view[0]["content"].as_str().unwrap();
        assert!(limited);
        assert!(text.starts_with("以后总是使用红色。"));
        assert!(text.ends_with("更正，此要求仅限今天。"));
        assert!(text.contains("\n[…]\n"));
        assert_eq!(text.chars().count(), 1800);
    }

    #[test]
    fn organization_keeps_recent_roles_within_independent_text_budgets() {
        // Three intact replies exactly fill the budget. A fourth reply
        // omitted in full must still make the review window partial.
        let mut turns = vec![];
        for turn in 0..4 {
            turns.push(json!({"role":"user","content":format!("input {turn}")}));
            turns.push(json!({"role":"assistant","content":"a".repeat(768)}));
            let (view, limited) = recent_evidence(&turns);
            assert_eq!(limited, turn == 3);
            assert_eq!(view.len(), turns.len().min(7));
        }

        let mut messages = vec![history_summary_message("摘".repeat(3000))];
        for turn in 0..10 {
            messages.push(json!({"role":"user","content":format!("{turn}{}", "问".repeat(2000))}));
            messages
                .push(json!({"role":"assistant","content":format!("{turn}{}", "答".repeat(900))}));
        }
        let (view, limited) = recent_evidence(&messages);
        assert!(limited);
        assert!(history_summary_text(&view[0]).is_some());
        for (role, budget) in [("user", 6000), ("assistant", 2400), ("system", 2400)] {
            let chars = view
                .iter()
                .filter(|row| row["role"] == role)
                .map(|row| row["content"].as_str().unwrap().chars().count() + 32)
                .sum::<usize>();
            assert_eq!(chars, budget);
        }
        assert!(
            view[view.len() - 2]["content"]
                .as_str()
                .unwrap()
                .starts_with("9问")
        );
        assert!(
            view[view.len() - 1]["content"]
                .as_str()
                .unwrap()
                .starts_with("9答")
        );
    }

    #[test]
    fn uncertain_receipts_prevent_blind_writes_and_partial_reads_cannot_authorize_replacement() {
        let command = Input {
            repository: None,
            coverage: Default::default(),
            snapshot: Vec::new(),
            notes: Vec::new(),
        };
        let record = |result: Value| ToolCallRecord {
            name: "memory".into(),
            ok: true,
            disposition: Some(ToolCallDisposition::Executed),
            runtime_model_result_full: Some(result.to_string()),
            ..Default::default()
        };
        let check = |action: &str, prior: ToolCallRecord| {
            let call = json!({"id":"next","type":"function","function":{"name":"memory","arguments":json!({"action":action,"memory_id":"m"}).to_string()}});
            let mut batch = admit_tool_calls(&[call], Some("tool_calls"));
            command.check_changes(&[prior], &mut batch);
            assert_eq!(batch.admitted.len() + batch.rejected.len(), 1);
            !batch.admitted.is_empty()
        };
        let calls = ["recall", "remember"].map(|action| {
            json!({
                "id":action, "type":"function",
                "function":{"name":"memory","arguments":json!({"action":action}).to_string()}
            })
        });
        let mut batch = admit_tool_calls(&calls, Some("tool_calls"));
        command.check_changes(&[], &mut batch);
        assert_eq!(batch.admitted.len(), 1);
        assert_eq!(batch.rejected.len(), 1);
        assert_eq!(batch.admitted[0].provider_call_id(), Some("recall"));
        let full = json!({"memory_id":"m","content":"A complete note"});
        for action in EXCLUDED_ACTIONS {
            assert!(!check(action, record(full.clone())));
        }
        assert!(check("update", record(full.clone())));
        let preview = record(json!([{"memory_id":"m","content":"preview…","truncated":true}]));
        let other = record(json!({"memory_id":"other","content":"unrelated"}));
        let id = json!("m");
        let partial = command.batch_view(&[record(full.clone()), preview.clone(), other.clone()]);
        assert!(!partial.inspected(&id));
        assert!(partial.inspected(&json!("other")));
        let complete = command.batch_view(&[preview, record(json!([full])), other]);
        assert!(complete.inspected(&id));
        assert!(!check(
            "update",
            record(json!({"memory_id":"other","content":"a different record"}))
        ));
        assert!(!check(
            "update",
            record(json!([{"memory_id":"m","content":"preview…","truncated":true}]))
        ));
        let rejected = |action: &str, status: u16| ToolCallRecord {
            ok: false,
            runtime_args_full: Some(json!({"action":action}).to_string()),
            ..record(json!({"error":{"code":"memory_request_rejected",
                "operation":"remember","http_status":status}}))
        };
        assert!(check("remember", rejected("remember", 422)));
        for uncertain in [
            ToolCallRecord {
                runtime_args_full: Some(json!({"action":"remember"}).to_string()),
                ..record(json!({"status":"completed"}))
            },
            rejected("remember", 403),
            rejected("recall", 422),
            ToolCallRecord {
                runtime_args_full: Some(json!({"action":"update","memory_id":"m"}).to_string()),
                ..record(
                    json!({"status":"completed","memory_id":"new","replaces_memory_id":"other"}),
                )
            },
            ToolCallRecord {
                execution_ok: Some(false),
                ..record(full.clone())
            },
            ToolCallRecord {
                execution_ok: Some(true),
                ..rejected("remember", 422)
            },
            record(json!({"status":"accepted"})),
            record(json!({"items":[],"astra_memory_reconciliation":{"status":"partial"}})),
            ToolCallRecord {
                ok: false,
                ..record(json!([]))
            },
            ToolCallRecord {
                disposition: Some(ToolCallDisposition::Unknown),
                ..record(full.clone())
            },
        ] {
            let records = [
                record(full.clone()),
                uncertain.clone(),
                record(full.clone()),
            ];
            assert!(incomplete(&records));
            assert!(command.batch_view(&records).uncertain);
            assert!(!check("remember", uncertain.clone()));
            assert!(!check("update", uncertain.clone()));
            assert!(check("recall", uncertain));
        }
    }
}
