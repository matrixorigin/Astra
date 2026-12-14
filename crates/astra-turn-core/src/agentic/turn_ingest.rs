//! Apply one `/chat/turn` stream outcome to agentic loop state (usage and response guards).
//!
//! Provider requests and authoritative Server summaries own tool usage.
//! Executed callback receipts are settled separately at the admitted tool boundary.

use std::collections::HashSet;

use astra_core::{agent_warn, canonical_names::normalize_optional_name};
use serde_json::Value;

use crate::chat_turn_sse_dispatch::{ChatTurnSseAccum, ServerLoopExecutionSummary};
use crate::interaction_types::tool_counts_as_external_observation;
use crate::response_guard::{RESPONSE_GUARD_REDACTED_FINISH_REASON, apply_response_guards};
use crate::tool::args::shape::tool_call_name;
use astra_pipeline::step_recorder::StepRecorder;

/// Read-only slice of [`crate::chat_turn_sse_dispatch::ChatTurnSseAccum`] fields needed for ingest.
#[derive(Debug, Clone)]
pub struct AgenticTurnStreamSnapshot<'a> {
    pub ttft_ms: Option<u64>,
    pub session_id: &'a Option<String>,
    pub run_id: &'a Option<String>,
    pub full_text: &'a str,
    pub tool_calls: &'a [Value],
    /// Authoritative observation-only summary for a Server-owned loop.
    /// These calls already ran remotely and must never become local work.
    pub server_execution_summary: Option<&'a ServerLoopExecutionSummary>,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub has_usage: bool,
    pub qualified_usage: Option<astra_turn_types::CanonicalTokenUsage>,
    pub current_request_usage: Option<astra_turn_types::RequestTokenUsage>,
    pub current_request_input_tokens: Option<u64>,
    pub error_message: &'a Option<String>,
    /// Pre-classified error kind from the host. When `Some`, skip string re-classification.
    pub error_kind: Option<astra_core::ErrorKind>,
}

impl AgenticTurnStreamSnapshot<'_> {
    pub fn measured_request_input_tokens(&self) -> Option<u64> {
        let partition = (|| {
            let usage = self.current_request_usage?;
            usage
                .fresh_input_tokens
                .checked_add(usage.cache_read_tokens)?
                .checked_add(usage.cache_creation_tokens)
        })();
        match (self.current_request_input_tokens, partition) {
            (Some(reported), Some(partition)) if reported != partition => None,
            (Some(reported), _) => Some(reported),
            (_, partition) => partition,
        }
    }
}

/// Build [`AgenticTurnStreamSnapshot`] from a [`ChatTurnSseAccum`] plus TTFT (CLI `TurnResult` derefs to accum).
#[must_use]
pub fn agentic_turn_stream_snapshot_from_sse_accum<'a>(
    accum: &'a ChatTurnSseAccum,
    ttft_ms: Option<u64>,
) -> AgenticTurnStreamSnapshot<'a> {
    agentic_turn_stream_snapshot_with_kind(accum, ttft_ms, accum.error_kind)
}

/// Build snapshot with an optional pre-classified error kind.
#[must_use]
pub fn agentic_turn_stream_snapshot_with_kind<'a>(
    accum: &'a ChatTurnSseAccum,
    ttft_ms: Option<u64>,
    error_kind: Option<astra_core::ErrorKind>,
) -> AgenticTurnStreamSnapshot<'a> {
    AgenticTurnStreamSnapshot {
        ttft_ms,
        session_id: &accum.session_id,
        run_id: &accum.run_id,
        full_text: accum.full_text.as_str(),
        tool_calls: accum.tool_calls.as_slice(),
        server_execution_summary: accum.server_execution_summary.as_ref(),
        prompt_tokens: accum.prompt_tokens,
        completion_tokens: accum.completion_tokens,
        cache_read_tokens: accum.cache_read_tokens,
        cache_creation_tokens: accum.cache_creation_tokens,
        has_usage: accum.has_usage,
        qualified_usage: accum.accounted_usage(),
        current_request_usage: accum.current_request_usage,
        // Preserve raw evidence so a conflict with the complete physical
        // partition remains invalid when the snapshot rechecks it.
        current_request_input_tokens: accum.current_request_input_tokens,
        error_message: &accum.error_message,
        // A host-side kind is an authoritative override, but absence must not
        // erase the typed kind already decoded from the SSE producer.
        error_kind: error_kind.or(accum.error_kind),
    }
}

/// Mutable agentic-loop fields updated by [`ingest_agentic_turn_stream`].
pub struct AgenticTurnIngestMut<'a> {
    pub model_item_id: Option<&'a str>,
    pub final_text_model_item_id: &'a mut Option<String>,
    pub first_ttft_ms: &'a mut Option<u64>,
    pub current_session_id: &'a mut Option<String>,
    pub current_run_id: &'a mut Option<String>,
    pub final_text: &'a mut String,
    pub last_finish_reason: &'a mut Option<String>,
    pub total_prompt: &'a mut u64,
    pub total_completion: &'a mut u64,
    pub total_cache_read: &'a mut u64,
    pub total_cache_creation: &'a mut u64,
    pub total_tool_calls: &'a mut u32,
    pub total_observation_tool_calls: &'a mut u32,
    pub step_recorder: &'a mut StepRecorder,
    pub all_tools_used: &'a mut HashSet<String>,
    pub has_any_usage: &'a mut bool,
    pub messages: &'a mut Vec<Value>,
    /// See [`crate::agentic_loop_host_types::AgenticLoopState::last_measured_prompt_tokens`].
    pub last_measured_prompt_tokens: &'a mut Option<u64>,
    /// See [`crate::agentic_loop_host_types::AgenticLoopState::consecutive_context_window_errors`].
    pub consecutive_context_window_errors: &'a mut u32,
}

#[derive(Debug, PartialEq, Eq)]
pub enum AgenticTurnIngestOutcome {
    Break,
    Continue,
    Fatal(astra_core::ClassifiedError),
    HasToolCalls,
}

/// Maps [`AgenticTurnIngestOutcome`] to multi-turn loop control (hosts map break/continue to their enums).
#[derive(Debug, PartialEq, Eq)]
pub enum AgenticIngestIterationControl {
    Fatal(astra_core::ClassifiedError),
    BreakLoop,
    ContinueIterating,
    ProceedWithToolCalls,
}

#[must_use]
pub fn map_ingest_outcome_to_iteration_control(
    outcome: AgenticTurnIngestOutcome,
) -> AgenticIngestIterationControl {
    match outcome {
        AgenticTurnIngestOutcome::Fatal(e) => AgenticIngestIterationControl::Fatal(e),
        AgenticTurnIngestOutcome::Break => AgenticIngestIterationControl::BreakLoop,
        AgenticTurnIngestOutcome::Continue => AgenticIngestIterationControl::ContinueIterating,
        AgenticTurnIngestOutcome::HasToolCalls => {
            AgenticIngestIterationControl::ProceedWithToolCalls
        }
    }
}

/// Ingest a Server admission as observations, never client work.
/// Completed Edge callbacks are journal facts handled by their existing owner;
/// their count must not be added to the Server's authoritative aggregate.
pub fn ingest_remote_server_turn<'a>(
    accum: &'a ChatTurnSseAccum,
    ttft_ms: Option<u64>,
    error_kind: Option<astra_core::ErrorKind>,
    message: &str,
    mut st: AgenticTurnIngestMut<'a>,
) -> AgenticTurnIngestOutcome {
    st.model_item_id = accum.model_item_id.as_deref();
    let interrupted_terminal =
        accum.has_authoritative_interrupted_terminal() && error_kind.is_none();
    let failure = accum.remote_admission_error(error_kind);
    let failure_message = failure.as_ref().map(|error| error.message.clone());
    let mut observed = agentic_turn_stream_snapshot_with_kind(accum, ttft_ms, error_kind);
    if let Some(error) = failure {
        observed.error_message = &failure_message;
        observed.error_kind = Some(error.kind);
    }
    observed.tool_calls = &[];
    if accum.has_authoritative_failed_terminal()
        && accum.server_execution_summary.is_none()
        && let Some(count) = accum.run_total_tool_calls
    {
        *st.total_tool_calls = st.total_tool_calls.saturating_add(count);
    }
    // Error responses still own their partial bytes and model identity.
    // Ordinary ingest intentionally avoids committing them as an assistant
    // message, but they must survive in the returned failure projection.
    if observed.error_message.is_some() && !observed.full_text.trim().is_empty() {
        *st.final_text = observed.full_text.to_owned();
        *st.final_text_model_item_id = st.model_item_id.map(str::to_owned);
    }
    if interrupted_terminal {
        // Preserve authored partial content and usage without presenting the
        // expected interruption as an LLM error or persisting a successful
        // answer through ordinary ingest. The outer transcript owner retains
        // the partial alongside its structured interruption.
        observed.full_text = "";
        observed.error_message = &None;
        observed.error_kind = None;
    }
    match ingest_agentic_turn_stream(&observed, message, st) {
        outcome @ (AgenticTurnIngestOutcome::Break | AgenticTurnIngestOutcome::Fatal(_)) => outcome,
        AgenticTurnIngestOutcome::Continue | AgenticTurnIngestOutcome::HasToolCalls => {
            AgenticTurnIngestOutcome::Fatal(astra_core::ClassifiedError::new(
                astra_core::ErrorKind::ContractViolation,
                "remote Server declared terminal continuation ownership while returning pending client continuation work",
            ))
        }
    }
}

/// Merge streaming turn metadata into running totals and decide whether to finish or run tools.
pub fn ingest_agentic_turn_stream(
    snap: &AgenticTurnStreamSnapshot<'_>,
    message: &str,
    st: AgenticTurnIngestMut<'_>,
) -> AgenticTurnIngestOutcome {
    // Measurement is evidence even when response guards or provider errors
    // end ingestion early. Error-streak accounting remains independent.
    *st.last_measured_prompt_tokens = snap.measured_request_input_tokens();
    if st.first_ttft_ms.is_none() {
        *st.first_ttft_ms = snap.ttft_ms;
    }

    if snap.run_id.is_some() {
        *st.current_run_id = snap.run_id.clone();
    }
    if let (Some(sid), Some(run_id)) = (snap.session_id.as_deref(), snap.run_id.as_deref()) {
        *st.current_session_id = Some(sid.to_string());
        st.step_recorder.bind_authoritative_run(sid, run_id);
    } else if let Some(sid) = snap.session_id.as_ref() {
        *st.current_session_id = Some(sid.clone());
    }
    let round_has_tool_requests = !snap.tool_calls.is_empty();
    let preserve_prior_final_after_runtime_scaffolding_retry = !snap.full_text.is_empty()
        && !round_has_tool_requests
        && should_preserve_prior_final_after_runtime_scaffolding_retry(
            st.messages,
            st.final_text.as_str(),
        );

    // Only text-only responses are final answers. Text that accompanies tool
    // calls is an intermediate preamble; surfacing it as `final_text` makes
    // interrupted/budget-exhausted turns look successfully completed.
    if !snap.full_text.is_empty()
        && !round_has_tool_requests
        && !preserve_prior_final_after_runtime_scaffolding_retry
        && snap.error_message.is_none()
    {
        *st.final_text = snap.full_text.to_string();
        *st.final_text_model_item_id = st.model_item_id.map(str::to_string);
    }

    if !snap.full_text.is_empty()
        && !round_has_tool_requests
        && !preserve_prior_final_after_runtime_scaffolding_retry
        && snap.error_message.is_none()
    {
        let guard = apply_response_guards(st.final_text.as_str(), message);
        if let Some(replacement) = guard.replacement {
            agent_warn!("response_guard", "Guard triggered, replacing LLM output");
            *st.final_text = replacement;
            *st.final_text_model_item_id = None;
            *st.last_finish_reason = Some(RESPONSE_GUARD_REDACTED_FINISH_REASON.to_string());
            persist_final_assistant_message(st.messages, st.final_text.as_str(), None);
            return AgenticTurnIngestOutcome::Break;
        }
        if guard.quality.has_fabrication_markers {
            agent_warn!(
                "response_guard",
                "Fabrication markers detected: placeholder paths in response"
            );
        }
        if guard.quality.is_echo {
            agent_warn!(
                "response_guard",
                "Echo detected: LLM repeated user query instead of answering"
            );
        }
        if guard.quality.has_repetition_loop {
            agent_warn!(
                "response_guard",
                "Repeated-token loop detected and preserved as advisory evidence"
            );
        }
    }

    *st.total_prompt += snap.prompt_tokens;
    *st.total_completion += snap.completion_tokens;
    *st.total_cache_read += snap.cache_read_tokens;
    *st.total_cache_creation += snap.cache_creation_tokens;
    let tool_calls_this_round = snap.server_execution_summary.map_or_else(
        || u32::try_from(snap.tool_calls.len()).unwrap_or(u32::MAX),
        |summary| summary.tool_calls_count,
    );
    *st.total_tool_calls = st.total_tool_calls.saturating_add(tool_calls_this_round);
    let observation_tool_calls_this_round = if let Some(summary) = snap.server_execution_summary {
        summary.observation_tool_calls_count
    } else {
        u32::try_from(
            snap.tool_calls
                .iter()
                .filter_map(tool_call_name)
                .filter(|name| tool_counts_as_external_observation(name))
                .count(),
        )
        .unwrap_or(u32::MAX)
    };
    *st.total_observation_tool_calls = st
        .total_observation_tool_calls
        .saturating_add(observation_tool_calls_this_round);

    st.step_recorder
        .record_tokens(snap.prompt_tokens, snap.completion_tokens);

    if let Some(summary) = snap.server_execution_summary {
        for name in &summary.tools_used {
            insert_tool_used(st.all_tools_used, name.clone());
        }
    } else {
        for tc in snap.tool_calls {
            if let Some(name) = tool_call_name(tc) {
                insert_tool_used(st.all_tools_used, name.to_string());
            }
        }
    }
    *st.has_any_usage = *st.has_any_usage || snap.has_usage;

    // Reset context window error counter on successful turn — prevents
    // stale counter from escalating compaction on a later unrelated error.
    if snap.error_message.is_none() {
        *st.consecutive_context_window_errors = 0;
    }

    if let Some(err) = snap.error_message {
        // Use pre-classified error_kind when available (from HostTurnResult),
        // falling back to the shared provider-envelope projection for SSE errors.
        let kind = if let Some(k) = snap.error_kind {
            if k == astra_core::ErrorKind::ContextWindow {
                *st.consecutive_context_window_errors =
                    st.consecutive_context_window_errors.saturating_add(1);
            } else {
                *st.consecutive_context_window_errors = 0;
            }
            k
        } else {
            // The core projection owns both explicit causes and supported
            // generic input-overflow semantics. Unknown, unstructured, and
            // unsupported prose stays Unknown instead of guessing a context
            // transition from provider-controlled text.
            let kind = astra_core::StructuredLlmError::parse(err)
                .as_ref()
                .and_then(|error| error.kind())
                .unwrap_or(astra_core::ErrorKind::Unknown);
            if kind == astra_core::ErrorKind::ContextWindow {
                *st.consecutive_context_window_errors =
                    st.consecutive_context_window_errors.saturating_add(1);
            } else {
                *st.consecutive_context_window_errors = 0;
            }
            kind
        };
        // Server run errors may already carry the structured kind as a
        // display prefix. Keep it out of the message so Display adds it once.
        let prefix = format!("[{}] ", kind.as_str());
        let message = err.strip_prefix(&prefix).unwrap_or(err);
        return AgenticTurnIngestOutcome::Fatal(astra_core::ClassifiedError::new(kind, message));
    }

    if !round_has_tool_requests {
        if !snap.full_text.is_empty() && !preserve_prior_final_after_runtime_scaffolding_retry {
            persist_final_assistant_message(
                st.messages,
                st.final_text.as_str(),
                st.final_text_model_item_id.as_deref(),
            );
        }
        return AgenticTurnIngestOutcome::Break;
    }

    AgenticTurnIngestOutcome::HasToolCalls
}

fn insert_tool_used(target: &mut HashSet<String>, name: String) {
    if let Some(name) = normalize_optional_name(Some(name)) {
        target.insert(name);
    }
}

/// Return terminal assistant content only when its current-turn identity is new.
/// Callers append through their existing transcript owner.
pub fn terminal_assistant_message_to_append(
    messages: &[Value],
    final_text: &str,
    model_item_id: Option<&str>,
) -> Option<Value> {
    let trimmed = final_text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let current_turn_start = messages
        .iter()
        .rposition(astra_turn_types::is_human_user_message)
        .unwrap_or(0);
    // A later tool-only round can fail after the last visible response was
    // already committed. Its model item still identifies the original text.
    let mut assistants = messages[current_turn_start..]
        .iter()
        .rev()
        .filter(|message| message["role"] == "assistant");
    let already_materialized = match model_item_id {
        Some(id) => assistants.any(|message| astra_turn_types::model_item_id(message) == Some(id)),
        None => assistants.next().is_some_and(|message| {
            astra_turn_types::model_item_id(message).is_none()
                && crate::prompt_facing::extract_text_content(message)
                    .is_some_and(|content| content.trim() == trimmed)
        }),
    };
    if !already_materialized {
        let mut message = serde_json::json!({
            "role": "assistant",
            "content": final_text,
        });
        astra_turn_types::mark_model_message(&mut message, model_item_id);
        return Some(message);
    }
    None
}

fn persist_final_assistant_message(
    messages: &mut Vec<Value>,
    final_text: &str,
    model_item_id: Option<&str>,
) {
    if let Some(message) = terminal_assistant_message_to_append(messages, final_text, model_item_id)
    {
        messages.push(message);
    }
}

fn should_preserve_prior_final_after_runtime_scaffolding_retry(
    messages: &[Value],
    prior_final_text: &str,
) -> bool {
    if prior_final_text.trim().is_empty() {
        return false;
    }

    let mut saw_runtime_scaffolding = false;
    for msg in messages.iter().rev() {
        let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
        let content = msg
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if astra_turn_types::is_runtime_owned_message(msg) {
            saw_runtime_scaffolding = true;
            continue;
        }
        return saw_runtime_scaffolding && role == "assistant" && !content.trim().is_empty();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_USER_ID: &str = "test-user";
    use serde_json::json;

    struct Pack {
        model_item_id: Option<String>,
        final_text_model_item_id: Option<String>,
        first_ttft_ms: Option<u64>,
        current_session_id: Option<String>,
        current_run_id: Option<String>,
        final_text: String,
        last_finish_reason: Option<String>,
        total_prompt: u64,
        total_completion: u64,
        total_cache_read: u64,
        total_cache_creation: u64,
        total_tool_calls: u32,
        total_observation_tool_calls: u32,
        step_recorder: StepRecorder,
        all_tools_used: HashSet<String>,
        has_any_usage: bool,
        messages: Vec<Value>,
        last_measured_prompt_tokens: Option<u64>,
        consecutive_context_window_errors: u32,
    }

    impl Pack {
        fn new() -> Self {
            Self {
                model_item_id: None,
                final_text_model_item_id: None,
                first_ttft_ms: None,
                current_session_id: None,
                current_run_id: None,
                final_text: String::new(),
                last_finish_reason: None,
                total_prompt: 0,
                total_completion: 0,
                total_cache_read: 0,
                total_cache_creation: 0,
                total_tool_calls: 0,
                total_observation_tool_calls: 0,
                step_recorder: StepRecorder::with_persistence_for_run(
                    TEST_USER_ID,
                    "s",
                    "t",
                    "test-run",
                ),
                all_tools_used: HashSet::new(),
                has_any_usage: false,
                messages: Vec::new(),
                last_measured_prompt_tokens: None,
                consecutive_context_window_errors: 0,
            }
        }

        fn ingest_mut(&mut self) -> AgenticTurnIngestMut<'_> {
            AgenticTurnIngestMut {
                model_item_id: self.model_item_id.as_deref(),
                final_text_model_item_id: &mut self.final_text_model_item_id,
                first_ttft_ms: &mut self.first_ttft_ms,
                current_session_id: &mut self.current_session_id,
                current_run_id: &mut self.current_run_id,
                final_text: &mut self.final_text,
                last_finish_reason: &mut self.last_finish_reason,
                total_prompt: &mut self.total_prompt,
                total_completion: &mut self.total_completion,
                total_cache_read: &mut self.total_cache_read,
                total_cache_creation: &mut self.total_cache_creation,
                total_tool_calls: &mut self.total_tool_calls,
                total_observation_tool_calls: &mut self.total_observation_tool_calls,
                step_recorder: &mut self.step_recorder,
                all_tools_used: &mut self.all_tools_used,
                has_any_usage: &mut self.has_any_usage,
                messages: &mut self.messages,
                last_measured_prompt_tokens: &mut self.last_measured_prompt_tokens,
                consecutive_context_window_errors: &mut self.consecutive_context_window_errors,
            }
        }
    }

    #[tokio::test]
    async fn incomplete_server_stream_preserves_partial_without_contract_error() {
        use crate::interruption::{
            InterruptionKind, InterruptionRecord, InterruptionStateSummary, ResumeAction,
        };
        use crate::sse::stream_host::{NoopSseStreamHost, consume_sse_stream, stream_idle_timeout};
        let record = InterruptionRecord::new(
            InterruptionKind::ExecutionIncomplete,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary::default(),
        );
        for split in [false, true] {
            for with_provisional_error in [false, true] {
                let mut events = vec![
                    json!({"type":"session_info", "session_id":"session", "run_id":"root"}),
                    json!({"type":"text_done", "full_text":"Preserved partial answer.", "model_item_id":"answer-1", "partial":true}),
                    json!({"type":"usage", "usage_scope":"run_total", "input_tokens":12, "output_tokens":3, "tool_call_count":4}),
                ];
                if with_provisional_error {
                    events.push(json!({"type":"run_error", "run_id":"root", "error_code":"execution_incomplete", "error_kind":null, "error":record.user_message}));
                    events.push(json!({"type":"tool_request", "run_id":"root", "session_id":"session", "request_id":"late", "tool":"read_file", "args":{"path":"secret"}, "schema_admitted_by_server":true}));
                }
                events.push(
                    json!({"type":"run_finished", "run_id":"root", "owner_generation":1,
                    "status":"failed", "error_code":"execution_incomplete", "error_kind":null,
                    "error":record.user_message, "interruption":record.to_json()}),
                );
                let frames = events
                    .into_iter()
                    .map(|event| format!("data: {event}\n\n"))
                    .collect::<Vec<_>>();
                let chunks: Vec<Result<Vec<u8>, String>> = if split {
                    frames
                        .into_iter()
                        .map(|frame| Ok(frame.into_bytes()))
                        .collect()
                } else {
                    vec![Ok(frames.concat().into_bytes())]
                };
                let mut source = futures_util::stream::iter(chunks);
                let (result, _) = consume_sse_stream(
                    &mut source,
                    &mut NoopSseStreamHost::default(),
                    stream_idle_timeout(),
                )
                .await;
                let accum = result.accum;
                assert!(accum.has_authoritative_interrupted_terminal(), "{accum:?}");
                assert!(accum.error_kind.is_none());
                assert_eq!(accum.full_text, "Preserved partial answer.");
                assert!(result.tool_results.is_empty(), "late work must not execute");
                let mut pack = Pack::new();
                assert_eq!(
                    ingest_remote_server_turn(&accum, Some(3), None, "request", pack.ingest_mut()),
                    AgenticTurnIngestOutcome::Break
                );
                assert_eq!(pack.final_text, "Preserved partial answer.");
                assert_eq!(pack.final_text_model_item_id.as_deref(), Some("answer-1"));
                assert_eq!((pack.total_prompt, pack.total_completion), (12, 3));
                assert_eq!(pack.total_tool_calls, 4);
                assert!(
                    pack.messages.is_empty(),
                    "ordinary ingest must not commit a completed answer"
                );
                assert_eq!(
                    accum.server_interruption.as_ref().unwrap()["user_message"],
                    record.user_message
                );
            }
        }
    }

    #[test]
    fn remote_admission_rejects_missing_terminal_and_pending_work_without_losing_partial_facts() {
        for (terminal, pending, error, kind, override_kind) in [
            (false, false, None, None, None),
            (true, true, None, None, None),
            (
                false,
                false,
                None,
                Some(astra_core::ErrorKind::ServerError),
                None,
            ),
            (
                true,
                false,
                Some("provider failed after output"),
                None,
                None,
            ),
            (
                true,
                false,
                Some("original provider error"),
                Some(astra_core::ErrorKind::ServerError),
                Some(astra_core::ErrorKind::RateLimit),
            ),
        ] {
            let accum = ChatTurnSseAccum {
                session_id: Some("session".into()),
                run_id: Some("physical-run".into()),
                model_item_id: Some("current-model-item".into()),
                full_text: "current partial response".into(),
                prompt_tokens: 12,
                completion_tokens: 3,
                has_usage: true,
                server_loop_terminal: terminal,
                has_tool_calls: pending,
                error_message: error.map(str::to_owned),
                error_kind: kind,
                ..Default::default()
            };
            let mut pack = Pack::new();
            pack.final_text = "stale candidate".into();
            pack.model_item_id = Some("stale-model-item".into());
            let outcome = ingest_remote_server_turn(
                &accum,
                Some(8),
                override_kind,
                "request",
                pack.ingest_mut(),
            );
            let AgenticTurnIngestOutcome::Fatal(failure) = outcome else {
                panic!("remote boundary must return a failure, never client continuation");
            };
            if let Some(kind) = override_kind.or(kind) {
                assert_eq!(failure.kind, kind);
            } else if error.is_none() {
                assert_eq!(failure.kind, astra_core::ErrorKind::ContractViolation);
            }
            if let Some(error) = error {
                assert_eq!(failure.message, error);
            }
            assert_eq!(pack.current_run_id.as_deref(), Some("physical-run"));
            assert_eq!(pack.current_session_id.as_deref(), Some("session"));
            assert_eq!((pack.total_prompt, pack.total_completion), (12, 3));
            assert_eq!(pack.total_tool_calls, 0);
            assert_eq!(pack.final_text, "current partial response");
            assert_eq!(
                pack.final_text_model_item_id.as_deref(),
                Some("current-model-item")
            );
            assert!(
                pack.messages.is_empty(),
                "partial output is not a successful commit"
            );
        }
    }

    #[test]
    fn terminal_history_uses_current_turn_and_model_identity() {
        for (messages, identity, should_append) in [
            (
                vec![
                    json!({"role":"user","content":"answer"}),
                    json!({"role":"assistant","content":"same","model_item_id":"A"}),
                    json!({"role":"assistant","model_item_id":"B","tool_calls":[{"id":"call"}]}),
                    json!({"role":"tool","tool_call_id":"call","content":"done"}),
                ],
                Some("A"),
                false,
            ),
            (
                vec![
                    json!({"role":"assistant","content":"same","model_item_id":"A"}),
                    json!({"role":"user","content":"new turn"}),
                ],
                Some("A"),
                true,
            ),
            (
                vec![
                    json!({"role":"user","content":"answer"}),
                    json!({"role":"assistant","content":"same","model_item_id":"A"}),
                ],
                Some("B"),
                true,
            ),
            (
                vec![
                    json!({"role":"user","content":"answer"}),
                    json!({"role":"assistant","content":"same","model_item_id":"A"}),
                ],
                Some("A"),
                false,
            ),
            (
                vec![
                    json!({"role":"user","content":"answer"}),
                    json!({"role":"assistant","content":"same"}),
                ],
                None,
                false,
            ),
            (
                vec![
                    json!({"role":"user","content":"answer"}),
                    json!({"role":"assistant","content":"same"}),
                    json!({"role":"assistant","content":"later update"}),
                ],
                None,
                true,
            ),
            (
                vec![
                    json!({"role":"assistant","content":"same"}),
                    json!({"role":"user","content":"new turn"}),
                ],
                None,
                true,
            ),
        ] {
            let mut messages = messages;
            let appended = terminal_assistant_message_to_append(&messages, "same", identity);
            assert_eq!(appended.is_some(), should_append);
            if let Some(message) = appended {
                assert_eq!(astra_turn_types::model_item_id(&message), identity);
                messages.push(message);
            }
            assert!(terminal_assistant_message_to_append(&messages, "same", identity).is_none());
        }
    }

    #[test]
    fn conflicting_physical_input_evidence_stays_invalid_through_snapshot_and_ingest() {
        let accum = ChatTurnSseAccum {
            current_request_usage: astra_turn_types::RequestTokenUsage::try_new(50, 50, 0, 10).ok(),
            current_request_input_tokens: Some(200),
            ..Default::default()
        };
        assert_eq!(accum.measured_request_input_tokens(), None);

        let snap = agentic_turn_stream_snapshot_from_sse_accum(&accum, None);
        assert_eq!(snap.measured_request_input_tokens(), None);
        let mut pack = Pack::new();
        pack.last_measured_prompt_tokens = Some(123);
        let _ = ingest_agentic_turn_stream(&snap, "continue this session", pack.ingest_mut());
        assert_eq!(pack.last_measured_prompt_tokens, None);
    }

    #[test]
    fn ingest_binds_step_persistence_only_after_authoritative_run_pair() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let mut p = Pack::new();
        p.step_recorder = StepRecorder::with_deferred_persistence_for_run(
            TEST_USER_ID,
            "ephemeral",
            "task-1",
            "test-run",
        );
        p.step_recorder.begin_turn(1);

        let session_id = Some("authoritative-session".to_string());
        let run_id = None;
        let error_message = None;
        let tool_calls = Vec::new();
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &session_id,
            run_id: &run_id,
            full_text: "",
            tool_calls: &tool_calls,
            server_execution_summary: None,
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: false,
            error_message: &error_message,
            error_kind: None,
        };

        let outcome = ingest_agentic_turn_stream(&snap, "continue this session", p.ingest_mut());

        assert_eq!(outcome, AgenticTurnIngestOutcome::Break);
        assert_eq!(
            p.current_session_id.as_deref(),
            Some("authoritative-session")
        );
        assert!(
            p.step_recorder
                .current_step()
                .unwrap()
                .step_id()
                .starts_with("ephemeral-run-")
        );
        assert!(
            astra_pipeline::step_checkpoint::FileBackedEventStore::new(
                TEST_USER_ID,
                "authoritative-session"
            )
            .all_events()
            .is_empty(),
            "a session-only frame must not persist recorder events"
        );

        // A later frame carrying both identities establishes the durable run
        // owner and flushes the buffered observations under that pair.
        let run_id = Some("authoritative-run".to_string());
        let full_text = "done";
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &session_id,
            run_id: &run_id,
            full_text,
            tool_calls: &tool_calls,
            server_execution_summary: None,
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: false,
            error_message: &error_message,
            error_kind: None,
        };
        let outcome = ingest_agentic_turn_stream(&snap, "continue this session", p.ingest_mut());
        assert_eq!(outcome, AgenticTurnIngestOutcome::Break);
        assert!(
            p.step_recorder
                .current_step()
                .unwrap()
                .step_id()
                .starts_with("authoritative-session-run-")
        );
        let persisted = astra_pipeline::step_checkpoint::FileBackedEventStore::new(
            TEST_USER_ID,
            "authoritative-session",
        );
        assert!(!persisted.all_events().is_empty());
        assert!(
            persisted
                .all_events()
                .iter()
                .all(|event| event.run_id == "authoritative-run"
                    && event.step_id.starts_with("authoritative-session-run-"))
        );
        assert!(!p.step_recorder.events().is_empty());
        assert!(
            p.step_recorder
                .events()
                .iter()
                .all(|event| event.run_id == "authoritative-run")
        );
    }

    #[test]
    fn server_execution_summary_is_observed_without_replaying_remote_work() {
        let accum = ChatTurnSseAccum {
            full_text: "completed remotely".to_string(),
            server_loop_terminal: true,
            server_execution_summary: Some(ServerLoopExecutionSummary {
                tool_calls_count: 3,
                observation_tool_calls_count: 2,
                tools_used: vec!["agent".to_string(), "tool_search".to_string()],
                llm_rounds: 4,
                tool_ledger_receipt: crate::tool_ledger_receipt::ToolLedgerReceipt::new(
                    "remote-run",
                    1,
                    3,
                    3,
                    0,
                    crate::tool_ledger_receipt::ToolLedgerResultClassCounts {
                        succeeded: 3,
                        ..Default::default()
                    },
                    3,
                    crate::tool_ledger_receipt::EMPTY_TOOL_LEDGER_ROOT,
                    true,
                ),
                token_usage_coverage: None,
                runtime_feedback: None,
            }),
            ..Default::default()
        };
        let snap = agentic_turn_stream_snapshot_from_sse_accum(&accum, Some(7));
        let mut p = Pack::new();

        let outcome = ingest_agentic_turn_stream(&snap, "delegate the work", p.ingest_mut());

        assert_eq!(outcome, AgenticTurnIngestOutcome::Break);
        assert_eq!(p.total_tool_calls, 3);
        assert_eq!(p.total_observation_tool_calls, 2);
        assert_eq!(
            p.all_tools_used,
            HashSet::from(["agent".into(), "tool_search".into()])
        );
        assert_eq!(p.final_text, "completed remotely");
        assert_eq!(p.messages.last().unwrap()["content"], "completed remotely");
    }

    #[test]
    fn server_run_total_does_not_replace_host_recorded_physical_context() {
        let summary = ServerLoopExecutionSummary {
            tool_calls_count: 2,
            observation_tool_calls_count: 0,
            tools_used: vec!["agent".into()],
            llm_rounds: 6,
            tool_ledger_receipt: crate::tool_ledger_receipt::ToolLedgerReceipt::new(
                "root-run",
                1,
                2,
                2,
                0,
                crate::tool_ledger_receipt::ToolLedgerResultClassCounts {
                    succeeded: 2,
                    ..Default::default()
                },
                2,
                crate::tool_ledger_receipt::EMPTY_TOOL_LEDGER_ROOT,
                true,
            ),
            token_usage_coverage: None,
            runtime_feedback: None,
        };
        let session_id = Some("s1".to_string());
        let run_id = Some("root-run".to_string());
        let error_message = None;
        let tool_calls = Vec::new();
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &session_id,
            run_id: &run_id,
            full_text: "done",
            tool_calls: &tool_calls,
            server_execution_summary: Some(&summary),
            prompt_tokens: 73_000,
            completion_tokens: 2_000,
            cache_read_tokens: 149_000,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: Some(
                astra_turn_types::RequestTokenUsage::try_new(1_700, 37_000, 0, 200).unwrap(),
            ),
            has_usage: true,
            error_message: &error_message,
            error_kind: None,
        };
        let mut p = Pack::new();
        p.last_measured_prompt_tokens = Some(99_000);

        let outcome =
            ingest_agentic_turn_stream(&snap, "finish the delegated work", p.ingest_mut());

        assert_eq!(outcome, AgenticTurnIngestOutcome::Break);
        assert_eq!(
            p.total_prompt, 73_000,
            "accounting still retains run totals"
        );
        assert_eq!(p.total_cache_read, 149_000);
        assert_eq!(
            p.last_measured_prompt_tokens,
            Some(38_700),
            "context calibration must retain the final root request, not root-plus-child usage"
        );
    }

    #[test]
    fn snapshot_from_sse_accum_matches_fields() {
        let accum = ChatTurnSseAccum {
            qualified_usage: Some(
                astra_turn_types::CanonicalTokenUsage::new(Some(3), None, None, Some(4)).unwrap(),
            ),
            session_id: Some("s1".into()),
            run_id: Some("r1".into()),
            full_text: "hi".into(),
            tool_calls: vec![json!({"name": "bash"})],
            prompt_tokens: 3,
            completion_tokens: 4,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            has_usage: true,
            error_message: Some("e".into()),
            error_kind: Some(astra_core::ErrorKind::MissingModelSelection),
            ..Default::default()
        };
        let snap = agentic_turn_stream_snapshot_from_sse_accum(&accum, Some(99));
        assert_eq!(snap.ttft_ms, Some(99));
        assert_eq!(snap.session_id.as_deref(), Some("s1"));
        assert_eq!(snap.run_id.as_deref(), Some("r1"));
        assert_eq!(snap.full_text, "hi");
        assert_eq!(snap.tool_calls.len(), 1);
        assert_eq!(snap.prompt_tokens, 3);
        assert_eq!(snap.completion_tokens, 4);
        assert!(snap.has_usage);
        assert_eq!(snap.qualified_usage, accum.qualified_usage);
        assert_eq!(snap.qualified_usage.unwrap().cached_input_tokens(), None);
        assert_eq!(snap.error_message.as_deref(), Some("e"));
        assert_eq!(
            snap.error_kind,
            Some(astra_core::ErrorKind::MissingModelSelection)
        );
    }

    #[test]
    fn absent_host_error_kind_does_not_erase_sse_classification() {
        let accum = ChatTurnSseAccum {
            error_message: Some("durable inference conflict".into()),
            error_kind: Some(astra_core::ErrorKind::ContractViolation),
            ..Default::default()
        };

        let snap = agentic_turn_stream_snapshot_with_kind(&accum, None, None);
        assert_eq!(
            snap.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
    }

    #[test]
    fn host_error_kind_overrides_sse_classification_when_present() {
        let accum = ChatTurnSseAccum {
            error_message: Some("provider rejected request".into()),
            error_kind: Some(astra_core::ErrorKind::Unknown),
            ..Default::default()
        };

        let snap = agentic_turn_stream_snapshot_with_kind(
            &accum,
            None,
            Some(astra_core::ErrorKind::InvalidRequest),
        );
        assert_eq!(snap.error_kind, Some(astra_core::ErrorKind::InvalidRequest));
    }

    #[test]
    fn map_ingest_outcome_control() {
        let err = astra_core::ClassifiedError::new(astra_core::ErrorKind::Unknown, "x");
        assert_eq!(
            map_ingest_outcome_to_iteration_control(AgenticTurnIngestOutcome::Fatal(err.clone())),
            AgenticIngestIterationControl::Fatal(err)
        );
        assert_eq!(
            map_ingest_outcome_to_iteration_control(AgenticTurnIngestOutcome::Break),
            AgenticIngestIterationControl::BreakLoop
        );
        assert_eq!(
            map_ingest_outcome_to_iteration_control(AgenticTurnIngestOutcome::Continue),
            AgenticIngestIterationControl::ContinueIterating
        );
        assert_eq!(
            map_ingest_outcome_to_iteration_control(AgenticTurnIngestOutcome::HasToolCalls),
            AgenticIngestIterationControl::ProceedWithToolCalls
        );
    }

    #[test]
    fn fatal_on_error_message() {
        let err = Some("boom".to_string());
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: false,
            error_message: &err,
            error_kind: None,
        };
        let mut pack = Pack::new();
        let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());
        assert!(matches!(out, AgenticTurnIngestOutcome::Fatal(ref e) if e.message == "boom"));
        assert_eq!(pack.consecutive_context_window_errors, 0);
    }

    #[test]
    fn fatal_preclassified_context_window_increments_ptl_streak() {
        let err = Some("prompt is too long".to_string());
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 5,
            completion_tokens: 1,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &err,
            error_kind: Some(astra_core::ErrorKind::ContextWindow),
        };
        let mut pack = Pack::new();
        pack.consecutive_context_window_errors = 1;
        let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());
        assert!(matches!(out, AgenticTurnIngestOutcome::Fatal(ref e)
            if e.kind == astra_core::ErrorKind::ContextWindow
            && e.message == "prompt is too long"
        ));
        assert_eq!(pack.consecutive_context_window_errors, 2);
    }

    #[test]
    fn fatal_non_context_resets_ptl_streak() {
        for (text, expected) in [
            ("rate limited", "rate limited"),
            ("[rate_limit] rate limited", "rate limited"),
            ("[auth] rate limited", "[auth] rate limited"),
        ] {
            let err = Some(text.to_string());
            let snap = AgenticTurnStreamSnapshot {
                ttft_ms: None,
                session_id: &None,
                run_id: &None,
                full_text: "",
                tool_calls: &[],
                server_execution_summary: None,
                prompt_tokens: 0,
                completion_tokens: 0,
                cache_read_tokens: 0,
                cache_creation_tokens: 0,
                qualified_usage: None,
                current_request_input_tokens: None,
                current_request_usage: None,
                has_usage: false,
                error_message: &err,
                error_kind: Some(astra_core::ErrorKind::RateLimit),
            };
            let mut pack = Pack::new();
            pack.consecutive_context_window_errors = 4;
            let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());
            assert!(matches!(out, AgenticTurnIngestOutcome::Fatal(ref e)
            if e.kind == astra_core::ErrorKind::RateLimit && e.message == expected));
            assert_eq!(pack.consecutive_context_window_errors, 0);
        }
    }

    #[test]
    fn fatal_structured_body_too_large_is_not_context_window() {
        let err = Some(
            r#"LLM error 413: {"error":{"message":"request body too large","type":"request_body_too_large","param":null,"code":"request_body_too_large","request_id":"req_abc123"}}"#
                .to_string(),
        );
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: false,
            error_message: &err,
            error_kind: None,
        };
        let mut pack = Pack::new();
        pack.consecutive_context_window_errors = 3;
        let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());
        assert!(matches!(&out, AgenticTurnIngestOutcome::Fatal(e)
            if e.kind == astra_core::ErrorKind::InvalidRequest
        ));
        assert_eq!(pack.consecutive_context_window_errors, 0);
    }

    /// Untyped provider errors retain one recovery contract from SSE dispatch
    /// through snapshot and ingestion. Supported generic input-overflow
    /// envelopes use the same core projection as HTTP; output parameters and
    /// unstructured prose remain outside context recovery.
    #[test]
    fn fatal_generic_provider_errors_share_http_semantics_through_sse() {
        for (message, expected_kind, expected_streak) in [
            (
                r#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 200000 tokens > 200000 maximum"},"request_id":"req_011CSHoEeqs5C35K2UUqR7Fy"}"#,
                astra_core::ErrorKind::ContextWindow,
                2,
            ),
            (
                r#"{"error":{"code":null,"type":"invalid_request_error","param":null,"message":"This model's maximum context length is 8001 tokens, however you requested 8184 tokens (7672 in your prompt; 512 for the completion)"}}"#,
                astra_core::ErrorKind::ContextWindow,
                2,
            ),
            (
                r#"{"error":{"code":"context_window_exceeded","type":"invalid_request_error","message":"request rejected"}}"#,
                astra_core::ErrorKind::ContextWindow,
                2,
            ),
            (
                r#"{"error":{"code":null,"type":"invalid_request","message":"prompt is too long"}}"#,
                astra_core::ErrorKind::ContextWindow,
                2,
            ),
            (
                r#"{"error":{"code":"","type":"invalid_request_error","message":"prompt is too long"}}"#,
                astra_core::ErrorKind::ContextWindow,
                2,
            ),
            (
                r#"{"error":{"type":"rate_limit_error","message":"This request would exceed the rate limit of 50,000 input tokens per minute"}}"#,
                astra_core::ErrorKind::RateLimit,
                0,
            ),
            (
                r#"{"error":{"type":"rate_limit_error","message":"Rate limit: too many tokens in the input per minute"}}"#,
                astra_core::ErrorKind::RateLimit,
                0,
            ),
            (
                r#"{"error":{"type":"BadRequestError","param":"input_tokens","code":400,"message":"This model's maximum context length is 3 tokens. However, your request has 8 input tokens. Please reduce the length of the input messages. (parameter=input_tokens, value=8)"}}"#,
                astra_core::ErrorKind::ContextWindow,
                2,
            ),
            (
                r#"{"error":{"type":"BadRequestError","param":"max_tokens","code":400,"message":"max_tokens is too large; maximum output is 8192"}}"#,
                astra_core::ErrorKind::Unknown,
                0,
            ),
            (
                r#"{"error":{"code":"invalid_value","type":"invalid_request_error","param":"max_tokens","message":"max_tokens is too large; maximum output is 8192"}}"#,
                astra_core::ErrorKind::Unknown,
                0,
            ),
            (
                r#"{"error":{"code":429,"message":"Too many tokens in the input per minute"}}"#,
                astra_core::ErrorKind::RateLimit,
                0,
            ),
            (
                r#"{"error":{"code":429,"type":"invalid_request","message":"Too many tokens in the input per minute"}}"#,
                astra_core::ErrorKind::RateLimit,
                0,
            ),
            (
                r#"{"error":{"message":"rate limited","type":"rate_limit","code":"rate_limit_exceeded"}}"#,
                astra_core::ErrorKind::RateLimit,
                0,
            ),
            (
                r#"{"error":{"message":"slow down","type":"rate_limit","code":"slow_down"}}"#,
                astra_core::ErrorKind::RateLimit,
                0,
            ),
            (
                "429 rate limit: too many tokens per minute",
                astra_core::ErrorKind::Unknown,
                0,
            ),
            ("prompt is too long", astra_core::ErrorKind::Unknown, 0),
        ] {
            let mut accum = ChatTurnSseAccum::default();
            crate::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
                &format!("data: {}\n\n", json!({"type":"error","message":message})),
                &mut accum,
                &mut Vec::new(),
            );
            let snap = agentic_turn_stream_snapshot_from_sse_accum(&accum, None);
            assert_eq!(
                snap.error_kind, None,
                "test must exercise the unclassified SSE fallback"
            );

            let mut pack = Pack::new();
            pack.consecutive_context_window_errors = 1;
            let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());
            assert!(
                matches!(&out, AgenticTurnIngestOutcome::Fatal(error)
                    if error.kind == expected_kind),
                "unexpected outcome for {message}: {out:?}"
            );
            assert_eq!(pack.consecutive_context_window_errors, expected_streak);
        }
    }

    #[test]
    fn fatal_structured_context_length_exceeded_is_context_window() {
        let err = Some(
            r#"LLM error 400: {"error":{"message":"maximum context length exceeded","type":"context_length_exceeded","code":"context_length_exceeded","request_id":"req_def456"}}"#
                .to_string(),
        );
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 5,
            completion_tokens: 1,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &err,
            error_kind: None,
        };
        let mut pack = Pack::new();
        pack.consecutive_context_window_errors = 1;
        let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());
        assert!(matches!(&out, AgenticTurnIngestOutcome::Fatal(e)
            if e.kind == astra_core::ErrorKind::ContextWindow
        ));
        assert_eq!(pack.consecutive_context_window_errors, 2);
    }

    #[test]
    fn fatal_unstructured_error_is_unknown() {
        let cases = [(
            "Error: Could not validate credentials",
            astra_core::ErrorKind::Unknown,
        )];

        for (message, expected_kind) in cases {
            let err = Some(message.to_string());
            let snap = AgenticTurnStreamSnapshot {
                ttft_ms: None,
                session_id: &None,
                run_id: &None,
                full_text: "",
                tool_calls: &[],
                server_execution_summary: None,
                prompt_tokens: 0,
                completion_tokens: 0,
                cache_read_tokens: 0,
                cache_creation_tokens: 0,
                qualified_usage: None,
                current_request_input_tokens: None,
                current_request_usage: None,
                has_usage: false,
                error_message: &err,
                error_kind: None,
            };
            let mut pack = Pack::new();
            pack.consecutive_context_window_errors = 3;
            let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());

            assert!(
                matches!(out, AgenticTurnIngestOutcome::Fatal(ref e)
                    if e.kind == expected_kind && e.message == message),
                "unexpected ingest outcome for {message:?}: {out:?}"
            );
            assert_eq!(pack.consecutive_context_window_errors, 0);
        }
    }

    #[test]
    fn break_when_no_tools_and_no_edge() {
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: Some(12),
            session_id: &None,
            run_id: &None,
            full_text: "ok",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 1,
            completion_tokens: 2,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());
        assert_eq!(out, AgenticTurnIngestOutcome::Break);
        assert_eq!(pack.first_ttft_ms, Some(12u64));
        assert_eq!(pack.total_prompt, 1);
        assert_eq!(pack.total_completion, 2);
        assert!(pack.has_any_usage);
        assert_eq!(pack.last_measured_prompt_tokens, None);
        assert_eq!(pack.consecutive_context_window_errors, 0);
        assert_eq!(pack.messages.len(), 1, "final assistant should persist");
        assert_eq!(pack.messages[0]["role"], "assistant");
        assert_eq!(pack.messages[0]["content"], "ok");
    }

    #[test]
    fn prompt_calibration_uses_only_explicit_physical_evidence() {
        let mut pack = Pack::new();
        pack.last_measured_prompt_tokens = Some(999);
        for physical in [
            None,
            Some(astra_turn_types::RequestTokenUsage::default()),
            Some(astra_turn_types::RequestTokenUsage::try_new(100, 900, 20, 5).unwrap()),
            None,
        ] {
            let accum = ChatTurnSseAccum {
                prompt_tokens: 12_000,
                cache_read_tokens: 38_000,
                has_usage: true,
                qualified_usage: None,
                current_request_input_tokens: None,
                current_request_usage: physical,
                ..Default::default()
            };
            let snapshot = agentic_turn_stream_snapshot_from_sse_accum(&accum, None);
            ingest_agentic_turn_stream(&snapshot, "hi", pack.ingest_mut());
            assert_eq!(
                pack.last_measured_prompt_tokens,
                physical.map(|usage| {
                    usage.fresh_input_tokens + usage.cache_read_tokens + usage.cache_creation_tokens
                })
            );
        }
    }

    #[test]
    fn early_ingest_exits_update_physical_evidence_without_resetting_error_streak() {
        for guarded in [false, true] {
            for physical in [None, Some(astra_turn_types::RequestTokenUsage::default())] {
                let mut pack = Pack::new();
                pack.last_measured_prompt_tokens = Some(999);
                pack.consecutive_context_window_errors = 2;
                let accum = ChatTurnSseAccum {
                    full_text: if guarded {
                        "<ask_astra_data><query>previous task?</query></ask_astra_data>".into()
                    } else {
                        String::new()
                    },
                    error_message: (!guarded).then(|| "context too long".into()),
                    error_kind: (!guarded).then_some(astra_core::ErrorKind::ContextWindow),
                    qualified_usage: None,
                    current_request_input_tokens: None,
                    current_request_usage: physical,
                    ..Default::default()
                };
                let snapshot = agentic_turn_stream_snapshot_from_sse_accum(&accum, None);
                let outcome = ingest_agentic_turn_stream(&snapshot, "hi", pack.ingest_mut());
                assert_eq!(pack.last_measured_prompt_tokens, physical.map(|_| 0));
                assert_eq!(
                    pack.consecutive_context_window_errors,
                    if guarded { 2 } else { 3 }
                );
                if guarded {
                    assert_eq!(outcome, AgenticTurnIngestOutcome::Break);
                } else {
                    assert!(matches!(outcome, AgenticTurnIngestOutcome::Fatal(_)));
                }
            }
        }
    }

    #[test]
    fn has_tool_calls_from_server_tool_calls() {
        let tcs = vec![json!({
            "id": "call-1",
            "type": "function",
            "function": {"name": "read_file", "arguments": "{}"}
        })];
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "",
            tool_calls: &tcs,
            server_execution_summary: None,
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: false,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());
        assert_eq!(out, AgenticTurnIngestOutcome::HasToolCalls);
        assert!(pack.all_tools_used.contains("read_file"));
    }

    #[test]
    fn has_tool_calls_records_exact_canonical_tool_names() {
        let tcs = vec![
            json!({"id": "call-1", "type": "function", "function": {"name": "read_file", "arguments": "{}"}}),
            json!({"id": "call-2", "type": "function", "function": {"name": "read_file", "arguments": "{}"}}),
        ];
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "",
            tool_calls: &tcs,
            server_execution_summary: None,
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: false,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());

        assert_eq!(out, AgenticTurnIngestOutcome::HasToolCalls);
        assert_eq!(pack.total_tool_calls, 2);
        assert_eq!(
            pack.all_tools_used,
            HashSet::from(["read_file".to_string()])
        );
    }

    #[test]
    fn provider_tool_names_are_canonicalized_before_recording() {
        let calls = [" bash ", "bash", " "]
            .into_iter()
            .enumerate()
            .map(|(i, name)| {
                json!({"id": format!("call-{i}"), "type": "function", "function": {
                    "name": name, "arguments": "{}"
                }})
            })
            .collect::<Vec<_>>();
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "",
            tool_calls: &calls,
            server_execution_summary: None,
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: false,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());

        assert_eq!(out, AgenticTurnIngestOutcome::HasToolCalls);
        assert_eq!(pack.total_tool_calls, 3);
        assert_eq!(pack.all_tools_used, HashSet::from(["bash".to_string()]));
    }

    #[test]
    fn has_tool_calls_from_canonical_server_tool_calls() {
        let tcs = vec![json!({
            "id": "call_1",
            "type": "function",
            "function": {
                "name": "read_file",
                "arguments": "{\"path\":\"a.rs\"}"
            }
        })];
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "",
            tool_calls: &tcs,
            server_execution_summary: None,
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: false,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        let out = ingest_agentic_turn_stream(&snap, "hi", pack.ingest_mut());
        assert_eq!(out, AgenticTurnIngestOutcome::HasToolCalls);
        assert!(pack.all_tools_used.contains("read_file"));
    }

    #[test]
    fn tool_turn_draft_text_does_not_become_final_output() {
        for draft in [
            "intermediate analysis before tool calls",
            "How does authentication work?",
        ] {
            let tcs = vec![
                json!({"id": "preamble-tool", "type": "function", "function": {"name": "bash", "arguments": "{}"}}),
            ];
            let snap = AgenticTurnStreamSnapshot {
                ttft_ms: None,
                session_id: &None,
                run_id: &None,
                full_text: draft,
                tool_calls: &tcs,
                server_execution_summary: None,
                prompt_tokens: 1,
                completion_tokens: 2,
                cache_read_tokens: 0,
                cache_creation_tokens: 0,
                qualified_usage: None,
                current_request_input_tokens: None,
                current_request_usage: None,
                has_usage: true,
                error_message: &None,
                error_kind: None,
            };
            let mut pack = Pack::new();
            pack.final_text = "previous stable answer".to_string();
            let out = ingest_agentic_turn_stream(
                &snap,
                "How does authentication work?",
                pack.ingest_mut(),
            );
            assert_eq!(out, AgenticTurnIngestOutcome::HasToolCalls);
            assert_eq!(
                pack.final_text, "previous stable answer",
                "tool-call preambles are intermediate and must not overwrite the user-visible final answer"
            );
        }
    }

    #[test]
    fn model_item_identity_survives_partial_failure_and_distinguishes_equal_responses() {
        let mut pack = Pack::new();
        for (id, text, failed) in [
            ("accepted-A", "same answer", false),
            ("partial-P", "unfinished", true),
            ("resume-B", "same answer", false),
        ] {
            pack.model_item_id = Some(id.into());
            let accum = ChatTurnSseAccum {
                full_text: text.into(),
                error_message: failed.then(|| "transport interrupted".into()),
                error_kind: failed.then_some(astra_core::ErrorKind::Network),
                ..Default::default()
            };
            let snap = agentic_turn_stream_snapshot_from_sse_accum(&accum, None);
            let outcome = ingest_agentic_turn_stream(&snap, "answer", pack.ingest_mut());
            if failed {
                assert!(matches!(outcome, AgenticTurnIngestOutcome::Fatal(_)));
                assert_eq!(pack.final_text, "same answer");
                assert_eq!(pack.final_text_model_item_id.as_deref(), Some("accepted-A"));
                assert_eq!(pack.messages.len(), 1);
            }
        }
        assert_eq!(pack.final_text_model_item_id.as_deref(), Some("resume-B"));
        assert_eq!(pack.messages.len(), 2);
        assert_eq!(
            astra_turn_types::model_item_id(&pack.messages[0]),
            Some("accepted-A")
        );
        assert_eq!(
            astra_turn_types::model_item_id(&pack.messages[1]),
            Some("resume-B")
        );
        assert_eq!(pack.messages[0]["content"], pack.messages[1]["content"]);
    }

    #[test]
    fn no_tool_runtime_scaffolding_retry_preserves_prior_final_answer() {
        let prior_answer = "Final answer that satisfies the user's request.";
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "Runtime follow-up without any new tool evidence.",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 10,
            completion_tokens: 5,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        pack.model_item_id = Some("retry-B".into());
        pack.final_text_model_item_id = Some("accepted-A".into());
        pack.final_text = prior_answer.to_string();
        pack.messages.push(json!({
            "role": "assistant",
            "content": prior_answer,
        }));
        pack.messages.push(astra_turn_types::runtime_owned_message(
            "user",
            "first arbitrary runtime follow-up",
            astra_turn_types::RuntimeMessageDelivery::RequiredContext,
        ));
        pack.messages.push(astra_turn_types::runtime_owned_message(
            "user",
            "second arbitrary runtime follow-up",
            astra_turn_types::RuntimeMessageDelivery::EphemeralControl,
        ));

        let out = ingest_agentic_turn_stream(&snap, "give advice only", pack.ingest_mut());

        assert_eq!(out, AgenticTurnIngestOutcome::Break);
        assert_eq!(pack.final_text, prior_answer);
        assert_eq!(pack.final_text_model_item_id.as_deref(), Some("accepted-A"));
        assert_eq!(
            pack.messages.len(),
            3,
            "no-tool runtime-scaffolding retries must not append or replace the user-visible answer"
        );
    }

    #[test]
    fn no_tool_regular_user_followup_can_replace_prior_final_answer() {
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "Updated answer for the user's follow-up.",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 10,
            completion_tokens: 5,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        pack.final_text = "Previous answer.".to_string();
        pack.messages.push(json!({
            "role": "assistant",
            "content": "Previous answer.",
        }));
        pack.messages.push(json!({
            "role": "user",
            "content": "Please adjust the recommendation.",
        }));

        let out = ingest_agentic_turn_stream(
            &snap,
            "Please adjust the recommendation.",
            pack.ingest_mut(),
        );

        assert_eq!(out, AgenticTurnIngestOutcome::Break);
        assert_eq!(pack.final_text, "Updated answer for the user's follow-up.");
        assert_eq!(pack.messages.len(), 3);
    }

    #[test]
    fn text_only_model_output_finishes_without_synthetic_retry_history() {
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: Some(50),
            session_id: &None,
            run_id: &None,
            full_text: "Here are your recent PRs: ...",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 100,
            completion_tokens: 200,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        let out = ingest_agentic_turn_stream(&snap, "show me the latest PR", pack.ingest_mut());
        assert_eq!(out, AgenticTurnIngestOutcome::Break);
        assert_eq!(pack.final_text, "Here are your recent PRs: ...");
        assert_eq!(pack.last_measured_prompt_tokens, None);
        assert_eq!(pack.messages.len(), 1);
        assert_eq!(pack.messages[0]["role"], "assistant");
        assert_eq!(pack.messages[0]["content"], "Here are your recent PRs: ...");
    }

    #[test]
    fn ingest_replaces_internal_protocol_text_before_persisting_final() {
        let mut pack = Pack::new();
        let snapshot = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "<ask_astra_data><query>previous task?</query></ask_astra_data>",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 10,
            completion_tokens: 20,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &None,
            error_kind: None,
        };

        let out = ingest_agentic_turn_stream(&snapshot, "hi", pack.ingest_mut());

        assert_eq!(out, AgenticTurnIngestOutcome::Break);
        assert_eq!(
            pack.final_text,
            crate::response_guard::INTERNAL_PROTOCOL_FALLBACK
        );
        assert_eq!(
            pack.last_finish_reason.as_deref(),
            Some(crate::response_guard::RESPONSE_GUARD_REDACTED_FINISH_REASON)
        );
        assert_eq!(
            pack.messages.last().unwrap()["content"],
            crate::response_guard::INTERNAL_PROTOCOL_FALLBACK
        );
    }

    #[test]
    fn snapshot_captures_nonzero_cache_tokens() {
        let accum = ChatTurnSseAccum {
            prompt_tokens: 1000,
            completion_tokens: 500,
            cache_read_tokens: 250,
            cache_creation_tokens: 100,
            has_usage: true,
            ..Default::default()
        };
        let snap = agentic_turn_stream_snapshot_from_sse_accum(&accum, None);
        assert_eq!(snap.cache_read_tokens, 250);
        assert_eq!(snap.cache_creation_tokens, 100);
    }

    #[test]
    fn cache_tokens_accumulate_across_turns() {
        let snap1 = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "turn1",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 100,
            completion_tokens: 50,
            cache_read_tokens: 80,
            cache_creation_tokens: 20,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        let out = ingest_agentic_turn_stream(&snap1, "q1", pack.ingest_mut());
        assert_eq!(out, AgenticTurnIngestOutcome::Break);
        assert_eq!(pack.total_cache_read, 80);
        assert_eq!(pack.total_cache_creation, 20);
        assert_eq!(pack.total_prompt, 100);
        assert_eq!(pack.total_completion, 50);

        // Second turn: cache tokens accumulate
        let snap2 = AgenticTurnStreamSnapshot {
            full_text: "turn2",
            prompt_tokens: 200,
            completion_tokens: 100,
            cache_read_tokens: 150,
            cache_creation_tokens: 30,
            ..snap1
        };
        let out2 = ingest_agentic_turn_stream(&snap2, "q2", pack.ingest_mut());
        assert_eq!(out2, AgenticTurnIngestOutcome::Break);
        assert_eq!(pack.total_cache_read, 230); // 80 + 150
        assert_eq!(pack.total_cache_creation, 50); // 20 + 30
        assert_eq!(pack.total_prompt, 300); // 100 + 200
        assert_eq!(pack.total_completion, 150); // 50 + 100
    }

    #[test]
    fn zero_cache_tokens_dont_affect_accumulation() {
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "test",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 500,
            completion_tokens: 200,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        ingest_agentic_turn_stream(&snap, "q", pack.ingest_mut());
        assert_eq!(pack.total_cache_read, 0);
        assert_eq!(pack.total_cache_creation, 0);
        assert_eq!(pack.total_prompt, 500);
        assert_eq!(pack.total_completion, 200);
    }

    #[test]
    fn has_any_usage_propagated_with_cache_tokens() {
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "response",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 500,
            completion_tokens: 200,
            cache_read_tokens: 400,
            cache_creation_tokens: 50,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        assert!(!pack.has_any_usage);
        ingest_agentic_turn_stream(&snap, "q", pack.ingest_mut());
        assert!(pack.has_any_usage);
        assert_eq!(pack.total_cache_read, 400);
        assert_eq!(pack.total_cache_creation, 50);
    }

    #[test]
    fn cache_tokens_accumulate_independently_of_prompt_completion() {
        // First turn: only cache_read, no cache_creation
        let snap1 = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &None,
            run_id: &None,
            full_text: "t1",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 100,
            completion_tokens: 50,
            cache_read_tokens: 90,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &None,
            error_kind: None,
        };
        let mut pack = Pack::new();
        ingest_agentic_turn_stream(&snap1, "q", pack.ingest_mut());
        // Second turn: cache_creation but no cache_read
        let snap2 = AgenticTurnStreamSnapshot {
            full_text: "t2",
            cache_read_tokens: 0,
            cache_creation_tokens: 75,
            ..snap1
        };
        ingest_agentic_turn_stream(&snap2, "q", pack.ingest_mut());
        assert_eq!(pack.total_cache_read, 90); // only from turn 1
        assert_eq!(pack.total_cache_creation, 75); // only from turn 2
    }

    /// P1-B: consecutive_context_window_errors must reset to 0 on a successful
    /// turn. Without this, a context error → success → later context error
    /// escalates compaction unnecessarily.
    #[test]
    fn consecutive_context_window_errors_resets_on_success() {
        let mut pack = Pack::new();
        let session_id = None;
        let run_id = None;

        // Turn 1: context window error → counter should be 1
        let err_msg = Some("maximum context length exceeded".to_string());
        let snap = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &session_id,
            run_id: &run_id,
            full_text: "",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 100,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &err_msg,
            error_kind: Some(astra_core::ErrorKind::ContextWindow),
        };
        let outcome = ingest_agentic_turn_stream(&snap, "", pack.ingest_mut());
        assert!(matches!(outcome, AgenticTurnIngestOutcome::Fatal(_)));
        assert_eq!(
            pack.consecutive_context_window_errors, 1,
            "counter must be 1 after context window error"
        );

        // Turn 2: successful turn (no error) → counter must reset to 0
        let no_err: Option<String> = None;
        let snap_ok = AgenticTurnStreamSnapshot {
            ttft_ms: None,
            session_id: &session_id,
            run_id: &run_id,
            full_text: "done",
            tool_calls: &[],
            server_execution_summary: None,
            prompt_tokens: 50,
            completion_tokens: 10,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            qualified_usage: None,
            current_request_input_tokens: None,
            current_request_usage: None,
            has_usage: true,
            error_message: &no_err,
            error_kind: None,
        };
        let outcome = ingest_agentic_turn_stream(&snap_ok, "done", pack.ingest_mut());
        assert!(matches!(outcome, AgenticTurnIngestOutcome::Break));
        assert_eq!(
            pack.consecutive_context_window_errors, 0,
            "counter must reset to 0 after successful turn"
        );
    }
}
