use astra_core::agent_warn;
use sha2::{Digest, Sha256};

use super::super::agentic::headless_round::HeadlessStderrStyle;
use super::super::permission_gate::{PermissionCheckResult, permission_denied_error_result};
use super::*;
use astra_turn_core::headless_tool_assembly::{
    READ_ONLY_TOOLS, headless_idempotency_hit_openai_pair,
    headless_openai_duplicate_within_turn_pair, openai_tool_roundtrip_values,
    openai_tool_roundtrip_values_with_result_fields, unknown_local_tool_error_message,
};
use astra_turn_core::headless_tool_body_preview::emit_headless_tool_body_preview;
use astra_turn_core::headless_tool_journal::{
    journal_record_blocked_tool, journal_record_cancelled_tool,
    journal_record_duplicate_within_turn, journal_record_invocation_replay_with_evidence,
    journal_record_suppressed_tool_retry, journal_record_tool_not_admitted,
    journal_record_unknown_tool, journal_record_with_documents,
};
use astra_turn_core::headless_tool_stderr_lines::{
    headless_stderr_cache_hit_line, headless_stderr_unknown_tool_detail,
    headless_stderr_unknown_tool_header,
};
use astra_turn_core::tool::deferred_activation::{
    DirectDeferredCallAdmission, classify_direct_deferred_call,
    deferred_tool_not_activatable_message, tool_not_admitted_message,
};
use astra_turn_core::tool_result_semantics::tool_dedup_signature;

use super::record::{safe_args_preview, safe_tool_arguments_for_record};

const OUTCOME_MEMORY_FAILURE_BLOCK_WINDOW: usize = 2;
const OUTCOME_MEMORY_FAILURE_BLOCK_MAX_AGE_SECS: u64 = 60 * 60;
const NON_PROGRESS_BACKOFF_WINDOW: usize = 2;
const NON_PROGRESS_BACKOFF_SECS: u64 = 15;
const REASON_DUPLICATE_WITHIN_TURN: &str = "duplicate_within_turn";

fn policy_idempotency_key(
    tool_name: &str,
    args: &Value,
    invocation_id: &str,
    user_id: Option<&str>,
    session_id: Option<&String>,
    run_id: Option<&str>,
    turn_chain_id: Option<&str>,
) -> Option<IdempotencyKey> {
    if !READ_ONLY_TOOLS.contains(&tool_name) {
        return None;
    }
    let identity = astra_turn_types::ToolInvocationIdentity::new(
        user_id?,
        session_id?.clone(),
        run_id?,
        turn_chain_id?,
        invocation_id,
    )
    .ok()?;
    Some(IdempotencyKey::new(
        &identity.storage_key(),
        0,
        tool_name,
        args,
    ))
}

fn edge_callback_conflict_message(
    tool_name: &str,
    call_id: &str,
    conflict: EdgeMatchConflict,
) -> String {
    let detail = match conflict {
        EdgeMatchConflict::DuplicateIdentity => {
            "more than one callback claimed the provider call identity"
        }
        EdgeMatchConflict::AlreadyConsumed => {
            "the callback identity was already consumed by another provider slot"
        }
        EdgeMatchConflict::ToolNameMismatch => {
            "the callback identity claimed a different tool name"
        }
    };
    format!(
        "Error: headless edge protocol — tool `{tool_name}` (call `{call_id}`) has contradictory callback evidence: {detail}. The call was not redispatched. Retry only after the edge/server execution boundary is repaired."
    )
}

pub(super) fn emit_blocked_tool_result(
    blocked: HeadlessBlockedTool<'_>,
    step_recorder: &mut astra_pipeline::step_recorder::StepRecorder,
    quiet: bool,
    term: &mut dyn HeadlessRoundTerminal,
    messages: &mut Vec<Value>,
    tool_results: &mut Vec<Value>,
    tool_call_records: &mut Vec<ToolCallRecord>,
) {
    step_recorder.begin_tool_with_key(blocked.name, blocked.id, None);
    step_recorder.skip_tool_with_reason_and_metadata(
        blocked.name,
        Some(blocked.id),
        None,
        blocked.reason_code,
        false,
        Some(&blocked.err_msg),
    );
    if !quiet && let Some(status_line) = blocked.status_line {
        term.emit_line(HeadlessStderrStyle::Yellow, status_line);
    }
    let result = match blocked.journal_kind {
        HeadlessShortCircuitJournalKind::Cancelled {
            error_kind: astra_core::ErrorKind::Cancelled,
        } => Some(astra_tools::cancelled_tool_result(blocked.name, false)),
        HeadlessShortCircuitJournalKind::Cancelled { error_kind } => Some(
            astra_tools::ToolResult::error(blocked.err_msg.clone())
                .with_failure_evidence(astra_core::ToolFailureEvidence::from_error_kind(error_kind))
                .with_execution_not_started(),
        ),
        HeadlessShortCircuitJournalKind::Unavailable => {
            Some(crate::server::tool_plan_gate::plan_mode_unavailable_tool_result())
        }
        _ => None,
    };
    let (tool_msg, err_tr) = openai_tool_roundtrip_values_with_result_fields(
        blocked.id,
        blocked.name,
        &blocked.err_msg,
        result.as_ref().and_then(|result| result.metadata.as_ref()),
        astra_turn_core::tool_result_semantics::ToolResultStatus::Failed,
    );
    messages.push(tool_msg);
    tool_results.push(err_tr);
    let (arguments, preview, _) = safe_tool_arguments_for_record(blocked.name, blocked.args);
    let record = match blocked.journal_kind {
        HeadlessShortCircuitJournalKind::HardBlocked => journal_record_blocked_tool(
            blocked.id.to_string(),
            blocked.name.to_string(),
            blocked.journal_reason,
            preview,
            blocked.early_exit_ms,
        ),
        HeadlessShortCircuitJournalKind::SuppressedRetry => journal_record_suppressed_tool_retry(
            blocked.id.to_string(),
            blocked.name.to_string(),
            blocked.reason_code,
            blocked.journal_reason,
            preview,
            blocked.early_exit_ms,
        ),
        HeadlessShortCircuitJournalKind::Cancelled { error_kind } => journal_record_cancelled_tool(
            blocked.id.to_string(),
            blocked.name.to_string(),
            &blocked.journal_reason,
            preview,
            blocked.early_exit_ms,
            error_kind,
        ),
        HeadlessShortCircuitJournalKind::Unavailable => {
            let mut record = journal_record_tool_not_admitted(
                blocked.id.to_string(),
                blocked.name.to_string(),
                preview,
                &blocked.journal_reason,
                blocked.early_exit_ms,
            );
            record.error = Some(blocked.reason_code.to_string());
            record.result_preview = Some(blocked.journal_reason.chars().take(500).collect());
            record
        }
    };
    tool_call_records.push(journal_record_with_documents(
        record,
        arguments,
        &blocked.err_msg,
    ));
}

/// Decide which denial body to emit for a name the validator rejected.
///
/// First-principle: the model can only act on what we have already told it
/// about. If `name` appears in this turn's `<deferred-tools>` manifest, it
/// has been advertised — denying with the bare "Unknown tool" copy contradicts
/// the prompt. Surface the activation hint instead. Otherwise the name is
/// truly hallucinated; return the unknown-tool body so the model can
/// self-correct. `tool_search` being visible is not enough evidence that an
/// arbitrary name is deferred; the manifest is the source of truth.
fn validator_denial_body(
    name: &str,
    valid_tool_names: &std::collections::HashSet<String>,
    deferred_tool_names: &std::collections::HashSet<String>,
) -> String {
    if deferred_tool_names.contains(name) {
        tool_not_admitted_message(name, true)
    } else {
        unknown_local_tool_error_message(name, valid_tool_names)
    }
}

fn runtime_binding_denial_for_unmatched_execution(
    execution: &HeadlessResolvedExecution,
    runtime_tool_executor: Option<&crate::server::runtime_tool_executor::RuntimeToolExecutor>,
) -> Option<String> {
    if execution.is_edge_tool {
        return None;
    }
    let requires_executor_binding =
        astra_turn_core::tool::runtime_binding::tool_name_requires_executor_binding(
            &execution.name,
        );
    if !requires_executor_binding {
        return None;
    }
    let action = execution.args.get("action").and_then(Value::as_str);
    if astra_turn_core::tool::registry::meta::tool_allows_validation_without_runtime_binding(
        &execution.name,
        action,
    ) {
        return None;
    }
    let has_runtime_binding =
        runtime_tool_executor.is_some_and(|executor| executor.has_runtime_binding(&execution.name));
    if has_runtime_binding {
        return None;
    }
    Some(format!(
        "Error: {}",
        astra_turn_core::tool::runtime_binding::runtime_binding_denial_message(
            &execution.name,
            action,
        )
    ))
}

fn trace_short_circuit_tool_skip(
    step_recorder: &mut astra_pipeline::step_recorder::StepRecorder,
    tool_id: &str,
    tool_name: &str,
    reason: &str,
    idempotency_key: Option<&str>,
    args_preview: Option<&str>,
    output: Option<&str>,
    was_cached: bool,
) {
    step_recorder.begin_tool_with_key_and_args_preview(
        tool_name,
        tool_id,
        idempotency_key,
        args_preview,
    );
    step_recorder.skip_tool_with_reason_and_metadata(
        tool_name,
        Some(tool_id),
        args_preview,
        reason,
        was_cached,
        output,
    );
}

impl<'a, E: EdgeToolRoundRow> HeadlessToolExecutionPipeline<'a, E> {
    pub(super) fn emit_turn_budget_stub(&mut self, slot: &HeadlessResolvedToolSlot) {
        let body = format!(
            "⛔ Current-turn tool budget exhausted ({max_tools_per_turn} tools for the \
             latest user request). Skipping this call. Do not repeat skipped calls \
             in this turn; answer with the current state unless the user sends a \
             new request.",
            max_tools_per_turn = self.ctx.max_tools_per_turn,
        );
        let (arguments, preview, _) = safe_tool_arguments_for_record(&slot.name, &slot.args);
        trace_short_circuit_tool_skip(
            self.ctx.step_recorder,
            &slot.id,
            &slot.name,
            "turn_budget_exhausted",
            None,
            preview.as_deref(),
            Some(&body),
            false,
        );
        let (tool_msg, tr) = headless_idempotency_hit_openai_pair(
            &slot.id,
            &slot.name,
            &body,
            astra_turn_core::tool_result_semantics::ToolResultStatus::Skipped,
        );
        let response = tool_msg["content"].as_str().expect("tool response is text");
        let record = journal_record_suppressed_tool_retry(
            slot.id.clone(),
            slot.name.clone(),
            "turn_budget_exhausted",
            body,
            preview,
            0,
        );
        let record = journal_record_with_documents(record, arguments, response);
        self.ctx.messages.push(tool_msg);
        self.ctx.tool_results.push(tr);
        self.ctx.tool_call_records.push(record);
    }

    pub(super) fn handle_empty_tool_name(
        &mut self,
        item: usize,
        slot: &HeadlessResolvedToolSlot,
    ) -> HeadlessToolSlotControl {
        self.consecutive_empty_name = self.consecutive_empty_name.saturating_add(1);
        let raw_tc = self.ctx.tool_calls.get(item).map(Value::to_string);
        agent_warn!(
            "step",
            "Empty tool name in slot {item:?} (id={}), raw tool_call: {}",
            slot.id,
            raw_tc.as_deref().unwrap_or("(missing provider index)")
        );
        let err_msg = validator_denial_body(
            &slot.name,
            self.ctx.valid_tool_names,
            self.ctx.deferred_tool_names,
        );
        if !self.ctx.quiet {
            self.ctx.term.emit_line(
                HeadlessStderrStyle::Red,
                headless_stderr_unknown_tool_header(&slot.name),
            );
            self.ctx.term.emit_line(
                HeadlessStderrStyle::Dim,
                headless_stderr_unknown_tool_detail(&err_msg),
            );
        }
        let (tool_msg, err_tr) = openai_tool_roundtrip_values(
            &slot.id,
            &slot.name,
            err_msg.as_str(),
            astra_turn_core::tool_result_semantics::ToolResultStatus::Failed,
        );
        let (arguments, preview, _) = safe_tool_arguments_for_record(&slot.name, &slot.args);
        trace_short_circuit_tool_skip(
            self.ctx.step_recorder,
            &slot.id,
            &slot.name,
            "unknown_tool",
            None,
            preview.as_deref(),
            Some(&err_msg),
            false,
        );
        self.ctx.messages.push(tool_msg);
        self.ctx.tool_results.push(err_tr);
        let record = journal_record_unknown_tool(slot.id.clone(), slot.name.clone(), 0);
        self.ctx
            .tool_call_records
            .push(journal_record_with_documents(record, arguments, &err_msg));
        // Unknown local tool names are catalog misses, not runtime failures.
        // Keeping them out of ToolHealth prevents removed or hallucinated
        // tools from being carried forward as "available but broken" hints.
        // Same-turn duplicate/empty-name guards still stop retry loops.
        if self.consecutive_empty_name >= self.ctx.max_consecutive_empty_name {
            agent_warn!(
                "step",
                "Aborting headless tool round after {} consecutive empty-name tool calls",
                self.consecutive_empty_name
            );
            HeadlessToolSlotControl::AbortRound
        } else {
            HeadlessToolSlotControl::Continue
        }
    }

    pub(super) fn validate_slot(
        &mut self,
        item: usize,
    ) -> HeadlessPipelineStage<ValidatedExecution> {
        self.validate_slot_with_pending_budget(item, 0)
    }

    pub(super) fn validate_slot_with_pending_budget(
        &mut self,
        item: usize,
        pending: u32,
    ) -> HeadlessPipelineStage<ValidatedExecution> {
        let mut slot = self.resolve_slot(item);
        if self.ctx.pre_resolved_ids.contains(slot.id.as_str()) {
            return HeadlessPipelineStage::ShortCircuit;
        }

        // The edge has already executed an exact provider call id.  Its
        // settled result is historical fact, so post-execution retry and
        // budget policy must not replace it with a synthetic skip.  A
        // signature-only match is intentionally insufficient authority.
        let has_exact_edge_result = self
            .exact_edge_callback_index(&slot.id, &slot.name)
            .is_some_and(|index| !self.consumed_edge[index]);

        if !has_exact_edge_result
            && self.executed_this_turn.saturating_add(pending) >= self.ctx.max_tools_per_turn
        {
            self.emit_turn_budget_stub(&slot);
            return HeadlessPipelineStage::ShortCircuit;
        }

        if slot.name.is_empty() {
            return match self.handle_empty_tool_name(item, &slot) {
                HeadlessToolSlotControl::Continue => HeadlessPipelineStage::ShortCircuit,
                HeadlessToolSlotControl::AbortRound => HeadlessPipelineStage::AbortRound,
            };
        }
        self.consecutive_empty_name = 0;

        if slot.name == "introspect" && !has_exact_edge_result {
            crate::server::context_history_artifact::expand_history_ref(
                &mut slot.args,
                self.ctx.messages,
            );
        }
        let call_sig = tool_dedup_signature(&slot.name, &slot.args);
        let health_identity =
            astra_turn_core::tool_result_semantics::tool_health_identity(&slot.name, &slot.args);
        // Scope only the within-batch duplicate limit across observed writes.
        // This epoch is not a cache-freshness proof; replay keys below use the
        // full invocation identity instead.
        let scoped_call_sig = if READ_ONLY_TOOLS.contains(&slot.name.as_str()) {
            format!("{call_sig}@ws={}", self.ctx.turn_guard.workspace_epoch())
        } else {
            call_sig
        };
        let idem_key = policy_idempotency_key(
            &slot.name,
            &slot.args,
            &slot.id,
            self.ctx.current_user_id,
            self.ctx.current_session_id,
            self.ctx.current_run_id,
            self.ctx.current_turn_chain_id,
        );
        let count = if has_exact_edge_result {
            0
        } else {
            let count = self
                .ctx
                .call_counts
                .entry(scoped_call_sig.clone())
                .or_insert(0);
            *count = count.saturating_add(1);
            *count
        };
        if !has_exact_edge_result && count > self.ctx.max_identical_calls {
            let (arguments, args_preview, _) =
                safe_tool_arguments_for_record(&slot.name, &slot.args);
            let (tool_msg, tr) = headless_openai_duplicate_within_turn_pair(&slot.id, &slot.name);
            let response = tool_msg["content"]
                .as_str()
                .expect("tool response is text")
                .to_owned();
            self.ctx.messages.push(tool_msg);
            self.ctx.tool_results.push(tr);
            trace_short_circuit_tool_skip(
                self.ctx.step_recorder,
                &slot.id,
                &slot.name,
                REASON_DUPLICATE_WITHIN_TURN,
                idem_key.as_ref().map(IdempotencyKey::cache_key).as_deref(),
                args_preview.as_deref(),
                None,
                false,
            );
            let record = journal_record_duplicate_within_turn(
                slot.id.clone(),
                slot.name.clone(),
                args_preview,
            );
            self.ctx
                .tool_call_records
                .push(journal_record_with_documents(record, arguments, &response));
            agent_warn!(
                "dedup",
                "Hard cap: tool '{}' (id={}) call #{} (limit: {})",
                slot.name,
                slot.id,
                count,
                self.ctx.max_identical_calls
            );
            return HeadlessPipelineStage::ShortCircuit;
        }

        if !has_exact_edge_result
            && !(slot.name == "agent"
                && self
                    .ctx
                    .runtime_tool_executor
                    .is_some_and(|executor| executor.has_retained_agent_result(&slot.args)))
            && let Some((repeat_count, remaining_secs)) =
                should_backoff_from_nonprogress(&self.ctx.turn_guard.health, &health_identity)
        {
            let (reason_code, err_msg, status_line) =
                nonprogress_backoff_message(&slot.name, &slot.args, repeat_count, remaining_secs);
            emit_blocked_tool_result(
                HeadlessBlockedTool {
                    id: &slot.id,
                    name: &slot.name,
                    args: &slot.args,
                    reason_code,
                    journal_kind: HeadlessShortCircuitJournalKind::SuppressedRetry,
                    err_msg: err_msg.clone(),
                    journal_reason: err_msg.clone(),
                    early_exit_ms: 0,
                    status_line: Some(status_line),
                },
                self.ctx.step_recorder,
                self.ctx.quiet,
                self.ctx.term,
                self.ctx.messages,
                self.ctx.tool_results,
                self.ctx.tool_call_records,
            );
            return HeadlessPipelineStage::ShortCircuit;
        }

        if !has_exact_edge_result
            && let Some(failure_count) =
                should_block_from_outcome_memory(&self.ctx.turn_guard.health, &health_identity)
        {
            let (reason_code, err_msg, status_line) =
                outcome_memory_block_message(&slot.name, &slot.args, failure_count);
            emit_blocked_tool_result(
                HeadlessBlockedTool {
                    id: &slot.id,
                    name: &slot.name,
                    args: &slot.args,
                    reason_code,
                    journal_kind: HeadlessShortCircuitJournalKind::SuppressedRetry,
                    err_msg: err_msg.clone(),
                    journal_reason: err_msg.clone(),
                    early_exit_ms: 0,
                    status_line: Some(status_line),
                },
                self.ctx.step_recorder,
                self.ctx.quiet,
                self.ctx.term,
                self.ctx.messages,
                self.ctx.tool_results,
                self.ctx.tool_call_records,
            );
            return HeadlessPipelineStage::ShortCircuit;
        }

        let (execution, edge_match_outcome) = resolve_headless_tool_execution(
            slot,
            self.ctx.edge_tool_round,
            &mut self.consumed_edge,
        );
        self.observe_resolved_edge(&execution);

        // An explicit callback identity is execution custody. If that
        // identity is contradictory, treating it as an absent callback would
        // route the same provider call through a second executor and could
        // repeat an external side effect. Fail closed with one shared-loop
        // terminal; only the typed Absent outcome may continue to runtime
        // dispatch below.
        if let Some(conflict) = edge_match_outcome.conflict() {
            let err_msg = edge_callback_conflict_message(&execution.name, &execution.id, conflict);
            emit_blocked_tool_result(
                HeadlessBlockedTool {
                    id: &execution.id,
                    name: &execution.name,
                    args: &execution.args,
                    reason_code: "edge_callback_conflict",
                    journal_kind: HeadlessShortCircuitJournalKind::HardBlocked,
                    err_msg: err_msg.clone(),
                    journal_reason: err_msg,
                    early_exit_ms: 0,
                    status_line: None,
                },
                self.ctx.step_recorder,
                self.ctx.quiet,
                self.ctx.term,
                self.ctx.messages,
                self.ctx.tool_results,
                self.ctx.tool_call_records,
            );
            return HeadlessPipelineStage::ShortCircuit;
        }

        let resolved_deferred = self
            .ctx
            .deferred_activations_by_call_id
            .get(&execution.id)
            .is_some_and(|activation| activation.name == execution.name);
        let resolved_runtime_control = self
            .ctx
            .runtime_control_calls_by_id
            .get(&execution.id)
            .is_some_and(|kind| kind.tool_name() == execution.name);
        if !self.ctx.valid_tool_names.contains(&execution.name)
            && !resolved_deferred
            && !resolved_runtime_control
        {
            let is_prompt_deferred = self.ctx.deferred_tool_names.contains(&execution.name);
            let is_activatable_deferred = self.ctx.runtime_tool_executor.is_some_and(|exec| {
                exec.current_activatable_tool_names_snapshot()
                    .contains(&execution.name)
            });
            let tool_runtime_ready = |name: &str| {
                self.ctx
                    .runtime_tool_executor
                    .is_some_and(|exec| exec.tool_runtime_ready(name))
            };
            let action = execution.args.get("action").and_then(Value::as_str);
            let (err_msg, skip_reason) = match classify_direct_deferred_call(
                &execution.name,
                is_prompt_deferred && is_activatable_deferred,
                tool_runtime_ready,
            ) {
                DirectDeferredCallAdmission::Activate { name } => (
                    format!(
                        "Tool '{name}' is deferred. Call tool_search with names=[\"{name}\"], then invoke it through invoke_tool."
                    ),
                    "direct_deferred_call_requires_carrier",
                ),
                DirectDeferredCallAdmission::NotAdmitted => {
                    if astra_turn_core::tool::runtime_binding::tool_name_requires_runtime_binding(
                        &execution.name,
                    ) {
                        (
                            astra_turn_core::tool::runtime_binding::runtime_binding_denial_message(
                                &execution.name,
                                action,
                            ),
                            "tool_not_admitted",
                        )
                    } else {
                        (
                            tool_not_admitted_message(&execution.name, true),
                            "tool_not_admitted",
                        )
                    }
                }
                DirectDeferredCallAdmission::Unknown => {
                    if is_prompt_deferred {
                        if astra_turn_core::tool::runtime_binding::tool_name_requires_runtime_binding(
                            &execution.name,
                        ) {
                            (
                                astra_turn_core::tool::runtime_binding::runtime_binding_denial_message(
                                    &execution.name,
                                    action,
                                ),
                                "tool_not_admitted",
                            )
                        } else if self.ctx.runtime_tool_executor.is_none() {
                            (
                                tool_not_admitted_message(&execution.name, true),
                                "tool_not_admitted",
                            )
                        } else {
                            (
                                deferred_tool_not_activatable_message(&execution.name),
                                "tool_not_admitted",
                            )
                        }
                    } else {
                        (
                            unknown_local_tool_error_message(
                                &execution.name,
                                self.ctx.valid_tool_names,
                            ),
                            "unknown_tool",
                        )
                    }
                }
            };
            let (arguments, args_preview, _) =
                safe_tool_arguments_for_record(&execution.name, &execution.args);
            if !self.ctx.quiet {
                self.ctx.term.emit_line(
                    HeadlessStderrStyle::Red,
                    headless_stderr_unknown_tool_header(&execution.name),
                );
                self.ctx.term.emit_line(
                    HeadlessStderrStyle::Dim,
                    headless_stderr_unknown_tool_detail(&err_msg),
                );
            }
            let (tool_msg, err_tr) = openai_tool_roundtrip_values(
                &execution.id,
                &execution.name,
                &err_msg,
                astra_turn_core::tool_result_semantics::ToolResultStatus::Failed,
            );
            trace_short_circuit_tool_skip(
                self.ctx.step_recorder,
                &execution.id,
                &execution.name,
                skip_reason,
                None,
                args_preview.as_deref(),
                Some(&err_msg),
                false,
            );
            self.ctx.messages.push(tool_msg);
            self.ctx.tool_results.push(err_tr);
            let record = if is_prompt_deferred {
                journal_record_tool_not_admitted(
                    execution.id.clone(),
                    execution.name.clone(),
                    args_preview,
                    &err_msg,
                    execution.early_exit_ms,
                )
            } else {
                journal_record_unknown_tool(
                    execution.id.clone(),
                    execution.name.clone(),
                    execution.early_exit_ms,
                )
            };
            self.ctx
                .tool_call_records
                .push(journal_record_with_documents(record, arguments, &err_msg));
            // Catalog misses and not-yet-activated deferred names are caller
            // protocol issues, not runtime failures. Do not persist them into
            // ToolHealth/avoidance_advised state; otherwise removed or deferred
            // tools keep resurfacing as "failed repeatedly" context.
            return HeadlessPipelineStage::ShortCircuit;
        }

        if let Some(err_msg) = runtime_binding_denial_for_unmatched_execution(
            &execution,
            self.ctx.runtime_tool_executor,
        ) {
            tracing::warn!(
                target: "astra_runtime::headless_tool_match",
                run_id = self.ctx.current_run_id,
                tool_call_id = %execution.id,
                tool_name = %execution.name,
                reason = "runtime_binding_unavailable",
                "tool rejected before execution"
            );
            if !self.ctx.quiet {
                self.ctx.term.emit_line(
                    HeadlessStderrStyle::Red,
                    headless_stderr_unknown_tool_header(&execution.name),
                );
                self.ctx.term.emit_line(
                    HeadlessStderrStyle::Dim,
                    headless_stderr_unknown_tool_detail(&err_msg),
                );
            }
            emit_blocked_tool_result(
                HeadlessBlockedTool {
                    id: &execution.id,
                    name: &execution.name,
                    args: &execution.args,
                    reason_code: "runtime_binding_unavailable",
                    journal_kind: HeadlessShortCircuitJournalKind::HardBlocked,
                    err_msg: err_msg.clone(),
                    journal_reason: err_msg,
                    early_exit_ms: execution.early_exit_ms,
                    status_line: None,
                },
                self.ctx.step_recorder,
                self.ctx.quiet,
                self.ctx.term,
                self.ctx.messages,
                self.ctx.tool_results,
                self.ctx.tool_call_records,
            );
            return HeadlessPipelineStage::ShortCircuit;
        }

        if execution.is_edge_tool {
            if let Some(snapshot) = execution.edge_replay_snapshot() {
                self.slot_settlements.insert(
                    execution.id.clone(),
                    SlotSettlement::PendingEdgeValidated {
                        execution: Box::new(snapshot),
                        idem_key: idem_key.clone(),
                    },
                );
            }
        }

        HeadlessPipelineStage::Continue(ValidatedExecution {
            execution,
            idem_key,
        })
    }

    /// Replay only the completed result for this full invocation identity.
    /// A new invocation id is a fresh observation, even when tool and args
    /// match a previous call. Admission, permission, restriction, and PreTool
    /// checks have already run before reaching this method.
    async fn try_replay_same_invocation_read(
        &mut self,
        execution: &HeadlessResolvedExecution,
        idem_key: Option<&IdempotencyKey>,
    ) -> bool {
        if self.ctx.runtime_tool_executor.is_some()
            || execution.is_edge_tool
            || !READ_ONLY_TOOLS.contains(&execution.name.as_str())
        {
            return false;
        }
        let Some(idem_key) = idem_key else {
            return false;
        };

        let Some(mut cached) = self.ctx.idempotency_cache.check(idem_key).cloned() else {
            return false;
        };
        let catalog_replay = execution.name == "model_catalog";
        if catalog_replay {
            let Ok(page) = serde_json::from_str::<astra_turn_core::model_catalog::ModelCatalogPage>(
                &cached.output,
            ) else {
                return false;
            };
            if page.error.is_some()
                || page.purpose != "chat"
                || page.to_json() != cached.output
                || cached.output.len() > astra_turn_core::model_catalog::MODEL_CATALOG_MAX_BYTES
                || astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&cached.output)
                    .content
                    != cached.output
            {
                return false;
            }
        }
        let cache_key = idem_key.cache_key();
        let args_preview = safe_args_preview(&execution.name, &execution.args);
        if !self.ctx.tool_event_hooks.is_empty()
            && let Some(modified) = crate::skills::hooks::evaluate_post_tool_hooks(
                self.ctx.tool_event_hooks,
                &execution.name,
                &execution.args,
                &cached.output,
            )
            .await
        {
            // A catalog page is an authority-bearing observation. Re-execute
            // through the normal governance path when a replay hook edits it.
            if catalog_replay {
                return false;
            }
            cached.output =
                astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&modified).content;
        }
        if !self.ctx.quiet {
            self.ctx.term.emit_line(
                HeadlessStderrStyle::Dim,
                headless_stderr_cache_hit_line(&execution.name),
            );
            emit_headless_tool_body_preview(
                self.ctx.term,
                self.ctx.quiet,
                &execution.name,
                &cached.output,
                false,
            );
        }
        let (mut tool_msg, tr) = if catalog_replay {
            openai_tool_roundtrip_values(
                &execution.id,
                &execution.name,
                &cached.output,
                astra_turn_core::tool_result_semantics::ToolResultStatus::Completed,
            )
        } else {
            headless_idempotency_hit_openai_pair(
                &execution.id,
                &execution.name,
                &cached.output,
                astra_turn_core::tool_result_semantics::ToolResultStatus::Completed,
            )
        };
        if let Some(obj) = tool_msg.as_object_mut() {
            obj.insert(
                "_round_index".to_string(),
                serde_json::Value::Number(self.ctx.llm_round.into()),
            );
            obj.insert(
                "_tool_name".to_string(),
                serde_json::Value::String(execution.name.clone()),
            );
        }
        self.ctx.messages.push(tool_msg);
        self.ctx.tool_results.push(tr);
        self.ctx.step_recorder.begin_tool_with_key_and_args_preview(
            &execution.name,
            &execution.id,
            Some(&cache_key),
            args_preview.as_deref(),
        );
        self.ctx
            .step_recorder
            .record_cache_hit_with_reason_and_metadata(
                &execution.name,
                Some(&execution.id),
                args_preview.as_deref(),
                cached.clone(),
                "cached_same_invocation",
            );
        self.ctx
            .tool_call_records
            .push(journal_record_invocation_replay_with_evidence(
                execution.id.clone(),
                execution.name.clone(),
                cached.output.len() as u32,
                args_preview,
                Some(&cached.output),
                serde_json::to_string(&execution.args).ok(),
                Some(&cached.output),
            ));
        true
    }

    pub(super) async fn permit_execution(
        &mut self,
        validated: ValidatedExecution,
    ) -> HeadlessPipelineStage<PermittedExecution> {
        let ValidatedExecution {
            execution,
            idem_key,
        } = validated;
        let mut resolved_provider_policy = None;
        let mut permission_grant = None;
        let mut pre_tool_context = None;
        if server_owned_edge_result_should_be_rejected(
            &execution,
            self.ctx.runtime_tool_executor.is_some(),
        ) {
            let err_msg = server_owned_edge_result_error(&execution);
            tracing::warn!(
                target: "astra_runtime::headless_tool_pipeline",
                tool_name = %execution.name,
                tool_call_id = %execution.id,
                "rejected client/edge result for server-owned tool"
            );
            emit_blocked_tool_result(
                HeadlessBlockedTool {
                    id: &execution.id,
                    name: &execution.name,
                    args: &execution.args,
                    reason_code: "wrong_executor_result",
                    journal_kind: HeadlessShortCircuitJournalKind::HardBlocked,
                    journal_reason: err_msg.clone(),
                    err_msg,
                    early_exit_ms: execution.early_exit_ms,
                    status_line: Some(format!(
                        "  ⚠ Wrong executor result rejected: {}",
                        execution.name
                    )),
                },
                self.ctx.step_recorder,
                self.ctx.quiet,
                self.ctx.term,
                self.ctx.messages,
                self.ctx.tool_results,
                self.ctx.tool_call_records,
            );
            return HeadlessPipelineStage::ShortCircuit;
        }
        if let Some(err_msg) = edge_result_runtime_environment_denial(&execution) {
            emit_blocked_tool_result(
                HeadlessBlockedTool {
                    id: &execution.id,
                    name: &execution.name,
                    args: &execution.args,
                    reason_code: "edge_runtime_capability_denied",
                    journal_kind: HeadlessShortCircuitJournalKind::HardBlocked,
                    journal_reason: err_msg.clone(),
                    err_msg,
                    early_exit_ms: execution.early_exit_ms,
                    status_line: Some(format!(
                        "  ⚠ Edge runtime capability denied: {}",
                        execution.name
                    )),
                },
                self.ctx.step_recorder,
                self.ctx.quiet,
                self.ctx.term,
                self.ctx.messages,
                self.ctx.tool_results,
                self.ctx.tool_call_records,
            );
            return HeadlessPipelineStage::ShortCircuit;
        }

        if self.ctx.restricted_tools.contains(&execution.name) {
            // The fallback recommendation has to know which tools
            // the model could actually call this turn — without
            // that filter the message used to suggest `bash` even
            // when bash itself was the tool being denied (session
            // 19298aea regression). Available = visible − restricted.
            let available_tools: std::collections::HashSet<String> = self
                .ctx
                .valid_tool_names
                .iter()
                .filter(|name| !self.ctx.restricted_tools.contains(*name))
                .cloned()
                .collect();
            let err_msg = astra_turn_core::tool_workaround::restricted_tool_workaround_message(
                &execution.name,
                &available_tools,
                astra_turn_core::tool_categories::registry(),
            );
            emit_blocked_tool_result(
                HeadlessBlockedTool {
                    id: &execution.id,
                    name: &execution.name,
                    args: &execution.args,
                    reason_code: "restricted_tool",
                    journal_kind: HeadlessShortCircuitJournalKind::HardBlocked,
                    journal_reason: err_msg.clone(),
                    err_msg,
                    early_exit_ms: execution.early_exit_ms,
                    status_line: Some(format!("  ⚠ Blocked restricted tool: {}", execution.name)),
                },
                self.ctx.step_recorder,
                self.ctx.quiet,
                self.ctx.term,
                self.ctx.messages,
                self.ctx.tool_results,
                self.ctx.tool_call_records,
            );
            return HeadlessPipelineStage::ShortCircuit;
        }

        if !execution.is_edge_tool {
            let args_str = serde_json::to_string(&execution.args).ok();
            let permission_context = self.ctx.permission_context;
            let effective_permission_timeout = self.ctx.effective_permission_timeout;
            let mut plan_mode_active = self.ctx.plan_mode_active;
            let provider_lookup = self.ctx.runtime_tool_executor.map_or(
                crate::server::runtime_tool_executor::ProviderPolicyLookup::NotProvider,
                |executor| executor.provider_policy_lookup(&execution.name),
            );
            let provider_policy = match &provider_lookup {
                crate::server::runtime_tool_executor::ProviderPolicyLookup::Resolved(policy) => {
                    Some(policy)
                }
                _ => None,
            };
            // A failed lookup is retried only for an invocation that would be
            // blocked by plan mode. Reads and plan-control tools never wait on
            // the database, and explicit Plan permission remains authoritative.
            if plan_mode_active
                && crate::turn::permission_gate::plan_mode_blocks(
                    &execution.name,
                    &astra_turn_core::tool_argument_hints::normalize_llm_function_arguments(
                        &execution.args,
                    ),
                    provider_policy,
                )
                && let Some(executor) = self.ctx.runtime_tool_executor
            {
                let explicit_plan = match permission_context {
                    Some(context) => {
                        context.read().await.mode() == astra_turn_types::PermissionMode::Plan
                    }
                    None => true,
                };
                if !explicit_plan {
                    match executor.plan_mode_for_write().await {
                        Some(active) => plan_mode_active = active,
                        None => {
                            let result =
                                crate::server::tool_plan_gate::plan_mode_unavailable_tool_result();
                            emit_blocked_tool_result(
                                HeadlessBlockedTool {
                                    id: &execution.id,
                                    name: &execution.name,
                                    args: &execution.args,
                                    reason_code: "tool_unavailable",
                                    journal_kind: HeadlessShortCircuitJournalKind::Unavailable,
                                    journal_reason: result.output.clone(),
                                    err_msg: result.output,
                                    early_exit_ms: execution.early_exit_ms,
                                    status_line: Some(format!(
                                        "  ⚠ Tool temporarily unavailable: {}",
                                        execution.name
                                    )),
                                },
                                self.ctx.step_recorder,
                                self.ctx.quiet,
                                self.ctx.term,
                                self.ctx.messages,
                                self.ctx.tool_results,
                                self.ctx.tool_call_records,
                            );
                            return HeadlessPipelineStage::ShortCircuit;
                        }
                    }
                }
            }
            let source_discovery_tool = self
                .ctx
                .runtime_tool_executor
                .and_then(|executor| executor.source_selection_discovery_tool(&execution.name));
            resolved_provider_policy = provider_policy.cloned();
            let permission_result = match &provider_lookup {
                crate::server::runtime_tool_executor::ProviderPolicyLookup::MissingPolicy {
                    public_alias,
                } => {
                    let reason = format!(
                        "provider tool '{public_alias}' is visible but has no resolved invocation policy"
                    );
                    if let Some(context) = permission_context {
                        context
                            .write()
                            .await
                            .record_blocked_tool_with_reason(&execution.name, Some(&reason));
                    }
                    PermissionCheckResult::Denied { reason }
                }
                _ => {
                    let protected_directory = self
                        .ctx
                        .runtime_tool_executor
                        .and_then(|executor| executor.runner_working_directory(&execution.args));
                    let mailbox = self.ctx.mailbox.as_deref_mut();
                    crate::turn::permission_gate::check_tool_permission_for_runner(
                        &execution.name,
                        args_str.as_deref(),
                        permission_context,
                        mailbox,
                        effective_permission_timeout,
                        plan_mode_active,
                        provider_policy,
                        source_discovery_tool.as_deref(),
                        protected_directory.as_deref(),
                        Some(&execution.id),
                    )
                    .await
                }
            };
            let mut protected_write_scope = None;
            let permission_result = match permission_result {
                PermissionCheckResult::ProtectedBashWriteApproval => {
                    let identity = self
                        .ctx
                        .current_user_id
                        .zip(self.ctx.current_session_id)
                        .zip(self.ctx.current_run_id)
                        .zip(self.ctx.current_turn_chain_id)
                        .and_then(|(((user, session), run), turn)| {
                            astra_turn_types::ToolInvocationIdentity::new(
                                user,
                                session,
                                run,
                                turn,
                                &execution.id,
                            )
                            .ok()
                        });
                    let remaining_rules =
                        crate::turn::permission_gate::recheck_approved_protected_write(
                            &execution.args,
                            permission_context,
                            provider_policy,
                            source_discovery_tool.as_deref(),
                        )
                        .await;
                    match (remaining_rules, self.ctx.runtime_tool_executor, identity) {
                        (Err(reason), _, _) => PermissionCheckResult::Denied { reason },
                        (Ok(()), Some(executor), Some(identity)) => match executor
                            .request_protected_bash_write(identity, &execution.args)
                            .await
                        {
                            Ok(scope) => {
                                match crate::turn::permission_gate::recheck_approved_protected_write(
                                    &execution.args, permission_context, provider_policy, source_discovery_tool.as_deref(),
                                ).await {
                                    Ok(()) => { protected_write_scope = Some(scope); PermissionCheckResult::Allowed }
                                    Err(reason) => PermissionCheckResult::Denied { reason },
                                }
                            }
                            Err(reason) => PermissionCheckResult::Denied { reason },
                        },
                        _ => PermissionCheckResult::Denied {
                            reason: "interactive protected-write approval is unavailable".into(),
                        },
                    }
                }
                other => other,
            };
            match permission_result {
                PermissionCheckResult::Allowed => {
                    permission_grant = Some(
                        crate::server::tool_execution_binding::ToolPermissionGrantSnapshot {
                            source: if protected_write_scope.is_some() {
                                crate::server::tool_execution_binding::ToolPermissionGrantSource::UserApproval
                            } else {
                                crate::server::tool_execution_binding::ToolPermissionGrantSource::Policy
                            },
                            reason: None,
                            updates_hash: None,
                            approved_bash_write: protected_write_scope,
                        },
                    );
                }
                PermissionCheckResult::AllowedImplicit { reason } => {
                    permission_grant = Some(
                        crate::server::tool_execution_binding::ToolPermissionGrantSnapshot {
                            source: crate::server::tool_execution_binding::ToolPermissionGrantSource::ImplicitPolicy,
                            reason: Some(reason.clone()),
                            updates_hash: None,
                            approved_bash_write: None,
                        },
                    );
                    if !self.ctx.quiet {
                        self.ctx.term.emit_line(
                            HeadlessStderrStyle::Yellow,
                            astra_turn_core::permission::notice::format_auto_approved_permission(
                                &execution.name,
                                &reason,
                            ),
                        );
                    }
                }
                PermissionCheckResult::AllowedViaRequest { new_rules } => {
                    let encoded = serde_json::to_vec(&new_rules)
                        .expect("validated permission updates must serialize");
                    permission_grant = Some(
                        crate::server::tool_execution_binding::ToolPermissionGrantSnapshot {
                            source: crate::server::tool_execution_binding::ToolPermissionGrantSource::ParentApproval,
                            reason: None,
                            updates_hash: Some(format!(
                                "sha256:{:x}",
                                Sha256::digest(encoded)
                            )),
                            approved_bash_write: None,
                        },
                    );
                    if !self.ctx.quiet {
                        self.ctx.term.emit_line(
                            HeadlessStderrStyle::Yellow,
                            format!("  🔓 Permission granted by parent: {}", execution.name),
                        );
                    }
                }
                PermissionCheckResult::ProtectedBashWriteApproval => {
                    unreachable!("protected write was resolved above")
                }
                PermissionCheckResult::Denied { reason } => {
                    let err_msg = permission_denied_error_result(&execution.name, &reason);
                    emit_blocked_tool_result(
                        HeadlessBlockedTool {
                            id: &execution.id,
                            name: &execution.name,
                            args: &execution.args,
                            reason_code: "permission_denied",
                            journal_kind: HeadlessShortCircuitJournalKind::HardBlocked,
                            err_msg,
                            journal_reason: reason,
                            early_exit_ms: execution.early_exit_ms,
                            status_line: Some(format!(
                                "  🔒 Permission denied: {}",
                                execution.name
                            )),
                        },
                        self.ctx.step_recorder,
                        self.ctx.quiet,
                        self.ctx.term,
                        self.ctx.messages,
                        self.ctx.tool_results,
                        self.ctx.tool_call_records,
                    );
                    return HeadlessPipelineStage::ShortCircuit;
                }
            }
        }

        let mut cache_reuse_allowed = true;
        if !self.ctx.tool_event_hooks.is_empty() {
            let decision = crate::skills::hooks::evaluate_pre_tool_hooks(
                self.ctx.tool_event_hooks,
                &execution.name,
                &execution.args,
            )
            .await;
            match decision {
                crate::skills::hooks::PreToolDecision::Block(reason) => {
                    let err_msg = format!(
                        "Tool '{}' blocked by PreToolUse hook: {}",
                        execution.name, reason
                    );
                    emit_blocked_tool_result(
                        HeadlessBlockedTool {
                            id: &execution.id,
                            name: &execution.name,
                            args: &execution.args,
                            reason_code: "pre_tool_hook_blocked",
                            journal_kind: HeadlessShortCircuitJournalKind::HardBlocked,
                            journal_reason: err_msg.clone(),
                            err_msg,
                            early_exit_ms: execution.early_exit_ms,
                            status_line: Some(format!(
                                "  ⚠ Hook blocked: {} — {}",
                                execution.name, reason
                            )),
                        },
                        self.ctx.step_recorder,
                        self.ctx.quiet,
                        self.ctx.term,
                        self.ctx.messages,
                        self.ctx.tool_results,
                        self.ctx.tool_call_records,
                    );
                    return HeadlessPipelineStage::ShortCircuit;
                }
                crate::skills::hooks::PreToolDecision::AllowWithContext(ctx) => {
                    // The hook made this invocation context-sensitive. A cache
                    // entry produced without that context is not equivalent.
                    cache_reuse_allowed = false;
                    pre_tool_context = Some(ctx);
                }
                crate::skills::hooks::PreToolDecision::Allow => {}
            }
        }

        if cache_reuse_allowed
            && self
                .try_replay_same_invocation_read(&execution, idem_key.as_ref())
                .await
        {
            return HeadlessPipelineStage::ShortCircuit;
        }

        HeadlessPipelineStage::Continue(PermittedExecution {
            execution,
            idem_key,
            pre_tool_context,
            resolved_provider_policy,
            permission_grant,
        })
    }
}

fn should_block_from_outcome_memory(
    health: &astra_turn_core::tool_health::ToolHealthTracker,
    call_sig: &astra_pipeline::ToolHealthIdentity,
) -> Option<usize> {
    let history = health.outcome_history(call_sig)?;
    let recent: Vec<_> = history
        .iter()
        .rev()
        .take(OUTCOME_MEMORY_FAILURE_BLOCK_WINDOW)
        .collect();
    if recent.len() < OUTCOME_MEMORY_FAILURE_BLOCK_WINDOW
        || recent.iter().any(|outcome| outcome.success)
    {
        return None;
    }
    let now_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let newest = recent.first()?;
    if newest.at_epoch == 0
        || now_epoch.saturating_sub(newest.at_epoch) > OUTCOME_MEMORY_FAILURE_BLOCK_MAX_AGE_SECS
    {
        return None;
    }
    Some(recent.len())
}

fn should_backoff_from_nonprogress(
    health: &astra_turn_core::tool_health::ToolHealthTracker,
    call_sig: &astra_pipeline::ToolHealthIdentity,
) -> Option<(usize, u64)> {
    use astra_turn_core::action_compensation::FailureCategory;

    let history = health.outcome_history(call_sig)?;
    let recent: Vec<_> = history
        .iter()
        .rev()
        .take_while(|outcome| {
            outcome.success && outcome.failure_category == Some(FailureCategory::NonProgress)
        })
        .take(NON_PROGRESS_BACKOFF_WINDOW)
        .collect();
    if recent.len() < NON_PROGRESS_BACKOFF_WINDOW {
        return None;
    }
    let newest = recent.first()?;
    if newest.at_epoch == 0 {
        return Some((recent.len(), NON_PROGRESS_BACKOFF_SECS));
    }
    let now_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let age = now_epoch.saturating_sub(newest.at_epoch);
    if age >= NON_PROGRESS_BACKOFF_SECS {
        return None;
    }
    Some((recent.len(), NON_PROGRESS_BACKOFF_SECS - age))
}

fn outcome_memory_block_message(
    tool_name: &str,
    args: &Value,
    failure_count: usize,
) -> (&'static str, String, String) {
    if tool_name == "str_replace" {
        let path = args
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("<unknown path>");
        let msg = format!(
            "identical_retry_suppressed: str_replace recovery required for {path}: this exact edit failed \
             {failure_count} recent time(s). Do not repeat the same old_str. First read_file \
             the target range to verify exact bytes, then retry once with the verified old_str; \
             if the edit is still ambiguous, use multi_edit/write_file with the current file \
             content instead. The str_replace tool remains available for changed arguments."
        );
        return (
            "str_replace_recovery_required",
            msg,
            format!("  ⚠ str_replace recovery required: {path}"),
        );
    }

    (
        "identical_failure_suppressed",
        format!(
            "identical_retry_suppressed: '{tool_name}' with identical arguments failed \
             this canonical call failed {failure_count} recent time(s) with no intervening \
             success. The tool is not disabled; change the arguments, gather new evidence, \
             use a different tool path, or explain why this exact retry is necessary."
        ),
        format!("  ⚠ Identical retry suppressed: {tool_name}"),
    )
}

fn nonprogress_backoff_message(
    tool_name: &str,
    args: &Value,
    repeat_count: usize,
    remaining_secs: u64,
) -> (&'static str, String, String) {
    if tool_name == "agent" && args.get("action").and_then(Value::as_str) == Some("get_result") {
        return (
            "nonprogress_retry_deferred",
            format!(
                "retry_deferred: agent.get_result was deferred because prior calls had no terminal result; current child status is unknown. If the result has since completed or was truncated, retrieve it with agent.get_result when the retry is available. {}",
                astra_turn_core::orchestration::agent_result_wire::PENDING_CHILD_RUNTIME_WAIT_GUIDANCE
            ),
            format!("  ⚠ Busy-poll backoff: {tool_name} (~{remaining_secs}s)"),
        );
    }
    (
        "nonprogress_retry_deferred",
        format!(
            "retry_deferred: Busy-poll backoff for '{tool_name}' with identical arguments: \
             the last {repeat_count} recent call(s) produced no finished result. Wait about \
             {remaining_secs}s before polling again, or continue with other completed work \
             instead of repeating the same request immediately. The tool remains available \
             after the backoff or with changed arguments."
        ),
        format!("  ⚠ Busy-poll backoff: {tool_name} (~{remaining_secs}s)"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn ordinary_nonprogress_backoff_still_exposes_its_cooldown() {
        let (_, message, _) =
            nonprogress_backoff_message("read_file", &serde_json::json!({"path":"example"}), 2, 7);
        assert!(message.contains("Wait about 7s"));
    }

    fn names<const N: usize>(values: [&str; N]) -> HashSet<String> {
        values.into_iter().map(str::to_string).collect()
    }

    fn read_key(
        user: Option<&str>,
        session: Option<&str>,
        run: Option<&str>,
        chain: Option<&str>,
        call: &str,
        args: &Value,
    ) -> Option<IdempotencyKey> {
        let session = session.map(str::to_string);
        policy_idempotency_key("read_file", args, call, user, session.as_ref(), run, chain)
    }

    #[test]
    fn read_replay_key_requires_and_separates_full_invocation_identity() {
        let args = serde_json::json!({"path": "shared.txt"});
        let key = read_key(
            Some("user-1"),
            Some("session-1"),
            Some("run-1"),
            Some("chain-1"),
            "call-1",
            &args,
        )
        .expect("complete identity should permit exact replay");

        for (user, session, run, chain, call) in [
            ("user-2", "session-1", "run-1", "chain-1", "call-1"),
            ("user-1", "session-2", "run-1", "chain-1", "call-1"),
            ("user-1", "session-1", "run-2", "chain-1", "call-1"),
            ("user-1", "session-1", "run-1", "chain-2", "call-1"),
            ("user-1", "session-1", "run-1", "chain-1", "call-2"),
        ] {
            let other = read_key(
                Some(user),
                Some(session),
                Some(run),
                Some(chain),
                call,
                &args,
            )
            .expect("complete identity should permit exact replay");
            assert_ne!(
                key, other,
                "each identity component must isolate cache entries"
            );
        }

        for (user, session, run, chain, call) in [
            (
                None,
                Some("session-1"),
                Some("run-1"),
                Some("chain-1"),
                "call-1",
            ),
            (
                Some("user-1"),
                None,
                Some("run-1"),
                Some("chain-1"),
                "call-1",
            ),
            (
                Some("user-1"),
                Some("session-1"),
                None,
                Some("chain-1"),
                "call-1",
            ),
            (
                Some("user-1"),
                Some("session-1"),
                Some("run-1"),
                None,
                "call-1",
            ),
            (
                Some("user-1"),
                Some("session-1"),
                Some("run-1"),
                Some("chain-1"),
                "",
            ),
            (
                Some(" "),
                Some("session-1"),
                Some("run-1"),
                Some("chain-1"),
                "call-1",
            ),
        ] {
            assert!(
                read_key(user, session, run, chain, call, &args).is_none(),
                "incomplete or blank identity must not enable replay"
            );
        }
    }

    #[test]
    fn validator_denial_for_deferred_grep_uses_activation_hint() {
        let valid = names(["tool_search", "bash"]);
        let deferred = names(["grep"]);

        let body = validator_denial_body("grep", &valid, &deferred);

        assert!(body.contains("not available in this turn yet"));
        assert!(body.contains("`<deferred-tools>`"));
        assert!(body.contains("tool_search"));
        assert!(body.contains("names=[\"grep\"]"));
        assert!(body.contains("invoke_tool"));
        assert!(!body.contains("after it appears in `tools[]`"));
        assert!(!body.contains("Unknown tool"));
    }

    #[test]
    fn validator_denial_for_hidden_non_deferred_tool_stays_unknown() {
        let valid = names(["tool_search", "bash"]);
        let deferred = names(["agent"]);

        let body = validator_denial_body("grep", &valid, &deferred);

        assert!(body.contains("Unknown tool"));
        assert!(!body.contains("names=[\"grep\"]"));
    }

    #[test]
    fn validator_denial_does_not_invent_deferred_hint_when_manifest_is_empty() {
        let valid = names(["tool_search", "bash"]);
        let deferred = HashSet::new();

        let body = validator_denial_body("grep", &valid, &deferred);

        assert!(body.contains("Unknown tool"));
        assert!(!body.contains("names=[\"grep\"]"));
    }
}
