//! Headless tool round after SSE ingest: OpenAI messages, cache, reflect hydrate, stderr lines.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use astra_core::agent_warn;
use astra_services::session_journal::ToolCallRecord;
use astra_thin_client::ThinClient;
use serde_json::Value;

use super::super::headless_tool_pipeline::{
    HeadlessToolExecutionCtx, HeadlessToolExecutionPipeline,
};
use astra_pipeline::step_protocol::{ExecutionSlotSpec, InMemoryIdempotencyCache};
use astra_pipeline::step_recorder::StepRecorder;
use astra_text_utils::semantic_dedup::SemanticDedup;
use astra_turn_core::edge_prompt_context::make_args_preview;
use astra_turn_core::headless_tool_assembly::{
    EdgeToolRoundRow, HeadlessPreResolvedToolResult, begin_headless_tool_round_opening_ext,
    openai_tool_roundtrip_values, resolve_headless_tool_slot,
};
use astra_turn_core::headless_tool_postprocess::HeadlessStepDeadline;
use astra_turn_core::tool::deferred_activation::{
    DeferredToolActivation, RuntimeControlInvocationKind,
};
use astra_turn_core::tool_result_sanitize::tool_result_content_for_model;
use astra_turn_core::turn_guard::TurnGuard;

// Re-export headless types from turn-core (canonical definitions live there).
pub use astra_turn_core::headless_tool_body_preview::{
    HeadlessRoundTerminal, HeadlessStderrStyle, NoopHeadlessTerminal,
};

use crate::orchestration::PermissionSyncHandle;

/// Revalidates current-run execution authority immediately before a new tool
/// action starts. The fence observes only typed durable control facts; it does
/// not inspect prompt text or tool names.
#[async_trait::async_trait]
pub trait HeadlessActionFence: Send + Sync {
    async fn allow_action(&self, action_id: &str) -> Result<bool, String>;
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct HeadlessRoundOutcome {
    pub superseded_before_action: bool,
    pub action_admission_error: Option<String>,
    /// Exact server call IDs whose terminal event is owned by the shared
    /// headless loop. Runtime-route and edge-owned calls are excluded.
    pub shared_loop_terminal_call_ids: HashSet<String>,
    pub(crate) fanout_starts:
        HashMap<String, crate::turn::agentic_loop::host::ForegroundFanoutPagination>,
    pub(crate) agent_receipts: Vec<crate::orchestration::agent_tool::AgentDeliveryReceipt>,
    pub(crate) accepted_sends: Vec<crate::orchestration::agent_tool::AcceptedAgentSend>,
}

#[cfg(feature = "e2e-hooks")]
impl HeadlessRoundOutcome {
    pub fn agent_receipts(&self) -> &[crate::orchestration::agent_tool::AgentDeliveryReceipt] {
        &self.agent_receipts
    }
}

/// Ordered views of one provider batch at the history/execution boundary.
///
/// The physical view is append-only provider evidence. The logical view is
/// the already-admitted execution target. Keeping this as one typed value
/// prevents a future caller from accidentally using the transcript carrier as
/// an executable tool call.
pub struct HeadlessToolCallViews<'a> {
    pub physical: &'a [Value],
    pub logical: &'a [Value],
}

/// Return the canonical parent-approval wait for the current execution
/// context. Native provider stages use the same permission gate as ordinary
/// headless tools, so their approval budget must come from this owner rather
/// than maintaining a provider-specific timeout.
pub(crate) async fn effective_permission_timeout(
    permission_context: Option<&PermissionSyncHandle>,
) -> Duration {
    const FOREGROUND: Duration = Duration::from_secs(30);
    const BACKGROUND: Duration = Duration::from_secs(5);

    let Some(permission_context) = permission_context else {
        return FOREGROUND;
    };
    if permission_context.read().await.inherited.is_background {
        BACKGROUND
    } else {
        FOREGROUND
    }
}

impl<'a> HeadlessToolCallViews<'a> {
    pub fn validate(self) -> Result<Self, String> {
        if self.physical.len() != self.logical.len() {
            return Err("physical and logical tool views have different lengths".to_string());
        }
        for (physical, logical) in self.physical.iter().zip(self.logical) {
            let physical_id = physical.get("id").and_then(Value::as_str);
            let logical_id = logical.get("id").and_then(Value::as_str);
            if physical_id.is_none() || physical_id != logical_id {
                return Err("physical and logical tool views have different call ids".to_string());
            }
        }
        Ok(self)
    }
}

/// Typed execution context for one headless tool round.
pub struct HeadlessToolRoundCtx<'a, E: EdgeToolRoundRow> {
    /// Internal agentic step index (0-based) for cache and loop accounting.
    pub turn_index: usize,
    /// User-visible session turn currently in progress (1-based).
    pub session_turn: u32,
    pub quiet: bool,
    pub api: &'a ThinClient,
    pub token: &'a str,
    pub current_user_id: Option<&'a str>,
    pub current_session_id: Option<&'a String>,
    /// Durable run identity for server-side tool invocations.
    pub current_run_id: Option<&'a str>,
    /// Durable causal turn identity. This may span retries/resume of one visible turn.
    pub current_turn_chain_id: Option<&'a str>,
    /// Applied durable control boundary for server invocation dispatch. The
    /// database ledger combines this with its composition-bound owner pod
    /// capability in the same transaction as `Prepared -> Dispatched`.
    pub durable_dispatch_admission:
        Option<crate::server::tool_invocation_runtime::DurableDispatchAdmission>,
    pub delegation_model_admissions: Option<
        &'a HashMap<String, crate::turn::agentic_loop::host::PreparedDelegationModelAdmission>,
    >,
    /// Exact provider calls, used only to append the assistant transcript.
    pub physical_tool_calls: &'a [Value],
    /// Admitted execution targets, used by policy, scheduling, and execution.
    /// This has the same call IDs and order as `physical_tool_calls`.
    pub logical_tool_calls: &'a [Value],
    /// Typed selection evidence for deferred logical targets, keyed by the
    /// provider-owned call ID. This is deliberately separate from the visible
    /// tool-name set so selection cannot become name-only authority.
    pub deferred_activations_by_call_id: &'a HashMap<String, DeferredToolActivation>,
    /// Host-owned lifecycle calls are admitted by typed runtime provenance,
    /// never by adding their deferred names to the provider-visible allowlist.
    pub runtime_control_calls_by_id: &'a HashMap<String, RuntimeControlInvocationKind>,
    pub edge_tool_round: &'a [E],
    /// Provider text emitted alongside these tool calls.
    pub assistant_content: &'a str,
    pub reasoning_content: &'a str,
    pub reasoning_signature: &'a str,
    pub anthropic_replay_blocks:
        Option<&'a [astra_core::model_wire::anthropic::AnthropicReplayBlock]>,
    pub provider_continuation: Option<&'a Value>,
    /// Aggregate canonical space available to this batch's tool results.
    pub canonical_result_budget: u64,
    /// First record belonging to this batch, including pre-dispatch results.
    pub round_records_start: usize,
    pub messages: &'a mut Vec<Value>,
    pub tool_results: &'a mut Vec<Value>,
    pub valid_tool_names: &'a HashSet<String>,
    /// Names listed in this turn's `<deferred-tools>` manifest. Empty when
    /// the surface produced no deferred listing for this turn. Threaded into
    /// [`HeadlessToolExecutionCtx::deferred_tool_names`] so the validator can
    /// emit the activation hint instead of "Unknown tool" for these names.
    pub deferred_tool_names: &'a HashSet<String>,
    pub restricted_tools: &'a mut HashSet<String>,
    pub turn_guard: &'a mut TurnGuard,
    pub step_recorder: &'a mut StepRecorder,
    pub idempotency_cache: &'a mut InMemoryIdempotencyCache,
    pub semantic_dedup: &'a mut SemanticDedup,
    pub call_counts: &'a mut HashMap<String, u32>,
    pub max_identical_calls: u32,
    pub max_tools_per_turn: u32,
    /// Mirrors `AgenticLoopState::max_consecutive_empty_name`.
    pub max_consecutive_empty_name: u32,
    pub tool_call_records: &'a mut Vec<ToolCallRecord>,
    pub tool_event_hooks: &'a crate::skills::hooks::ToolEventHookRegistry,
    /// Existing Skill ledger and current client catalog, borrowed by the final
    /// result owner so recovery retains the post-hook body before truncation.
    pub client_skill_execution: Option<(
        &'a [astra_turn_types::SkillCatalogIdentity],
        &'a mut crate::turn::agentic_loop::host::SkillExecutionState,
    )>,
    pub term: &'a mut dyn HeadlessRoundTerminal,
    pub mailbox: Option<&'a mut astra_messaging::router::AgentMailbox>,
    pub permission_context: Option<&'a PermissionSyncHandle>,
    pub progress_emitter: Option<&'a crate::orchestration::AgentProgressEmitter>,
    /// Tool results resolved by upstream interception layers (skill, send_message)
    /// before the headless round. Injected immediately after the assistant message
    /// to maintain correct ordering: assistant(tool_calls) → tool(pre_resolved) → tool(executed).
    pub pre_resolved_results: &'a [HeadlessPreResolvedToolResult],
    /// Optional server-side tool executor for web agent sessions.
    pub runtime_tool_executor:
        Option<&'a crate::server::runtime_tool_executor::RuntimeToolExecutor>,
    // ── Observability (Phase 1) ──
    /// Turn start instant for computing start_offset_ms on tool records.
    pub turn_start: Option<std::time::Instant>,
    /// Current LLM round index (0-based) within this turn.
    pub llm_round: u32,
    /// Whether the session is still in read-only plan authoring mode.
    pub plan_mode_active: bool,
}

struct HeadlessPreparedRound<'a> {
    effective_permission_timeout: Duration,
    logical_tool_calls: &'a [Value],
    pre_resolved_ids: HashSet<String>,
    indices: Vec<usize>,
    step_deadline: HeadlessStepDeadline,
    consumed_edge: Vec<bool>,
}

/// Admission may already have settled rejected calls. Preserve their slots and
/// ACT result count when the same provider batch reaches the executor.
pub(super) fn ensure_headless_tool_slots(recorder: &mut StepRecorder, calls: &[Value]) {
    if !calls.is_empty()
        && recorder.current_step().is_some_and(|step| {
            let slots = &step.execution.cursor.slots;
            slots.len() == calls.len()
                && slots.iter().zip(calls).all(|(slot, call)| {
                    call.get("id").and_then(Value::as_str) == Some(slot.call_id.as_str())
                })
        })
    {
        return;
    }
    let slots = (0..calls.len())
        .map(|idx| {
            let slot = resolve_headless_tool_slot(idx, calls);
            ExecutionSlotSpec {
                args_preview: make_args_preview(&slot.name, &slot.args),
                tool_name: slot.name,
                call_id: slot.id,
                idempotency_key: None,
            }
        })
        .collect();
    recorder.begin_act_with_slots(slots);
}

async fn prepare_headless_tool_round<'a, E: EdgeToolRoundRow>(
    permission_context: Option<&PermissionSyncHandle>,
    physical_tool_calls: &'a [Value],
    logical_tool_calls: &'a [Value],
    edge_tool_round: &'a [E],
    assistant_content: &str,
    reasoning_content: &str,
    reasoning_signature: &str,
    anthropic_replay_blocks: Option<&[astra_core::model_wire::anthropic::AnthropicReplayBlock]>,
    provider_continuation: Option<&Value>,
    pre_resolved_results: &[HeadlessPreResolvedToolResult],
    messages: &mut Vec<Value>,
    tool_results: &mut Vec<Value>,
    step_recorder: &mut StepRecorder,
    llm_round: u32,
) -> HeadlessPreparedRound<'a> {
    let effective_permission_timeout = effective_permission_timeout(permission_context).await;

    tool_results.clear();

    let force_reasoning = !reasoning_content.is_empty()
        || astra_turn_core::edge_ledger::history_has_reasoning(messages);
    let mut opening = begin_headless_tool_round_opening_ext(
        physical_tool_calls,
        reasoning_content,
        reasoning_signature,
        force_reasoning,
        assistant_content,
    );
    if let Some(blocks) =
        anthropic_replay_blocks.and_then(astra_core::model_wire::anthropic::serialize_replay_blocks)
    {
        opening.assistant_message[astra_core::model_wire::anthropic::REPLAY_BLOCKS_KEY] = blocks;
    }
    if let Some(continuation) = provider_continuation {
        opening.assistant_message[astra_core::model_wire::responses::CONTINUATION_KEY] =
            continuation.clone();
    }
    messages.push(opening.assistant_message);

    let mut pre_resolved_ids = HashSet::new();
    for result in pre_resolved_results {
        pre_resolved_ids.insert(result.call_id.clone());
        let content_for_model =
            tool_result_content_for_model(&result.source_tool_name, &result.content);
        let (mut tool_msg, tr) = openai_tool_roundtrip_values(
            &result.call_id,
            "pre_resolved",
            &content_for_model,
            result.status,
        );
        if let Some(obj) = tool_msg.as_object_mut() {
            obj.insert(
                "_round_index".to_string(),
                serde_json::Value::Number(llm_round.into()),
            );
            obj.insert(
                "_tool_name".to_string(),
                serde_json::Value::String("pre_resolved".to_string()),
            );
        }
        messages.push(tool_msg);
        tool_results.push(tr);
    }

    ensure_headless_tool_slots(step_recorder, logical_tool_calls);
    let step_deadline =
        HeadlessStepDeadline::from_scheduling_timeout_ms(step_recorder.scheduling().timeout_ms);

    HeadlessPreparedRound {
        effective_permission_timeout,
        logical_tool_calls,
        pre_resolved_ids,
        indices: opening.indices,
        step_deadline,
        consumed_edge: vec![false; edge_tool_round.len()],
    }
}

/// Clears `tool_results`, appends the assistant tool-call message, then fills `tool_results` and
/// matching `tool` OpenAI messages for the next `/chat` request.
pub async fn run_agentic_headless_tool_round<E: EdgeToolRoundRow>(
    ctx: HeadlessToolRoundCtx<'_, E>,
) -> HeadlessRoundOutcome {
    run_agentic_headless_tool_round_with_action_fence(ctx, None, None).await
}

pub(crate) async fn run_agentic_headless_tool_round_with_action_fence<E: EdgeToolRoundRow>(
    ctx: HeadlessToolRoundCtx<'_, E>,
    action_fence: Option<&dyn HeadlessActionFence>,
    edge_dispatches: Option<
        &std::collections::HashMap<String, crate::turn::agentic_loop::host::EdgeDispatch>,
    >,
) -> HeadlessRoundOutcome {
    let HeadlessToolRoundCtx {
        turn_index,
        session_turn,
        quiet,
        api,
        token,
        current_user_id,
        current_session_id,
        current_run_id,
        current_turn_chain_id,
        durable_dispatch_admission,
        delegation_model_admissions,
        physical_tool_calls,
        logical_tool_calls,
        deferred_activations_by_call_id,
        runtime_control_calls_by_id,
        edge_tool_round,
        assistant_content,
        reasoning_content,
        reasoning_signature,
        anthropic_replay_blocks,
        provider_continuation,
        canonical_result_budget,
        round_records_start,
        messages,
        tool_results,
        valid_tool_names,
        deferred_tool_names,
        restricted_tools,
        turn_guard,
        step_recorder,
        idempotency_cache,
        semantic_dedup,
        call_counts,
        max_identical_calls,
        max_tools_per_turn,
        max_consecutive_empty_name,
        tool_call_records,
        tool_event_hooks,
        client_skill_execution,
        term,
        mailbox,
        permission_context,
        progress_emitter,
        pre_resolved_results,
        runtime_tool_executor,
        turn_start,
        llm_round,
        plan_mode_active,
    } = ctx;
    // All messages appended by this invocation belong to the current
    // provider run, including policy/timeout/cancelled tool results emitted
    // before the normal record boundary.  Stamp them as one final canonical
    // step so every result that may later be compacted has an owner without
    // teaching each unhappy-path helper a second identity protocol.
    let history_start = messages.len();
    if round_records_start > tool_call_records.len() {
        return HeadlessRoundOutcome {
            action_admission_error: Some("invalid tool-round record boundary".into()),
            ..Default::default()
        };
    }
    let views = match (HeadlessToolCallViews {
        physical: physical_tool_calls,
        logical: logical_tool_calls,
    })
    .validate()
    {
        Ok(views) => views,
        Err(error) => {
            return HeadlessRoundOutcome {
                superseded_before_action: false,
                action_admission_error: Some(format!("tool-call view protocol violation: {error}")),
                ..Default::default()
            };
        }
    };
    let canonical_physical_tool_calls =
        match astra_turn_core::headless_tool_assembly::canonicalize_provider_tool_batch(
            views.physical,
        ) {
            Ok(tool_calls) => tool_calls,
            Err(error) => {
                return HeadlessRoundOutcome {
                    superseded_before_action: false,
                    action_admission_error: Some(format!(
                        "provider tool-call protocol violation: {error}"
                    )),
                    ..Default::default()
                };
            }
        };
    let canonical_logical_tool_calls =
        match astra_turn_core::headless_tool_assembly::canonicalize_provider_tool_batch(
            views.logical,
        ) {
            Ok(tool_calls) => tool_calls,
            Err(error) => {
                return HeadlessRoundOutcome {
                    superseded_before_action: false,
                    action_admission_error: Some(format!(
                        "logical tool-call protocol violation: {error}"
                    )),
                    ..Default::default()
                };
            }
        };
    let physical_tool_calls = canonical_physical_tool_calls.as_ref();
    let logical_tool_calls = canonical_logical_tool_calls.as_ref();
    if let Err(error) = (HeadlessToolCallViews {
        physical: physical_tool_calls,
        logical: logical_tool_calls,
    })
    .validate()
    {
        return HeadlessRoundOutcome {
            superseded_before_action: false,
            action_admission_error: Some(format!(
                "canonical tool-call view protocol violation: {error}"
            )),
            ..Default::default()
        };
    }
    if logical_tool_calls.is_empty() {
        return HeadlessRoundOutcome {
            superseded_before_action: false,
            action_admission_error: Some(
                "headless tool round requires a provider request batch".to_string(),
            ),
            ..Default::default()
        };
    }
    let HeadlessPreparedRound {
        effective_permission_timeout,
        logical_tool_calls,
        pre_resolved_ids,
        indices,
        step_deadline,
        consumed_edge,
    } = prepare_headless_tool_round(
        permission_context,
        physical_tool_calls,
        logical_tool_calls,
        edge_tool_round,
        assistant_content,
        reasoning_content,
        reasoning_signature,
        anthropic_replay_blocks,
        provider_continuation,
        pre_resolved_results,
        messages,
        tool_results,
        step_recorder,
        llm_round,
    )
    .await;
    let mut pipeline = HeadlessToolExecutionPipeline::new(
        HeadlessToolExecutionCtx {
            turn_index,
            session_turn,
            quiet,
            api,
            token,
            current_user_id,
            current_session_id,
            current_run_id,
            current_turn_chain_id,
            durable_dispatch_admission,
            delegation_model_admissions,
            edge_dispatches,
            tool_calls: logical_tool_calls,
            deferred_activations_by_call_id,
            runtime_control_calls_by_id,
            edge_tool_round,
            pre_resolved_ids: &pre_resolved_ids,
            messages,
            tool_results,
            valid_tool_names,
            deferred_tool_names,
            restricted_tools,
            turn_guard,
            step_recorder,
            idempotency_cache,
            semantic_dedup,
            call_counts,
            max_identical_calls,
            max_tools_per_turn,
            max_consecutive_empty_name,
            tool_call_records,
            tool_event_hooks,
            client_skill_execution,
            term,
            mailbox,
            permission_context,
            progress_emitter,
            effective_permission_timeout,
            step_deadline: step_deadline.deadline(),
            runtime_tool_executor,
            turn_start,
            llm_round,
            plan_mode_active,
        },
        consumed_edge,
        action_fence,
    );

    // Partition indices into batches: consecutive read-only tools run concurrently,
    // non-read-only tools run serially (one at a time).
    let batches = partition_tool_batches_with_provider_policy_and_serial_gate(
        &indices,
        logical_tool_calls,
        |tool_name| {
            runtime_tool_executor.and_then(|executor| {
                match executor.provider_policy_lookup(tool_name) {
                    crate::server::runtime_tool_executor::ProviderPolicyLookup::NotProvider => None,
                    crate::server::runtime_tool_executor::ProviderPolicyLookup::Resolved(
                        policy,
                    ) => Some(policy.parallelizable),
                    crate::server::runtime_tool_executor::ProviderPolicyLookup::MissingPolicy {
                        ..
                    } => Some(false),
                }
            })
        },
        |call| astra_turn_core::tool::args::shape::tool_call_name(call) == Some("start_work"),
    );
    'outer: for batch in &batches {
        if step_deadline.is_past_deadline() {
            let aborted_tools = pipeline.unsettled_tool_names(&indices);
            let aborted_count = aborted_tools.len();
            agent_warn!(
                "step",
                "Step timeout exceeded: {}ms > {}ms, aborting {} tools: {:?}",
                step_deadline.elapsed_ms(),
                pipeline.scheduling_timeout_ms(),
                aborted_count,
                aborted_tools
            );
            pipeline.record_step_abort(&aborted_tools);
            pipeline
                .settle_unstarted_slots(
                    &indices,
                    "the headless tool-step deadline was exceeded",
                    astra_core::ErrorKind::ToolTimeout,
                )
                .await;
            break;
        }

        match batch {
            ToolBatch::Concurrent(items) => {
                if !pipeline.run_batch_concurrent(items).await {
                    pipeline
                        .settle_unstarted_slots(
                            &indices,
                            "the headless tool round was aborted before dispatch",
                            astra_core::ErrorKind::Cancelled,
                        )
                        .await;
                    break 'outer;
                }
            }
            ToolBatch::Serial(item) => {
                if !pipeline.run_slot_with_control(*item).await {
                    pipeline
                        .settle_unstarted_slots(
                            &indices,
                            "the headless tool round was aborted before dispatch",
                            astra_core::ErrorKind::Cancelled,
                        )
                        .await;
                    break 'outer;
                }
            }
        }
    }
    let mut agent_deliveries = std::mem::take(&mut pipeline.agent_deliveries);
    let mut outcome = pipeline.into_round_outcome();
    // Index only this batch: provider call IDs can recur in later rounds, and
    // scanning the full journal for every result is quadratic for large batches.
    #[derive(Default)]
    struct BatchResult<'a> {
        name: Option<&'a str>,
        record: Option<usize>,
        result: Option<usize>,
        advisory: Option<String>,
    }
    let mut batch: HashMap<&str, BatchResult<'_>> = physical_tool_calls
        .iter()
        .filter_map(|call| {
            Some((
                call["id"].as_str()?,
                BatchResult {
                    name: call["function"]["name"].as_str(),
                    ..Default::default()
                },
            ))
        })
        .collect();
    for (index, record) in tool_call_records
        .iter()
        .enumerate()
        .skip(round_records_start)
    {
        if let Some(entry) = record
            .tool_call_id
            .as_deref()
            .and_then(|id| batch.get_mut(id))
        {
            entry.record = Some(index);
        }
    }
    // prepare_headless_tool_round clears prior results, unlike the append-only history.
    for (index, result) in tool_results.iter().enumerate() {
        if let Some(entry) = result["tool_call_id"]
            .as_str()
            .and_then(|id| batch.get_mut(id))
        {
            entry.result = Some(index);
        }
    }
    let mut reservations = Vec::new();
    for message in messages.iter_mut().skip(history_start) {
        if message.get("role").and_then(Value::as_str) != Some("tool") {
            continue;
        }
        if let Err(error) =
            astra_turn_core::tool_result_storage::mark_tool_result_run_id(message, current_run_id)
        {
            tracing::error!(
                run_id = ?current_run_id,
                error = %error,
                "headless tool result could not be assigned its canonical run identity"
            );
        }
        if let Some(entry) = message["tool_call_id"]
            .as_str()
            .and_then(|id| batch.get_mut(id))
            && let Some(index) = entry.record
        {
            let record = &tool_call_records[index];
            if message["_tool_name"] == "pre_resolved"
                && let Some(descriptor) = &record.result_artifact
                && let Err(error) =
                    astra_turn_core::tool_result_storage::mark_tool_result_artifact_descriptor(
                        message,
                        Some(descriptor),
                    )
            {
                tracing::error!(%error, "could not bind pre-resolved result to canonical message");
            }
            let result = entry.result.map(|index| &tool_results[index]);
            if let Some(fact) = tool_outcome_advisory(record, result) {
                entry.advisory = Some(fact.clone());
                set_tool_outcome_advisory(message, fact, false);
            }
        }
        reservations.push(canonical_result_reservation(message));
    }
    let mut remaining_reservations = reservations
        .iter()
        .copied()
        .fold(0_u64, u64::saturating_add);
    let mut reservations = reservations.into_iter();
    let mut remaining_budget = canonical_result_budget;
    for message in messages.iter_mut().skip(history_start) {
        if message.get("role").and_then(Value::as_str) != Some("tool") {
            continue;
        }
        remaining_reservations =
            remaining_reservations.saturating_sub(reservations.next().unwrap_or_default());
        let budget = available_canonical_result_budget(remaining_budget, remaining_reservations);
        let entry = message["tool_call_id"]
            .as_str()
            .and_then(|id| batch.get_mut(id));
        let record_index = entry.as_ref().and_then(|entry| entry.record);
        let result_index = entry.as_ref().and_then(|entry| entry.result);
        let previously_had_advisory = entry.as_ref().is_some_and(|entry| entry.advisory.is_some());
        let mut entry = entry;
        if !astra_turn_types::json_serialized_fits(message, budget).unwrap_or(false)
            && astra_turn_core::tool_result_storage::tool_result_artifact_descriptor(message)
                .is_none()
            && let (Some(call_id), Some(content)) = (
                message["tool_call_id"].as_str(),
                message["content"].as_str(),
            )
        {
            let name = record_index
                .map(|index| &tool_call_records[index])
                .map(|record| record.name.as_str())
                .or_else(|| entry.as_ref().and_then(|entry| entry.name));
            let descriptor = name.and_then(|name| {
                crate::turn::headless_tool_pipeline::record::retain_canonical_tool_result(
                    current_user_id,
                    current_session_id,
                    current_run_id,
                    call_id,
                    name,
                    content,
                )
            });
            let retained = descriptor.is_some_and(|descriptor| {
                if astra_turn_core::tool_result_storage::mark_tool_result_artifact_descriptor(
                    message,
                    Some(&descriptor),
                )
                .is_ok()
                {
                    if let Some(index) = record_index {
                        tool_call_records[index].result_artifact = Some(descriptor);
                    }
                    true
                } else {
                    false
                }
            });
            if !retained && let Some(index) = record_index {
                let record = &mut tool_call_records[index];
                if record.was_executed() && record.execution_ok.is_none() {
                    record.execution_ok = Some(record.ok);
                }
                record.ok = false;
                record.error = Some("The tool result could not be retained for delivery.".into());
                record.error_kind = record
                    .error_kind
                    .or(Some(astra_core::ErrorKind::ContractViolation));
                if let Some(fact) =
                    tool_outcome_advisory(record, result_index.map(|index| &tool_results[index]))
                {
                    if let Some(entry) = entry.as_mut() {
                        entry.advisory = Some(fact.clone());
                    }
                    set_tool_outcome_advisory(message, fact, previously_had_advisory);
                }
            }
        }
        let required_advisory = entry.as_ref().and_then(|entry| entry.advisory.as_deref());
        if bound_canonical_tool_result(
            message,
            budget,
            record_index.map(|index| &tool_call_records[index]),
            required_advisory,
            current_session_id.map(String::as_str).zip(current_run_id),
        ) {
            let delivery_failed = record_index.is_some_and(|index| !tool_call_records[index].ok);
            if let Some(index) = result_index {
                let result = &mut tool_results[index];
                result["result"] = message["content"].clone();
                if delivery_failed {
                    result["status"] = Value::String("failed".into());
                }
            }
            if let Some(index) = record_index {
                // The original execution record remains authoritative, but
                // the full result was not delivered to the model.
                tool_call_records[index].runtime_model_result_full = None;
                tool_call_records[index].runtime_progress_range = None;
                tool_call_records[index].runtime_task_output_projection = None;
            }
        } else if let Some(pending) = message["tool_call_id"]
            .as_str()
            .and_then(|id| agent_deliveries.remove(id))
        {
            use super::super::headless_tool_pipeline::PendingAgentDelivery;
            match pending {
                PendingAgentDelivery::Local(delivery) => delivery.commit().await,
                PendingAgentDelivery::Edge(challenge) => {
                    if let (Some(run), Some(content)) =
                        (current_run_id, message["content"].as_str())
                    {
                        outcome.agent_receipts.push(
                            crate::orchestration::agent_tool::AgentDeliveryReceipt::new(
                                run, challenge, content,
                            ),
                        );
                    }
                }
            }
        }
        if let Some(index) = result_index
            && let Some(result) = tool_results[index].as_object_mut()
        {
            let guidance = astra_turn_core::tool::result::advisory::advisories(message.as_object());
            astra_turn_core::tool::result::advisory::set_advisories(result, &guidance);
        }
        remaining_budget = remaining_budget.saturating_sub(
            astra_turn_types::json_serialized_len(message)
                .unwrap_or(u64::MAX)
                .saturating_add(astra_core::runtime_limits::CANONICAL_TOOL_RESULT_PROVENANCE_BYTES),
        );
    }
    outcome
}

/// Put execution and delivery facts next to the result the model receives.
/// The journal remains authoritative; this bounded projection also survives
/// body compaction and handoff without introducing another recovery state.
fn tool_outcome_advisory(record: &ToolCallRecord, result: Option<&Value>) -> Option<String> {
    use astra_services::session_journal::ToolCallDisposition;

    let disposition = record.effective_disposition();
    let execution_fact = result
        .and_then(|fields| fields.get("execution_fact"))
        .and_then(Value::as_str);
    let unknown = if disposition == ToolCallDisposition::Unknown
        || astra_tools::execution_outcome::outcome_is_unknown(result.and_then(Value::as_object))
    {
        true
    } else {
        match execution_fact {
            Some("executed" | "not_executed") => false,
            _ => {
                record.outcome_is_unknown()
                    || matches!(
                        record.error_kind,
                        Some(
                            astra_core::ErrorKind::Cancelled
                                | astra_core::ErrorKind::ToolTimeout
                                | astra_core::ErrorKind::ToolOutcomeUnknown
                        )
                    )
            }
        }
    };
    if record.ok && disposition != ToolCallDisposition::Deferred && !unknown {
        return None;
    }
    let execution = match disposition {
        _ if unknown => "unknown",
        ToolCallDisposition::Executed if record.execution_ok == Some(true) => "completed",
        ToolCallDisposition::Executed => "failed",
        _ => "not_executed",
    };
    let detail = record.error.as_deref().map(|error| {
        astra_text_utils::credential_redaction::redact_credentials_for_display(error)
            .0
            .chars()
            .take(256)
            .collect::<String>()
    });
    // Pre-execution rejections carry their structured result as a JSON string
    // in the canonical record. Preserve those facts when the body is compacted.
    let rejection = (disposition == ToolCallDisposition::Rejected)
        .then(|| {
            record
                .runtime_model_result_full
                .as_deref()
                .or(record.result_full.as_deref())
                .filter(|raw| raw.len() <= 8192)
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        })
        .flatten();
    let field = |key| {
        result
            .and_then(|value| value.get(key))
            .or_else(|| rejection.as_ref().and_then(|value| value.get(key)))
    };
    let evidence = record.recovery_evidence.clone().or_else(|| {
        field("recovery_evidence")
            .filter(|value| astra_turn_types::json_serialized_fits(value, 4096).unwrap_or(false))
            .and_then(|value| {
                serde_json::from_value::<astra_core::ToolFailureEvidence>(value.clone()).ok()
            })
    });
    let side_effects_maybe = field("side_effects_maybe").and_then(Value::as_bool);
    let mut facts = serde_json::json!({
        "disposition": disposition,
        "execution": execution,
        "result_delivery": record.execution_ok.map(|_| "incomplete"),
        "error_kind": record.error_kind.map(|kind| kind.as_str()),
        "detail": detail,
        "retryable": field("retryable").and_then(Value::as_bool),
        "side_effects_maybe": side_effects_maybe,
        "recovery_evidence": evidence,
    });
    if execution == "unknown" && side_effects_maybe != Some(false) {
        // The invocation ledger prevents automatic redelivery, but only the
        // model can use operation-specific evidence to decide what happened.
        facts["guidance"] = serde_json::json!(
            "If this action could change state, its effects may have occurred. Inspect the outcome before repeating it."
        );
    }
    facts
        .as_object_mut()
        .unwrap()
        .retain(|_, value| !value.is_null());
    Some(format!("Tool outcome: {facts}"))
}

fn set_tool_outcome_advisory(message: &mut Value, fact: String, replace: bool) {
    let Some(fields) = message.as_object_mut() else {
        return;
    };
    let mut guidance = astra_turn_core::tool::result::advisory::advisories(Some(fields));
    if replace {
        guidance.pop();
    }
    guidance.push(fact);
    astra_turn_core::tool::result::advisory::set_advisories(fields, &guidance);
}

fn canonical_result_reservation(message: &Value) -> u64 {
    use astra_core::runtime_limits::{
        CANONICAL_TOOL_RESULT_PROVENANCE_BYTES as PROVENANCE,
        MIN_CANONICAL_TOOL_RESULT_BYTES as MIN,
    };
    astra_turn_types::json_serialized_len(message)
        .unwrap_or(u64::MAX)
        .min(MIN)
        .saturating_add(PROVENANCE)
}

fn available_canonical_result_budget(remaining: u64, later_reservations: u64) -> u64 {
    use astra_core::runtime_limits::{
        CANONICAL_TOOL_RESULT_PROVENANCE_BYTES as PROVENANCE,
        MAX_CANONICAL_TOOL_RESULT_BYTES as MAX,
    };
    remaining
        .saturating_sub(later_reservations)
        .saturating_sub(PROVENANCE)
        .min(MAX)
}

/// Keep a result committable even when a producer returns unexpectedly large
/// output. The already-recorded execution remains authoritative. If the
/// existing artifact owner persisted the result, expose its normal handle.
fn bound_canonical_tool_result(
    message: &mut Value,
    budget: u64,
    record: Option<&ToolCallRecord>,
    required_advisory: Option<&str>,
    scope: Option<(&str, &str)>,
) -> bool {
    if astra_turn_types::json_serialized_fits(message, budget).unwrap_or(false) {
        return false;
    }
    // A complete inline result can still be replaced by the aggregate byte
    // budget. The artifact is recoverable, but its rows are no longer visible.
    if record.is_some_and(|record| record.name == "memory")
        && let Some((session, run)) = scope
        && let Some(id) = message["tool_call_id"].as_str()
    {
        crate::server::tool_local_execution::discard_memory_selection(session, run, id);
    }
    use astra_turn_core::tool::result::advisory::TOOL_RESULT_ADVISORIES_FIELD;
    use astra_turn_core::tool_result_storage::{
        TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD, TOOL_RESULT_RUN_ID_FIELD,
        session_tool_result_artifact_uri_for_descriptor, tool_result_artifact_descriptor,
    };
    let descriptor = tool_result_artifact_descriptor(message);
    // The advisory already carries failure, cancellation and effect evidence.
    // Compaction only supplies the status for messages without that advisory.
    let status = match record {
        _ if required_advisory.is_some() => "",
        Some(record) if !record.was_executed() => "The call was not executed. ",
        Some(record) if record.ok => "The call completed successfully. ",
        _ => "The execution outcome is unavailable. ",
    };
    let mut content = format!("{status}The result exceeded the available context budget.");
    if let Some(descriptor) = descriptor.as_ref() {
        content.push_str(&format!(
            " Retrieve the retained result with its artifact handle: {}.",
            session_tool_result_artifact_uri_for_descriptor(descriptor)
        ));
    }
    if let Some(object) = message.as_object_mut() {
        object.retain(|key, _| {
            matches!(
                key.as_str(),
                "role"
                    | "tool_call_id"
                    | "_round_index"
                    | "_tool_name"
                    | TOOL_RESULT_ADVISORIES_FIELD
                    | TOOL_RESULT_RUN_ID_FIELD
                    | TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD
            )
        });
        object.insert("content".to_string(), Value::String(content));
    }
    if !astra_turn_types::json_serialized_fits(message, budget).unwrap_or(false) {
        // Provider IDs were validated before dispatch. Other producer fields
        // cannot be allowed to defeat the already reserved result budget.
        let id = message["tool_call_id"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let content = message["content"].clone();
        *message = serde_json::json!({"role":"tool", "tool_call_id":id, "content":content});
        if let Some(fact) = required_advisory {
            set_tool_outcome_advisory(message, fact.to_owned(), false);
        }
    }
    true
}

pub(crate) enum ToolBatch {
    Concurrent(Vec<usize>),
    Serial(usize),
}

#[cfg(test)]
pub(crate) fn partition_tool_batches(indices: &[usize], tool_calls: &[Value]) -> Vec<ToolBatch> {
    partition_tool_batches_with_provider_policy(indices, tool_calls, |_| None)
}

#[cfg(test)]
pub(crate) fn partition_tool_batches_with_provider_policy<F>(
    indices: &[usize],
    tool_calls: &[Value],
    provider_parallelizable: F,
) -> Vec<ToolBatch>
where
    F: Fn(&str) -> Option<bool>,
{
    partition_tool_batches_with_provider_policy_and_serial_gate(
        indices,
        tool_calls,
        provider_parallelizable,
        |_| false,
    )
}

pub(crate) fn partition_tool_batches_with_provider_policy_and_serial_gate<F, G>(
    indices: &[usize],
    tool_calls: &[Value],
    provider_parallelizable: F,
    force_serial: G,
) -> Vec<ToolBatch>
where
    F: Fn(&str) -> Option<bool>,
    G: Fn(&Value) -> bool,
{
    use astra_turn_core::headless_tool_assembly::READ_ONLY_TOOLS;
    use astra_turn_core::tool_policy::is_tool_concurrency_safe;

    let mut batches = Vec::new();
    let mut concurrent_buf: Vec<usize> = Vec::new();

    for &idx in indices {
        let call = tool_calls.get(idx);
        let tool_name = call
            .and_then(|call| call.get("function"))
            .and_then(|function| function.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let tool_args = call.and_then(astra_turn_core::parallel_tool_exec::parse_tool_args);
        let serial_boundary = call.is_some_and(|call| force_serial(call));

        let is_readonly = if let Some(parallelizable) = provider_parallelizable(tool_name) {
            parallelizable
        } else {
            READ_ONLY_TOOLS.contains(&tool_name)
                || is_tool_concurrency_safe(tool_name, tool_args.as_ref())
        };

        if is_readonly && !serial_boundary {
            concurrent_buf.push(idx);
        } else {
            if !concurrent_buf.is_empty() {
                batches.push(ToolBatch::Concurrent(std::mem::take(&mut concurrent_buf)));
            }
            batches.push(ToolBatch::Serial(idx));
        }
    }
    if !concurrent_buf.is_empty() {
        batches.push(ToolBatch::Concurrent(concurrent_buf));
    }
    batches
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::{InheritedPermissions, PermissionMode, PermissionSyncContext};
    use serde_json::json;

    #[test]
    fn oversized_tool_result_retains_its_existing_artifact_and_execution_identity() {
        use astra_turn_core::tool_result_storage::{
            mark_tool_result_artifact_descriptor, mark_tool_result_run_id,
            persist_tool_result_with_descriptor, read_verified_persisted_result,
            tool_result_artifact_descriptor,
        };
        let dir = tempfile::tempdir().unwrap();
        let full = "\0".repeat(32_000);
        let persisted =
            persist_tool_result_with_descriptor(dir.path(), "run-1", "call-1", "read_file", &full)
                .unwrap();
        let mut message = json!({"role":"tool", "tool_call_id":"call-1", "content":full});
        mark_tool_result_run_id(&mut message, Some("run-1")).unwrap();
        mark_tool_result_artifact_descriptor(&mut message, Some(&persisted.descriptor)).unwrap();
        let record = ToolCallRecord {
            disposition: Some(astra_services::session_journal::ToolCallDisposition::Executed),
            ok: true,
            ..Default::default()
        };
        assert!(bound_canonical_tool_result(
            &mut message,
            8192,
            Some(&record),
            None,
            None,
        ));
        assert!(astra_turn_types::json_serialized_fits(&message, 8192).unwrap());
        let content = message["content"].as_str().unwrap();
        assert!(content.contains("completed successfully"));
        assert!(content.contains("artifact://session/tool-result/"));
        let descriptor = tool_result_artifact_descriptor(&message).unwrap();
        assert_eq!(
            read_verified_persisted_result(dir.path(), &descriptor, 100_000).unwrap(),
            full
        );
        assert!(!bound_canonical_tool_result(
            &mut message,
            8192,
            Some(&record),
            None,
            None,
        ));
    }

    #[test]
    fn compacted_cancelled_read_preserves_execution_evidence_in_the_model_message() {
        use astra_services::session_journal::ToolCallDisposition;

        let record = ToolCallRecord {
            name: "grep".into(),
            disposition: Some(ToolCallDisposition::Executed),
            error_kind: Some(astra_core::ErrorKind::Cancelled),
            ok: false,
            ..Default::default()
        };
        let result = json!({"execution_fact": "executed", "side_effects_maybe": false});
        let fact = tool_outcome_advisory(&record, Some(&result)).unwrap();
        let mut message = json!({
            "role": "tool", "tool_call_id": "grep", "content": "match\n".repeat(5000)
        });
        set_tool_outcome_advisory(&mut message, fact.clone(), false);
        assert!(bound_canonical_tool_result(
            &mut message,
            8192,
            Some(&record),
            Some(&fact),
            None,
        ));
        astra_turn_core::tool::result::advisory::project_advisories(&mut message);
        let content = message["content"].as_str().unwrap();
        assert!(content.contains("\"execution\":\"failed\""));
        assert!(content.contains("\"error_kind\":\"cancelled\""));
        assert!(content.contains("\"side_effects_maybe\":false"));
        assert!(!content.contains("effects could not be confirmed"));
        assert!(!content.contains("before repeating"));
    }

    #[test]
    fn aggregate_budget_retires_only_the_replaced_memory_selection() {
        use crate::server::tool_local_execution::memory_producer_id;
        let session = uuid::Uuid::new_v4().to_string();
        let state = astra_memoria::memoria_runtime_state();
        state
            .begin_recall(&session, None, &memory_producer_id("run", "current"), 1)
            .unwrap()
            .complete(vec!["m".into()]);
        let record = ToolCallRecord {
            name: "memory".into(),
            ok: true,
            ..Default::default()
        };
        // Fits the gateway character limit but exceeds the final byte budget.
        let body = json!([{"memory_id":"m","content":"记".repeat(3000)}]).to_string();
        for (id, budget, replaced, selectable) in [
            ("current", 16384, false, true),
            ("older", 8192, true, true),
            ("current", 8192, true, false),
        ] {
            let mut message = json!({"role":"tool","tool_call_id":id,"content":body});
            assert_eq!(
                bound_canonical_tool_result(
                    &mut message,
                    budget,
                    Some(&record),
                    None,
                    Some((&session, "run"))
                ),
                replaced
            );
            assert_eq!(state.latest_recall(&session).is_some(), selectable);
        }
    }

    #[test]
    fn aggregate_budget_keeps_results_that_fit_together() {
        let mut remaining = 30_416;
        let mut first = json!({"role":"tool", "tool_call_id":"one", "content":"x".repeat(23_000)});
        let mut second = json!({"role":"tool", "tool_call_id":"two", "content":"small"});
        let second_reservation = canonical_result_reservation(&second);
        for (message, later) in [(&mut first, second_reservation), (&mut second, 0)] {
            let budget = available_canonical_result_budget(remaining, later);
            assert!(!bound_canonical_tool_result(
                message, budget, None, None, None
            ));
            remaining -= astra_turn_types::json_serialized_len(message).unwrap()
                + astra_core::runtime_limits::CANONICAL_TOOL_RESULT_PROVENANCE_BYTES;
        }
        assert_eq!(first["content"].as_str().unwrap().len(), 23_000);
        assert_eq!(second["content"], "small");
    }

    #[test]
    fn source_recovery_evidence_survives_journal_roundtrip_and_compacted_body() {
        use astra_core::{ErrorKind, ToolFailureCause, ToolFailureEvidence, ToolRecoveryAction};
        for (evidence, execution) in [
            (
                ToolFailureEvidence::from_error_kind(ErrorKind::ToolNotFound),
                "failed",
            ),
            (
                ToolFailureEvidence::new(
                    ErrorKind::Network,
                    ToolFailureCause::OutcomeUnknown,
                    false,
                    vec![ToolRecoveryAction::ReconcileOutcome],
                ),
                "unknown",
            ),
        ] {
            let record = ToolCallRecord {
                name: "read_file".into(),
                ok: false,
                disposition: Some(astra_services::session_journal::ToolCallDisposition::Executed),
                error_kind: Some(evidence.kind),
                recovery_evidence: Some(evidence.clone()),
                ..Default::default()
            };
            let restored: ToolCallRecord =
                serde_json::from_value(serde_json::to_value(record).unwrap()).unwrap();
            let advice = tool_outcome_advisory(&restored, None)
                .expect("compacted failure keeps its source evidence");
            let facts: Value =
                serde_json::from_str(advice.strip_prefix("Tool outcome: ").unwrap()).unwrap();
            assert_eq!(facts["execution"], execution);
            assert_eq!(facts["error_kind"], evidence.kind.as_str());
            assert_eq!(facts["recovery_evidence"], json!(evidence));
        }
        let uncertain = ToolCallRecord {
            name: "bash".into(),
            ok: false,
            disposition: Some(astra_services::session_journal::ToolCallDisposition::Unknown),
            error_kind: Some(astra_core::ErrorKind::ToolUnavailable),
            ..Default::default()
        };
        let restored: ToolCallRecord =
            serde_json::from_value(serde_json::to_value(uncertain).unwrap()).unwrap();
        let advice = tool_outcome_advisory(&restored, None).unwrap();
        let facts: Value =
            serde_json::from_str(advice.strip_prefix("Tool outcome: ").unwrap()).unwrap();
        assert_eq!(facts["execution"], "unknown");
    }

    #[test]
    fn model_receives_distinct_bounded_execution_and_delivery_facts() {
        use astra_services::session_journal::ToolCallDisposition as Disposition;

        for (disposition, ok, execution_ok, error_kind, expected) in [
            (Disposition::Rejected, false, None, None, "not_executed"),
            (Disposition::Executed, false, None, None, "failed"),
            (Disposition::Executed, false, Some(true), None, "completed"),
            (Disposition::Executed, false, Some(false), None, "failed"),
            (
                Disposition::Executed,
                false,
                None,
                Some(astra_core::ErrorKind::ToolTimeout),
                "unknown",
            ),
            (Disposition::Deferred, true, None, None, "not_executed"),
        ] {
            let record = ToolCallRecord {
                disposition: Some(disposition),
                ok,
                execution_ok,
                error_kind,
                error: Some("provider unavailable".into()),
                ..Default::default()
            };
            let advisory = tool_outcome_advisory(&record, Some(&json!({"retryable": false})))
                .expect("failure facts");
            let facts: Value =
                serde_json::from_str(advisory.strip_prefix("Tool outcome: ").unwrap()).unwrap();
            assert_eq!(facts["execution"], expected);
            assert_eq!(facts["retryable"], false);
            assert_eq!(
                facts.get("result_delivery").and_then(Value::as_str),
                execution_ok.map(|_| "incomplete")
            );
            assert_eq!(facts["detail"], "provider unavailable");
        }
        let record = ToolCallRecord {
            ok: false,
            disposition: Some(Disposition::Executed),
            ..Default::default()
        };
        let advisory = tool_outcome_advisory(
            &record,
            Some(&json!({"execution_fact": "unknown", "retryable": false})),
        )
        .unwrap();
        assert!(
            advisory.contains("inspect the outcome before repeating")
                || advisory.contains("Inspect the outcome before repeating"),
            "{advisory}"
        );
        let timed_out = ToolCallRecord {
            error_kind: Some(astra_core::ErrorKind::ToolTimeout),
            ..record.clone()
        };
        for (fact, expected) in [("executed", "failed"), ("unknown", "unknown")] {
            let advisory =
                tool_outcome_advisory(&timed_out, Some(&json!({"execution_fact": fact}))).unwrap();
            let facts: Value =
                serde_json::from_str(advisory.strip_prefix("Tool outcome: ").unwrap()).unwrap();
            assert_eq!(facts["execution"], expected);
        }
        let advisory =
            tool_outcome_advisory(&record, Some(&json!({"outcome_certainty": "unknown"}))).unwrap();
        let facts: Value =
            serde_json::from_str(advisory.strip_prefix("Tool outcome: ").unwrap()).unwrap();
        assert_eq!(facts["execution"], "unknown");
        let advisory = tool_outcome_advisory(
            &record,
            Some(&json!({"execution_fact": "unknown", "side_effects_maybe": false})),
        )
        .unwrap();
        let facts: Value =
            serde_json::from_str(advisory.strip_prefix("Tool outcome: ").unwrap()).unwrap();
        assert_eq!(facts["execution"], "unknown");
        assert_eq!(facts["side_effects_maybe"], false);
        assert!(facts.get("guidance").is_none());
        let ok = ToolCallRecord {
            disposition: Some(Disposition::Executed),
            ok: true,
            ..Default::default()
        };
        assert!(tool_outcome_advisory(&ok, None).is_none());

        let rejected = ToolCallRecord {
            disposition: Some(Disposition::Rejected),
            result_full: Some(json!({"retryable": false}).to_string()),
            ..Default::default()
        };
        let fact = tool_outcome_advisory(&rejected, None).unwrap();
        assert!(fact.contains("\"retryable\":false"));

        let fact = tool_outcome_advisory(
            &ToolCallRecord {
                disposition: Some(Disposition::Executed),
                execution_ok: Some(true),
                error: Some("result unavailable".into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let mut message = json!({"role":"tool", "tool_call_id":"c", "content":"x".repeat(20_000)});
        set_tool_outcome_advisory(&mut message, fact.clone(), false);
        assert!(bound_canonical_tool_result(
            &mut message,
            8192,
            None,
            Some(&fact),
            None,
        ));
        assert!(astra_turn_types::json_serialized_fits(&message, 8192).unwrap());
        astra_turn_core::tool::result::advisory::project_advisories(&mut message);
        assert!(
            message["content"]
                .as_str()
                .unwrap()
                .contains("\"execution\":\"completed\"")
        );
        assert!(
            message["content"]
                .as_str()
                .unwrap()
                .contains("\"result_delivery\":\"incomplete\"")
        );
    }

    struct TestSkillResolver(usize);

    impl astra_skills::traits::SkillResolver for TestSkillResolver {
        fn resolve(
            &self,
            name: &str,
        ) -> Result<astra_skills::traits::ResolvedSkill, astra_skills::SkillError> {
            Ok(astra_skills::traits::ResolvedSkill {
                name: name.into(),
                instructions: "x".repeat(self.0),
                max_tokens: None,
                allowed_tools: Vec::new(),
                execution_context: astra_skills::manifest::ExecutionContext::Inline,
                hooks: astra_skills::hooks::SkillHooks::default(),
                skill_dir: None,
                source: astra_skills::manifest::SkillSourceKind::Local,
                success_criteria: Vec::new(),
                composition: None,
                input_schema: None,
                output_schema: None,
                remote_url: None,
                forward_headers: Vec::new(),
                required_headers: Vec::new(),
                aliases: Vec::new(),
                effort: None,
                agent_type: None,
                trust_tier: astra_skills::manifest::TrustTier::Bundled,
            })
        }

        fn available_skills(&self) -> Vec<astra_skills::traits::SkillToolInfo> {
            vec![astra_skills::traits::SkillToolInfo {
                name: "fixture".into(),
                description: "test skill".into(),
                ..Default::default()
            }]
        }
    }

    fn skill_and_sibling_calls() -> Vec<Value> {
        vec![
            json!({"id":"skill-call","type":"function","function":{
                "name":"skill","arguments":"{\"skill_name\":\"fixture\"}"
            }}),
            json!({"id":"read-call","type":"function","function":{
                "name":"read_file","arguments":"{}"
            }}),
        ]
    }

    async fn intercept_skill_round(
        size: usize,
        edge: Vec<astra_turn_core::sse_stream_host::EdgeToolExecResult>,
        client_owned: bool,
    ) -> (
        super::super::tool_interception::PreparedToolRound,
        crate::turn::agentic_loop::host::AgenticLoopState,
    ) {
        use crate::turn::agentic::tool_interception::{
            admit_tool_calls, try_prepare_intercepted_tool_round,
        };
        let calls = skill_and_sibling_calls();
        let mut state = crate::turn::agentic_loop::host::tests::make_state();
        state.step_recorder.begin_turn(0);
        state.skills.resolver = Some(std::sync::Arc::new(TestSkillResolver(size)));
        if client_owned {
            state
                .skills
                .client_pipeline_skills
                .push(astra_turn_types::SkillCatalogIdentity {
                    owner: astra_turn_types::SkillExecutionOwner::Client,
                    name: "fixture".into(),
                    aliases: Vec::new(),
                });
        }
        let admission = admit_tool_calls(&calls, Some("tool_calls"));
        assert!(admission.rejected.is_empty());
        let turn = crate::turn::agentic_loop::host::HostTurnResult {
            accum: astra_turn_core::chat_turn_sse_dispatch::ChatTurnSseAccum {
                tool_calls: calls.clone(),
                has_tool_calls: true,
                ..Default::default()
            },
            ttft_ms: None,
            error_kind: None,
        };
        let prepared = try_prepare_intercepted_tool_round(
            &mut state,
            &turn,
            edge,
            &admission.admitted,
            true,
            admission.rejected,
        )
        .await
        .unwrap();
        (prepared, state)
    }

    #[tokio::test]
    async fn skill_siblings_keep_responses_round_complete() {
        use crate::turn::llm::client::{
            LlmCall, LlmCancel, LlmExecutionRoute, RuntimeToolChoice,
            call_llm_and_collect_with_stream_callback,
        };
        use astra_core::model_wire::{LlmProviderProtocol, thinking::ThinkingProtocol};
        use astra_turn_core::thinking_config::ThinkingConfig;
        use axum::{Json, Router, extract::State, response::IntoResponse, routing::post};
        use std::sync::{Arc, Mutex};

        let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let app = Router::new()
            .route("/responses", post(|State(requests): State<Arc<Mutex<Vec<Value>>>>, Json(body): Json<Value>| async move {
                requests.lock().unwrap().push(body);
                let item = json!({"type":"message","id":"answer","role":"assistant","status":"completed","content":[{"type":"output_text","text":"done"}]});
                let event = json!({"type":"response.output_item.done","output_index":0,"item":item});
                let done = json!({"type":"response.completed","response":{"id":"r1","status":"completed","model":"fixture-model","output":[]}});
                ([("content-type", "text/event-stream")], format!("data: {event}\n\ndata: {done}\n\n")).into_response()
            }))
            .with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let scope = format!("sha256:{}", "a".repeat(64));

        for size in [10, 600] {
            let (prepared, state) = intercept_skill_round(size, Vec::new(), false).await;
            assert_eq!(prepared.physical_tool_calls.len(), 2);
            assert_eq!(prepared.pre_resolved_results.len(), 2);
            let calls = skill_and_sibling_calls();
            let items = calls
                .iter()
                .map(|call| {
                    json!({
                        "type":"function_call", "call_id":call["id"],
                        "name":call["function"]["name"], "arguments":call["function"]["arguments"]
                    })
                })
                .collect();
            let continuation = astra_core::model_wire::responses::ResponseOutput {
                items,
                ..Default::default()
            }
            .continuation(&scope, "fixture-model");
            let mut messages = vec![json!({"role":"user","content":"use the skill"})];
            let mut tool_results = Vec::new();
            let mut step = state.step_recorder;
            let opening = prepare_headless_tool_round(
                None,
                &prepared.physical_tool_calls,
                &prepared.logical_tool_calls,
                &prepared.edge_tool_round,
                "",
                "",
                "",
                None,
                Some(&continuation),
                &prepared.pre_resolved_results,
                &mut messages,
                &mut tool_results,
                &mut step,
                0,
            )
            .await;
            assert!(opening.pre_resolved_ids.contains("read-call"));
            use astra_pipeline::step_protocol::{SlotState, StepEventType, StepResult};
            let execution = &step.current_step().unwrap().execution;
            assert_eq!(execution.cursor.slots[0].state, SlotState::Completed);
            assert_eq!(execution.cursor.slots[1].state, SlotState::Skipped);
            assert!(matches!(
                execution.result,
                Some(StepResult::Act {
                    tool_results_count: 2,
                    ..
                })
            ));
            for (id, terminal) in [
                ("skill-call", StepEventType::ToolCallCompleted),
                ("read-call", StepEventType::ToolCallSkipped),
            ] {
                let events: Vec<_> = step
                    .events()
                    .iter()
                    .filter(|event| {
                        event
                            .payload
                            .as_ref()
                            .is_some_and(|payload| payload["call_id"] == id)
                    })
                    .map(|event| &event.event_type)
                    .collect();
                assert_eq!(events, [&StepEventType::ToolCallStarted, &terminal]);
            }
            assert!(messages.iter().any(|m| m["tool_call_id"] == "read-call"
                && m["content"].as_str().unwrap().contains("Deferred")));
            let thinking = ThinkingConfig::ModelDefault;
            let result = call_llm_and_collect_with_stream_callback(
                LlmCall {
                    purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
                    messages: &messages,
                    tools: &[],
                    cache_capability: None,
                    route: LlmExecutionRoute {
                        usage_attestation: None,
                        device_binding: None,
                        inference_protocol: Some(LlmProviderProtocol::OpenAiResponses),
                        response_scope: Some(&scope),
                        subscription: None,
                        fixed_temperature: None,
                        supported_reasoning_efforts: None,
                        thinking_protocol: Some(ThinkingProtocol::ResponsesReasoning),
                        model_name: "fixture-model",
                        wire_model_name: None,
                        api_key: "fixture-key",
                        base_url: &base,
                        provider: "openai",
                        header_overrides: None,
                        request_body_overrides: None,
                        completions_url_override: None,
                        request_timeout: None,
                    },
                    max_output_tokens: Some(1024),
                    temperature: None,
                    thinking: &thinking,
                },
                LlmCancel::None,
                None,
                None,
                RuntimeToolChoice::Auto,
                Some(Duration::from_secs(10)),
            )
            .await
            .unwrap();
            assert_eq!(result.full_text, "done");
        }
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for request in requests.iter() {
            let input = request["input"].as_array().unwrap();
            for id in ["skill-call", "read-call"] {
                assert_eq!(
                    input
                        .iter()
                        .filter(|item| item["type"] == "function_call" && item["call_id"] == id)
                        .count(),
                    1
                );
                assert_eq!(
                    input
                        .iter()
                        .filter(
                            |item| item["type"] == "function_call_output" && item["call_id"] == id
                        )
                        .count(),
                    1
                );
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn skill_interception_preserves_edge_custody_and_conflicts() {
        use astra_turn_core::headless_tool_assembly::{
            EdgeMatchConflict, EdgeMatchOutcome, take_edge_output_for_tool_call_id_with_duration,
        };
        use astra_turn_core::sse_stream_host::EdgeToolExecResult;

        let edge = |name: &str| EdgeToolExecResult {
            work_attribution: None,
            execution_completion: None,
            request_id: "read-call".into(),
            tool: name.into(),
            args: json!({}),
            output: "already executed".into(),
            tool_result_fields: None,
            status: "completed".into(),
            duration_ms: 1,
        };
        for (callbacks, expected) in [
            (vec![edge("read_file")], EdgeMatchOutcome::Exact),
            (
                vec![edge("other")],
                EdgeMatchOutcome::Conflict(EdgeMatchConflict::ToolNameMismatch),
            ),
            (
                vec![edge("read_file"), edge("read_file")],
                EdgeMatchOutcome::Conflict(EdgeMatchConflict::DuplicateIdentity),
            ),
        ] {
            let (prepared, _) = intercept_skill_round(600, callbacks, false).await;
            assert_eq!(prepared.physical_tool_calls.len(), 2);
            assert!(
                prepared
                    .pre_resolved_results
                    .iter()
                    .all(|result| result.call_id != "read-call")
            );
            let mut consumed = vec![false; prepared.edge_tool_round.len()];
            let matched = take_edge_output_for_tool_call_id_with_duration(
                "read-call",
                "read_file",
                &prepared.edge_tool_round,
                &mut consumed,
            );
            assert_eq!(matched.match_outcome, expected);
            if expected == EdgeMatchOutcome::Exact {
                assert_eq!(matched.output, "already executed");
            }
        }

        let calls = skill_and_sibling_calls();
        let mut state = crate::turn::agentic_loop::host::tests::make_state();
        let admission = crate::turn::agentic::tool_interception::admit_tool_calls(&calls, None);
        let turn = crate::turn::agentic_loop::host::HostTurnResult {
            accum: astra_turn_core::chat_turn_sse_dispatch::ChatTurnSseAccum {
                tool_calls: calls.clone(),
                ..Default::default()
            },
            ttft_ms: None,
            error_kind: None,
        };
        let result = crate::turn::agentic::tool_interception::try_prepare_intercepted_tool_round(
            &mut state,
            &turn,
            vec![edge("read_file")],
            &admission.admitted,
            true,
            vec![crate::turn::agentic_loop::host::RejectedToolCall::ordinary(
                calls[1].clone(),
                "rejected".into(),
            )],
        )
        .await;
        assert!(
            result.is_err(),
            "an execution receipt must not be replaced by a rejection"
        );
    }

    #[tokio::test]
    async fn client_owned_skill_callback_keeps_selection_and_custody() {
        let callback = astra_turn_core::sse_stream_host::EdgeToolExecResult {
            work_attribution: None,
            execution_completion: None,
            request_id: "skill-call".into(),
            tool: "skill".into(),
            args: json!({}),
            output: "client skill instructions".into(),
            tool_result_fields: None,
            status: "completed".into(),
            duration_ms: 1,
        };
        let (prepared, state) = intercept_skill_round(600, vec![callback], true).await;
        assert!(
            state
                .telemetry
                .all_selected_skills
                .iter()
                .any(|name| name == "fixture")
        );
        assert!(
            prepared
                .pre_resolved_results
                .iter()
                .all(|result| result.call_id != "skill-call")
        );
        assert_eq!(
            prepared.edge_tool_round[0].output,
            "client skill instructions"
        );
    }

    fn server_idx(i: usize) -> usize {
        i
    }

    #[tokio::test]
    async fn permission_timeout_uses_the_shared_foreground_background_policy() {
        let foreground = PermissionSyncContext::shared(InheritedPermissions {
            mode: PermissionMode::Prompt,
            ..Default::default()
        });
        let background = PermissionSyncContext::shared(InheritedPermissions {
            mode: PermissionMode::Prompt,
            is_background: true,
            ..Default::default()
        });

        assert_eq!(
            effective_permission_timeout(Some(&foreground)).await,
            Duration::from_secs(30)
        );
        assert_eq!(
            effective_permission_timeout(Some(&background)).await,
            Duration::from_secs(5)
        );
        assert_eq!(
            effective_permission_timeout(None).await,
            Duration::from_secs(30)
        );
    }

    #[test]
    fn tool_call_views_require_ordered_matching_provider_identity() {
        let physical = vec![
            json!({"id":"direct-1","function":{"name":"read_file","arguments":"{}"}}),
            json!({"id":"deferred-2","function":{"name":"invoke_tool","arguments":"{}"}}),
        ];
        let logical = vec![
            json!({"id":"direct-1","function":{"name":"read_file","arguments":"{}"}}),
            json!({"id":"deferred-2","function":{"name":"web_fetch","arguments":"{}"}}),
        ];
        assert!(
            HeadlessToolCallViews {
                physical: &physical,
                logical: &logical,
            }
            .validate()
            .is_ok()
        );

        let reordered = vec![logical[1].clone(), logical[0].clone()];
        assert!(
            HeadlessToolCallViews {
                physical: &physical,
                logical: &reordered,
            }
            .validate()
            .is_err()
        );
    }

    #[tokio::test]
    async fn pre_resolved_results_keep_source_tool_model_budgets() {
        const SKILL_MARKER: &str = "AUTHORING_CONTEXT_MIDDLE";
        const GENERIC_MARKER: &str = "GENERIC_RESULT_MIDDLE";

        let long_result =
            |marker: &str| format!("{}\n{marker}\n{}", "a".repeat(4_500), "z".repeat(4_500));
        let skill_content = long_result(SKILL_MARKER);
        let generic_content = long_result(GENERIC_MARKER);
        assert!(
            skill_content.chars().count()
                > astra_turn_core::tool_result_sanitize::MAX_TOOL_RESULT_CHARS
        );
        assert!(
            skill_content.chars().count()
                < astra_turn_core::tool_result_sanitize::SKILL_MODEL_RESULT_CHARS
        );

        let tool_calls = vec![
            json!({
                "id": "skill-call",
                "type": "function",
                "function": {"name": "skill", "arguments": "{}"}
            }),
            json!({
                "id": "agent-call",
                "type": "function",
                "function": {"name": "agent", "arguments": "{}"}
            }),
        ];
        let pre_resolved = vec![
            HeadlessPreResolvedToolResult::new(
                "skill-call",
                "skill",
                skill_content.clone(),
                astra_turn_core::tool_result_semantics::ToolResultStatus::Completed,
            ),
            HeadlessPreResolvedToolResult::new(
                "agent-call",
                "agent",
                generic_content,
                astra_turn_core::tool_result_semantics::ToolResultStatus::Completed,
            ),
        ];
        let edge_tool_round: Vec<astra_turn_core::sse_stream_host::EdgeToolExecResult> = Vec::new();
        let mut messages = Vec::new();
        let mut tool_results = Vec::new();
        let mut step_recorder = StepRecorder::new("test-user", "test-session", "source-budget");

        let continuation = serde_json::json!({"connection_id":"fixture-connection","model":"fixture-model","items":[{"type":"reasoning","encrypted_content":"opaque-state"}]});
        let _prepared = prepare_headless_tool_round(
            None,
            &tool_calls,
            &tool_calls,
            &edge_tool_round,
            "",
            "",
            "",
            None,
            Some(&continuation),
            &pre_resolved,
            &mut messages,
            &mut tool_results,
            &mut step_recorder,
            0,
        )
        .await;

        assert_eq!(
            messages[0][astra_core::model_wire::responses::CONTINUATION_KEY],
            continuation
        );
        assert_eq!(messages[1]["content"], skill_content);
        assert!(
            messages[1]["content"]
                .as_str()
                .is_some_and(|content| content.contains(SKILL_MARKER)),
            "skill instructions below the skill-specific budget must remain complete"
        );
        let generic_for_model = messages[2]["content"].as_str().unwrap();
        assert!(
            generic_for_model.chars().count()
                <= astra_turn_core::tool_result_sanitize::MAX_TOOL_RESULT_CHARS
        );
        assert!(
            !generic_for_model.contains(GENERIC_MARKER),
            "ordinary pre-resolved results must retain the generic model budget"
        );

        assert_eq!(messages[1]["_tool_name"], "pre_resolved");
        assert_eq!(messages[2]["_tool_name"], "pre_resolved");
        assert_eq!(tool_results[0]["name"], "pre_resolved");
        assert_eq!(tool_results[1]["name"], "pre_resolved");
    }

    #[test]
    fn foreground_shell_reads_batch_only_between_ordered_effects() {
        let calls = [
            json!({"command":"df -h /"}),
            json!({"command":"du -sh . | sort -h", "timeout":5}),
            json!({"command":"echo ok > result"}),
            json!({"command":"cat result"}),
            json!({"command":"cat result","stdin":true}),
            json!({"command":"cat result","yield_time_ms":0}),
            json!({"command":"cat result","run_in_background":true}),
            json!({"command":"unknown-program"}),
        ]
        .map(|args| json!({"function":{"name":"bash","arguments":args.to_string()}}));
        let batches = partition_tool_batches(&(0..calls.len()).collect::<Vec<_>>(), &calls);
        assert!(matches!(&batches[..], [
            ToolBatch::Concurrent(first), ToolBatch::Serial(2), ToolBatch::Concurrent(second),
            ToolBatch::Serial(4), ToolBatch::Serial(5), ToolBatch::Serial(6), ToolBatch::Serial(7)
        ] if first == &[0, 1] && second == &[3]),);
    }

    #[test]
    fn independent_observations_share_a_batch_but_task_control_is_ordered() {
        let calls = [
            ("task_output", "a"),
            ("task_output", "b"),
            ("task_stop", "a"),
            ("task_output", "a"),
            ("task_input", "b"),
        ]
        .map(|(name, task_id)| {
            json!({
                "function": {"name": name, "arguments": json!({"task_id":task_id}).to_string()}
            })
        });
        let batches = partition_tool_batches(&[0, 1, 2, 3, 4], &calls);
        assert!(
            matches!(&batches[..], [ToolBatch::Concurrent(first), ToolBatch::Serial(2),
            ToolBatch::Concurrent(last), ToolBatch::Serial(4)] if first == &[0, 1] && last == &[3])
        );
    }

    #[test]
    fn partition_batches_agent_spawn_calls_concurrently() {
        let calls = vec![
            json!({
                "id": "a1",
                "function": {
                    "name": "agent",
                    "arguments": "{\"action\":\"spawn\",\"description\":\"one\",\"prompt\":\"p1\",\"run_in_background\":true}"
                }
            }),
            json!({
                "id": "a2",
                "function": {
                    "name": "agent",
                    "arguments": "{\"action\":\"spawn\",\"description\":\"two\",\"prompt\":\"p2\",\"run_in_background\":true}"
                }
            }),
        ];

        let batches = partition_tool_batches(&[server_idx(0), server_idx(1)], &calls);
        match batches.as_slice() {
            [ToolBatch::Concurrent(items)] => assert_eq!(items.len(), 2),
            _ => panic!("agent spawn fan-out should be one concurrent batch"),
        }
    }

    #[test]
    fn partition_batches_agent_send_message_serially() {
        let calls = vec![json!({
            "id": "m1",
            "function": {
                "name": "agent",
                "arguments": "{\"action\":\"send_message\",\"to\":\"agent-1\",\"message\":{\"content\":\"hi\"}}"
            }
        })];

        let batches = partition_tool_batches(&[server_idx(0)], &calls);
        assert!(
            matches!(batches.as_slice(), [ToolBatch::Serial(_)]),
            "agent.send_message mutates mailbox ordering and must stay serial"
        );
    }

    #[test]
    fn partition_batches_work_establishment_owns_a_serial_boundary() {
        let calls = vec![
            json!({
                "id": "start",
                "function": {"name": "start_work", "arguments": "{}"}
            }),
            json!({
                "id": "read",
                "function": {"name": "read_file", "arguments": "{}"}
            }),
        ];
        let batches = partition_tool_batches_with_provider_policy_and_serial_gate(
            &[server_idx(0), server_idx(1)],
            &calls,
            |_| Some(true),
            |call| astra_turn_core::tool::args::shape::tool_call_name(call) == Some("start_work"),
        );
        assert!(matches!(
            batches.as_slice(),
            [ToolBatch::Serial(start), ToolBatch::Concurrent(reads)]
                if *start == server_idx(0) && reads == &[server_idx(1)]
        ));
    }

    #[test]
    fn partition_batches_dynamic_tools_from_the_resolved_provider_policy() {
        let calls = vec![
            json!({
                "id": "r1",
                "function": {"name": "provider__read", "arguments": "{}"}
            }),
            json!({
                "id": "r2",
                "function": {"name": "provider__read_two", "arguments": "{}"}
            }),
            json!({
                "id": "w1",
                "function": {"name": "provider__unknown", "arguments": "{}"}
            }),
        ];
        let batches = partition_tool_batches_with_provider_policy(
            &[server_idx(0), server_idx(1), server_idx(2)],
            &calls,
            |name| match name {
                "provider__read" | "provider__read_two" => Some(true),
                "provider__unknown" => Some(false),
                _ => None,
            },
        );

        match batches.as_slice() {
            [ToolBatch::Concurrent(reads), ToolBatch::Serial(write)] => {
                assert_eq!(reads, &[server_idx(0), server_idx(1)]);
                assert_eq!(*write, server_idx(2));
            }
            _ => panic!("resolved provider reads should batch before the serial unknown tool"),
        }
    }

    #[test]
    fn approval_boundary_serializes_otherwise_parallelizable_tools() {
        let calls = vec![
            json!({"id":"a","function":{"name":"provider__read","arguments":"{}"}}),
            json!({"id":"b","function":{"name":"provider__read","arguments":"{}"}}),
            json!({"id":"c","function":{"name":"provider__read","arguments":"{}"}}),
        ];
        let batches = partition_tool_batches_with_provider_policy_and_serial_gate(
            &[server_idx(0), server_idx(1), server_idx(2)],
            &calls,
            |_| Some(true),
            |call| call.get("id").and_then(Value::as_str) == Some("b"),
        );

        match batches.as_slice() {
            [
                ToolBatch::Concurrent(before),
                ToolBatch::Serial(boundary),
                ToolBatch::Concurrent(after),
            ] => {
                assert_eq!(before, &[server_idx(0)]);
                assert_eq!(*boundary, server_idx(1));
                assert_eq!(after, &[server_idx(2)]);
            }
            _ => panic!("approval-required action must own an independent serial boundary"),
        }
    }
}
