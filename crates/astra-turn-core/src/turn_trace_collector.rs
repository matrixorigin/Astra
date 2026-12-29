//! Turn Trace Collector — centralized trace assembly and storage.
//!
//! Provides a thread-safe collector that accumulates trace data throughout
//! a turn, then finalizes it for storage in the session journal.
//!
//! # Usage
//!
//! ```ignore
//! let collector = TurnTraceCollector::new("turn-1", "session-abc");
//!
//! // During context assembly:
//! collector.record_tool_surface(&visible_tools, &per_tool_costs, tools_available, latency_ms);
//! collector.record_memory_retrieval(&query, candidates, &ranked_results, latency_ms);
//!
//! // At turn end:
//! let trace = collector.finalize();
//! journal.write_context_trace(&trace).await?;
//! ```

use std::sync::{Arc, RwLock};
use std::time::Instant;

use astra_core::sync_poison::{recover_rwlock_read, recover_rwlock_write};
use astra_turn_types::ContextWindowUsage;
use serde::Deserialize;
use serde_json::Value;

use crate::context_assembly_trace::{
    ContextAssemblyTrace, ContextAssemblyTraceBuilder, HistorySelectionTrace, MemoryRetrievalTrace,
    ModelRequestTraceIdentity, SystemPromptBreakdown, TokenBudgetTrace, ToolSurfaceTrace,
    build_memory_trace_from_entries, build_memory_trace_from_retrieval, build_tool_surface_trace,
    build_tool_surface_trace_with_deferred, server_context_window_estimate,
};

/// Thread-safe trace collector for a single turn.
///
/// Accumulates trace data from various context assembly stages and provides
/// a finalized trace for persistence.
#[derive(Debug)]
pub struct TurnTraceCollector {
    inner: Arc<RwLock<CollectorState>>,
}

#[derive(Debug)]
struct CollectorState {
    turn_id: String,
    session_id: String,
    started_at: Instant,
    request_identity: Option<ModelRequestTraceIdentity>,
    wire_context: Option<ContextWindowUsage>,
    system_prompt: Option<SystemPromptBreakdown>,
    history: Option<HistorySelectionTrace>,
    memory: Option<MemoryRetrievalTrace>,
    tools: Option<ToolSurfaceTrace>,
    token_budget: Option<TokenBudgetTrace>,
}

pub struct ToolSurfaceDeferredInput<'a> {
    pub visible_tools: &'a [String],
    pub per_tool_costs: &'a [(String, u32)],
    pub tools_available: u32,
    pub latency_ms: u64,
    pub deferred_active_tools: &'a [String],
    pub deferred_available: u32,
    pub deferred_omitted_tools: &'a [String],
}

impl TurnTraceCollector {
    /// Create a new collector for a turn.
    pub fn new(turn_id: impl Into<String>, session_id: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(RwLock::new(CollectorState {
                turn_id: turn_id.into(),
                session_id: session_id.into(),
                started_at: Instant::now(),
                request_identity: None,
                wire_context: None,
                system_prompt: None,
                history: None,
                memory: None,
                tools: None,
                token_budget: None,
            })),
        }
    }

    /// Clone with Arc sharing (cheap).
    pub fn clone_arc(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }

    pub fn set_session_id(&self, session_id: impl Into<String>) {
        let mut state = recover_rwlock_write(&self.inner);
        let session_id = session_id.into();
        if !session_id.is_empty() {
            state.session_id = session_id;
        }
    }

    pub fn set_turn_id(&self, turn_id: impl Into<String>) {
        let mut state = recover_rwlock_write(&self.inner);
        let turn_id = turn_id.into();
        if !turn_id.is_empty() {
            state.turn_id = turn_id;
        }
    }

    // ─── Recording Methods ───────────────────────────────────────────────────

    /// Bind the occupancy estimate and identity to the same server request.
    pub fn record_request_manifest(&self, manifest: Option<&Value>) {
        let mut state = recover_rwlock_write(&self.inner);
        state.request_identity = manifest
            .and_then(|trace| trace.get("request_identity"))
            .and_then(|identity| serde_json::from_value(identity.clone()).ok());
        state.wire_context = manifest.and_then(server_context_window_estimate);
    }

    pub fn record_terminal_request_context(
        &self,
        context: &astra_turn_types::TerminalRequestContext,
    ) {
        let mut state = recover_rwlock_write(&self.inner);
        state.request_identity = context.request_identity.clone();
        state.wire_context = Some(context.window);
    }

    /// Stable prompt tokens exclude volatile memory excerpts. Count only
    /// confirmed admissions and keep a server or provider total authoritative.
    pub fn record_system_prompt(&self, tokens: Option<u32>, metadata: Option<&Value>) {
        let breakdown = metadata.and_then(|value| SystemPromptBreakdown::deserialize(value).ok());
        if tokens.is_none() && breakdown.is_none() {
            return;
        }
        let mut state = recover_rwlock_write(&self.inner);
        let budget = state
            .token_budget
            .get_or_insert_with(TokenBudgetTrace::default);
        if let Some(total) = tokens.or_else(|| breakdown.as_ref().map(|sp| sp.total_tokens)) {
            budget.system_prompt_tokens = total;
        }
        if let Some(entries) = breakdown
            .as_ref()
            .and_then(SystemPromptBreakdown::admitted_memories)
        {
            budget.memory_tokens = entries
                .iter()
                .map(|entry| entry.tokens)
                .fold(0, u32::saturating_add);
        }
        if budget.usage_source == astra_turn_types::ContextWindowUsageSource::Estimated {
            budget.total_used = budget.component_total();
            if budget.max_tokens > 0 {
                budget.budget_pressure =
                    f64::from(budget.total_used) / f64::from(budget.max_tokens);
            }
        }
        if let Some(breakdown) = breakdown {
            state.system_prompt = Some(breakdown);
        }
    }

    /// Record the concrete tool surface exposed to the model.
    pub fn record_tool_surface(
        &self,
        visible_tools: &[String],
        per_tool_costs: &[(String, u32)],
        tools_available: u32,
        latency_ms: u64,
    ) {
        let trace =
            build_tool_surface_trace(tools_available, visible_tools, per_tool_costs, latency_ms);
        let mut state = recover_rwlock_write(&self.inner);
        state.tools = Some(trace);
    }

    /// Record the concrete tool surface plus deferred activation telemetry.
    pub fn record_tool_surface_with_deferred(&self, input: ToolSurfaceDeferredInput<'_>) {
        let trace = build_tool_surface_trace_with_deferred(
            input.tools_available,
            input.visible_tools,
            input.per_tool_costs,
            input.latency_ms,
            input.deferred_active_tools,
            input.deferred_available,
            input.deferred_omitted_tools,
        );
        let mut state = recover_rwlock_write(&self.inner);
        state.tools = Some(trace);
    }

    /// Replace the Edge estimate with the observed provider surface. Preparing
    /// the Edge manifest has its own latency and omissions, even after a merge.
    pub fn record_provider_tool_surface(
        &self,
        surface: &crate::chat_turn_sse_dispatch::ProviderToolSurface,
        cost: impl Fn(&str) -> u32,
    ) {
        let visible_tools = surface
            .visible_tools
            .iter()
            .map(|name| crate::context_assembly_trace::VisibleTool {
                tool_name: name.clone(),
                tokens: cost(name),
            })
            .collect::<Vec<_>>();
        let mut state = recover_rwlock_write(&self.inner);
        let tools = state.tools.get_or_insert_default();
        tools.tools_available = visible_tools.len().min(u32::MAX as usize) as u32;
        tools
            .deferred_active_tools
            .retain(|name| surface.visible_tools.contains(name));
        tools.visible_tools = visible_tools;
        if let Some(count) = surface.deferred_available {
            tools.deferred_available = count;
        }
    }

    /// Replace the observed CLI admission input. Local group ordinals are
    /// not canonical session-turn identities; no compaction is inferred.
    pub fn set_history_retained(&self, turns: &[crate::context_assembly_trace::TurnRetention]) {
        astra_core::history_work::record_serialized_value(
            astra_core::history_work::HistoryWorkSite::TurnTraceHistoryClone,
            turns,
        );
        let history = HistorySelectionTrace {
            turns_retained: turns.to_vec(),
            total_tokens: turns
                .iter()
                .fold(0u32, |total, turn| total.saturating_add(turn.tokens)),
        };
        recover_rwlock_write(&self.inner).history = Some(history);
    }

    pub fn record_memory_retrieval(
        &self,
        query: &str,
        candidates_count: u32,
        ranked_results: &[(String, f64)],
        latency_ms: u64,
    ) {
        let trace =
            build_memory_trace_from_retrieval(query, candidates_count, ranked_results, latency_ms);
        let mut state = recover_rwlock_write(&self.inner);
        state.memory = Some(trace);
    }

    /// Record the exact prompt-memory entries admitted by the runtime owner.
    pub fn record_prompt_memory_retrieval(
        &self,
        query: &str,
        outcome: astra_turn_types::MemoryRetrievalOutcome,
        entries: &[crate::context_sources::MemoryEntry],
        latency_ms: u64,
    ) {
        let trace = build_memory_trace_from_entries(query, outcome, entries, latency_ms);
        let mut state = recover_rwlock_write(&self.inner);
        state.memory = Some(trace);
    }

    /// Settle the latest physical request while keeping admission components
    /// available for diagnosis. A provider-reported zero is a measurement.
    pub fn settle_token_budget(
        &self,
        measured_tokens: Option<u64>,
        fallback_limit: u64,
        compression_triggered: bool,
    ) -> f64 {
        let mut state = recover_rwlock_write(&self.inner);
        let wire = state.wire_context;
        let budget = state
            .token_budget
            .get_or_insert_with(TokenBudgetTrace::default);
        let limit = wire.map_or(fallback_limit, |estimate| estimate.limit_tokens);
        let usage = measured_tokens
            .map(|tokens| ContextWindowUsage::provider_reported(tokens, limit))
            .or(wire)
            .unwrap_or_else(|| ContextWindowUsage::estimated(u64::from(budget.total_used), limit));
        budget.max_tokens = u32::try_from(usage.limit_tokens).unwrap_or(u32::MAX);
        budget.total_used = u32::try_from(usage.used_tokens).unwrap_or(u32::MAX);
        budget.usage_source = usage.source;
        budget.compression_triggered = compression_triggered;
        if usage.limit_tokens > 0 {
            budget.budget_pressure = usage.used_tokens as f64 / usage.limit_tokens as f64;
        }
        budget.budget_pressure
    }

    /// Record pre-estimated token breakdown from context assembly.
    ///
    /// This only sets the estimated component values
    /// (system_prompt, history, tool_schema, user_message) without overwriting
    /// actual measured values that runtime will set later.
    #[allow(clippy::too_many_arguments)]
    pub fn record_token_budget_estimate(
        &self,
        system_prompt_tokens: u32,
        history_tokens: u32,
        memory_tokens: u32,
        tool_schema_tokens: u32,
        user_message_tokens: u32,
        estimated_total: u32,
        max_tokens: u32,
        budget_pressure: f64,
    ) {
        let mut state = recover_rwlock_write(&self.inner);
        let budget = state
            .token_budget
            .get_or_insert_with(TokenBudgetTrace::default);
        budget.system_prompt_tokens = system_prompt_tokens;
        budget.history_tokens = history_tokens;
        budget.memory_tokens = memory_tokens;
        budget.tool_schema_tokens = tool_schema_tokens;
        budget.user_message_tokens = user_message_tokens;
        // A new assembly estimate supersedes an older estimate. A provider
        // measurement is authoritative and must never be downgraded here.
        if budget.usage_source == astra_turn_types::ContextWindowUsageSource::Estimated {
            budget.total_used = estimated_total;
        }
        if budget.max_tokens == 0 {
            budget.max_tokens = max_tokens;
        }
        if budget.budget_pressure == 0.0 {
            budget.budget_pressure = budget_pressure;
        }
    }

    // ─── Finalization ────────────────────────────────────────────────────────

    /// Finalize and return the complete trace.
    pub fn finalize(&self) -> ContextAssemblyTrace {
        let state = recover_rwlock_read(&self.inner);

        let mut builder = ContextAssemblyTraceBuilder::new(&state.turn_id, &state.session_id);

        if let Some(ref identity) = state.request_identity {
            builder = builder.with_request_identity(identity.clone());
        }
        if let Some(ref sp) = state.system_prompt {
            builder = builder.with_system_prompt(sp.clone());
        }
        if let Some(ref h) = state.history {
            astra_core::history_work::record_serialized_value(
                astra_core::history_work::HistoryWorkSite::TurnTraceHistoryClone,
                h,
            );
            builder = builder.with_history(h.clone());
        }
        if let Some(ref m) = state.memory {
            builder = builder.with_memory(m.clone());
        }
        if let Some(ref t) = state.tools {
            builder = builder.with_tools(t.clone());
        }
        if let Some(ref tb) = state.token_budget {
            builder = builder.with_token_budget(tb.clone());
        }

        builder.build()
    }
    /// Check if any data has been recorded.
    pub fn has_data(&self) -> bool {
        let state = recover_rwlock_read(&self.inner);
        state.system_prompt.is_some()
            || state.request_identity.is_some()
            || state.history.is_some()
            || state.memory.is_some()
            || state.tools.is_some()
            || state.token_budget.is_some()
    }

    /// Check if tool surface trace has already been recorded.
    pub fn has_tool_trace(&self) -> bool {
        recover_rwlock_read(&self.inner).tools.is_some()
    }

    /// Get elapsed time since collector creation.
    pub fn elapsed_ms(&self) -> u64 {
        let state = recover_rwlock_read(&self.inner);
        state.started_at.elapsed().as_millis() as u64
    }
}

impl Clone for TurnTraceCollector {
    fn clone(&self) -> Self {
        self.clone_arc()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn cloned_history_snapshots_are_coherent_and_session_local() {
        use crate::context_assembly_trace::TurnRetention;
        let first = super::TurnTraceCollector::new("turn-1", "session-a");
        let second = super::TurnTraceCollector::new("turn-1", "session-b");
        assert!(first.finalize().history.is_none());
        let turns = [
            TurnRetention {
                turn_index: 0,
                role: "user".into(),
                tokens: u32::MAX,
                has_tool_calls: false,
                content_preview: "session-a".into(),
            },
            TurnRetention {
                turn_index: 1,
                role: "assistant".into(),
                tokens: 1,
                has_tool_calls: false,
                content_preview: "answer-a".into(),
            },
        ];
        first.set_history_retained(&turns);
        let history = first.finalize().history.unwrap();
        assert_eq!(history.turns_retained.len(), 2);
        assert_eq!(history.total_tokens, u32::MAX);
        let writer = first.clone_arc();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                for _ in 0..32 {
                    writer.set_history_retained(&turns);
                    writer.set_history_retained(&[]);
                }
            });
            for _ in 0..32 {
                let snapshot = first.finalize();
                assert_eq!(snapshot.session_id, "session-a");
                if let Some(history) = snapshot.history {
                    let tokens = history
                        .turns_retained
                        .iter()
                        .fold(0u32, |total, item| total.saturating_add(item.tokens));
                    assert_eq!(history.total_tokens, tokens);
                }
                assert!(second.finalize().history.is_none());
            }
        });
        assert!(first.finalize().history.unwrap().turns_retained.is_empty());
        second.set_history_retained(&[]);
        assert_eq!(second.finalize().session_id, "session-b");
        assert_eq!(second.finalize().history.unwrap().total_tokens, 0);
    }

    #[test]
    fn compression_trigger_does_not_fabricate_history_observation() {
        let collector = super::TurnTraceCollector::new("turn-1", "session-1");
        collector.settle_token_budget(None, 0, true);
        let trace = collector.finalize().to_json_value();
        assert_eq!(trace["history"], serde_json::Value::Null);
        assert!(trace.get("explanations").is_none());
        assert_eq!(trace["token_budget"]["compression_triggered"], true);
    }

    use super::*;
    use crate::context_assembly_trace::{MemoryInjection, SkillInjection};
    use astra_turn_types::ContextWindowUsageSource;

    #[test]
    fn test_collector_basic_flow() {
        let collector = TurnTraceCollector::new("turn-1", "session-abc");

        // Record some data
        collector.record_tool_surface(
            &["read_file".to_string(), "str_replace".to_string()],
            &[("read_file".into(), 500), ("str_replace".into(), 500)],
            50,
            15,
        );

        collector.record_memory_retrieval(
            "how to use rust",
            10,
            &[("Use cargo build".to_string(), 0.9)],
            5,
        );

        assert!(collector.has_data());

        let trace = collector.finalize();
        assert_eq!(trace.turn_id, "turn-1");
        assert_eq!(trace.session_id, "session-abc");
        assert_eq!(trace.tools.visible_tools.len(), 2);
        assert_eq!(trace.memory.memories_selected.len(), 1);
    }

    #[test]
    fn collector_keeps_latest_request_identity_across_rounds_and_attempts() {
        let collector = TurnTraceCollector::new("turn-1", "session-abc");
        for (round, attempt) in [(0, 0), (1, 0), (1, 1)] {
            collector.record_request_manifest(Some(
                &serde_json::json!({ "request_identity": ModelRequestTraceIdentity {
                    request_id: format!("request-{round}-{attempt}"),
                    request_hash: format!("sha256:{round:02x}{attempt:02x}"),
                    round,
                    attempt,
                    provider_response_id: None,
                }}),
            ));
        }

        assert_eq!(
            collector.finalize().request_identity,
            Some(ModelRequestTraceIdentity {
                request_id: "request-1-1".to_string(),
                request_hash: "sha256:0101".to_string(),
                round: 1,
                attempt: 1,
                provider_response_id: None,
            })
        );
    }

    #[test]
    fn collector_records_deferred_activation_tool_surface_telemetry() {
        let collector = TurnTraceCollector::new("turn-1", "session-abc");

        collector.record_tool_surface_with_deferred(ToolSurfaceDeferredInput {
            visible_tools: &["tool_search".to_string(), "web_fetch".to_string()],
            per_tool_costs: &[("tool_search".into(), 90), ("web_fetch".into(), 220)],
            tools_available: 2,
            latency_ms: 11,
            deferred_active_tools: &["web_fetch".to_string()],
            deferred_available: 5,
            deferred_omitted_tools: &["github".to_string()],
        });

        let trace = collector.finalize();
        assert_eq!(
            trace.tools.deferred_active_tools,
            vec!["web_fetch".to_string()]
        );
        assert_eq!(trace.tools.deferred_available, 5);
        assert_eq!(
            trace.tools.deferred_omitted_tools,
            vec!["github".to_string()]
        );
        assert_eq!(trace.tools.surface_latency_ms, 11);

        for (reported, expected) in [(None, 5), (Some(3), 3), (Some(0), 0)] {
            collector.record_provider_tool_surface(
                &crate::chat_turn_sse_dispatch::ProviderToolSurface {
                    visible_tools: vec!["start_work".into()],
                    deferred_available: reported,
                },
                |_| 120,
            );
            let tools = collector.finalize().tools;
            assert_eq!(tools.tools_available, 1);
            assert_eq!(tools.visible_tools[0].tool_name, "start_work");
            assert_eq!(tools.visible_tools[0].tokens, 120);
            assert_eq!(tools.deferred_available, expected);
            assert!(tools.deferred_active_tools.is_empty());
            assert_eq!(tools.surface_latency_ms, 11);
            assert_eq!(tools.deferred_omitted_tools, ["github"]);
        }
    }

    #[test]
    fn test_collector_clone_shares_state() {
        let collector1 = TurnTraceCollector::new("turn-1", "session-abc");
        let collector2 = collector1.clone_arc();

        collector1.record_tool_surface(
            &["read_file".to_string()],
            &[("read_file".into(), 100)],
            10,
            5,
        );

        // Both should see the same data
        assert!(collector2.has_data());
        let trace = collector2.finalize();
        assert_eq!(trace.tools.visible_tools.len(), 1);
    }

    #[test]
    fn record_token_budget_preserves_explicit_total_when_components_are_estimates() {
        let collector = TurnTraceCollector::new("turn-0", "s1");
        // First: CLI records component estimates
        collector.record_token_budget_estimate(14_000, 5_000, 0, 3_000, 200, 22_200, 128_000, 0.17);
        // Then: runtime overwrites measured totals (with zero component fields)
        collector.settle_token_budget(Some(25_000), 128_000, true);

        let trace = collector.finalize();
        // The explicit runtime total wins; component fields are diagnostic estimates.
        assert_eq!(trace.token_budget.total_used, 25_000);
        assert_eq!(trace.token_budget.budget_pressure, 25_000.0 / 128_000.0);
        assert!(trace.token_budget.compression_triggered);
        // Component estimates preserved (runtime sent zeros)
        assert_eq!(trace.token_budget.system_prompt_tokens, 14_000);
        assert_eq!(trace.token_budget.history_tokens, 5_000);
        assert_eq!(trace.token_budget.tool_schema_tokens, 3_000);
        assert_eq!(trace.token_budget.user_message_tokens, 200);
    }

    #[test]
    fn system_prompt_measurement_reconciles_an_estimated_context_total() {
        let collector = TurnTraceCollector::new("turn-1", "session-1");
        collector.record_token_budget_estimate(0, 5_000, 0, 3_000, 200, 8_200, 100_000, 0.082);
        collector.record_system_prompt(Some(12_000), None);

        let trace = collector.finalize();
        assert_eq!(trace.token_budget.total_used, 20_200);
        assert_eq!(
            trace.token_budget.usage_source,
            astra_turn_types::ContextWindowUsageSource::Estimated
        );
    }

    #[test]
    fn context_budget_uses_server_request_and_preserves_measured_zero() {
        let collector = TurnTraceCollector::new("turn-3", "session");
        collector.record_token_budget_estimate(0, 75, 0, 2_483, 8, 2_566, 409_600, 0.01);
        collector.record_request_manifest(Some(&serde_json::json!({
            "wire": { "budget": {
                "estimated_input_tokens": 133_309,
                "effective_input_limit": 407_700
            }}
        })));
        collector.record_system_prompt(Some(5_655), None);
        let pressure = collector.settle_token_budget(None, 409_600, false);
        let budget = collector.finalize().token_budget;
        assert_eq!(budget.total_used, 133_309);
        assert_eq!(budget.max_tokens, 407_700);
        assert_eq!(budget.history_tokens, 75);
        assert_eq!(
            budget.usage_source,
            ContextWindowUsageSource::ServerEstimated
        );
        assert_eq!(pressure, 133_309.0 / 407_700.0);

        collector.settle_token_budget(Some(0), 409_600, false);
        let budget = collector.finalize().token_budget;
        assert_eq!(budget.total_used, 0);
        assert_eq!(budget.budget_pressure, 0.0);
        assert_eq!(
            budget.usage_source,
            ContextWindowUsageSource::ProviderReported
        );
    }

    #[test]
    fn token_budget_component_total_saturates() {
        let collector = TurnTraceCollector::new("turn-0", "s1");

        collector.record_token_budget_estimate(0, 1, 0, 0, 0, 1, 0, 0.0);
        collector.record_system_prompt(Some(u32::MAX), None);

        let trace = collector.finalize();
        assert_eq!(trace.token_budget.total_used, u32::MAX);
    }

    #[test]
    fn record_system_prompt_breakdown_persists_in_trace() {
        let collector = TurnTraceCollector::new("turn-0", "sess-1");
        let breakdown = SystemPromptBreakdown {
            base_persona_tokens: 8000,
            environment_tokens: 300,
            user_preferences_tokens: 100,
            skills_injected: vec![SkillInjection {
                skill_name: "review".into(),
                skill_version: Some("1.0".into()),
                tokens: 500,
                selection_reason: "user_invoked".into(),
            }],
            memory_admission_recorded: true,
            repository_memories: vec![MemoryInjection {
                excerpt_sha256: None,
                is_topic: false,
                memory_id: "m-42".into(),
                memory_type: "hybrid".into(),
                tokens: 200,
                relevance_score: 0.85,
                content_preview: "prefers concise code".into(),
            }],
            total_tokens: 9100,
            ..Default::default()
        };
        let mut metadata = serde_json::to_value(breakdown).unwrap();
        collector.record_system_prompt(None, Some(&metadata));
        let budget = collector.finalize().token_budget;
        assert_eq!(budget.memory_tokens, 200);
        assert_eq!(budget.total_used, 9300);
        collector.settle_token_budget(Some(15_000), 100_000, false);
        collector.record_system_prompt(Some(9100), Some(&metadata));
        let budget = collector.finalize().token_budget;
        assert_eq!(budget.total_used, 15_000);
        assert_eq!(budget.unattributed_tokens(), 5700);
        let trace = collector.finalize();
        let sp = &trace.system_prompt;
        assert_eq!(sp.total_tokens, 9100);
        assert_eq!(sp.base_persona_tokens, 8000);
        assert_eq!(sp.skills_injected.len(), 1);
        assert_eq!(sp.skills_injected[0].skill_name, "review");
        assert_eq!(sp.repository_memories.len(), 1);
        assert_eq!(sp.repository_memories[0].memory_id, "m-42");
        let unconfirmed = TurnTraceCollector::new("turn-1", "sess-1");
        metadata["memory_admission_recorded"] = serde_json::json!(false);
        unconfirmed.record_system_prompt(None, Some(&metadata));
        assert_eq!(unconfirmed.finalize().token_budget.memory_tokens, 0);

        metadata["memory_admission_recorded"] = serde_json::json!(true);
        metadata["repository_memories"] = serde_json::json!([]);
        collector.record_system_prompt(None, Some(&metadata));
        assert_eq!(collector.finalize().token_budget.memory_tokens, 0);
    }

    #[test]
    fn record_tool_surface_applies_per_tool_costs() {
        let collector = TurnTraceCollector::new("turn-0", "s1");
        collector.record_tool_surface(
            &["bash".into(), "grep".into()],
            &[("bash".into(), 350), ("grep".into(), 280)],
            10,
            5,
        );
        let trace = collector.finalize();
        assert_eq!(trace.tools.visible_tools[0].tool_name, "bash");
        assert_eq!(trace.tools.visible_tools[0].tokens, 350);
        assert_eq!(trace.tools.visible_tools[1].tool_name, "grep");
        assert_eq!(trace.tools.visible_tools[1].tokens, 280);
    }

    #[test]
    fn set_history_retained_populates_trace() {
        let collector = TurnTraceCollector::new("turn-0", "s1");
        let turns = vec![
            crate::context_assembly_trace::TurnRetention {
                turn_index: 0,
                role: "user".into(),
                tokens: 50,
                has_tool_calls: false,
                content_preview: String::new(),
            },
            crate::context_assembly_trace::TurnRetention {
                turn_index: 1,
                role: "assistant".into(),
                tokens: 800,
                has_tool_calls: true,
                content_preview: String::new(),
            },
        ];
        collector.set_history_retained(&turns);
        let trace = collector.finalize();
        let history = trace.history.unwrap();
        assert_eq!(history.turns_retained.len(), 2);
        assert_eq!(history.turns_retained[0].tokens, 50);
        assert_eq!(history.turns_retained[1].tokens, 800);
        assert!(history.turns_retained[1].has_tool_calls);
        assert_eq!(history.total_tokens, 850);
        collector.set_history_retained(&[]);
        let empty = collector.finalize().history.unwrap();
        assert!(empty.turns_retained.is_empty());
        assert_eq!(empty.total_tokens, 0);
    }

    #[test]
    fn set_session_id_updates_finalized_trace() {
        let collector = TurnTraceCollector::new("turn-0", "");
        collector.set_session_id("sess-1");
        let trace = collector.finalize();
        assert_eq!(trace.session_id, "sess-1");
    }
}
