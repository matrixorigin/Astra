//! `InspectionService` — provider-fusion layer that bridges `introspect` and
//! `reflect` tools with runtime providers and authoritative snapshots.
//!
//! # Role in the Observation Plane
//!
//! [`LiveRuntimeProvider`] and [`SessionStateProvider`] abstract data
//! acquisition. `InspectionService` adds the fusion layer:
//!
//! | Method | Purpose |
//! |--------|---------|
//! | `enrich_snapshot()` | Add live alerts without rewriting canonical feedback |
//! | `local_reflect_from_snapshot()` | Local reflect text from the authoritative runtime snapshot |
//! | `build_live_metrics()` | Return a pure-data `LiveMetrics` struct |
//!
//! # Unhappy-path guarantees
//!
//! Every public method is panic-free. When underlying data is absent, methods
//! return sensible zero/default values and never call `unwrap()` or `expect()`
//! on provider results.
//!
//! # Design
//!
//! `InspectionService` does NOT own the providers — it borrows them. This keeps
//! it allocation-free on the hot path and allows the same provider instances to
//! be shared with the canonical feedback evaluator and `execution_phase`.

use astra_core::ObservationFacet;
use astra_turn_core::introspect::{
    IntrospectSnapshot, prompt_cache_fresh_input_tokens, prompt_cache_read_share_pct,
    prompt_cache_stable_prefix_tokens, turn_budget_label,
};

use super::providers::{LiveRuntimeProvider, SessionStateProvider};

// ─── InspectionService ────────────────────────────────────────────────────────

/// Fuses runtime providers into a single observation surface for tools.
pub struct InspectionService<'a> {
    live: &'a dyn LiveRuntimeProvider,
    session: &'a dyn SessionStateProvider,
}

impl<'a> InspectionService<'a> {
    pub fn new(live: &'a dyn LiveRuntimeProvider, session: &'a dyn SessionStateProvider) -> Self {
        Self { live, session }
    }
}

// ─── Live metrics struct ─────────────────────────────────────────────────────

/// Pure-data snapshot of live runtime metrics, suitable for embedding in
/// `IntrospectSnapshot` or standalone consumption.
#[derive(Debug, Clone, Default)]
pub struct LiveMetrics {
    pub token_pressure: f64,
    pub cache_hit_ratio: Option<f64>,
    pub current_error_rate: f64,
    pub turns_completed: u32,
    pub turns_remaining: u32,
    pub budget_max: u32,
    pub circuit_breaker_state: String,
    pub phase_label: &'static str,
    pub alerts: Vec<String>,
}

// ─── Snapshot enrichment ─────────────────────────────────────────────────────

impl InspectionService<'_> {
    /// Build live metrics from the runtime providers.
    pub fn build_live_metrics(&self) -> LiveMetrics {
        let mut alerts: Vec<String> = Vec::new();

        let error_rate = self.live.current_error_rate();
        if error_rate > 0.0 {
            alerts.push(format!("error_rate={:.0}%", error_rate * 100.0));
        }

        let pressure = self.live.token_pressure();
        if pressure > 0.8 {
            alerts.push(format!("high_token_pressure={:.0}%", pressure * 100.0));
        }

        let cb_state = self.session.circuit_breaker_state();
        if cb_state == "tripped" {
            alerts.push("circuit_breaker_tripped".to_string());
        }

        LiveMetrics {
            token_pressure: pressure,
            cache_hit_ratio: self.live.cache_hit_ratio(),
            current_error_rate: error_rate,
            turns_completed: 0, // filled by caller from AgenticLoopState
            turns_remaining: self.session.remaining_turns(),
            budget_max: self.session.max_turns(),
            circuit_breaker_state: cb_state.to_string(),
            phase_label: self.session.current_phase_label(),
            alerts,
        }
    }

    /// Enrich an `IntrospectSnapshot` with facts that are live by nature.
    ///
    /// Only fills fields that the providers are responsible for; structural
    /// fields (recent_rounds, volatile_pending, stall_state, tool_health,
    /// working_memory, lifecycle_summary, injection_freshness) are left
    /// untouched — those come from the raw `AgenticLoopState`.
    pub fn enrich_snapshot(&self, snapshot: &mut IntrospectSnapshot) {
        let metrics = self.build_live_metrics();
        snapshot.alerts.extend(metrics.alerts);
    }
}

// ─── Snapshot-based local reflect (for tool fallback) ────────────────────────

/// Build a local reflect text summary from an [`IntrospectSnapshot`].
///
/// This is a lightweight fallback used when the cloud `reflect` service is
/// unavailable but the caller's `source_policy` allows local data. It uses
/// the already-populated snapshot without recomputing runtime facts from a journal.
pub fn local_reflect_from_snapshot(
    snapshot: &astra_turn_core::introspect::IntrospectSnapshot,
    facet: ObservationFacet,
    limit: usize,
) -> String {
    let mut lines: Vec<String> = Vec::new();
    if snapshot.snapshot_age_turns > 0 {
        lines.push(format!(
            "snapshot_age_turns={}",
            snapshot.snapshot_age_turns
        ));
    }

    match facet {
        ObservationFacet::Session | ObservationFacet::Overview => {
            if let Some(frame) = snapshot.runtime_feedback.as_ref() {
                let pressure = frame.context.token_pressure.map_or_else(
                    || "unknown".to_string(),
                    |value| format!("{:.0}%", value * 100.0),
                );
                let cache_share = prompt_cache_read_share_pct(snapshot)
                    .map_or_else(|| "unknown".to_string(), |value| format!("{value:.0}%"));
                lines.push(format!(
                    "runtime: pressure={} prompt_cache_read_share={} prompt_cache_scope=current_runtime_snapshot",
                    pressure,
                    cache_share,
                ));
                if let Some(eligible) = prompt_cache_stable_prefix_tokens(snapshot) {
                    lines.push(format!(
                        "prompt_cache_stable_prefix_tokens={} read_over_stable_prefix={} (last request vs estimated prefix)",
                        eligible,
                        frame.cache_read_vs_eligible_ratio().map_or_else(|| "unknown".into(), |ratio| format!("{ratio:.2}")),
                    ));
                }
                if let Some(usage) = frame.run_usage {
                    lines.push(format!(
                        "prompt_tokens: input_total={} fresh={} cached_read={} cache_create={} output={}",
                        usage.total_input(),
                        prompt_cache_fresh_input_tokens(snapshot).unwrap_or_default(),
                        usage.cache_read,
                        usage.cache_creation,
                        usage.completion,
                    ));
                } else {
                    lines.push("prompt_tokens: unknown".to_string());
                }
                lines.push(format!("turns: {}", turn_budget_label(snapshot)));
                lines.push(format!("compaction: {:?}", frame.context.compaction_tier));
                lines.push(format!(
                    "execution_topology: {}",
                    frame.identity.topology.as_str()
                ));
                lines.push(format!(
                    "runtime_policy_feedback: {}",
                    frame.policy_feedback.inline_summary()
                ));
            } else {
                lines.push("runtime_feedback=not_yet_observed".to_string());
            }
            if !snapshot.alerts.is_empty() {
                lines.push(format!("alerts: {}", snapshot.alerts.join(", ")));
            }
            if let Some(state) = &snapshot.stall_state.loop_guard_state {
                lines.push(format!("loop_guard: {state}"));
            }
            if let Some(ref cb) = snapshot.circuit_breaker {
                lines.push(format!("circuit_breaker: {}", cb.state));
            }
            for decision in snapshot.semantic_cache_decisions.iter().rev().take(limit) {
                lines.push(format!(
                    "semantic_read_cache: {}={}",
                    decision.tool_name, decision.state
                ));
            }
        }

        ObservationFacet::Errors => {
            lines.push(format!(
                "tool_errors={} (execution errors and pre-dispatch rejections; not a tool ban)",
                snapshot.tool_errors.len(),
            ));
            for err in snapshot.tool_errors.iter().take(limit) {
                lines.push(format!(
                    "  {} [{}]: {}",
                    err.tool,
                    err.failure_category.as_deref().unwrap_or("unclassified"),
                    err.error_preview.as_deref().unwrap_or("(no preview)"),
                ));
            }
        }

        ObservationFacet::Stall => {
            if let Some(state) = &snapshot.stall_state.loop_guard_state {
                lines.push(format!("loop_guard: {state}"));
            }
            if let Some(ref cb) = snapshot.circuit_breaker {
                lines.push(format!(
                    "circuit_breaker: {} consecutive_failures={}",
                    cb.state, cb.consecutive_failures,
                ));
            }
        }

        ObservationFacet::Recent | ObservationFacet::Trace => {
            let available = snapshot.recent_rounds.len();
            lines.push(format!(
                "recent_rounds={available} shown={}",
                available.min(limit)
            ));
            for round in snapshot.recent_rounds.iter().rev().take(limit) {
                lines.push(format!(
                    "  round {}: {} tool_calls duration={}",
                    round.round,
                    round.tool_call_names.join(", "),
                    round
                        .duration_ms
                        .map_or_else(|| "unknown".to_string(), |ms| format!("{ms}ms")),
                ));
            }
        }

        _ => {
            lines.push(format!(
                "facet={} — local reflect from snapshot not available for this facet",
                facet.as_str(),
            ));
        }
    }

    if matches!(
        facet,
        ObservationFacet::Session | ObservationFacet::Overview | ObservationFacet::Errors
    ) && !snapshot.provider_failures.is_empty()
    {
        lines.push(astra_turn_core::introspect::render_provider_failures(
            snapshot, limit,
        ));
    }
    lines.join("\n")
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turn::agentic_loop::host::{self, AgenticLoopState};
    use crate::turn::local_provider::LocalSessionProvider;
    use astra_turn_core::introspect::{CircuitBreakerSnapshot, IntrospectSnapshot};

    fn sample_frame(
        session_turn: u32,
        completed: u32,
        remaining: u32,
    ) -> astra_turn_core::context_feedback::RuntimeFeedbackFrame {
        use astra_turn_core::context_feedback::{
            RuntimeContextFeedback, RuntimeFeedbackFrame, RuntimeFeedbackIdentity,
            RuntimeFeedbackProgress,
        };
        RuntimeFeedbackFrame {
            schema_version: RuntimeFeedbackFrame::SCHEMA_VERSION,
            identity: RuntimeFeedbackIdentity {
                session_id: "session-1".into(),
                run_id: "run-1".into(),
                agent_id: "agent-1".into(),
                model_id: "deepseek-v4-flash".into(),
                offering_id: None,
                topology: astra_services::ModelRequestTopology::ServerOnly,
                request: None,
            },
            progress: RuntimeFeedbackProgress {
                session_turn,
                agentic_round_index: completed.saturating_sub(1),
                llm_rounds_completed: completed,
                slice_round_limit: completed.saturating_add(remaining),
                slice_rounds_remaining: remaining,
                absolute_round_ceiling: None,
            },
            context: RuntimeContextFeedback {
                partial_cache_read: None,
                prompt_cache_identity: None,
                model_context_window_tokens: Some(1_000_000),
                effective_input_limit_tokens: Some(800_000),
                estimated_input_tokens: Some(42_000),
                estimated_cache_eligible_tokens: Some(88),
                token_pressure: Some(0.42),
                compaction_tier: astra_turn_core::compaction_types::CompactionTier::TrimSchemas,
            },
            request_usage: Some(
                astra_turn_core::token_accounting::TokenAccounting::from_fields(10, 88, 2, 5),
            ),
            run_usage: Some(
                astra_turn_core::token_accounting::TokenAccounting::from_fields(10, 88, 2, 5),
            ),
            was_truncated: false,
            cache_break_detected: None,
            policy_feedback: Default::default(),
        }
    }

    /// Run a closure with a freshly-constructed `InspectionService`.
    ///
    /// The closure pattern lets the provider live long enough for the
    /// `InspectionService` to borrow it, without lifetime gymnastics.
    fn with_inspection<F, R>(state: &AgenticLoopState, f: F) -> R
    where
        F: FnOnce(&InspectionService<'_>) -> R,
    {
        let provider = LocalSessionProvider::new(state);
        let svc = InspectionService::new(&provider, &provider);
        f(&svc)
    }

    #[test]
    fn build_live_metrics_zero_defaults() {
        let state = host::make_test_loop_state();
        with_inspection(&state, |svc| {
            let metrics = svc.build_live_metrics();
            assert!((metrics.token_pressure - 0.0).abs() < f64::EPSILON);
            assert_eq!(metrics.cache_hit_ratio, None);
            assert!((metrics.current_error_rate - 0.0).abs() < f64::EPSILON);
            assert_eq!(metrics.phase_label, "execution");
            assert_eq!(metrics.circuit_breaker_state, "monitoring");
            assert!(metrics.alerts.is_empty());
        });
    }

    #[test]
    fn build_live_metrics_error_rate_zero_by_default() {
        let state = host::make_test_loop_state();
        with_inspection(&state, |svc| {
            let metrics = svc.build_live_metrics();
            assert!((metrics.current_error_rate - 0.0).abs() < f64::EPSILON);
            // No alerts when error rate is zero and pressure is low.
            assert!(metrics.alerts.iter().all(|a| !a.contains("error_rate")));
        });
    }

    #[test]
    fn enrich_snapshot_does_not_fabricate_runtime_feedback() {
        let state = host::make_test_loop_state();
        with_inspection(&state, |svc| {
            let mut snapshot = IntrospectSnapshot::default();
            svc.enrich_snapshot(&mut snapshot);
            assert!(snapshot.runtime_feedback.is_none());
            assert!(snapshot.circuit_breaker.is_none());
        });
    }

    #[test]
    fn enrich_snapshot_preserves_existing_circuit_breaker() {
        let state = host::make_test_loop_state();
        with_inspection(&state, |svc| {
            let mut snapshot = IntrospectSnapshot {
                circuit_breaker: Some(CircuitBreakerSnapshot {
                    state: "custom".to_string(),
                    failure_count: 42,
                    success_count: 7,
                    consecutive_failures: 3,
                }),
                ..Default::default()
            };
            svc.enrich_snapshot(&mut snapshot);
            let cb = snapshot.circuit_breaker.unwrap();
            assert_eq!(cb.state, "custom"); // preserved
            assert_eq!(cb.failure_count, 42); // preserved
        });
    }

    #[test]
    fn local_reflect_from_snapshot_session() {
        let snapshot = IntrospectSnapshot {
            runtime_feedback: Some(sample_frame(3, 3, 7)),
            snapshot_age_turns: 2,
            alerts: vec!["test_alert".to_string()],
            circuit_breaker: Some(CircuitBreakerSnapshot {
                state: "monitoring".to_string(),
                failure_count: 0,
                success_count: 5,
                consecutive_failures: 0,
            }),
            ..Default::default()
        };
        let summary = local_reflect_from_snapshot(&snapshot, ObservationFacet::Session, 20);
        assert!(!summary.contains("tasks:"));
        assert!(summary.contains("pressure=42%"));
        assert!(summary.contains("prompt_cache_read_share=88%"));
        assert!(summary.contains("prompt_cache_scope=current_runtime_snapshot"));
        assert!(summary.contains("prompt_cache_stable_prefix_tokens=88"));
        assert!(summary.contains("read_over_stable_prefix=1.00"));
        assert!(!summary.contains("cache=88%"));
        assert!(summary.contains("snapshot_age_turns=2"));
        assert!(summary.contains("turns: current_turn=3 llm_rounds_completed=3 slice_boundary=10 slice_remaining=7 absolute_round_ceiling=none"));
        assert!(summary.contains("compaction: TrimSchemas"));
        assert!(summary.contains("execution_topology: server_only"));
        assert!(summary.contains("test_alert"));
        assert!(summary.contains("circuit_breaker: monitoring"));
    }

    #[test]
    fn absent_request_usage_is_not_a_zero_prefix_ratio() {
        let mut frame = sample_frame(3, 3, 7);
        frame.request_usage = None;
        let snapshot = IntrospectSnapshot {
            runtime_feedback: Some(frame),
            ..Default::default()
        };
        let summary = local_reflect_from_snapshot(&snapshot, ObservationFacet::Session, 20);
        assert!(
            summary.contains("read_over_stable_prefix=unknown"),
            "{summary}"
        );
    }

    #[test]
    fn snapshot_reflect_labels_rejections_and_shows_newest_rounds() {
        let snapshot = IntrospectSnapshot {
            tool_errors: vec![astra_turn_core::introspect::ToolErrorEntry {
                tool: "read_file".into(),
                signature_hint: "call".into(),
                failure_category: Some("admission_rejected".into()),
                error_preview: None,
                at_epoch: 0,
                error_message: String::new(),
                file_path: None,
                file_range: None,
                turn: 1,
                round: 1,
            }],
            recent_rounds: (1..=7)
                .map(|round| astra_turn_core::introspect::RoundSnapshotEntry {
                    round,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let errors = local_reflect_from_snapshot(&snapshot, ObservationFacet::Errors, 20);
        assert!(errors.contains("admission_rejected"));
        assert!(!errors.contains("failed executions"));
        let recent = local_reflect_from_snapshot(&snapshot, ObservationFacet::Recent, 1);
        assert!(recent.contains("round 7:"));
        assert!(!recent.contains("round 6:"));
        assert!(recent.contains("recent_rounds=7 shown=1"));
        let trace = local_reflect_from_snapshot(&snapshot, ObservationFacet::Trace, 20);
        assert!(trace.contains("recent_rounds=7 shown=7") && trace.contains("round 1:"));
    }

    #[test]
    fn local_reflect_from_snapshot_distinguishes_unknown_and_zero_cache_reads() {
        use astra_turn_core::token_accounting::TokenAccounting;

        let mut frame = sample_frame(1, 1, 9);
        for (usage, expected) in [
            (None, "unknown"),
            (Some(TokenAccounting::from_fields(0, 0, 0, 0)), "unknown"),
            (Some(TokenAccounting::from_fields(100, 0, 0, 0)), "0%"),
        ] {
            frame.request_usage = usage;
            frame.run_usage = usage;
            let snapshot = IntrospectSnapshot {
                runtime_feedback: Some(frame.clone()),
                ..Default::default()
            };
            let summary = local_reflect_from_snapshot(&snapshot, ObservationFacet::Session, 20);
            assert!(
                summary.contains(&format!("prompt_cache_read_share={expected}")),
                "{summary}"
            );
            assert!(!summary.contains("tasks:"));
        }
    }

    #[test]
    fn local_reflect_from_snapshot_preserves_exhausted_slice() {
        let snapshot = IntrospectSnapshot {
            runtime_feedback: Some(sample_frame(3, 3, 0)),
            ..Default::default()
        };

        let summary = local_reflect_from_snapshot(&snapshot, ObservationFacet::Session, 20);

        assert!(
            summary.contains("remaining=0"),
            "local reflect fallback must expose exhausted slice state: {summary}"
        );
        assert!(
            !summary.contains('∞'),
            "local reflect fallback must not infer infinity from zero: {summary}"
        );
    }

    #[test]
    fn local_reflect_from_snapshot_stall() {
        let mut snapshot = IntrospectSnapshot {
            circuit_breaker: Some(CircuitBreakerSnapshot {
                state: "tripped".to_string(),
                failure_count: 1,
                success_count: 0,
                consecutive_failures: 5,
            }),
            ..Default::default()
        };
        let summary = local_reflect_from_snapshot(&snapshot, ObservationFacet::Stall, 20);
        assert!(summary.contains("circuit_breaker: tripped"));
        assert!(summary.contains("consecutive_failures=5"));
        snapshot.circuit_breaker = None;
        snapshot.stall_state.loop_guard_state = Some("recovering".into());
        let summary = local_reflect_from_snapshot(&snapshot, ObservationFacet::Stall, 20);
        assert!(summary.contains("loop_guard: recovering"));
        assert!(!summary.contains("failures"));
    }
}
