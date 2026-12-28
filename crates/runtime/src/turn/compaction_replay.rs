//! Recovery after a typed context-window rejection.
//!
//! Every retry applies the same exact-duplicate rule. The caller can use
//! authorized artifact recovery when no duplicates remain. A new provider
//! attempt requires a useful rewrite, and the current turn bounds retries.
//! Retry labels describe the attempt number. They grant no additional
//! authority to discard evidence.

use super::{CompactionEngine, PipelineOutcome, TokenBudget};
use astra_turn_core::compaction_types::CompactionKind;
use serde_json::Value;

/// Maximum number of automatic compact-and-retry cycles per turn.
///
/// After this many consecutive context-window errors *within the same turn*,
/// we stop retrying and let the error propagate with a structured
/// `InterruptionRecord`.
pub(crate) const MAX_COMPACT_RETRIES: u32 = 3;

/// Fallback context limit when model_context_limit is 0: 128K * 90%.
const DEFAULT_CONTEXT_LIMIT: u64 = 115_200;

/// Outcome of a compaction-replay attempt.
#[derive(Debug)]
pub struct CompactionReplayResult {
    /// Estimated tokens freed by the compression pipeline.
    pub tokens_freed: u64,
    /// Number of messages removed.
    pub messages_removed: usize,
    /// Per-layer descriptions for telemetry.
    pub layer_descriptions: Vec<String>,
    /// Whether the pipeline believes the budget is now satisfied.
    pub budget_likely_satisfied: bool,
    /// Full pipeline outcome (for trace/journal).
    pub pipeline_outcome: PipelineOutcome,
    /// Diagnostic label for the current retry attempt.
    pub tier: CompactionKind,
}

impl CompactionReplayResult {
    pub(crate) fn from_pipeline(outcome: PipelineOutcome, retry_count: u32) -> Self {
        Self {
            tokens_freed: outcome.total_tokens_freed,
            messages_removed: outcome
                .layer_results
                .iter()
                .map(|(_, result)| result.messages_removed)
                .sum(),
            layer_descriptions: outcome
                .layer_results
                .iter()
                .map(|(name, result)| format!("{name}: ~{} tokens", result.estimated_tokens_freed))
                .collect(),
            budget_likely_satisfied: outcome.budget_satisfied,
            pipeline_outcome: outcome,
            tier: match retry_count {
                0 | 1 => CompactionKind::RetryDefault,
                2 => CompactionKind::RetryAggressive,
                _ => CompactionKind::RetryEmergency,
            },
        }
    }
}

/// Consecutive `PreTurnSummary` cycles without forward progress before
/// escalating with a factual loop-guard advisory.
pub(crate) const PRE_TURN_SUMMARY_NO_PROGRESS_ESCALATE_THRESHOLD: u32 = 2;

/// Consecutive `PreTurnSummary` cycles without forward progress before
/// stopping the run with an explicit terminal interruption reason.
pub(crate) const PRE_TURN_SUMMARY_NO_PROGRESS_STOP_THRESHOLD: u32 = 3;

/// Consecutive `PreTurnSummary` cycles without any workspace mutation or
/// user intent before emitting an advisory escalation (never stops on its own
/// so productive read-only investigations/reviews can continue).
pub(crate) const PRE_TURN_SUMMARY_NO_MUTATION_ESCALATE_THRESHOLD: u32 = 5;

/// Convergence decision after observing a `PreTurnSummary` compaction cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionConvergenceAction {
    Continue,
    Escalate {
        no_progress_cycles: u32,
        no_mutation_cycles: u32,
    },
    Stop {
        no_progress_cycles: u32,
        no_mutation_cycles: u32,
    },
}

/// Outcome of a compaction-replay attempt.
///
/// When compaction frees tokens but the next LLM call still fails with a
/// context-window error, this indicates "insufficient compaction" — the freed
/// amount wasn't enough. Tracking this enables escalation to more aggressive
/// tiers and telemetry for diagnosing chronic context pressure.
///
/// The tracker also records consecutive `PreTurnSummary` cycles without
/// forward progress so runs cannot loop indefinitely across repeated summaries.
#[derive(Debug, Default)]
pub struct CompactionEffectivenessTracker {
    /// Tokens freed by the last compaction attempt.
    pub last_tokens_freed: u64,
    /// Whether the last compaction was followed by another context-window error.
    pub last_was_insufficient: bool,
    /// Cumulative tokens freed across all compaction attempts in this turn.
    pub cumulative_tokens_freed: u64,
    /// Number of compaction attempts in this turn.
    pub attempt_count: u32,
    /// Consecutive attempts that freed 0 tokens (pipeline ran but produced
    /// nothing) OR refused to run (preconditions failed). Reset on any
    /// attempt that freed tokens. Crosses turn boundaries within a session.
    pub consecutive_futile_attempts: u32,
    /// Consecutive `PreTurnSummary` compactions where no workspace mutation
    /// occurred and either no novel tool signatures were seen or the loop
    /// circuit breaker had already tripped.
    pub consecutive_pre_turn_summaries_without_progress: u32,
    /// Consecutive `PreTurnSummary` compactions without a workspace mutation
    /// or new user intent in the current turn.
    pub consecutive_pre_turn_summaries_without_mutation: u32,
    /// Whether a confirmed workspace mutation occurred since the last
    /// `PreTurnSummary` compaction.
    pub saw_mutation_since_last_pre_turn_summary: bool,
    /// Whether at least one previously unseen tool signature ran since the
    /// last `PreTurnSummary` compaction.
    pub saw_novel_tool_signature_since_last_pre_turn_summary: bool,
    /// Whether at least one successful executed tool call produced a new or
    /// changed result since the last `PreTurnSummary` compaction.
    pub saw_settled_result_evidence: bool,
    /// One-shot latch so the escalation advisory is emitted once per streak.
    pub pre_turn_summary_escalation_emitted: bool,
}

impl CompactionEffectivenessTracker {
    /// Restore tracker state from a heavy-checkpoint JSON blob.
    ///
    /// The checkpoint is advisory runtime state, not user content. Missing or
    /// malformed fields degrade to zero so resume can continue while preserving
    /// every field that is present and well-typed.
    pub fn from_json_lossy(value: &serde_json::Value) -> Self {
        fn u32_field(value: &serde_json::Value, key: &str) -> u32 {
            value
                .get(key)
                .and_then(|v| v.as_u64())
                .map(|n| n.min(u32::MAX as u64) as u32)
                .unwrap_or(0)
        }

        Self {
            last_tokens_freed: value
                .get("last_tokens_freed")
                .and_then(|v| v.as_u64())
                .unwrap_or(0),
            last_was_insufficient: value
                .get("last_was_insufficient")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            cumulative_tokens_freed: value
                .get("cumulative_tokens_freed")
                .and_then(|v| v.as_u64())
                .unwrap_or(0),
            attempt_count: u32_field(value, "attempt_count"),
            consecutive_futile_attempts: u32_field(value, "consecutive_futile_attempts"),
            consecutive_pre_turn_summaries_without_progress: u32_field(
                value,
                "consecutive_pre_turn_summaries_without_progress",
            ),
            consecutive_pre_turn_summaries_without_mutation: u32_field(
                value,
                "consecutive_pre_turn_summaries_without_mutation",
            ),
            saw_mutation_since_last_pre_turn_summary: false,
            saw_novel_tool_signature_since_last_pre_turn_summary: false,
            saw_settled_result_evidence: false,
            pre_turn_summary_escalation_emitted: value
                .get("pre_turn_summary_escalation_emitted")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
        }
    }

    /// Reset execution-scoped convergence counters and the advisory latch
    /// while preserving cumulative session compaction diagnostics
    /// (`last_tokens_freed`, `last_was_insufficient`, `cumulative_tokens_freed`,
    /// `attempt_count`, `consecutive_futile_attempts`).
    ///
    /// Called at session warm-start and turn boundaries so a previous run's
    /// convergence stop cannot interrupt a fresh request before its first
    /// provider call.
    pub fn reset_execution_convergence_state(&mut self) {
        self.consecutive_pre_turn_summaries_without_progress = 0;
        self.consecutive_pre_turn_summaries_without_mutation = 0;
        self.saw_mutation_since_last_pre_turn_summary = false;
        self.saw_novel_tool_signature_since_last_pre_turn_summary = false;
        self.saw_settled_result_evidence = false;
        self.pre_turn_summary_escalation_emitted = false;
    }

    /// Record a confirmed workspace mutation. Resets non-convergence streaks.
    pub fn record_mutation_progress(&mut self) {
        self.saw_mutation_since_last_pre_turn_summary = true;
        self.consecutive_pre_turn_summaries_without_progress = 0;
        self.consecutive_pre_turn_summaries_without_mutation = 0;
        self.pre_turn_summary_escalation_emitted = false;
    }

    /// Record a newly observed tool signature not previously seen in this run.
    pub fn record_novel_tool_signature(&mut self) {
        self.saw_novel_tool_signature_since_last_pre_turn_summary = true;
    }

    /// Record settled forward evidence from a successful executed tool call
    /// that produced new or changed output (including polling/paging calls that
    /// reuse a signature while returning updated results). Immediately
    /// reconciles any pending no-progress streak armed before settlement.
    pub fn record_settled_result_evidence(&mut self) {
        self.saw_settled_result_evidence = true;
        self.saw_novel_tool_signature_since_last_pre_turn_summary = true;
        self.consecutive_pre_turn_summaries_without_progress = 0;
        if self.consecutive_pre_turn_summaries_without_mutation
            < PRE_TURN_SUMMARY_NO_MUTATION_ESCALATE_THRESHOLD
        {
            self.pre_turn_summary_escalation_emitted = false;
        }
    }

    /// Record a newly applied user guidance/intent that changes the task direction.
    pub fn record_user_progress(&mut self) {
        self.consecutive_pre_turn_summaries_without_progress = 0;
        self.consecutive_pre_turn_summaries_without_mutation = 0;
        self.pre_turn_summary_escalation_emitted = false;
    }

    /// Record an accepted `PreTurnSummary` compaction cycle and evaluate
    /// whether the run is converging or stuck in a compaction loop.
    pub fn record_pre_turn_summary(
        &mut self,
        breaker_tripped: bool,
    ) -> CompactionConvergenceAction {
        if self.saw_mutation_since_last_pre_turn_summary {
            self.consecutive_pre_turn_summaries_without_progress = 0;
            self.consecutive_pre_turn_summaries_without_mutation = 0;
            self.pre_turn_summary_escalation_emitted = false;
        } else {
            self.consecutive_pre_turn_summaries_without_mutation = self
                .consecutive_pre_turn_summaries_without_mutation
                .saturating_add(1);
            let had_forward_evidence = self.saw_settled_result_evidence
                || (self.saw_novel_tool_signature_since_last_pre_turn_summary && !breaker_tripped);
            if had_forward_evidence {
                self.consecutive_pre_turn_summaries_without_progress = 0;
            } else {
                self.consecutive_pre_turn_summaries_without_progress = self
                    .consecutive_pre_turn_summaries_without_progress
                    .saturating_add(1);
            }
        }
        self.saw_mutation_since_last_pre_turn_summary = false;
        self.saw_novel_tool_signature_since_last_pre_turn_summary = false;
        self.saw_settled_result_evidence = false;
        self.convergence_action()
    }

    /// Current convergence state based on accumulated `PreTurnSummary` streaks.
    ///
    /// Only sustained stagnation (`no_progress_cycles` — repeated summaries with
    /// no novel tool signatures/mutations or a tripped breaker) can stop a run.
    /// Reaching `PRE_TURN_SUMMARY_NO_MUTATION_ESCALATE_THRESHOLD` without
    /// stagnation stays advisory (`Escalate`) so productive read-only tasks are
    /// not terminated merely because they do not write workspace files.
    #[must_use]
    pub fn convergence_action(&self) -> CompactionConvergenceAction {
        let no_progress_cycles = self.consecutive_pre_turn_summaries_without_progress;
        let no_mutation_cycles = self.consecutive_pre_turn_summaries_without_mutation;
        if no_progress_cycles >= PRE_TURN_SUMMARY_NO_PROGRESS_STOP_THRESHOLD {
            CompactionConvergenceAction::Stop {
                no_progress_cycles,
                no_mutation_cycles,
            }
        } else if no_progress_cycles >= PRE_TURN_SUMMARY_NO_PROGRESS_ESCALATE_THRESHOLD
            || no_mutation_cycles >= PRE_TURN_SUMMARY_NO_MUTATION_ESCALATE_THRESHOLD
        {
            CompactionConvergenceAction::Escalate {
                no_progress_cycles,
                no_mutation_cycles,
            }
        } else {
            CompactionConvergenceAction::Continue
        }
    }

    /// Record a compaction result.
    ///
    /// `tokens_freed == 0` is treated as a futile attempt and increments the
    /// diagnostic counter. Any positive value resets it — freed work is
    /// progress, even if the next LLM call still overflows.
    pub fn record_compaction(&mut self, tokens_freed: u64) {
        self.last_tokens_freed = tokens_freed;
        self.last_was_insufficient = false;
        self.cumulative_tokens_freed += tokens_freed;
        self.attempt_count += 1;
        if tokens_freed > 0 {
            self.consecutive_futile_attempts = 0;
        } else {
            self.consecutive_futile_attempts = self.consecutive_futile_attempts.saturating_add(1);
        }
    }

    /// Record that a compaction attempt could not make progress: either the
    /// pipeline could not rewrite protected content or it
    /// executed but freed nothing. Counts toward diagnostic history.
    pub fn record_futile(&mut self) {
        self.consecutive_futile_attempts = self.consecutive_futile_attempts.saturating_add(1);
    }

    /// Mark that the last compaction was insufficient (still got a 413).
    ///
    /// Orthogonal to the futile counter: a compaction that frees tokens but
    /// fails to clear the budget is "insufficient" (annotation) but not
    /// "futile" (diagnostic evidence). Both axes matter for telemetry.
    pub fn mark_insufficient(&mut self) {
        self.last_was_insufficient = true;
    }

    /// Build a summary for telemetry — emitted into the heavy-checkpoint
    /// `compaction_state` blob (see `agentic_loop::finalization`) and the
    /// run-lifecycle `compaction_tracker` field.
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "cumulative_tokens_freed": self.cumulative_tokens_freed,
            "attempt_count": self.attempt_count,
            "last_tokens_freed": self.last_tokens_freed,
            "last_was_insufficient": self.last_was_insufficient,
            "consecutive_futile_attempts": self.consecutive_futile_attempts,
            "consecutive_pre_turn_summaries_without_progress": self.consecutive_pre_turn_summaries_without_progress,
            "consecutive_pre_turn_summaries_without_mutation": self.consecutive_pre_turn_summaries_without_mutation,
            "pre_turn_summary_escalation_emitted": self.pre_turn_summary_escalation_emitted,
        })
    }
}

/// Test-only helper: calls `try_compact_for_retry_attempt` with retry_count=1.
#[cfg(test)]
pub(crate) fn try_compact_for_retry(
    messages: &mut Vec<Value>,
    last_measured_tokens: Option<u64>,
    model_context_limit: u64,
) -> Option<CompactionReplayResult> {
    try_compact_for_retry_attempt(messages, last_measured_tokens, model_context_limit, 1)
}

/// Run the compression pipeline on the message list after a context-window error.
///
/// Returns `None` for an empty history or if no tokens were
/// freed (compaction is futile). Returns `Some(result)` with details on success.
///
pub(crate) fn try_compact_for_retry_attempt(
    messages: &mut Vec<Value>,
    last_measured_tokens: Option<u64>,
    model_context_limit: u64,
    retry_count: u32,
) -> Option<CompactionReplayResult> {
    if messages.is_empty() {
        return None;
    }

    // Build a budget that reflects the overflow.
    //
    // Fallback estimation when `last_measured_tokens` is unknown: we must
    // account for *all* token sources the LLM will count, not just plain
    // string `content`. In particular:
    //   * tool_call arguments (often very large),
    //   * tool_result messages (array or string content),
    //   * multimodal / array-form content.
    //
    // Using `prompts::estimate_tokens` (which walks content + tool_calls and
    // adds per-message + fixed overhead) keeps this in sync with the
    // pre-request pressure estimate in `agentic_loop::lifecycle` so a
    // recovery triggered precisely by large tool_calls is not
    // silently skipped.
    let measured = last_measured_tokens
        .unwrap_or_else(|| crate::prompts::estimate_tokens(messages, 0, 0) as u64);

    let max_tokens = if model_context_limit > 0 {
        model_context_limit
    } else {
        DEFAULT_CONTEXT_LIMIT
    };

    let budget = TokenBudget {
        max_prompt_tokens: max_tokens,
        last_measured_tokens: measured.max(max_tokens.saturating_add(1)),
        current_round_index: None,
        now_secs: 0,
    };

    // Attempt numbers are diagnostic; every retry uses the same exact
    // duplicate rule and cannot escalate into dropping unique evidence.
    let pipeline = CompactionEngine::aggressive_pipeline();
    let outcome = pipeline.compress_if_needed(messages, &budget);
    if outcome.total_tokens_freed == 0 {
        return None; // Pipeline did nothing
    }

    Some(CompactionReplayResult::from_pipeline(outcome, retry_count))
}

/// A bounded rewrite either reduced history or made no progress. A future
/// request may recover with different content, authorization or model capacity.
#[derive(Debug)]
pub enum CompactionReplayOutcome {
    /// The pipeline ran and freed at least one token.
    Compacted(CompactionReplayResult),
    /// The attempt made no progress (pipeline refused to run OR freed 0
    /// tokens). Retained for diagnostics.
    Futile,
}

impl PartialEq for CompactionReplayOutcome {
    fn eq(&self, other: &Self) -> bool {
        use CompactionReplayOutcome::*;
        matches!(
            (self, other),
            (Futile, Futile) | (Compacted(_), Compacted(_))
        )
    }
}

/// Record the result of [`try_compact_for_retry_attempt`].
///
/// The caller supplies the tracker by mutable reference; this function
/// updates attempt statistics; historical failure never disables future recovery.
pub fn try_compact_for_retry_checked(
    messages: &mut Vec<Value>,
    tracker: &mut CompactionEffectivenessTracker,
    last_measured_tokens: Option<u64>,
    model_context_limit: u64,
    retry_count: u32,
) -> CompactionReplayOutcome {
    if let Some(result) = try_compact_for_retry_attempt(
        messages,
        last_measured_tokens,
        model_context_limit,
        retry_count.max(1),
    ) {
        tracker.record_compaction(result.tokens_freed);
        return CompactionReplayOutcome::Compacted(result);
    }
    tracker.record_futile();
    CompactionReplayOutcome::Futile
}

/// Build a concise summary string for the compaction event (for logs/journal).
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_messages(n: usize) -> Vec<Value> {
        let mut messages = vec![
            json!({"role":"system","content":"You are helpful."}),
            json!({"role":"user","content":"Inspect the files"}),
        ];
        for index in 0..n {
            let id = format!("call-{index}");
            messages.push(json!({"role":"assistant","tool_calls":[{
                "id":id,"type":"function","function":{"name":"read_file","arguments":"{}"}
            }]}));
            messages
                .push(json!({"role":"tool","tool_call_id":id,"content":"evidence ".repeat(500)}));
        }
        messages.push(json!({"role":"assistant","content":"done","tool_calls":[]}));
        messages
    }

    #[test]
    fn compaction_returns_none_for_few_messages() {
        let mut msgs = vec![
            json!({"role": "system", "content": "Hi"}),
            json!({"role": "user", "content": "Hello"}),
        ];
        let result = try_compact_for_retry(&mut msgs, Some(1000), 128_000);
        assert!(result.is_none());
    }

    #[test]
    fn reported_overflow_does_not_trust_stale_cached_usage() {
        let mut msgs = make_messages(3);
        // The caller has a real overflow; prior usage cannot veto recovery.
        let result = try_compact_for_retry(&mut msgs, Some(10_000), 200_000);
        assert!(result.is_some());
    }

    #[test]
    fn short_protected_overflow_retains_controls_and_reports_futility() {
        let mut messages = vec![
            json!({"role":"system","content":"Preserve constraints."}),
            json!({"role":"user","content":"Earlier investigation"}),
            json!({"role":"assistant","content":"current detail ".repeat(20_000)}),
            json!({"role":"user","content":"Current goal: preserve my files."}),
        ];
        let original = messages.clone();
        let mut tracker = CompactionEffectivenessTracker::default();
        let result =
            try_compact_for_retry_checked(&mut messages, &mut tracker, Some(100_000), 4_000, 1);
        assert_eq!(result, CompactionReplayOutcome::Futile);
        assert_eq!(messages, original);
        assert_eq!(tracker.consecutive_futile_attempts, 1);
    }

    #[test]
    fn compaction_frees_tokens_when_over_budget() {
        let mut msgs = make_messages(20); // ~40+ messages, lots of content
        let original_len = msgs.len();
        // Way over budget — measured tokens exceed limit
        let result = try_compact_for_retry(&mut msgs, Some(200_000), 100_000);
        assert!(result.is_some(), "expected compaction to run");
        let r = result.unwrap();
        assert!(r.tokens_freed > 0);
        assert!(
            msgs.len() == original_len && r.messages_removed == 0,
            "duplicate recovery preserves every invocation"
        );
    }

    #[test]
    fn compaction_replay_leaves_empty_calls_to_the_wire_owner() {
        let mut msgs = make_messages(8);
        let result = try_compact_for_retry(&mut msgs, Some(200_000), 100_000);
        assert!(result.is_some(), "expected compaction to run");
        let first_assistant = msgs
            .iter()
            .find(|msg| msg["content"] == "done")
            .expect("assistant text message");
        assert!(
            first_assistant["tool_calls"]
                .as_array()
                .is_some_and(Vec::is_empty),
            "{first_assistant:?}"
        );
    }

    #[test]
    fn compaction_frees_tokens_without_measured() {
        let mut msgs = make_messages(20);
        // No measured tokens — should estimate from content
        let result = try_compact_for_retry(&mut msgs, None, 10_000);
        // With 20 turns of 2000-char answers, content is ~40K chars = ~10K tokens,
        // which exceeds the 10K limit
        assert!(
            result.is_some(),
            "expected compaction to run with estimated tokens"
        );
    }

    #[test]
    fn later_retries_cannot_trade_unique_evidence_for_more_space() {
        let mut messages = make_messages(20);
        let unique = "verified unique evidence ".repeat(200);
        messages[3]["content"] = json!(unique);
        let first = try_compact_for_retry(&mut messages, Some(200_000), 100_000).unwrap();
        assert!(first.tokens_freed > 0);
        let retained = messages.clone();
        assert_eq!(retained[3]["content"], unique);
        for attempt in 2..=MAX_COMPACT_RETRIES {
            assert!(
                try_compact_for_retry_attempt(&mut messages, Some(200_000), 100_000, attempt)
                    .is_none()
            );
            assert_eq!(messages, retained);
        }
    }

    #[test]
    fn effectiveness_tracker_records_compaction() {
        let mut tracker = CompactionEffectivenessTracker::default();
        tracker.record_compaction(5000);
        assert_eq!(tracker.cumulative_tokens_freed, 5000);
        assert_eq!(tracker.attempt_count, 1);
        assert!(!tracker.last_was_insufficient);

        tracker.mark_insufficient();
        assert!(tracker.last_was_insufficient);
        assert_eq!(tracker.last_tokens_freed, 5000);

        tracker.record_compaction(3000);
        assert_eq!(tracker.cumulative_tokens_freed, 8000);
        assert_eq!(tracker.attempt_count, 2);
        assert!(!tracker.last_was_insufficient);
    }

    #[test]
    fn effectiveness_tracker_telemetry() {
        let mut tracker = CompactionEffectivenessTracker::default();
        tracker.record_compaction(5000);
        tracker.mark_insufficient();
        let json = tracker.to_json();
        assert_eq!(json["cumulative_tokens_freed"], 5000);
        assert_eq!(json["attempt_count"], 1);
        assert_eq!(json["last_was_insufficient"], true);
    }

    #[test]
    fn effectiveness_tracker_restores_from_checkpoint_json() {
        let tracker = CompactionEffectivenessTracker::from_json_lossy(&json!({
            "last_tokens_freed": 4000,
            "last_was_insufficient": true,
            "cumulative_tokens_freed": 15000,
            "attempt_count": 3,
            "consecutive_futile_attempts": 2,
        }));

        assert_eq!(tracker.last_tokens_freed, 4000);
        assert!(tracker.last_was_insufficient);
        assert_eq!(tracker.cumulative_tokens_freed, 15000);
        assert_eq!(tracker.attempt_count, 3);
        assert_eq!(tracker.consecutive_futile_attempts, 2);
    }

    #[test]
    fn effectiveness_tracker_clamps_malformed_checkpoint_counts() {
        let tracker = CompactionEffectivenessTracker::from_json_lossy(&json!({
            "attempt_count": u64::MAX,
            "consecutive_futile_attempts": u64::MAX,
        }));

        assert_eq!(tracker.attempt_count, u32::MAX);
        assert_eq!(tracker.consecutive_futile_attempts, u32::MAX);
    }

    #[test]
    fn fallback_estimate_counts_tool_calls_arguments() {
        // Regression: assistant messages carrying only tool_calls (no string content)
        // must contribute to the fallback token estimate. Otherwise a conversation
        // dominated by large tool-call arguments silently stays under budget and
        // compaction is skipped exactly when it is most needed.
        let big_args = "x".repeat(80_000); // ~20k tokens of arguments
        let mut msgs = vec![
            json!({"role": "system", "content": "sys"}),
            json!({"role": "user", "content": "go"}),
        ];
        // Add many assistant messages whose *only* payload is tool_calls arguments.
        for i in 0..10 {
            msgs.push(json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": format!("call_{i}"),
                    "type": "function",
                    "function": {"name": "write_file", "arguments": &big_args},
                }],
            }));
            msgs.push(json!({
                "role": "tool",
                "tool_call_id": format!("call_{i}"),
                "content": "ok",
            }));
        }

        // Model limit 100k, real cost is ~200k+ tokens from tool_calls alone.
        // Fallback (no measured_tokens) MUST detect overflow.
        assert!(crate::prompts::estimate_tokens(&msgs, 0, 0) > 100_000);
        let original = msgs.clone();
        assert!(try_compact_for_retry(&mut msgs, None, 100_000).is_none());
        assert_eq!(
            msgs, original,
            "unique call arguments cannot be deleted after overflow"
        );
    }

    #[test]
    fn cjk_overflow_preserves_unique_history_without_summary() {
        // Without measured tokens, fallback estimation must still account for
        // dense non-ASCII content well enough to detect an over-budget request.
        let cjk_content = "你好世界".repeat(2000);
        let mut msgs = vec![
            json!({"role": "system", "content": "sys"}),
            json!({"role": "user", "content": "任务"}),
            json!({"role": "assistant", "content": &cjk_content, "tool_calls": []}),
            json!({"role": "user", "content": "继续"}),
            json!({"role": "assistant", "content": &cjk_content, "tool_calls": []}),
            json!({"role": "user", "content": "完成"}),
            json!({"role": "assistant", "content": &cjk_content, "tool_calls": []}),
        ];
        assert!(crate::prompts::estimate_tokens(&msgs, 0, 0) > 15_000);
        let original = msgs.clone();
        assert!(try_compact_for_retry(&mut msgs, None, 15_000).is_none());
        assert_eq!(msgs, original);
    }

    #[test]
    fn pre_turn_summary_convergence_escalates_and_stops_without_progress() {
        let mut tracker = CompactionEffectivenessTracker::default();
        assert_eq!(
            tracker.record_pre_turn_summary(false),
            CompactionConvergenceAction::Continue
        );
        assert_eq!(
            tracker.record_pre_turn_summary(false),
            CompactionConvergenceAction::Escalate {
                no_progress_cycles: 2,
                no_mutation_cycles: 2,
            }
        );
        assert_eq!(
            tracker.record_pre_turn_summary(false),
            CompactionConvergenceAction::Stop {
                no_progress_cycles: 3,
                no_mutation_cycles: 3,
            }
        );

        // Workspace mutation resets both counters.
        tracker.record_mutation_progress();
        assert_eq!(
            tracker.convergence_action(),
            CompactionConvergenceAction::Continue
        );
        assert_eq!(
            tracker.record_pre_turn_summary(false),
            CompactionConvergenceAction::Continue
        );

        // Novel tool signatures with a healthy closed breaker keep no_progress
        // at 0. Even past the no-mutation advisory threshold (6+ cycles), a
        // productive read-only task stays advisory (`Escalate`) and never stops.
        let mut novel_tracker = CompactionEffectivenessTracker::default();
        for cycle in 1..PRE_TURN_SUMMARY_NO_MUTATION_ESCALATE_THRESHOLD {
            novel_tracker.record_novel_tool_signature();
            assert_eq!(
                novel_tracker.record_pre_turn_summary(false),
                CompactionConvergenceAction::Continue,
                "cycle {cycle}"
            );
        }
        for cycle in PRE_TURN_SUMMARY_NO_MUTATION_ESCALATE_THRESHOLD
            ..=PRE_TURN_SUMMARY_NO_MUTATION_ESCALATE_THRESHOLD + 3
        {
            novel_tracker.record_novel_tool_signature();
            assert_eq!(
                novel_tracker.record_pre_turn_summary(false),
                CompactionConvergenceAction::Escalate {
                    no_progress_cycles: 0,
                    no_mutation_cycles: cycle,
                },
                "productive read-only cycle {cycle} must stay advisory and never stop"
            );
        }

        // Once the breaker trips, novel signatures no longer excuse repeated summaries.
        let mut tripped = CompactionEffectivenessTracker::default();
        tripped.record_compaction(15_000);
        tripped.record_novel_tool_signature();
        assert_eq!(
            tripped.record_pre_turn_summary(true),
            CompactionConvergenceAction::Continue
        );
        tripped.record_novel_tool_signature();
        assert_eq!(
            tripped.record_pre_turn_summary(true),
            CompactionConvergenceAction::Escalate {
                no_progress_cycles: 2,
                no_mutation_cycles: 2,
            }
        );
        tripped.pre_turn_summary_escalation_emitted = true;
        tripped.record_novel_tool_signature();
        assert_eq!(
            tripped.record_pre_turn_summary(true),
            CompactionConvergenceAction::Stop {
                no_progress_cycles: 3,
                no_mutation_cycles: 3,
            }
        );

        // Checkpoint JSON roundtrip preserves convergence counters for same-run
        // inspection, while `reset_execution_convergence_state` clears execution
        // streaks/latch for warm-start without losing cumulative diagnostics.
        let mut restored = CompactionEffectivenessTracker::from_json_lossy(&tripped.to_json());
        assert_eq!(
            restored.consecutive_pre_turn_summaries_without_progress,
            tripped.consecutive_pre_turn_summaries_without_progress
        );
        assert_eq!(
            restored.consecutive_pre_turn_summaries_without_mutation,
            tripped.consecutive_pre_turn_summaries_without_mutation
        );
        restored.reset_execution_convergence_state();
        assert_eq!(restored.consecutive_pre_turn_summaries_without_progress, 0);
        assert_eq!(restored.consecutive_pre_turn_summaries_without_mutation, 0);
        assert!(!restored.pre_turn_summary_escalation_emitted);
        assert_eq!(
            restored.convergence_action(),
            CompactionConvergenceAction::Continue
        );
        assert_eq!(restored.cumulative_tokens_freed, 15_000);
        assert_eq!(restored.attempt_count, 1);
    }
}
