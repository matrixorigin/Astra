//! Anomaly-based circuit breaker for the agentic loop.
//!
//! Design philosophy: agent runs **unlimited by default**. The circuit breaker
//! fires only when it detects stall (no progress) or regression (getting worse).
//! Well-performing agents never see any intervention.
//!
//! State machine:
//!   Closed (normal) → Open (pattern observed) → HalfOpen
//!   (observe whether the pattern changes) → stronger advisory evidence.

use std::collections::BTreeSet;

/// Anomaly signals the circuit breaker observes each round.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoundSignal {
    /// Opaque stall-equivalence signatures for this round; no raw arguments.
    pub tool_signatures: BTreeSet<crate::stall::StallSignature>,
    /// Whether this round produced a mutation (file write, shell with side effects).
    pub produced_mutation: bool,
    /// Settled read-only observations in this round, or zero when the batch
    /// cannot be classified as read-only. Signatures still describe all attempts.
    pub tool_count: usize,
}

/// Circuit breaker state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum BreakerState {
    /// Normal operation — no intervention.
    Closed,
    /// A stall/regression pattern was observed.
    Open,
    /// The observation was acknowledged; monitoring whether the pattern changes.
    HalfOpen,
}

impl BreakerState {
    /// Stable operator-facing label. These labels describe runtime behavior
    /// without exposing the electrical circuit metaphor used internally.
    #[must_use]
    pub const fn operator_label(self) -> &'static str {
        match self {
            Self::Closed => "monitoring",
            Self::Open => "tripped",
            Self::HalfOpen => "recovering",
        }
    }
}

/// Action the loop should take after consulting the circuit breaker.
///
/// Marked `#[non_exhaustive]` so future soft-intervention variants can be
/// added without breaking downstream exhaustive matches.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BreakerAction {
    /// Continue normally — no intervention needed.
    Continue,
    /// Periodic self-reflection evidence, emitted every N consecutive read-only
    /// rounds. Tools remain enabled and the model decides whether to continue.
    Introspect { consecutive_read_only: usize },
    /// A repeated behavior pattern was detected. Advisory only.
    PatternObserved,
    /// The observed behavior pattern persisted past its configured patience.
    /// Advisory only; this does not own termination authority.
    AdvisoryThresholdReached,
    /// The infrastructure round ceiling was reached.
    HardRoundLimitReached { rounds: usize, limit: usize },
}

/// Configuration for the loop circuit breaker.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BreakerConfig {
    /// Consecutive stall rounds before tripping (Closed → Open).
    pub stall_threshold: usize,
    /// Consecutive identical-signature rounds before tripping.
    pub repetition_threshold: usize,
    /// Consecutive read-only rounds (tool_count > 0, no mutation) before tripping,
    /// regardless of whether tool signatures are novel. Catches "creative but
    /// unproductive exploration" where the agent uses different grep patterns
    /// each round without ever writing.
    ///
    /// Note: this detector is progress-aware — if every round in the window
    /// introduces at least one novel tool signature not seen in prior rounds,
    /// the agent is considered to be making progress and the threshold is not
    /// applied. This prevents false positives on inherently read-only tasks
    /// like code review.
    pub read_only_stall_threshold: usize,
    /// Max number of Introspect soft-signals emitted per read-only streak
    /// (since the last mutation) before falling back to Continue. Prevents
    /// unbounded self-check prompts on genuinely long read-only sessions
    /// (e.g. large code review reading 100+ files). After this cap,
    /// `absolute_max_rounds` is the only remaining backstop.
    ///
    /// Semantics:
    /// - `0` → **unbounded** (no cap; introspect signals are emitted at every
    ///   `read_only_stall_threshold` multiple for the entire session).
    /// - `n > 0` → emit at most `n` Introspect signals per read-only streak;
    ///   once exhausted the breaker falls back to `Continue` until the next
    ///   mutation resets the counter.
    ///
    /// **Sentinel**: `0` here means **unbounded** (no cap on introspect emissions).
    ///
    /// **Note**: if this config is populated from `ToolPolicyConfig`
    /// (via the shared runtime composition), `circuit_breaker_max_introspect_emissions = 0`
    /// in the user config means "use default (3)", NOT unbounded — the
    /// `0 = unbounded` sentinel only applies directly to `BreakerConfig`.
    /// Use a very large explicit value (e.g. `1000`) in user config to
    /// approximate unbounded behavior.
    ///
    /// **Warning**: do NOT construct `BreakerConfig` directly from a raw
    /// `circuit_breaker_max_introspect_emissions` user-config value without
    /// going through `effective_circuit_breaker_max_introspect_emissions()` first,
    /// as that would turn a user's "use default" (0) into "unbounded".
    pub max_introspect_emissions: usize,
    /// Max rounds in HalfOpen before raising advisory evidence strength.
    pub half_open_patience: usize,
    /// Hard ceiling (pure infrastructure guard, prevents infinite loops from bugs).
    pub absolute_max_rounds: usize,
}

impl BreakerConfig {
    fn history_limit(&self) -> usize {
        self.stall_threshold
            .saturating_mul(3)
            .max(self.repetition_threshold)
            .max(self.read_only_stall_threshold)
            .max(1)
    }

    /// Keep breaker sensitivity independent from the inferred task profile.
    ///
    /// The `detect_prolonged_read_only_stall` detector is already progress-aware:
    /// it only trips when consecutive rounds are *both* read-only *and* stop
    /// introducing novel tool signatures.  Task profiles may affect diagnosis
    /// and guidance elsewhere, but they should not silently tighten hard
    /// circuit-breaker thresholds.
    #[must_use]
    pub fn for_task_profile(
        self,
        _profile: crate::chat_turn_heuristics::TaskExecutionProfile,
    ) -> Self {
        self
    }
}

impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            stall_threshold: 3,
            repetition_threshold: 3,
            read_only_stall_threshold: 12,
            max_introspect_emissions: 3,
            half_open_patience: 2,
            absolute_max_rounds: 1000,
        }
    }
}

/// The loop circuit breaker. Created per-turn, observes round signals,
/// and decides when to intervene.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopCircuitBreaker {
    config: BreakerConfig,
    state: BreakerState,
    /// Only the history required by the existing sliding-window detectors.
    rounds: Vec<RoundSignal>,
    total_observed: usize,
    /// Fixed at admission; recovery may tighten thresholds, never discard more history.
    history_limit: usize,
    /// How many rounds spent in HalfOpen since last trip.
    half_open_rounds: usize,
    /// Consecutive read-only rounds since last mutation (for periodic introspection).
    consecutive_read_only: usize,
    /// Number of Introspect soft-signals emitted since the last write (mutation).
    /// Resets to 0 whenever `produced_mutation` is true, giving each new
    /// read-only streak a fresh budget of self-check prompts.
    introspect_emissions_since_last_write: usize,
    /// Tool signatures observed in the trip-time tail window. Frozen at the
    /// moment of `Closed → Open` transition. HalfOpen recovery checks
    /// whether the post-observation round introduces signatures OUTSIDE this
    /// set — which is the precise question "did the agent break the pattern
    /// that got it killed?" Re-running the full window detectors during
    /// HalfOpen overweights pre-observation stale rounds and over-escalates agents
    /// that genuinely pivoted (root cause of session 3d5ded08 overkill).
    trip_tail_signatures: BTreeSet<crate::stall::StallSignature>,
    /// One-shot latch for the stronger HalfOpen advisory. This is evidence,
    /// not a transition or a lockout; repeating it on every unchanged round
    /// only creates a prompt/retry storm.
    advisory_threshold_emitted: bool,
}

impl LoopCircuitBreaker {
    /// Captured control state is not execution authority. Validate it before reuse.
    pub fn validate_continuation(&self) -> Result<(), &'static str> {
        let required = self.config.history_limit();
        if self.config.stall_threshold == 0
            || self.config.repetition_threshold == 0
            || self.history_limit < required
            || self.rounds.len() != self.total_observed.min(self.history_limit)
            || self.consecutive_read_only > self.total_observed
            || self.introspect_emissions_since_last_write > self.total_observed
            || self.half_open_rounds > self.total_observed
        {
            return Err("invalid circuit-breaker continuation");
        }
        Ok(())
    }

    pub fn new(config: BreakerConfig) -> Self {
        let history_limit = config.history_limit();
        Self {
            config,
            state: BreakerState::Closed,
            rounds: Vec::new(),
            total_observed: 0,
            history_limit,
            half_open_rounds: 0,
            consecutive_read_only: 0,
            introspect_emissions_since_last_write: 0,
            trip_tail_signatures: BTreeSet::new(),
            advisory_threshold_emitted: false,
        }
    }

    /// Create with default config.
    pub fn with_defaults() -> Self {
        Self::new(BreakerConfig::default())
    }

    /// Current state.
    pub fn state(&self) -> BreakerState {
        self.state
    }

    /// Whether the stronger HalfOpen advisory threshold has been emitted.
    pub fn advisory_threshold_emitted(&self) -> bool {
        self.advisory_threshold_emitted
    }

    /// Total behavioral rounds observed.
    pub fn rounds_completed(&self) -> usize {
        self.total_observed
    }

    /// Enforce the infrastructure ceiling against the caller's model rounds.
    pub fn enforce_round_limit(&mut self, rounds: usize) -> Option<BreakerAction> {
        if rounds < self.config.absolute_max_rounds {
            return None;
        }
        self.state = BreakerState::Open;
        Some(BreakerAction::HardRoundLimitReached {
            rounds,
            limit: self.config.absolute_max_rounds,
        })
    }

    /// Consecutive read-only rounds since the last reset point.
    pub fn consecutive_read_only(&self) -> usize {
        self.consecutive_read_only
    }

    /// Apply a harness-pause recovery action.
    ///
    /// A recovery checkpoint may optionally tighten the read-only threshold
    /// for the next streak. Invalid thresholds are rejected and return `false`.
    /// Successful recovery always resets the current read-only streak budget.
    pub fn apply_pause_recovery(&mut self, tighter_threshold: Option<usize>) -> bool {
        if let Some(tighter_threshold) = tighter_threshold {
            let current = self.config.read_only_stall_threshold;
            if tighter_threshold == 0 || tighter_threshold >= current {
                return false;
            }
            self.config.read_only_stall_threshold = tighter_threshold;
        }
        self.reset_read_only_streak();
        true
    }

    fn reset_read_only_streak(&mut self) {
        self.consecutive_read_only = 0;
        self.introspect_emissions_since_last_write = 0;
        self.advisory_threshold_emitted = false;
    }

    /// Current read-only stall threshold.
    pub fn read_only_threshold(&self) -> usize {
        self.config.read_only_stall_threshold
    }

    /// Number of Introspect soft-signals emitted since the last write (mutation).
    pub fn introspect_emissions(&self) -> usize {
        self.introspect_emissions_since_last_write
    }

    /// Record one behavioral round and get advisory evidence for the next decision.
    pub fn observe(&mut self, signal: RoundSignal) -> BreakerAction {
        // Track consecutive read-only streak for periodic introspection.
        if signal.produced_mutation || signal.tool_count == 0 {
            self.consecutive_read_only = 0;
            // Only an observed mutation resets the introspection budget;
            // a batch without confirmed reads is not evidence of progress.
            if signal.produced_mutation {
                self.introspect_emissions_since_last_write = 0;
            }
        } else {
            self.consecutive_read_only += 1;
        }

        self.rounds.push(signal);
        self.total_observed = self.total_observed.saturating_add(1);
        if self.rounds.len() > self.history_limit {
            self.rounds.drain(..self.rounds.len() - self.history_limit);
        }

        match self.state {
            BreakerState::Closed => {
                let action = self.evaluate_closed();
                if action != BreakerAction::Continue {
                    return action;
                }
                // Periodic introspection: every read_only_stall_threshold rounds
                // of consecutive read-only work, prompt self-reflection.
                // Capped by `max_introspect_emissions` to avoid unbounded
                // self-check prompts on genuinely long read-only sessions.
                let n = self.config.read_only_stall_threshold;
                let cap = self.config.max_introspect_emissions;
                let under_cap = cap == 0 || self.introspect_emissions_since_last_write < cap;
                if n > 0
                    && self.consecutive_read_only > 0
                    && self.consecutive_read_only.is_multiple_of(n)
                    && under_cap
                {
                    self.introspect_emissions_since_last_write += 1;
                    BreakerAction::Introspect {
                        consecutive_read_only: self.consecutive_read_only,
                    }
                } else {
                    BreakerAction::Continue
                }
            }
            BreakerState::HalfOpen => self.evaluate_half_open(),
            BreakerState::Open => {
                // Idempotent: if observe() is called while still Open (caller
                // hasn't called acknowledge_pattern_observation() yet), repeat the
                // PatternObserved signal rather than escalating to AdvisoryThresholdReached.
                BreakerAction::PatternObserved
            }
        }
    }

    /// Acknowledge that the caller recorded the pattern observation.
    /// Transitions Open → HalfOpen so subsequent rounds can be compared with
    /// the trip-time pattern.
    pub fn acknowledge_pattern_observation(&mut self) {
        if self.state == BreakerState::Open {
            self.state = BreakerState::HalfOpen;
            self.half_open_rounds = 0;
            self.advisory_threshold_emitted = false;
        }
    }

    fn evaluate_closed(&mut self) -> BreakerAction {
        if self.detect_repetition_stall()
            || self.detect_no_progress_stall()
            || self.detect_prolonged_read_only_stall()
        {
            self.state = BreakerState::Open;
            self.trip_tail_signatures = self.collect_trip_tail_signatures();
            self.advisory_threshold_emitted = false;
            BreakerAction::PatternObserved
        } else {
            BreakerAction::Continue
        }
    }

    /// Snapshot the union of tool signatures across the tail window that
    /// caused the trip. Used by HalfOpen to decide recovery without
    /// re-running window detectors over pre-observation stale rounds.
    fn collect_trip_tail_signatures(&self) -> BTreeSet<crate::stall::StallSignature> {
        // Use the widest detector window (read_only_stall_threshold) so we
        // capture every signature the agent was cycling through.
        let n = self
            .config
            .read_only_stall_threshold
            .max(self.config.stall_threshold)
            .max(self.config.repetition_threshold)
            .min(self.rounds.len());
        if n == 0 {
            return BTreeSet::new();
        }
        let tail = &self.rounds[self.rounds.len() - n..];
        tail.iter()
            .flat_map(|r| r.tool_signatures.iter().cloned())
            .collect()
    }

    fn evaluate_half_open(&mut self) -> BreakerAction {
        self.half_open_rounds += 1;
        let latest = &self.rounds[self.rounds.len() - 1];

        // Recovery means: the agent did something the trip-time pattern
        // could not produce. Three concrete forms:
        //   1. produced a mutation
        //   2. answered with text only (no tool calls)
        //   3. introduced a tool signature outside the trip-time stale set
        // We deliberately do NOT re-run the window detectors here — those
        // include N-1 pre-observation stale rounds and would falsely
        // condemn a single post-observation round that genuinely pivoted.
        let broke_pattern = latest.produced_mutation
            || latest.tool_signatures.is_empty()
            || latest
                .tool_signatures
                .iter()
                .any(|sig| !self.trip_tail_signatures.contains(sig));

        if broke_pattern {
            self.state = BreakerState::Closed;
            self.half_open_rounds = 0;
            self.consecutive_read_only = 0;
            self.trip_tail_signatures.clear();
            self.advisory_threshold_emitted = false;
            BreakerAction::Continue
        } else if self.half_open_rounds >= self.config.half_open_patience
            && !self.advisory_threshold_emitted
        {
            self.advisory_threshold_emitted = true;
            BreakerAction::AdvisoryThresholdReached
        } else {
            BreakerAction::Continue
        }
    }

    /// Detect N consecutive rounds with identical tool signatures.
    fn detect_repetition_stall(&self) -> bool {
        let n = self.config.repetition_threshold;
        if self.rounds.len() < n {
            return false;
        }
        let tail = &self.rounds[self.rounds.len() - n..];
        let reference = &tail[0].tool_signatures;
        // All N rounds have the same signature set and it's non-empty.
        !reference.is_empty() && tail.iter().all(|r| &r.tool_signatures == reference)
    }

    /// Detect N consecutive rounds with no mutations and no new tool patterns.
    fn detect_no_progress_stall(&self) -> bool {
        let n = self.config.stall_threshold;
        if self.rounds.len() < n {
            return false;
        }
        let tail = &self.rounds[self.rounds.len() - n..];
        // All recent rounds contain settled read-only observations.
        tail.iter()
            .all(|r| !r.produced_mutation && r.tool_count > 0)
            && self.no_new_patterns_in_tail(n)
    }

    /// Detect prolonged read-only exploration: N consecutive rounds with
    /// tool_count > 0 but no mutation.
    ///
    /// Progress-aware: if every round in the tail introduces at least one
    /// novel tool signature not seen in any prior round of the tail, the
    /// agent is making genuine progress (e.g., reading different files for
    /// code review) and this detector does NOT fire.
    fn detect_prolonged_read_only_stall(&self) -> bool {
        let n = self.config.read_only_stall_threshold;
        if n == 0 || self.rounds.len() < n {
            return false;
        }
        let tail = &self.rounds[self.rounds.len() - n..];
        // All rounds must be read-only with tool calls.
        if !tail
            .iter()
            .all(|r| !r.produced_mutation && r.tool_count > 0)
        {
            return false;
        }
        // Progress check: does each round introduce at least one novel signature?
        // If yes, the agent is making progress — don't trip.
        let mut seen: BTreeSet<&crate::stall::StallSignature> = BTreeSet::new();
        let mut all_novel = true;
        for round in tail {
            let has_novel = round.tool_signatures.iter().any(|s| !seen.contains(s));
            if !has_novel {
                all_novel = false;
                break;
            }
            seen.extend(round.tool_signatures.iter());
        }
        // If every round had novel signatures, agent is progressing — no stall.
        !all_novel
    }

    /// Check if the last N rounds introduced any new tool signature not seen
    /// in the preceding window. Uses a sliding window of 2*N rounds before
    /// the tail (not the entire history) to prevent the prior set from growing
    /// unbounded after broad exploration.
    fn no_new_patterns_in_tail(&self, n: usize) -> bool {
        let split = self.rounds.len() - n;
        // Look back at most 2*N rounds before the tail as the comparison window.
        let window_start = split.saturating_sub(n.saturating_mul(2));
        let prior_sigs: BTreeSet<&crate::stall::StallSignature> = self.rounds[window_start..split]
            .iter()
            .flat_map(|r| r.tool_signatures.iter())
            .collect();
        // If prior window is empty (very early in the session), can't determine staleness.
        if prior_sigs.is_empty() {
            return false;
        }
        let tail_sigs: BTreeSet<&crate::stall::StallSignature> = self.rounds[split..]
            .iter()
            .flat_map(|r| r.tool_signatures.iter())
            .collect();
        // If tail introduced zero new signatures vs the recent window, it's stale.
        tail_sigs.is_subset(&prior_sigs)
    }
}

impl Default for LoopCircuitBreaker {
    fn default() -> Self {
        Self::with_defaults()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chat_turn_heuristics::{TaskComplexity, TaskExecutionProfile};

    fn sig(tools: &[&str]) -> BTreeSet<crate::stall::StallSignature> {
        tools
            .iter()
            .map(|s| crate::stall::StallSignature::new(s, b""))
            .collect()
    }

    fn signal(tools: &[&str], mutation: bool) -> RoundSignal {
        RoundSignal {
            tool_signatures: sig(tools),
            produced_mutation: mutation,
            tool_count: tools.len(),
        }
    }

    // ─── Normal operation: no intervention ───────────────────────────────

    #[test]
    fn trimmed_history_preserves_detection_and_cumulative_hard_limit() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 3,
            repetition_threshold: 3,
            read_only_stall_threshold: 4,
            absolute_max_rounds: 110,
            ..Default::default()
        });
        for index in 0..100 {
            assert_eq!(
                cb.observe(signal(&[&format!("write-{index}")], true)),
                BreakerAction::Continue,
                "novel mutation at round {index}"
            );
        }
        assert_eq!(cb.rounds_completed(), 100);
        assert_eq!(cb.rounds.len(), 9);
        for _ in 0..2 {
            assert_eq!(
                cb.observe(signal(&["read"], false)),
                BreakerAction::Continue
            );
        }
        assert_eq!(
            cb.observe(signal(&["read"], false)),
            BreakerAction::PatternObserved
        );
        cb.acknowledge_pattern_observation();
        let wire = serde_json::to_value(&cb).unwrap();
        let mut restored: LoopCircuitBreaker = serde_json::from_value(wire.clone()).unwrap();
        restored.validate_continuation().unwrap();
        assert_eq!(restored.state(), BreakerState::HalfOpen);
        assert_eq!(restored.rounds_completed(), 103);
        assert_eq!(
            restored.observe(signal(&["read"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            restored.observe(signal(&["read"], false)),
            BreakerAction::AdvisoryThresholdReached
        );
        let mut latched: LoopCircuitBreaker =
            serde_json::from_value(serde_json::to_value(&restored).unwrap()).unwrap();
        latched.validate_continuation().unwrap();
        assert_eq!(
            latched.observe(signal(&["read"], false)),
            BreakerAction::Continue,
            "restoring an emitted advisory must not emit it again"
        );
        for field in ["total_observed", "history_limit"] {
            let mut invalid = wire.clone();
            invalid[field] = serde_json::json!(0);
            let invalid: LoopCircuitBreaker = serde_json::from_value(invalid).unwrap();
            assert!(invalid.validate_continuation().is_err());
        }
        assert_eq!(
            restored.observe(signal(&["write"], true)),
            BreakerAction::Continue,
        );
        assert_eq!(restored.state(), BreakerState::Closed);
        assert_eq!(
            cb.observe(signal(&["write"], true)),
            BreakerAction::Continue
        );
        assert!(cb.apply_pause_recovery(Some(2)));
        assert_eq!(cb.history_limit, 9);
        for index in 104..109 {
            assert_eq!(
                cb.observe(signal(&[&format!("write-{index}")], true)),
                BreakerAction::Continue
            );
        }
        assert_eq!(
            cb.observe(signal(&["write"], true)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.enforce_round_limit(110),
            Some(BreakerAction::HardRoundLimitReached {
                rounds: 110,
                limit: 110
            })
        );
        assert_eq!(cb.rounds_completed(), 110);
        assert_eq!(cb.rounds.len(), 9);
    }

    #[test]
    fn normal_progress_never_trips() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // 50 rounds of diverse productive work.
        for i in 0..50 {
            let action = cb.observe(signal(
                &[
                    &format!("read_file:file{i}.rs"),
                    &format!("write_file:file{i}.rs"),
                ],
                true,
            ));
            assert_eq!(action, BreakerAction::Continue);
            assert_eq!(cb.state(), BreakerState::Closed);
        }
    }

    #[test]
    fn exploration_with_eventual_mutation_does_not_trip() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // 2 exploration rounds (below threshold of 3).
        assert_eq!(
            cb.observe(signal(&["read_file:a.rs"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["grep:pattern"], false)),
            BreakerAction::Continue
        );
        // Then a productive round.
        assert_eq!(
            cb.observe(signal(&["write_file:a.rs"], true)),
            BreakerAction::Continue
        );
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    #[test]
    fn mutating_objective_keeps_read_only_stall_threshold_relaxed() {
        let profile =
            TaskExecutionProfile::from_structured_intent(true, false, TaskComplexity::Standard);
        assert!(profile.mutates_workspace);

        let cfg = BreakerConfig {
            stall_threshold: 6,
            read_only_stall_threshold: 12,
            max_introspect_emissions: 3,
            ..Default::default()
        }
        .for_task_profile(profile);

        assert_eq!(cfg.read_only_stall_threshold, 12);
        assert_eq!(cfg.max_introspect_emissions, 3);
    }

    #[test]
    fn read_only_review_keeps_wider_exploration_threshold() {
        let profile =
            TaskExecutionProfile::from_structured_intent(false, true, TaskComplexity::Standard);
        assert!(!profile.mutates_workspace);

        let cfg = BreakerConfig {
            stall_threshold: 6,
            read_only_stall_threshold: 12,
            max_introspect_emissions: 3,
            ..Default::default()
        }
        .for_task_profile(profile);

        assert_eq!(cfg.read_only_stall_threshold, 12);
        assert_eq!(cfg.max_introspect_emissions, 3);
    }

    #[test]
    fn varied_exploration_trips_at_read_only_threshold() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            read_only_stall_threshold: 6,
            stall_threshold: 100, // disable no-progress stall for this test
            ..Default::default()
        });
        // Use a small set of signatures that repeat — simulates churn (not progress).
        let patterns = ["grep:a", "grep:b", "grep:c"];
        // Rounds 1-5: continue (below threshold of 6)
        for i in 0..5 {
            assert_eq!(
                cb.observe(signal(&[patterns[i % 3]], false)),
                BreakerAction::Continue,
                "round {i} should continue"
            );
        }
        // Round 6 hits the threshold — all read-only and no novel signatures.
        assert_eq!(
            cb.observe(signal(&[patterns[5 % 3]], false)),
            BreakerAction::PatternObserved
        );
        assert_eq!(cb.state(), BreakerState::Open);
    }

    #[test]
    fn varied_exploration_with_novel_sigs_does_not_trip() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            read_only_stall_threshold: 12,
            stall_threshold: 100,
            ..Default::default()
        });
        // 15 rounds of unique read-only exploration — each round has a novel signature.
        // Progress-aware detection should NOT hard-trip. Introspect at round 12.
        for i in 0..15 {
            let action = cb.observe(signal(&[&format!("read_file:file{i}.rs")], false));
            match action {
                BreakerAction::Introspect { .. } => {} // expected at multiples of 12
                BreakerAction::Continue => {}
                other => panic!("round {i} should not hard-trip, got {other:?}"),
            }
        }
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    // ─── Repetition stall detection ─────────────────────────────────────

    #[test]
    fn repetition_stall_trips_at_threshold() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // 3 identical rounds → trip.
        assert_eq!(
            cb.observe(signal(&["read_file:same.rs"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["read_file:same.rs"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["read_file:same.rs"], false)),
            BreakerAction::PatternObserved
        );
        assert_eq!(cb.state(), BreakerState::Open);
    }

    #[test]
    fn repetition_stall_does_not_trip_below_threshold() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        assert_eq!(
            cb.observe(signal(&["read_file:same.rs"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["read_file:same.rs"], false)),
            BreakerAction::Continue
        );
        // Different tool breaks the streak.
        assert_eq!(
            cb.observe(signal(&["grep:something"], false)),
            BreakerAction::Continue
        );
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    // ─── No-progress stall detection ────────────────────────────────────

    #[test]
    fn no_progress_stall_trips_when_stale_patterns() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // First round establishes known patterns.
        assert_eq!(
            cb.observe(signal(&["read_file:a.rs"], false)),
            BreakerAction::Continue
        );
        // Rounds 2-3 repeat same pattern (below repetition_threshold of 3).
        assert_eq!(
            cb.observe(signal(&["read_file:a.rs"], false)),
            BreakerAction::Continue
        );
        // Round 3 is the 3rd consecutive identical → repetition stall trips.
        assert_eq!(
            cb.observe(signal(&["read_file:a.rs"], false)),
            BreakerAction::PatternObserved
        );
    }

    #[test]
    fn no_progress_stall_varied_but_stale_patterns() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // Establish known patterns in early rounds.
        assert_eq!(
            cb.observe(signal(&["read_file:a.rs"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["grep:pattern"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["read_file:b.rs"], false)),
            BreakerAction::Continue
        );
        // Now cycle through already-seen patterns with no mutation.
        // These are not repetition (different each round) but no new patterns.
        assert_eq!(
            cb.observe(signal(&["read_file:a.rs"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["grep:pattern"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["read_file:b.rs"], false)),
            BreakerAction::PatternObserved
        );
    }

    // ─── Recovery after observation ──────────────────────────────────────

    #[test]
    fn recovery_after_observation_returns_to_closed() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // Trip the breaker.
        cb.observe(signal(&["read_file:x"], false));
        cb.observe(signal(&["read_file:x"], false));
        cb.observe(signal(&["read_file:x"], false));
        assert_eq!(cb.state(), BreakerState::Open);

        // Pattern observation acknowledged.
        cb.acknowledge_pattern_observation();
        assert_eq!(cb.state(), BreakerState::HalfOpen);

        // Agent recovers with a mutation.
        let action = cb.observe(signal(&["write_file:x"], true));
        assert_eq!(action, BreakerAction::Continue);
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    #[test]
    fn persistent_pattern_reaches_advisory_threshold() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            half_open_patience: 2,
            ..Default::default()
        });
        // Trip.
        cb.observe(signal(&["read_file:x"], false));
        cb.observe(signal(&["read_file:x"], false));
        cb.observe(signal(&["read_file:x"], false));
        cb.acknowledge_pattern_observation();

        // Still stalling in HalfOpen.
        assert_eq!(
            cb.observe(signal(&["read_file:x"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["read_file:x"], false)),
            BreakerAction::AdvisoryThresholdReached
        );
        assert_eq!(
            cb.observe(signal(&["read_file:x"], false)),
            BreakerAction::Continue,
            "a persistent pattern gets one stronger advisory per episode, not a storm"
        );
    }

    #[test]
    fn half_open_advisory_latch_resets_after_recovery_and_new_trip() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            half_open_patience: 1,
            ..Default::default()
        });
        for _ in 0..3 {
            cb.observe(signal(&["read_file:x"], false));
        }
        cb.acknowledge_pattern_observation();
        assert_eq!(
            cb.observe(signal(&["read_file:x"], false)),
            BreakerAction::AdvisoryThresholdReached
        );
        assert_eq!(
            cb.observe(signal(&["read_file:x"], false)),
            BreakerAction::Continue
        );
        // A novel round closes the episode; a later independent trip may
        // therefore emit its own single advisory.
        assert_eq!(
            cb.observe(signal(&["write_file:x"], true)),
            BreakerAction::Continue
        );
        for _ in 0..3 {
            cb.observe(signal(&["read_file:x"], false));
        }
        cb.acknowledge_pattern_observation();
        assert_eq!(
            cb.observe(signal(&["read_file:x"], false)),
            BreakerAction::AdvisoryThresholdReached
        );
    }

    // ─── Absolute max rounds (infrastructure guard) ─────────────────────

    #[test]
    fn absolute_max_rounds_emits_typed_hard_boundary_even_if_healthy() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            absolute_max_rounds: 5,
            ..Default::default()
        });
        for i in 0..4 {
            assert_eq!(
                cb.observe(signal(&[&format!("write_file:f{i}")], true)),
                BreakerAction::Continue
            );
        }
        // The ceiling uses model rounds, independently of tool signals.
        assert_eq!(
            cb.enforce_round_limit(5),
            Some(BreakerAction::HardRoundLimitReached {
                rounds: 5,
                limit: 5,
            })
        );
    }

    // ─── Edge cases ─────────────────────────────────────────────────────

    #[test]
    fn empty_tool_calls_do_not_count_as_repetition() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        let empty = RoundSignal {
            tool_signatures: BTreeSet::new(),
            produced_mutation: false,
            tool_count: 0,
        };
        // Empty rounds should not trigger repetition (they're text-only responses).
        for _ in 0..5 {
            assert_eq!(cb.observe(empty.clone()), BreakerAction::Continue);
        }
    }

    #[test]
    fn mutation_resets_stall_window() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // 2 stale rounds.
        cb.observe(signal(&["read_file:a"], false));
        cb.observe(signal(&["read_file:a"], false));
        // Mutation breaks the pattern.
        cb.observe(signal(&["write_file:a"], true));
        // 2 more stale rounds — should not trip because window restarted.
        assert_eq!(
            cb.observe(signal(&["read_file:a"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["read_file:a"], false)),
            BreakerAction::Continue
        );
        // Only on the 3rd consecutive does it trip again.
        assert_eq!(
            cb.observe(signal(&["read_file:a"], false)),
            BreakerAction::PatternObserved
        );
    }

    #[test]
    fn half_open_recovery_with_new_pattern_not_mutation() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // Trip.
        cb.observe(signal(&["read_file:x"], false));
        cb.observe(signal(&["read_file:x"], false));
        cb.observe(signal(&["read_file:x"], false));
        cb.acknowledge_pattern_observation();

        // Agent changes pattern (different tool) but no mutation — still recovery.
        let action = cb.observe(signal(&["grep:new_pattern"], false));
        assert_eq!(action, BreakerAction::Continue);
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    // ─── Prolonged read-only stall detection ────────────────────────────

    #[test]
    fn read_only_stall_does_not_trip_below_threshold() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // 7 rounds of unique read-only exploration (below threshold, and novel sigs = progress).
        for i in 0..7 {
            assert_eq!(
                cb.observe(signal(&[&format!("grep:pattern{i}")], false)),
                BreakerAction::Continue
            );
        }
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    #[test]
    fn read_only_stall_mutation_resets_streak() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            read_only_stall_threshold: 6,
            stall_threshold: 100,
            ..Default::default()
        });
        // 4 read-only rounds with repeating patterns (churn).
        let patterns = ["grep:a", "grep:b"];
        for i in 0..4 {
            cb.observe(signal(&[patterns[i % 2]], false));
        }
        // Mutation resets the streak.
        cb.observe(signal(&["write_file:fix.rs"], true));
        // 5 more read-only rounds with repeating patterns (below threshold of 6).
        for i in 0..5 {
            assert_eq!(
                cb.observe(signal(&[patterns[i % 2]], false)),
                BreakerAction::Continue,
                "round {i} after mutation should continue"
            );
        }
        // Round 6 after mutation trips (6 consecutive read-only with no novel sigs).
        assert_eq!(
            cb.observe(signal(&[patterns[5 % 2]], false)),
            BreakerAction::PatternObserved
        );
    }

    #[test]
    fn read_only_stall_empty_rounds_do_not_count() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // Interleave read-only rounds with empty (text-only) rounds.
        for i in 0..20 {
            if i % 2 == 0 {
                cb.observe(signal(&[&format!("grep:p{i}")], false));
            } else {
                // Empty round (tool_count=0) breaks the read-only streak.
                cb.observe(RoundSignal {
                    tool_signatures: BTreeSet::new(),
                    produced_mutation: false,
                    tool_count: 0,
                });
            }
        }
        // Never trips because empty rounds break the consecutive streak.
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    #[test]
    fn read_only_stall_disabled_when_threshold_zero() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            read_only_stall_threshold: 0,
            ..Default::default()
        });
        // 50 read-only rounds — never trips because threshold is disabled.
        for i in 0..50 {
            let action = cb.observe(signal(&[&format!("grep:p{i}")], false));
            assert_eq!(action, BreakerAction::Continue);
        }
    }

    // ─── Progress-aware read_only_stall ───────────────────────────────

    /// Behavioral actions are distinct from the typed hard round boundary.
    #[test]
    fn breaker_action_variants_are_exhaustively_handled() {
        let actions = [
            BreakerAction::Continue,
            BreakerAction::Introspect {
                consecutive_read_only: 12,
            },
            BreakerAction::PatternObserved,
            BreakerAction::AdvisoryThresholdReached,
            BreakerAction::HardRoundLimitReached {
                rounds: 100,
                limit: 100,
            },
        ];
        for a in &actions {
            match a {
                BreakerAction::Continue => {}
                BreakerAction::PatternObserved => {}
                BreakerAction::Introspect { .. } => {}
                BreakerAction::AdvisoryThresholdReached => {}
                BreakerAction::HardRoundLimitReached { .. } => {}
            }
        }
    }

    /// Every 12 consecutive read-only rounds (with novel sigs = progress),
    /// emit Introspect to let the model self-reflect. Tools stay enabled.
    #[test]
    fn introspect_fires_every_12_read_only_rounds_with_progress() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 100,
            ..Default::default()
        });
        let mut introspect_rounds = vec![];
        for i in 0..36 {
            let action = cb.observe(signal(&[&format!("read_file:f{i}")], false));
            if matches!(action, BreakerAction::Introspect { .. }) {
                introspect_rounds.push(i);
            }
        }
        // Fires at round 12, 24, 36 (0-indexed: 11, 23, 35)
        assert_eq!(introspect_rounds, vec![11, 23, 35]);
        // State stays Closed — Introspect is not a trip.
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    /// Introspect does NOT fire if a mutation resets the streak.
    #[test]
    fn introspect_resets_on_mutation() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 100,
            ..Default::default()
        });
        // 10 read-only rounds
        for i in 0..10 {
            assert_eq!(
                cb.observe(signal(&[&format!("read_file:f{i}")], false)),
                BreakerAction::Continue
            );
        }
        // Mutation resets
        cb.observe(signal(&["write_file:x"], true));
        // 11 more read-only rounds — no introspect yet (only 11 since reset)
        for i in 0..11 {
            assert_eq!(
                cb.observe(signal(&[&format!("read_file:g{i}")], false)),
                BreakerAction::Continue
            );
        }
        // 12th after reset → introspect
        assert_eq!(
            cb.observe(signal(&["read_file:g11"], false)),
            BreakerAction::Introspect {
                consecutive_read_only: 12
            }
        );
    }

    #[test]
    fn introspect_reports_actual_consecutive_read_only_count() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 100,
            ..Default::default()
        });

        for i in 0..11 {
            assert_eq!(
                cb.observe(signal(&[&format!("read_file:f{i}")], false)),
                BreakerAction::Continue
            );
        }

        assert_eq!(
            cb.observe(signal(&["read_file:f11"], false)),
            BreakerAction::Introspect {
                consecutive_read_only: 12
            }
        );
    }

    #[test]
    fn half_open_recovery_resets_read_only_streak() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 100,
            repetition_threshold: 3,
            read_only_stall_threshold: 5,
            max_introspect_emissions: 3,
            half_open_patience: 2,
            absolute_max_rounds: 100,
        });

        for _ in 0..2 {
            assert_eq!(
                cb.observe(signal(&["grep:repeat"], false)),
                BreakerAction::Continue
            );
        }
        assert_eq!(
            cb.observe(signal(&["grep:repeat"], false)),
            BreakerAction::PatternObserved
        );
        cb.acknowledge_pattern_observation();

        assert_eq!(
            cb.observe(signal(&["read_file:recovered.rs"], false)),
            BreakerAction::Continue
        );
        assert_eq!(cb.state(), BreakerState::Closed);
        assert_eq!(
            cb.consecutive_read_only(),
            0,
            "recovery must reset the old read-only streak"
        );
    }

    /// Code review scenario: 12 rounds reading different files = progress.
    /// Must NEVER trip the circuit breaker.
    #[test]
    fn code_review_12_unique_reads_never_trips() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 100, // isolate read_only_stall
            ..Default::default()
        });
        // Simulate: skill, git(action=diff stat), git(action=diff full), bash(diff file1),
        // read_file(a), read_file(b), read_file(c), bash(diff file2), ...
        let tools: Vec<String> = (0..15).map(|i| format!("read_file:file{i}.rs")).collect();
        for (i, tool) in tools.iter().enumerate() {
            let action = cb.observe(signal(&[tool.as_str()], false));
            // Round 12 (index 11) gets Introspect — a self-reflection prompt, not a trip.
            let expected = if i == 11 {
                BreakerAction::Introspect {
                    consecutive_read_only: 12,
                }
            } else {
                BreakerAction::Continue
            };
            assert_eq!(
                action, expected,
                "round {i}: novel signature = progress, must not hard-trip"
            );
        }
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    /// Weak model churning: repeating same grep patterns without progress.
    /// Must trip at read_only_stall_threshold (12).
    #[test]
    fn weak_model_churn_trips_at_threshold_12() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 100, // isolate read_only_stall
            ..Default::default()
        });
        assert_eq!(cb.config.read_only_stall_threshold, 12);
        // Cycle through 3 patterns — after round 3, no novel signatures.
        let patterns = ["grep:foo", "grep:bar", "grep:baz"];
        for i in 0..11 {
            assert_eq!(
                cb.observe(signal(&[patterns[i % 3]], false)),
                BreakerAction::Continue,
                "round {i} should continue (below threshold)"
            );
        }
        // Round 12: trips
        assert_eq!(
            cb.observe(signal(&[patterns[11 % 3]], false)),
            BreakerAction::PatternObserved
        );
    }

    /// Introspect emissions are capped per turn to prevent unbounded self-check
    /// spam on genuinely long read-only sessions.
    #[test]
    fn introspect_emissions_are_capped() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 100,
            read_only_stall_threshold: 4,
            max_introspect_emissions: 2,
            ..Default::default()
        });
        let mut introspect_count = 0;
        // 20 read-only rounds with novel sigs — would fire at 4, 8, 12, 16, 20
        // but cap=2 limits to first two emissions only.
        for i in 0..20 {
            let action = cb.observe(signal(&[&format!("read_file:f{i}")], false));
            if matches!(action, BreakerAction::Introspect { .. }) {
                introspect_count += 1;
            }
        }
        assert_eq!(introspect_count, 2, "cap must limit introspect emissions");
        assert_eq!(cb.introspect_emissions(), 2);
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    /// After a mutation, the introspect emission counter resets so a subsequent
    /// read-only streak gets a fresh budget of self-check prompts.
    #[test]
    fn introspect_cap_resets_on_mutation() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 100,
            read_only_stall_threshold: 3,
            max_introspect_emissions: 1,
            ..Default::default()
        });
        // 3 read-only → 1 introspect (hits cap)
        for i in 0..3 {
            cb.observe(signal(&[&format!("read_file:a{i}")], false));
        }
        assert_eq!(cb.introspect_emissions(), 1);
        // Another 3 read-only — capped, no more introspect.
        for i in 0..3 {
            let action = cb.observe(signal(&[&format!("read_file:b{i}")], false));
            assert_eq!(action, BreakerAction::Continue);
        }
        // Mutation resets the emission budget.
        cb.observe(signal(&["write_file:x"], true));
        assert_eq!(cb.introspect_emissions(), 0);
        // Next 3 read-only rounds trigger a fresh introspect.
        for i in 0..2 {
            assert_eq!(
                cb.observe(signal(&[&format!("read_file:c{i}")], false)),
                BreakerAction::Continue
            );
        }
        assert!(matches!(
            cb.observe(signal(&["read_file:c2"], false)),
            BreakerAction::Introspect { .. }
        ));
    }

    /// max_introspect_emissions=0 disables the cap (unbounded introspection).
    #[test]
    fn introspect_cap_zero_is_unbounded() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            stall_threshold: 100,
            read_only_stall_threshold: 3,
            max_introspect_emissions: 0,
            ..Default::default()
        });
        let mut count = 0;
        for i in 0..30 {
            let action = cb.observe(signal(&[&format!("read_file:f{i}")], false));
            if matches!(action, BreakerAction::Introspect { .. }) {
                count += 1;
            }
        }
        // 30 / 3 = 10 emissions
        assert_eq!(count, 10);
    }

    /// Default threshold is 12.
    #[test]
    fn default_read_only_stall_threshold_is_12() {
        let cfg = BreakerConfig::default();
        assert_eq!(cfg.read_only_stall_threshold, 12);
    }

    /// Default introspect cap is 3.
    #[test]
    fn default_max_introspect_emissions_is_3() {
        let cfg = BreakerConfig::default();
        assert_eq!(cfg.max_introspect_emissions, 3);
    }

    // ─── HalfOpen recovery: judge the post-observation round only ─────────
    //
    // Root cause of overkill raises a strong advisory (session 3d5ded08):
    // `evaluate_half_open` re-runs the full N-round window detectors. The
    // first 1-2 post-observation rounds are drowned by N-1 stale rounds from
    // before the trip, so even a clean novel signature can't lift the
    // window's verdict. Patience expires → AdvisoryThresholdReached despite genuine recovery.
    //
    // Fix: HalfOpen judges the LATEST round against the trip-time stall
    // pattern only. Mutation, empty (text-only) round, or any signature
    // outside the trip-time stale set counts as recovery.

    /// HalfOpen with one novel signature in latest round must recover.
    /// Pre-fix bug: detect_prolonged_read_only_stall sees N-1 stale rounds
    /// and 1 novel round; the lone novel sig is a subset-failure relative to
    /// the prior window so the detector still says "stalling" → AdvisoryThresholdReached.
    #[test]
    fn half_open_recovers_when_latest_round_breaks_trip_pattern() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            read_only_stall_threshold: 6,
            stall_threshold: 100,
            half_open_patience: 2,
            ..Default::default()
        });
        // Trip via repeating 3 patterns for 6 rounds (no novel sigs after round 3).
        let stale = ["grep:a", "grep:b", "grep:c"];
        for i in 0..6 {
            cb.observe(signal(&[stale[i % 3]], false));
        }
        assert_eq!(cb.state(), BreakerState::Open);
        cb.acknowledge_pattern_observation();

        // Post-observation: a single completely novel signature.
        let action = cb.observe(signal(&["read_file:newly_focused.rs"], false));
        assert_eq!(
            action,
            BreakerAction::Continue,
            "novel sig after observation is genuine recovery, not a stall"
        );
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    /// HalfOpen with an empty (text-only) round must recover — model is
    /// trying to wrap up with prose, that's the desired behavior.
    #[test]
    fn half_open_recovers_on_empty_text_round() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            read_only_stall_threshold: 6,
            stall_threshold: 100,
            half_open_patience: 2,
            ..Default::default()
        });
        let stale = ["grep:a", "grep:b", "grep:c"];
        for i in 0..6 {
            cb.observe(signal(&[stale[i % 3]], false));
        }
        cb.acknowledge_pattern_observation();

        let empty = RoundSignal {
            tool_signatures: BTreeSet::new(),
            produced_mutation: false,
            tool_count: 0,
        };
        assert_eq!(cb.observe(empty), BreakerAction::Continue);
        assert_eq!(cb.state(), BreakerState::Closed);
    }

    #[test]
    fn half_open_keeps_detecting_repeated_unsettled_attempts() {
        let mut cb = LoopCircuitBreaker::with_defaults();
        let rejected = RoundSignal {
            tool_signatures: sig(&["write_file:denied"]),
            produced_mutation: false,
            tool_count: 0,
        };
        assert_eq!(cb.observe(rejected.clone()), BreakerAction::Continue);
        assert_eq!(cb.observe(rejected.clone()), BreakerAction::Continue);
        assert_eq!(cb.observe(rejected.clone()), BreakerAction::PatternObserved);
        cb.acknowledge_pattern_observation();
        assert_eq!(cb.observe(rejected.clone()), BreakerAction::Continue);
        assert_eq!(cb.state(), BreakerState::HalfOpen);
        assert_eq!(
            cb.observe(rejected),
            BreakerAction::AdvisoryThresholdReached
        );
        assert_eq!(cb.consecutive_read_only(), 0);
    }

    /// HalfOpen still raises a strong advisory if model keeps hitting only the trip-time
    /// stale signatures. underkill protection.
    #[test]
    fn half_open_reaches_advisory_threshold_when_latest_repeats_stale_pattern() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig {
            read_only_stall_threshold: 6,
            stall_threshold: 100,
            half_open_patience: 2,
            ..Default::default()
        });
        let stale = ["grep:a", "grep:b", "grep:c"];
        for i in 0..6 {
            cb.observe(signal(&[stale[i % 3]], false));
        }
        cb.acknowledge_pattern_observation();

        // Two more rounds that only call the same stale signatures.
        assert_eq!(
            cb.observe(signal(&["grep:a"], false)),
            BreakerAction::Continue
        );
        assert_eq!(
            cb.observe(signal(&["grep:b"], false)),
            BreakerAction::AdvisoryThresholdReached,
            "patience expired with zero novel work — must raise a strong advisory"
        );
    }

    /// Real-world scenario from session 3d5ded08: 89 rounds of mostly read-only
    /// exploration. After the breaker records an observation, the model
    /// shifts to a different file. With the bug this raises a strong advisory; post-fix it
    /// recovers. Uses default thresholds.
    #[test]
    fn session_3d5ded08_reproduction_recovers_post_fix() {
        let mut cb = LoopCircuitBreaker::new(BreakerConfig::default());
        // Simulate the trip: 12 read-only rounds cycling 4 files (no novel
        // signature after round 4 → detect_prolonged_read_only_stall trips).
        let cycle = ["read_file:a", "read_file:b", "read_file:c", "read_file:d"];
        for i in 0..12 {
            let action = cb.observe(signal(&[cycle[i % 4]], false));
            // Last round trips.
            if i == 11 {
                assert_eq!(action, BreakerAction::PatternObserved);
            }
        }
        cb.acknowledge_pattern_observation();

        // Model honors the observation by reading a genuinely new file.
        // Pre-fix: this gets eaten by the 12-round window and patience burns down.
        // Post-fix: novel sig → immediate recovery.
        assert_eq!(
            cb.observe(signal(&["read_file:e_new"], false)),
            BreakerAction::Continue,
            "genuine pivot after observation must not be killed by stale-window logic"
        );
        assert_eq!(cb.state(), BreakerState::Closed);
    }
}
