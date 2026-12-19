//! Feedback from an API response — feeds into PipelineStats for the next turn's Plan.

use serde::{Deserialize, Serialize};

pub use crate::cache_diagnostics::CacheBreakReason;
use crate::compaction_types::CompactionTier;
use crate::token_accounting::TokenAccounting;

/// Stable identity of one admitted runtime observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeFeedbackIdentity {
    pub session_id: String,
    pub run_id: String,
    pub agent_id: String,
    pub model_id: String,
    /// Admitted catalog identity. The policy/display name can be an alias
    /// shared by unrelated offerings; local observations may have no offering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offering_id: Option<String>,
    pub topology: astra_services::ModelRequestTopology,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<crate::context_assembly_trace::ModelRequestTraceIdentity>,
}

impl RuntimeFeedbackIdentity {
    #[must_use]
    pub fn is_valid(&self) -> bool {
        [
            self.session_id.as_str(),
            self.run_id.as_str(),
            self.agent_id.as_str(),
            self.model_id.as_str(),
        ]
        .into_iter()
        .all(|value| !value.trim().is_empty())
            && self.request.as_ref().is_none_or(|request| {
                !request.request_id.trim().is_empty() && !request.request_hash.trim().is_empty()
            })
    }
}

/// Unambiguous progress counters. Session turns and provider rounds are
/// deliberately separate units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeFeedbackProgress {
    pub session_turn: u32,
    pub agentic_round_index: u32,
    pub llm_rounds_completed: u32,
    pub slice_round_limit: u32,
    pub slice_rounds_remaining: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub absolute_round_ceiling: Option<u32>,
}

/// Context Pipeline capacity and pressure observed for the concrete request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuntimeContextFeedback {
    /// Content identity of the stable provider-cache prefix. Produced by the
    /// last dispatched provider receipt's system and tool-schema hashes.
    /// A pre-client plan alone leaves this unknown. Never contains prompt text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache_identity: Option<astra_turn_types::PromptCacheIdentityV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_context_window_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_input_limit_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_input_tokens: Option<u64>,
    /// Estimated tokens in the provider-visible stable system/tool prefix.
    /// This is a diagnostic denominator, not a promise that the provider
    /// caches exactly this many tokens; provider usage remains authoritative.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_cache_eligible_tokens: Option<u64>,
    /// Measured input and reads when the final physical request has no
    /// complete usage record. Never a run total or an inferred pricing split.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_cache_read: Option<astra_turn_types::PromptCacheRead>,
    /// Last physical request input over its effective limit. Fall back to
    /// the wire estimate only when provider input usage is unavailable.
    /// Values above 1.0 are meaningful pressure evidence, not invalid data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_pressure: Option<f64>,
    pub compaction_tier: CompactionTier,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimePolicySignal {
    ExplorationFamilyChurn,
    UnresolvedToolOutcomes,
    RejectedToolRequests,
    SearchFanout,
    /// Review-triggering activity; its count does not measure semantic progress.
    RoundActivity,
    /// Repeated operation identity, not evidence of unchanged results or failure.
    RepeatedOperation,
    /// The same read-only request delivered the same observable result again;
    /// this is equality-only evidence, not proof that the external state is
    /// unchanged.
    NoNewObservationEvidence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimePolicyStage {
    Observe,
    Converge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimePolicyRecommendation {
    TestExactHypothesis,
    DiagnoseToolOutcomes,
    RepairToolRequest,
    NarrowEvidenceSearch,
    ReviewTaskProgress,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuntimePolicySubject {
    Run,
    WorkItem {
        attempt_id: String,
        item_id: String,
        item_revision: i64,
        objective: String,
        expected_result: String,
    },
}

impl RuntimePolicySubject {
    #[must_use]
    pub fn is_valid(&self) -> bool {
        match self {
            Self::Run => true,
            Self::WorkItem {
                attempt_id,
                item_id,
                item_revision,
                objective,
                expected_result,
            } => {
                *item_revision > 0
                    && bounded_nonempty(attempt_id, 256)
                    && bounded_nonempty(item_id, 256)
                    && bounded_nonempty(objective, 2_000)
                    && bounded_nonempty(expected_result, 2_000)
            }
        }
    }
}

fn bounded_nonempty(value: &str, max_bytes: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max_bytes
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimePolicyFeedbackEntry {
    pub signal: RuntimePolicySignal,
    pub stage: RuntimePolicyStage,
    pub observed_at_round: u32,
    pub evidence_count: u32,
    pub recommendation: RuntimePolicyRecommendation,
}

impl RuntimePolicyFeedbackEntry {
    #[must_use]
    pub fn is_valid(&self, evaluated_at_round: u32) -> bool {
        self.evidence_count > 0 && self.observed_at_round <= evaluated_at_round
    }
}

/// Bounded current recovery facts projected from TurnGuard. This snapshot
/// carries neither advisory text nor authority to stop or restrict execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeRecoveryEvidence {
    /// All recent error pressure, including the timeout subset below.
    pub error_pressure: u32,
    pub timeout_pressure: u32,
    pub cautioned_tools: Vec<String>,
    pub timeout_dominant_tools: Vec<String>,
    /// Tool-list entries omitted across both lists because of bounds or invalid names.
    pub omitted_tools: u32,
}

impl RuntimeRecoveryEvidence {
    pub const MAX_TOOLS: usize = 8;
    pub const MAX_TOOL_NAME_BYTES: usize = 256;

    pub(crate) fn valid_tool_name(name: &str) -> bool {
        bounded_nonempty(name, Self::MAX_TOOL_NAME_BYTES) && !name.chars().any(char::is_control)
    }

    #[must_use]
    pub fn is_valid(&self) -> bool {
        let valid_tools = |tools: &[String]| {
            tools.len() <= Self::MAX_TOOLS
                && tools.iter().all(|name| Self::valid_tool_name(name))
                && tools.windows(2).all(|pair| pair[0] < pair[1])
        };
        self.timeout_pressure <= self.error_pressure
            && valid_tools(&self.cautioned_tools)
            && valid_tools(&self.timeout_dominant_tools)
            && (self.error_pressure > 0
                || !self.cautioned_tools.is_empty()
                || !self.timeout_dominant_tools.is_empty()
                || self.omitted_tools > 0)
    }
}

/// One immutable policy evaluation delivered to a concrete provider request.
/// Unknown and evaluated-without-advisory are deliberately different states.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum RuntimePolicyFeedbackSet {
    #[default]
    NotEvaluated,
    Evaluated {
        schema_version: u32,
        revision: u32,
        evaluated_at_round: u32,
        subject: RuntimePolicySubject,
        entries: Vec<RuntimePolicyFeedbackEntry>,
        #[serde(deserialize_with = "astra_turn_types::deserialize_required_option")]
        recovery: Option<Box<RuntimeRecoveryEvidence>>,
    },
}

impl RuntimePolicyFeedbackSet {
    pub const SCHEMA_VERSION: u32 = 4;
    pub const MAX_ENTRIES: usize = 4;

    #[must_use]
    pub fn is_valid(&self, llm_rounds_completed: u32) -> bool {
        match self {
            Self::NotEvaluated => true,
            Self::Evaluated {
                schema_version,
                revision,
                evaluated_at_round,
                subject,
                entries,
                recovery,
            } => {
                *schema_version == Self::SCHEMA_VERSION
                    && *revision > 0
                    && *evaluated_at_round <= llm_rounds_completed
                    && subject.is_valid()
                    && recovery
                        .as_deref()
                        .is_none_or(RuntimeRecoveryEvidence::is_valid)
                    && entries.len() <= Self::MAX_ENTRIES
                    && entries
                        .iter()
                        .all(|entry| entry.is_valid(*evaluated_at_round))
                    && entries.iter().enumerate().all(|(index, entry)| {
                        entries[..index]
                            .iter()
                            .all(|prior| prior.signal != entry.signal)
                    })
            }
        }
    }

    #[must_use]
    pub fn inline_summary(&self) -> String {
        match self {
            Self::NotEvaluated => "not_evaluated".to_string(),
            Self::Evaluated {
                subject,
                entries,
                recovery,
                ..
            } => {
                let mut summaries = entries
                    .iter()
                    .map(|entry| format!("{:?}/{:?}", entry.signal, entry.stage))
                    .collect::<Vec<_>>();
                if let Some(recovery) = recovery {
                    summaries.push(format!(
                        "recovery(errors={},timeouts={},cautioned={},timeout_tools={},omitted={})",
                        recovery.error_pressure,
                        recovery.timeout_pressure,
                        recovery.cautioned_tools.len(),
                        recovery.timeout_dominant_tools.len(),
                        recovery.omitted_tools,
                    ));
                }
                format!(
                    "{}:{}",
                    policy_subject_label(subject),
                    if summaries.is_empty() {
                        "none".into()
                    } else {
                        summaries.join(",")
                    }
                )
            }
        }
    }
}

fn policy_subject_label(subject: &RuntimePolicySubject) -> String {
    match subject {
        RuntimePolicySubject::Run => "run".to_string(),
        RuntimePolicySubject::WorkItem {
            item_id,
            item_revision,
            ..
        } => format!("work_item={item_id}@{item_revision}"),
    }
}

/// Canonical post-ingest fact frame shared by Context Pipeline feedback,
/// durable observation, introspection, and future Desktop projections.
///
/// The frame contains no prompt text, tool payload, or policy command. It is a
/// bounded O(1) description of one successfully ingested provider round.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuntimeFeedbackFrame {
    pub schema_version: u32,
    pub identity: RuntimeFeedbackIdentity,
    pub progress: RuntimeFeedbackProgress,
    pub context: RuntimeContextFeedback,
    /// Provider usage for this concrete request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_usage: Option<TokenAccounting>,
    /// Provider usage accumulated by this run after ingesting the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_usage: Option<TokenAccounting>,
    pub was_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_break_detected: Option<CacheBreakReason>,
    pub policy_feedback: RuntimePolicyFeedbackSet,
}

impl RuntimeFeedbackFrame {
    pub const SCHEMA_VERSION: u32 = 4;

    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.schema_version == Self::SCHEMA_VERSION
            && self.identity.is_valid()
            && self.progress.slice_round_limit > 0
            && self.progress.slice_rounds_remaining <= self.progress.slice_round_limit
            && self
                .progress
                .absolute_round_ceiling
                .is_none_or(|value| value > 0)
            && self
                .context
                .token_pressure
                .is_none_or(|value| value.is_finite() && value >= 0.0)
            && self
                .context
                .model_context_window_tokens
                .is_none_or(|value| value > 0)
            && self
                .context
                .effective_input_limit_tokens
                .is_none_or(|value| value > 0)
            && self
                .context
                .prompt_cache_identity
                .as_ref()
                .is_none_or(astra_turn_types::PromptCacheIdentityV1::is_valid)
            && self.context.partial_cache_read.is_none_or(|partial| {
                self.request_usage.is_none() && partial.cache_read_tokens <= partial.input_tokens
            })
            && self
                .request_usage
                .zip(self.run_usage)
                .is_none_or(|(request, run)| {
                    run.prompt >= request.prompt
                        && run.cache_read >= request.cache_read
                        && run.cache_creation >= request.cache_creation
                        && run.completion >= request.completion
                })
            && self
                .policy_feedback
                .is_valid(self.progress.llm_rounds_completed)
    }

    #[must_use]
    pub fn request_cache_read(&self) -> Option<astra_turn_types::PromptCacheRead> {
        match (self.request_usage, self.context.partial_cache_read) {
            (Some(usage), None) => astra_turn_types::PromptCacheRead::new(
                usage
                    .prompt
                    .checked_add(usage.cache_read)?
                    .checked_add(usage.cache_creation)?,
                usage.cache_read,
            ),
            (None, Some(partial)) => astra_turn_types::PromptCacheRead::new(
                partial.input_tokens,
                partial.cache_read_tokens,
            ),
            _ => None,
        }
    }

    #[must_use]
    pub fn cache_hit_ratio(&self) -> Option<f64> {
        self.request_cache_read()?.ratio()
    }

    /// Compare provider-reported cache reads with the estimated stable prefix.
    /// The value may exceed `1.0` when a provider also caches conversation
    /// history, so callers must not present it as a hit percentage.
    #[must_use]
    pub fn cache_read_vs_eligible_ratio(&self) -> Option<f64> {
        let eligible = self.context.estimated_cache_eligible_tokens?;
        let cache_read = self.request_cache_read()?.cache_read_tokens;
        if eligible == 0 {
            return None;
        }
        Some(cache_read as f64 / eligible as f64)
    }

    pub fn attribute_cache_break(&mut self, reason: CacheBreakReason) {
        self.cache_break_detected = Some(reason);
    }

    /// Whether the authoritative runtime still carries a *converged*
    /// unresolved tool fact at this boundary.
    ///
    /// `Observe` is deliberately not terminal evidence. A single failed
    /// probe or rejected request is often an expected branch of an
    /// investigation; it should reach the model as an alert and leave the
    /// model free to explain the result or continue. Only a signal that has
    /// crossed the policy hysteresis boundary (`Converge`) is strong enough
    /// to prevent a server-owned response from claiming verified completion.
    /// This keeps feedback advisory without making transient failures a hard
    /// stop.
    #[must_use]
    pub fn has_unresolved_tool_outcomes(&self) -> bool {
        match &self.policy_feedback {
            RuntimePolicyFeedbackSet::Evaluated { entries, .. } => entries.iter().any(|entry| {
                entry.stage == RuntimePolicyStage::Converge
                    && matches!(
                        entry.signal,
                        RuntimePolicySignal::UnresolvedToolOutcomes
                            | RuntimePolicySignal::RejectedToolRequests
                    )
            }),
            RuntimePolicyFeedbackSet::NotEvaluated => false,
        }
    }
}

/// Feedback from a single API response. Produced by Execute, consumed by
/// PipelineStats::record().
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextFeedback {
    pub tokens: TokenAccounting,
    pub cache_hit_ratio: f64,
    pub was_truncated: bool,
    pub cache_break_detected: Option<CacheBreakReason>,
}

impl ContextFeedback {
    /// Build feedback from raw token usage fields.
    ///
    /// Cache read share = cache_read / total input tokens.
    /// Returns 0.0 when total input is zero (not NaN).
    #[must_use]
    pub fn from_usage(
        prompt: u64,
        cache_read: u64,
        cache_creation: u64,
        completion: u64,
        was_truncated: bool,
    ) -> Self {
        let tokens = TokenAccounting::from_fields(prompt, cache_read, cache_creation, completion);
        let cache_hit_ratio = tokens.cache_hit_ratio();
        Self {
            tokens,
            cache_hit_ratio,
            was_truncated,
            cache_break_detected: None,
        }
    }

    /// Explicitly attribute a cache break reason (replaces UnknownColdStart if set).
    pub fn attribute_cache_break(&mut self, reason: CacheBreakReason) {
        self.cache_break_detected = Some(reason);
    }

    /// No-op feedback (for EXPLAIN-only mode where no API call was made).
    #[must_use]
    pub fn none() -> Self {
        Self {
            tokens: TokenAccounting::default(),
            cache_hit_ratio: 0.0,
            was_truncated: false,
            cache_break_detected: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_usage_computes_ratio() {
        let f = ContextFeedback::from_usage(100, 800, 100, 100, false);
        assert!((f.cache_hit_ratio - 0.8).abs() < 1e-9);
    }

    #[test]
    fn zero_cache_returns_zero_ratio_not_nan() {
        let f = ContextFeedback::from_usage(1000, 0, 0, 500, false);
        assert_eq!(f.cache_hit_ratio, 0.0);
        assert!(!f.cache_hit_ratio.is_nan());
    }

    #[test]
    fn stable_prefix_cache_ratio_is_distinct_from_provider_hit_share() {
        let mut frame = RuntimeFeedbackFrame {
            schema_version: RuntimeFeedbackFrame::SCHEMA_VERSION,
            identity: RuntimeFeedbackIdentity {
                session_id: "session".to_string(),
                run_id: "run".to_string(),
                agent_id: "agent".to_string(),
                model_id: "model".to_string(),
                offering_id: None,
                topology: astra_services::ModelRequestTopology::CliServer,
                request: None,
            },
            progress: RuntimeFeedbackProgress {
                session_turn: 1,
                agentic_round_index: 1,
                llm_rounds_completed: 1,
                slice_round_limit: 1,
                slice_rounds_remaining: 0,
                absolute_round_ceiling: None,
            },
            context: RuntimeContextFeedback {
                partial_cache_read: None,
                prompt_cache_identity: None,
                model_context_window_tokens: None,
                effective_input_limit_tokens: None,
                estimated_input_tokens: None,
                estimated_cache_eligible_tokens: None,
                token_pressure: None,
                compaction_tier: CompactionTier::Normal,
            },
            request_usage: None,
            run_usage: None,
            was_truncated: false,
            cache_break_detected: None,
            policy_feedback: RuntimePolicyFeedbackSet::NotEvaluated,
        };
        frame.context.estimated_cache_eligible_tokens = Some(100);
        assert_eq!(frame.cache_hit_ratio(), None);
        frame.context.partial_cache_read = astra_turn_types::PromptCacheRead::new(250, 80);
        assert!(frame.is_valid());
        assert_eq!(frame.cache_hit_ratio(), Some(0.32));
        assert_eq!(frame.cache_read_vs_eligible_ratio(), Some(0.8));
        frame.request_usage = Some(TokenAccounting::default());
        assert!(
            !frame.is_valid(),
            "the same request cannot have two sources of usage"
        );
        frame.context.partial_cache_read = None;
        assert_eq!(frame.cache_hit_ratio(), None);
        frame.request_usage = Some(TokenAccounting::from_fields(20, 0, 0, 5));
        assert_eq!(frame.cache_hit_ratio(), Some(0.0));
        frame.request_usage = Some(TokenAccounting::from_fields(20, 80, 0, 0));

        assert_eq!(frame.cache_read_vs_eligible_ratio(), Some(0.8));
        assert_eq!(frame.cache_hit_ratio(), Some(0.8));

        // Providers may report conversation-prefix reads beyond the stable
        // system/tool estimate. Preserve that evidence instead of clamping it
        // into a misleading percentage.
        frame.request_usage = Some(TokenAccounting::from_fields(20, 120, 0, 0));
        assert_eq!(frame.cache_read_vs_eligible_ratio(), Some(1.2));

        frame.context.estimated_cache_eligible_tokens = Some(0);
        assert_eq!(frame.cache_read_vs_eligible_ratio(), None);
        frame.context.estimated_cache_eligible_tokens = None;
        assert_eq!(frame.cache_read_vs_eligible_ratio(), None);
    }

    #[test]
    fn attribute_replaces_unknown() {
        let mut f = ContextFeedback::from_usage(0, 0, 5000, 100, false);
        f.attribute_cache_break(CacheBreakReason::UnknownColdStart);
        f.attribute_cache_break(CacheBreakReason::ToolSchemasChanged {
            added: vec!["bash".to_string()],
            removed: Vec::new(),
            changed: Vec::new(),
        });
        assert_eq!(
            f.cache_break_detected,
            Some(CacheBreakReason::ToolSchemasChanged {
                added: vec!["bash".to_string()],
                removed: Vec::new(),
                changed: Vec::new(),
            })
        );
    }

    #[test]
    fn policy_feedback_rejects_unbounded_duplicate_and_future_evidence() {
        let subject = RuntimePolicySubject::WorkItem {
            attempt_id: "attempt-1".into(),
            item_id: "item-1".into(),
            item_revision: 1,
            objective: "Inspect the canonical runtime feedback path".into(),
            expected_result: "The typed frame is projected unchanged".into(),
        };
        let entry = RuntimePolicyFeedbackEntry {
            signal: RuntimePolicySignal::SearchFanout,
            stage: RuntimePolicyStage::Observe,
            observed_at_round: 3,
            evidence_count: 8,
            recommendation: RuntimePolicyRecommendation::NarrowEvidenceSearch,
        };
        let evaluated = |subject, entries| RuntimePolicyFeedbackSet::Evaluated {
            schema_version: RuntimePolicyFeedbackSet::SCHEMA_VERSION,
            revision: 1,
            evaluated_at_round: 3,
            subject,
            entries,
            recovery: None,
        };

        assert!(evaluated(subject.clone(), vec![entry.clone()]).is_valid(3));
        assert!(!evaluated(subject.clone(), vec![entry.clone(), entry.clone()]).is_valid(3));
        let mut invalid_version = evaluated(subject.clone(), vec![entry.clone()]);
        if let RuntimePolicyFeedbackSet::Evaluated { schema_version, .. } = &mut invalid_version {
            *schema_version = 0;
        }
        assert!(!invalid_version.is_valid(3));

        let mut future = entry.clone();
        future.observed_at_round = 4;
        assert!(!evaluated(subject.clone(), vec![future]).is_valid(3));

        let mut unbounded = subject;
        let RuntimePolicySubject::WorkItem { objective, .. } = &mut unbounded else {
            unreachable!();
        };
        *objective = "x".repeat(2_001);
        assert!(!evaluated(unbounded, vec![entry]).is_valid(3));
    }

    #[test]
    fn policy_feedback_preserves_unknown_vs_evaluated_without_advisory() {
        let evaluated = RuntimePolicyFeedbackSet::Evaluated {
            schema_version: RuntimePolicyFeedbackSet::SCHEMA_VERSION,
            revision: 1,
            evaluated_at_round: 0,
            subject: RuntimePolicySubject::Run,
            recovery: None,
            entries: Vec::new(),
        };

        assert_ne!(RuntimePolicyFeedbackSet::NotEvaluated, evaluated);
        assert_eq!(
            RuntimePolicyFeedbackSet::NotEvaluated.inline_summary(),
            "not_evaluated"
        );
        assert_eq!(evaluated.inline_summary(), "run:none");
    }

    #[test]
    fn recovery_snapshot_requires_current_bounded_sorted_facts() {
        let valid = RuntimeRecoveryEvidence {
            error_pressure: 3,
            timeout_pressure: 2,
            cautioned_tools: vec!["a".into(), "b".into()],
            timeout_dominant_tools: vec!["a".into()],
            omitted_tools: 0,
        };
        assert!(valid.is_valid());
        for tools in [
            vec!["b".into(), "a".into()],
            vec!["a".into(), "a".into()],
            (0..9).map(|n| format!("tool_{n}")).collect(),
            vec!["界".repeat(100)],
            vec!["invalid\nname".into()],
            vec![" ".into()],
        ] {
            let mut invalid = valid.clone();
            invalid.cautioned_tools = tools.clone();
            assert!(!invalid.is_valid());
            invalid = valid.clone();
            invalid.timeout_dominant_tools = tools;
            assert!(!invalid.is_valid());
        }
        let mut invalid = valid.clone();
        invalid.timeout_pressure = 4;
        assert!(!invalid.is_valid());
        invalid.error_pressure = 0;
        invalid.timeout_pressure = 0;
        invalid.cautioned_tools.clear();
        invalid.timeout_dominant_tools.clear();
        assert!(!invalid.is_valid());
        invalid.omitted_tools = 1;
        assert!(invalid.is_valid());
    }

    #[test]
    fn policy_v4_requires_recovery_field_and_preserves_health_only_snapshot() {
        let policy = RuntimePolicyFeedbackSet::Evaluated {
            schema_version: RuntimePolicyFeedbackSet::SCHEMA_VERSION,
            revision: 1,
            evaluated_at_round: 0,
            subject: RuntimePolicySubject::Run,
            entries: Vec::new(),
            recovery: Some(Box::new(RuntimeRecoveryEvidence {
                error_pressure: 1,
                timeout_pressure: 0,
                cautioned_tools: Vec::new(),
                timeout_dominant_tools: Vec::new(),
                omitted_tools: 0,
            })),
        };
        assert!(policy.is_valid(0));
        assert_ne!(policy.inline_summary(), "run:none");
        let mut wire = serde_json::to_value(&policy).unwrap();
        assert_eq!(
            serde_json::from_value::<RuntimePolicyFeedbackSet>(wire.clone()).unwrap(),
            policy
        );
        wire["schema_version"] = serde_json::json!(3);
        assert!(
            !serde_json::from_value::<RuntimePolicyFeedbackSet>(wire.clone())
                .unwrap()
                .is_valid(0)
        );
        wire["schema_version"] = serde_json::json!(4);
        wire["recovery"]["unknown"] = serde_json::json!(true);
        assert!(serde_json::from_value::<RuntimePolicyFeedbackSet>(wire.clone()).is_err());
        wire.as_object_mut().unwrap().remove("recovery");
        assert!(serde_json::from_value::<RuntimePolicyFeedbackSet>(wire).is_err());
    }

    #[test]
    fn runtime_feedback_requires_typed_topology_and_latest_schema() {
        let mut frame = crate::introspect::test_runtime_feedback(2, 3, 7);
        frame.identity.topology = astra_services::ModelRequestTopology::CliServer;
        let mut wire = serde_json::to_value(&frame).expect("runtime frame serializes");
        assert_eq!(wire["identity"]["topology"], "cli_server");

        wire["schema_version"] = serde_json::json!(3);
        let stale: RuntimeFeedbackFrame =
            serde_json::from_value(wire.clone()).expect("typed stale frame decodes");
        assert!(
            !stale.is_valid(),
            "stale schema must never become authority"
        );

        wire["schema_version"] = serde_json::json!(RuntimeFeedbackFrame::SCHEMA_VERSION);
        wire["identity"]
            .as_object_mut()
            .expect("identity object")
            .remove("topology");
        assert!(serde_json::from_value::<RuntimeFeedbackFrame>(wire).is_err());
    }

    #[test]
    fn runtime_feedback_marks_active_execution_signals_without_making_them_hard() {
        let mut frame = crate::introspect::test_runtime_feedback(2, 3, 7);
        frame.policy_feedback = RuntimePolicyFeedbackSet::Evaluated {
            schema_version: RuntimePolicyFeedbackSet::SCHEMA_VERSION,
            revision: 2,
            evaluated_at_round: 3,
            subject: RuntimePolicySubject::Run,
            recovery: None,
            entries: vec![RuntimePolicyFeedbackEntry {
                signal: RuntimePolicySignal::UnresolvedToolOutcomes,
                stage: RuntimePolicyStage::Observe,
                observed_at_round: 3,
                evidence_count: 1,
                recommendation: RuntimePolicyRecommendation::DiagnoseToolOutcomes,
            }],
        };
        assert!(!frame.has_unresolved_tool_outcomes());

        if let RuntimePolicyFeedbackSet::Evaluated { entries, .. } = &mut frame.policy_feedback {
            entries[0].stage = RuntimePolicyStage::Converge;
        }
        assert!(frame.has_unresolved_tool_outcomes());

        frame.policy_feedback = RuntimePolicyFeedbackSet::Evaluated {
            schema_version: RuntimePolicyFeedbackSet::SCHEMA_VERSION,
            revision: 3,
            evaluated_at_round: 3,
            subject: RuntimePolicySubject::Run,
            recovery: None,
            entries: Vec::new(),
        };
        assert!(!frame.has_unresolved_tool_outcomes());
    }
}
