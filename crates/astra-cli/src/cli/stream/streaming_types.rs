//! SSE Streaming Types
//!
//! Data structures for streaming chat responses and handling turn failures.
//! These types bridge the agentic runtime with the CLI display logic.

use std::collections::BTreeSet;

/// Total budget for interactive response drain and exact-run cancellation.
pub(crate) const INTERACTIVE_CANCEL_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(10);

/// Re-export of the verdict audit event type for convenience.
pub(crate) type VerdictEvent = astra_turn_core::guardrails::verdict_audit::AgenticVerdictAuditEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AppliedStreamUserIntent {
    pub(crate) intent_id: String,
    pub(crate) delivery: astra_turn_types::UserIntentDelivery,
    pub(crate) status: astra_turn_types::UserIntentStatus,
    pub(crate) event_index: usize,
    pub(crate) content: String,
}

/// Boundaries owned by one thin Server-stream projection. They are local to
/// this result and must never be applied to a runtime-owned, compacted history.
#[derive(Debug, Clone)]
pub(crate) struct RemoteGuidanceProjection {
    pub(crate) run_id: String,
    pub(crate) message_start: usize,
    pub(crate) transcript_start: usize,
    pub(crate) projected_count: usize,
}

pub(crate) fn remote_guidance_messages(
    run_id: &str,
    intents: &[AppliedStreamUserIntent],
) -> Vec<serde_json::Value> {
    ordered_applied_user_intents(intents)
        .into_iter()
        .map(|intent| {
            let mut message = serde_json::json!({"role": "user", "content": intent.content});
            astra_turn_types::mark_run_user_input(&mut message, run_id, false);
            astra_turn_types::mark_turn_message(&mut message, &intent.intent_id);
            message
        })
        .collect()
}

pub(crate) fn ordered_applied_user_intents(
    intents: &[AppliedStreamUserIntent],
) -> Vec<&AppliedStreamUserIntent> {
    let mut ordered = intents.iter().collect::<Vec<_>>();
    ordered.sort_by_key(|intent| intent.event_index);
    let mut seen = std::collections::HashSet::new();
    ordered
        .into_iter()
        .filter(|intent| {
            intent.status == astra_turn_types::UserIntentStatus::Applied
                && intent.delivery == astra_turn_types::UserIntentDelivery::GuideCurrentRun
                && !intent.intent_id.is_empty()
                && seen.insert(intent.intent_id.as_str())
        })
        .collect()
}

impl RemoteGuidanceProjection {
    fn contains_our_messages(&self, messages: &[serde_json::Value], start: usize) -> bool {
        let Some(end) = start.checked_add(self.projected_count) else {
            return false;
        };
        messages.get(start..end).is_some_and(|slice| {
            slice.iter().all(|message| {
                astra_turn_types::run_user_input_provenance(message)
                    .is_some_and(|source| source.run_id == self.run_id && !source.opening)
            })
        })
    }

    pub(crate) fn reconcile(
        &self,
        messages: &mut Vec<serde_json::Value>,
        transcript: &mut Vec<serde_json::Value>,
        intents: &[AppliedStreamUserIntent],
    ) -> bool {
        if !self.contains_our_messages(messages, self.message_start)
            || !self.contains_our_messages(transcript, self.transcript_start)
        {
            return false;
        }
        let replacement = remote_guidance_messages(&self.run_id, intents);
        messages.splice(
            self.message_start..self.message_start + self.projected_count,
            replacement.iter().cloned(),
        );
        transcript.splice(
            self.transcript_start..self.transcript_start + self.projected_count,
            replacement,
        );
        true
    }

    pub(crate) fn reconcile_transcript(
        &self,
        transcript: &mut Vec<serde_json::Value>,
        intents: &[AppliedStreamUserIntent],
    ) -> bool {
        if !self.contains_our_messages(transcript, self.transcript_start) {
            return false;
        }
        transcript.splice(
            self.transcript_start..self.transcript_start + self.projected_count,
            remote_guidance_messages(&self.run_id, intents),
        );
        true
    }
}

/// Merge dispositions recovered after the live stream without changing the
/// server's original guidance order or duplicating an observed identity.
pub(crate) fn merge_applied_user_intents(
    current: &mut Vec<AppliedStreamUserIntent>,
    recovered: Vec<AppliedStreamUserIntent>,
) {
    if recovered.is_empty() {
        return;
    }
    for intent in recovered {
        if !current
            .iter()
            .any(|existing| existing.intent_id == intent.intent_id)
        {
            current.push(intent);
        }
    }
    current.sort_by_key(|intent| intent.event_index);
}

/// Token lanes attributed to one execution class. `None` means that the
/// provider did not report that lane; it is deliberately different from zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct AttributedTokenUsage {
    pub(crate) fresh_input_tokens: Option<u64>,
    pub(crate) cache_read_tokens: Option<u64>,
    pub(crate) cache_creation_tokens: Option<u64>,
    pub(crate) output_tokens: Option<u64>,
}

impl AttributedTokenUsage {
    pub(crate) fn known_total_tokens(self) -> u64 {
        self.fresh_input_tokens
            .unwrap_or(0)
            .saturating_add(self.cache_read_tokens.unwrap_or(0))
            .saturating_add(self.cache_creation_tokens.unwrap_or(0))
            .saturating_add(self.output_tokens.unwrap_or(0))
    }
}

#[derive(Debug, Default)]
struct UsageLaneAccumulator {
    usage: AttributedTokenUsage,
    observed: bool,
}

impl UsageLaneAccumulator {
    fn add(&mut self, usage: &astra_turn_types::ExplainAnalyzeTokenUsageV1) {
        self.observed = true;
        fn add_lane(total: &mut Option<u64>, value: Option<u64>) {
            if let Some(value) = value {
                *total = Some(total.unwrap_or_default().saturating_add(value));
            }
        }
        add_lane(&mut self.usage.fresh_input_tokens, usage.fresh_input_tokens);
        add_lane(&mut self.usage.cache_read_tokens, usage.cache_read_tokens);
        add_lane(
            &mut self.usage.cache_creation_tokens,
            usage.cache_creation_tokens,
        );
        add_lane(&mut self.usage.output_tokens, usage.output_tokens);
    }

    fn finish(self) -> Option<AttributedTokenUsage> {
        self.observed.then_some(self.usage)
    }
}

/// One logical turn's usage attribution. Overall totals remain available on
/// `StreamResult` for billing/session accounting, while this split is the only
/// source allowed for the compact user-facing per-turn summary.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct UsageAttribution {
    pub(crate) primary: Option<AttributedTokenUsage>,
    pub(crate) primary_complete: bool,
    /// Input-only eligibility, derived from canonical facts; never persisted.
    pub(crate) primary_input_complete: bool,
    pub(crate) primary_attempts: u32,
    pub(crate) primary_model: Option<String>,
    /// Explain delivery or settlement was degraded. This is independent of
    /// whether any numeric lane survived and must remain visible to turn
    /// settlement consumers.
    pub(crate) capture_degraded: bool,
    pub(crate) auxiliary: Option<AttributedTokenUsage>,
    pub(crate) auxiliary_complete: bool,
    /// The runtime emitted an auxiliary snapshot, but its facts were
    /// unavailable or contradictory. Keep this separate from zero usage so a
    /// missing capture can never render as a successful zero-call judgment.
    pub(crate) auxiliary_capture_unavailable: bool,
    /// A terminal turn was observed without the auxiliary snapshot that the
    /// current runtime normally attaches to it.
    pub(crate) auxiliary_capture_missing: bool,
    pub(crate) auxiliary_capture_conflicted: bool,
    pub(crate) auxiliary_capture_truncated: bool,
    pub(crate) auxiliary_attempts: u32,
    /// Bounded, already-associated `provider (model) · operation` labels.
    /// Keeping the association prevents separate model/operation sets from
    /// implying pairings that never occurred.
    pub(crate) auxiliary_sources: Vec<String>,
}

impl UsageAttribution {
    pub(crate) fn from_explain_analyze_events(
        events: &[astra_turn_types::ExplainAnalyzeEventV1],
        primary_model: Option<String>,
        explain_analyze_degraded: bool,
    ) -> Self {
        let mut graph = astra_turn_types::ExplainAnalyzeGraphV1::default();
        for event in events {
            graph.apply(event.clone());
        }
        graph.finish_ingest();

        let mut primary_accumulator = UsageLaneAccumulator::default();
        let provider_attempt_nodes = graph
            .nodes()
            .iter()
            .filter(|node| node.kind == astra_turn_types::ExplainAnalyzeNodeKindV1::ProviderAttempt)
            .collect::<Vec<_>>();
        let primary_attempts = provider_attempt_nodes.len().try_into().unwrap_or(u32::MAX);
        let mut primary_models = BTreeSet::new();
        for node in &provider_attempt_nodes {
            if node.terminal_observed
                && !node.conflicted
                && let Some(usage) = node.usage.as_ref().filter(|usage| usage.is_valid())
            {
                primary_accumulator.add(usage);
            }
            if let Some(model) = provider_attempt_model_name(&node.label) {
                primary_models.insert(model.to_string());
            }
        }

        let scope_coverage = graph.execution_scope_coverage();
        let auxiliary_observed = scope_coverage
            .iter()
            .any(|scope| scope.auxiliary_snapshot_observed);
        // Every observed physical scope must close its own Turn boundary and
        // carry its own auxiliary snapshot. A completed earlier scope cannot
        // prove coverage for a resumed or retried later scope.
        let auxiliary_capture_missing = !scope_coverage.is_empty()
            && scope_coverage.iter().any(|scope| {
                !scope.terminal_turn_observed
                    || scope.turn_conflicted
                    || !scope.auxiliary_snapshot_observed
            });
        let auxiliary_attempts = graph.auxiliary_attempts();
        let mut auxiliary_accumulator = UsageLaneAccumulator::default();
        let mut auxiliary_sources = BTreeSet::new();
        for attempt in &auxiliary_attempts {
            if let Some(usage) = attempt.usage.as_ref().filter(|usage| usage.is_valid()) {
                auxiliary_accumulator.add(usage);
            }
            let source = format_provider_model(&attempt.provider, &attempt.model_name);
            let operation = if attempt.operation_id.trim().is_empty() {
                attempt.purpose.clone()
            } else {
                attempt.operation_id.clone()
            };
            auxiliary_sources.insert(if operation.trim().is_empty() {
                source
            } else {
                format!("{source} · {operation}")
            });
        }
        let auxiliary_capture_conflicted =
            graph.auxiliary_usage_conflict_count() > 0 || graph.auxiliary_capture_conflicted();
        let auxiliary_capture_unavailable = graph.auxiliary_usage_unavailable();
        let auxiliary_capture_truncated = graph.auxiliary_usage_truncated();
        let auxiliary = if auxiliary_observed {
            auxiliary_accumulator
                .finish()
                .or(Some(AttributedTokenUsage::default()))
        } else {
            None
        };

        let primary_model = format_model_list(primary_models.into_iter().collect())
            .or_else(|| (primary_attempts > 0).then_some(primary_model).flatten())
            .filter(|model| {
                let model = model.trim();
                !model.is_empty()
                    && !model.eq_ignore_ascii_case("auto")
                    && !model.eq_ignore_ascii_case("default")
            });

        let primary_input_complete =
            !explain_analyze_degraded && graph.primary_prompt_cache_usage().is_some();
        Self {
            primary: primary_accumulator.finish(),
            primary_input_complete,
            primary_complete: primary_input_complete
                && provider_attempt_nodes.iter().all(|node| {
                    node.usage
                        .as_ref()
                        .is_some_and(|usage| usage.output_tokens.is_some())
                }),
            primary_attempts,
            primary_model,
            capture_degraded: explain_analyze_degraded,
            auxiliary,
            auxiliary_complete: auxiliary_observed
                && !explain_analyze_degraded
                && !auxiliary_capture_unavailable
                && !auxiliary_capture_missing
                && !auxiliary_capture_conflicted
                && !auxiliary_capture_truncated
                && scope_coverage.iter().all(|scope| {
                    scope.terminal_turn_observed
                        && !scope.turn_conflicted
                        && scope.auxiliary_snapshot_observed
                })
                && auxiliary_attempts.iter().all(|attempt| {
                    matches!(
                        attempt.usage_status,
                        astra_turn_types::ExplainAnalyzeAuxiliaryUsageStatusV1::ProviderExact
                    ) && attempt.usage.as_ref().is_some_and(|usage| usage.is_valid())
                }),
            auxiliary_capture_unavailable,
            auxiliary_capture_missing,
            auxiliary_capture_conflicted,
            auxiliary_capture_truncated,
            auxiliary_attempts: auxiliary_attempts.len().try_into().unwrap_or(u32::MAX),
            auxiliary_sources: auxiliary_sources.into_iter().collect(),
        }
    }

    pub(crate) fn has_auxiliary(&self) -> bool {
        self.auxiliary.is_some()
            || self.auxiliary_attempts > 0
            || self.auxiliary_capture_missing
            || self.auxiliary_capture_unavailable
            || self.auxiliary_capture_conflicted
            || self.auxiliary_capture_truncated
    }

    /// Whether Explain captured any usage state, even when no provider token
    /// lane is known.  A zero-valued or unavailable capture is still a fact
    /// that must survive turn settlement; it is not equivalent to an absent
    /// usage snapshot.
    pub(crate) fn has_observed_state(&self) -> bool {
        self.primary.is_some()
            || self.primary_complete
            || self.primary_attempts > 0
            || self.primary_model.is_some()
            || self.capture_degraded
            || self.has_auxiliary()
            || self.auxiliary_complete
            || !self.auxiliary_sources.is_empty()
    }

    pub(crate) fn auxiliary_summary(&self) -> Option<String> {
        if !self.has_auxiliary() {
            return None;
        }
        if self.auxiliary_attempts == 0 {
            return Some(if self.auxiliary_capture_conflicted {
                "Auxiliary usage · capture unavailable · conflicting facts".to_string()
            } else if self.auxiliary_capture_missing {
                "Auxiliary usage · capture unavailable · no snapshot".to_string()
            } else if self.auxiliary_capture_unavailable {
                "Auxiliary usage · capture unavailable · no calls reported".to_string()
            } else if self.auxiliary_capture_truncated {
                "Auxiliary usage · capture partial · no calls reported".to_string()
            } else {
                "Auxiliary usage · no calls reported".to_string()
            });
        }
        let state = if self.auxiliary_capture_conflicted {
            " · capture unavailable · conflicting facts"
        } else if self.auxiliary_complete {
            ""
        } else if self.auxiliary_capture_missing {
            " · capture unavailable · no snapshot"
        } else if self.auxiliary_capture_unavailable
            && self
                .auxiliary
                .is_none_or(|usage| usage.known_total_tokens() == 0)
        {
            " · capture unavailable"
        } else {
            " · capture partial"
        };
        let sources = if self.auxiliary_sources.is_empty() {
            "model unavailable".to_string()
        } else {
            self.auxiliary_sources.join(", ")
        };
        let tokens = self
            .auxiliary
            .map(AttributedTokenUsage::known_total_tokens)
            .filter(|tokens| *tokens > 0)
            .map(|tokens| format!(" · {} tokens", format_token_count(tokens)))
            .unwrap_or_default();
        let lanes = self
            .auxiliary
            .map(format_auxiliary_lanes)
            .filter(|lanes| !lanes.is_empty())
            .map(|lanes| format!(" · {lanes}"))
            .unwrap_or_default();
        Some(format!(
            "{} aux call{} · {}{}{}{}",
            self.auxiliary_attempts,
            if self.auxiliary_attempts == 1 {
                ""
            } else {
                "s"
            },
            sources,
            lanes,
            tokens,
            state,
        ))
    }
}

fn provider_attempt_model_name(label: &str) -> Option<&str> {
    label
        .strip_prefix("Model request ·")
        .map(str::trim)
        .filter(|model| !model.is_empty())
}

fn format_model_list(mut models: Vec<String>) -> Option<String> {
    if models.is_empty() {
        return None;
    }
    const MAX_MODELS: usize = 4;
    let omitted = models.len().saturating_sub(MAX_MODELS);
    models.truncate(MAX_MODELS);
    if omitted > 0 {
        models.push(format!("+{omitted} more"));
    }
    Some(models.join(", "))
}

fn format_provider_model(provider: &str, model: &str) -> String {
    let provider = if provider.eq_ignore_ascii_case("typesafe") {
        "Jev"
    } else if provider.trim().is_empty() {
        "Auxiliary"
    } else {
        provider
    };
    if model.trim().is_empty() {
        format!("{provider} (model unavailable)")
    } else {
        format!("{provider} ({model})")
    }
}

fn format_token_count(tokens: u64) -> String {
    if tokens >= 1_000_000 {
        format!("{:.1}M", tokens as f64 / 1_000_000.0)
    } else if tokens >= 1_000 {
        format!("{:.1}k", tokens as f64 / 1_000.0)
    } else {
        tokens.to_string()
    }
}

fn format_auxiliary_lanes(usage: AttributedTokenUsage) -> String {
    [
        usage
            .fresh_input_tokens
            .map(|tokens| format!("in {}", format_token_count(tokens))),
        usage
            .cache_read_tokens
            .map(|tokens| format!("cache read {}", format_token_count(tokens))),
        usage
            .cache_creation_tokens
            .map(|tokens| format!("cache write {}", format_token_count(tokens))),
        usage
            .output_tokens
            .map(|tokens| format!("out {}", format_token_count(tokens))),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(" · ")
}

/// Failure of the CLI's public stdout transport, kept distinct from model,
/// tool, and Server failures so the process can finish exact remote cleanup
/// before applying the conventional pipeline exit status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutputTransportFailure {
    Closed,
    Failed,
}

impl OutputTransportFailure {
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Closed => "stdout output transport closed by its consumer",
            Self::Failed => "stdout output transport failed",
        }
    }
}

/// Partial stream and local callback facts retained when a turn fails.
/// Enables enriched error logging, failure learning, and post-mortem analysis.
#[derive(Debug, Default)]
pub(crate) struct PartialTurnData {
    pub qualified_usage: Option<astra_turn_types::CanonicalTokenUsage>,
    pub tool_call_records: Vec<astra_services::session_journal::ToolCallRecord>,
    pub tools_used: Vec<String>,
    pub stall_events: Vec<(String, u32)>,
    pub verdict_events: Vec<VerdictEvent>,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    /// Best-effort primary/auxiliary attribution captured from the canonical
    /// Explain facts before the stream failed. Overall counters above remain
    /// the durable accounting source.
    pub usage_attribution: UsageAttribution,
    pub tool_calls_count: u32,
    /// Logical provider rounds observed before failure. Unlike retained tool
    /// records, this survives stream cancellation and record-window eviction.
    pub llm_rounds: Option<u32>,
    /// Provider usage coverage captured before failure.
    pub token_usage_coverage: astra_turn_core::chat_turn_sse_dispatch::TokenUsageCoverage,
    /// Durable run-total tool lifecycle accounting. This remains separate
    /// from local records because a server-owned executor may have requested,
    /// rejected, or completed calls the thin client never observed live.
    pub tool_outcomes: Option<astra_services::session_journal::ToolOutcomeSummary>,
    /// Durable guidance applied by a server-owned loop before this attempt
    /// failed. Failure is not permission to erase user-authored input from
    /// local restart history.
    pub applied_user_intents: Vec<AppliedStreamUserIntent>,
    pub(crate) remote_guidance_projection: Option<RemoteGuidanceProjection>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    /// Runtime classification retained across the CLI failure boundary.
    pub failure_kind: Option<astra_core::ErrorKind>,
    /// Stable server classification for a stream failure.  A rejected
    /// admission may carry this without having created a durable Run.
    pub error_code: Option<String>,
    pub error_metadata: Option<serde_json::Value>,
    /// Outer `None`: no cancellation observation; inner `None`: unknown.
    pub cancel_context_not_saved: Option<Option<bool>>,
    /// The Server rejected admission and no earlier dispatched attempt remains
    /// ambiguous. Only then may this logical submission restore its draft and
    /// discard uncommitted execution recovery evidence.
    pub admission_rejected: bool,
    /// An earlier dispatched attempt lost its response before the final reply.
    /// That reply's rejection cannot prove this logical submission never ran.
    pub prior_admission_ambiguous: bool,
    /// The CLI admission owner confirms that no Server execution request was
    /// dispatched. False means unknown, not proof that admission happened.
    pub server_admission_not_dispatched: bool,
    pub last_heavy_checkpoint: Option<astra_pipeline::step_protocol::StepCheckpoint>,
    /// Partial text the model generated before the turn was interrupted.
    /// Preserved in conversation history so the next turn has context.
    pub partial_text: String,
    pub partial_text_model_item_id: Option<String>,
    /// The Server echoed the requested action on this SSE response.
    pub chat_action_admitted: bool,
    pub recorded_run_output: astra_turn_core::chat_turn_sse_dispatch::RecordedRunOutput,
    /// Already accepted physical-root terminal from the shared SSE owner.
    /// This observation is not another execution or resume authority.
    pub observed_run_terminal: Option<astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminal>,
    /// Exact prompt-history items captured before the failed runtime loop
    /// returned. This survives independently of `partial_text`, which is only
    /// a user-facing suffix and cannot represent tools or reasoning.
    pub run_transcript_messages: Vec<serde_json::Value>,
    /// The local client can no longer settle or observe an admitted durable
    /// run. The outer lifecycle decides whether exact-owner cancellation is
    /// appropriate; a clean internal stream detach preserves server recovery.
    pub remote_cancel_required: bool,
    /// Callback failure as reported by the local delivery owner, even when the
    /// primary turn error came from the provider or the server.
    pub callback_failure: Option<astra_core::ClassifiedError>,
    /// Exact durable owner: a callback-producer child when callback delivery
    /// failed, otherwise the immutable physical SSE root.
    pub remote_cancel_run_id: Option<String>,
    /// Typed public-output failure that caused this turn to stop. This is set
    /// only when output transport, rather than a model/tool failure, owns the
    /// terminal outcome.
    pub output_transport_failure: Option<OutputTransportFailure>,
    /// Structured interruption captured by the runtime before returning a
    /// failure.  Keeping this alongside the other partial facts lets one-shot
    /// JSON surfaces preserve a typed, resumable terminal instead of dropping
    /// the entire envelope when the loop returns `TurnFailure`.
    pub interruption: Option<serde_json::Value>,
}

fn positional_id(id: &str) -> String {
    let quoted = shell_words::quote(id);
    if id.starts_with('-') {
        format!("-- {quoted}")
    } else {
        quoted.into_owned()
    }
}

pub(crate) fn session_cancel_and_resume_commands(
    cli: &str,
    session_id: Option<&str>,
) -> Option<(String, String)> {
    let id = session_id.filter(|id| astra_core::session_id::validate(id).is_ok())?;
    let separator = if id.starts_with('-') { "=" } else { " " };
    Some((
        format!("`{cli} session cancel {}`", positional_id(id)),
        format!("`{cli} --resume{separator}{}`", shell_words::quote(id)),
    ))
}

/// Session cancellation settles the Session to `cancelled`. The same interactive
/// process keeps its current session id and does not resume, so a later turn
/// cannot be admitted until the user resumes the Session back to `active`.
pub(crate) fn session_stop_then_resume(session_id: Option<&str>) -> String {
    let (cancel_command, resume_command) = session_cancel_and_resume_commands("astra", session_id)
        .unwrap_or_else(|| {
            (
                "`astra session cancel <session_id>`".into(),
                "`astra --resume <session_id>`".into(),
            )
        });
    format!(
        "Wait for it to finish, or stop it with {cancel_command}, then run {resume_command} before sending another message."
    )
}

/// Checking a live owner is read-only and preserves the current session and draft.
pub(crate) fn session_execution_recovery(session_id: Option<&str>, run_id: Option<&str>) -> String {
    let valid_id = |id: &&str| astra_core::session_id::validate(id).is_ok();
    if let Some(session) = session_id.filter(valid_id) {
        return format!(
            "Check `astra session status {}`. Continue here once the session has no outstanding execution.",
            positional_id(session)
        );
    }
    if let Some(run) = run_id.filter(valid_id) {
        return format!(
            "Check this run with `astra session status --run {}`. Use `astra session status <session_id>` to check when you can continue.",
            positional_id(run)
        );
    }
    "Use `astra session status <session_id>` to check when you can continue.".into()
}

/// Headless DELETE was attempted, but its settlement was not observed.
/// The run may already be cancelled server-side.
pub(crate) fn headless_unconfirmed_cancel_notice(session_id: Option<&str>) -> String {
    format!(
        "Exact server run cancellation could not be confirmed; the run may still be active. {}",
        session_stop_then_resume(session_id)
    )
}

pub(crate) fn unsettled_physical_owner_run_id(
    accum: &astra_turn_core::chat_turn_sse_dispatch::ChatTurnSseAccum,
) -> Option<String> {
    (accum.error_kind.is_some() && accum.run_terminal.is_none())
        .then(|| accum.run_id.clone())
        .flatten()
        .filter(|run_id| !run_id.trim().is_empty())
}

/// A turn failure that carries partial data for post-mortem analysis.
#[derive(Debug)]
pub(crate) struct TurnFailure {
    pub error: String,
    pub partial: PartialTurnData,
}

impl TurnFailure {
    pub(crate) fn observed_root_cancellation(&self) -> bool {
        self.partial.observed_run_terminal.as_ref().is_some_and(|terminal| {
            terminal.owner_generation.is_some()
                && terminal.status == astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminalStatus::Cancelled
                && self.partial.run_id.as_deref() == Some(terminal.run_id.as_str())
        })
    }

    /// A local cancellation may recover its observed prefix only when no
    /// harder admission, callback, output or remote-cleanup failure survived.
    pub(crate) fn is_clean_local_cancel(&self) -> bool {
        (self.partial.observed_run_terminal.is_none() || self.observed_root_cancellation())
            && self.partial.failure_kind == Some(astra_core::ErrorKind::Cancelled)
            && self.partial.error_code.is_none()
            && !self.partial.remote_cancel_required
            && !self.partial.admission_rejected
            && self.partial.callback_failure.is_none()
            && self.partial.output_transport_failure.is_none()
    }

    /// Observation of an internal transport failure is not a user request to
    /// cancel the durable run. This only classifies the failure; callers must
    /// still enforce their own identity/lease boundary before releasing it.
    pub(crate) fn is_clean_internal_stream_detach(&self) -> bool {
        self.partial.observed_run_terminal.is_none()
            && self.partial.remote_cancel_required
            && self.partial.callback_failure.is_none()
            && self.partial.output_transport_failure.is_none()
            && self.partial.interruption.as_ref().is_some_and(|record| {
                matches!(
                    record.get("kind").and_then(serde_json::Value::as_str),
                    Some("stream_transport" | "stream_idle" | "executor_dropped")
                )
            })
    }
}

#[cfg(test)]
mod internal_detach_tests {
    use super::{PartialTurnData, TurnFailure};

    #[test]
    fn settled_cancel_cannot_erase_a_harder_stream_failure() {
        let mut failure = TurnFailure {
            error: "display text is not classification authority".into(),
            partial: PartialTurnData {
                failure_kind: Some(astra_core::ErrorKind::Cancelled),
                ..Default::default()
            },
        };
        assert!(failure.is_clean_local_cancel());
        failure.partial.failure_kind = Some(astra_core::ErrorKind::ContractViolation);
        assert!(!failure.is_clean_local_cancel());
        failure.partial.failure_kind = Some(astra_core::ErrorKind::Cancelled);
        failure.partial.error_code = Some("execution_binding_busy".into());
        failure.partial.admission_rejected = true;
        assert!(!failure.is_clean_local_cancel());
        failure.partial.error_code = None;
        failure.partial.admission_rejected = false;
        failure.partial.remote_cancel_required = true;
        assert!(!failure.is_clean_local_cancel());
    }

    #[test]
    fn only_clean_internal_detach_preserves_run_control() {
        let mut failure = TurnFailure {
            error: "stream closed".into(),
            partial: PartialTurnData {
                remote_cancel_required: true,
                interruption: Some(serde_json::json!({"kind": "stream_transport"})),
                ..Default::default()
            },
        };
        assert!(failure.is_clean_internal_stream_detach());
        failure.partial.callback_failure = Some(astra_core::ClassifiedError::new(
            astra_core::ErrorKind::Unknown,
            "callback failed",
        ));
        assert!(!failure.is_clean_internal_stream_detach());
        failure.partial.callback_failure = None;
        failure.partial.interruption = Some(serde_json::json!({"kind": "cancelled"}));
        assert!(!failure.is_clean_internal_stream_detach());
    }
}

impl std::fmt::Display for TurnFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error)
    }
}

impl std::error::Error for TurnFailure {}

pub(crate) fn apply_partial_turn_data_to_error_event(
    event: &mut astra_services::session_journal::JournalEvent,
    partial: &PartialTurnData,
) {
    *event = event
        .clone()
        .with_run_id(partial.run_id.as_deref())
        .with_qualified_usage(partial.qualified_usage);
    if !partial.tool_call_records.is_empty() {
        event.tool_calls = Some(partial.tool_call_records.clone());
    }
    // The CLI count is attempted calls (possibly a lower bound); the journal
    // count means executed calls. Only qualified outcomes can bridge them.
    event.tool_outcomes = partial.tool_outcomes.clone().filter(|outcomes| {
        outcomes.is_consistent() && outcomes.requested == partial.tool_calls_count
    });
    event.tool_count = event
        .tool_outcomes
        .as_ref()
        .map(|outcomes| outcomes.executed);
    if !partial.tools_used.is_empty() {
        event.tools_used = Some(partial.tools_used.clone());
    }
}

/// Convert root append-boundary capture into the local durable transcript
/// contract used by child runs. `run_id + item_seq`, not content, is the
/// identity used by readers to make an ambiguous append retry idempotent.
pub(crate) fn root_run_transcript_events(
    session_id: Option<&str>,
    run_id: Option<&str>,
    messages: &[serde_json::Value],
) -> Vec<astra_services::session_journal::JournalEvent> {
    let (Some(session_id), Some(run_id)) = (session_id, run_id) else {
        return Vec::new();
    };
    if session_id.trim().is_empty() || run_id.trim().is_empty() {
        return Vec::new();
    }

    let mut evidence_keys = BTreeSet::new();
    messages
        .iter()
        .filter(|message| {
            !matches!(
                message.get("role").and_then(serde_json::Value::as_str),
                Some("system") | None
            )
        })
        .filter(|message| {
            message
                .get("evidence")
                .and_then(|value| {
                    serde_json::from_value::<astra_turn_types::AgentTranscriptEvidence>(
                        value.clone(),
                    )
                    .ok()
                })
                .is_none_or(|evidence| evidence_keys.insert(evidence.stable_key()))
        })
        .enumerate()
        .filter_map(|(index, message)| {
            let item_seq = u64::try_from(index).ok()?.saturating_add(1);
            astra_services::session_journal::JournalEvent::transcript_item(
                session_id, run_id, "root", item_seq, message,
            )
        })
        .collect()
}

/// Result of a streaming chat turn, including token counts and tool usage data.
#[derive(Debug)]
pub(crate) struct StreamResult {
    pub(crate) qualified_usage: Option<astra_turn_types::CanonicalTokenUsage>,
    pub(crate) session_id: Option<String>,
    pub(crate) run_id: Option<String>,
    /// The Server echoed the requested action on this SSE response.
    pub(crate) chat_action_admitted: bool,
    pub(crate) recorded_run_output: astra_turn_core::chat_turn_sse_dispatch::RecordedRunOutput,
    /// Verified physical-root terminal used by Server-scoped chat actions.
    pub(crate) observed_run_terminal:
        Option<Box<astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminal>>,
    /// Context observation made while settling this exact Run's cancellation.
    pub(crate) cancel_context_not_saved: Option<Option<bool>>,
    /// Durable local persistence failure recorded after the runtime finished
    /// successfully (for example one-shot journal append failure).
    pub(crate) session_persistence_error: Option<String>,
    /// Content policy intentionally omitted durable local continuation.
    pub(crate) local_continuation_omitted: bool,
    pub(crate) full_text: String,
    pub(crate) prompt_tokens: u64,
    pub(crate) completion_tokens: u64,
    pub(crate) cache_read_tokens: u64,
    pub(crate) cache_creation_tokens: u64,
    /// Explicit attribution for user-visible summaries. The four legacy
    /// counters above remain observed run subtotals, not complete billing evidence.
    pub(crate) usage_attribution: UsageAttribution,
    pub(crate) tool_calls_count: u32,
    /// Canonical fixed-size closure of every local and remote tool attempt in
    /// this logical turn. Unlike `tool_call_records`, this is never a trimmed
    /// audit window and therefore owns terminal result-class projection.
    pub(crate) tool_ledger_aggregate:
        astra_turn_core::tool_ledger_receipt::ToolLedgerCanonicalAggregate,
    /// Tool names visible to the LLM (first turn surface report).
    pub(crate) visible_tools: Vec<String>,
    /// Skill names selected by the LLM during tool surface.
    pub(crate) selected_skills: Vec<String>,
    /// Tool names with material execution across all turns.
    pub(crate) tools_used: Vec<String>,
    /// Per-tool-call audit records: name, ok, ms, error.
    pub(crate) tool_call_records: Vec<astra_services::session_journal::ToolCallRecord>,
    /// Token budget used by selected dynamic tools.
    pub(crate) budget_used: u32,
    /// Token budget pressure (0.0-0.9) from compaction tier.
    pub(crate) budget_pressure: f64,
    /// Stall events that occurred during the agentic loop (stall_type, turn_number).
    pub(crate) stall_events: Vec<(String, u32)>,
    /// TurnGuard verdict events (severity, turn, injections, avoid_tools,
    /// advisory threshold, error pressure, and health telemetry). Only
    /// non-Healthy verdicts.
    pub(crate) verdict_events: Vec<VerdictEvent>,
    /// Exported tool health entries from this turn's TurnGuard (for cross-session persistence).
    pub(crate) tool_health_export: Vec<astra_turn_core::tool_health_persistence::ToolHealthEntry>,
    /// Last heavy checkpoint built during the agentic loop (for cloud persistence).
    pub(crate) last_heavy_checkpoint: Option<astra_pipeline::step_protocol::StepCheckpoint>,
    /// Time to first token in milliseconds.
    pub(crate) ttft_ms: Option<u64>,
    /// Context assembly time in milliseconds.
    pub(crate) context_ms: Option<u64>,
    /// Memoria search time in milliseconds (subset of context_ms).
    pub(crate) memoria_ms: Option<u64>,
    /// LLM-judged routing domain for this user line. `None` means the strict
    /// turn-intent judge was unavailable or returned no reliable domain.
    pub(crate) routing_domain_hint: Option<String>,
    /// Deferred context assembly trace: journal event is only written on turn commit.
    pub(crate) pending_context_assembly_trace: Option<(u32, serde_json::Value)>,
    /// Collected turn observability events (llm_round, tool timing) for batch flush.
    pub(crate) turn_observability_events: Vec<astra_services::session_journal::JournalEvent>,
    pub(crate) turn_diagnostics: Option<astra_services::session_journal::JournalEvent>,
    /// Aggregated LLM round count for this turn.
    pub(crate) llm_rounds: Option<u32>,
    /// Provider-reported token usage coverage. Token totals are lower bounds
    /// unless this reports `complete`.
    pub(crate) token_usage_coverage: astra_turn_core::chat_turn_sse_dispatch::TokenUsageCoverage,
    /// Structured interruption context when the runtime completed the turn
    /// partially (for example due to budget exhaustion after tool progress).
    pub(crate) interruption: Option<serde_json::Value>,
    /// Machine-readable terminal state: completed, interrupted, or empty.
    pub(crate) final_state: String,
    /// Interruption kind label when final_state is interrupted.
    pub(crate) interruption_kind: Option<String>,
    /// The authoritative Server-owned loop reported unresolved/rejected
    /// execution evidence.  The local CLI may have no per-call records in
    /// this topology, so terminal disposition must retain this fact instead
    /// of silently presenting the response as verified.
    pub(crate) server_terminal_unverified: bool,
    /// Whether a Server-owned terminal is the final outcome authority for
    /// this logical turn. Local edge records remain audit evidence but cannot
    /// override this typed terminal fact.
    pub(crate) server_terminal_authoritative: bool,
    /// Whether any remote server run contributed tool calls without exposing
    /// per-call records to this edge process. This coverage fact is
    /// independent from the final terminal authority: a later edge terminal
    /// may own exit status while the aggregate record view remains partial.
    pub(crate) tool_record_coverage_partial: bool,
    /// Full messages array after this turn — used by CslManager for persistence.
    pub(crate) final_messages: Vec<serde_json::Value>,
    /// Verified deferred-tool selection evidence. This is carried separately
    /// from `final_messages` because compaction may remove the originating
    /// tool-search response; it never grants authority without the current
    /// capability-scoped catalog accepting its schema digest.
    pub(crate) deferred_tool_activations: Vec<astra_turn_types::DeferredToolActivation>,
    /// Exact prompt-history items appended by this root execution run.
    ///
    /// This is captured at the runtime append boundary before compaction may
    /// rewrite `final_messages`. It is the local root counterpart to a child
    /// run's canonical transcript capture, not a prompt reconstruction hint.
    pub(crate) run_transcript_messages: Vec<serde_json::Value>,
    /// Structured user intents applied while the turn was already active.
    /// This is the durable fact source for active-run guidance; `final_messages`
    /// is only a prompt projection fallback.
    pub(crate) applied_user_intents: Vec<AppliedStreamUserIntent>,
    pub(crate) remote_guidance_projection: Option<RemoteGuidanceProjection>,
}

pub(crate) fn canonical_tool_outcomes(
    aggregate: astra_turn_types::tool_ledger_receipt::ToolLedgerCanonicalAggregate,
    tool_calls_count: u32,
) -> Option<astra_services::session_journal::ToolOutcomeSummary> {
    if !aggregate.is_complete_for(tool_calls_count) {
        return None;
    }
    let classes = aggregate.result_classes;
    let outcomes = astra_services::session_journal::ToolOutcomeSummary {
        requested: aggregate.attempted,
        executed: classes
            .succeeded
            .saturating_add(classes.failed)
            .saturating_add(classes.started_unknown),
        succeeded: classes.succeeded,
        failed: classes.failed,
        started_unknown: classes.started_unknown,
        unknown: classes.unknown,
        rejected: classes.rejected,
        reused: classes.reused,
        suppressed: classes.suppressed,
        deferred: 0,
    };
    outcomes.is_consistent().then_some(outcomes)
}

impl StreamResult {
    /// Project the complete run-total ledger into the durable journal shape.
    /// Per-call records may be absent or only cover the Edge wrapper for a
    /// Server-owned run, so every CLI entrypoint must use this aggregate when
    /// it is internally complete.
    pub(crate) fn canonical_tool_outcomes(
        &self,
    ) -> Option<astra_services::session_journal::ToolOutcomeSummary> {
        canonical_tool_outcomes(self.tool_ledger_aggregate, self.tool_calls_count)
    }

    pub(crate) fn apply_canonical_tool_outcomes(
        &self,
        event: &mut astra_services::session_journal::JournalEvent,
    ) {
        // with_tool_calls may have derived totals from a partial Edge detail
        // window. Replace that inference even when canonical facts are absent.
        let outcomes = self.canonical_tool_outcomes();
        event.tool_count = outcomes.as_ref().map(|outcomes| outcomes.executed);
        event.tool_outcomes = outcomes;
    }

    /// User input that should represent this committed turn in durable history.
    ///
    /// The runtime can apply user guidance while a turn is executing.
    /// Those messages are already appended to `final_messages` as prompt-facing
    /// user messages, so durable history must derive from final prompt history
    /// instead of only the original line submitted at turn start.
    pub(crate) fn effective_user_input(&self, primary_line: &str) -> String {
        if !self.applied_user_intents.is_empty() {
            return effective_user_input_from_applied_user_intents(
                primary_line,
                &self.applied_user_intents,
            );
        }
        effective_user_input_from_messages(primary_line, &self.final_messages)
    }

    /// Latest user instruction that should drive follow-up suggestions,
    /// relevance checks, and continuation anchors.
    pub(crate) fn latest_user_input(&self, primary_line: &str) -> String {
        if let Some(input) = self.applied_user_intents.last() {
            return input.content.clone();
        }
        latest_user_input_from_messages(primary_line, &self.final_messages)
    }
}

fn effective_user_input_from_applied_user_intents(
    primary_line: &str,
    inputs: &[AppliedStreamUserIntent],
) -> String {
    let primary = primary_line.trim();
    let mut parts = Vec::new();
    if !primary.is_empty() {
        parts.push(primary.to_string());
    }
    parts.extend(
        inputs
            .iter()
            .map(|input| input.content.trim())
            .filter(|content| !content.is_empty())
            .map(ToString::to_string),
    );
    parts.join("\n\n")
}

fn effective_user_input_from_messages(
    primary_line: &str,
    messages: &[serde_json::Value],
) -> String {
    user_inputs_from_current_turn(primary_line, messages).join("\n\n")
}

fn latest_user_input_from_messages(primary_line: &str, messages: &[serde_json::Value]) -> String {
    user_inputs_from_current_turn(primary_line, messages)
        .last()
        .cloned()
        .unwrap_or_default()
}

fn user_inputs_from_current_turn(
    primary_line: &str,
    messages: &[serde_json::Value],
) -> Vec<String> {
    let primary = primary_line.trim();
    if primary.is_empty() {
        return Vec::new();
    }
    let measure_history_work = astra_core::history_work::instrumentation_enabled();
    let mut projected_bytes = 0_u64;
    let user_contents = messages
        .iter()
        .filter_map(|message| {
            if !astra_turn_types::is_human_user_message(message) {
                return None;
            }
            let content = message.get("content")?.as_str()?.trim();
            (!content.is_empty()).then(|| {
                if measure_history_work {
                    projected_bytes = projected_bytes
                        .saturating_add(content.len().try_into().unwrap_or(u64::MAX));
                }
                content.to_string()
            })
        })
        .collect::<Vec<_>>();
    if measure_history_work {
        astra_core::history_work::record_operation(
            astra_core::history_work::HistoryWorkSite::CliTurnUserInputProjection,
            projected_bytes,
            messages.len().try_into().unwrap_or(u64::MAX),
            0,
        );
    }

    let Some(start) = user_contents
        .iter()
        .rposition(|content| content.trim() == primary)
    else {
        return vec![primary.to_string()];
    };

    user_contents[start..].to_vec()
}

#[cfg(test)]
mod user_input_tests {
    use super::{
        AppliedStreamUserIntent, effective_user_input_from_applied_user_intents,
        effective_user_input_from_messages, latest_user_input_from_messages,
    };
    use serde_json::json;

    #[test]
    fn effective_user_input_prefers_structured_deferred_events() {
        let inputs = vec![
            AppliedStreamUserIntent {
                intent_id: "intent-2".into(),
                delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
                status: astra_turn_types::UserIntentStatus::Applied,
                event_index: 4,
                content: "2".to_string(),
            },
            AppliedStreamUserIntent {
                intent_id: "intent-3".into(),
                delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
                status: astra_turn_types::UserIntentStatus::Applied,
                event_index: 5,
                content: "3".to_string(),
            },
        ];

        assert_eq!(
            effective_user_input_from_applied_user_intents("1", &inputs),
            "1\n\n2\n\n3"
        );
    }

    #[test]
    fn remote_guidance_reconciles_only_its_owned_slice_by_identity() {
        use astra_turn_types::{UserIntentDelivery, UserIntentStatus};
        let intent = |id: &str, index, status| AppliedStreamUserIntent {
            intent_id: id.into(),
            delivery: UserIntentDelivery::GuideCurrentRun,
            status,
            event_index: index,
            content: "same text".into(),
        };
        let live = vec![intent("second", 20, UserIntentStatus::Applied)];
        let older_group = json!({"role":"user","content":"earlier grouped guidance"});
        let mut messages = vec![
            older_group.clone(),
            json!({"role":"user","content":"opening"}),
        ];
        messages.extend(super::remote_guidance_messages("root", &live));
        messages.push(json!({"role":"assistant","content":"answer"}));
        let mut transcript = messages.clone();
        let projection = super::RemoteGuidanceProjection {
            run_id: "root".into(),
            message_start: 2,
            transcript_start: 2,
            projected_count: 1,
        };
        let intents = vec![
            live[0].clone(),
            intent("first", 10, UserIntentStatus::Applied),
            intent("second", 20, UserIntentStatus::Applied),
            intent("returned", 30, UserIntentStatus::Returned),
        ];
        assert!(projection.reconcile(&mut messages, &mut transcript, &intents));
        assert_eq!(messages, transcript);
        assert_eq!(messages[0], older_group);
        assert_eq!(messages.len(), 5);
        assert_eq!(messages[2]["content"], "same text");
        assert_eq!(messages[3]["content"], "same text");
        assert_eq!(
            astra_turn_types::turn_message_provenance(&messages[2])
                .unwrap()
                .unwrap()
                .turn_chain_id,
            "first"
        );
        assert_eq!(messages[4]["content"], "answer");

        let before = messages.clone();
        let wrong_root = super::RemoteGuidanceProjection {
            run_id: "another-root".into(),
            ..projection
        };
        assert!(!wrong_root.reconcile(&mut messages, &mut transcript, &intents));
        assert_eq!(messages, before);
    }

    #[test]
    fn effective_user_input_includes_deferred_messages_after_primary_line() {
        let messages = vec![
            json!({"role": "user", "content": "old"}),
            json!({"role": "assistant", "content": "old answer"}),
            json!({"role": "user", "content": "1"}),
            json!({"role": "assistant", "content": "working"}),
            json!({"role": "user", "content": "2"}),
        ];

        assert_eq!(effective_user_input_from_messages("1", &messages), "1\n\n2");
        assert_eq!(latest_user_input_from_messages("1", &messages), "2");
    }

    #[test]
    fn effective_user_input_excludes_user_role_runtime_authority() {
        let mut authority = json!({"role": "user", "content": "runtime settlement"});
        astra_turn_types::mark_append_only_required_context(
            &mut authority,
            "final_answer_settlement",
            astra_turn_types::RuntimeAuthorityLifetime::NextAssistantDecision,
        );
        let messages = vec![json!({"role": "user", "content": "real task"}), authority];

        assert_eq!(
            effective_user_input_from_messages("real task", &messages),
            "real task"
        );
        assert_eq!(
            latest_user_input_from_messages("real task", &messages),
            "real task"
        );
    }

    #[test]
    fn effective_user_input_uses_last_matching_primary_line() {
        let messages = vec![
            json!({"role": "user", "content": "repeat"}),
            json!({"role": "assistant", "content": "old answer"}),
            json!({"role": "user", "content": "repeat"}),
            json!({"role": "user", "content": "deferred"}),
        ];

        assert_eq!(
            effective_user_input_from_messages("repeat", &messages),
            "repeat\n\ndeferred"
        );
    }

    #[test]
    fn effective_user_input_falls_back_to_primary_when_history_was_compacted() {
        let messages = vec![json!({"role": "assistant", "content": "summary"})];

        assert_eq!(
            effective_user_input_from_messages("current", &messages),
            "current"
        );
    }
}

#[cfg(test)]
mod usage_attribution_tests {
    use super::UsageAttribution;

    #[test]
    fn primary_input_coverage_is_independent_of_output() {
        let mut events = vec![
            started_primary("primary"),
            finished_primary(
                "primary",
                Some(astra_turn_types::ExplainAnalyzeTokenUsageV1 {
                    basis: astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderExact,
                    fresh_input_tokens: Some(100),
                    cache_read_tokens: Some(900),
                    cache_creation_tokens: Some(0),
                    output_tokens: None,
                }),
            ),
            auxiliary_event(true, vec![]),
        ];
        let usage = UsageAttribution::from_explain_analyze_events(&events, None, false);
        assert!(usage.primary_input_complete);
        assert!(!usage.primary_complete);
        let projection = crate::cli::turn::turn_reporting::project_primary_usage(&usage, false);
        assert_eq!(
            crate::cli::turn::turn_reporting::format_primary_usage_summary(
                projection.fresh_input_tokens,
                projection.output_tokens,
                projection.cache_read_tokens,
                projection.cache_creation_tokens,
                projection.observed,
                projection.complete,
                projection.input_complete,
            )
            .as_deref(),
            Some("≥1.0k tokens · 90% cached")
        );
        assert!(
            !UsageAttribution::from_explain_analyze_events(&events, None, true)
                .primary_input_complete
        );
        events[1].usage.as_mut().unwrap().cache_creation_tokens = None;
        assert!(
            !UsageAttribution::from_explain_analyze_events(&events, None, false)
                .primary_input_complete
        );
    }

    fn finished_primary(
        node_id: &str,
        usage: Option<astra_turn_types::ExplainAnalyzeTokenUsageV1>,
    ) -> astra_turn_types::ExplainAnalyzeEventV1 {
        astra_turn_types::ExplainAnalyzeEventV1 {
            schema_version: astra_turn_types::EXPLAIN_ANALYZE_SCHEMA_VERSION,
            auxiliary_details: None,
            event_id: format!("{node_id}/finished"),
            run_id: "run-1".into(),
            turn_id: "turn-1".into(),
            node_id: node_id.into(),
            parent_node_id: None,
            dependency_node_ids: Vec::new(),
            producer_id: "test".into(),
            clock_domain_id: "clock-1".into(),
            kind: astra_turn_types::ExplainAnalyzeNodeKindV1::ProviderAttempt,
            round_index: Some(0),
            attempt_index: Some(0),
            label: "Model request · deepseek-flash".into(),
            transition: astra_turn_types::ExplainAnalyzeTransitionV1::Finished,
            elapsed_ms: 10,
            start_elapsed_ms: Some(0),
            duration_ms: Some(10),
            outcome: Some(astra_turn_types::ExplainAnalyzeOutcomeV1::Succeeded),
            decision_detail: None,
            usage,
            auxiliary_usage: None,
            context: None,
            coverage_gaps: Vec::new(),
        }
    }

    fn started_primary(node_id: &str) -> astra_turn_types::ExplainAnalyzeEventV1 {
        let mut event = finished_primary(node_id, None);
        event.event_id = format!("{node_id}/started");
        event.transition = astra_turn_types::ExplainAnalyzeTransitionV1::Started;
        event.elapsed_ms = 0;
        event.start_elapsed_ms = None;
        event.duration_ms = None;
        event.outcome = None;
        event.usage = None;
        event
    }

    fn auxiliary_attempt(
        attempt_id: &str,
        status: astra_turn_types::ExplainAnalyzeAuxiliaryUsageStatusV1,
        usage: Option<astra_turn_types::ExplainAnalyzeTokenUsageV1>,
    ) -> astra_turn_types::ExplainAnalyzeAuxiliaryAttemptV1 {
        astra_turn_types::ExplainAnalyzeAuxiliaryAttemptV1 {
            attempt_id: attempt_id.into(),
            usage_status: status,
            provider: "typesafe".into(),
            offering_id: "jev-offering".into(),
            model_name: "jev-1.13.0".into(),
            purpose: "introspection".into(),
            operation_id: "request_judgment".into(),
            usage,
        }
    }

    fn auxiliary_event(
        available: bool,
        attempts: Vec<astra_turn_types::ExplainAnalyzeAuxiliaryAttemptV1>,
    ) -> astra_turn_types::ExplainAnalyzeEventV1 {
        astra_turn_types::ExplainAnalyzeEventV1 {
            schema_version: astra_turn_types::EXPLAIN_ANALYZE_SCHEMA_VERSION,
            auxiliary_details: None,
            event_id: "auxiliary/turn/finished".into(),
            run_id: "run-1".into(),
            turn_id: "turn-1".into(),
            node_id: "turn".into(),
            parent_node_id: None,
            dependency_node_ids: Vec::new(),
            producer_id: "test".into(),
            clock_domain_id: "clock-1".into(),
            kind: astra_turn_types::ExplainAnalyzeNodeKindV1::Turn,
            round_index: None,
            attempt_index: None,
            label: "User turn".into(),
            transition: astra_turn_types::ExplainAnalyzeTransitionV1::Finished,
            elapsed_ms: 20,
            start_elapsed_ms: Some(0),
            duration_ms: Some(20),
            outcome: Some(astra_turn_types::ExplainAnalyzeOutcomeV1::Completed),
            decision_detail: None,
            usage: None,
            auxiliary_usage: Some(Box::new(astra_turn_types::ExplainAnalyzeAuxiliaryUsageV1 {
                available,
                truncated: false,
                attempts,
            })),
            context: None,
            coverage_gaps: Vec::new(),
        }
    }

    #[test]
    fn primary_and_auxiliary_usage_are_not_mixed() {
        let primary = finished_primary(
            "primary",
            Some(astra_turn_types::ExplainAnalyzeTokenUsageV1 {
                basis: astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderExact,
                fresh_input_tokens: Some(100),
                cache_read_tokens: Some(900),
                cache_creation_tokens: Some(20),
                output_tokens: Some(10),
            }),
        );
        let auxiliary = astra_turn_types::ExplainAnalyzeEventV1 {
            schema_version: astra_turn_types::EXPLAIN_ANALYZE_SCHEMA_VERSION,
            auxiliary_details: None,
            event_id: "turn/finished".into(),
            run_id: "run-1".into(),
            turn_id: "turn-1".into(),
            node_id: "turn".into(),
            parent_node_id: None,
            dependency_node_ids: Vec::new(),
            producer_id: "test".into(),
            clock_domain_id: "clock-1".into(),
            kind: astra_turn_types::ExplainAnalyzeNodeKindV1::Turn,
            round_index: None,
            attempt_index: None,
            label: "User turn".into(),
            transition: astra_turn_types::ExplainAnalyzeTransitionV1::Finished,
            elapsed_ms: 20,
            start_elapsed_ms: Some(0),
            duration_ms: Some(20),
            outcome: Some(astra_turn_types::ExplainAnalyzeOutcomeV1::Completed),
            decision_detail: None,
            usage: None,
            auxiliary_usage: Some(Box::new(astra_turn_types::ExplainAnalyzeAuxiliaryUsageV1 {
                available: true,
                truncated: false,
                attempts: vec![astra_turn_types::ExplainAnalyzeAuxiliaryAttemptV1 {
                    attempt_id: "aux-1".into(),
                    usage_status:
                        astra_turn_types::ExplainAnalyzeAuxiliaryUsageStatusV1::ProviderExact,
                    provider: "typesafe".into(),
                    offering_id: "jev-offering".into(),
                    model_name: "jev-1.13.0".into(),
                    purpose: "introspection".into(),
                    operation_id: "request_judgment".into(),
                    usage: Some(astra_turn_types::ExplainAnalyzeTokenUsageV1 {
                        basis: astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderExact,
                        fresh_input_tokens: Some(7),
                        cache_read_tokens: Some(3),
                        cache_creation_tokens: Some(0),
                        output_tokens: Some(2),
                    }),
                }],
            })),
            context: None,
            coverage_gaps: Vec::new(),
        };

        let attribution = UsageAttribution::from_explain_analyze_events(
            &[started_primary("primary"), primary, auxiliary],
            Some("deepseek-flash".into()),
            false,
        );
        let primary = attribution.primary.expect("primary usage");
        let auxiliary = attribution.auxiliary.expect("auxiliary usage");
        assert_eq!(primary.fresh_input_tokens, Some(100));
        assert_eq!(primary.cache_read_tokens, Some(900));
        assert_eq!(primary.known_total_tokens(), 1_030);
        assert_eq!(auxiliary.known_total_tokens(), 12);
        assert!(attribution.primary_complete);
        assert!(attribution.auxiliary_complete);
        let summary = attribution.auxiliary_summary().expect("aux summary");
        assert!(summary.contains("Jev (jev-1.13.0)"));
        assert!(summary.contains("request_judgment"));
        assert!(summary.contains("in 7"));
        assert!(summary.contains("out 2"));
    }

    #[test]
    fn timing_coverage_gaps_do_not_invalidate_complete_token_usage() {
        let primary = finished_primary(
            "primary",
            Some(astra_turn_types::ExplainAnalyzeTokenUsageV1 {
                basis: astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderExact,
                fresh_input_tokens: Some(100),
                cache_read_tokens: Some(900),
                cache_creation_tokens: Some(0),
                output_tokens: Some(10),
            }),
        );
        let mut terminal = auxiliary_event(true, Vec::new());
        terminal.auxiliary_usage = None;
        terminal.coverage_gaps = vec![
            astra_turn_types::ExplainAnalyzeCoverageGapV1::ApprovalWaitIntervals,
            astra_turn_types::ExplainAnalyzeCoverageGapV1::ChildRunIntervals,
            astra_turn_types::ExplainAnalyzeCoverageGapV1::FirstTokenLatency,
            astra_turn_types::ExplainAnalyzeCoverageGapV1::ProviderRetryBackoff,
            astra_turn_types::ExplainAnalyzeCoverageGapV1::ToolIoWaitIntervals,
            astra_turn_types::ExplainAnalyzeCoverageGapV1::UserInputWaitIntervals,
        ];

        let attribution = UsageAttribution::from_explain_analyze_events(
            &[started_primary("primary"), primary, terminal],
            Some("deepseek-flash".into()),
            false,
        );

        assert!(
            attribution.primary_complete,
            "timing coverage is independent from provider token coverage"
        );
    }

    #[test]
    fn timing_coverage_gaps_do_not_hide_missing_token_lanes() {
        let missing_usage = finished_primary("primary", None);
        let mut terminal = auxiliary_event(true, Vec::new());
        terminal.auxiliary_usage = None;
        terminal.coverage_gaps = vec![
            astra_turn_types::ExplainAnalyzeCoverageGapV1::FirstTokenLatency,
            astra_turn_types::ExplainAnalyzeCoverageGapV1::ToolIoWaitIntervals,
        ];

        let attribution = UsageAttribution::from_explain_analyze_events(
            &[started_primary("primary"), missing_usage, terminal],
            Some("deepseek-flash".into()),
            false,
        );

        assert!(!attribution.primary_complete);
    }

    #[test]
    fn later_scope_without_terminal_cannot_inherit_prior_completion() {
        let first_primary = finished_primary(
            "primary-first",
            Some(astra_turn_types::ExplainAnalyzeTokenUsageV1 {
                basis: astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderExact,
                fresh_input_tokens: Some(100),
                cache_read_tokens: Some(900),
                cache_creation_tokens: Some(0),
                output_tokens: Some(10),
            }),
        );
        let first_terminal = auxiliary_event(true, Vec::new());
        let mut second_started = started_primary("primary-second");
        let mut second_primary = finished_primary(
            "primary-second",
            Some(astra_turn_types::ExplainAnalyzeTokenUsageV1 {
                basis: astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderExact,
                fresh_input_tokens: Some(120),
                cache_read_tokens: Some(880),
                cache_creation_tokens: Some(0),
                output_tokens: Some(11),
            }),
        );
        // A retry/resume can keep the logical turn id while opening a new
        // physical clock scope. The second provider request finished, but
        // the executor exited before the second Turn terminal was emitted.
        second_started.clock_domain_id = "clock-2".into();
        second_primary.clock_domain_id = "clock-2".into();

        let attribution = UsageAttribution::from_explain_analyze_events(
            &[
                started_primary("primary-first"),
                first_primary,
                first_terminal,
                second_started,
                second_primary,
            ],
            Some("deepseek-flash".into()),
            false,
        );

        assert!(!attribution.primary_complete);
        assert!(attribution.auxiliary_capture_missing);
        assert!(!attribution.auxiliary_complete);
    }

    #[test]
    fn partial_auxiliary_capture_keeps_known_lanes_and_association() {
        let exact = auxiliary_attempt(
            "aux-exact",
            astra_turn_types::ExplainAnalyzeAuxiliaryUsageStatusV1::ProviderExact,
            Some(astra_turn_types::ExplainAnalyzeTokenUsageV1 {
                basis: astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderExact,
                fresh_input_tokens: Some(7),
                cache_read_tokens: Some(3),
                cache_creation_tokens: Some(0),
                output_tokens: Some(2),
            }),
        );
        let unavailable = auxiliary_attempt(
            "aux-unavailable",
            astra_turn_types::ExplainAnalyzeAuxiliaryUsageStatusV1::Unavailable,
            None,
        );
        let attribution = UsageAttribution::from_explain_analyze_events(
            &[auxiliary_event(true, vec![exact, unavailable])],
            None,
            false,
        );

        assert!(!attribution.auxiliary_complete);
        assert!(!attribution.auxiliary_capture_unavailable);
        assert_eq!(
            attribution
                .auxiliary
                .expect("known auxiliary lane")
                .known_total_tokens(),
            12
        );
        let summary = attribution.auxiliary_summary().expect("aux summary");
        assert!(summary.contains("Jev (jev-1.13.0) · request_judgment"));
        assert!(summary.contains("12 tokens"));
        assert!(summary.contains("capture partial"));
    }

    #[test]
    fn degraded_explain_capture_never_claims_complete_auxiliary_usage() {
        let exact = auxiliary_attempt(
            "aux-exact",
            astra_turn_types::ExplainAnalyzeAuxiliaryUsageStatusV1::ProviderExact,
            Some(astra_turn_types::ExplainAnalyzeTokenUsageV1 {
                basis: astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderExact,
                fresh_input_tokens: Some(7),
                cache_read_tokens: Some(3),
                cache_creation_tokens: Some(0),
                output_tokens: Some(2),
            }),
        );
        let attribution = UsageAttribution::from_explain_analyze_events(
            &[auxiliary_event(true, vec![exact])],
            None,
            true,
        );

        assert!(!attribution.auxiliary_complete);
        assert!(
            attribution
                .auxiliary_summary()
                .is_some_and(|summary| summary.contains("capture partial"))
        );
    }

    #[test]
    fn degraded_capture_is_retained_without_numeric_usage() {
        let attribution = UsageAttribution::from_explain_analyze_events(
            &[started_primary("primary")],
            Some("deepseek-flash".into()),
            true,
        );

        assert!(attribution.capture_degraded);
        assert!(attribution.has_observed_state());
        assert!(!attribution.primary_complete);
    }

    #[test]
    fn unavailable_auxiliary_snapshot_is_not_rendered_as_zero_calls() {
        let attribution = UsageAttribution::from_explain_analyze_events(
            &[auxiliary_event(false, Vec::new())],
            None,
            false,
        );

        assert!(attribution.auxiliary_capture_unavailable);
        assert_eq!(
            attribution.auxiliary_summary().as_deref(),
            Some("Auxiliary usage · capture unavailable · no calls reported")
        );
    }

    #[test]
    fn empty_auxiliary_snapshot_means_zero_calls() {
        let attribution = UsageAttribution::from_explain_analyze_events(
            &[auxiliary_event(true, Vec::new())],
            None,
            false,
        );

        assert!(!attribution.auxiliary_capture_unavailable);
        assert!(!attribution.auxiliary_capture_missing);
        assert_eq!(
            attribution.auxiliary_summary().as_deref(),
            Some("Auxiliary usage · no calls reported")
        );
    }

    #[test]
    fn missing_auxiliary_snapshot_is_not_rendered_as_zero_calls() {
        let mut terminal = auxiliary_event(true, Vec::new());
        terminal.auxiliary_usage = None;
        let attribution = UsageAttribution::from_explain_analyze_events(&[terminal], None, false);

        assert!(attribution.auxiliary_capture_missing);
        assert_eq!(
            attribution.auxiliary_summary().as_deref(),
            Some("Auxiliary usage · capture unavailable · no snapshot")
        );
    }

    #[test]
    fn auxiliary_conflict_remains_visible_without_surviving_attempts() {
        let first = auxiliary_event(true, Vec::new());
        let mut conflicting = auxiliary_event(false, Vec::new());
        conflicting.event_id = first.event_id.clone();
        let attribution =
            UsageAttribution::from_explain_analyze_events(&[first, conflicting], None, false);

        assert!(attribution.auxiliary_capture_conflicted);
        assert_eq!(attribution.auxiliary_attempts, 0);
        assert_eq!(
            attribution.auxiliary_summary().as_deref(),
            Some("Auxiliary usage · capture unavailable · conflicting facts")
        );
    }

    #[test]
    fn partial_primary_capture_preserves_known_lanes_without_claiming_complete() {
        let partial = finished_primary(
            "primary",
            Some(astra_turn_types::ExplainAnalyzeTokenUsageV1 {
                basis: astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderPartial,
                fresh_input_tokens: Some(100),
                cache_read_tokens: Some(900),
                cache_creation_tokens: None,
                output_tokens: Some(10),
            }),
        );
        let mut terminal = auxiliary_event(true, Vec::new());
        terminal.event_id = "turn/terminal".into();
        terminal.auxiliary_usage = None;
        let attribution = UsageAttribution::from_explain_analyze_events(
            &[started_primary("primary"), partial, terminal],
            Some("deepseek-flash".into()),
            false,
        );

        let primary = attribution.primary.expect("known primary lanes");
        assert_eq!(primary.fresh_input_tokens, Some(100));
        assert_eq!(primary.cache_read_tokens, Some(900));
        assert_eq!(primary.output_tokens, Some(10));
        assert_eq!(primary.cache_creation_tokens, None);
        assert!(!attribution.primary_complete);
    }

    #[test]
    fn no_explain_evidence_does_not_infer_primary_attribution() {
        let attribution = UsageAttribution::from_explain_analyze_events(
            &[],
            Some("deepseek-flash".into()),
            false,
        );

        assert!(attribution.primary.is_none());
        assert!(!attribution.primary_complete);
        assert!(attribution.primary_model.is_none());
    }
}

impl Default for StreamResult {
    fn default() -> Self {
        Self {
            turn_diagnostics: None,
            session_id: None,
            run_id: None,
            chat_action_admitted: false,
            recorded_run_output: Default::default(),
            observed_run_terminal: None,
            cancel_context_not_saved: None,
            session_persistence_error: None,
            local_continuation_omitted: false,
            full_text: String::new(),
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            usage_attribution: UsageAttribution::default(),
            qualified_usage: None,
            tool_calls_count: 0,
            tool_ledger_aggregate: Default::default(),
            visible_tools: vec![],
            selected_skills: vec![],
            tools_used: vec![],
            tool_call_records: vec![],
            budget_used: 0,
            budget_pressure: 0.0,
            stall_events: vec![],
            verdict_events: vec![],
            tool_health_export: vec![],
            last_heavy_checkpoint: None,
            ttft_ms: None,
            context_ms: None,
            memoria_ms: None,
            routing_domain_hint: None,
            pending_context_assembly_trace: None,
            turn_observability_events: Vec::new(),
            llm_rounds: None,
            token_usage_coverage: Default::default(),
            interruption: None,
            final_state: "completed".to_string(),
            interruption_kind: None,
            server_terminal_unverified: false,
            server_terminal_authoritative: false,
            tool_record_coverage_partial: false,
            final_messages: Vec::new(),
            deferred_tool_activations: Vec::new(),
            run_transcript_messages: Vec::new(),
            applied_user_intents: Vec::new(),
            remote_guidance_projection: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{PartialTurnData, apply_partial_turn_data_to_error_event};
    use astra_services::session_journal::{JournalEvent, ToolCallRecord};

    #[test]
    fn unknown_receipt_preserves_known_start_and_unknown_outcomes() {
        let aggregate = astra_turn_types::tool_ledger_receipt::ToolLedgerCanonicalAggregate {
            attempted: 3,
            terminal: 3,
            unresolved: 0,
            result_classes: astra_turn_types::tool_ledger_receipt::ToolLedgerResultClassCounts {
                unknown: 1,
                started_unknown: 1,
                succeeded: 1,
                ..Default::default()
            },
            consistent: true,
        };
        let summary = super::canonical_tool_outcomes(aggregate, 3).unwrap();
        assert_eq!(
            (
                summary.requested,
                summary.executed,
                summary.failed,
                summary.unknown,
                summary.started_unknown
            ),
            (3, 2, 0, 1, 1)
        );
    }

    #[test]
    #[serial_test::serial]
    fn server_ledger_failure_survives_journal_projection_without_details() {
        use astra_services::session_journal::{JournalWriter, ProcessJournalDirGuard};
        use astra_turn_types::tool_ledger_receipt::{
            ToolLedgerCanonicalAggregate, ToolLedgerResultClassCounts,
        };

        let root = tempfile::tempdir().unwrap();
        let _journal = ProcessJournalDirGuard::new(root.path());
        for failed in [false, true] {
            let session = if failed {
                "failed-ledger"
            } else {
                "successful-ledger"
            };
            let result = super::StreamResult {
                tool_calls_count: 1,
                tool_ledger_aggregate: ToolLedgerCanonicalAggregate {
                    attempted: 1,
                    terminal: 1,
                    unresolved: 0,
                    result_classes: ToolLedgerResultClassCounts {
                        succeeded: u32::from(!failed),
                        failed: u32::from(failed),
                        ..Default::default()
                    },
                    consistent: true,
                },
                ..Default::default()
            };
            let mut event = JournalEvent::turn(Some(session), 1, None, "task", "done", 0, 0, 0, 0);
            result.apply_canonical_tool_outcomes(&mut event);
            JournalWriter::new(session).unwrap().append(&event).unwrap();
            let digest = crate::cli::journal_digest::build_digest(
                session,
                crate::cli::journal_digest::DigestFocus::All,
            )
            .unwrap();
            assert_eq!(
                digest.aggregates.reported_root_ledger_failed_executions,
                u64::from(failed)
            );
            assert_eq!(digest.aggregates.observed_root_tool_failures, 0);
            assert!(!digest.aggregates.root_tool_totals_complete);
        }
    }

    fn tool_record(name: &str, result_preview: Option<&str>) -> ToolCallRecord {
        ToolCallRecord {
            name: name.into(),
            ok: true,
            ms: 0,
            error: None,
            input_bytes: None,
            output_bytes: None,
            args_preview: None,
            result_preview: result_preview.map(str::to_string),
            file_path: None,
            surgically_removed: None,
            original_tool_name: None,
            ..Default::default()
        }
    }

    #[test]
    fn apply_partial_turn_data_to_error_event_copies_filtered_metrics() {
        let partial = PartialTurnData {
            tool_call_records: vec![
                tool_record(
                    "bash",
                    Some("Skipped: the skill already completed this work."),
                ),
                tool_record("read_file", Some("contents")),
            ],
            tools_used: vec!["read_file".into()],
            run_id: Some("run-123".into()),
            prompt_tokens: 42,
            completion_tokens: 21,
            cache_read_tokens: 9,
            cache_creation_tokens: 4,
            tool_calls_count: 1,
            ..Default::default()
        };
        let mut event = JournalEvent::turn_error(Some("s1"), 1, None, "hi", "boom", 5);

        apply_partial_turn_data_to_error_event(&mut event, &partial);

        assert!(event.tool_count.is_none());
        assert!(event.tool_outcomes.is_none());
        assert_eq!(
            event.tools_used.as_deref(),
            Some(&["read_file".to_string()][..])
        );
        assert_eq!(event.tokens_in, None);
        assert_eq!(event.tokens_out, None);
        assert_eq!(event.cache_read_tokens, None);
        assert_eq!(event.cache_creation_tokens, None);
        assert_eq!(event.tool_calls.as_ref().map(Vec::len), Some(2));
        assert_eq!(event.metadata.as_ref().unwrap()["run_id"], "run-123");
    }

    #[test]
    fn failed_turn_usage_round_trips_through_ingestion_without_promoting_partial_counts() {
        use astra_turn_types::CanonicalTokenUsage;
        for qualified in [
            None,
            Some(CanonicalTokenUsage::new(None, None, None, None).unwrap()),
            Some(CanonicalTokenUsage::new(Some(17), Some(2), Some(0), Some(3)).unwrap()),
        ] {
            let partial = PartialTurnData {
                prompt_tokens: 99,
                completion_tokens: 42,
                qualified_usage: qualified,
                ..Default::default()
            };
            let mut event = JournalEvent::turn_error(Some("s1"), 1, None, "hi", "boom", 5);
            apply_partial_turn_data_to_error_event(&mut event, &partial);
            let ingestion =
                astra_services::event_ingestion::IngestionEvent::from_journal_event(&event, "user")
                    .unwrap();
            assert_eq!(
                ingestion.token_usage,
                qualified.map(|usage| usage.to_json())
            );
        }
        let mut old = JournalEvent::turn_error(Some("s1"), 1, None, "hi", "boom", 5);
        old.tokens_in = Some(99);
        old.tokens_out = Some(42);
        let ingestion =
            astra_services::event_ingestion::IngestionEvent::from_journal_event(&old, "user")
                .unwrap();
        assert_eq!(ingestion.token_usage, None);
    }
}
