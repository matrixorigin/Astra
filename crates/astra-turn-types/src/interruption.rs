//! Structured interruption records for resumable session recovery.
//!
//! Every early-exit path in the agentic loop (budget exhaustion, rate limiting,
//! cancellation, context overflow, auth failure, critical verdict) produces an
//! [`InterruptionRecord`] that captures *why* the loop stopped and *what* the
//! caller should do to resume. This record is persisted to both the heavy
//! checkpoint and the session journal, giving downstream consumers (CLI resume,
//! API continuation, observability) a machine-readable interruption contract.

use serde::{Deserialize, Serialize};

/// Classification of why the agentic loop was interrupted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InterruptionKind {
    /// Inner-loop turn budget exhausted (`remaining_turns == 0`).
    BudgetExhausted,
    /// The loop reached a terminal state but never produced a final answer.
    EmptyCompletion,
    /// Per-turn input token limit exceeded.
    TokenBudgetExceeded,
    /// LLM API returned 429 / TPM / RPM limit.
    RateLimited,
    /// Rate-limit cooldown rejected further requests.
    CooldownRejected,
    /// User cancelled via flag or cancellation token.
    UserCancelled,
    /// LLM context window overflow (prompt too long).
    ContextOverflow,
    /// Authentication or credential failure (401 / unauthorized).
    AuthFailure,
    /// TurnGuard verdict reached critical severity.
    CriticalVerdict,
    /// Approval rejected after tool progress.
    ApprovalRejected,
    /// Server overload (503 / 529).
    ServerOverload,
    /// Streaming transport failed after retry/recovery attempts.
    StreamTransport,
    /// Streaming response went idle and retry/recovery did not complete.
    StreamIdle,
    /// One physical provider inference exceeded its deadline. The run itself
    /// may still have capacity for a bounded convergence step.
    ProviderDeadline,
    /// The provider reported a failure without a more specific cause.
    ProviderFailure,
    /// Harness verifier returned Fatal → session blocked.
    HarnessBlocked,
    /// Harness debug breakpoint hit → session paused.
    HarnessPaused,
    /// Generic legacy interruption marker from pre-structured agent result paths.
    Interrupted,
    /// The model produced a terminal response, but structured tool/runtime
    /// evidence shows the requested execution did not complete.
    ExecutionIncomplete,
    /// Executor task/channel disappeared before a terminal result was delivered.
    ExecutorDropped,
}

impl InterruptionKind {
    /// Human-readable label for display.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::BudgetExhausted => "budget_exhausted",
            Self::EmptyCompletion => "empty_completion",
            Self::TokenBudgetExceeded => "token_budget_exceeded",
            Self::RateLimited => "rate_limited",
            Self::CooldownRejected => "cooldown_rejected",
            Self::UserCancelled => "user_cancelled",
            Self::ContextOverflow => "context_overflow",
            Self::AuthFailure => "auth_failure",
            Self::CriticalVerdict => "critical_verdict",
            Self::ApprovalRejected => "approval_rejected",
            Self::ServerOverload => "server_overload",
            Self::StreamTransport => "stream_transport",
            Self::StreamIdle => "stream_idle",
            Self::ProviderDeadline => "provider_deadline",
            Self::ProviderFailure => "provider_failure",
            Self::HarnessBlocked => "harness_blocked",
            Self::HarnessPaused => "harness_paused",
            Self::Interrupted => "interrupted",
            Self::ExecutionIncomplete => "execution_incomplete",
            Self::ExecutorDropped => "executor_dropped",
        }
    }

    #[must_use]
    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "budget_exhausted" => Some(Self::BudgetExhausted),
            "empty_completion" => Some(Self::EmptyCompletion),
            "token_budget_exceeded" => Some(Self::TokenBudgetExceeded),
            "rate_limited" => Some(Self::RateLimited),
            "cooldown_rejected" => Some(Self::CooldownRejected),
            "user_cancelled" => Some(Self::UserCancelled),
            "context_overflow" => Some(Self::ContextOverflow),
            "auth_failure" => Some(Self::AuthFailure),
            "critical_verdict" => Some(Self::CriticalVerdict),
            "approval_rejected" => Some(Self::ApprovalRejected),
            "server_overload" => Some(Self::ServerOverload),
            "stream_transport" => Some(Self::StreamTransport),
            "stream_idle" => Some(Self::StreamIdle),
            "provider_deadline" => Some(Self::ProviderDeadline),
            "provider_failure" => Some(Self::ProviderFailure),
            "harness_blocked" => Some(Self::HarnessBlocked),
            "harness_paused" => Some(Self::HarnessPaused),
            "interrupted" => Some(Self::Interrupted),
            "execution_incomplete" => Some(Self::ExecutionIncomplete),
            "executor_dropped" => Some(Self::ExecutorDropped),
            _ => None,
        }
    }

    /// Whether progress made before this interruption is preserved and resumable.
    #[must_use]
    pub fn is_resumable(self) -> bool {
        match self {
            Self::BudgetExhausted
            | Self::EmptyCompletion
            | Self::TokenBudgetExceeded
            | Self::RateLimited
            | Self::CooldownRejected
            | Self::UserCancelled
            | Self::CriticalVerdict
            | Self::ServerOverload
            | Self::StreamTransport
            | Self::StreamIdle
            | Self::ProviderDeadline
            | Self::ProviderFailure
            | Self::Interrupted
            | Self::ExecutionIncomplete
            | Self::ExecutorDropped => true,
            Self::ContextOverflow => true, // resumable with compaction
            Self::AuthFailure => false,    // needs external credential refresh
            Self::ApprovalRejected => true,
            Self::HarnessBlocked => false,
            Self::HarnessPaused => true,
        }
    }

    /// Short user-facing state for surfaces that need a lifecycle label.
    ///
    /// Keep this separate from [`Self::label`]: `label` is the stable wire
    /// value, while this method is presentation copy and must never expose an
    /// internal reason code directly to users.
    #[must_use]
    pub fn user_status(self) -> &'static str {
        match self {
            Self::EmptyCompletion => "Needs final answer",
            Self::BudgetExhausted | Self::TokenBudgetExceeded => "Needs continuation",
            Self::RateLimited | Self::CooldownRejected | Self::ServerOverload => "Retry later",
            Self::UserCancelled => "Cancelled",
            Self::ContextOverflow => "Needs compaction",
            Self::AuthFailure => "Needs authentication",
            Self::CriticalVerdict | Self::HarnessBlocked => "Needs attention",
            Self::ApprovalRejected => "Approval declined",
            Self::StreamTransport | Self::StreamIdle => "Connection interrupted",
            Self::ProviderDeadline => "Model response deadline reached",
            Self::ProviderFailure => "Model provider error",
            Self::HarnessPaused => "Paused",
            Self::Interrupted => "Needs continuation",
            Self::ExecutionIncomplete => "Needs verification",
            Self::ExecutorDropped => "Needs verification",
        }
    }

    /// Human-readable explanation suitable for CLI, Web, and persisted
    /// interruption summaries.
    #[must_use]
    pub fn user_description(self) -> &'static str {
        match self {
            Self::BudgetExhausted => "The run reached its execution budget.",
            Self::EmptyCompletion => "The run stopped before producing a final answer.",
            Self::TokenBudgetExceeded => "The current request exceeded its input token budget.",
            Self::RateLimited => "The model provider is temporarily rate limited.",
            Self::CooldownRejected => "The model provider is still in its retry cooldown.",
            Self::UserCancelled => {
                "The run was cancelled. Any interrupted tool may still be running or may have partially executed; inspect its effects before retrying."
            }
            Self::ContextOverflow => "The conversation exceeded the model context window.",
            Self::AuthFailure => "The model provider rejected the current credentials.",
            Self::CriticalVerdict => "A runtime safety check stopped the run.",
            Self::ApprovalRejected => "A requested action was not approved.",
            Self::ServerOverload => "The model provider is temporarily overloaded.",
            Self::StreamTransport => "The model response connection failed.",
            Self::StreamIdle => "The model response stopped making progress.",
            Self::ProviderDeadline => "The current model response exceeded its inference deadline.",
            Self::ProviderFailure => {
                "The model provider reported an error before completing the response."
            }
            Self::HarnessBlocked => "The execution harness blocked the run.",
            Self::HarnessPaused => "The execution harness paused the run.",
            Self::Interrupted => "The run stopped before it completed.",
            Self::ExecutionIncomplete => "Some work remains unverified.",
            Self::ExecutorDropped => "The execution worker stopped before returning a result.",
        }
    }
}

/// Public, bounded reasons for an incomplete execution. These are facts, not
/// additional lifecycle states; raw provider/runtime diagnostics remain private.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InterruptionReason {
    OutputLimit,
    ExecutionSliceEnded,
    VerificationIncomplete,
    RequiredActionIncomplete,
    ToolNotSelected,
    EvidenceUnavailable,
    CompactionConvergenceStopped,
}

impl InterruptionReason {
    fn label(self) -> &'static str {
        match self {
            Self::OutputLimit => "output_limit",
            Self::ExecutionSliceEnded => "execution_slice_ended",
            Self::VerificationIncomplete => "verification_incomplete",
            Self::RequiredActionIncomplete => "required_action_incomplete",
            Self::ToolNotSelected => "tool_not_selected",
            Self::EvidenceUnavailable => "evidence_unavailable",
            Self::CompactionConvergenceStopped => "compaction_convergence_stopped",
        }
    }

    fn user_description(self) -> &'static str {
        match self {
            Self::OutputLimit => "The model response reached its output limit before completing.",
            Self::ExecutionSliceEnded => "The execution slice ended before the work completed.",
            Self::VerificationIncomplete => "A required verification did not complete.",
            Self::RequiredActionIncomplete => "A required action or result remains incomplete.",
            Self::ToolNotSelected => {
                "The model repeatedly requested an unselected tool. The tool did not run."
            }
            Self::EvidenceUnavailable => "The execution evidence could not be confirmed.",
            Self::CompactionConvergenceStopped => {
                "The run repeatedly compacted conversation history without making forward progress and was stopped."
            }
        }
    }
}

fn safe_reason_tag(reason: &str) -> bool {
    !reason.is_empty()
        && reason.len() <= 128
        && reason
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

fn deserialize_reason<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.filter(|reason| safe_reason_tag(reason)))
}

/// What the caller should do after an interruption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeAction {
    /// User can immediately send a new message to continue.
    ContinueImmediately,
    /// Retry later; the delay is present only when it is known.
    WaitAndRetry { delay_seconds: Option<u64> },
    /// External intervention required (e.g., credential refresh).
    RequiresIntervention { description: String },
    /// Context must be compacted before retry.
    CompactAndRetry,
    /// Session should be terminated; start a new one.
    StartNewSession,
}

/// Runtime mode the next turn should use when resuming this interruption.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ResumeMode {
    /// Resume normal execution under the user's next instruction.
    #[default]
    Continue,
    /// Do not broaden execution; synthesize preserved state into user-visible
    /// output.
    Settle,
}

impl ResumeMode {
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Continue => "continue",
            Self::Settle => "settle",
        }
    }

    #[must_use]
    pub fn default_for_interruption(kind: InterruptionKind) -> Self {
        match kind {
            InterruptionKind::EmptyCompletion => Self::Settle,
            _ => Self::Continue,
        }
    }

    fn from_json_value(value: Option<&serde_json::Value>, kind: &str) -> Self {
        value
            .and_then(|value| value.as_str())
            .and_then(|raw| match raw {
                "continue" => Some(Self::Continue),
                "settle" => Some(Self::Settle),
                _ => None,
            })
            .unwrap_or_else(|| {
                // Known kind → use its calibrated default. Unknown kind →
                // fail SAFE: Settle. Unknown means we cannot reason about
                // whether broadening execution is appropriate, and the
                // worst outcome of an unwarranted Settle is the next turn
                // re-broadens explicitly; the worst outcome of an
                // unwarranted Continue is the loop charges ahead with
                // execution authority on a state we don't understand.
                InterruptionKind::from_label(kind)
                    .map(Self::default_for_interruption)
                    .unwrap_or(Self::Settle)
            })
    }
}

/// Structured record of an agentic loop interruption.
///
/// Captures enough context for the next turn/session to understand what happened
/// and what to do. Persisted to checkpoint and journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InterruptionRecord {
    /// Classification of the interruption.
    pub kind: InterruptionKind,
    /// Safe, machine-readable detail when the interruption kind is broad.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_reason"
    )]
    pub reason: Option<String>,
    /// Recommended next action for the caller.
    pub resume_action: ResumeAction,
    /// Runtime execution mode for the next resumed turn.
    #[serde(default)]
    pub resume_mode: ResumeMode,
    /// Whether a heavy checkpoint was written before/during the interruption.
    pub has_checkpoint: bool,
    /// Number of tool calls completed before the interruption.
    pub tool_calls_completed: u32,
    /// Agentic turns completed before the interruption, when observed.
    pub turns_completed: Option<u32>,
    /// Remaining turns in the budget (0 for budget exhaustion).
    pub remaining_turns: u32,
    /// Optional error message from the provider/runtime.
    pub error_detail: Option<String>,
    /// Human-readable summary for the user.
    pub user_message: String,
    /// Optional stall-signal breadcrumb. Populated when the
    /// interruption is caused by a measurable loop-guard condition so
    /// the resumed session can see *why* it was cut (e.g.,
    /// `"single_tool_streak=18"`) and the LLM can self-correct on
    /// continuation. `None` for interruptions with no such signal
    /// (rate limits, auth failures, user cancellations).
    ///
    /// Backwards compatible: older persisted records without this
    /// field deserialize with `stall_signal = None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stall_signal: Option<String>,
    /// Explicit hard tool restrictions for the resumed turn.
    ///
    /// Loop-stall diagnostics must not populate this field: repeated reads or
    /// single-tool streaks are soft correction signals, not permission policy.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resume_restricted_tools: Vec<String>,
}

impl InterruptionRecord {
    /// Public terminal projection; internal diagnostics never cross this boundary.
    #[must_use]
    pub fn public_projection(&self) -> Self {
        let mut public = self.clone();
        public.error_detail = None;
        public.stall_signal = None;
        public.reason = public.reason.filter(|reason| safe_reason_tag(reason));
        public
    }

    /// Create a new interruption record.
    pub fn new(
        kind: InterruptionKind,
        resume_action: ResumeAction,
        state_summary: InterruptionStateSummary,
    ) -> Self {
        let user_message = Self::format_user_message(kind, &resume_action, &state_summary);
        let resume_mode = ResumeMode::default_for_interruption(kind);
        Self {
            kind,
            reason: None,
            resume_action,
            resume_mode,
            has_checkpoint: state_summary.has_checkpoint,
            tool_calls_completed: state_summary.tool_calls_completed,
            turns_completed: state_summary.turns_completed,
            remaining_turns: state_summary.remaining_turns,
            error_detail: state_summary.error_detail,
            user_message,
            stall_signal: state_summary.stall_signal,
            resume_restricted_tools: dedup_sorted_tool_names(
                &state_summary.resume_restricted_tools,
            ),
        }
    }

    /// Attach a public reason without exposing the private diagnostic text.
    #[must_use]
    pub fn with_reason(mut self, reason: InterruptionReason) -> Self {
        self.reason = Some(reason.label().to_string());
        self.user_message = match self.user_message.strip_prefix(self.kind.user_description()) {
            Some(rest) => format!("{}{rest}", reason.user_description()),
            None => format!("{} {}", reason.user_description(), self.user_message),
        };
        self
    }

    /// Attach a stall-signal breadcrumb (builder style). Typically
    /// called by the finalization layer when a loop-guard condition
    /// contributed to the interruption.
    #[must_use]
    pub fn with_stall_signal(mut self, signal: impl Into<String>) -> Self {
        self.stall_signal = Some(signal.into());
        self
    }

    /// Serialize to JSON for journal/checkpoint embedding.
    #[must_use]
    pub fn to_json(&self) -> serde_json::Value {
        let mut v = serde_json::json!({
            "kind": self.kind.label(),
            "resumable": self.kind.is_resumable(),
            "resume_action": self.resume_action,
            "resume_mode": self.resume_mode,
            "has_checkpoint": self.has_checkpoint,
            "tool_calls_completed": self.tool_calls_completed,
            "turns_completed": self.turns_completed,
            "remaining_turns": self.remaining_turns,
            "error_detail": self.error_detail,
            "user_message": self.user_message,
        });
        if let Some(reason) = self.reason.as_ref() {
            v["reason"] = serde_json::json!(reason);
        }
        if let Some(ref sig) = self.stall_signal
            && let Some(obj) = v.as_object_mut()
        {
            obj.insert(
                "stall_signal".to_string(),
                serde_json::Value::String(sig.clone()),
            );
        }
        if !self.resume_restricted_tools.is_empty()
            && let Some(obj) = v.as_object_mut()
        {
            obj.insert(
                "resume_restricted_tools".to_string(),
                serde_json::Value::Array(
                    self.resume_restricted_tools
                        .iter()
                        .cloned()
                        .map(serde_json::Value::String)
                        .collect(),
                ),
            );
        }
        v
    }

    fn format_user_message(
        kind: InterruptionKind,
        action: &ResumeAction,
        summary: &InterruptionStateSummary,
    ) -> String {
        let checkpoint_note = if summary.has_checkpoint {
            " Progress is saved."
        } else {
            ""
        };
        let tool_note = match (kind, summary.tool_calls_completed) {
            (InterruptionKind::ExecutorDropped, count) if count > 0 => {
                format!(" {count} tool call(s) were processed before the interruption.")
            }
            (InterruptionKind::ExecutionIncomplete, _) | (_, 0) => String::new(),
            (_, count) => format!(" {count} tool call(s) completed."),
        };
        let action_note = match (kind, action) {
            (InterruptionKind::ExecutionIncomplete, ResumeAction::ContinueImmediately) => {
                " Continue this session to resolve what remains.".to_string()
            }
            (InterruptionKind::ExecutorDropped, ResumeAction::ContinueImmediately) => {
                if summary.has_checkpoint {
                    " Review the saved progress and reconcile its state before retrying or continuing."
                        .to_string()
                } else {
                    " Review the available execution evidence before deciding whether to retry or continue; do not retry blindly."
                        .to_string()
                }
            }
            (_, ResumeAction::ContinueImmediately) => {
                " Continue this session to resume.".to_string()
            }
            (
                _,
                ResumeAction::WaitAndRetry {
                    delay_seconds: Some(delay_seconds),
                },
            ) => {
                format!(" Please wait ~{delay_seconds}s before retrying.")
            }
            (
                _,
                ResumeAction::WaitAndRetry {
                    delay_seconds: None,
                },
            ) => " Try again later, or choose another model.".to_string(),
            (_, ResumeAction::RequiresIntervention { description }) => {
                format!(" Action required: {description}")
            }
            (_, ResumeAction::CompactAndRetry) => {
                " Context will be compacted before retry.".to_string()
            }
            (_, ResumeAction::StartNewSession) => " Please start a new session.".to_string(),
        };
        let cause_note = match kind {
            InterruptionKind::BudgetExhausted
            | InterruptionKind::TokenBudgetExceeded
            | InterruptionKind::HarnessPaused => summary
                .stall_signal
                .as_deref()
                .and_then(summarize_stall_signal_for_user)
                .map(|s| format!(" Cause: {}.", s.cause)),
            InterruptionKind::ExecutionIncomplete => None,
            InterruptionKind::ExecutorDropped | InterruptionKind::Interrupted => {
                summary.error_detail.as_ref().map(|_| {
                    let cause = match kind {
                        InterruptionKind::ExecutorDropped => {
                            "the execution worker stopped before terminal evidence was delivered"
                        }
                        InterruptionKind::Interrupted => {
                            "the run ended while its terminal state was being reconciled"
                        }
                        _ => unreachable!("kind constrained by match arm"),
                    };
                    format!(" Cause: {cause}.")
                })
            }
            _ => None,
        }
        .unwrap_or_default();
        format!(
            "{}{tool_note}{checkpoint_note}{cause_note}{action_note}",
            kind.user_description()
        )
    }
}

/// Snapshot of loop state at interruption time (used to build `InterruptionRecord`).
#[derive(Debug, Clone, Default)]
pub struct InterruptionStateSummary {
    pub has_checkpoint: bool,
    pub tool_calls_completed: u32,
    pub turns_completed: Option<u32>,
    pub remaining_turns: u32,
    pub error_detail: Option<String>,
    /// Optional stall-signal breadcrumb. See
    /// [`InterruptionRecord::stall_signal`] for semantics. Leave `None`
    /// when no loop-guard condition was active at interruption time.
    pub stall_signal: Option<String>,
    /// Explicit hard tool restrictions when the session resumes.
    ///
    /// Do not use this for stall correction. Preserve `stall_signal` and let
    /// guidance steer the next turn without hiding generic tools.
    pub resume_restricted_tools: Vec<String>,
}

/// Dedup, trim, lowercase, and sort tool names for resume restriction lists.
///
/// Distinct from `astra_turn_core::tool_allowlist::normalize_tool_names` which returns
/// a [`HashSet`] and delegates to ASCII sanitization; this version preserves
/// order determinism via sort and is tailored for serialization into
/// interruption records.
fn dedup_sorted_tool_names(tools: &[String]) -> Vec<String> {
    let mut vec: Vec<String> = tools
        .iter()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    vec.sort();
    vec.dedup();
    vec
}

/// Extract resume restricted tools from an interruption JSON blob.
///
/// **Prefer the typed [`InterruptionRecord::resume_restricted_tools`] field**
/// when it is available.  This function exists for backward compatibility
/// with older checkpoints that only carry a `stall_signal` string.
///
/// Stall-derived restrictions from older checkpoints are intentionally ignored:
/// a stall is a correction signal, not a hard permission boundary. Explicit
/// hard restrictions can still be restored from interruption records that do
/// not carry a `stall_signal`.
#[must_use]
pub fn resume_restricted_tools_from_interruption_json(
    interruption_json: &serde_json::Value,
) -> Vec<String> {
    if interruption_json.get("stall_signal").is_some() {
        return Vec::new();
    }
    interruption_json
        .get("resume_restricted_tools")
        .and_then(|v| v.as_array())
        .map(|arr| {
            let names: Vec<String> = arr
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_string)
                .collect();
            dedup_sorted_tool_names(&names)
        })
        .unwrap_or_default()
}

fn parse_kv_stall_signal(signal: &str) -> std::collections::BTreeMap<&str, &str> {
    signal
        .split(';')
        .filter_map(|segment| segment.split_once('='))
        .map(|(key, value)| (key.trim(), value.trim()))
        .collect()
}

struct StallSummary {
    cause: String,
    correction: String,
}

fn summarize_stall_signal_for_user(signal: &str) -> Option<StallSummary> {
    if signal.starts_with("exploration_family=") {
        let kv = parse_kv_stall_signal(signal);
        if let (Some(family), Some(streak)) = (kv.get("exploration_family"), kv.get("streak")) {
            let (family_hint_cause, family_hint_correction) = match *family {
                "read" => (
                    "kept reopening files already in context",
                    "kept reopening files that were already in context",
                ),
                "search" => (
                    "kept expanding search instead of converging",
                    "kept expanding search instead of converging on a target",
                ),
                "diff" => (
                    "kept diff-scanning without switching to action",
                    "kept diff-scanning without switching to synthesis or action",
                ),
                _ => ("stayed inside one exploratory lane", ""),
            };
            let cause = format!(
                "the run stayed in the {family} exploration family for {streak} consecutive rounds and {family_hint_cause}"
            );
            let correction = if family_hint_correction.is_empty() {
                format!(
                    "synthesize what is already known after {streak} consecutive {family} exploration rounds, \
                     and switch tool families only if one specific fact is still missing"
                )
            } else {
                format!(
                    "reuse the evidence already gathered after {streak} consecutive {family} exploration rounds where the run {family_hint_correction}, \
                     and only fetch one specific missing fact if you still cannot finish"
                )
            };
            return Some(StallSummary { cause, correction });
        }
    }
    if signal.starts_with("single_tool_streak=") {
        let streak = signal.trim_start_matches("single_tool_streak=");
        return Some(StallSummary {
            cause: format!(
                "the run made {streak} consecutive rounds with only one tool call each"
            ),
            correction:
                "batch independent tool calls together and stop serializing reads, searches, or status checks when they can run in parallel"
                    .to_string(),
        });
    }
    None
}

/// Parsed fields from an interruption record, used to build resume guidance.
#[derive(Debug)]
struct ResumeInput<'j> {
    kind: &'j str,
    resume_mode: ResumeMode,
    turns: Option<u64>,
    tool_calls: u64,
    has_checkpoint: bool,
    user_msg: &'j str,
    stall_signal: Option<&'j str>,
    error_detail: Option<&'j str>,
    resume_restricted_tools: Vec<String>,
}

impl<'j> ResumeInput<'j> {
    fn from_json(v: &'j serde_json::Value) -> Option<Self> {
        let kind = v.get("kind")?.as_str()?;
        let resume_mode = ResumeMode::from_json_value(v.get("resume_mode"), kind);
        let turns = v.get("turns_completed").and_then(|x| x.as_u64());
        let tool_calls = v
            .get("tool_calls_completed")
            .and_then(|x| x.as_u64())
            .unwrap_or(0);
        let has_checkpoint = v
            .get("has_checkpoint")
            .and_then(|x| x.as_bool())
            .unwrap_or(false);
        let user_msg = v.get("user_message").and_then(|x| x.as_str()).unwrap_or("");
        let stall_signal = v.get("stall_signal").and_then(|x| x.as_str());
        let error_detail = v.get("error_detail").and_then(|x| x.as_str());
        let resume_restricted_tools = resume_restricted_tools_from_interruption_json(v);
        Some(Self {
            kind,
            resume_mode,
            turns,
            tool_calls,
            has_checkpoint,
            user_msg,
            stall_signal,
            error_detail,
            resume_restricted_tools,
        })
    }
}

/// Build a system-level resume guidance message from a persisted interruption record.
///
/// When a session is restored from a checkpoint that was written during an
/// interruption, this function produces a system message that tells the LLM
/// what happened and how to proceed. Injected at the top of the context
/// window so the model can adjust its plan accordingly.
///
/// Returns `None` if the interruption JSON is missing or unparseable.
#[must_use]
pub fn build_resume_guidance(interruption_json: &serde_json::Value) -> Option<String> {
    build_resume_guidance_with_context(interruption_json, None)
}

/// Like [`build_resume_guidance`] but accepts optional compaction context for
/// richer context-overflow recovery advice.
#[must_use]
pub fn build_resume_guidance_with_context(
    interruption_json: &serde_json::Value,
    compaction_context: Option<&CompactionResumeContext>,
) -> Option<String> {
    let inp = ResumeInput::from_json(interruption_json)?;
    let resumable = interruption_json
        .get("resumable")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if !resumable {
        return None;
    }

    let mut g = String::new();
    g.push_str("[RESUME CONTEXT] This session was previously interrupted.\n");
    g.push_str(
        "  Priority: The latest user message defines the current objective. Treat this checkpoint as preserved evidence, not as an instruction to resume the old objective. If the latest message asks for reflection, diagnosis, or different work, answer that request directly.\n",
    );
    use std::fmt::Write;
    writeln!(g, "  Reason: {}", inp.kind).ok();
    if let Some(turns) = inp.turns {
        writeln!(
            g,
            "  Progress: {turns} turn(s), {} tool call(s) completed",
            inp.tool_calls
        )
        .ok();
    } else {
        writeln!(
            g,
            "  Progress: turn count unknown, {} tool call(s) completed",
            inp.tool_calls
        )
        .ok();
    }
    if inp.has_checkpoint {
        g.push_str("  Checkpoint: saved — prior tool results are preserved in context\n");
    }

    if inp.resume_mode == ResumeMode::Settle {
        g.push_str(
            "  Action if the latest user request continues the interrupted work: enter settlement and synthesize the preserved evidence into a direct user-visible answer. Do not create new tasks, spawn agents, or use tools merely to complete that old objective. Otherwise, use the checkpoint only as evidence relevant to the latest request.\n",
        );
    } else {
        // Kind-specific advice
        match inp.kind {
            "budget_exhausted" | "token_budget_exceeded" => {
                g.push_str(
                    "  Action: Prioritize completing the most important remaining work first. \
                  Avoid exploratory tool calls — focus on delivering a result.\n",
                );
                if let Some(sig) = inp.stall_signal.and_then(summarize_stall_signal_for_user) {
                    writeln!(g, "  Cause: {}.", sig.cause).ok();
                    writeln!(g, "  Correction: {}.", sig.correction).ok();
                }
                if let Some(detail) = inp.error_detail.filter(|d| d.contains("Likely cause:")) {
                    writeln!(g, "  Runtime detail: {detail}").ok();
                }
            }
            "context_overflow" => {
                g.push_str(
                    "  Action: Context was compacted. Some older tool results may be \
                 summarized. Re-read any files you need before making edits.\n",
                );
                if let Some(ctx) = compaction_context.filter(|c| c.compaction_attempts > 0) {
                    write!(
                        g,
                        "  Compaction: {} attempt(s), ~{} tokens freed total",
                        ctx.compaction_attempts, ctx.total_tokens_freed
                    )
                    .ok();
                    if ctx.last_was_insufficient {
                        g.push_str(
                            " (last compaction was insufficient — context may still be tight)",
                        );
                    }
                    g.push('\n');
                    g.push_str(
                        "  Tip: Keep responses concise and avoid requesting large file dumps.\n",
                    );
                }
            }
            "user_cancelled" => g.push_str(
                "  Action: The user cancelled the previous run. Wait for their \
             instructions before proceeding.\n",
            ),
            "critical_verdict" => g.push_str(
                "  Action: The previous run was stopped by TurnGuard due to repeated \
             errors and stalls. Review what went wrong, try a different approach, \
             and avoid the tool patterns that caused failures.\n",
            ),
            "harness_paused" => g.push_str(
                "  Action: The previous run was paused by the harness due to a \
             read-heavy stall without any mutation. Reuse the evidence already \
             gathered and take one concrete next action: edit the relevant file, \
             run targeted verification, or explicitly report why the task cannot \
             be completed. If one specific fact is still missing, fetch only that \
             fact instead of reopening broad or overlapping reads.\n",
            ),
            "approval_rejected" => g.push_str(
                "  Action: Tool approvals were repeatedly denied. Use only read-only \
             tools or ask the user for explicit permission before attempting \
             write operations.\n",
            ),
            _ => {
                if !inp.user_msg.is_empty() {
                    writeln!(g, "  Detail: {}", inp.user_msg).ok();
                }
            }
        }
    }

    if !inp.resume_restricted_tools.is_empty() {
        writeln!(
            g,
            "  Resume guard: these tools are blocked on resume to avoid repeating the failed path: {}",
            inp.resume_restricted_tools.join(", ")
        )
        .ok();
    }

    Some(g)
}

/// Context about compaction history for enriching resume guidance.
#[derive(Debug, Clone, Default)]
pub struct CompactionResumeContext {
    /// How many compaction attempts were made before interruption.
    pub compaction_attempts: u32,
    /// Total tokens freed across all compaction attempts.
    pub total_tokens_freed: u64,
    /// Whether the last compaction was insufficient (still got a context error after).
    pub last_was_insufficient: bool,
}

/// The recovery block explains why replay stopped, separately from the
/// provider's decision. Only use validated fields in public instructions.
#[must_use]
pub fn provider_policy_guidance(details: &serde_json::Value) -> Option<String> {
    let message = astra_core::error_kind::ProviderStreamDiagnostic::from_value(
        &details["provider_diagnostic"],
    )?
    .policy_message()?;
    Some(format!(
        "{message} Review the request or ask the provider to investigate before retrying."
    ))
}

#[must_use]
pub fn interruption_from_error(
    error: &astra_core::ClassifiedError,
) -> Option<(InterruptionKind, ResumeAction)> {
    let (kind, action) = interruption_from_error_kind(error.kind)?;
    if kind == InterruptionKind::ProviderFailure
        && let Some(description) = error
            .details_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .as_ref()
            .and_then(provider_policy_guidance)
    {
        return Some((kind, ResumeAction::RequiresIntervention { description }));
    }
    Some((kind, action))
}

/// Map an [`ErrorKind`] to an [`InterruptionKind`] and [`ResumeAction`].
#[must_use]
pub fn interruption_from_error_kind(
    kind: astra_core::ErrorKind,
) -> Option<(InterruptionKind, ResumeAction)> {
    use astra_core::ErrorKind;
    match kind {
        ErrorKind::Auth => Some((
            InterruptionKind::AuthFailure,
            ResumeAction::RequiresIntervention {
                description: "API key or credentials are invalid — please refresh.".into(),
            },
        )),
        ErrorKind::RateLimit => Some((
            InterruptionKind::RateLimited,
            ResumeAction::WaitAndRetry {
                delay_seconds: None,
            },
        )),
        ErrorKind::ContextWindow => Some((
            InterruptionKind::ContextOverflow,
            ResumeAction::CompactAndRetry,
        )),
        ErrorKind::ServerError => Some((
            InterruptionKind::ServerOverload,
            ResumeAction::WaitAndRetry {
                delay_seconds: None,
            },
        )),
        ErrorKind::BudgetExhausted => Some((
            InterruptionKind::BudgetExhausted,
            ResumeAction::ContinueImmediately,
        )),
        ErrorKind::Cancelled => Some((
            InterruptionKind::UserCancelled,
            ResumeAction::ContinueImmediately,
        )),
        ErrorKind::StreamTransport | ErrorKind::Network => Some((
            InterruptionKind::StreamTransport,
            ResumeAction::ContinueImmediately,
        )),
        ErrorKind::StreamIdle => Some((
            InterruptionKind::StreamIdle,
            ResumeAction::ContinueImmediately,
        )),
        ErrorKind::ProviderFailure => Some((
            InterruptionKind::ProviderFailure,
            ResumeAction::ContinueImmediately,
        )),
        ErrorKind::ProviderDeadline => Some((
            InterruptionKind::ProviderDeadline,
            ResumeAction::ContinueImmediately,
        )),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── labels ──

    #[test]
    fn cancellation_warns_about_possible_partial_effects() {
        let message = InterruptionKind::UserCancelled.user_description();
        assert!(message.contains("may still be running"));
        assert!(message.contains("inspect its effects before retrying"));
    }

    #[test]
    fn interruption_kind_labels() {
        let kinds = [
            InterruptionKind::BudgetExhausted,
            InterruptionKind::EmptyCompletion,
            InterruptionKind::TokenBudgetExceeded,
            InterruptionKind::RateLimited,
            InterruptionKind::CooldownRejected,
            InterruptionKind::UserCancelled,
            InterruptionKind::ContextOverflow,
            InterruptionKind::AuthFailure,
            InterruptionKind::CriticalVerdict,
            InterruptionKind::ApprovalRejected,
            InterruptionKind::ServerOverload,
            InterruptionKind::StreamTransport,
            InterruptionKind::StreamIdle,
            InterruptionKind::ProviderDeadline,
            InterruptionKind::ProviderFailure,
            InterruptionKind::HarnessBlocked,
            InterruptionKind::HarnessPaused,
            InterruptionKind::Interrupted,
            InterruptionKind::ExecutorDropped,
        ];
        for kind in kinds {
            let label = kind.label();
            assert!(!label.is_empty(), "{kind:?} should have a label");
            assert!(
                label.chars().all(|c| c.is_ascii_lowercase() || c == '_'),
                "label should be snake_case: {label}"
            );
            assert_eq!(InterruptionKind::from_label(label), Some(kind));
        }
    }

    // ── is_resumable ──

    #[test]
    fn interruption_kind_is_resumable() {
        // resumable kinds
        assert!(InterruptionKind::BudgetExhausted.is_resumable());
        assert!(InterruptionKind::EmptyCompletion.is_resumable());
        assert!(InterruptionKind::RateLimited.is_resumable());
        assert!(InterruptionKind::UserCancelled.is_resumable());
        assert!(InterruptionKind::StreamTransport.is_resumable());
        assert!(InterruptionKind::StreamIdle.is_resumable());
        assert!(InterruptionKind::CriticalVerdict.is_resumable());
        assert!(InterruptionKind::ApprovalRejected.is_resumable());
        assert!(InterruptionKind::ServerOverload.is_resumable());
        assert!(InterruptionKind::CooldownRejected.is_resumable());
        assert!(InterruptionKind::Interrupted.is_resumable());
        assert!(InterruptionKind::ExecutorDropped.is_resumable());
        // non-resumable
        assert!(!InterruptionKind::AuthFailure.is_resumable());
        assert!(!InterruptionKind::HarnessBlocked.is_resumable());
    }

    // ── error_kind → interruption mapping ──

    #[test]
    fn error_kind_mapping() {
        // resumable mappings
        let cases: &[(astra_core::ErrorKind, InterruptionKind)] = &[
            (astra_core::ErrorKind::Auth, InterruptionKind::AuthFailure),
            (
                astra_core::ErrorKind::RateLimit,
                InterruptionKind::RateLimited,
            ),
            (
                astra_core::ErrorKind::ContextWindow,
                InterruptionKind::ContextOverflow,
            ),
            (
                astra_core::ErrorKind::ServerError,
                InterruptionKind::ServerOverload,
            ),
            (
                astra_core::ErrorKind::BudgetExhausted,
                InterruptionKind::BudgetExhausted,
            ),
            (
                astra_core::ErrorKind::Cancelled,
                InterruptionKind::UserCancelled,
            ),
            (
                astra_core::ErrorKind::StreamIdle,
                InterruptionKind::StreamIdle,
            ),
            (
                astra_core::ErrorKind::StreamTransport,
                InterruptionKind::StreamTransport,
            ),
            (
                astra_core::ErrorKind::Network,
                InterruptionKind::StreamTransport,
            ),
        ];
        for (ek, expected_kind) in cases {
            let (kind, _action) = interruption_from_error_kind(*ek)
                .unwrap_or_else(|| panic!("{ek:?} should map to an interruption"));
            assert_eq!(kind, *expected_kind, "mismatch for {ek:?}");
        }
        // specific action shape checks
        let (_, action) = interruption_from_error_kind(astra_core::ErrorKind::Auth).unwrap();
        assert!(matches!(action, ResumeAction::RequiresIntervention { .. }));
        let (_, action) = interruption_from_error_kind(astra_core::ErrorKind::RateLimit).unwrap();
        assert!(matches!(
            action,
            ResumeAction::WaitAndRetry {
                delay_seconds: None
            }
        ));
        let record = InterruptionRecord::new(
            InterruptionKind::RateLimited,
            action,
            InterruptionStateSummary::default(),
        );
        assert!(record.user_message.contains("Try again later"));
        assert!(!record.user_message.contains("30s"));
        let action_json = record.to_json()["resume_action"].clone();
        assert_eq!(
            action_json,
            serde_json::json!({"wait_and_retry":{"delay_seconds":null}})
        );
        assert_eq!(
            serde_json::from_value::<ResumeAction>(action_json).unwrap(),
            record.resume_action
        );
        let (_, action) =
            interruption_from_error_kind(astra_core::ErrorKind::ContextWindow).unwrap();
        assert!(matches!(action, ResumeAction::CompactAndRetry));
        let (_, action) = interruption_from_error_kind(astra_core::ErrorKind::ServerError).unwrap();
        assert!(matches!(
            action,
            ResumeAction::WaitAndRetry {
                delay_seconds: None
            }
        ));
        // non-interruptions
        let none_cases = [
            astra_core::ErrorKind::Unknown,
            astra_core::ErrorKind::ToolNotFound,
            astra_core::ErrorKind::ToolTimeout,
            astra_core::ErrorKind::InvalidRequest,
            astra_core::ErrorKind::ToolInvalidArgs,
            astra_core::ErrorKind::ResourceLimit,
            astra_core::ErrorKind::ToolRoundsExhausted,
            astra_core::ErrorKind::MissingModelSelection,
        ];
        for ek in none_cases {
            assert!(
                interruption_from_error_kind(ek).is_none(),
                "{ek:?} should be None"
            );
        }
    }

    // ── from_json_value ──

    #[test]
    fn from_json_value() {
        // unknown kind falls back to Settle
        assert_eq!(
            ResumeMode::from_json_value(None, "totally_unknown_kind_v9"),
            ResumeMode::Settle
        );
        assert_eq!(
            ResumeMode::from_json_value(
                Some(&serde_json::json!("not_a_known_mode")),
                "another_unknown_kind"
            ),
            ResumeMode::Settle
        );
        // known kinds use calibrated defaults
        assert_eq!(
            ResumeMode::from_json_value(None, "empty_completion"),
            ResumeMode::Settle
        );
        assert_eq!(
            ResumeMode::from_json_value(None, "budget_exhausted"),
            ResumeMode::Continue
        );
        assert_eq!(
            ResumeMode::from_json_value(None, "executor_dropped"),
            ResumeMode::Continue
        );
        // explicit value wins over kind default
        assert_eq!(
            ResumeMode::from_json_value(Some(&serde_json::json!("continue")), "empty_completion"),
            ResumeMode::Continue
        );
    }

    // ── record serialization & user messages ──

    #[test]
    fn record_serialization_and_user_messages() {
        // basic record round-trip
        let record = InterruptionRecord::new(
            InterruptionKind::BudgetExhausted,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary {
                has_checkpoint: true,
                tool_calls_completed: 5,
                turns_completed: Some(15),
                remaining_turns: 0,
                error_detail: None,
                stall_signal: None,
                resume_restricted_tools: Vec::new(),
            },
        );
        let json = record.to_json();
        assert_eq!(json["kind"], "budget_exhausted");
        assert_eq!(record.resume_mode, ResumeMode::Continue);
        assert_eq!(json["resume_mode"], "continue");
        assert_eq!(json["resumable"], true);
        assert_eq!(json["has_checkpoint"], true);
        assert_eq!(json["tool_calls_completed"], 5);
        assert!(json.get("stall_signal").is_none());

        // stall_signal serialization
        let record = record.with_stall_signal("single_tool_streak=18");
        assert_eq!(
            record.stall_signal.as_deref(),
            Some("single_tool_streak=18")
        );
        let json = record.to_json();
        assert_eq!(json["stall_signal"], "single_tool_streak=18");

        // builder convenience
        let record = InterruptionRecord::new(
            InterruptionKind::BudgetExhausted,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary::default(),
        )
        .with_stall_signal("single_tool_streak=7");
        assert_eq!(record.stall_signal.as_deref(), Some("single_tool_streak=7"));
        assert_eq!(record.to_json()["stall_signal"], "single_tool_streak=7");
    }

    #[test]
    fn stall_resume_restricted_tools_are_ignored_on_restore() {
        let json = serde_json::json!({
            "kind": "empty_completion",
            "stall_signal": "exploration_family=read;streak=22",
            "resume_restricted_tools": ["read_file", "grep", "bash"]
        });

        assert!(
            resume_restricted_tools_from_interruption_json(&json).is_empty(),
            "stall correction must not become a hard tool restriction on resume"
        );
    }

    #[test]
    fn explicit_resume_restricted_tools_without_stall_are_restored() {
        let json = serde_json::json!({
            "kind": "approval_rejected",
            "resume_restricted_tools": ["write_file", "bash", "write_file"]
        });

        assert_eq!(
            resume_restricted_tools_from_interruption_json(&json),
            vec!["bash", "write_file"]
        );
    }

    #[test]
    fn interruption_record_kind_specific_messages() {
        // empty completion — settle mode + user message
        let record = InterruptionRecord::new(
            InterruptionKind::EmptyCompletion,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary {
                has_checkpoint: true,
                tool_calls_completed: 5,
                turns_completed: Some(3),
                remaining_turns: 4,
                error_detail: Some("agentic loop completed without final text".to_string()),
                stall_signal: None,
                resume_restricted_tools: vec!["agent".to_string(), "bash".to_string()],
            },
        );
        assert_eq!(record.resume_mode, ResumeMode::Settle);
        let json = record.to_json();
        assert_eq!(json["resume_mode"], "settle");
        assert_eq!(
            json["resume_restricted_tools"],
            serde_json::json!(["agent", "bash"])
        );
        assert!(
            record
                .user_message
                .contains("before producing a final answer")
        );
        assert!(record.user_message.contains("Continue this session"));
        assert!(!record.user_message.contains("empty_completion"));

        // rate limited — delay surfacing
        let record = InterruptionRecord::new(
            InterruptionKind::RateLimited,
            ResumeAction::WaitAndRetry {
                delay_seconds: Some(30),
            },
            InterruptionStateSummary {
                has_checkpoint: true,
                tool_calls_completed: 3,
                turns_completed: Some(2),
                remaining_turns: 8,
                error_detail: Some("429 Too Many Requests".to_string()),
                stall_signal: None,
                resume_restricted_tools: Vec::new(),
            },
        );
        assert!(record.user_message.contains("temporarily rate limited"));
        assert!(!record.user_message.contains("rate_limited"));
        assert!(record.user_message.contains("30s"));
        assert_eq!(
            record.to_json()["resume_action"]["wait_and_retry"]["delay_seconds"],
            30
        );
        assert!(record.error_detail.is_some());

        // context overflow — compaction suggestion
        let record = InterruptionRecord::new(
            InterruptionKind::ContextOverflow,
            ResumeAction::CompactAndRetry,
            InterruptionStateSummary {
                has_checkpoint: true,
                tool_calls_completed: 10,
                turns_completed: Some(5),
                remaining_turns: 5,
                error_detail: Some("context_length_exceeded".to_string()),
                stall_signal: None,
                resume_restricted_tools: Vec::new(),
            },
        );
        assert!(record.kind.is_resumable());
        assert!(record.user_message.contains("compacted"));

        // budget exhausted — stall cause surfacing
        let record = InterruptionRecord::new(
            InterruptionKind::BudgetExhausted,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary {
                has_checkpoint: true,
                tool_calls_completed: 20,
                turns_completed: Some(14),
                remaining_turns: 0,
                error_detail: None,
                stall_signal: Some("exploration_family=read;streak=5".to_string()),
                resume_restricted_tools: Vec::new(),
            },
        );
        assert!(record.user_message.contains("Cause:"));
        assert!(
            record
                .user_message
                .contains("read exploration family for 5 consecutive rounds")
        );
        assert!(record.user_message.contains("Continue this session"));

        // harness paused — actionable message
        let record = InterruptionRecord::new(
            InterruptionKind::HarnessPaused,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary {
                has_checkpoint: true,
                tool_calls_completed: 28,
                turns_completed: Some(16),
                remaining_turns: 134,
                error_detail: None,
                stall_signal: Some("exploration_family=read;streak=6".to_string()),
                resume_restricted_tools: Vec::new(),
            },
        );
        assert!(record.user_message.contains("execution harness paused"));
        assert!(record.user_message.contains("Cause:"));
        assert!(
            record
                .user_message
                .contains("read exploration family for 6 consecutive rounds")
        );
        assert!(record.user_message.contains("Continue this session"));
    }

    #[test]
    fn execution_incomplete_message_avoids_internal_boilerplate() {
        let record = InterruptionRecord::new(
            InterruptionKind::ExecutionIncomplete,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary {
                has_checkpoint: false,
                tool_calls_completed: 43,
                turns_completed: Some(37),
                remaining_turns: 2,
                error_detail: Some(
                    "persistent unresolved tool outcome; internal detail must stay private".into(),
                ),
                stall_signal: None,
                resume_restricted_tools: Vec::new(),
            },
        );

        assert!(
            record
                .user_message
                .starts_with("Some work remains unverified.")
        );
        assert!(!record.user_message.contains("43 tool call(s)"));
        assert!(
            record
                .user_message
                .contains("Continue this session to resolve what remains")
        );
        assert!(!record.user_message.contains("Progress is saved"));
        assert!(!record.user_message.contains("internal detail"));
        assert!(!record.user_message.contains("runtime could not verify"));
    }

    #[test]
    fn public_incomplete_reason_survives_resume_without_private_diagnostics() {
        for (reason, code, description) in [
            (
                InterruptionReason::OutputLimit,
                "output_limit",
                "output limit",
            ),
            (
                InterruptionReason::ExecutionSliceEnded,
                "execution_slice_ended",
                "execution slice",
            ),
            (
                InterruptionReason::VerificationIncomplete,
                "verification_incomplete",
                "verification",
            ),
            (
                InterruptionReason::RequiredActionIncomplete,
                "required_action_incomplete",
                "required action",
            ),
            (
                InterruptionReason::ToolNotSelected,
                "tool_not_selected",
                "unselected tool",
            ),
            (
                InterruptionReason::EvidenceUnavailable,
                "evidence_unavailable",
                "evidence",
            ),
            (
                InterruptionReason::CompactionConvergenceStopped,
                "compaction_convergence_stopped",
                "compacted conversation history without making forward progress",
            ),
        ] {
            let record = InterruptionRecord::new(
                InterruptionKind::ExecutionIncomplete,
                ResumeAction::ContinueImmediately,
                InterruptionStateSummary {
                    error_detail: Some("private provider diagnostic".into()),
                    ..Default::default()
                },
            )
            .with_reason(reason)
            .public_projection();
            let wire = record.to_json();
            assert_eq!(wire["reason"], code);
            assert!(wire["error_detail"].is_null());
            assert!(record.user_message.contains(description));
            assert!(!record.user_message.contains("private provider diagnostic"));
            let restored: InterruptionRecord = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(restored.reason.as_deref(), Some(code));
            let guidance = build_resume_guidance(&wire).unwrap();
            assert!(guidance.contains(description));
            assert!(!guidance.contains("private provider diagnostic"));
        }

        let record = InterruptionRecord::new(
            InterruptionKind::ExecutionIncomplete,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary::default(),
        );
        let mut wire = record.to_json();
        wire["reason"] = serde_json::json!("remote_tool_receipt_unresolved");
        let restored: InterruptionRecord = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(restored.to_json()["reason"], wire["reason"]);
        wire["reason"] = serde_json::json!("private diagnostic with spaces");
        let restored: InterruptionRecord = serde_json::from_value(wire).unwrap();
        assert!(restored.reason.is_none());
    }

    #[test]
    fn unknown_progress_remains_unknown_in_recovery_guidance() {
        for turns in [None, Some(0), Some(3)] {
            let record = InterruptionRecord::new(
                InterruptionKind::StreamTransport,
                ResumeAction::ContinueImmediately,
                InterruptionStateSummary {
                    turns_completed: turns,
                    ..Default::default()
                },
            );
            let wire = record.to_json();
            let restored: InterruptionRecord = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(restored.turns_completed, turns);
            let guidance = build_resume_guidance(&wire).unwrap();
            match turns {
                None => assert!(guidance.contains("turn count unknown")),
                Some(turns) => assert!(guidance.contains(&format!("{turns} turn(s)"))),
            }
        }
    }

    #[test]
    fn executor_dropped_message_does_not_claim_unsaved_progress() {
        let without_checkpoint = InterruptionRecord::new(
            InterruptionKind::ExecutorDropped,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary {
                has_checkpoint: false,
                tool_calls_completed: 2,
                turns_completed: Some(1),
                remaining_turns: 1,
                error_detail: Some("worker exited unexpectedly".into()),
                stall_signal: None,
                resume_restricted_tools: Vec::new(),
            },
        );
        assert!(
            without_checkpoint
                .user_message
                .contains("available execution evidence")
        );
        assert!(
            without_checkpoint
                .user_message
                .contains("do not retry blindly")
        );
        assert!(!without_checkpoint.user_message.contains("saved progress"));

        let with_checkpoint = InterruptionRecord::new(
            InterruptionKind::ExecutorDropped,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary {
                has_checkpoint: true,
                tool_calls_completed: 2,
                turns_completed: Some(1),
                remaining_turns: 1,
                error_detail: None,
                stall_signal: None,
                resume_restricted_tools: Vec::new(),
            },
        );
        assert!(with_checkpoint.user_message.contains("saved progress"));
        assert!(with_checkpoint.user_message.contains("reconcile its state"));
    }

    // ── resume guidance ──

    #[test]
    fn resume_guidance_budget_exhausted_variants() {
        // baseline: no stall_signal
        let irj = serde_json::json!({
            "kind": "budget_exhausted", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 12, "turns_completed": 15, "remaining_turns": 0,
            "user_message": "[budget_exhausted] 12 tool call(s) completed. A checkpoint was saved."
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("[RESUME CONTEXT]"));
        assert!(guidance.contains("latest user message defines the current objective"));
        assert!(guidance.contains("budget_exhausted"));
        assert!(guidance.contains("15 turn(s)"));
        assert!(guidance.contains("12 tool call(s)"));
        assert!(guidance.contains("Checkpoint: saved"));
        assert!(guidance.contains("Prioritize"));
        assert!(!guidance.contains("Cause:"));

        // with single_tool_streak stall_signal
        let irj = serde_json::json!({
            "kind": "budget_exhausted", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 18, "turns_completed": 18, "remaining_turns": 131,
            "user_message": "[budget_exhausted] 18 tool call(s) completed.",
            "stall_signal": "single_tool_streak=18"
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("Cause:"));
        assert!(guidance.contains("18 consecutive rounds"));
        assert!(guidance.contains("batch"));

        // with exploration_family stall_signal
        let irj = serde_json::json!({
            "kind": "budget_exhausted", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 22, "turns_completed": 14, "remaining_turns": 135,
            "user_message": "[budget_exhausted] 22 tool call(s) completed.",
            "stall_signal": "exploration_family=read;streak=5"
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("read exploration family"));
        assert!(guidance.contains("5 consecutive rounds"));
        assert!(guidance.contains("reuse the evidence already gathered"));

        // rate_limited
        let irj = serde_json::json!({
            "kind": "rate_limited", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 5, "turns_completed": 3, "remaining_turns": 7,
            "user_message": "Try again later."
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("rate_limited"));
        assert!(guidance.contains("Try again later."));

        // context_overflow
        let irj = serde_json::json!({
            "kind": "context_overflow", "resumable": true, "has_checkpoint": false,
            "tool_calls_completed": 0, "turns_completed": 1, "remaining_turns": 9,
            "user_message": ""
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("context_overflow"));
        assert!(guidance.contains("compacted"));

        // empty_completion
        let irj = serde_json::json!({
            "kind": "empty_completion", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 2, "turns_completed": 5, "remaining_turns": 3,
            "user_message": "[empty_completion] The run ended without a final answer."
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("empty_completion"));
        assert!(guidance.contains("latest user request continues"));
        assert!(guidance.contains("enter settlement"));
        assert!(guidance.contains("synthesize the preserved evidence"));
        assert!(guidance.contains("Do not create new tasks"));
        assert!(guidance.contains("or use tools"));
    }

    #[test]
    fn resume_guidance_new_kinds() {
        // critical_verdict
        let irj = serde_json::json!({
            "kind": "critical_verdict", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 8, "turns_completed": 4, "remaining_turns": 0,
            "user_message": ""
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("critical_verdict"));
        assert!(guidance.contains("TurnGuard"));
        assert!(guidance.contains("different approach"));

        // approval_rejected
        let irj = serde_json::json!({
            "kind": "approval_rejected", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 3, "turns_completed": 2, "remaining_turns": 8,
            "user_message": ""
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("approval_rejected"));
        assert!(guidance.contains("read-only"));
    }

    #[test]
    fn resume_guidance_does_not_predict_limit_recovery() {
        for (kind, delay_seconds) in [
            (InterruptionKind::RateLimited, None),
            (InterruptionKind::ServerOverload, None),
            (InterruptionKind::CooldownRejected, Some(30)),
        ] {
            let record = InterruptionRecord::new(
                kind,
                ResumeAction::WaitAndRetry { delay_seconds },
                InterruptionStateSummary::default(),
            );
            let guidance = build_resume_guidance(&record.to_json()).unwrap();
            assert!(guidance.contains(&record.user_message));
            assert!(!guidance.contains("likely expired"));
            assert!(!guidance.contains("batch tool calls"));
        }
    }

    #[test]
    fn resume_guidance_compaction_context() {
        // insufficient compaction
        let irj = serde_json::json!({
            "kind": "context_overflow", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 10, "turns_completed": 5, "remaining_turns": 5,
            "user_message": ""
        });
        let ctx = CompactionResumeContext {
            compaction_attempts: 3,
            total_tokens_freed: 15000,
            last_was_insufficient: true,
        };
        let guidance = build_resume_guidance_with_context(&irj, Some(&ctx)).unwrap();
        assert!(guidance.contains("3 attempt(s)"));
        assert!(guidance.contains("15000 tokens freed"));
        assert!(guidance.contains("insufficient"));
        assert!(guidance.contains("concise"));

        // sufficient compaction
        let ctx = CompactionResumeContext {
            compaction_attempts: 1,
            total_tokens_freed: 8000,
            last_was_insufficient: false,
        };
        let guidance = build_resume_guidance_with_context(&irj, Some(&ctx)).unwrap();
        assert!(guidance.contains("1 attempt(s)"));
        assert!(guidance.contains("8000 tokens freed"));
        assert!(!guidance.contains("insufficient"));

        // no compaction context → unchanged
        let with = build_resume_guidance_with_context(&irj, None).unwrap();
        let without = build_resume_guidance(&irj).unwrap();
        assert_eq!(with, without);
    }

    #[test]
    fn resume_guidance_surfaces_resume_guard_tools() {
        let irj = serde_json::json!({
            "kind": "budget_exhausted", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 20, "turns_completed": 14, "remaining_turns": 135,
            "user_message": "[budget_exhausted] 20 tool call(s) completed.",
            "resume_restricted_tools": ["bash", "read_file"]
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("Resume guard:"));
        assert!(guidance.contains("bash, read_file"));
    }

    #[test]
    fn resume_guidance_settlement_mode_overrides_kind_specific_advice() {
        let irj = serde_json::json!({
            "kind": "budget_exhausted", "resume_mode": "settle", "resumable": true,
            "has_checkpoint": true, "tool_calls_completed": 20, "turns_completed": 10,
            "remaining_turns": 0, "user_message": ""
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("latest user request continues"));
        assert!(guidance.contains("enter settlement"));
        assert!(!guidance.contains("Prioritize completing"));
    }

    #[test]
    fn resume_guidance_harness_paused_allows_single_missing_fact() {
        let irj = serde_json::json!({
            "kind": "harness_paused", "resumable": true, "has_checkpoint": true,
            "tool_calls_completed": 28, "turns_completed": 16, "remaining_turns": 134,
            "user_message": "[harness_paused] 28 tool call(s) completed. A checkpoint was saved."
        });
        let guidance = build_resume_guidance(&irj).unwrap();
        assert!(guidance.contains("read-heavy stall"));
        assert!(guidance.contains("one concrete next action"));
        assert!(guidance.contains("one specific fact is still missing"));
        assert!(!guidance.contains("Do NOT continue broad or duplicate reading"));
    }

    #[test]
    fn resume_guidance_edge_cases() {
        // non-resumable returns None
        let irj = serde_json::json!({
            "kind": "auth_failure", "resumable": false, "has_checkpoint": false,
            "tool_calls_completed": 0, "turns_completed": 0, "remaining_turns": 10,
            "user_message": ""
        });
        assert!(build_resume_guidance(&irj).is_none());

        // missing fields returns None
        assert!(build_resume_guidance(&serde_json::json!({})).is_none());
    }
}
