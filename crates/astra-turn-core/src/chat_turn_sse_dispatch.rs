//! JSON `type` dispatch for astra `/chat/turn` SSE event blocks (blank-line framed).
//!
//! Shared between the CLI stream consumer and any future headless client: updates a structured
//! accumulator and returns terminal UI hints. [`ChatTurnSseFramer`] turns arbitrary byte chunks
//! into complete event blocks via [`super::sse_blocks`] and records time-to-first-token.

use astra_core::canonical_names::{normalize_name, normalize_name_list};
use astra_core::sse_blocks::{SseJsonEvent, validated_sse_event};
use astra_thin_client::ApprovalKind;
use astra_turn_types::ExplainAnalyzeEventV1;
use serde_json::Value;
use std::time::Instant;

use super::sse_blocks::{SseBlankLineUtf8Buf, SseUtf8Error};
use crate::compaction_types::{CompactionEvent, CompactionKind, CompactionTier};
use crate::context_feedback::RuntimeFeedbackFrame;
use crate::tool_ledger_receipt::ToolLedgerReceipt;

/// Per-channel fingerprint emitted by the bridge via the
/// `injection_freshness` SSE event. Carries only opaque metadata
/// (content hash, byte length, empty-flag) — never the raw channel
/// text. wip-7 migrated away from the previous raw-text payload because
/// the external `transform_run_event_for_client` transform passed the
/// event through verbatim, leaking learned feedback rules, memoria recall
/// digests and self-awareness summaries to
/// any authenticated `/chat/turn` client.
///
/// The fingerprint is enough for `ObservabilitySession` to detect
/// content change (for the freshness report). The raw preview is
/// derived CLI-side from channels the CLI already owns
/// (`lessons`, `self_awareness`,
/// `recent_arg_hints`, `skill_listing`). Bridge-internal channels
/// (`memoria_prefetch`, `tool_round_guidance`, `volatile`) carry an empty preview in the
/// CLI history — introspect still sees tag + hash + bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InjectionChannelFingerprint {
    pub tag: String,
    pub hash: u64,
    pub bytes: u64,
    pub is_empty: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InjectionFingerprints {
    pub channels: Vec<InjectionChannelFingerprint>,
}

/// One context compaction that changed the provider-visible prompt.
///
/// The bridge may emit `context_meta` more than once for one HTTP turn, so
/// `id` is stable within that turn and lets consumers de-duplicate repeated
/// snapshots without conflating distinct retry compactions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextCompactionEffectiveness {
    /// Older producers did not carry the resolved window policy.
    #[default]
    Unmeasured,
    /// Occupancy landed at least ten percentage points below the trigger.
    Sufficient,
    /// Tokens were removed, but occupancy did not reach the policy target.
    Insufficient,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ContextCompactionObservation {
    pub id: String,
    pub kind: CompactionKind,
    pub tier: CompactionTier,
    pub messages_before: u64,
    pub messages_after: u64,
    pub tokens_before: u64,
    pub tokens_after: u64,
    pub tokens_saved: u64,
    #[serde(default)]
    pub post_compaction_target_tokens: Option<u64>,
    #[serde(default)]
    pub effectiveness: ContextCompactionEffectiveness,
}

impl ContextCompactionObservation {
    /// Project validated Server compaction facts into shared audit and display.
    /// This records observations; it never chooses or executes compression.
    pub fn record_projection(
        &self,
        input_budget_tokens: u64,
        recorder: &mut astra_pipeline::step_recorder::StepRecorder,
        pipeline: Option<&mut crate::pipeline_session::PipelineSession>,
    ) -> Option<crate::compaction_types::CompactionEvent> {
        if !self.is_consistent() {
            tracing::warn!(observation_id = %self.id, "ignoring inconsistent context compaction observation");
            return None;
        }
        let compacted_messages = self
            .messages_before
            .saturating_sub(self.messages_after)
            .min(u64::from(u32::MAX)) as u32;
        let pressure = if input_budget_tokens > 0 {
            (self.tokens_before as f64 / input_budget_tokens as f64).min(1.0)
        } else {
            0.0
        };
        recorder.record_compaction_with_kind(
            &self.kind.to_string(),
            compacted_messages,
            self.tokens_saved,
            pressure,
        );
        if let Some(pipeline) = pipeline {
            pipeline.record_compaction_audit(
                &self.kind.to_string(),
                compacted_messages,
                self.tokens_saved.min(u64::from(u32::MAX)) as u32,
            );
            pipeline.stats.record_compaction(self.tokens_saved);
        }
        Some(crate::compaction_types::CompactionEvent::new(
            self.kind,
            pressure,
            self.tokens_saved,
            self.tokens_before,
            input_budget_tokens,
            compacted_messages as usize,
            self.messages_after
                .min(u64::try_from(usize::MAX).unwrap_or(u64::MAX)) as usize,
            Vec::new(),
        ))
    }

    /// Whether all redundant counters agree with one another.
    ///
    /// This validates only typed structural facts; it never interprets
    /// provider text or human-facing labels.
    #[must_use]
    pub fn is_consistent(&self) -> bool {
        let effectiveness_consistent =
            match (self.post_compaction_target_tokens, self.effectiveness) {
                (None, ContextCompactionEffectiveness::Unmeasured) => true,
                (Some(target), ContextCompactionEffectiveness::Sufficient) => {
                    self.tokens_after <= target
                }
                (Some(target), ContextCompactionEffectiveness::Insufficient) => {
                    self.tokens_after > target
                }
                _ => false,
            };
        !self.id.trim().is_empty()
            && self.messages_before >= self.messages_after
            && self.tokens_before >= self.tokens_after
            && self.tokens_saved == self.tokens_before - self.tokens_after
            && effectiveness_consistent
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum StreamRootAuthority {
    #[default]
    Unbound,
    RunStartedFallback,
    SessionInfo,
}

/// Immutable physical owner identity for one SSE response.
///
/// Per-event `run_id` values may describe fanout descendants. They must never
/// replace this root. `session_info` is authoritative; `run_started` is only a
/// compatibility fallback for replay/legacy streams without the bootstrap.
#[doc(hidden)]
#[derive(Debug, Clone, Default)]
pub struct StreamRootIdentity {
    run_id: Option<String>,
    authority: StreamRootAuthority,
}

impl StreamRootIdentity {
    pub(crate) fn run_id(&self) -> Option<&str> {
        self.run_id.as_deref()
    }

    fn session_run_id(&self) -> Option<&str> {
        match self.authority {
            StreamRootAuthority::SessionInfo => self.run_id(),
            _ => None,
        }
    }

    pub(crate) fn observe_event(&mut self, event: &Value) -> Result<(), String> {
        let Some(run_id) = event
            .get("run_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        else {
            return Ok(());
        };
        match event.get("type").and_then(Value::as_str) {
            Some("session_info") => match self.authority {
                StreamRootAuthority::SessionInfo
                    if self.run_id.as_deref().is_some_and(|bound| bound != run_id) =>
                {
                    let bound = self.run_id.as_deref().unwrap_or_default();
                    Err(format!(
                        "one SSE stream changed root run identity from `{bound}` to `{run_id}`"
                    ))
                }
                _ => {
                    self.run_id = Some(run_id.to_string());
                    self.authority = StreamRootAuthority::SessionInfo;
                    Ok(())
                }
            },
            Some("run_started") if self.authority == StreamRootAuthority::Unbound => {
                let is_descendant = event
                    .get("parent_run_id")
                    .and_then(Value::as_str)
                    .is_some_and(|parent| !parent.trim().is_empty());
                if !is_descendant {
                    self.run_id = Some(run_id.to_string());
                    self.authority = StreamRootAuthority::RunStartedFallback;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn bind_legacy_hint(&mut self, run_id: &str) -> Result<(), String> {
        if self.authority == StreamRootAuthority::Unbound {
            self.run_id = Some(run_id.to_string());
            self.authority = StreamRootAuthority::RunStartedFallback;
            return Ok(());
        }
        if self.run_id.as_deref() == Some(run_id) {
            return Ok(());
        }
        let bound = self.run_id.as_deref().unwrap_or_default();
        Err(format!(
            "SSE root `{bound}` disagrees with accumulated root `{run_id}`"
        ))
    }
}

/// Recorded output carried by the physical Run's terminal frames.
#[derive(Debug, Clone, Default)]
pub struct RecordedRunOutput {
    pub text: Option<String>,
    pub usage: Option<(u64, u64)>,
}

/// Observed together on one Server request. This is telemetry, not admission.
#[derive(Debug, Clone, Default)]
pub struct ProviderToolSurface {
    pub visible_tools: Vec<String>,
    pub deferred_available: Option<u32>,
}

/// State collected from one `/chat/turn` SSE stream (excluding edge executor bookkeeping).
#[derive(Debug, Clone, Default)]
pub struct ChatTurnSseAccum {
    /// Origin of the current output, independent of the physical receipt/event id.
    pub model_item_id: Option<String>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    /// Durable guidance that the exact physical root incorporated while the
    /// server owned the loop. Thin clients must retain these facts in the
    /// local turn commit; otherwise restart silently reconstructs a different
    /// conversation from the server's canonical transcript.
    pub applied_user_intents: Vec<StreamAppliedUserIntent>,
    pub guidance_replies: Vec<crate::complete::GuidanceReply>,
    /// Exact-root coordination observations for transcript persistence only.
    /// These are not provider messages or execution authority.
    pub transcript_evidence: Vec<astra_turn_types::AgentTranscriptEvidence>,
    #[doc(hidden)]
    pub root_identity: StreamRootIdentity,
    /// Notices already projected on this stream. Carry only their durable identities
    /// across reattachment so replay can still deliver unrelated earlier events.
    pub projected_compactions: ProjectedCompactions,
    /// Terminal lifecycle fact for the durable run that owns this physical
    /// stream.  `run_finished` is independent of the provider `[DONE]`
    /// marker: cancellation can arrive while an Edge tool is still running,
    /// and clients must not turn it into an ordinary tool failure followed by
    /// another model round.
    pub run_terminal: Option<DurableRunTerminal>,
    pub turn_diagnostics: Option<astra_services::session_journal::JournalEvent>,
    pub full_text: String,
    /// Root output kept separate from the mutable preview until terminal settlement.
    pub recorded_run_output: RecordedRunOutput,
    /// Thinking / reasoning chunks (for models that stream reasoning separately).
    pub reasoning_content: String,
    /// Renderer edge state. A provider may emit tens of thousands of
    /// reasoning deltas, but starting the spinner is a state transition, not
    /// a per-chunk event.
    #[doc(hidden)]
    pub thinking_active: bool,
    /// Bedrock reasoning signature — must be passed back unmodified in multi-turn.
    pub reasoning_signature: String,
    /// Ordered Anthropic assistant content blocks for same-provider signed and
    /// redacted thinking replay.
    pub anthropic_replay_blocks:
        Option<Vec<astra_core::model_wire::anthropic::AnthropicReplayBlock>>,
    pub tool_calls: Vec<Value>,
    /// Index from tool_call id -> position in `tool_calls` for O(1) merges.
    pub tool_call_id_index: std::collections::HashMap<String, usize>,
    /// Canonical, versioned Explain Analyze facts accepted from this stream.
    pub explain_analyze_events: Vec<ExplainAnalyzeEventV1>,
    /// Stable event identity index keeps replay deduplication linear in stream size.
    pub explain_analyze_event_index: std::collections::HashMap<String, usize>,
    /// True when the Explain Analyze event stream reported an unrecovered
    /// delivery gap or an invalid fact, so measured spans may be incomplete.
    pub explain_analyze_degraded: bool,
    pub has_tool_calls: bool,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub has_usage: bool,
    /// Complete-per-lane evidence, distinct from observed numeric subtotals.
    pub qualified_usage: Option<astra_turn_types::CanonicalTokenUsage>,
    /// `true` only for run totals, never a logical-request retry increment.
    pub usage_is_run_total: bool,
    /// Attempt count reported by the run-total usage event. Failed terminals
    /// may have this accounting without a completed-loop execution summary.
    pub run_total_tool_calls: Option<u32>,
    /// Usage for the most recent physical model request. This is distinct
    /// from aggregate logical-response usage: the latter is useful for
    /// accounting but cannot describe the active context window after a tool
    /// loop or bounded retry.
    pub current_request_usage: Option<astra_turn_types::RequestTokenUsage>,
    /// Inclusive input for the latest physical request, independent of
    /// whether every pricing lane and output token count was reported.
    pub current_request_input_tokens: Option<u64>,
    /// Read lane of that same physical request. The public cache_read_tokens
    /// counter can span retries and cannot be divided by the final input.
    pub current_request_cache_read_tokens: Option<u64>,
    pub error_message: Option<String>,
    pub error_code: Option<String>,
    pub error_metadata: Option<Value>,
    pub error_kind: Option<astra_core::ErrorKind>,
    /// A streamed attempt error awaiting the exact durable root outcome.
    /// Only a coherent Completed/Paused owner terminal may supersede it.
    #[doc(hidden)]
    pub pending_attempt_error: bool,
    /// Sealed at an exact-root Completed/Paused durable terminal. A later
    /// error revokes eligibility so `turn_complete` cannot erase an event
    /// that happened after the owner terminal.
    #[doc(hidden)]
    pub attempt_error_supersession_eligible: bool,
    /// System prompt token estimate from runtime (via `context_meta` SSE event).
    pub system_prompt_tokens: Option<u32>,
    /// Detailed system prompt breakdown from runtime (via `context_meta` SSE event).
    pub system_prompt_breakdown: Option<Value>,
    /// Lightweight manifest trace from the shared LLM context assembler.
    pub context_manifest_trace: Option<Value>,
    /// Exact tool names attached to the first physical provider request by
    /// the runtime. Thin clients assemble only the Edge-owned portion of the
    /// request, so their preflight report is not authoritative after the
    /// server merges server-owned tools such as the Work lifecycle surface.
    pub first_provider_visible_tools: Option<Vec<String>>,
    /// The context trace follows the latest surface, unlike first selection.
    pub latest_provider_tools: Option<ProviderToolSurface>,
    /// Distinct compactions observed while assembling or retrying this request.
    pub context_compactions: Vec<ContextCompactionObservation>,
    /// Per-turn injection-channel fingerprints captured from the
    /// bridge's `injection_freshness` SSE event. `None` until the
    /// event fires. wip-7 contract: the CLI MUST NOT default this to
    /// an empty bundle when the event is missing — that would mask a
    /// broken observation pipe by reporting every bridge channel as
    /// `Empty` in the freshness report. Stays `None` → downstream
    /// observers skip those channels (history remains `Untracked`).
    pub injection_fingerprints: Option<InjectionFingerprints>,
    /// The lifecycle-effective model `finish_reason` from the final response.
    /// `"stop"` denotes natural completion, `"length"` denotes a typed
    /// output-cap boundary, and `"tool_calls"` denotes a tool request.  When
    /// a provider omitted its reason at an exact wire cap, the raw omission is
    /// retained in the provider exchange capture while this client-facing
    /// field carries the conservative lifecycle interpretation.
    pub finish_reason: Option<String>,
    /// Whether the transport emitted its terminal `[DONE]` marker. This is
    /// intentionally distinct from a model finish reason: once set, later
    /// bytes belong to no valid part of this response and must not mutate the
    /// accumulated answer or queue edge work.
    pub stream_complete: bool,
    /// True only when a typed terminal event states that the Server already
    /// owned every continuation round. Clients use this authority fact to
    /// avoid executing observed tool calls a second time.
    pub server_loop_terminal: bool,
    /// Typed interruption emitted by a Server-owned terminal loop.  This is
    /// distinct from human-facing partial text: clients must preserve the
    /// lifecycle fact even when the server also rendered a useful summary.
    pub server_interruption: Option<Value>,
    /// Authoritative execution summary for a Server-owned continuation loop.
    /// Kept separate from `tool_calls`, which contains pending calls a client
    /// may need to execute and is deliberately cleared at a server terminal.
    pub server_execution_summary: Option<ServerLoopExecutionSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamAppliedUserIntent {
    pub intent_id: String,
    pub delivery: astra_turn_types::UserIntentDelivery,
    pub event_index: usize,
    pub content: String,
}

/// Parse one user-intent disposition after the caller has checked the root Run.
pub fn parse_user_intent_disposition(
    event: &Value,
) -> Result<(StreamAppliedUserIntent, astra_turn_types::UserIntentStatus), &'static str> {
    use astra_turn_types::UserIntentStatus;

    let expected = match event.get("type").and_then(Value::as_str) {
        Some("user_intent_applied") => UserIntentStatus::Applied,
        Some("user_intent_returned") => UserIntentStatus::Returned,
        _ => return Err("invalid disposition type"),
    };
    let status: UserIntentStatus =
        serde_json::from_value(event.get("status").cloned().ok_or("missing status")?)
            .map_err(|_| "invalid status")?;
    if status != expected {
        return Err("status disagrees with disposition type");
    }
    let intent_id = event
        .get("intent_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or("missing intent_id")?
        .to_string();
    let delivery =
        serde_json::from_value(event.get("delivery").cloned().ok_or("missing delivery")?)
            .map_err(|_| "invalid delivery")?;
    let event_index = event
        .get("event_index")
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .ok_or("invalid event_index")?;
    let content = event
        .get("content")
        .and_then(Value::as_str)
        .ok_or("missing content")?
        .to_string();
    Ok((
        StreamAppliedUserIntent {
            intent_id,
            delivery,
            event_index,
            content,
        },
        status,
    ))
}

impl ChatTurnSseAccum {
    /// Drop private provider state together when replacing or omitting replay.
    pub fn discard_reasoning_replay(&mut self) {
        self.reasoning_content = String::new();
        self.reasoning_signature = String::new();
        self.anthropic_replay_blocks = None;
    }

    /// An owner-stamped terminal observed for this physical stream's root.
    /// This is an observation, not proof of complete client-side settlement.
    pub fn observed_root_terminal(&self) -> Option<&DurableRunTerminal> {
        self.run_terminal.as_ref().filter(|terminal| {
            terminal.owner_generation.is_some()
                && self.root_identity.run_id() == Some(terminal.run_id.as_str())
        })
    }

    /// A classified failure accepted by the physical root terminal dispatcher.
    /// This proves failure closure, never successful completion or tool authority.
    pub fn has_authoritative_failed_terminal(&self) -> bool {
        self.observed_root_terminal().is_some_and(|terminal| {
            terminal.status == DurableRunTerminalStatus::Failed
                && (self.has_authoritative_interrupted_terminal()
                    || terminal.error_kind.is_some_and(|kind| {
                        kind != astra_core::ErrorKind::ContractViolation
                            && self.error_kind.is_none_or(|observed| observed == kind)
                    }))
        })
    }

    /// A failed run can carry an honest partial result rather than a protocol
    /// failure. Only the owner-stamped, validated terminal grants this closure.
    pub fn has_authoritative_interrupted_terminal(&self) -> bool {
        self.error_kind.is_none()
            && self.observed_root_terminal().is_some_and(|terminal| {
                terminal.status == DurableRunTerminalStatus::Failed
                    && terminal.error_kind.is_none()
                    && terminal.interruption.is_some()
            })
    }

    fn has_final_error(&self) -> bool {
        self.error_message.is_some() && !self.pending_attempt_error
    }

    fn completed_run_without_execution_summary(&self) -> bool {
        !self.server_loop_terminal
            && self
                .observed_root_terminal()
                .is_some_and(|terminal| terminal.status == DurableRunTerminalStatus::Completed)
    }

    /// Enforce terminal evidence for a Server-owned admission without losing
    /// observed execution facts or replacing an existing failure.
    pub fn require_server_terminal_evidence(&mut self, chat_action_admitted: bool) {
        if !chat_action_admitted
            && self.error_kind == Some(astra_core::ErrorKind::StreamTransport)
            && self.error_code.as_deref() == Some(astra_server_types::RUN_EXECUTION_SUMMARY_MISSING)
        {
            self.error_kind = Some(astra_core::ErrorKind::ContractViolation);
        } else if chat_action_admitted
            && self.error_kind.is_none()
            && self.error_message.is_none()
            && self.completed_run_without_execution_summary()
        {
            // A clean close can follow the Run receipt before the execution summary.
            self.error_kind = Some(astra_core::ErrorKind::StreamTransport);
            self.error_message =
                Some("The stream ended before delivering the Run execution summary.".into());
        } else if let Some(error) = self.remote_admission_error(None) {
            self.error_kind = Some(error.kind);
            self.error_message = Some(error.message);
        }
    }

    pub(crate) fn remote_admission_error(
        &self,
        error_kind: Option<astra_core::ErrorKind>,
    ) -> Option<astra_core::ClassifiedError> {
        if self.error_message.is_some() {
            return None;
        }
        if let Some(kind) = error_kind.or(self.error_kind) {
            return Some(astra_core::ClassifiedError::new(
                kind,
                "Server admission stream reported an error without an error message",
            ));
        }
        let message =
            if !self.server_loop_terminal && !self.has_authoritative_interrupted_terminal() {
                "Server admission stream ended without terminal execution evidence"
            } else if self.has_tool_calls || !self.tool_calls.is_empty() {
                "remote Server returned pending client continuation work"
            } else {
                return None;
            };
        Some(astra_core::ClassifiedError::new(
            astra_core::ErrorKind::ContractViolation,
            message,
        ))
    }

    /// Context occupancy is independent of complete billing evidence.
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

    /// Aggregate usage embeds the last physical exchange. Run replay can
    /// also send it as a separate context_usage frame. Replace both facts
    /// together so an incomplete observation cannot inherit an older split.
    pub fn record_last_request_usage(&mut self, event: &Value) {
        let (usage, fields, total) = if event["type"] == "context_usage" {
            (
                Some(event),
                [
                    "input_tokens",
                    "cached_input_tokens",
                    "cache_creation_tokens",
                    "output_tokens",
                ],
                event.get("input_total_tokens"),
            )
        } else {
            let nested = event.get("usage");
            let last = event
                .get("last_request_usage")
                .or_else(|| nested.and_then(|usage| usage.get("last_request_usage")));
            let total = last
                .and_then(|usage| usage.get("input_total_tokens"))
                .or_else(|| event.get("last_request_input_tokens"))
                .or_else(|| nested.and_then(|usage| usage.get("last_request_input_tokens")));
            (
                last,
                [
                    "prompt_tokens",
                    "cache_read_tokens",
                    "cache_creation_tokens",
                    "completion_tokens",
                ],
                total,
            )
        };
        self.current_request_usage = usage.and_then(|usage| {
            let [fresh, read, created, output] = fields.map(|field| usage.get(field)?.as_u64());
            astra_turn_types::RequestTokenUsage::try_new(fresh?, read?, created?, output?).ok()
        });
        self.current_request_cache_read_tokens =
            usage.and_then(|usage| usage.get(fields[1])?.as_u64());
        self.current_request_input_tokens = total
            .and_then(Value::as_u64)
            .filter(|tokens| i64::try_from(*tokens).is_ok());
    }

    fn clear_prompt_evidence(&mut self) {
        self.system_prompt_breakdown = None;
        self.system_prompt_tokens = None;
    }

    /// Reconcile prompt and usage evidence with the last physical request.
    pub fn apply_terminal_request_context(
        &mut self,
        context: &astra_turn_types::TerminalRequestContext,
    ) {
        let measured = (context.window.source
            == astra_turn_types::ContextWindowUsageSource::ProviderReported)
            .then_some(context.window.used_tokens);
        let same_request = context.request_identity.as_ref().is_some_and(|identity| {
            self.context_manifest_trace
                .as_ref()
                .and_then(|trace| trace.pointer("/request_identity/request_id"))
                .and_then(Value::as_str)
                == Some(identity.request_id.as_str())
        });
        // Progress is lossy. A reliable terminal may be the first evidence
        // of a newer request, even when the token totals are identical.
        if !same_request {
            self.clear_prompt_evidence();
        }
        if measured.is_none()
            || self.measured_request_input_tokens() != measured
            || !(self.usage_is_run_total || same_request)
        {
            self.current_request_usage = None;
            self.current_request_cache_read_tokens = None;
        }
        self.current_request_input_tokens = measured;
    }

    /// Run snapshots need the existing summary/identity deduplication boundary.
    /// Missing coverage must not turn a snapshot into a qualified increment.
    pub fn accounted_usage(&self) -> Option<astra_turn_types::CanonicalTokenUsage> {
        let unbound_snapshot = self.usage_is_run_total
            && ((self.server_execution_summary.is_none()
                && !self.has_authoritative_failed_terminal())
                || self.run_id.as_deref().is_none_or(|id| id.trim().is_empty()));
        let missing_report = self.qualified_usage.is_none()
            && self
                .server_execution_summary
                .as_ref()
                .is_some_and(|summary| {
                    summary.llm_rounds > 0
                        || summary
                            .token_usage_coverage
                            .is_some_and(|coverage| coverage.attempts > 0)
                });
        if unbound_snapshot || missing_report {
            Some(
                astra_turn_types::CanonicalTokenUsage::new(None, None, None, None)
                    .expect("unknown usage is valid"),
            )
        } else {
            self.qualified_usage
        }
    }
}

/// Typed terminal state carried by a durable `run_finished` SSE event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurableRunTerminalStatus {
    Completed,
    Cancelled,
    Failed,
    Delegated,
    Paused,
}

impl DurableRunTerminalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
            Self::Delegated => "delegated",
            Self::Paused => "paused",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        match value {
            "completed" => Some(Self::Completed),
            "cancelled" => Some(Self::Cancelled),
            "failed" => Some(Self::Failed),
            "delegated" => Some(Self::Delegated),
            "paused" => Some(Self::Paused),
            _ => None,
        }
    }

    #[must_use]
    pub fn is_unsuccessful(self) -> bool {
        matches!(self, Self::Cancelled | Self::Failed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableRunTerminal {
    /// Logical provider calls reported by the root, including failed attempts.
    pub llm_rounds: Option<u32>,
    /// Validated against this run and generation, independent of assistant completion.
    pub tool_ledger: Option<crate::tool_ledger_receipt::ToolLedgerCanonicalAggregate>,
    /// Latest physical request evidence from the reliable root terminal.
    pub last_request_context: Option<astra_turn_types::TerminalRequestContext>,
    pub canonical_context_cursor: Option<astra_turn_types::SessionCursorV1>,
    pub run_id: String,
    /// Exact execution generation that authored this terminal fact.
    pub owner_generation: Option<u64>,
    pub status: DurableRunTerminalStatus,
    pub error: Option<String>,
    /// Exact classified failure kind authored by the durable run owner.
    /// Missing kinds remain `None` so consumers can fail closed instead of
    /// guessing that every failed run was a provider overload.
    pub error_kind: Option<astra_core::ErrorKind>,
    pub recovery_block: Option<astra_core::error_kind::ProviderRecoveryBlock>,
    /// Validated user-facing partial outcome, never successful execution proof.
    pub interruption: Option<crate::interruption::InterruptionRecord>,
}

/// Parse a durable run terminal without mutating stream state.  The SSE
/// consumer also uses this from its read-ahead lane while Edge execution owns
/// the host borrow, so server cancellation remains observable during a long
/// local tool call.
pub fn durable_run_terminal_from_event(
    event: &Value,
) -> Result<Option<DurableRunTerminal>, String> {
    if event.get("type").and_then(Value::as_str) != Some("run_finished") {
        return Ok(None);
    }
    let run_id = event
        .get("run_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "run_finished omitted run_id".to_string())?;
    let status_text = event
        .get("status")
        .and_then(Value::as_str)
        .ok_or_else(|| "run_finished omitted status".to_string())?;
    let status = DurableRunTerminalStatus::from_wire(status_text)
        .ok_or_else(|| format!("run_finished carried unknown status `{status_text}`"))?;
    let error_kind = match event.get("error_kind") {
        None | Some(Value::Null) => event
            .get("error_code")
            .and_then(Value::as_str)
            .and_then(astra_core::ErrorKind::parse_tag),
        Some(Value::String(tag)) => Some(
            astra_core::ErrorKind::parse_tag(tag)
                .ok_or_else(|| format!("run_finished carried unknown error_kind `{tag}`"))?,
        ),
        Some(_) => return Err("run_finished carried non-string error_kind".to_string()),
    };
    let interruption = event
        .get("interruption")
        .filter(|value| !value.is_null())
        .map(|value| {
            serde_json::from_value::<crate::interruption::InterruptionRecord>(value.clone())
                .map_err(|error| format!("invalid terminal interruption: {error}"))
        })
        .transpose()?;
    if let Some(record) = interruption.as_ref()
        && (status != DurableRunTerminalStatus::Failed
            || event
                .get("owner_generation")
                .and_then(Value::as_u64)
                .is_none()
            || error_kind.is_some()
            || astra_core::ErrorKind::parse_tag(record.kind.label()).is_some()
            || event.get("error_code").and_then(Value::as_str) != Some(record.kind.label())
            || record.user_message.trim().is_empty()
            || event.get("error").and_then(Value::as_str) != Some(record.user_message.as_str())
            || record.error_detail.is_some()
            || record.stall_signal.is_some())
    {
        return Err("terminal interruption is inconsistent with the failed run".into());
    }
    let owner_generation = event.get("owner_generation").and_then(Value::as_u64);
    let tool_ledger = event
        .get("tool_ledger_receipt")
        .and_then(|value| <ToolLedgerReceipt as serde::Deserialize>::deserialize(value).ok())
        .filter(|receipt| {
            receipt.run_id == run_id
                && Some(receipt.owner_generation) == owner_generation
                && receipt.validate().is_ok()
        })
        .map(|receipt| receipt.canonical_aggregate());
    Ok(Some(DurableRunTerminal {
        llm_rounds: event
            .get("llm_rounds")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok()),
        tool_ledger,
        last_request_context: event
            .get("last_request_context")
            .and_then(|value| serde::Deserialize::deserialize(value).ok())
            .filter(astra_turn_types::TerminalRequestContext::is_valid),
        canonical_context_cursor: event
            .get("canonical_context_cursor")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|error| format!("Invalid terminal Context cursor: {error}"))?,
        run_id: run_id.to_string(),
        owner_generation,
        status,
        error: event
            .get("error")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        error_kind,
        recovery_block: if status == DurableRunTerminalStatus::Failed
            && (error_kind.is_some_and(astra_core::ErrorKind::allows_provider_recovery)
                || error_kind == Some(astra_core::ErrorKind::ProviderFailure))
        {
            event
                .as_object()
                .and_then(astra_core::error_kind::ProviderRecoveryBlock::from_details)
        } else {
            None
        },
        interruption,
    }))
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ServerLoopExecutionSummary {
    pub tool_calls_count: u32,
    pub observation_tool_calls_count: u32,
    pub tools_used: Vec<String>,
    /// Observed primary provider requests, including retries.
    pub llm_rounds: u32,
    /// Fixed-size proof that every remotely attempted tool call reached one
    /// canonical terminal class under the exact run generation.
    pub tool_ledger_receipt: ToolLedgerReceipt,
    /// Coverage for provider-reported token usage across logical model calls.
    /// Token totals remain lower bounds whenever this is partial; consumers
    /// must not interpret an unavailable provider report as a measured zero.
    pub token_usage_coverage: Option<TokenUsageCoverage>,
    /// The exact frame produced by the Server-owned loop. Thin clients must
    /// project this immutable fact instead of reconstructing runtime state
    /// from aggregate terminal counters and their local wrapper state.
    pub runtime_feedback: Option<RuntimeFeedbackFrame>,
}

impl ServerLoopExecutionSummary {
    /// Select Server-produced feedback for the accepted terminal boundary.
    /// The accepted run and its terminal receipt identify this fact. A local
    /// replica's turn counter is independent, and a pre-admission Server read
    /// cannot predict the turn allocated by a concurrent Server admission.
    pub fn runtime_feedback_for(
        &self,
        session_id: Option<&str>,
        run_id: Option<&str>,
        model_id: Option<&str>,
    ) -> Option<&RuntimeFeedbackFrame> {
        self.runtime_feedback.as_ref().filter(|frame| {
            frame.is_valid()
                && frame.progress.session_turn > 0
                && session_id == Some(frame.identity.session_id.as_str())
                && run_id == Some(frame.identity.run_id.as_str())
                && model_id == Some(frame.identity.model_id.as_str())
                && self.tool_ledger_receipt.run_id == frame.identity.run_id
        })
    }

    /// Whether the terminal receipt closes every tool attempt reported by the
    /// same immutable server aggregate. A receipt may be internally complete
    /// for a strict prefix while still lacking authority for the whole run.
    #[must_use]
    pub fn has_complete_tool_ledger(&self) -> bool {
        self.tool_ledger_receipt.is_complete()
            && self.tool_ledger_receipt.attempted == self.tool_calls_count
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TokenUsageCoverage {
    pub attempts: u32,
    pub provider_reported: u32,
    pub unavailable: u32,
}

impl TokenUsageCoverage {
    #[must_use]
    pub fn status(self) -> &'static str {
        if self.attempts == 0 || self.provider_reported == 0 {
            "none"
        } else if self.unavailable == 0 {
            "complete"
        } else {
            "partial"
        }
    }

    #[must_use]
    pub fn is_valid(self) -> bool {
        self.provider_reported.checked_add(self.unavailable) == Some(self.attempts)
    }
}

/// Deferred edge work from `tool_request` / `approval_required` events.
///
/// `detail` carries the raw command/path for downstream rule matching
/// (`bash_command_approval_reason`, `ApprovalFingerprint::shell`).
/// `display_label` is the rich UI preview — when present, clients
/// should show it to the user instead of the raw detail. Falls back
/// to `detail` when the emitter didn't populate it (older servers).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeApprovalRequest {
    /// Exact durable scope carried by the approval event. These must survive
    /// client-side batching: a session may project concurrent child
    /// interactions onto one live lane, so the consuming stream's fallback
    /// identity is not necessarily the approval owner's identity.
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub request_id: String,
    pub tool: String,
    pub approval_kind: ApprovalKind,
    pub detail: Option<String>,
    pub display_label: Option<String>,
}

/// Deferred edge work from `tool_request` / approval SSE events.
// Tool requests are the hot path and already own heap-backed data; avoid an
// additional allocation for every request solely to shrink approval variants.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum ChatTurnEdgePending {
    ToolRequest {
        work_attribution: Option<astra_services::runs::WorkInvocationAttribution>,
        admitted_skill_names: Option<Vec<String>>,
        skill_task: Option<String>,
        session_id: String,
        run_id: String,
        turn_chain_id: String,
        request_id: String,
        schema_admitted_by_server: bool,
        /// Server-issued read-only execution ceiling carried with this exact
        /// request through batching. It must not live in host-wide state,
        /// because a later exchange can otherwise clear or replace it before
        /// this request executes.
        read_only_execution: bool,
        /// Server-issued executor policy for this exact invocation. Unlike the
        /// foreground mode, a delegated child may only tighten this ceiling.
        executor_permission_mode: astra_turn_types::PermissionMode,
        /// Absolute UTC deadline issued by the server.  This remains stable
        /// across batching, local queueing, and SSE replay.
        execution_deadline_unix_ms: u64,
        execution_timeout_ms: u64,
        /// Local monotonic deadline anchored when this request was received.
        execution_deadline_at: tokio::time::Instant,
        command_timeout_cap_ms: Option<u64>,
        tool: String,
        args: Value,
    },
    ApprovalRequired {
        session_id: Option<String>,
        run_id: Option<String>,
        request_id: String,
        tool: String,
        approval_kind: ApprovalKind,
        detail: Option<String>,
        display_label: Option<String>,
    },
    ApprovalBatchRequired {
        session_id: Option<String>,
        run_id: Option<String>,
        requests: Vec<EdgeApprovalRequest>,
    },
}

/// Anchor the issued execution budget once; wall-clock skew can only shorten it.
pub(crate) fn tool_request_execution_deadline(
    timeout_ms: u64,
    deadline_unix_ms: u64,
    received_at: tokio::time::Instant,
    received_unix_ms: u64,
) -> tokio::time::Instant {
    let max_ms = crate::edge_ledger::MAX_LEDGER_ENTRY_AGE.as_millis() as u64;
    let remaining_ms = timeout_ms
        .min(deadline_unix_ms.saturating_sub(received_unix_ms))
        .min(max_ms);
    received_at + std::time::Duration::from_millis(remaining_ms)
}

pub(crate) fn received_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

/// Validated live presentation and control updates for stream consumers.
#[derive(Debug)]
pub enum SseRenderEffect {
    /// A visible advisory, independent of assistant output and terminal status.
    SystemWarning(String),
    /// A transient execution observation, independent of durable run status.
    RuntimeWait {
        waiting: bool,
    },
    /// Exact root-scoped durable guidance disposition for the live client.
    GuidanceDisposition {
        intent: StreamAppliedUserIntent,
        status: astra_turn_types::UserIntentStatus,
    },
    StopThinkingSpinner,
    StartThinkingSpinner,
    /// Incremental reasoning chunk for a compact terminal preview (CLI).
    ThinkingPreviewChunk {
        model_item_id: Option<String>,
        text: String,
    },
    StreamText {
        model_item_id: Option<String>,
        text: String,
    },
    /// A Server context reduction or pressure advisory that has a user notice.
    Compaction(CompactionEvent),
}

fn normalize_tool_call_for_accum(event: &Value) -> Result<Value, &'static str> {
    match event.get("type").and_then(Value::as_str) {
        // Live admitted events carry one exact canonical execution object.
        // Edge delivery projects that same admitted object into the current
        // flat public SSE card (`id`/`name`/`arguments`) before the matching
        // `tool_request`.  This is the sole adapter back into the canonical
        // execution shape; aliases and nested/flat mixtures remain invalid.
        Some("tool_call") => {
            if let Some(tool_call) = event.get("tool_call") {
                if [
                    "id",
                    "call_id",
                    "name",
                    "tool",
                    "arguments",
                    "args",
                    "function",
                ]
                .iter()
                .any(|field| event.get(*field).is_some())
                {
                    return Err("live tool_call mixes wrapper and payload fields");
                }
                let canonical =
                    crate::tool::args::shape::canonicalize_tool_call_for_execution(tool_call)
                        .map_err(|_| "live tool_call payload is malformed")?;
                if canonical != *tool_call {
                    return Err("live tool_call payload is not exact canonical nested shape");
                }
                return Ok(canonical);
            }

            if ["call_id", "tool", "args", "function"]
                .iter()
                .any(|field| event.get(*field).is_some())
            {
                return Err("edge tool_call uses non-canonical flat fields");
            }
            let call_id = event
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty() && id.trim() == *id)
                .ok_or("edge tool_call id is missing or non-exact")?;
            let raw_name = event
                .get("name")
                .and_then(Value::as_str)
                .ok_or("edge tool_call name is missing")?;
            let name = normalize_name(raw_name)
                .filter(|name| *name == raw_name)
                .ok_or("edge tool_call name is non-canonical")?;
            let arguments = event
                .get("arguments")
                .filter(|arguments| arguments.is_object())
                .ok_or("edge tool_call arguments must be an object")?;
            let arguments = serde_json::to_string(arguments)
                .map_err(|_| "edge tool_call arguments cannot be serialized")?;
            Ok(serde_json::json!({
                "id": call_id,
                "type": "function",
                "function": {
                    "name": name,
                    "arguments": arguments,
                }
            }))
        }
        // Durable client projection is intentionally flat on the wire. This
        // is the single public adapter into the canonical execution shape.
        Some("tool_call_start") => {
            if ["id", "name", "args", "function", "tool_call"]
                .iter()
                .any(|field| event.get(*field).is_some())
            {
                return Err("durable tool_call_start mixes legacy fields");
            }
            let call_id = event
                .get("call_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty() && id.trim() == *id)
                .ok_or("durable tool_call_start call_id is missing or non-exact")?;
            let raw_name = event
                .get("tool")
                .and_then(Value::as_str)
                .ok_or("durable tool_call_start tool is missing")?;
            let name = normalize_name(raw_name)
                .filter(|name| *name == raw_name)
                .ok_or("durable tool_call_start tool is non-canonical")?;
            let raw_arguments = event
                .get("arguments")
                .ok_or("durable tool_call_start arguments are missing")?;
            let arguments = match raw_arguments {
                Value::Object(_) => raw_arguments.clone(),
                Value::String(raw) => serde_json::from_str::<Value>(raw)
                    .map_err(|_| "durable tool_call_start arguments are malformed")?,
                _ => return Err("durable tool_call_start arguments must be an object"),
            };
            if !arguments.is_object() {
                return Err("durable tool_call_start arguments must be an object");
            }
            let arguments = serde_json::to_string(&arguments)
                .map_err(|_| "durable tool_call_start arguments cannot be serialized")?;
            Ok(serde_json::json!({
                "id": call_id,
                "type": "function",
                "function": {
                    "name": name,
                    "arguments": arguments,
                }
            }))
        }
        _ => Err("event is not a tool-call event"),
    }
}

fn record_invalid_tool_call(accum: &mut ChatTurnSseAccum, reason: &'static str) {
    accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
    if accum.error_message.is_none() {
        accum.error_message = Some(format!("Invalid SSE tool-call event: {reason}"));
    }
}

fn explain_analyze_event_from_sse(event: &Value) -> Result<ExplainAnalyzeEventV1, &'static str> {
    astra_turn_types::decode_explain_analyze_wire(event)
}

fn record_invalid_explain_analyze(accum: &mut ChatTurnSseAccum, reason: &'static str) {
    accum.explain_analyze_degraded = true;
    accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
    if accum.error_message.is_none() {
        accum.error_message = Some(format!("Invalid SSE explain_analyze event: {reason}"));
    }
}

fn approval_kind_from_event(event: &Value) -> ApprovalKind {
    event
        .get("approval_kind")
        .cloned()
        .and_then(|value| serde_json::from_value::<ApprovalKind>(value).ok())
        .unwrap_or(ApprovalKind::Explicit)
}

fn approval_request_from_event(event: &Value) -> Option<EdgeApprovalRequest> {
    let request_id = event
        .get("request_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let tool = event
        .get("tool")
        .and_then(|v| v.as_str())
        .and_then(normalize_name)
        .map(str::to_string);
    let approval_kind = approval_kind_from_event(event);
    let detail = event
        .get("detail")
        .and_then(|v| v.as_str())
        .map(std::string::ToString::to_string)
        .or_else(|| {
            event
                .get("path")
                .and_then(|v| v.as_str())
                .map(std::string::ToString::to_string)
        });
    let display_label = event
        .get("display_label")
        .and_then(|v| v.as_str())
        .map(std::string::ToString::to_string);
    let tool = tool?;
    if request_id.is_empty() {
        return None;
    }
    Some(EdgeApprovalRequest {
        session_id: event
            .get("session_id")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        run_id: event
            .get("run_id")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        request_id,
        tool,
        approval_kind,
        detail,
        display_label,
    })
}

/// Project common structured error envelopes without copying arbitrary fields
/// or exposing credential-bearing diagnostics to a display surface.
fn structured_error_message(value: &Value) -> Option<String> {
    fn detail(value: &Value, depth: usize) -> Option<&str> {
        if depth == 0 {
            return None;
        }
        match value {
            Value::String(text) if !text.trim().is_empty() => Some(text),
            Value::Object(fields) => ["message", "detail", "error", "msg"]
                .into_iter()
                .find_map(|key| fields.get(key).and_then(|value| detail(value, depth - 1))),
            Value::Array(values) => values.iter().find_map(|value| detail(value, depth - 1)),
            _ => None,
        }
    }

    let text = detail(value, 4)?;
    if text.len() > 4096 {
        return None;
    }
    let (redacted, _) =
        astra_text_utils::credential_redaction::redact_credentials_for_display_bounded(text, 4096)
            .ok()?;
    let sanitized: String = redacted
        .chars()
        .filter(|ch| !ch.is_control() || matches!(ch, '\n' | '\t'))
        .collect();
    (!sanitized.trim().is_empty()).then_some(sanitized)
}

/// Preserve ordinary error metadata while accepting only bounded model facts.
fn event_error_metadata(event: &Value) -> Option<Value> {
    let flat = event
        .as_object()
        .and_then(astra_services::models::ModelErrorMetadata::from_details)
        .map(|metadata| metadata.wire_fields());
    let nested = event.get("metadata").cloned();
    let Some(Value::Object(mut fields)) = nested.clone() else {
        return flat.map(Value::Object).or(nested);
    };
    let nested_model = astra_services::models::ModelErrorMetadata::from_details(&fields)
        .map(|metadata| metadata.wire_fields());
    if nested_model.is_some() || flat.is_some() {
        for key in ["source", "retryable", "action", "http_status"] {
            fields.remove(key);
        }
    }
    for key in [
        "provider_http_status",
        "provider_request_id",
        "stream_failure_reason",
        "stream_delivery",
        "provider_diagnostic",
        "recovery_block",
    ] {
        fields.remove(key);
    }
    match (nested_model, flat) {
        (Some(mut nested), Some(flat)) if nested.get("source") == flat.get("source") => {
            nested.extend(flat);
            fields.extend(nested);
        }
        (_, Some(flat)) => fields.extend(flat),
        (Some(nested), None) => fields.extend(nested),
        (None, None) => {}
    }
    Some(Value::Object(fields))
}

fn apply_one_event(
    event: &Value,
    accum: &mut ChatTurnSseAccum,
    edge_pending: &mut Vec<ChatTurnEdgePending>,
    effects: &mut Vec<SseRenderEffect>,
    pending_cleared: &mut bool,
) {
    let etype = event.get("type").and_then(|v| v.as_str()).unwrap_or("");
    if accum.root_identity.run_id().is_none()
        && let Some(existing) = accum.run_id.as_deref()
    {
        let _ = accum.root_identity.bind_legacy_hint(existing);
    }
    // These frames can change the root's answer or outcome. Unscoped
    // legacy frames belong to this physical stream's Run.
    if matches!(
        etype,
        "error" | "text_delta" | "text_done" | "turn_complete" | "turn_done"
    ) && accum.root_identity.run_id().is_some_and(|root| {
        event
            .get("run_id")
            .and_then(Value::as_str)
            .is_some_and(|id| id != root)
    }) {
        return;
    }
    if matches!(etype, "session_info" | "run_started") {
        match accum.root_identity.observe_event(event) {
            Ok(()) => accum.run_id = accum.root_identity.run_id().map(str::to_string),
            Err(error) => {
                // Preserve the original owner so fatal cleanup cannot target a
                // descendant or conflicting replacement identity.
                accum.run_id = accum.root_identity.run_id().map(str::to_string);
                accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                accum.error_message = Some(format!("Invalid SSE root identity: {error}"));
            }
        }
    }
    if matches!(etype, "session_info" | "error")
        && let Some(sid) = event
            .get("session_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|sid| !sid.is_empty())
    {
        match accum.session_id.as_deref() {
            None => accum.session_id = Some(sid.to_string()),
            Some(bound) if bound != sid => {
                accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                accum.error_message = Some(format!(
                    "Invalid SSE session identity: one SSE stream changed session identity from `{bound}` to `{sid}`"
                ));
            }
            Some(_) => {}
        }
    }
    if (accum.error_kind == Some(astra_core::ErrorKind::ContractViolation)
        || accum.has_final_error()
        || accum.run_terminal.is_some()
        || accum.server_loop_terminal)
        && matches!(
            etype,
            "tool_request" | "approval_required" | "approval_batch_required"
        )
    {
        return;
    }
    match etype {
        "runtime_wait" => {
            if accum.run_terminal.is_none()
                && !accum.server_loop_terminal
                && accum
                    .run_id
                    .as_deref()
                    .is_some_and(|run_id| event["run_id"] == run_id)
                && event["reason"] == "agent_input"
                && let Some(waiting) = event["waiting"].as_bool()
            {
                effects.push(SseRenderEffect::RuntimeWait { waiting });
            }
        }
        "warning" => {
            if let Some(message) = event
                .get("message")
                .and_then(Value::as_str)
                .filter(|message| {
                    !message.is_empty()
                        && message.len() <= 1024
                        && !message.chars().any(char::is_control)
                })
            {
                effects.push(SseRenderEffect::SystemWarning(message.to_string()));
            }
        }
        "text_delta" => {
            if let Some(id) = event.get("model_item_id").and_then(Value::as_str) {
                if accum
                    .model_item_id
                    .as_deref()
                    .is_some_and(|previous| previous != id)
                {
                    accum.full_text.clear();
                }
                accum.model_item_id = Some(id.to_string());
            }
            if accum.thinking_active {
                accum.thinking_active = false;
                effects.push(SseRenderEffect::StopThinkingSpinner);
            }
            if let Some(content) = event.get("content").and_then(|v| v.as_str()) {
                accum.full_text.push_str(content);
                effects.push(SseRenderEffect::StreamText {
                    model_item_id: event
                        .get("model_item_id")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    text: content.to_string(),
                });
            }
        }
        "text_done" => {
            accum.model_item_id = event
                .get("model_item_id")
                .and_then(Value::as_str)
                .map(str::to_string);
            if let Some(ft) = event.get("full_text").and_then(|v| v.as_str()) {
                let was_empty = accum.full_text.is_empty();
                // Durable/replayed server streams may contain only the
                // terminal `text_done` event, without the live
                // `text_delta` events that originally produced the answer.
                // Keep the accumulator authoritative even when a bounded
                // provider retry diverged from an already streamed prefix.
                // The render lane only receives a new chunk for an empty
                // accumulator; a changed terminal value is projected by the
                // final stream result, avoiding duplicate append effects.
                if accum.run_terminal.is_none()
                    && event["run_id"]
                        .as_str()
                        .is_some_and(|run_id| accum.root_identity.session_run_id() == Some(run_id))
                {
                    accum.recorded_run_output.text = Some(ft.to_owned());
                }
                if accum.full_text != ft {
                    accum.full_text.clear();
                    accum.full_text.push_str(ft);
                }
                if was_empty && !ft.is_empty() {
                    if accum.thinking_active {
                        accum.thinking_active = false;
                        effects.push(SseRenderEffect::StopThinkingSpinner);
                    }
                    effects.push(SseRenderEffect::StreamText {
                        model_item_id: event
                            .get("model_item_id")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        text: ft.to_string(),
                    });
                }
            }
        }
        "thinking_delta" | "reasoning_delta" | "reasoning_message_content" => {
            if !accum.thinking_active {
                accum.thinking_active = true;
                effects.push(SseRenderEffect::StartThinkingSpinner);
            }
            if let Some(chunk) = event.get("content").and_then(|v| v.as_str()) {
                accum.reasoning_content.push_str(chunk);
                if !chunk.is_empty() {
                    effects.push(SseRenderEffect::ThinkingPreviewChunk {
                        model_item_id: event
                            .get("model_item_id")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        text: chunk.to_string(),
                    });
                }
            }
        }
        "thinking_done" | "reasoning_done" => {
            // Bedrock thinking mode attaches a `signature` that must round-trip
            // to the provider on the next turn inside the assistant message's
            // `reasoningContent` block. Without it, Bedrock rejects with HTTP
            // 400 `messages.N.content.0.thinking.signature: Field required`.
            // Capture here so downstream multi-turn tool-call continuations
            // (headless + delegate paths) can replay it.
            if let Some(sig) = event.get("signature").and_then(|v| v.as_str())
                && !sig.is_empty()
            {
                accum.reasoning_signature.push_str(sig);
            }
            if accum.thinking_active {
                accum.thinking_active = false;
                effects.push(SseRenderEffect::StopThinkingSpinner);
            }
        }
        "agent_communication" => {
            let Ok(event) =
                serde_json::from_value::<astra_turn_types::AgentCommunicationEvent>(event.clone())
            else {
                return;
            };
            if Some(event.observed_by.run_id.as_str()) != accum.root_identity.run_id()
                || event.message_id.trim().is_empty()
                || event.direction != astra_turn_types::AgentCommunicationDirection::Received
                || !event.payload_kind.is_durable()
            {
                return;
            }
            let evidence = astra_turn_types::AgentTranscriptEvidence::AgentCommunication { event };
            let key = evidence.stable_key();
            if !accum
                .transcript_evidence
                .iter()
                .any(|item| item.stable_key() == key)
            {
                accum.transcript_evidence.push(evidence);
            }
        }
        "user_intent_applied" | "user_intent_returned" => {
            let event_run_id = event.get("run_id").and_then(Value::as_str);
            // Descendant control facts may share the physical stream. They
            // must not alter the root conversation reconstructed by the thin
            // client.
            if event_run_id.is_none() || event_run_id != accum.root_identity.run_id() {
                return;
            }
            match parse_user_intent_disposition(event) {
                Ok((intent, astra_turn_types::UserIntentStatus::Returned)) => {
                    effects.push(SseRenderEffect::GuidanceDisposition {
                        intent,
                        status: astra_turn_types::UserIntentStatus::Returned,
                    });
                }
                Ok((intent, _)) => {
                    if let Some(existing) = accum
                        .applied_user_intents
                        .iter()
                        .find(|existing| existing.intent_id == intent.intent_id)
                    {
                        if existing != &intent {
                            accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                            accum.error_message = Some(format!(
                                "user_intent_applied identity `{}` was replayed with conflicting facts",
                                intent.intent_id
                            ));
                        }
                    } else {
                        effects.push(SseRenderEffect::GuidanceDisposition {
                            intent: intent.clone(),
                            status: astra_turn_types::UserIntentStatus::Applied,
                        });
                        accum.applied_user_intents.push(intent);
                    }
                }
                Err(reason) => {
                    accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                    accum.error_message =
                        Some(format!("invalid user_intent_applied event: {reason}"));
                }
            }
        }
        "tool_call_start" => {
            if accum.thinking_active {
                accum.thinking_active = false;
                effects.push(SseRenderEffect::StopThinkingSpinner);
            }
            match normalize_tool_call_for_accum(event) {
                Ok(tool_call) => {
                    let id = tool_call
                        .get("id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let idx = accum.tool_calls.len();
                    accum.tool_calls.push(tool_call);
                    if !id.is_empty() {
                        accum.tool_call_id_index.insert(id, idx);
                    }
                }
                Err(reason) => record_invalid_tool_call(accum, reason),
            }
        }
        "tool_call" => match normalize_tool_call_for_accum(event) {
            Ok(tool_call) => {
                let tc_id = tool_call.get("id").and_then(|v| v.as_str()).unwrap_or("");
                if !tc_id.is_empty() {
                    if let Some(&idx) = accum.tool_call_id_index.get(tc_id) {
                        accum.tool_calls[idx] = tool_call;
                    } else {
                        let idx = accum.tool_calls.len();
                        accum.tool_call_id_index.insert(tc_id.to_string(), idx);
                        accum.tool_calls.push(tool_call);
                    }
                } else {
                    accum.tool_calls.push(tool_call);
                }
            }
            Err(reason) => record_invalid_tool_call(accum, reason),
        },
        "tool_request" => {
            let request_id = event
                .get("request_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let tool = event
                .get("tool")
                .and_then(|v| v.as_str())
                .and_then(normalize_name)
                .map(str::to_string);
            let args = event
                .get("args")
                .cloned()
                .unwrap_or_else(|| Value::Object(Default::default()));
            let schema_admitted_by_server = event
                .get("schema_admitted_by_server")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let execution_timeout_ms = event
                .get("execution_timeout_ms")
                .and_then(Value::as_u64)
                .filter(|seconds| *seconds > 0);
            let execution_deadline_unix_ms = event
                .get("execution_deadline_unix_ms")
                .and_then(Value::as_u64)
                .filter(|deadline| *deadline > 0);
            if let Some(tool) = tool
                && !request_id.is_empty()
            {
                if !schema_admitted_by_server {
                    accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                    accum.error_message = Some(
                        "Server tool_request omitted wire-schema admission evidence".to_string(),
                    );
                    return;
                }
                let admitted_skill_names = event.get("admitted_skill_names").and_then(|value| {
                    let values = value.as_array()?;
                    if values.len() > 512 {
                        return None;
                    }
                    values
                        .iter()
                        .map(|value| {
                            let name = value.as_str()?;
                            (!name.trim().is_empty() && name.len() <= 128).then(|| name.to_string())
                        })
                        .collect::<Option<Vec<_>>>()
                });
                if (matches!(tool.as_str(), "skill" | "discover_skills")
                    || event.get("admitted_skill_names").is_some())
                    && admitted_skill_names.is_none()
                {
                    accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                    accum.error_message = Some(
                        "Server tool_request omitted valid skill directory authority".to_string(),
                    );
                    return;
                }
                let Some(execution_timeout_ms) = execution_timeout_ms else {
                    accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                    accum.error_message = Some(
                        "Server tool_request omitted execution deadline authority".to_string(),
                    );
                    return;
                };
                let Some(execution_deadline_unix_ms) = execution_deadline_unix_ms else {
                    accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                    accum.error_message =
                        Some("Server tool_request omitted absolute execution deadline".to_string());
                    return;
                };
                let command_timeout_cap_ms = event
                    .get("command_timeout_cap_ms")
                    .and_then(Value::as_u64)
                    .filter(|cap| *cap > 0 && *cap <= execution_timeout_ms);
                if (tool == "bash" || event.get("command_timeout_cap_ms").is_some())
                    && command_timeout_cap_ms.is_none()
                {
                    accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                    accum.error_message = Some(
                        "Server tool_request omitted valid command timeout authority".to_string(),
                    );
                    return;
                }
                let work_attribution = event
                    .get("work_attribution")
                    .map(|value| {
                        serde_json::from_value::<astra_services::runs::WorkInvocationAttribution>(
                            value.clone(),
                        )
                    })
                    .transpose();
                let work_attribution = match work_attribution {
                    Ok(value)
                        if value.as_ref().is_none_or(|scope| {
                            scope
                                .validate(event.get("run_id").and_then(Value::as_str))
                                .is_ok()
                        }) =>
                    {
                        value
                    }
                    _ => {
                        accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                        accum.error_message =
                            Some("Server tool_request has invalid Work attribution".into());
                        return;
                    }
                };
                edge_pending.push(ChatTurnEdgePending::ToolRequest {
                    work_attribution,
                    admitted_skill_names,
                    skill_task: event
                        .get("skill_task")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    session_id: event
                        .get("session_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    run_id: event
                        .get("run_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    turn_chain_id: event
                        .get("turn_chain_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    request_id,
                    schema_admitted_by_server,
                    read_only_execution: event
                        .get("read_only_execution")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    // Legacy events carry no invocation policy. Fail closed to
                    // Auto rather than inheriting a Danger foreground executor.
                    executor_permission_mode: event
                        .get("executor_permission_mode")
                        .cloned()
                        .and_then(|value| serde_json::from_value(value).ok())
                        .unwrap_or(astra_turn_types::PermissionMode::Auto),
                    execution_deadline_unix_ms,
                    execution_timeout_ms,
                    execution_deadline_at: tool_request_execution_deadline(
                        execution_timeout_ms,
                        execution_deadline_unix_ms,
                        tokio::time::Instant::now(),
                        received_unix_ms(),
                    ),
                    command_timeout_cap_ms,
                    tool,
                    args,
                });
            }
        }
        "approval_required" => {
            if let Some(request) = approval_request_from_event(event) {
                edge_pending.push(ChatTurnEdgePending::ApprovalRequired {
                    session_id: request.session_id,
                    run_id: request.run_id,
                    request_id: request.request_id,
                    tool: request.tool,
                    approval_kind: request.approval_kind,
                    detail: request.detail,
                    display_label: request.display_label,
                });
            }
        }
        "approval_batch_required" => {
            let session_id = event
                .get("session_id")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let run_id = event
                .get("run_id")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let mut requests = event
                .get("requests")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(approval_request_from_event)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            for request in &mut requests {
                if request.session_id.is_none() {
                    request.session_id.clone_from(&session_id);
                }
                if request.run_id.is_none() {
                    request.run_id.clone_from(&run_id);
                }
            }
            if !requests.is_empty() {
                edge_pending.push(ChatTurnEdgePending::ApprovalBatchRequired {
                    session_id,
                    run_id,
                    requests,
                });
            }
        }
        astra_turn_types::EXPLAIN_ANALYZE_EVENT_TYPE => {
            match explain_analyze_event_from_sse(event) {
                Ok(fact) => {
                    if let Some(&index) = accum.explain_analyze_event_index.get(&fact.event_id) {
                        if accum.explain_analyze_events.get(index) != Some(&fact) {
                            record_invalid_explain_analyze(
                                accum,
                                "event_id was reused with different fact content",
                            );
                        }
                    } else {
                        accum
                            .explain_analyze_event_index
                            .insert(fact.event_id.clone(), accum.explain_analyze_events.len());
                        accum.explain_analyze_events.push(fact);
                    }
                }
                Err(reason) => record_invalid_explain_analyze(accum, reason),
            }
        }
        "stream_gap" => {
            if event
                .get("explain_analyze_recovered")
                .and_then(Value::as_bool)
                != Some(true)
            {
                accum.explain_analyze_degraded = true;
            }
        }
        "turn_complete" | "turn_done" => {
            let mut receipt_failure = None;
            accum.server_loop_terminal =
                event.get("continuation_owner").and_then(Value::as_str) == Some("server");
            if accum.server_loop_terminal {
                edge_pending.clear();
                *pending_cleared = true;
                if accum.thinking_active {
                    accum.thinking_active = false;
                    effects.push(SseRenderEffect::StopThinkingSpinner);
                }
                accum.has_tool_calls = false;
                accum.tool_calls.clear();
                accum.tool_call_id_index.clear();
                match parse_server_loop_execution_summary(event) {
                    Some(summary) => {
                        receipt_failure = remote_tool_receipt_failure(accum, &summary);
                        if receipt_failure.is_none() {
                            accum.guidance_replies = event
                                .get("guidance_replies")
                                .and_then(|value| serde::Deserialize::deserialize(value).ok())
                                .unwrap_or_default();
                        }
                        accum.server_execution_summary = Some(summary);
                    }
                    None => {
                        let receipt_is_missing_or_invalid = event
                            .get("tool_ledger_receipt")
                            .and_then(|value| {
                                serde_json::from_value::<ToolLedgerReceipt>(value.clone()).ok()
                            })
                            .is_none_or(|receipt| receipt.validate().is_err());
                        if receipt_is_missing_or_invalid {
                            receipt_failure = Some(
                                "server-owned terminal omitted a valid tool ledger receipt"
                                    .to_string(),
                            );
                        } else {
                            accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                            accum.error_message = Some(
                                "Server-owned terminal omitted its complete execution summary"
                                    .to_string(),
                            );
                        }
                    }
                }
            } else {
                accum.has_tool_calls = event
                    .get("has_tool_calls")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
            }
            if let Some(assistant_text) = event.get("assistant_text").and_then(|v| v.as_str()) {
                accum.full_text = assistant_text.to_string();
            }
            if accum.server_loop_terminal {
                let execution_state = event.get("execution_state").and_then(Value::as_object);
                let execution_is_interrupted = execution_state
                    .and_then(|state| state.get("status"))
                    .and_then(Value::as_str)
                    == Some("interrupted");
                let interruption = event.get("interruption").filter(|value| value.is_object());
                let kinds_match = execution_state
                    .and_then(|state| state.get("interruption_kind"))
                    .and_then(Value::as_str)
                    .zip(
                        interruption
                            .and_then(|value| value.get("kind"))
                            .and_then(Value::as_str),
                    )
                    .is_some_and(|(execution_kind, record_kind)| execution_kind == record_kind);
                let interruption_projection_coherent =
                    match (execution_is_interrupted, interruption, kinds_match) {
                        (true, Some(interruption), true) => {
                            accum.server_interruption = Some(interruption.clone());
                            true
                        }
                        (false, None, _) => true,
                        _ => {
                            accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                            accum.error_message = Some(
                            "Server terminal interruption projection is missing or inconsistent"
                                .to_string(),
                        );
                            false
                        }
                    };
                if let Some(detail) = receipt_failure
                    && accum.error_kind != Some(astra_core::ErrorKind::ContractViolation)
                {
                    if let Some(interruption) = accum.server_interruption.as_mut() {
                        let evidence = format!("additional execution evidence: {detail}");
                        match interruption
                            .get_mut("error_detail")
                            .and_then(|value| value.as_str())
                            .map(str::to_string)
                        {
                            Some(primary) if !primary.is_empty() => {
                                interruption["error_detail"] =
                                    Value::String(format!("{primary}; {evidence}"));
                            }
                            _ => interruption["error_detail"] = Value::String(evidence),
                        }
                    } else {
                        accum.server_interruption =
                            Some(remote_tool_receipt_incomplete_record(detail));
                    }
                    // A missing receipt makes an otherwise successful/paused
                    // remote execution incomplete.  It must not erase an
                    // authoritative failed/cancelled terminal's original
                    // error evidence merely because that terminal also had a
                    // malformed receipt.
                    let receipt_supersedes_attempt_error =
                        accum.run_terminal.as_ref().is_some_and(|terminal| {
                            matches!(
                                terminal.status,
                                DurableRunTerminalStatus::Completed
                                    | DurableRunTerminalStatus::Paused
                            )
                        });
                    if !accum.has_final_error()
                        && (!accum.pending_attempt_error || receipt_supersedes_attempt_error)
                    {
                        accum.error_kind = None;
                        accum.error_message = None;
                    }
                }
                let owner_supersedes_attempt_error = accum.pending_attempt_error
                    && accum.attempt_error_supersession_eligible
                    && accum.error_kind != Some(astra_core::ErrorKind::ContractViolation)
                    && accum.server_execution_summary.is_some()
                    && interruption_projection_coherent
                    && accum.run_terminal.as_ref().is_some_and(|terminal| {
                        matches!(
                            terminal.status,
                            DurableRunTerminalStatus::Completed | DurableRunTerminalStatus::Paused
                        )
                    });
                if owner_supersedes_attempt_error {
                    accum.error_message = None;
                    accum.error_code = None;
                    accum.error_metadata = None;
                    accum.error_kind = None;
                    accum.pending_attempt_error = false;
                    accum.attempt_error_supersession_eligible = false;
                }
            }
        }
        "session_info" => {}
        "usage" => {
            // Canonical wire shape produced by the runtime (see
            // `astra_runtime::turn::token_usage::TokenUsage`). Fields may be
            // either flat on the event or nested under `"usage"`; flat wins.
            let nested = event.get("usage");
            let raw_usage = Value::Object(
                [
                    "input_tokens",
                    "cached_input_tokens",
                    "cache_creation_tokens",
                    "output_tokens",
                    "total_tokens",
                ]
                .into_iter()
                .filter_map(|key| {
                    event
                        .get(key)
                        .or_else(|| nested.and_then(|u| u.get(key)))
                        .map(|value| (key.to_owned(), value.clone()))
                })
                .collect(),
            );
            let validated = astra_turn_types::CanonicalTokenUsage::from_json(&raw_usage)
                .unwrap_or_else(|_| {
                    astra_turn_types::CanonicalTokenUsage::new(None, None, None, None)
                        .expect("unknown usage is valid")
                });
            let read_u64 = |field: &str| -> Option<u64> {
                event
                    .get(field)
                    .or_else(|| nested.and_then(|u| u.get(field)))
                    .and_then(Value::as_u64)
            };
            let input = read_u64("input_tokens");
            let output = read_u64("output_tokens");
            // Local accum exposes the legacy field names; map them through.
            // (prompt_tokens stores FRESH input — cache read/creation are
            // counted separately below so the sum is the billable total.)
            accum.prompt_tokens = input.unwrap_or(0);
            accum.completion_tokens = output.unwrap_or(0);
            accum.cache_read_tokens = read_u64("cached_input_tokens").unwrap_or(0);
            accum.cache_creation_tokens = read_u64("cache_creation_tokens").unwrap_or(0);
            // Receipt of an accounting event is not evidence of token counts.
            // Empty/null payloads occur when an attempt stops before usage.
            accum.has_usage = input.is_some()
                || output.is_some()
                || read_u64("cached_input_tokens").is_some()
                || read_u64("cache_creation_tokens").is_some();
            // A durable server run terminates with its aggregate usage.  Do
            // not let that aggregate impersonate one provider request in the
            // context rail or cache-rate indicator.
            let usage_scope = event
                .get("usage_scope")
                .or_else(|| nested.and_then(|usage| usage.get("usage_scope")))
                .and_then(Value::as_str);
            accum.qualified_usage =
                if matches!(usage_scope, Some("run_total" | "logical_request_total")) {
                    event
                        .get("qualified_usage")
                        .or_else(|| nested.and_then(|usage| usage.get("qualified_usage")))
                        .filter(|usage| !usage.is_null())
                        .map(|usage| {
                            astra_turn_types::CanonicalTokenUsage::from_json(usage).unwrap_or_else(
                                |_| {
                                    astra_turn_types::CanonicalTokenUsage::new(
                                        None, None, None, None,
                                    )
                                    .expect("unknown usage is valid")
                                },
                            )
                        })
                } else {
                    Some(validated)
                };
            accum.usage_is_run_total = usage_scope == Some("run_total");
            if accum.usage_is_run_total {
                // The Server emits run totals on the root stream before its
                // terminal receipt. Explicit child identity cannot replace them.
                if accum.run_terminal.is_none()
                    && accum.root_identity.session_run_id().is_some_and(|run_id| {
                        event
                            .get("run_id")
                            .is_none_or(|owner| owner.as_str() == Some(run_id))
                    })
                {
                    accum.recorded_run_output.usage =
                        validated.input_tokens().zip(validated.output_tokens());
                }
                accum.run_total_tool_calls = event
                    .get("tool_call_count")
                    .or_else(|| nested.and_then(|usage| usage.get("tool_call_count")))
                    .and_then(Value::as_u64)
                    .and_then(|count| u32::try_from(count).ok());
            }
            if matches!(usage_scope, Some("run_total" | "logical_request_total")) {
                accum.record_last_request_usage(event);
            } else {
                accum.current_request_usage = (|| {
                    astra_turn_types::RequestTokenUsage::try_new(
                        validated.input_tokens()?,
                        validated.cached_input_tokens()?,
                        validated.cache_creation_tokens()?,
                        validated.output_tokens()?,
                    )
                    .ok()
                })();
                accum.current_request_cache_read_tokens = validated.cached_input_tokens();
                accum.current_request_input_tokens = event
                    .get("input_total_tokens")
                    .or_else(|| nested.and_then(|usage| usage.get("input_total_tokens")))
                    .and_then(Value::as_u64)
                    .filter(|tokens| i64::try_from(*tokens).is_ok());
            }
        }
        "context_usage" => accum.record_last_request_usage(event),
        "run_error" => {
            // Fanout descendants cannot fail the root observation stream.
            if accum
                .root_identity
                .run_id()
                .is_some_and(|root| event.get("run_id").and_then(Value::as_str) != Some(root))
            {
                return;
            }
            if accum.error_kind == Some(astra_core::ErrorKind::ContractViolation) {
                return;
            }
            let provisional_interruption = event
                .get("error_code")
                .and_then(Value::as_str)
                .and_then(crate::interruption::InterruptionKind::from_label)
                .is_some_and(|kind| astra_core::ErrorKind::parse_tag(kind.label()).is_none())
                && matches!(event.get("error_kind"), None | Some(Value::Null));
            if provisional_interruption
                && (accum.error_kind.is_some() || accum.pending_attempt_error)
            {
                return;
            }
            accum.error_message = Some(
                event
                    .get("error")
                    .or_else(|| event.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or("Run failed")
                    .to_owned(),
            );
            accum.error_code = event
                .get("error_code")
                .and_then(Value::as_str)
                .map(str::to_owned);
            accum.error_metadata = event_error_metadata(event);
            accum.error_kind = event
                .get("error_kind")
                .or_else(|| event.get("error_code"))
                .and_then(Value::as_str)
                .and_then(astra_core::ErrorKind::parse_tag)
                .or_else(|| {
                    (!provisional_interruption).then_some(astra_core::ErrorKind::ContractViolation)
                });
            // Root failure is final, unlike a recoverable provider-attempt error.
            accum.pending_attempt_error = false;
            accum.attempt_error_supersession_eligible = false;
            accum.explain_analyze_degraded = true;
            edge_pending.clear();
            *pending_cleared = true;
        }
        "error" => {
            if event.get("code").and_then(Value::as_str) == Some("stream_observation_interrupted") {
                // Connection closure revokes queued admission, not the run's
                // outcome or the surviving owner's execution custody.
                edge_pending.clear();
                *pending_cleared = true;
                if accum.error_kind == Some(astra_core::ErrorKind::ContractViolation)
                    || accum.observed_root_terminal().is_some()
                {
                    return;
                }
                let message = event
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("The run outcome was not confirmed");
                accum.error_message = Some(match accum.error_message.take() {
                    Some(cause) => format!("{cause}\n{message}"),
                    None => message.to_owned(),
                });
                accum.error_kind = Some(
                    accum
                        .error_kind
                        .filter(|kind| {
                            !matches!(
                                kind,
                                astra_core::ErrorKind::Cancelled | astra_core::ErrorKind::Unknown
                            )
                        })
                        .unwrap_or(astra_core::ErrorKind::StreamTransport),
                );
                accum.explain_analyze_degraded = true;
                accum.pending_attempt_error = false;
                accum.attempt_error_supersession_eligible = false;
                return;
            }
            // Indexed errors are durable historical events. An error without
            // a replay index is a transport/connection failure and may have
            // cut off later Explain Analyze facts.
            if event.get("index").and_then(Value::as_u64).is_none() {
                accum.explain_analyze_degraded = true;
            }
            // Identity and protocol violations describe the stream itself,
            // not one provider attempt. They are sticky and must never be
            // downgraded by a later attempt-shaped error.
            if accum.error_kind == Some(astra_core::ErrorKind::ContractViolation)
                || accum.has_final_error()
            {
                accum.attempt_error_supersession_eligible = false;
                return;
            }
            let msg = event
                .get("message")
                .and_then(|value| match value {
                    Value::String(text) => Some(text.clone()),
                    _ => structured_error_message(value),
                })
                .or_else(|| event.get("error").and_then(structured_error_message))
                .unwrap_or_else(|| "unknown error".to_string());
            accum.error_message = Some(format!("Error: {msg}"));
            accum.error_code = event
                .get("error_code")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            accum.error_metadata = event_error_metadata(event);
            accum.error_kind = event
                .get("error_kind")
                .and_then(|v| v.as_str())
                .and_then(astra_core::ErrorKind::parse_tag)
                .or_else(|| {
                    event
                        .get("code")
                        .and_then(|v| v.as_str())
                        .and_then(astra_core::ErrorKind::parse_tag)
                });
            if accum.error_kind == Some(astra_core::ErrorKind::ContractViolation)
                && accum.error_code.as_deref()
                    == Some(astra_server_types::RUN_EXECUTION_SUMMARY_MISSING)
                && accum.completed_run_without_execution_summary()
            {
                // The Server's close diagnostic concerns delivery of the
                // later summary. Identity and receipt conflicts remain sticky.
                accum.error_kind = Some(astra_core::ErrorKind::StreamTransport);
            }
            accum.pending_attempt_error = true;
            // An error observed after the durable terminal cannot be
            // retroactively superseded by that earlier terminal.
            accum.attempt_error_supersession_eligible = false;
        }
        "compaction" => {
            // Same root scope as `context_meta`: a delegated child or a frame
            // after settlement must not describe this conversation.
            if accum.run_terminal.is_some()
                || event
                    .get("run_id")
                    .and_then(Value::as_str)
                    .is_some_and(|run_id| Some(run_id) != accum.root_identity.run_id())
            {
                return;
            }
            if let Some(compaction) = accum
                .projected_compactions
                .project(accum.root_identity.run_id(), event)
            {
                effects.push(SseRenderEffect::Compaction(compaction));
            }
        }
        "context_meta" => {
            // Only live root progress can update the prompt. A delayed frame
            // cannot restore evidence discarded at settlement.
            if accum.run_terminal.is_some()
                || event
                    .get("run_id")
                    .and_then(Value::as_str)
                    .is_some_and(|run_id| Some(run_id) != accum.root_identity.run_id())
            {
                return;
            }
            // Keep the breakdown, token estimate and identity from one event.
            accum.system_prompt_tokens = event
                .get("system_prompt_tokens")
                .and_then(Value::as_u64)
                .and_then(|t| u32::try_from(t).ok());
            accum.system_prompt_breakdown = event.get("system_prompt_breakdown").cloned();
            let manifest = event.get("context_manifest_trace");
            if let Some(trace) = manifest {
                // Progress loss may hide preparation. A changed request ID
                // also severs the previous physical usage and cache split.
                let request_id = trace.pointer("/request_identity/request_id");
                if trace.pointer("/wire/budget").is_some()
                    && (request_id.is_none()
                        || request_id
                            != accum.context_manifest_trace.as_ref().and_then(|previous| {
                                previous.pointer("/request_identity/request_id")
                            }))
                {
                    accum.current_request_usage = None;
                    accum.current_request_input_tokens = None;
                    accum.current_request_cache_read_tokens = None;
                }
            }
            accum.context_manifest_trace = manifest.cloned();
            if let Some(tools) = event.get("visible_tools").and_then(Value::as_array) {
                let latest = accum.latest_provider_tools.get_or_insert_default();
                latest.deferred_available = event
                    .get("deferred_available")
                    .and_then(Value::as_u64)
                    .and_then(|count| u32::try_from(count).ok());
                // The surface normally stays identical over many tool rounds.
                let names = tools.iter().filter_map(Value::as_str);
                if !names
                    .clone()
                    .eq(latest.visible_tools.iter().map(String::as_str))
                {
                    let mut seen = std::collections::HashSet::new();
                    latest.visible_tools = names
                        .filter(|&name| seen.insert(name))
                        .map(str::to_owned)
                        .collect();
                }
                accum
                    .first_provider_visible_tools
                    .get_or_insert_with(|| latest.visible_tools.clone());
            }
            if let Some(compactions) = event.get("compactions").and_then(Value::as_array) {
                for value in compactions {
                    let Ok(observation) =
                        serde_json::from_value::<ContextCompactionObservation>(value.clone())
                    else {
                        continue;
                    };
                    if !observation.is_consistent() {
                        continue;
                    }
                    if let Some(existing) = accum
                        .context_compactions
                        .iter_mut()
                        .find(|existing| existing.id == observation.id)
                    {
                        *existing = observation;
                    } else {
                        accum.context_compactions.push(observation);
                    }
                }
            }
        }
        "injection_freshness" => {
            // wip-7 wire shape: fingerprints only, no raw text.
            // `channels: [{tag, hash, bytes, is_empty}, ...]`. If the
            // event arrives in any legacy shape (e.g. wip-5's `texts:`
            // container) we deliberately drop it — the transform
            // allowlist already strips that at the external boundary,
            // but we don't want to populate a fingerprint bundle from
            // a raw-text event either (that would suggest the channel
            // was observed when the bridge actually regressed to the
            // old shape). `injection_fingerprints` stays `None`
            // so the CLI observer treats those channels as untracked.
            if let Some(arr) = event.get("channels").and_then(|v| v.as_array()) {
                let mut channels = Vec::with_capacity(arr.len());
                for item in arr {
                    let Some(obj) = item.as_object() else {
                        continue;
                    };
                    let tag = obj
                        .get("tag")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    if tag.is_empty() {
                        continue;
                    }
                    let hash = obj.get("hash").and_then(|v| v.as_u64()).unwrap_or(0);
                    let bytes = obj.get("bytes").and_then(|v| v.as_u64()).unwrap_or(0);
                    // `is_empty` is authoritative when present; else
                    // derive from bytes==0 for robustness.
                    let is_empty = obj
                        .get("is_empty")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(bytes == 0);
                    channels.push(InjectionChannelFingerprint {
                        tag,
                        hash,
                        bytes,
                        is_empty,
                    });
                }
                accum.injection_fingerprints = Some(InjectionFingerprints { channels });
            }
        }
        "run_started" => {}
        "run_finished" => {
            let event_run_id = event
                .get("run_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty());
            // Root streams intentionally project descendant lifecycle. Scope
            // before strict terminal parsing: child protocol evolution or a
            // malformed child terminal must not poison the physical owner.
            if event_run_id == accum.run_id.as_deref() {
                if accum.thinking_active {
                    accum.thinking_active = false;
                    effects.push(SseRenderEffect::StopThinkingSpinner);
                }
                match durable_run_terminal_from_event(event) {
                    Ok(Some(terminal)) => {
                        if accum.run_terminal.is_none()
                            && event.get("context_not_saved").and_then(Value::as_bool) == Some(true)
                        {
                            effects.push(SseRenderEffect::SystemWarning(
                                "This turn's conversation history could not be saved. Check tool results and current state before continuing.".into(),
                            ));
                        }
                        if let Some(interruption) = terminal.interruption.as_ref() {
                            let coherent = accum.error_kind.is_none()
                                && !accum.pending_attempt_error
                                && accum.error_message.as_ref().is_none_or(|message| {
                                    message == &interruption.user_message
                                        && accum.error_code.as_deref()
                                            == Some(interruption.kind.label())
                                })
                                && accum.server_interruption.as_ref().is_none_or(|previous| {
                                    serde_json::from_value::<
                                            crate::interruption::InterruptionRecord,
                                        >(previous.clone())
                                        .is_ok_and(|previous| previous == *interruption)
                                });
                            if !coherent {
                                accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                                accum.error_message =
                                    Some("Conflicting failed interruption terminal".into());
                                return;
                            }
                        }
                        let diagnostics = event
                            .get("turn_diagnostics")
                            .filter(|value| !value.is_null())
                            .map(|value| {
                                crate::evaluation::turn_diagnostics_from_terminal(
                                    value,
                                    accum.session_id.as_deref(),
                                    &terminal.run_id,
                                    terminal.owner_generation,
                                    event
                                        .get("status")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default(),
                                )
                            })
                            .transpose();
                        let diagnostics = match diagnostics {
                            Ok(diagnostics) => diagnostics,
                            Err(error) => {
                                accum.turn_diagnostics = None;
                                accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                                accum.error_message =
                                    Some(format!("Invalid terminal turn diagnostics: {error}"));
                                return;
                            }
                        };
                        if accum
                            .run_terminal
                            .as_ref()
                            .is_some_and(|previous| previous != &terminal)
                            || (accum.run_terminal.is_some()
                                && serde_json::to_value(&accum.turn_diagnostics).ok()
                                    != serde_json::to_value(&diagnostics).ok())
                        {
                            accum.turn_diagnostics = None;
                            accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                            accum.error_message =
                                Some("Conflicting root terminal diagnostics".into());
                            return;
                        }
                        if accum.has_final_error()
                            && terminal.owner_generation.is_none()
                            && accum.error_kind != Some(astra_core::ErrorKind::ContractViolation)
                            && (terminal.status != DurableRunTerminalStatus::Failed
                                || terminal
                                    .error_kind
                                    .is_some_and(|kind| Some(kind) != accum.error_kind))
                        {
                            accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                            accum.error_message =
                                Some("Root failure contradicted by terminal outcome".into());
                            return;
                        }
                        if accum.error_kind != Some(astra_core::ErrorKind::ContractViolation)
                            && matches!(
                                terminal.status,
                                DurableRunTerminalStatus::Failed
                                    | DurableRunTerminalStatus::Cancelled
                            )
                        {
                            let prior_error_kind = accum.error_kind.or_else(|| {
                                accum
                                    .error_code
                                    .as_deref()
                                    .and_then(astra_core::ErrorKind::parse_tag)
                            });
                            let terminal_error_code =
                                event.get("error_code").and_then(Value::as_str);
                            // A typed owner terminal can confirm an earlier attempt-shaped
                            // error as the root failure; do not discard its metadata merely
                            // because the pre-terminal error was still marked pending.
                            let same_root_failure = accum.error_message.is_some()
                                && terminal
                                    .error_kind
                                    .is_none_or(|kind| Some(kind) == prior_error_kind)
                                && terminal.error.as_deref().is_none_or(|message| {
                                    Some(message) == accum.error_message.as_deref()
                                })
                                && terminal_error_code
                                    .is_none_or(|code| Some(code) == accum.error_code.as_deref())
                                && (terminal.error_kind.is_some()
                                    || terminal.error.is_some()
                                    || terminal_error_code.is_some());
                            let metadata = event_error_metadata(event);
                            if metadata.is_some() || !same_root_failure {
                                accum.error_metadata = metadata;
                            }
                        }
                        if terminal.owner_generation.is_some()
                            && accum.error_message.is_some()
                            && accum.error_kind != Some(astra_core::ErrorKind::ContractViolation)
                        {
                            match terminal.status {
                                DurableRunTerminalStatus::Failed
                                | DurableRunTerminalStatus::Cancelled => {
                                    accum.error_kind =
                                        if terminal.status == DurableRunTerminalStatus::Cancelled {
                                            Some(astra_core::ErrorKind::Cancelled)
                                        } else {
                                            terminal.error_kind
                                        };
                                    let owner_message =
                                        terminal.error.clone().unwrap_or_else(|| {
                                            if terminal.status
                                                == DurableRunTerminalStatus::Cancelled
                                            {
                                                format!(
                                                    "Server run {} was cancelled",
                                                    terminal.run_id
                                                )
                                            } else {
                                                format!("Server run {} failed", terminal.run_id)
                                            }
                                        });
                                    let prior = accum
                                        .error_message
                                        .take()
                                        .filter(|prior| prior != &owner_message);
                                    accum.error_message = Some(match prior {
                                        Some(prior) => format!("{owner_message}\n{prior}"),
                                        None => owner_message,
                                    });
                                    accum.error_code = event
                                        .get("error_code")
                                        .and_then(Value::as_str)
                                        .map(str::to_owned);
                                    accum.pending_attempt_error = false;
                                }
                                DurableRunTerminalStatus::Completed
                                | DurableRunTerminalStatus::Paused => {
                                    // The receipt selects execution status; the existing
                                    // completion projection resolves its final response.
                                    accum.pending_attempt_error = accum.error_message.is_some();
                                }
                                DurableRunTerminalStatus::Delegated => {}
                            }
                        }
                        if let Some(interruption) = terminal.interruption.as_ref() {
                            accum.server_interruption = Some(interruption.to_json());
                            accum.error_message = Some(interruption.user_message.clone());
                            accum.error_code = Some(interruption.kind.label().into());
                        }
                        accum.turn_diagnostics = diagnostics;
                        accum.attempt_error_supersession_eligible = accum.pending_attempt_error
                            && accum.error_kind != Some(astra_core::ErrorKind::ContractViolation)
                            && matches!(
                                terminal.status,
                                DurableRunTerminalStatus::Completed
                                    | DurableRunTerminalStatus::Paused
                            );
                        if let Some(context) = terminal.last_request_context.as_ref() {
                            accum.apply_terminal_request_context(context);
                        } else {
                            accum.clear_prompt_evidence();
                        }
                        accum.run_terminal = Some(terminal);
                        edge_pending.clear();
                        *pending_cleared = true;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        accum.attempt_error_supersession_eligible = false;
                        accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                        accum.error_message =
                            Some(format!("Invalid durable run terminal: {error}"));
                    }
                }
            } else if event_run_id.is_none() {
                accum.error_kind = Some(astra_core::ErrorKind::ContractViolation);
                accum.error_message = Some(
                    "Invalid durable run terminal: run_finished event omitted its durable run_id"
                        .to_string(),
                );
            }
        }
        _ => {
            // Capture finish_reason from the final SSE chunk when the API
            // streams it as `choices[0].finish_reason`. This is the raw
            // OpenAI-protocol value: "stop", "length", "tool_calls", etc.
            if accum.finish_reason.is_none() {
                if let Some(reason) = event
                    .get("choices")
                    .and_then(|v| v.as_array())
                    .and_then(|choices| choices.first())
                    .and_then(|choice| choice.get("finish_reason"))
                    .and_then(|v| v.as_str())
                {
                    if !reason.is_empty() {
                        accum.finish_reason = Some(reason.to_string());
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum CompactionIdentity {
    Notice(uuid::Uuid),
    Index(u32),
}

/// Root history reductions shared by live delivery and read-only reattachment.
#[derive(Debug, Clone, Default)]
pub struct ProjectedCompactions {
    seen: std::collections::BTreeSet<(String, CompactionIdentity)>,
    tokens_freed: u64,
}

impl ProjectedCompactions {
    /// Settle savings for this attachment, retaining notice identities for replay.
    pub fn take_tokens_freed(&mut self) -> u64 {
        std::mem::take(&mut self.tokens_freed)
    }

    /// Live frames nest counters under `data`. Replay can also flatten them.
    /// Rebuild the notice from valid typed fields before recording its identity.
    fn project(&mut self, root: Option<&str>, event: &Value) -> Option<CompactionEvent> {
        let fields = event
            .get("data")
            .filter(|data| data.is_object())
            .unwrap_or(event);
        let compaction = CompactionEvent::from_server_fields(fields)?;
        compaction.user_notice()?;

        // Replay adds an index, so prefer the identity assigned before fanout.
        // Older indexed frames still work. Never infer identity from text or counters.
        let identity = fields["compaction_id"]
            .as_str()
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            .map(CompactionIdentity::Notice)
            .or_else(|| {
                let index = u32::try_from(event["index"].as_u64()?).ok()?;
                Some(CompactionIdentity::Index(index))
            });
        if let (Some(root), Some(identity)) = (root, identity)
            && !self.seen.insert((root.to_owned(), identity))
        {
            return None;
        }
        if compaction.kind != CompactionKind::PressureWarning {
            self.tokens_freed = self.tokens_freed.saturating_add(compaction.tokens_freed);
        }
        Some(compaction)
    }
}

fn parse_server_loop_execution_summary(event: &Value) -> Option<ServerLoopExecutionSummary> {
    let bounded_u32 = |field: &str| {
        event
            .get(field)
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
    };
    let tool_calls_count = bounded_u32("tool_calls_count")?;
    let observation_tool_calls_count = bounded_u32("observation_tool_calls_count")?;
    let raw_tools = event.get("tools_used")?.as_array()?;
    let mut tools_used = normalize_name_list(
        raw_tools
            .iter()
            .map(Value::as_str)
            .collect::<Option<Vec<_>>>()?
            .into_iter()
            .map(str::to_string),
    );
    tools_used.sort_unstable();
    let llm_rounds = bounded_u32("llm_rounds")?;
    let tool_ledger_receipt =
        serde_json::from_value::<ToolLedgerReceipt>(event.get("tool_ledger_receipt")?.clone())
            .ok()?;
    tool_ledger_receipt.validate().ok()?;
    // Usage coverage describes every logical provider call owned by the run,
    // including admission/settlement sidecars.  It is therefore independent
    // of `llm_rounds`, which counts primary request attempts.  Telemetry is
    // optional evidence and must never revoke an otherwise valid durable
    // terminal authority.
    let token_usage_coverage = event.get("token_usage_coverage").and_then(|coverage| {
        let parsed = TokenUsageCoverage {
            attempts: coverage
                .get("attempts")
                .and_then(Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())?,
            provider_reported: coverage
                .get("provider_reported")
                .and_then(Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())?,
            unavailable: coverage
                .get("unavailable")
                .and_then(Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())?,
        };
        (coverage.get("scope").and_then(Value::as_str) == Some("logical_provider_calls")
            && parsed.is_valid()
            && coverage.get("status").and_then(Value::as_str) == Some(parsed.status()))
        .then_some(parsed)
    });
    // Feedback tracks logical loop progress. Preparation can fail before
    // dispatch and a single iteration can retry. Select by frame validity
    // and accepted identity (runtime_feedback_for), never by request count.
    let runtime_feedback = event
        .get("runtime_feedback")
        .and_then(|value| serde_json::from_value::<RuntimeFeedbackFrame>(value.clone()).ok())
        .filter(RuntimeFeedbackFrame::is_valid);
    if observation_tool_calls_count > tool_calls_count
        || (tool_calls_count == 0) != tools_used.is_empty()
    {
        return None;
    }
    Some(ServerLoopExecutionSummary {
        tool_calls_count,
        observation_tool_calls_count,
        tools_used,
        llm_rounds,
        tool_ledger_receipt,
        token_usage_coverage,
        runtime_feedback,
    })
}

fn remote_tool_receipt_incomplete_record(detail: impl Into<String>) -> Value {
    serde_json::json!({
        "kind": "execution_incomplete",
        "resume_action": "continue_immediately",
        "user_message": "Remote tool execution did not produce a complete terminal receipt.",
        "has_checkpoint": false,
        "tool_calls_completed": 0,
        "turns_completed": 0,
        "remaining_turns": 0,
        "error_detail": detail.into(),
    })
}

fn remote_tool_receipt_failure(
    accum: &ChatTurnSseAccum,
    summary: &ServerLoopExecutionSummary,
) -> Option<String> {
    let receipt = &summary.tool_ledger_receipt;
    if receipt.run_id != accum.run_id.as_deref().unwrap_or_default() {
        return Some("remote tool receipt is bound to a different run".to_string());
    }
    let Some(terminal) = accum.run_terminal.as_ref() else {
        return Some("remote tool receipt has no matching durable run terminal".to_string());
    };
    if terminal.run_id != receipt.run_id
        || terminal.owner_generation != Some(receipt.owner_generation)
    {
        return Some("remote tool receipt disagrees with durable run generation".to_string());
    }
    if !receipt.consistent {
        return Some("remote tool receipt reports conflicting lifecycle facts".to_string());
    }
    if receipt.attempted != summary.tool_calls_count {
        return Some(format!(
            "remote tool receipt covers {} of {} reported attempt(s)",
            receipt.attempted, summary.tool_calls_count
        ));
    }
    if receipt.unresolved > 0 {
        return Some(format!(
            "remote tool receipt has {} unresolved attempt(s)",
            receipt.unresolved
        ));
    }
    None
}

/// Parse one SSE event, update `accum`, and append edge work.
pub fn dispatch_chat_turn_sse_event_block(
    block: &str,
    accum: &mut ChatTurnSseAccum,
    edge_pending: &mut Vec<ChatTurnEdgePending>,
) -> Vec<SseRenderEffect> {
    let mut frames = SseBlankLineUtf8Buf::new();
    let mut input = block.as_bytes();
    let mut effects = Vec::new();
    while !input.is_empty() && !accum.stream_complete {
        match frames.next_frame(&mut input, None) {
            Ok(Some(frame)) => effects.extend(dispatch_one_sse_event(&frame, accum, edge_pending)),
            Ok(None) => break,
            Err(_) => unreachable!("a Rust string has valid UTF-8"),
        }
    }
    if !accum.stream_complete {
        let tail = frames.take_buf().expect("a Rust string has valid UTF-8");
        if !tail.is_empty() {
            effects.extend(dispatch_one_sse_event(&tail, accum, edge_pending));
        }
    }
    effects
}

fn dispatch_one_sse_event(
    block: &str,
    accum: &mut ChatTurnSseAccum,
    edge_pending: &mut Vec<ChatTurnEdgePending>,
) -> Vec<SseRenderEffect> {
    match validated_sse_event(block) {
        Ok(event) => dispatch_decoded_sse_event(event.as_ref(), accum, edge_pending).0,
        Err(_) => {
            accum.thinking_active = false;
            if accum.error_message.is_none() {
                accum.error_message = Some("Error: invalid JSON in SSE data".to_string());
            }
            vec![SseRenderEffect::StopThinkingSpinner]
        }
    }
}

pub(crate) fn dispatch_decoded_sse_event(
    parsed: Option<&SseJsonEvent>,
    accum: &mut ChatTurnSseAccum,
    edge_pending: &mut Vec<ChatTurnEdgePending>,
) -> (Vec<SseRenderEffect>, bool) {
    if accum.stream_complete {
        return (Vec::new(), false);
    }
    let mut effects = Vec::new();
    let mut pending_cleared = false;
    if let Some(SseJsonEvent::Data(event)) = parsed {
        apply_one_event(
            event,
            accum,
            edge_pending,
            &mut effects,
            &mut pending_cleared,
        );
        if accum.error_kind == Some(astra_core::ErrorKind::ContractViolation) {
            accum.turn_diagnostics = None;
        }
    }
    if matches!(parsed, Some(SseJsonEvent::Done)) {
        if accum.thinking_active {
            accum.thinking_active = false;
            effects.push(SseRenderEffect::StopThinkingSpinner);
        }
        accum.stream_complete = true;
    }
    (effects, pending_cleared)
}

/// Buffers lossy UTF-8 from a `/chat/turn` body stream, yields complete blank-line SSE blocks, and
/// records [`ChatTurnSseFramer::ttft_ms`] on the first text or reasoning payload
/// (`text_delta`, `content_block_delta`, `thinking_delta`, `reasoning_delta`,
/// `reasoning_message_content`).
#[derive(Debug)]
pub struct ChatTurnSseFramer {
    sse: SseBlankLineUtf8Buf,
    stream_start: Instant,
    pub ttft_ms: Option<u64>,
    first_token_recorded: bool,
}

impl ChatTurnSseFramer {
    pub fn new() -> Self {
        Self {
            sse: SseBlankLineUtf8Buf::new(),
            stream_start: Instant::now(),
            ttft_ms: None,
            first_token_recorded: false,
        }
    }

    fn note_ttft_from_raw_event_text(&mut self, event_block: &str) {
        if self.first_token_recorded {
            return;
        }
        if event_block.contains("\"text_delta\"")
            || event_block.contains("\"content_block_delta\"")
            || event_block.contains("\"thinking_delta\"")
            || event_block.contains("\"reasoning_delta\"")
            || event_block.contains("\"reasoning_message_content\"")
            || event_block.contains("\"tool_call_start\"")
            || event_block.contains("\"tool_call\"")
        {
            self.ttft_ms = Some(self.stream_start.elapsed().as_millis() as u64);
            self.first_token_recorded = true;
        }
    }

    /// Append one HTTP chunk; returns every **complete** UTF-8 SSE event block (may be empty).
    pub fn push_bytes(&mut self, bytes: &[u8]) -> Result<Vec<String>, SseUtf8Error> {
        let blocks = self.sse.push_bytes(bytes)?;
        for b in &blocks {
            self.note_ttft_from_raw_event_text(b);
        }
        Ok(blocks)
    }

    pub(crate) fn next_frame(
        &mut self,
        input: &mut &[u8],
    ) -> Result<Option<String>, astra_core::sse_blocks::SseFrameError> {
        let block = self.sse.next_frame(input, Some(16 * 1024 * 1024))?;
        if let Some(block) = &block {
            self.note_ttft_from_raw_event_text(block);
        }
        Ok(block)
    }

    /// After the byte stream ends: run TTFT detection on any trailing bytes, then take the buffer
    /// for a final [`dispatch_chat_turn_sse_event_block`] pass (partial event without `\n\n` yet).
    pub fn take_trailing_dispatch_blob(&mut self) -> Result<String, SseUtf8Error> {
        let tail = self.sse.take_buf()?;
        self.note_ttft_from_raw_event_text(&tail);
        Ok(tail)
    }
}

impl Default for ChatTurnSseFramer {
    fn default() -> Self {
        Self::new()
    }
}

/// Result of parsing a full UTF-8 `/chat/turn`-style SSE body in one shot (tests, fixtures, future headless clients).
#[derive(Debug)]
pub struct ParsedChatTurnSseBody {
    pub accum: ChatTurnSseAccum,
    pub edge_pending: Vec<ChatTurnEdgePending>,
    pub render_effects: Vec<SseRenderEffect>,
    pub ttft_ms: Option<u64>,
}

/// Parse an entire response body as UTF-8.
pub fn parse_chat_turn_sse_utf8_body(body: &str) -> ParsedChatTurnSseBody {
    let mut framer = ChatTurnSseFramer::new();
    let mut accum = ChatTurnSseAccum::default();
    let mut pending = Vec::new();
    let mut render_effects = Vec::new();
    for block in framer
        .push_bytes(body.as_bytes())
        .expect("a Rust str must produce valid UTF-8 SSE blocks")
    {
        render_effects.extend(dispatch_chat_turn_sse_event_block(
            &block,
            &mut accum,
            &mut pending,
        ));
    }
    let tail = framer
        .take_trailing_dispatch_blob()
        .expect("a Rust str must produce valid UTF-8 SSE tail");
    if !tail.trim().is_empty() {
        render_effects.extend(dispatch_chat_turn_sse_event_block(
            &tail,
            &mut accum,
            &mut pending,
        ));
    }
    ParsedChatTurnSseBody {
        accum,
        edge_pending: pending,
        render_effects,
        ttft_ms: framer.ttft_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_tool_deadline_is_capped_by_the_issued_relative_budget() {
        let received = tokio::time::Instant::now();
        let wall_ms = 1_000_000;
        assert_eq!(
            tool_request_execution_deadline(500, wall_ms + 60_000, received, wall_ms),
            received + std::time::Duration::from_millis(500),
        );
        assert_eq!(
            tool_request_execution_deadline(500, wall_ms - 1, received, wall_ms),
            received
        );
        assert_eq!(
            tool_request_execution_deadline(u64::MAX, u64::MAX, received, wall_ms),
            received + crate::edge_ledger::MAX_LEDGER_ENTRY_AGE,
        );
    }

    #[test]
    fn hook_config_diagnostics_are_advisory_render_effects() {
        let mut accum = ChatTurnSseAccum {
            full_text: "answer".into(),
            ..Default::default()
        };
        let mut pending = Vec::new();
        let wire = serde_json::json!({
            "type": "warning", "code": "hook_configuration",
            "message": "Hook configuration .astra/hooks.json at hooks[0].event: invalid event",
        });
        let projected = astra_services::runs::transform_run_event_for_client(wire.clone());
        let effects = dispatch_chat_turn_sse_event_block(
            &format!("data: {projected}\n\n"),
            &mut accum,
            &mut pending,
        );
        assert!(
            matches!(effects.as_slice(), [SseRenderEffect::SystemWarning(message)] if message == wire["message"].as_str().unwrap())
        );
        assert_eq!(accum.full_text, "answer");
        assert!(accum.error_message.is_none());
        assert!(!accum.stream_complete);
        assert!(pending.is_empty());
        for message in ["", "bad\ncontrol", "\u{1b}[31m"] {
            let event = serde_json::json!({"type": "warning", "message": message});
            assert!(
                dispatch_chat_turn_sse_event_block(
                    &format!("data: {event}\n\n"),
                    &mut accum,
                    &mut pending
                )
                .is_empty()
            );
        }
    }

    fn server_feedback_frame() -> crate::context_feedback::RuntimeFeedbackFrame {
        serde_json::from_value(serde_json::json!({
            "schema_version": crate::context_feedback::RuntimeFeedbackFrame::SCHEMA_VERSION,
            "identity": {
                "session_id": "session-1",
                "run_id": "run-1",
                "agent_id": "agent-1",
                "model_id": "deepseek-v4-flash",
                "topology": "server_only"
            },
            "progress": {
                "session_turn": 4,
                "agentic_round_index": 2,
                "llm_rounds_completed": 3,
                "slice_round_limit": 60,
                "slice_rounds_remaining": 57
            },
            "context": {
                "model_context_window_tokens": 1000000,
                "effective_input_limit_tokens": 800000,
                "estimated_input_tokens": 840000,
                "token_pressure": 1.05,
                "compaction_tier": "compact_history"
            },
            "request_usage": {
                "prompt": 100,
                "cache_read": 200,
                "cache_creation": 0,
                "completion": 20
            },
            "run_usage": {
                "prompt": 300,
                "cache_read": 600,
                "cache_creation": 0,
                "completion": 60
            },
            "was_truncated": false,
            "policy_feedback": {
                "state": "evaluated",
                "schema_version": crate::context_feedback::RuntimePolicyFeedbackSet::SCHEMA_VERSION,
            "recovery": null,
                "revision": 2,
                "evaluated_at_round": 2,
                "subject": {
                    "kind": "work_item",
                    "attempt_id": "attempt-1",
                    "item_id": "item-1",
                    "item_revision": 1,
                    "objective": "Inspect one bounded target",
                    "expected_result": "One verified result"
                },
                "entries": [{
                    "signal": "search_fanout",
                    "stage": "observe",
                    "observed_at_round": 2,
                    "evidence_count": 3,
                    "recommendation": "narrow_evidence_search"
                }]
            }
        }))
        .expect("valid server feedback frame")
    }

    fn server_summary_tool_receipt(
        attempted: u32,
    ) -> crate::tool_ledger_receipt::ToolLedgerReceipt {
        crate::tool_ledger_receipt::ToolLedgerReceipt::new(
            "run-1",
            1,
            attempted,
            attempted,
            0,
            crate::tool_ledger_receipt::ToolLedgerResultClassCounts {
                succeeded: attempted,
                ..Default::default()
            },
            u64::from(attempted),
            crate::tool_ledger_receipt::EMPTY_TOOL_LEDGER_ROOT,
            true,
        )
    }

    #[test]
    fn failed_root_only_accepts_its_own_valid_tool_receipt() {
        let mut event = serde_json::json!({
            "type":"run_finished", "status":"failed", "run_id":"run-1",
            "owner_generation":1, "tool_ledger_receipt":server_summary_tool_receipt(2),
        });
        let read = |event: &Value| {
            durable_run_terminal_from_event(event)
                .unwrap()
                .unwrap()
                .tool_ledger
        };
        assert_eq!(read(&event).unwrap().attempted, 2);
        for (field, value) in [
            ("run_id", serde_json::json!("other")),
            ("owner_generation", serde_json::json!(2)),
            ("owner_generation", Value::Null),
        ] {
            let mut other = event.clone();
            other[field] = value;
            assert!(read(&other).is_none());
        }
        event["tool_ledger_receipt"]["digest"] = serde_json::json!("0".repeat(64));
        assert!(read(&event).is_none());
    }

    #[test]
    fn remote_server_feedback_uses_accepted_run_identity_and_server_progress() {
        let frame = server_feedback_frame();
        let summary = ServerLoopExecutionSummary {
            llm_rounds: 3,
            tool_ledger_receipt: server_summary_tool_receipt(0),
            runtime_feedback: Some(frame.clone()),
            ..Default::default()
        };
        let select = |summary: &ServerLoopExecutionSummary| {
            summary
                .runtime_feedback_for(Some("session-1"), Some("run-1"), Some("deepseek-v4-flash"))
                .cloned()
        };
        // Server admission may advance after a restore read. Neither the
        // replica's counter nor that earlier read can fence this run's turn.
        for server_turn in [1, 4, 21] {
            let mut accepted = summary.clone();
            accepted
                .runtime_feedback
                .as_mut()
                .unwrap()
                .progress
                .session_turn = server_turn;
            assert_eq!(
                select(&accepted).unwrap().progress.session_turn,
                server_turn
            );
        }
        let mut foreign_receipt = summary.clone();
        foreign_receipt.tool_ledger_receipt.run_id = "foreign-run".into();
        assert!(select(&foreign_receipt).is_none());
        let mut invalid = summary.clone();
        invalid
            .runtime_feedback
            .as_mut()
            .unwrap()
            .progress
            .session_turn = 0;
        assert!(select(&invalid).is_none());
        for (session, run, model) in [
            (None, Some("run-1"), Some("deepseek-v4-flash")),
            (
                Some("foreign-session"),
                Some("run-1"),
                Some("deepseek-v4-flash"),
            ),
            (
                Some("session-1"),
                Some("foreign-run"),
                Some("deepseek-v4-flash"),
            ),
            (Some("session-1"), Some("run-1"), Some("foreign-model")),
        ] {
            assert!(summary.runtime_feedback_for(session, run, model).is_none());
        }
    }

    fn dispatch_diagnostics_event(accum: &mut ChatTurnSseAccum, event: &Value) {
        dispatch_chat_turn_sse_event_block(&format!("data: {event}\n\n"), accum, &mut Vec::new());
    }

    fn terminal_diagnostics_wire(status: &str) -> Value {
        use astra_services::session_journal::{JournalEvent, TurnDiagnostics};
        let event = JournalEvent::turn_diagnostics(
            "session",
            9,
            &TurnDiagnostics {
                source: "server_runtime".into(),
                run_status: status.into(),
                execution_owner_generation: Some(4),
                llm_rounds: 9,
                unresolved_tool_outcomes: [("test_failure".into(), 2)].into(),
                blocked_tool_calls: 1,
            },
        )
        .with_producer_scope(Some("root"));
        serde_json::json!({"type":"run_finished", "run_id":"root", "owner_generation":4,
            "status":status, "turn_diagnostics":event})
    }

    #[test]
    fn root_terminal_evaluation_preserves_the_canonical_fact_and_replay_duplicate() {
        for status in ["completed", "delegated", "failed", "cancelled", "paused"] {
            let mut accum = ChatTurnSseAccum::default();
            dispatch_diagnostics_event(
                &mut accum,
                &serde_json::json!({"type":"session_info", "session_id":"session", "run_id":"root"}),
            );
            let wire = terminal_diagnostics_wire(status);
            dispatch_diagnostics_event(&mut accum, &wire);
            assert_eq!(accum.error_kind, None);
            assert_eq!(
                serde_json::to_value(accum.turn_diagnostics.as_ref().unwrap()).unwrap(),
                wire["turn_diagnostics"]
            );
            dispatch_diagnostics_event(&mut accum, &wire);
            assert_eq!(accum.error_kind, None);
        }
        let mut accum = ChatTurnSseAccum::default();
        dispatch_diagnostics_event(
            &mut accum,
            &serde_json::json!({"type":"session_info", "session_id":"session", "run_id":"root"}),
        );
        let mut wire = terminal_diagnostics_wire("completed");
        wire["owner_generation"] = serde_json::json!(0);
        wire["turn_diagnostics"]["metadata"]["execution_owner_generation"] = serde_json::json!(0);
        dispatch_diagnostics_event(&mut accum, &wire);
        assert_eq!(accum.error_kind, None);
        assert!(accum.turn_diagnostics.is_some());
    }

    #[test]
    fn root_terminal_evaluation_rejects_wrong_authority_or_malformed_known_evidence() {
        for (pointer, replacement) in [
            ("/turn_diagnostics/session_id", serde_json::json!("foreign")),
            (
                "/turn_diagnostics/producer_scope/run_id",
                serde_json::json!("child"),
            ),
            (
                "/turn_diagnostics/metadata/execution_owner_generation",
                serde_json::json!(3),
            ),
            ("/owner_generation", Value::Null),
            (
                "/turn_diagnostics/metadata/run_status",
                serde_json::json!("failed"),
            ),
            ("/turn_diagnostics/metadata/llm_rounds", Value::Null),
            (
                "/turn_diagnostics/metadata/unresolved_tool_outcomes/test_failure",
                serde_json::json!("2"),
            ),
            (
                "/turn_diagnostics/metadata/blocked_tool_calls",
                serde_json::json!(-1),
            ),
        ] {
            let mut accum = ChatTurnSseAccum::default();
            dispatch_diagnostics_event(
                &mut accum,
                &serde_json::json!({"type":"session_info", "session_id":"session", "run_id":"root"}),
            );
            let mut wire = terminal_diagnostics_wire("completed");
            *wire.pointer_mut(pointer).unwrap() = replacement;
            dispatch_diagnostics_event(&mut accum, &wire);
            assert_eq!(
                accum.error_kind,
                Some(astra_core::ErrorKind::ContractViolation),
                "{pointer}"
            );
            assert!(accum.turn_diagnostics.is_none());
        }
    }

    #[test]
    fn root_terminal_evaluation_ignores_child_and_rejects_conflicting_duplicate() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_diagnostics_event(
            &mut accum,
            &serde_json::json!({"type":"session_info", "session_id":"session", "run_id":"root"}),
        );
        dispatch_diagnostics_event(
            &mut accum,
            &serde_json::json!({"type":"run_finished", "run_id":"child", "status":"malformed", "turn_diagnostics":false}),
        );
        assert!(accum.turn_diagnostics.is_none());
        assert_eq!(accum.error_kind, None);
        let mut wire = terminal_diagnostics_wire("completed");
        dispatch_diagnostics_event(&mut accum, &wire);
        wire["turn_diagnostics"]["metadata"]["blocked_tool_calls"] = serde_json::json!(3);
        dispatch_diagnostics_event(&mut accum, &wire);
        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(accum.turn_diagnostics.is_none());
    }

    #[test]
    fn terminal_protocol_failure_keeps_evaluation_unknown_in_either_delivery_order() {
        for malformed_first in [false, true] {
            let mut accum = ChatTurnSseAccum::default();
            dispatch_diagnostics_event(
                &mut accum,
                &serde_json::json!({"type":"session_info", "session_id":"session", "run_id":"root"}),
            );
            let valid = terminal_diagnostics_wire("completed");
            let invalid =
                serde_json::json!({"type":"run_finished", "run_id":"root", "status":"invalid"});
            for event in if malformed_first {
                [&invalid, &valid]
            } else {
                [&valid, &invalid]
            } {
                dispatch_diagnostics_event(&mut accum, event);
            }
            assert_eq!(
                accum.error_kind,
                Some(astra_core::ErrorKind::ContractViolation)
            );
            assert!(accum.turn_diagnostics.is_none());
        }
    }

    #[test]
    fn root_terminal_without_evaluation_retains_unknown_quality() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_diagnostics_event(
            &mut accum,
            &serde_json::json!({"type":"session_info", "session_id":"session", "run_id":"root"}),
        );
        dispatch_diagnostics_event(
            &mut accum,
            &serde_json::json!({"type":"run_finished", "run_id":"root", "status":"completed", "owner_generation":4}),
        );
        assert_eq!(accum.error_kind, None);
        assert!(accum.run_terminal.is_some());
        assert!(accum.turn_diagnostics.is_none());
    }

    fn server_runtime_feedback_fragment(llm_rounds: u32) -> String {
        let frame = crate::introspect::test_runtime_feedback(1, llm_rounds, 8);
        format!(
            ",\"runtime_feedback\":{}",
            serde_json::to_string(&frame).expect("serialize runtime feedback")
        )
    }

    fn tool_receipt_fragment(
        run_id: &str,
        owner_generation: u64,
        attempted: u32,
        terminal: u32,
        consistent: bool,
    ) -> String {
        let receipt = ToolLedgerReceipt::new(
            run_id,
            owner_generation,
            attempted,
            terminal,
            attempted.saturating_sub(terminal),
            crate::tool_ledger_receipt::ToolLedgerResultClassCounts {
                succeeded: terminal,
                ..Default::default()
            },
            u64::from(terminal),
            crate::tool_ledger_receipt::EMPTY_TOOL_LEDGER_ROOT,
            consistent,
        );
        format!(
            ",\"tool_ledger_receipt\":{}",
            serde_json::to_string(&receipt).expect("serialize tool receipt")
        )
    }

    fn bind_server_root(accum: &mut ChatTurnSseAccum, status: &str, owner_generation: u64) {
        for block in [
            sse("session_info", ",\"session_id\":\"s\",\"run_id\":\"r\""),
            sse(
                "run_finished",
                &format!(
                    ",\"run_id\":\"r\",\"status\":\"{status}\",\"owner_generation\":{owner_generation}"
                ),
            ),
        ] {
            dispatch_chat_turn_sse_event_block(&block, accum, &mut vec![]);
        }
    }

    #[test]
    fn replayed_model_fragments_retain_each_event_identity_not_the_last_accumulator_id() {
        let mut accum = ChatTurnSseAccum::default();
        let mut projected = Vec::new();
        for event in [
            serde_json::json!({"type":"text_delta", "model_item_id":"accepted-A", "content":"same"}),
            serde_json::json!({"type":"reasoning_delta", "model_item_id":"partial-P", "content":"partial"}),
            serde_json::json!({"type":"text_delta", "model_item_id":"resume-B", "content":"same"}),
            serde_json::json!({"type":"text_delta", "content":"unknown"}),
        ] {
            for effect in dispatch_chat_turn_sse_event_block(
                &format!("data: {event}\n\n"),
                &mut accum,
                &mut Vec::new(),
            ) {
                match effect {
                    SseRenderEffect::StreamText {
                        model_item_id,
                        text,
                    } => projected.push(("output", model_item_id, text)),
                    SseRenderEffect::ThinkingPreviewChunk {
                        model_item_id,
                        text,
                    } => projected.push(("reasoning", model_item_id, text)),
                    _ => {}
                }
            }
        }
        assert_eq!(
            projected,
            vec![
                ("output", Some("accepted-A".into()), "same".into()),
                ("reasoning", Some("partial-P".into()), "partial".into()),
                ("output", Some("resume-B".into()), "same".into()),
                ("output", None, "unknown".into()),
            ]
        );
    }

    #[test]
    fn parse_utf8_body_roundtrip_text() {
        let body = format!(
            "{}{}",
            sse("text_delta", ",\"content\":\"hi\""),
            sse("text_delta", ",\"content\":\" there\"")
        );
        let p = parse_chat_turn_sse_utf8_body(&body);
        assert_eq!(p.accum.full_text, "hi there");
        assert!(p.edge_pending.is_empty());
    }

    fn sse(event_type: &str, extra: &str) -> String {
        format!("data: {{\"type\":\"{event_type}\"{extra}}}\n\n")
    }

    #[test]
    fn text_delta_accumulates() {
        let mut a = ChatTurnSseAccum::default();
        let block = format!(
            "{}{}",
            sse("text_delta", ",\"content\":\"hello \""),
            sse("text_delta", ",\"content\":\"world\""),
        );
        let efx = dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        assert_eq!(a.full_text, "hello world");
        assert!(!efx.is_empty());
    }

    /// Regression for Bedrock thinking-mode multi-turn:
    /// Bedrock returns `messages.N.content.0.thinking.signature: Field required`
    /// HTTP 400 on turn-2 if the provider signature from turn-1 is not replayed
    /// inside the assistant `reasoningContent` block. The signature hops
    /// bridge→CLI on the `reasoning_done` SSE event; this test pins the
    /// accumulator wire contract so regressions surface as a red unit test
    /// before they reach Bedrock.
    #[test]
    fn reasoning_done_captures_signature_into_accum() {
        let mut a = ChatTurnSseAccum::default();
        let block = format!(
            "{}{}",
            sse("reasoning_delta", ",\"content\":\"let me think\""),
            sse("reasoning_done", ",\"signature\":\"sig_abc123\""),
        );
        dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        assert_eq!(a.reasoning_content, "let me think");
        assert_eq!(
            a.reasoning_signature, "sig_abc123",
            "signature from reasoning_done must land in accum so it can round-trip to Bedrock"
        );
    }

    #[test]
    fn reasoning_done_without_signature_leaves_accum_empty() {
        let mut a = ChatTurnSseAccum::default();
        let block = sse("reasoning_done", "");
        dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        assert!(a.reasoning_signature.is_empty());
    }

    /// Cross-module wire contract: Bedrock thinking-mode tool-call multi-turn.
    ///
    /// This is the integration point that fell through the cracks in PR #284:
    /// the signature captured on the bridge-side `LlmCallResult` must travel
    /// through the SSE boundary to CLI's `ChatTurnSseAccum`, and then be
    /// round-tripped into the *next* assistant message so the subsequent
    /// Bedrock body carries `reasoningContent.reasoningText.signature`.
    ///
    /// If either leg breaks, Bedrock responds with HTTP 400
    /// `messages.N.content.0.thinking.signature: Field required`. This test
    /// exercises the full seam so unit-level green lights can't mask the
    /// regression again.
    #[test]
    fn signature_round_trips_from_sse_into_next_assistant_message() {
        use crate::headless_tool_assembly::openai_assistant_with_tool_calls_message_ext;

        let mut accum = ChatTurnSseAccum::default();
        let stream = format!(
            "{}{}{}",
            sse("reasoning_delta", ",\"content\":\"thinking...\""),
            sse("reasoning_done", ",\"signature\":\"sig_realish_base64\""),
            sse(
                "tool_call",
                ",\"tool_call\":{\"id\":\"tc-1\",\"type\":\"function\",\"function\":{\"name\":\"noop\",\"arguments\":\"{}\"}}"
            ),
        );
        for block in ChatTurnSseFramer::new()
            .push_bytes(stream.as_bytes())
            .unwrap()
        {
            dispatch_chat_turn_sse_event_block(&block, &mut accum, &mut vec![]);
        }

        assert_eq!(accum.reasoning_signature, "sig_realish_base64");

        let server_tool_calls = vec![serde_json::json!({
            "id": "tc-1",
            "type": "function",
            "function": {"name": "noop", "arguments": "{}"}
        })];
        let msg = openai_assistant_with_tool_calls_message_ext(
            &server_tool_calls,
            &accum.reasoning_content,
            &accum.reasoning_signature,
            true,
            &accum.full_text,
        );
        assert_eq!(
            msg["reasoning_signature"].as_str(),
            Some("sig_realish_base64"),
            "signature must flow: bridge SSE → dispatch accum → next assistant message"
        );
        assert_eq!(msg["reasoning_content"].as_str(), Some("thinking..."));
    }

    #[test]
    fn reasoning_delta_emits_preview_chunks() {
        let mut a = ChatTurnSseAccum::default();
        let block = format!(
            "{}{}",
            sse("reasoning_delta", ",\"content\":\"hello\""),
            sse("reasoning_delta", ",\"content\":\" z\"")
        );
        let efx = dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        assert_eq!(a.reasoning_content, "hello z");
        let chunks: Vec<&str> = efx
            .iter()
            .filter_map(|e| match e {
                SseRenderEffect::ThinkingPreviewChunk { text: s, .. } => Some(s.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(chunks, vec!["hello", " z"]);
    }

    #[test]
    fn session_info_captured() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "session_info",
                ",\"session_id\":\"abc-123\",\"run_id\":\"run-123\"",
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.session_id.as_deref(), Some("abc-123"));
        assert_eq!(a.run_id.as_deref(), Some("run-123"));
    }

    #[test]
    fn admission_error_preserves_server_session_identity() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "error",
                ",\"session_id\":\"session-created-before-admission-error\",\"message\":\"busy\"",
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(
            a.session_id.as_deref(),
            Some("session-created-before-admission-error")
        );
    }

    #[test]
    fn conflicting_sse_session_identity_is_a_sticky_contract_violation() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "session_info",
                ",\"session_id\":\"session-owner\",\"run_id\":\"run-owner\"",
            ),
            &mut a,
            &mut vec![],
        );
        dispatch_chat_turn_sse_event_block(
            &sse(
                "error",
                ",\"session_id\":\"session-other\",\"message\":\"busy\"",
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.session_id.as_deref(), Some("session-owner"));
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
        assert!(a.error_message.as_deref().is_some_and(
            |message| message.contains("session-owner") && message.contains("session-other")
        ));
    }

    #[test]
    fn usage_captured() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("usage", ",\"input_tokens\":100,\"output_tokens\":50"),
            &mut a,
            &mut vec![],
        );
        assert!(a.has_usage);
        assert_eq!(a.prompt_tokens, 100);
        assert_eq!(a.completion_tokens, 50);
    }

    #[test]
    fn root_persistence_error_is_sticky_and_preserves_partial_answer() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse("run_started", ",\"run_id\":\"root\""),
            &mut accum,
            &mut pending,
        );
        dispatch_chat_turn_sse_event_block(
            &sse("text_delta", ",\"content\":\"partial answer\""),
            &mut accum,
            &mut pending,
        );
        dispatch_chat_turn_sse_event_block(
            &sse(
                "run_error",
                ",\"run_id\":\"child\",\"error\":\"child only\"",
            ),
            &mut accum,
            &mut pending,
        );
        assert!(accum.error_message.is_none());
        dispatch_chat_turn_sse_event_block(
            &sse(
                "run_error",
                ",\"run_id\":\"root\",\"error\":\"Completion could not be saved.\",\"error_code\":\"canonical_persistence_failed\"",
            ),
            &mut accum,
            &mut pending,
        );
        assert_eq!(
            accum.error_message.as_deref(),
            Some("Completion could not be saved.")
        );
        assert_eq!(
            accum.error_code.as_deref(),
            Some("canonical_persistence_failed")
        );
        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(!accum.server_loop_terminal);
        assert!(!accum.attempt_error_supersession_eligible);
        assert_eq!(accum.full_text, "partial answer");
        dispatch_chat_turn_sse_event_block(
            &sse(
                "approval_required",
                ",\"request_id\":\"late\",\"tool\":\"bash\"",
            ),
            &mut accum,
            &mut pending,
        );
        assert!(pending.is_empty());
    }

    #[test]
    fn owner_completion_supersedes_diagnostic_after_coherent_projection() {
        let mut accum = ChatTurnSseAccum::default();
        for event in [
            serde_json::json!({"type":"run_started","run_id":"r"}),
            serde_json::json!({"type":"run_error","run_id":"r","error":"storage unavailable","error_kind":"database_error"}),
            serde_json::json!({"type":"error","message":"later attempt","error_kind":"rate_limit"}),
        ] {
            dispatch_chat_turn_sse_event_block(
                &format!("data: {event}\n\n"),
                &mut accum,
                &mut vec![],
            );
        }
        assert_eq!(accum.error_kind, Some(astra_core::ErrorKind::DatabaseError));
        dispatch_bound_server_terminal(&mut accum, tool_receipt_fragment("r", 4, 1, 1, true), 4);
        assert_eq!(accum.error_kind, None);
        assert!(accum.server_loop_terminal);
        assert_eq!(
            accum.observed_root_terminal().unwrap().status,
            DurableRunTerminalStatus::Completed
        );
    }

    #[test]
    fn owner_failure_or_cancellation_selects_outcome_after_root_diagnostic() {
        for (status, expected) in [
            ("failed", astra_core::ErrorKind::ServerError),
            ("cancelled", astra_core::ErrorKind::Cancelled),
        ] {
            let mut accum = ChatTurnSseAccum::default();
            for event in [
                serde_json::json!({"type":"session_info","session_id":"s","run_id":"root"}),
                serde_json::json!({"type":"run_error","run_id":"root","error":"storage unavailable","error_kind":"database_error"}),
                serde_json::json!({"type":"run_finished","run_id":"root","owner_generation":4,"status":status,"error":"owner selected this outcome","error_code":"owner_selected","error_kind":if status == "failed" {"server_error"} else {"cancelled"}}),
            ] {
                dispatch_chat_turn_sse_event_block(
                    &format!("data: {event}\n\n"),
                    &mut accum,
                    &mut vec![],
                );
            }
            assert_eq!(accum.error_kind, Some(expected));
            let message = accum.error_message.as_deref().unwrap();
            assert!(message.starts_with("owner selected this outcome"));
            assert!(message.contains("storage unavailable"));
            assert_eq!(
                accum.observed_root_terminal().unwrap().status,
                if status == "failed" {
                    DurableRunTerminalStatus::Failed
                } else {
                    DurableRunTerminalStatus::Cancelled
                }
            );
        }
    }

    #[test]
    fn root_failure_metadata_survives_replay_and_rejects_unbounded_fields() {
        let mut accum = ChatTurnSseAccum::default();
        let events = [
            serde_json::json!({"type":"session_info","session_id":"s","run_id":"root"}),
            serde_json::json!({"type":"run_error","run_id":"root","error":"provider failure","error_kind":"server_error", "source":"provider_response", "provider_http_status":200, "provider_request_id":"req_0123456789abcdef", "stream_failure_reason":"provider_error_event", "metadata":{"other":"retained", "provider_request_id":"secret", "stream_failure_reason":"secret"}}),
            serde_json::json!({"type":"run_error","run_id":"child","error":"child failure","error_kind":"server_error", "source":"provider_response", "provider_request_id":"req_ffffffffffffffff"}),
            serde_json::json!({"type":"run_finished","run_id":"root","owner_generation":1,"status":"failed","error":"provider failure","error_kind":"server_error"}),
        ];
        for event in events {
            dispatch_chat_turn_sse_event_block(
                &format!("data: {event}\n\n"),
                &mut accum,
                &mut vec![],
            );
        }
        let metadata = accum.error_metadata.unwrap();
        assert_eq!(metadata["other"], "retained");
        assert_eq!(metadata["provider_http_status"], 200);
        assert_eq!(metadata["provider_request_id"], "req_0123456789abcdef");
        assert_eq!(metadata["stream_failure_reason"], "provider_error_event");
        assert!(!metadata.to_string().contains("secret"));

        let mut replay = ChatTurnSseAccum::default();
        for event in [
            serde_json::json!({"type":"session_info","session_id":"s","run_id":"root"}),
            serde_json::json!({"type":"run_finished","run_id":"root","owner_generation":1,"status":"failed","error":"provider failure","error_kind":"server_error", "source":"provider_response", "provider_http_status":999, "provider_request_id":"private-token", "stream_failure_reason":"private-body", "metadata":{"kept":true, "provider_request_id":"nested-secret"}}),
        ] {
            dispatch_chat_turn_sse_event_block(
                &format!("data: {event}\n\n"),
                &mut replay,
                &mut vec![],
            );
        }
        let metadata = replay.error_metadata.unwrap();
        assert_eq!(metadata["kept"], true);
        assert!(metadata.get("provider_http_status").is_none());
        assert!(metadata.get("provider_request_id").is_none());
        assert!(metadata.get("stream_failure_reason").is_none());
        assert!(!metadata.to_string().contains("private"));
        assert!(!metadata.to_string().contains("nested-secret"));

        let mut superseded = ChatTurnSseAccum::default();
        for event in [
            serde_json::json!({"type":"session_info","session_id":"s","run_id":"root"}),
            serde_json::json!({"type":"run_error","run_id":"root","error":"first failure","error_kind":"server_error", "source":"provider_response", "provider_request_id":"req_0123456789abcdef"}),
            serde_json::json!({"type":"run_finished","run_id":"root","owner_generation":2,"status":"failed","error":"different failure","error_kind":"server_error"}),
        ] {
            dispatch_chat_turn_sse_event_block(
                &format!("data: {event}\n\n"),
                &mut superseded,
                &mut vec![],
            );
        }
        assert!(superseded.error_metadata.is_none());

        let mut conflict = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"session_info\",\"session_id\":\"s\",\"run_id\":\"root\"}\n\n",
            &mut conflict,
            &mut vec![],
        );
        conflict.error_kind = Some(astra_core::ErrorKind::ContractViolation);
        conflict.error_message = Some("invalid stream".into());
        let terminal = serde_json::json!({"type":"run_finished","run_id":"root","owner_generation":1,"status":"failed", "error":"provider failure","error_kind":"server_error", "source":"provider_response", "provider_http_status":200});
        dispatch_chat_turn_sse_event_block(
            &format!("data: {terminal}\n\n"),
            &mut conflict,
            &mut vec![],
        );
        assert_eq!(
            conflict.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(conflict.error_metadata.is_none());
    }

    #[test]
    fn lifecycle_metadata_preserves_negotiated_gateway_recovery() {
        let event = serde_json::json!({"source":"moi_model_gateway", "retryable":false,
            "action":"purchase_credits", "http_status":402, "provider_http_status":200,
            "provider_request_id":"req_0123456789abcdef", "stream_failure_reason":"provider_error_event",
            "metadata":{"other":"retained"}});
        let metadata = event_error_metadata(&event).unwrap();
        assert_eq!(metadata["source"], "moi_model_gateway");
        assert_eq!(metadata["retryable"], false);
        assert_eq!(metadata["action"], "purchase_credits");
        assert_eq!(metadata["http_status"], 402);
        assert_eq!(metadata["provider_http_status"], 200);
        assert_eq!(metadata["other"], "retained");

        let combined = serde_json::json!({"source":"moi_model_gateway", "provider_http_status":200,
            "metadata":{"source":"moi_model_gateway", "retryable":false,
                "action":"purchase_credits", "http_status":402}});
        let metadata = event_error_metadata(&combined).unwrap();
        assert_eq!(metadata["action"], "purchase_credits");
        assert_eq!(metadata["http_status"], 402);
        assert_eq!(metadata["provider_http_status"], 200);

        let nested = serde_json::json!({"metadata":{"source":"moi_model_gateway",
            "retryable":"private", "action":"secret text", "http_status":"private",
            "provider_request_id":"private", "other":"retained"}});
        let metadata = event_error_metadata(&nested).unwrap();
        assert_eq!(metadata["source"], "moi_model_gateway");
        assert_eq!(metadata["other"], "retained");
        for key in ["retryable", "action", "http_status", "provider_request_id"] {
            assert!(metadata.get(key).is_none());
        }
        assert!(!metadata.to_string().contains("private"));
        assert!(!metadata.to_string().contains("secret"));

        let conflicting = serde_json::json!({"source":"provider_response", "provider_http_status":200,
            "metadata":{"source":"moi_model_gateway", "retryable":true,
                "action":"purchase_credits", "http_status":402, "other":"retained"}});
        let metadata = event_error_metadata(&conflicting).unwrap();
        assert_eq!(metadata["source"], "provider_response");
        assert_eq!(metadata["provider_http_status"], 200);
        assert_eq!(metadata["other"], "retained");
        for key in ["retryable", "action", "http_status"] {
            assert!(metadata.get(key).is_none());
        }
    }

    #[test]
    fn error_event_captures_code_and_metadata() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "error",
                ",\"message\":\"turn mismatch\",\"error_code\":\"session_turn_mismatch\",\"metadata\":{\"actual_session_turn\":1,\"expected_session_turn\":2}",
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.error_message.as_deref(), Some("Error: turn mismatch"));
        assert_eq!(a.error_code.as_deref(), Some("session_turn_mismatch"));
        let metadata = a.error_metadata.as_ref().expect("metadata");
        assert_eq!(metadata["actual_session_turn"], 1);
        assert_eq!(metadata["expected_session_turn"], 2);
    }

    #[test]
    fn tool_call_collected() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_call",
                ",\"tool_call\":{\"id\":\"call-1\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"{}\"}}",
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.tool_calls.len(), 1);
        assert_eq!(a.tool_calls[0]["function"]["name"].as_str(), Some("bash"));
    }

    #[test]
    fn blank_tool_call_name_is_not_collected() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_call",
                ",\"tool_call\":{\"id\":\"call-1\",\"type\":\"function\",\"function\":{\"name\":\"  \",\"arguments\":\"{}\"}}",
            ),
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }

    #[test]
    fn tool_call_start_collected_in_canonical_shape() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_call_start",
                ",\"call_id\":\"tc-1\",\"tool\":\"bash\",\"arguments\":\"{\\\"command\\\":\\\"ls\\\"}\"",
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.tool_calls.len(), 1);
        assert_eq!(a.tool_calls[0]["id"].as_str(), Some("tc-1"));
        assert_eq!(a.tool_calls[0]["function"]["name"].as_str(), Some("bash"));
        assert_eq!(
            a.tool_calls[0]["function"]["arguments"].as_str(),
            Some("{\"command\":\"ls\"}")
        );
    }

    #[test]
    fn turn_complete_tool_calls_flag() {
        // has_tool_calls: true
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("turn_complete", ",\"has_tool_calls\":true"),
            &mut a,
            &mut vec![],
        );
        assert!(a.has_tool_calls);

        // has_tool_calls: false — stays default
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("turn_complete", ",\"has_tool_calls\":false"),
            &mut a,
            &mut vec![],
        );
        assert!(!a.has_tool_calls);
    }

    #[test]
    fn server_owned_terminal_does_not_delegate_continuation_back_to_client() {
        let mut a = ChatTurnSseAccum::default();
        for block in [
            sse("session_info", ",\"session_id\":\"s\",\"run_id\":\"r\""),
            sse(
                "run_finished",
                ",\"run_id\":\"r\",\"status\":\"completed\",\"owner_generation\":1",
            ),
        ] {
            dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        }
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_call",
                ",\"tool_call\":{\"id\":\"call-1\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"{}\"}}",
            ),
            &mut a,
            &mut vec![],
        );
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                &format!(
                    ",\"has_tool_calls\":true,\"continuation_owner\":\"server\",\"tool_calls_count\":1,\"observation_tool_calls_count\":1,\"tools_used\":[\" agent_fanout \",\"agent_fanout\"],\"llm_rounds\":2,\"token_usage_coverage\":{{\"scope\":\"logical_provider_calls\",\"attempts\":3,\"provider_reported\":2,\"unavailable\":1,\"status\":\"partial\"}}{}{}",
                    server_runtime_feedback_fragment(2),
                    tool_receipt_fragment("r", 1, 1, 1, true),
                ),
            ),
            &mut a,
            &mut vec![],
        );
        assert!(a.server_loop_terminal);
        assert!(!a.has_tool_calls);
        assert!(a.tool_calls.is_empty());
        assert!(a.tool_call_id_index.is_empty());
        assert_eq!(
            a.server_execution_summary,
            Some(ServerLoopExecutionSummary {
                tool_calls_count: 1,
                observation_tool_calls_count: 1,
                tools_used: vec!["agent_fanout".to_string()],
                llm_rounds: 2,
                tool_ledger_receipt: ToolLedgerReceipt::new(
                    "r",
                    1,
                    1,
                    1,
                    0,
                    crate::tool_ledger_receipt::ToolLedgerResultClassCounts {
                        succeeded: 1,
                        ..Default::default()
                    },
                    1,
                    crate::tool_ledger_receipt::EMPTY_TOOL_LEDGER_ROOT,
                    true,
                ),
                token_usage_coverage: Some(TokenUsageCoverage {
                    attempts: 3,
                    provider_reported: 2,
                    unavailable: 1,
                }),
                runtime_feedback: Some(crate::introspect::test_runtime_feedback(1, 2, 8)),
            })
        );
    }

    fn dispatch_bound_server_terminal(
        accum: &mut ChatTurnSseAccum,
        receipt: String,
        terminal_generation: u64,
    ) {
        for block in [
            sse("session_info", ",\"session_id\":\"s\",\"run_id\":\"r\""),
            sse(
                "run_finished",
                &format!(
                    ",\"run_id\":\"r\",\"status\":\"completed\",\"owner_generation\":{terminal_generation}"
                ),
            ),
            sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":1,\"observation_tool_calls_count\":0,\"tools_used\":[\"bash\"],\"llm_rounds\":1{}{}",
                    server_runtime_feedback_fragment(1),
                    receipt,
                ),
            ),
        ] {
            dispatch_chat_turn_sse_event_block(&block, accum, &mut vec![]);
        }
    }

    #[test]
    fn unresolved_remote_tool_receipt_is_execution_incomplete() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_bound_server_terminal(&mut accum, tool_receipt_fragment("r", 7, 1, 0, true), 7);

        assert_eq!(
            accum
                .server_interruption
                .as_ref()
                .and_then(|value| value.get("kind"))
                .and_then(Value::as_str),
            Some("execution_incomplete")
        );
        assert_eq!(accum.error_kind, None);
        assert_eq!(
            accum
                .server_execution_summary
                .as_ref()
                .map(|summary| summary.tool_ledger_receipt.unresolved),
            Some(1)
        );
    }

    #[test]
    fn delivered_unknown_receipt_does_not_turn_an_honest_answer_into_incomplete() {
        let receipt = ToolLedgerReceipt::new(
            "r",
            7,
            1,
            1,
            0,
            crate::tool_ledger_receipt::ToolLedgerResultClassCounts {
                unknown: 1,
                ..Default::default()
            },
            1,
            crate::tool_ledger_receipt::EMPTY_TOOL_LEDGER_ROOT,
            true,
        );
        let mut accum = ChatTurnSseAccum::default();
        dispatch_bound_server_terminal(
            &mut accum,
            format!(
                ",\"tool_ledger_receipt\":{}",
                serde_json::to_string(&receipt).unwrap()
            ),
            7,
        );
        assert!(
            accum.server_interruption.is_none(),
            "{:?}",
            accum.server_interruption
        );
        assert_eq!(
            accum
                .server_execution_summary
                .unwrap()
                .tool_ledger_receipt
                .result_classes
                .unknown,
            1
        );
    }

    #[test]
    fn incomplete_receipt_preserves_factual_server_counters_but_not_authority() {
        let mut accum = ChatTurnSseAccum::default();
        for block in [
            sse("session_info", ",\"session_id\":\"s\",\"run_id\":\"r\""),
            sse(
                "run_finished",
                ",\"run_id\":\"r\",\"status\":\"paused\",\"owner_generation\":1",
            ),
            sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":2,\"observation_tool_calls_count\":2,\"tools_used\":[\"bash\"],\"llm_rounds\":35,\"execution_state\":{{\"status\":\"interrupted\",\"interruption_kind\":\"execution_incomplete\"}},\"interruption\":{{\"kind\":\"execution_incomplete\",\"resume_action\":\"continue_immediately\",\"user_message\":\"partial\",\"error_detail\":\"model ignored wrapup twice\",\"has_checkpoint\":true,\"tool_calls_completed\":1,\"turns_completed\":35,\"remaining_turns\":0}}{}",
                    tool_receipt_fragment("r", 1, 1, 1, true),
                ),
            ),
        ] {
            dispatch_chat_turn_sse_event_block(&block, &mut accum, &mut vec![]);
        }

        let summary = accum
            .server_execution_summary
            .as_ref()
            .expect("factual server aggregate remains observable");
        assert_eq!(summary.llm_rounds, 35);
        assert_eq!(summary.tool_calls_count, 2);
        assert_eq!(summary.tool_ledger_receipt.attempted, 1);
        assert!(!summary.has_complete_tool_ledger());
        assert_eq!(
            accum
                .server_interruption
                .as_ref()
                .and_then(|value| value.get("kind"))
                .and_then(Value::as_str),
            Some("execution_incomplete")
        );
        assert_eq!(accum.error_kind, None);
        let interruption = accum.server_interruption.as_ref().expect("interruption");
        assert_eq!(
            interruption.get("user_message").and_then(Value::as_str),
            Some("partial")
        );
        let detail = interruption
            .get("error_detail")
            .and_then(Value::as_str)
            .expect("combined detail");
        assert!(
            detail.starts_with("model ignored wrapup twice; "),
            "{detail}"
        );
        assert!(
            detail.contains("additional execution evidence:"),
            "{detail}"
        );
        assert!(
            detail.contains("covers 1 of 2 reported attempt(s)"),
            "{detail}"
        );
    }

    #[test]
    fn first_generation_zero_receipt_matches_durable_sse_terminal() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_bound_server_terminal(&mut accum, tool_receipt_fragment("r", 0, 1, 1, true), 0);

        assert!(accum.server_interruption.is_none());
        assert!(accum.error_kind.is_none());
        assert!(
            accum
                .server_execution_summary
                .as_ref()
                .is_some_and(|summary| summary.tool_ledger_receipt.is_complete())
        );
    }

    #[test]
    fn remote_tool_receipt_generation_mismatch_is_execution_incomplete() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_bound_server_terminal(&mut accum, tool_receipt_fragment("r", 6, 1, 1, true), 7);

        assert_eq!(
            accum
                .server_interruption
                .as_ref()
                .and_then(|value| value.get("kind"))
                .and_then(Value::as_str),
            Some("execution_incomplete")
        );
        assert_eq!(accum.error_kind, None);
    }

    #[test]
    fn missing_remote_tool_receipt_is_execution_incomplete_not_success() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_bound_server_terminal(&mut accum, String::new(), 7);

        assert!(accum.server_execution_summary.is_none());
        assert_eq!(
            accum
                .server_interruption
                .as_ref()
                .and_then(|value| value.get("kind"))
                .and_then(Value::as_str),
            Some("execution_incomplete")
        );
        assert_eq!(accum.error_kind, None);
    }

    #[test]
    fn server_owned_terminal_ignores_incoherent_optional_token_usage_coverage() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":3,\"token_usage_coverage\":{{\"scope\":\"logical_provider_calls\",\"attempts\":2,\"provider_reported\":2,\"unavailable\":1,\"status\":\"complete\"}}{}{}",
                    server_runtime_feedback_fragment(3),
                    tool_receipt_fragment("r", 1, 0, 0, true),
                ),
            ),
            &mut accum,
            &mut vec![],
        );

        assert_eq!(accum.error_kind, None);
        assert_eq!(
            accum
                .server_execution_summary
                .expect("tool receipt remains terminal authority")
                .token_usage_coverage,
            None
        );
    }

    #[test]
    fn token_usage_coverage_rejects_overflow_instead_of_saturating_to_coherence() {
        assert!(
            !TokenUsageCoverage {
                attempts: u32::MAX,
                provider_reported: u32::MAX,
                unavailable: 1,
            }
            .is_valid(),
            "overflowing categories cannot describe exact logical-call coverage"
        );

        let mut accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":4294967296,\"token_usage_coverage\":{{\"scope\":\"logical_provider_calls\",\"attempts\":4294967296,\"provider_reported\":4294967296,\"unavailable\":0,\"status\":\"complete\"}}{}{}",
                    server_runtime_feedback_fragment(u32::MAX),
                    tool_receipt_fragment("r", 1, 0, 0, true),
                ),
            ),
            &mut accum,
            &mut vec![],
        );

        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(accum.server_execution_summary.is_none());
    }

    #[test]
    fn server_owned_terminal_preserves_consistent_interruption() {
        let mut accum = ChatTurnSseAccum::default();
        bind_server_root(&mut accum, "paused", 1);
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":3,\"execution_state\":{{\"status\":\"interrupted\",\"interruption_kind\":\"execution_incomplete\"}},\"interruption\":{{\"kind\":\"execution_incomplete\",\"resume_action\":\"continue_immediately\",\"user_message\":\"partial\",\"has_checkpoint\":true,\"tool_calls_completed\":1,\"turns_completed\":3,\"remaining_turns\":0}}{}{}",
                    server_runtime_feedback_fragment(3),
                    tool_receipt_fragment("r", 1, 0, 0, true),
                ),
            ),
            &mut accum,
            &mut vec![],
        );

        assert_eq!(
            accum
                .server_interruption
                .as_ref()
                .and_then(|value| value.get("kind"))
                .and_then(Value::as_str),
            Some("execution_incomplete")
        );
        assert_eq!(accum.error_kind, None);
    }

    #[test]
    fn interrupted_terminal_accepts_last_successful_feedback_watermark() {
        let mut accum = ChatTurnSseAccum::default();
        bind_server_root(&mut accum, "paused", 1);
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":5,\"observation_tool_calls_count\":5,\"tools_used\":[\"bash\"],\"llm_rounds\":5,\"execution_state\":{{\"status\":\"interrupted\",\"interruption_kind\":\"budget_exhausted\"}},\"interruption\":{{\"kind\":\"budget_exhausted\",\"resume_action\":\"continue_immediately\",\"user_message\":\"partial\",\"has_checkpoint\":true,\"tool_calls_completed\":5,\"turns_completed\":5,\"remaining_turns\":0}}{}{}",
                    server_runtime_feedback_fragment(4),
                    tool_receipt_fragment("r", 1, 5, 5, true),
                ),
            ),
            &mut accum,
            &mut vec![],
        );

        let summary = accum.server_execution_summary.expect("valid summary");
        assert_eq!(summary.llm_rounds, 5);
        assert_eq!(summary.tool_calls_count, 5);
        assert_eq!(
            summary
                .runtime_feedback
                .expect("last successful feedback")
                .progress
                .llm_rounds_completed,
            4
        );
        assert_eq!(accum.error_kind, None);
    }

    #[test]
    fn authoritative_paused_terminal_supersedes_attempt_error() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = vec![];
        for block in [
            sse("session_info", ",\"session_id\":\"s\",\"run_id\":\"r\""),
            sse(
                "error",
                ",\"message\":\"provider budget\",\"error_kind\":\"budget_exhausted\"",
            ),
            sse(
                "run_finished",
                ",\"run_id\":\"r\",\"status\":\"paused\",\"owner_generation\":1",
            ),
            sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":5,\"observation_tool_calls_count\":5,\"tools_used\":[\"bash\"],\"llm_rounds\":5,\"execution_state\":{{\"status\":\"interrupted\",\"interruption_kind\":\"budget_exhausted\"}},\"interruption\":{{\"kind\":\"budget_exhausted\",\"resume_action\":\"continue_immediately\",\"user_message\":\"partial\",\"has_checkpoint\":true,\"tool_calls_completed\":5,\"turns_completed\":5,\"remaining_turns\":0}}{}{}",
                    server_runtime_feedback_fragment(4),
                    tool_receipt_fragment("r", 1, 5, 5, true),
                ),
            ),
            "data: [DONE]\n\n".to_string(),
        ] {
            dispatch_chat_turn_sse_event_block(&block, &mut accum, &mut pending);
        }

        assert!(accum.server_loop_terminal);
        assert_eq!(accum.error_kind, None);
        assert_eq!(accum.error_message, None);
        assert!(!accum.pending_attempt_error);
        assert_eq!(
            accum
                .server_interruption
                .as_ref()
                .and_then(|value| value.get("kind"))
                .and_then(Value::as_str),
            Some("budget_exhausted")
        );
        assert_eq!(
            accum
                .server_execution_summary
                .as_ref()
                .map(|summary| summary.tool_calls_count),
            Some(5)
        );
    }

    #[test]
    fn owned_failure_retains_its_diagnostic_without_becoming_success() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = vec![];
        for block in [
            sse("session_info", ",\"session_id\":\"s\",\"run_id\":\"r\""),
            sse(
                "error",
                ",\"message\":\"provider failed\",\"error_kind\":\"server_error\"",
            ),
            sse(
                "run_finished",
                ",\"run_id\":\"r\",\"status\":\"failed\",\"error_kind\":\"server_error\",\"owner_generation\":1",
            ),
            sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":1{}{}",
                    server_runtime_feedback_fragment(1),
                    tool_receipt_fragment("r", 1, 0, 0, true),
                ),
            ),
        ] {
            dispatch_chat_turn_sse_event_block(&block, &mut accum, &mut pending);
        }

        assert!(accum.has_authoritative_failed_terminal());
        assert_eq!(accum.error_kind, Some(astra_core::ErrorKind::ServerError));
        assert!(accum.error_message.is_some());
    }

    #[test]
    fn attempt_error_cannot_overwrite_or_clear_protocol_violation() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = vec![];
        for block in [
            sse("session_info", ",\"session_id\":\"s\",\"run_id\":\"r\""),
            sse(
                "session_info",
                ",\"session_id\":\"different\",\"run_id\":\"r\"",
            ),
            sse(
                "error",
                ",\"message\":\"provider budget\",\"error_kind\":\"budget_exhausted\"",
            ),
            sse(
                "run_finished",
                ",\"run_id\":\"r\",\"status\":\"paused\",\"owner_generation\":1",
            ),
            sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":1,\"execution_state\":{{\"status\":\"interrupted\",\"interruption_kind\":\"budget_exhausted\"}},\"interruption\":{{\"kind\":\"budget_exhausted\",\"resume_action\":\"continue_immediately\",\"user_message\":\"partial\",\"has_checkpoint\":false,\"tool_calls_completed\":0,\"turns_completed\":1,\"remaining_turns\":0}}{}{}",
                    server_runtime_feedback_fragment(1),
                    tool_receipt_fragment("r", 1, 0, 0, true),
                ),
            ),
        ] {
            dispatch_chat_turn_sse_event_block(&block, &mut accum, &mut pending);
        }

        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(
            accum
                .error_message
                .as_deref()
                .is_some_and(|message| message.contains("changed session identity"))
        );
        assert!(!accum.attempt_error_supersession_eligible);
    }

    #[test]
    fn error_after_owner_terminal_is_not_superseded_by_turn_complete() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = vec![];
        for block in [
            sse("session_info", ",\"session_id\":\"s\",\"run_id\":\"r\""),
            sse(
                "run_finished",
                ",\"run_id\":\"r\",\"status\":\"paused\",\"owner_generation\":1",
            ),
            sse(
                "error",
                ",\"message\":\"late transport failure\",\"error_kind\":\"stream_transport\"",
            ),
            sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":1,\"execution_state\":{{\"status\":\"interrupted\",\"interruption_kind\":\"budget_exhausted\"}},\"interruption\":{{\"kind\":\"budget_exhausted\",\"resume_action\":\"continue_immediately\",\"user_message\":\"partial\",\"has_checkpoint\":false,\"tool_calls_completed\":0,\"turns_completed\":1,\"remaining_turns\":0}}{}{}",
                    server_runtime_feedback_fragment(1),
                    tool_receipt_fragment("r", 1, 0, 0, true),
                ),
            ),
        ] {
            dispatch_chat_turn_sse_event_block(&block, &mut accum, &mut pending);
        }

        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::StreamTransport)
        );
        assert!(accum.pending_attempt_error);
        assert!(!accum.attempt_error_supersession_eligible);
        assert!(
            accum
                .error_message
                .as_deref()
                .is_some_and(|message| message.contains("late transport failure"))
        );
    }

    #[test]
    fn first_attempt_interruption_accepts_absent_runtime_feedback() {
        let mut accum = ChatTurnSseAccum::default();
        bind_server_root(&mut accum, "paused", 1);
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":1,\"execution_state\":{{\"status\":\"interrupted\",\"interruption_kind\":\"budget_exhausted\"}},\"interruption\":{{\"kind\":\"budget_exhausted\",\"resume_action\":\"continue_immediately\",\"user_message\":\"partial\",\"has_checkpoint\":false,\"tool_calls_completed\":0,\"turns_completed\":1,\"remaining_turns\":0}}{}",
                    tool_receipt_fragment("r", 1, 0, 0, true)
                ),
            ),
            &mut accum,
            &mut vec![],
        );

        let summary = accum.server_execution_summary.expect("valid summary");
        assert_eq!(summary.llm_rounds, 1);
        assert_eq!(summary.runtime_feedback, None);
        assert_eq!(accum.error_kind, None);
    }

    #[test]
    fn interrupted_server_terminal_without_complete_record_fails_closed() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":2,\"execution_state\":{{\"status\":\"interrupted\",\"interruption_kind\":\"token_budget_exceeded\"}}{}",
                    server_runtime_feedback_fragment(2)
                ),
            ),
            &mut accum,
            &mut vec![],
        );

        assert_eq!(accum.server_interruption, None);
        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
    }

    #[test]
    fn server_terminal_rejects_mismatched_interruption_kind() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                &format!(
                    ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":2,\"execution_state\":{{\"status\":\"interrupted\",\"interruption_kind\":\"token_budget_exceeded\"}},\"interruption\":{{\"kind\":\"execution_incomplete\"}}{}{}",
                    server_runtime_feedback_fragment(2),
                    tool_receipt_fragment("r", 1, 0, 0, true),
                ),
            ),
            &mut accum,
            &mut vec![],
        );

        assert_eq!(accum.server_interruption, None);
        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
    }

    #[test]
    fn guidance_replies_preserve_only_committed_visible_text_in_the_current_run() {
        let mut user = serde_json::json!({"role":"user", "content":"question"});
        astra_turn_types::mark_run_user_input(&mut user, "r", false);
        astra_turn_types::mark_turn_message(&mut user, "guide");
        let mut reply = serde_json::json!({
            "role":"assistant", "content":"answer", "model_item_id":"item",
            "tool_calls":[{"arguments":"private"}], "_astra_responses":["private"], "reasoning":"private"
        });
        astra_turn_types::mark_turn_message(&mut reply, "guide");
        let mut other = reply.clone();
        other["model_item_id"] = serde_json::json!("other");
        astra_turn_types::mark_turn_message(&mut other, "different");
        let mut last = reply.clone();
        last["model_item_id"] = serde_json::json!("final");
        let history = [user, reply.clone(), reply, other, last];
        assert!(crate::complete::guidance_replies(&history, "other", None).is_empty());
        let replies = crate::complete::guidance_replies(&history, "r", Some("final"));
        let wire = serde_json::to_string(&replies).unwrap();
        assert_eq!(replies.len(), 1);
        assert!(!wire.contains("private"));
        let extra = format!(
            r#"{},"guidance_replies":{}"#,
            tool_receipt_fragment("r", 1, 1, 1, true),
            wire
        );
        let mut stale = ChatTurnSseAccum::default();
        dispatch_bound_server_terminal(&mut stale, extra.clone(), 2);
        assert!(stale.guidance_replies.is_empty());
        let mut accum = ChatTurnSseAccum::default();
        dispatch_bound_server_terminal(&mut accum, extra, 1);
        assert_eq!(accum.guidance_replies.len(), 1);
        assert_eq!(accum.guidance_replies[0].text, "answer");
        assert_eq!(accum.guidance_replies[0].intent_id, "guide");
    }

    #[test]
    fn server_owned_terminal_accepts_zero_requests_and_discards_malformed_feedback() {
        for suffix in [
            format!(
                ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":0{}",
                tool_receipt_fragment("r", 1, 0, 0, true),
            ),
            format!(
                ",\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":3{}{}",
                r#","runtime_feedback":{}"#,
                tool_receipt_fragment("r", 1, 0, 0, true),
            ),
        ] {
            let mut accum = ChatTurnSseAccum::default();
            dispatch_chat_turn_sse_event_block(
                &sse("turn_complete", &suffix),
                &mut accum,
                &mut vec![],
            );
            assert!(accum.server_loop_terminal);
            let summary = accum
                .server_execution_summary
                .expect("durable terminal authority must survive absent or malformed telemetry");
            assert!(summary.runtime_feedback.is_none());
            assert_eq!(accum.error_kind, None);
        }
    }

    #[test]
    fn incomplete_server_execution_summary_without_receipt_is_execution_incomplete() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                ",\"continuation_owner\":\"server\",\"tool_calls_count\":1",
            ),
            &mut a,
            &mut vec![],
        );

        assert!(a.server_loop_terminal);
        assert!(a.server_execution_summary.is_none());
        assert_eq!(a.error_kind, None);
        assert_eq!(
            a.server_interruption
                .as_ref()
                .and_then(|record| record.get("kind"))
                .and_then(Value::as_str),
            Some("execution_incomplete")
        );
    }

    #[test]
    fn turn_complete_overrides_full_text_with_authoritative_assistant_text() {
        let mut a = ChatTurnSseAccum {
            full_text: "stale partial".to_string(),
            ..Default::default()
        };
        dispatch_chat_turn_sse_event_block(
            &sse(
                "turn_complete",
                ",\"has_tool_calls\":false,\"assistant_text\":\"recovered final text\"",
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.full_text, "recovered final text");
    }

    #[test]
    fn runtime_wait_is_transient_and_bound_to_the_live_root() {
        let mut accum = ChatTurnSseAccum {
            run_id: Some("root".into()),
            ..Default::default()
        };
        let mut effects = Vec::new();
        let mut edge_pending = Vec::new();
        for waiting in [true, false] {
            let wire = serde_json::json!({"type":"runtime_wait", "run_id":"root", "reason":"agent_input", "waiting":waiting});
            effects.extend(dispatch_chat_turn_sse_event_block(
                &format!("data: {wire}\n\n"),
                &mut accum,
                &mut edge_pending,
            ));
        }
        assert!(matches!(
            effects.as_slice(),
            [
                SseRenderEffect::RuntimeWait { waiting: true },
                SseRenderEffect::RuntimeWait { waiting: false }
            ]
        ));
        let before = effects.len();
        for wire in [
            serde_json::json!({"type":"runtime_wait", "run_id":"child", "reason":"agent_input", "waiting":true}),
            serde_json::json!({"type":"runtime_wait", "run_id":"root", "reason":"agent_input", "waiting":"false"}),
        ] {
            effects.extend(dispatch_chat_turn_sse_event_block(
                &format!("data: {wire}\n\n"),
                &mut accum,
                &mut edge_pending,
            ));
        }
        accum.server_loop_terminal = true;
        effects.extend(dispatch_chat_turn_sse_event_block(
            &sse(
                "runtime_wait",
                ",\"run_id\":\"root\",\"reason\":\"agent_input\",\"waiting\":true",
            ),
            &mut accum,
            &mut edge_pending,
        ));
        assert_eq!(effects.len(), before);
        assert!(accum.error_kind.is_none());
    }

    #[test]
    fn error_captured() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "error",
                ",\"message\":\"rate limited\",\"error_kind\":\"rate_limit\"",
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.error_message.as_deref(), Some("Error: rate limited"));
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::RateLimit));
    }

    #[test]
    fn run_started_captures_run_id() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("run_started", ",\"run_id\":\"run-42\""),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.run_id.as_deref(), Some("run-42"));
    }

    #[test]
    fn descendant_lifecycle_does_not_rebind_root_run() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &format!(
                "{}{}{}",
                sse("session_info", ",\"run_id\":\"root-run\""),
                sse("run_started", ",\"run_id\":\"child-run\""),
                sse(
                    "agent_progress",
                    ",\"run_id\":\"child-run\",\"message\":\"working\""
                )
            ),
            &mut a,
            &mut vec![],
        );

        assert_eq!(a.run_id.as_deref(), Some("root-run"));
        assert!(a.error_kind.is_none());
    }

    #[test]
    fn session_info_promotes_or_rejects_identity_without_losing_original_owner() {
        let mut promoted = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &format!(
                "{}{}",
                sse("run_started", ",\"run_id\":\"legacy-root\""),
                sse("session_info", ",\"run_id\":\"canonical-root\"")
            ),
            &mut promoted,
            &mut vec![],
        );
        assert_eq!(promoted.run_id.as_deref(), Some("canonical-root"));
        assert!(promoted.error_kind.is_none());

        dispatch_chat_turn_sse_event_block(
            &sse("session_info", ",\"run_id\":\"conflicting-root\""),
            &mut promoted,
            &mut vec![],
        );
        assert_eq!(
            promoted.run_id.as_deref(),
            Some("canonical-root"),
            "fatal cleanup must retain the original physical owner"
        );
        assert_eq!(
            promoted.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
    }

    #[test]
    fn descendant_started_before_bootstrap_cannot_claim_legacy_owner() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &format!(
                "{}{}",
                sse(
                    "run_started",
                    ",\"run_id\":\"child-run\",\"parent_run_id\":\"root-run\""
                ),
                sse("session_info", ",\"run_id\":\"root-run\"")
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.run_id.as_deref(), Some("root-run"));
        assert!(a.error_kind.is_none());
    }

    #[test]
    fn run_finished_is_terminal_only_for_the_bound_producer() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &format!(
                "{}{}",
                sse("run_started", ",\"run_id\":\"root-run\""),
                sse(
                    "run_finished",
                    ",\"run_id\":\"child-run\",\"status\":\"cancelled\",\"llm_rounds\":100"
                )
            ),
            &mut a,
            &mut vec![],
        );
        assert!(a.run_terminal.is_none());

        dispatch_chat_turn_sse_event_block(
            &sse(
                "run_finished",
                ",\"run_id\":\"root-run\",\"status\":\"cancelled\",\"llm_rounds\":3",
            ),
            &mut a,
            &mut vec![],
        );
        let terminal = a.run_terminal.expect("root terminal must be retained");
        assert_eq!(terminal.run_id, "root-run");
        assert_eq!(terminal.llm_rounds, Some(3));
        assert_eq!(terminal.status, DurableRunTerminalStatus::Cancelled);
    }

    #[test]
    fn token_budget_interruption_survives_live_and_terminal_only_streams() {
        use crate::interruption::{
            InterruptionKind, InterruptionRecord, InterruptionStateSummary, ResumeAction,
        };

        let record = InterruptionRecord::new(
            InterruptionKind::TokenBudgetExceeded,
            ResumeAction::ContinueImmediately,
            InterruptionStateSummary::default(),
        );
        let failure = serde_json::json!({"type":"run_error", "run_id":"root",
            "error_code":record.kind.label(), "error":record.user_message});
        let terminal = serde_json::json!({"type":"run_finished", "run_id":"root", "owner_generation":1,
            "status":"failed", "error_code":record.kind.label(), "error":record.user_message,
            "interruption":record.to_json()});
        for include_failure in [true, false] {
            let mut accum = ChatTurnSseAccum::default();
            let mut pending = vec![];
            dispatch_chat_turn_sse_event_block(
                &sse("session_info", ",\"run_id\":\"root\""),
                &mut accum,
                &mut pending,
            );
            if include_failure {
                dispatch_chat_turn_sse_event_block(
                    &format!("data: {failure}\n\n"),
                    &mut accum,
                    &mut pending,
                );
            }
            dispatch_chat_turn_sse_event_block(
                &format!("data: {terminal}\n\n"),
                &mut accum,
                &mut pending,
            );
            assert!(accum.has_authoritative_interrupted_terminal(), "{accum:?}");
            assert_eq!(accum.error_code.as_deref(), Some("token_budget_exceeded"));
            assert_eq!(accum.server_interruption, Some(record.to_json()));
        }
    }

    #[test]
    fn typed_incomplete_terminal_rejects_conflicting_or_diagnostic_payloads() {
        let record = crate::interruption::InterruptionRecord::new(
            crate::interruption::InterruptionKind::ExecutionIncomplete,
            crate::interruption::ResumeAction::ContinueImmediately,
            crate::interruption::InterruptionStateSummary::default(),
        );
        let terminal = serde_json::json!({"type":"run_finished", "run_id":"root", "owner_generation":1,
            "status":"failed", "error_code":"execution_incomplete", "error_kind":null,
            "error":record.user_message, "interruption":record.to_json()});
        assert!(
            durable_run_terminal_from_event(&terminal)
                .unwrap()
                .unwrap()
                .interruption
                .is_some()
        );
        for (pointer, value) in [
            ("/status", serde_json::json!("completed")),
            ("/owner_generation", Value::Null),
            ("/error_kind", serde_json::json!("server_error")),
            ("/error_kind", serde_json::json!("unknown_kind")),
            ("/error_code", serde_json::json!("budget_exhausted")),
            ("/interruption/kind", serde_json::json!("budget_exhausted")),
            (
                "/interruption/error_detail",
                serde_json::json!("internal diagnostic"),
            ),
            ("/error", serde_json::json!("internal diagnostic")),
        ] {
            let mut invalid = terminal.clone();
            *invalid.pointer_mut(pointer).unwrap() = value;
            assert!(
                durable_run_terminal_from_event(&invalid).is_err(),
                "{pointer}: {invalid}"
            );
        }
        let mut invalid_diagnostics = terminal.clone();
        invalid_diagnostics["turn_diagnostics"] = serde_json::json!({});
        let mut invalid_accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("session_info", ",\"run_id\":\"root\""),
            &mut invalid_accum,
            &mut vec![],
        );
        dispatch_chat_turn_sse_event_block(
            &format!("data: {invalid_diagnostics}\n\n"),
            &mut invalid_accum,
            &mut vec![],
        );
        assert_eq!(
            invalid_accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(invalid_accum.server_interruption.is_none());
        assert!(invalid_accum.run_terminal.is_none());
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse("session_info", ",\"run_id\":\"root\""),
            &mut accum,
            &mut pending,
        );
        let mut child = terminal.clone();
        child["run_id"] = serde_json::json!("child");
        dispatch_chat_turn_sse_event_block(&format!("data: {child}\n\n"), &mut accum, &mut pending);
        assert!(accum.run_terminal.is_none());
        dispatch_chat_turn_sse_event_block(
            &sse(
                "run_error",
                ",\"run_id\":\"root\",\"error_kind\":\"contract_violation\",\"error\":\"actual protocol failure\"",
            ),
            &mut accum,
            &mut pending,
        );
        dispatch_chat_turn_sse_event_block(
            &format!("data: {terminal}\n\n"),
            &mut accum,
            &mut pending,
        );
        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(!accum.has_authoritative_interrupted_terminal());
        assert!(accum.server_interruption.is_none());
    }

    #[test]
    fn failed_run_terminal_preserves_exact_error_kind() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &format!(
                "{}{}",
                sse("run_started", ",\"run_id\":\"root-run\""),
                sse(
                    "run_finished",
                    ",\"run_id\":\"root-run\",\"status\":\"failed\",\"error\":\"LLM budget elapsed\",\"error_kind\":\"budget_exhausted\""
                )
            ),
            &mut accum,
            &mut vec![],
        );

        let terminal = accum.run_terminal.expect("typed root terminal");
        assert_eq!(terminal.status, DurableRunTerminalStatus::Failed);
        assert_eq!(
            terminal.error_kind,
            Some(astra_core::ErrorKind::BudgetExhausted)
        );
        assert_eq!(terminal.error.as_deref(), Some("LLM budget elapsed"));
    }

    #[test]
    fn unknown_root_terminal_error_kind_fails_closed() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &format!(
                "{}{}",
                sse("run_started", ",\"run_id\":\"root-run\""),
                sse(
                    "run_finished",
                    ",\"run_id\":\"root-run\",\"status\":\"failed\",\"error_kind\":\"future_failure\""
                )
            ),
            &mut accum,
            &mut vec![],
        );

        assert!(accum.run_terminal.is_none());
        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(
            accum
                .error_message
                .as_deref()
                .is_some_and(|message| message.contains("unknown error_kind"))
        );
    }

    #[test]
    fn malformed_descendant_terminal_cannot_poison_root_stream() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &format!(
                "{}{}{}",
                sse("session_info", ",\"run_id\":\"root-run\""),
                sse(
                    "run_finished",
                    ",\"run_id\":\"child-run\",\"status\":\"future_child_state\""
                ),
                sse(
                    "run_finished",
                    ",\"run_id\":\"root-run\",\"status\":\"completed\""
                )
            ),
            &mut a,
            &mut vec![],
        );

        assert!(a.error_kind.is_none());
        assert_eq!(a.run_id.as_deref(), Some("root-run"));
        assert_eq!(
            a.run_terminal.as_ref().map(|terminal| terminal.status),
            Some(DurableRunTerminalStatus::Completed)
        );
    }

    #[test]
    fn run_finished_accepts_every_server_terminal_status() {
        for (wire, expected) in [
            ("completed", DurableRunTerminalStatus::Completed),
            ("cancelled", DurableRunTerminalStatus::Cancelled),
            ("failed", DurableRunTerminalStatus::Failed),
            ("delegated", DurableRunTerminalStatus::Delegated),
            ("paused", DurableRunTerminalStatus::Paused),
        ] {
            let mut accum = ChatTurnSseAccum::default();
            dispatch_chat_turn_sse_event_block(
                &format!(
                    "{}{}",
                    sse("session_info", ",\"run_id\":\"root-run\""),
                    sse(
                        "run_finished",
                        &format!(",\"run_id\":\"root-run\",\"status\":\"{wire}\"")
                    )
                ),
                &mut accum,
                &mut vec![],
            );
            assert_eq!(
                accum.run_terminal.as_ref().map(|terminal| terminal.status),
                Some(expected),
                "status {wire} must remain a legal typed terminal"
            );
            assert!(accum.error_kind.is_none(), "status {wire}");
        }
    }

    #[test]
    fn malformed_bound_run_terminal_fails_closed() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &format!(
                "{}{}",
                sse("run_started", ",\"run_id\":\"root-run\""),
                sse(
                    "run_finished",
                    ",\"run_id\":\"root-run\",\"status\":\"mystery\""
                )
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
        assert!(a.run_terminal.is_none());
    }

    #[test]
    fn done_marker_ignored() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block("data: [DONE]\n\n", &mut a, &mut vec![]);
        assert!(a.full_text.is_empty());
    }

    #[test]
    fn invalid_json_ignored() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block("data: {invalid json}\n\n", &mut a, &mut vec![]);
        assert_eq!(
            a.error_message.as_deref(),
            Some("Error: invalid JSON in SSE data")
        );
    }

    #[test]
    fn text_done_fallback_when_no_deltas() {
        let mut a = ChatTurnSseAccum::default();
        let effects = dispatch_chat_turn_sse_event_block(
            &sse("text_done", ",\"full_text\":\"complete answer\""),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.full_text, "complete answer");
        assert!(
            effects.iter().any(
                |effect| matches!(effect, SseRenderEffect::StreamText { text, .. } if text == "complete answer")
            ),
            "terminal text learned from a replay must enter the render lane"
        );
    }

    #[test]
    fn answer_text_respects_the_physical_run_before_rendering() {
        let mut root = ChatTurnSseAccum::default();
        let mut child = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        for (accum, run_id) in [(&mut root, "root"), (&mut child, "child")] {
            let identity = format!(r#","session_id":"session","run_id":"{run_id}""#);
            dispatch_chat_turn_sse_event_block(
                &sse("session_info", &identity),
                accum,
                &mut pending,
            );
        }
        let child_answer = sse(
            "text_done",
            r#","run_id":"child","model_item_id":"child-answer","full_text":"Child result""#,
        );
        let effects = dispatch_chat_turn_sse_event_block(&child_answer, &mut root, &mut pending);
        assert!(effects.is_empty());
        assert!(root.full_text.is_empty());
        assert!(root.model_item_id.is_none());

        let effects = dispatch_chat_turn_sse_event_block(&child_answer, &mut child, &mut pending);
        assert!(effects.iter().any(|effect| {
            matches!(effect, SseRenderEffect::StreamText { text, .. } if text == "Child result")
        }));
        assert_eq!(
            child.recorded_run_output.text.as_deref(),
            Some("Child result")
        );

        let legacy_delta = sse(
            "text_delta",
            r#","model_item_id":"root-answer","content":"Root preview""#,
        );
        let effects = dispatch_chat_turn_sse_event_block(&legacy_delta, &mut root, &mut pending);
        assert!(effects.iter().any(|effect| {
            matches!(effect, SseRenderEffect::StreamText { text, .. } if text == "Root preview")
        }));
        let child_delta = sse(
            "text_delta",
            r#","run_id":"child","model_item_id":"child-answer","content":"Child preview""#,
        );
        let child_summary = sse(
            "turn_complete",
            r#","run_id":"child","continuation_owner":"server","assistant_text":"Child result""#,
        );
        for frame in [&child_delta, &child_summary] {
            let effects = dispatch_chat_turn_sse_event_block(frame, &mut root, &mut pending);
            assert!(effects.is_empty());
        }
        assert!(!root.server_loop_terminal);
        assert!(root.error_kind.is_none());
        assert_eq!(root.full_text, "Root preview");
        assert_eq!(root.model_item_id.as_deref(), Some("root-answer"));
        assert!(root.recorded_run_output.text.is_none());
    }

    #[test]
    fn thinking_delta_captures_reasoning() {
        let mut a = ChatTurnSseAccum::default();
        let block = format!(
            "{}{}",
            sse("thinking_delta", ",\"content\":\"step 1\""),
            sse("thinking_delta", ",\"content\":\" step 2\""),
        );
        dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        assert_eq!(a.reasoning_content, "step 1 step 2");
    }

    #[test]
    fn reasoning_message_content_captures_reasoning() {
        let mut a = ChatTurnSseAccum::default();
        let block = format!(
            "{}{}",
            sse("reasoning_message_content", ",\"content\":\"step 1\""),
            sse("reasoning_message_content", ",\"content\":\" step 2\""),
        );
        let efx = dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        assert_eq!(a.reasoning_content, "step 1 step 2");
        let chunks: Vec<&str> = efx
            .iter()
            .filter_map(|e| match e {
                SseRenderEffect::ThinkingPreviewChunk { text: s, .. } => Some(s.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(chunks, vec!["step 1", " step 2"]);
    }

    #[test]
    fn tool_request_enqueues_pending() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let block = "data: {\"type\":\"tool_request\",\"request_id\":\"tr-1\",\"schema_admitted_by_server\":true,\"execution_timeout_ms\":300000,\"command_timeout_cap_ms\":30000,\"execution_deadline_unix_ms\":1700000300000,\"tool\":\" bash \",\"args\":{\"command\":\"echo x\"}}\n\n";
        dispatch_chat_turn_sse_event_block(block, &mut a, &mut pending);
        assert_eq!(pending.len(), 1);
        match &pending[0] {
            ChatTurnEdgePending::ToolRequest {
                request_id,
                execution_deadline_unix_ms,
                tool,
                args,
                ..
            } => {
                assert_eq!(request_id, "tr-1");
                assert_eq!(*execution_deadline_unix_ms, 1_700_000_300_000);
                assert_eq!(tool, "bash");
                assert_eq!(args["command"], "echo x");
            }
            _ => panic!("expected ToolRequest"),
        }
    }

    #[test]
    fn tool_request_retains_frozen_work_scope_and_rejects_wrong_producer() {
        let mut event = serde_json::json!({"type":"tool_request","request_id":"call","run_id":"run",
            "schema_admitted_by_server":true,"execution_timeout_ms":300000,"command_timeout_cap_ms":30000,
            "execution_deadline_unix_ms":1700000300000u64,"tool":"bash","args":{"command":"true"},
            "work_attribution":{"state":"attempt","producer_run_id":"run","binding":{
                "work_id":"work","branch_id":"branch","item":{"item_id":"item","item_revision":1,"attempt_id":"attempt"}
            }}
        });
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        dispatch_chat_turn_sse_event_block(&format!("data: {event}\n\n"), &mut accum, &mut pending);
        let ChatTurnEdgePending::ToolRequest {
            work_attribution: Some(scope),
            ..
        } = &pending[0]
        else {
            panic!("missing scope")
        };
        assert_eq!(
            serde_json::to_value(scope).unwrap(),
            event["work_attribution"]
        );
        event["work_attribution"]["producer_run_id"] = serde_json::json!("foreign");
        pending.clear();
        dispatch_chat_turn_sse_event_block(&format!("data: {event}\n\n"), &mut accum, &mut pending);
        assert!(pending.is_empty());
        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
    }

    #[test]
    fn skill_tool_request_requires_bounded_directory_authority() {
        for tool in ["skill", "discover_skills"] {
            for (scope, accepted) in [
                (None, false),
                (Some(Value::Null), false),
                (Some(serde_json::json!([1])), false),
                (Some(serde_json::json!([""])), false),
                (Some(serde_json::json!(["x".repeat(129)])), false),
                (Some(serde_json::json!(vec!["skill"; 513])), false),
                (Some(serde_json::json!([])), true),
                (Some(serde_json::json!(["review"])), true),
            ] {
                let mut event = serde_json::json!({
                    "type": "tool_request", "request_id": "req-skill",
                    "schema_admitted_by_server": true,
                    "execution_timeout_ms": 300000,
                    "execution_deadline_unix_ms": 1700000300000_u64,
                    "tool": tool, "args": {}, "skill_task": "current task"
                });
                if let Some(scope) = scope.clone() {
                    event["admitted_skill_names"] = scope;
                }
                let mut accum = ChatTurnSseAccum::default();
                let mut pending = Vec::new();
                dispatch_chat_turn_sse_event_block(
                    &format!("data: {event}\n\n"),
                    &mut accum,
                    &mut pending,
                );
                assert_eq!(pending.len(), usize::from(accepted), "{tool}: {scope:?}");
                if accepted {
                    let ChatTurnEdgePending::ToolRequest {
                        admitted_skill_names,
                        skill_task,
                        ..
                    } = &pending[0]
                    else {
                        panic!("expected tool request")
                    };
                    assert_eq!(skill_task.as_deref(), Some("current task"));
                    assert_eq!(
                        serde_json::to_value(admitted_skill_names).unwrap(),
                        scope.unwrap()
                    );
                } else {
                    assert_eq!(
                        accum.error_kind,
                        Some(astra_core::ErrorKind::ContractViolation)
                    );
                }
            }
        }
    }

    #[test]
    fn tool_request_blank_tool_not_pushed() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        dispatch_chat_turn_sse_event_block(
            &sse("tool_request", ",\"request_id\":\"tr-1\",\"tool\":\"  \""),
            &mut a,
            &mut pending,
        );
        assert!(pending.is_empty());
    }

    #[test]
    fn tool_request_without_server_schema_admission_fails_closed() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_request",
                ",\"request_id\":\"tr-1\",\"tool\":\"web_fetch\",\"args\":{\"url\":\"https://example.com\"}",
            ),
            &mut a,
            &mut pending,
        );
        assert!(pending.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
        assert!(
            a.error_message
                .as_deref()
                .is_some_and(|message| message.contains("wire-schema admission"))
        );
    }

    #[test]
    fn tool_request_without_execution_deadline_fails_closed() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_request",
                ",\"request_id\":\"tr-1\",\"schema_admitted_by_server\":true,\"tool\":\"bash\",\"args\":{\"command\":\"echo x\"}",
            ),
            &mut a,
            &mut pending,
        );
        assert!(pending.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
        assert!(
            a.error_message
                .as_deref()
                .is_some_and(|message| { message.contains("execution deadline authority") })
        );
    }

    #[test]
    fn tool_request_without_absolute_execution_deadline_fails_closed() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_request",
                ",\"request_id\":\"r1\",\"schema_admitted_by_server\":true,\"execution_timeout_ms\":300000,\"command_timeout_cap_ms\":30000,\"tool\":\"bash\"",
            ),
            &mut a,
            &mut pending,
        );
        assert!(pending.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
        assert!(
            a.error_message
                .as_deref()
                .is_some_and(|message| message.contains("absolute execution deadline"))
        );
    }

    #[test]
    fn bash_request_requires_command_timeout_authority_separate_from_delivery_budget() {
        for cap in [
            None,
            Some(serde_json::Value::Null),
            Some(serde_json::json!(0)),
            Some(serde_json::json!(-1)),
            Some(serde_json::json!(1.5)),
            Some(serde_json::json!("5000")),
            Some(serde_json::json!(30_001)),
        ] {
            let mut event = serde_json::json!({
                "type": "tool_request", "request_id": "bash-cap",
                "schema_admitted_by_server": true, "tool": "bash",
                "args": {"command": "echo verified"}, "execution_timeout_ms": 30_000,
                "execution_deadline_unix_ms": 1_700_000_300_000u64
            });
            if let Some(cap) = cap {
                event["command_timeout_cap_ms"] = cap;
            }
            let mut accum = ChatTurnSseAccum::default();
            let mut pending = Vec::new();
            dispatch_chat_turn_sse_event_block(
                &format!("data: {event}\n\n"),
                &mut accum,
                &mut pending,
            );
            assert!(
                pending.is_empty(),
                "invalid authority cannot enter local execution"
            );
            assert_eq!(
                accum.error_kind,
                Some(astra_core::ErrorKind::ContractViolation)
            );
        }
        let args = serde_json::json!({"command": "echo verified", "timeout": 90});
        let event = serde_json::json!({
            "type": "tool_request", "request_id": "bash-cap", "schema_admitted_by_server": true,
            "tool": "bash", "args": args, "execution_timeout_ms": 30_000,
            "execution_deadline_unix_ms": 1_700_000_300_000u64, "command_timeout_cap_ms": 5_000
        });
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        dispatch_chat_turn_sse_event_block(&format!("data: {event}\n\n"), &mut accum, &mut pending);
        assert!(accum.error_kind.is_none());
        assert!(
            matches!(pending.as_slice(), [ChatTurnEdgePending::ToolRequest {
            command_timeout_cap_ms: Some(5_000), args: actual, ..
        }] if actual == &args)
        );
    }

    #[test]
    fn approval_required_enqueues_pending() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let block = "data: {\"type\":\"approval_required\",\"request_id\":\"ap-1\",\"tool\":\" write_file \",\"approval_kind\":\"standard\",\"path\":\"src/x.rs\",\"detail\":\"src/x.rs\"}\n\n";
        dispatch_chat_turn_sse_event_block(block, &mut a, &mut pending);
        assert_eq!(pending.len(), 1);
        match &pending[0] {
            ChatTurnEdgePending::ApprovalRequired {
                session_id: _,
                run_id: _,
                request_id,
                tool,
                approval_kind,
                detail,
                display_label: _,
            } => {
                assert_eq!(request_id, "ap-1");
                assert_eq!(tool, "write_file");
                assert_eq!(*approval_kind, ApprovalKind::Standard);
                assert_eq!(detail.as_deref(), Some("src/x.rs"));
            }
            _ => panic!("expected ApprovalRequired"),
        }
    }

    #[test]
    fn approval_required_preserves_producer_scope() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let block = "data: {\"type\":\"approval_required\",\"session_id\":\"producer-session\",\"run_id\":\"producer-run\",\"request_id\":\"ap-owner\",\"tool\":\"bash\"}\n\n";

        dispatch_chat_turn_sse_event_block(block, &mut accum, &mut pending);

        assert!(matches!(
            pending.as_slice(),
            [ChatTurnEdgePending::ApprovalRequired {
                session_id: Some(session_id),
                run_id: Some(run_id),
                ..
            }] if session_id == "producer-session" && run_id == "producer-run"
        ));
    }

    #[test]
    fn approval_required_blank_tool_not_pushed() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "approval_required",
                ",\"request_id\":\"ap-1\",\"tool\":\"  \"",
            ),
            &mut a,
            &mut pending,
        );
        assert!(pending.is_empty());
    }

    #[test]
    fn approval_required_without_kind_defaults_to_explicit() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let block = "data: {\"type\":\"approval_required\",\"request_id\":\"ap-1\",\"tool\":\"bash\",\"detail\":\"rm -rf tmp\"}\n\n";
        dispatch_chat_turn_sse_event_block(block, &mut a, &mut pending);
        match &pending[0] {
            ChatTurnEdgePending::ApprovalRequired { approval_kind, .. } => {
                assert_eq!(*approval_kind, ApprovalKind::Explicit);
            }
            other => panic!("expected ApprovalRequired, got {other:?}"),
        }
    }

    #[test]
    fn approval_batch_required_enqueues_pending() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let block = "data: {\"type\":\"approval_batch_required\",\"requests\":[{\"request_id\":\"ap-1\",\"tool\":\"write_file\",\"approval_kind\":\"standard\",\"detail\":\"src/a.rs\"},{\"request_id\":\"ap-2\",\"tool\":\"write_file\",\"approval_kind\":\"standard\",\"detail\":\"src/b.rs\"}]}\n\n";
        dispatch_chat_turn_sse_event_block(block, &mut a, &mut pending);
        assert_eq!(pending.len(), 1);
        match &pending[0] {
            ChatTurnEdgePending::ApprovalBatchRequired { requests, .. } => {
                assert_eq!(requests.len(), 2);
                assert_eq!(requests[0].request_id, "ap-1");
                assert_eq!(requests[1].detail.as_deref(), Some("src/b.rs"));
                assert_eq!(requests[0].approval_kind, ApprovalKind::Standard);
            }
            other => panic!("expected ApprovalBatchRequired, got {other:?}"),
        }
    }

    #[test]
    fn approval_batch_inherits_scope_without_overwriting_nested_owner() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let block = "data: {\"type\":\"approval_batch_required\",\"session_id\":\"batch-session\",\"run_id\":\"batch-run\",\"requests\":[{\"request_id\":\"inherited\",\"tool\":\"bash\"},{\"session_id\":\"nested-session\",\"run_id\":\"nested-run\",\"request_id\":\"owned\",\"tool\":\"bash\"}]}\n\n";

        dispatch_chat_turn_sse_event_block(block, &mut accum, &mut pending);

        let ChatTurnEdgePending::ApprovalBatchRequired { requests, .. } = &pending[0] else {
            panic!("expected ApprovalBatchRequired");
        };
        assert_eq!(requests[0].session_id.as_deref(), Some("batch-session"));
        assert_eq!(requests[0].run_id.as_deref(), Some("batch-run"));
        assert_eq!(requests[1].session_id.as_deref(), Some("nested-session"));
        assert_eq!(requests[1].run_id.as_deref(), Some("nested-run"));
    }

    #[test]
    fn framer_splits_event_across_chunks() {
        let ev = sse("session_info", ",\"session_id\":\"split-id\"");
        let mid = ev.find("session").unwrap();
        let mut f = ChatTurnSseFramer::new();
        assert!(f.push_bytes(&ev.as_bytes()[..mid]).unwrap().is_empty());
        let blocks = f.push_bytes(&ev.as_bytes()[mid..]).unwrap();
        assert_eq!(blocks.len(), 1);
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(&blocks[0], &mut a, &mut vec![]);
        assert_eq!(a.session_id.as_deref(), Some("split-id"));
    }

    #[test]
    fn run_snapshot_requires_identity_and_summary_for_qualified_accounting() {
        let known = astra_turn_types::CanonicalTokenUsage::new(Some(10), Some(0), Some(0), Some(2))
            .unwrap();
        let mut accum = ChatTurnSseAccum {
            qualified_usage: Some(known),
            ..Default::default()
        };
        assert_eq!(accum.accounted_usage(), Some(known));
        accum.usage_is_run_total = true;
        assert_eq!(accum.accounted_usage().unwrap().input_tokens(), None);
        accum.run_id = Some("run".into());
        assert_eq!(accum.accounted_usage().unwrap().input_tokens(), None);
        accum.server_execution_summary = Some(ServerLoopExecutionSummary {
            llm_rounds: 1,
            ..Default::default()
        });
        assert_eq!(accum.accounted_usage(), Some(known));
        accum.qualified_usage = None;
        assert_eq!(accum.accounted_usage().unwrap().input_tokens(), None);
        let summary = accum.server_execution_summary.as_mut().unwrap();
        summary.llm_rounds = 0;
        summary.token_usage_coverage = Some(TokenUsageCoverage {
            attempts: 1,
            provider_reported: 0,
            unavailable: 1,
        });
        assert_eq!(accum.accounted_usage().unwrap().input_tokens(), None);
    }

    #[test]
    fn contradictory_usage_cannot_qualify_physical_context() {
        for payload in [
            r#"{"type":"usage","input_tokens":-1,"usage":{"input_tokens":10},"cached_input_tokens":0,"cache_creation_tokens":0,"output_tokens":2}"#,
            r#"{"type":"usage","input_tokens":null,"usage":{"input_tokens":10},"cached_input_tokens":0,"cache_creation_tokens":0,"output_tokens":2}"#,
            r#"{"type":"usage","input_tokens":10,"cached_input_tokens":0,"cache_creation_tokens":0,"output_tokens":2,"total_tokens":999}"#,
        ] {
            let mut accum = ChatTurnSseAccum::default();
            dispatch_chat_turn_sse_event_block(
                "data: {\"type\":\"usage\",\"input_tokens\":10,\"cached_input_tokens\":0,\"cache_creation_tokens\":0,\"output_tokens\":2}\n\n",
                &mut accum,
                &mut vec![],
            );
            assert!(accum.current_request_usage.is_some());
            dispatch_chat_turn_sse_event_block(
                &format!("data: {payload}\n\n"),
                &mut accum,
                &mut vec![],
            );
            assert!(accum.current_request_usage.is_none(), "{payload}");
            assert_eq!(
                accum.qualified_usage.unwrap().input_tokens(),
                None,
                "{payload}"
            );
            assert!(accum.error_message.is_none(), "{payload}");
        }
    }

    #[test]
    fn missing_usage_is_unknown_not_a_model_error() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"usage\",\"input_tokens\":100,\"cached_input_tokens\":900,\"cache_creation_tokens\":0,\"output_tokens\":20}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(a.current_request_usage.is_some());
        dispatch_chat_turn_sse_event_block("data: {\"type\":\"usage\"}\n\n", &mut a, &mut vec![]);
        assert!(a.error_message.is_none());
        assert!(a.qualified_usage.is_some());
        assert_eq!(a.qualified_usage.unwrap().input_tokens(), None);
        assert!(!a.has_usage);
        assert!(a.current_request_usage.is_none());
        assert_eq!(a.prompt_tokens, 0);
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"usage\",\"cached_input_tokens\":900}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(a.has_usage);
        assert_eq!(a.qualified_usage.unwrap().cached_input_tokens(), Some(900));
        assert_eq!(a.qualified_usage.unwrap().input_tokens(), None);
        assert!(a.current_request_usage.is_none());
        assert!(a.error_message.is_none());
    }

    #[test]
    fn run_total_usage_cannot_replace_latest_physical_request_context() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse(
                "usage",
                ",\"input_tokens\":2100000,\"cached_input_tokens\":1700000,\"cache_creation_tokens\":0,\"output_tokens\":34000,\"usage_scope\":\"run_total\"",
            ),
            &mut accum,
            &mut pending,
        );
        assert!(
            accum.has_usage,
            "run totals remain available for accounting"
        );
        assert_eq!(accum.current_request_usage, None);

        dispatch_chat_turn_sse_event_block(
            &sse(
                "context_usage",
                ",\"input_tokens\":17250,\"cached_input_tokens\":85248,\"cache_creation_tokens\":0,\"output_tokens\":901",
            ),
            &mut accum,
            &mut pending,
        );
        assert_eq!(
            accum.current_request_usage,
            Some(astra_turn_types::RequestTokenUsage {
                fresh_input_tokens: 17_250,
                cache_read_tokens: 85_248,
                cache_creation_tokens: 0,
                output_tokens: 901,
            }),
            "the context rail must use the last physical exchange, not run total"
        );
    }

    #[test]
    fn partial_physical_input_survives_logical_totals_without_fabricating_cache_lanes() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "usage",
                ",\"usage_scope\":\"logical_request_total\",\"input_tokens\":10000,\"cached_input_tokens\":90000,\"output_tokens\":20,\"last_request_usage\":{\"prompt_tokens\":10000,\"cache_read_tokens\":90000,\"input_total_tokens\":100000,\"completion_tokens\":20}",
            ),
            &mut accum,
            &mut vec![],
        );
        assert_eq!(accum.current_request_usage, None);
        assert_eq!(accum.measured_request_input_tokens(), Some(100_000));

        dispatch_chat_turn_sse_event_block(
            &sse("usage", ",\"usage_scope\":\"logical_request_total\""),
            &mut accum,
            &mut vec![],
        );
        assert_eq!(accum.measured_request_input_tokens(), None);
    }

    #[test]
    fn terminal_run_total_embeds_the_physical_context_for_chat_stream() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "usage",
                ",\"usage\":{\"input_tokens\":73000,\"cached_input_tokens\":149000,\"cache_creation_tokens\":0,\"output_tokens\":2000,\"usage_scope\":\"run_total\",\"last_request_usage\":{\"prompt_tokens\":1700,\"cache_read_tokens\":37000,\"cache_creation_tokens\":0,\"completion_tokens\":500}}",
            ),
            &mut accum,
            &mut vec![],
        );

        assert!(accum.usage_is_run_total);
        assert_eq!(
            accum.prompt_tokens, 73_000,
            "run accounting retains its distinct fresh-input bucket"
        );
        assert_eq!(
            accum.current_request_usage,
            Some(astra_turn_types::RequestTokenUsage {
                fresh_input_tokens: 1_700,
                cache_read_tokens: 37_000,
                cache_creation_tokens: 0,
                output_tokens: 500,
            }),
            "the context UI must read the explicit final physical request, never a multi-run total"
        );
    }

    #[test]
    fn partial_usage_keeps_observed_counts_without_inventing_physical_usage() {
        let mut accum = ChatTurnSseAccum::default();
        for body in [
            ",\"input_tokens\":100,\"cached_input_tokens\":900,\"cache_creation_tokens\":0,\"output_tokens\":7",
            ",\"input_tokens\":1200,\"output_tokens\":7",
        ] {
            dispatch_chat_turn_sse_event_block(&sse("usage", body), &mut accum, &mut vec![]);
        }
        assert!(accum.has_usage);
        assert_eq!(accum.prompt_tokens, 1200);
        assert_eq!(accum.completion_tokens, 7);
        assert_eq!(accum.current_request_usage, None);
    }

    #[test]
    fn physical_usage_rejects_out_of_range_lanes_and_combined_overflow() {
        for event_type in ["usage", "context_usage"] {
            for (input, output) in [(i64::MAX as u64 + 1, 0), (i64::MAX as u64, 1)] {
                let mut accum = ChatTurnSseAccum {
                    current_request_usage: Some(astra_turn_types::RequestTokenUsage::default()),
                    ..Default::default()
                };
                let body = format!(
                    ",\"input_tokens\":{input},\"cached_input_tokens\":0,\"cache_creation_tokens\":0,\"output_tokens\":{output}"
                );
                dispatch_chat_turn_sse_event_block(
                    &sse(event_type, &body),
                    &mut accum,
                    &mut vec![],
                );
                assert_eq!(accum.current_request_usage, None, "{event_type}: {body}");
            }
        }
        for input in [i64::MAX as u64, i64::MAX as u64 + 1] {
            let mut accum = ChatTurnSseAccum {
                current_request_usage: Some(astra_turn_types::RequestTokenUsage::default()),
                ..Default::default()
            };
            let body = format!(
                ",\"usage_scope\":\"run_total\",\"input_tokens\":1,\"output_tokens\":1,\"last_request_usage\":{{\"prompt_tokens\":{input},\"cache_read_tokens\":1,\"cache_creation_tokens\":0,\"completion_tokens\":0}}"
            );
            dispatch_chat_turn_sse_event_block(&sse("usage", &body), &mut accum, &mut vec![]);
            assert_eq!(accum.current_request_usage, None);
        }
    }

    #[test]
    fn incomplete_context_usage_clears_prior_physical_request() {
        let mut accum = ChatTurnSseAccum {
            current_request_usage: Some(astra_turn_types::RequestTokenUsage {
                fresh_input_tokens: 100,
                cache_read_tokens: 900,
                cache_creation_tokens: 0,
                output_tokens: 10,
            }),
            ..Default::default()
        };
        dispatch_chat_turn_sse_event_block(
            &sse("context_usage", ",\"input_tokens\":123,\"output_tokens\":4"),
            &mut accum,
            &mut vec![],
        );
        assert_eq!(accum.current_request_usage, None);
    }

    #[test]
    fn framer_ttft_on_first_content_block() {
        // TTFT must be recorded for text_delta, reasoning_delta,
        // reasoning_message_content, tool_call_start, and tool_call
        // — whichever arrives first.
        let cases: &[(&str, &str)] = &[
            ("text_delta", ",\"content\":\"x\""),
            ("reasoning_delta", ",\"content\":\"thinking...\""),
            ("reasoning_message_content", ",\"content\":\"thinking...\""),
            ("tool_call_start", ",\"id\":\"call-1\",\"name\":\"bash\""),
            (
                "tool_call",
                ",\"id\":\"call-1\",\"name\":\"bash\",\"arguments\":\"{}\"",
            ),
        ];
        for (event_type, extra) in cases {
            let mut f = ChatTurnSseFramer::new();
            let _ = f.push_bytes(sse(event_type, extra).as_bytes()).unwrap();
            assert!(
                f.ttft_ms.is_some(),
                "ttft must be set when first SSE event is {event_type}"
            );
        }
    }

    #[test]
    fn framer_ttft_not_set_on_usage_only() {
        // usage events alone should not trigger ttft
        let block = sse("usage", ",\"input_tokens\":100,\"output_tokens\":5");
        let mut f = ChatTurnSseFramer::new();
        let _ = f.push_bytes(block.as_bytes()).unwrap();
        assert!(f.ttft_ms.is_none(), "usage-only event must not set ttft");
    }

    // ── Cache token tests ────────────────────────────────────────────────

    #[test]
    fn usage_with_cache_tokens_parsed() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "usage",
                ",\"input_tokens\":100,\"output_tokens\":50,\"cached_input_tokens\":25,\"cache_creation_tokens\":10",
            ),
            &mut a,
            &mut vec![],
        );
        assert!(a.has_usage);
        assert_eq!(a.prompt_tokens, 100);
        assert_eq!(a.completion_tokens, 50);
        assert_eq!(a.cache_read_tokens, 25);
        assert_eq!(a.cache_creation_tokens, 10);
    }

    #[test]
    fn usage_cache_tokens_default_to_zero_when_missing() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("usage", ",\"input_tokens\":100,\"output_tokens\":50"),
            &mut a,
            &mut vec![],
        );
        assert!(a.has_usage);
        assert_eq!(a.cache_read_tokens, 0);
        assert_eq!(a.cache_creation_tokens, 0);
    }

    #[test]
    fn usage_cache_tokens_null_treated_as_zero() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "usage",
                ",\"input_tokens\":100,\"output_tokens\":50,\"cached_input_tokens\":null,\"cache_creation_tokens\":null",
            ),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.cache_read_tokens, 0);
        assert_eq!(a.cache_creation_tokens, 0);
    }

    #[test]
    fn usage_without_prompt_or_completion_preserves_known_cache() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "usage",
                ",\"cached_input_tokens\":500,\"cache_creation_tokens\":100",
            ),
            &mut a,
            &mut vec![],
        );
        assert!(a.has_usage);
        assert_eq!(a.cache_read_tokens, 500);
        assert_eq!(a.cache_creation_tokens, 100);
        assert_eq!(a.qualified_usage.unwrap().cached_input_tokens(), Some(500));
        assert_eq!(a.qualified_usage.unwrap().input_tokens(), None);
        assert!(a.current_request_usage.is_none());
        assert!(a.error_message.is_none());
    }

    #[test]
    fn usage_second_event_overwrites_cache_tokens() {
        let mut a = ChatTurnSseAccum::default();
        let block = format!(
            "{}{}",
            sse(
                "usage",
                ",\"input_tokens\":100,\"output_tokens\":50,\"cached_input_tokens\":30,\"cache_creation_tokens\":10"
            ),
            sse(
                "usage",
                ",\"input_tokens\":200,\"output_tokens\":80,\"cached_input_tokens\":60,\"cache_creation_tokens\":0"
            ),
        );
        dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        assert_eq!(a.prompt_tokens, 200);
        assert_eq!(a.completion_tokens, 80);
        assert_eq!(a.cache_read_tokens, 60);
        assert_eq!(a.cache_creation_tokens, 0);
    }

    // -----------------------------------------------------------------------
    // Unhappy-path / edge-case tests
    // -----------------------------------------------------------------------

    #[test]
    fn text_delta_missing_content_field_no_panic() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(&sse("text_delta", ""), &mut a, &mut vec![]);
        assert_eq!(a.full_text, "");
    }

    #[test]
    fn text_delta_null_content_ignored() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("text_delta", ",\"content\":null"),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.full_text, "");
    }

    #[test]
    fn text_delta_numeric_content_ignored() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("text_delta", ",\"content\":42"),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.full_text, "");
    }

    #[test]
    fn tool_request_missing_id_not_pushed() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse("tool_request", ",\"tool\":\"read_file\",\"args\":{}"),
            &mut a,
            &mut pending,
        );
        // Empty request_id → not pushed
        assert!(pending.is_empty());
    }

    #[test]
    fn tool_request_missing_tool_not_pushed() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse("tool_request", ",\"request_id\":\"r1\",\"args\":{}"),
            &mut a,
            &mut pending,
        );
        // Empty tool → not pushed
        assert!(pending.is_empty());
    }

    #[test]
    fn tool_request_missing_args_defaults_to_empty_object() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_request",
                ",\"request_id\":\"r1\",\"schema_admitted_by_server\":true,\"execution_timeout_ms\":300000,\"command_timeout_cap_ms\":30000,\"execution_deadline_unix_ms\":4102444800000,\"tool\":\"bash\"",
            ),
            &mut a,
            &mut pending,
        );
        assert_eq!(pending.len(), 1);
        if let ChatTurnEdgePending::ToolRequest { args, .. } = &pending[0] {
            assert!(args.is_object());
            assert!(args.as_object().unwrap().is_empty());
        } else {
            panic!("expected ToolRequest");
        }
    }

    #[test]
    fn approval_required_missing_id_not_pushed() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse("approval_required", ",\"tool\":\"write_file\""),
            &mut a,
            &mut pending,
        );
        assert!(pending.is_empty());
    }

    #[test]
    fn approval_required_missing_tool_not_pushed() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse("approval_required", ",\"request_id\":\"r1\""),
            &mut a,
            &mut pending,
        );
        assert!(pending.is_empty());
    }

    #[test]
    fn usage_missing_cache_tokens_default_to_zero() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("usage", ",\"input_tokens\":100,\"output_tokens\":50"),
            &mut a,
            &mut vec![],
        );
        assert!(a.has_usage);
        assert_eq!(a.cache_read_tokens, 0);
        assert_eq!(a.cache_creation_tokens, 0);
    }

    #[test]
    fn multiple_errors_last_wins() {
        let mut a = ChatTurnSseAccum::default();
        let block = format!(
            "{}{}",
            sse("error", ",\"message\":\"rate limited\""),
            sse("error", ",\"message\":\"server error\""),
        );
        dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        // Each error overwrites the previous — last error wins.
        assert!(a.error_message.as_ref().unwrap().contains("server error"));
    }

    #[test]
    fn error_event_missing_message_says_unknown() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(&sse("error", ""), &mut a, &mut vec![]);
        assert_eq!(a.error_message.as_deref(), Some("Error: unknown error"));
    }

    #[test]
    fn unknown_event_type_cannot_claim_root_identity() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("some_future_event", ",\"run_id\":\"run-42\""),
            &mut a,
            &mut vec![],
        );
        assert!(a.run_id.is_none());
    }

    #[test]
    fn child_error_respects_the_already_bound_run_hint() {
        let mut accum = ChatTurnSseAccum {
            run_id: Some("root".into()),
            ..Default::default()
        };
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"error\",\"run_id\":\"child\",\"session_id\":\"foreign\",\"message\":\"child failed\",\"error_kind\":\"database_error\"}\n\n",
            &mut accum,
            &mut vec![],
        );
        assert_eq!(accum.run_id.as_deref(), Some("root"));
        assert_eq!(accum.error_kind, None);
        assert_eq!(accum.session_id, None);
    }

    #[test]
    fn unknown_event_without_run_id_is_noop() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("some_future_event", ",\"data\":123"),
            &mut a,
            &mut vec![],
        );
        assert!(a.run_id.is_none());
        assert!(a.error_message.is_none());
    }

    #[test]
    fn empty_block_is_noop() {
        let mut a = ChatTurnSseAccum::default();
        let efx = dispatch_chat_turn_sse_event_block("", &mut a, &mut vec![]);
        assert!(efx.is_empty());
        assert_eq!(a.full_text, "");
        assert!(a.error_message.is_none());
    }

    #[test]
    fn whitespace_only_block_is_noop() {
        let mut a = ChatTurnSseAccum::default();
        let efx = dispatch_chat_turn_sse_event_block("  \n\n  \n", &mut a, &mut vec![]);
        assert!(efx.is_empty());
    }

    #[test]
    fn done_only_block_is_noop() {
        let mut a = ChatTurnSseAccum::default();
        let efx = dispatch_chat_turn_sse_event_block("data: [DONE]\n\n", &mut a, &mut vec![]);
        assert!(efx.is_empty());
        assert!(!a.has_usage);
    }

    #[test]
    fn invalid_json_sets_error() {
        let mut a = ChatTurnSseAccum::default();
        let efx =
            dispatch_chat_turn_sse_event_block("data: {not valid json}\n\n", &mut a, &mut vec![]);
        assert!(a.error_message.as_ref().unwrap().contains("invalid JSON"));
        // Should also emit StopThinkingSpinner
        assert!(
            efx.iter()
                .any(|e| matches!(e, SseRenderEffect::StopThinkingSpinner))
        );
    }

    #[test]
    fn invalid_json_then_valid_event_still_works() {
        let mut a = ChatTurnSseAccum::default();
        let block = format!(
            "data: {{bad json}}\n\n{}",
            sse("text_delta", ",\"content\":\"ok\""),
        );
        dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        assert_eq!(a.full_text, "ok");
        // Error from first event preserved
        assert!(a.error_message.is_some());
    }

    #[test]
    fn event_missing_type_field_treated_as_unknown() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block("data: {\"run_id\":\"r1\"}\n\n", &mut a, &mut vec![]);
        // Missing/unknown event types have no authority to establish the
        // stream's durable root producer.
        assert!(a.run_id.is_none());
    }

    #[test]
    fn framer_handles_empty_bytes() {
        let mut f = ChatTurnSseFramer::new();
        let blocks = f.push_bytes(&[]).unwrap();
        assert!(blocks.is_empty());
        assert!(f.ttft_ms.is_none());
    }

    #[test]
    fn framer_trailing_blob_on_empty_returns_empty_string() {
        let mut f = ChatTurnSseFramer::new();
        let tail = f.take_trailing_dispatch_blob().unwrap();
        assert_eq!(tail, "");
    }

    #[test]
    fn framer_invalid_utf8_is_rejected() {
        let mut f = ChatTurnSseFramer::new();
        // Invalid UTF-8 sequence: 0xFF is never valid
        let data = b"data: {\"type\":\"text_delta\",\"content\":\"hi\xff\"}\n\n";
        let error = f.push_bytes(data).expect_err("invalid UTF-8 must fail");
        assert!(error.to_string().contains("invalid UTF-8"));
    }

    #[test]
    fn session_info_missing_session_id_is_noop() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("session_info", ",\"other_field\":\"val\""),
            &mut a,
            &mut vec![],
        );
        assert!(a.session_id.is_none());
    }

    #[test]
    fn turn_complete_missing_has_tool_calls_defaults_false() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(&sse("turn_complete", ""), &mut a, &mut vec![]);
        assert!(!a.has_tool_calls);
    }

    #[test]
    fn thinking_delta_missing_content_no_panic() {
        let mut a = ChatTurnSseAccum::default();
        let efx =
            dispatch_chat_turn_sse_event_block(&sse("thinking_delta", ""), &mut a, &mut vec![]);
        assert_eq!(a.reasoning_content, "");
        assert!(
            efx.iter()
                .any(|e| matches!(e, SseRenderEffect::StartThinkingSpinner))
        );
    }

    #[test]
    fn thinking_delta_empty_string_no_preview_chunk() {
        let mut a = ChatTurnSseAccum::default();
        let efx = dispatch_chat_turn_sse_event_block(
            &sse("thinking_delta", ",\"content\":\"\""),
            &mut a,
            &mut vec![],
        );
        // Empty content: spinner started but no ThinkingPreviewChunk emitted
        assert!(
            efx.iter()
                .any(|e| matches!(e, SseRenderEffect::StartThinkingSpinner))
        );
        assert!(
            !efx.iter()
                .any(|e| matches!(e, SseRenderEffect::ThinkingPreviewChunk { .. }))
        );
    }

    #[test]
    fn repeated_thinking_deltas_emit_one_spinner_state_edge() {
        let mut accum = ChatTurnSseAccum::default();
        let first = dispatch_chat_turn_sse_event_block(
            &sse("thinking_delta", ",\"content\":\"a\""),
            &mut accum,
            &mut vec![],
        );
        let second = dispatch_chat_turn_sse_event_block(
            &sse("thinking_delta", ",\"content\":\"b\""),
            &mut accum,
            &mut vec![],
        );

        assert!(
            first
                .iter()
                .any(|effect| matches!(effect, SseRenderEffect::StartThinkingSpinner))
        );
        assert!(
            !second
                .iter()
                .any(|effect| matches!(effect, SseRenderEffect::StartThinkingSpinner)),
            "spinner start is a state edge, not per-chunk progress"
        );
        assert_eq!(accum.reasoning_content, "ab");
    }

    #[test]
    fn root_terminal_stops_active_thinking_once() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse("session_info", ",\"session_id\":\"s\",\"run_id\":\"r\""),
            &mut accum,
            &mut pending,
        );
        dispatch_chat_turn_sse_event_block(
            &sse("thinking_delta", ",\"content\":\"working\""),
            &mut accum,
            &mut pending,
        );
        let effects = dispatch_chat_turn_sse_event_block(
            &sse("run_finished", ",\"run_id\":\"r\",\"status\":\"paused\""),
            &mut accum,
            &mut pending,
        );

        assert!(!accum.thinking_active);
        assert_eq!(
            effects
                .iter()
                .filter(|effect| matches!(effect, SseRenderEffect::StopThinkingSpinner))
                .count(),
            1
        );
    }

    #[test]
    fn malformed_sse_resets_thinking_edge_state() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse("thinking_delta", ",\"content\":\"before\""),
            &mut accum,
            &mut pending,
        );
        let stopped =
            dispatch_chat_turn_sse_event_block("data: {not-json}\n\n", &mut accum, &mut pending);
        let restarted = dispatch_chat_turn_sse_event_block(
            &sse("thinking_delta", ",\"content\":\"after\""),
            &mut accum,
            &mut pending,
        );

        assert!(
            stopped
                .iter()
                .any(|effect| matches!(effect, SseRenderEffect::StopThinkingSpinner))
        );
        assert!(
            restarted
                .iter()
                .any(|effect| matches!(effect, SseRenderEffect::StartThinkingSpinner))
        );
        assert!(accum.thinking_active);
    }

    #[test]
    fn text_done_repairs_the_answer_without_repeating_streamed_text() {
        for (prefix, render_replay) in [("", true), ("divergent prefix", false)] {
            let mut accum = ChatTurnSseAccum {
                full_text: prefix.to_string(),
                ..Default::default()
            };
            let effects = dispatch_chat_turn_sse_event_block(
                &sse("text_done", ",\"full_text\":\"complete response\""),
                &mut accum,
                &mut vec![],
            );
            assert_eq!(accum.full_text, "complete response");
            assert_eq!(
                effects
                    .iter()
                    .any(|effect| matches!(effect, SseRenderEffect::StreamText { .. })),
                render_replay,
                "a replay fills an empty display but must not append to an existing prefix"
            );
        }
    }

    // ── Additional edge-case tests ─────────────────────────────────────────

    #[test]
    fn usage_negative_tokens_treated_as_invalid() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("usage", ",\"input_tokens\":-5,\"output_tokens\":-10"),
            &mut a,
            &mut vec![],
        );
        // Invalid accounting cannot manufacture tokens or fail model content.
        assert!(!a.has_usage);
        assert!(a.error_message.is_none());
        assert_eq!(a.qualified_usage.unwrap().input_tokens(), None);
    }

    #[test]
    fn usage_float_tokens_are_not_counts() {
        let mut a = ChatTurnSseAccum::default();
        // Float values cannot be parsed as i64 by serde, so as_i64() returns None.
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"usage\",\"input_tokens\":3.14,\"output_tokens\":2.71}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(!a.has_usage);
        assert!(a.error_message.is_none());
        assert_eq!(a.current_request_usage, None);
    }

    #[test]
    fn session_info_captures_id() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("session_info", ",\"session_id\":\"sess-abc\""),
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.session_id.as_deref(), Some("sess-abc"));
    }

    #[test]
    fn unknown_sse_payload_does_not_become_analyze_evidence() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse("unrecognized_event", ",\"detail\":\"opaque payload\""),
            &mut a,
            &mut vec![],
        );
        assert!(a.explain_analyze_events.is_empty());
        assert!(a.error_message.is_none());
    }

    #[test]
    fn explain_analyze_event_is_collected_as_a_validated_typed_fact() {
        let mut a = ChatTurnSseAccum::default();
        let event = serde_json::json!({
            "type": "explain_analyze",
            "schema_version": 1,
            "event_id": "clock-1:1",
            "run_id": "run-1",
            "turn_id": "turn-1",
            "node_id": "turn-1/admission",
            "producer_id": "server-loop",
            "clock_domain_id": "clock-1",
            "kind": "admission",
            "label": "Semantic admission",
            "transition": "started",
            "elapsed_ms": 12,
        });
        let block = format!("data: {}\n\n", serde_json::to_string(&event).unwrap());
        dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);

        assert_eq!(
            a.explain_analyze_events.len(),
            1,
            "identical stable event IDs are idempotent"
        );
        let fact = &a.explain_analyze_events[0];
        assert_eq!(fact.event_id, "clock-1:1");
        assert_eq!(
            fact.kind,
            astra_turn_types::ExplainAnalyzeNodeKindV1::Admission
        );
        assert!(fact.is_valid());
    }

    #[test]
    fn explain_analyze_gap_health_distinguishes_recovered_and_missing_coverage() {
        let mut recovered = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"stream_gap\",\"explain_analyze_recovered\":true}\n\n",
            &mut recovered,
            &mut vec![],
        );
        assert!(!recovered.explain_analyze_degraded);

        let mut missing = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"stream_gap\"}\n\n",
            &mut missing,
            &mut vec![],
        );
        assert!(missing.explain_analyze_degraded);

        let mut invalid_fact = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"explain_analyze\",\"schema_version\":99}\n\n",
            &mut invalid_fact,
            &mut vec![],
        );
        assert!(invalid_fact.explain_analyze_degraded);
    }

    #[test]
    fn indexed_historical_error_does_not_degrade_explain_analyze_capture() {
        let mut accum = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"error\",\"index\":7,\"message\":\"historical\"}\n\n",
            &mut accum,
            &mut vec![],
        );
        assert!(!accum.explain_analyze_degraded);

        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"error\",\"message\":\"connection failed\"}\n\n",
            &mut accum,
            &mut vec![],
        );
        assert!(accum.explain_analyze_degraded);
    }

    #[test]
    fn explain_analyze_event_rejects_extensions_and_invalid_facts() {
        let mut a = ChatTurnSseAccum::default();
        let event = serde_json::json!({
            "type": "explain_analyze",
            "schema_version": 1,
            "event_id": "clock-1:1",
            "run_id": "run-1",
            "turn_id": "turn-1",
            "node_id": "turn-1/admission",
            "producer_id": "server-loop",
            "clock_domain_id": "clock-1",
            "kind": "admission",
            "label": "Semantic admission",
            "transition": "started",
            "elapsed_ms": 12,
            "unreviewed_payload": "must not cross the typed contract",
        });
        dispatch_chat_turn_sse_event_block(
            &format!("data: {}\n\n", serde_json::to_string(&event).unwrap()),
            &mut a,
            &mut vec![],
        );

        assert!(a.explain_analyze_events.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
        assert!(
            a.error_message
                .as_deref()
                .is_some_and(|message| message.contains("Invalid SSE explain_analyze event"))
        );
    }

    #[test]
    fn explain_analyze_replay_preserves_first_observed_order_and_deduplicates() {
        let blocks: Vec<_> = (0..1024)
            .map(|index| {
                let event = serde_json::json!({
                    "type": "explain_analyze", "schema_version": 1,
                    "event_id": format!("clock:{index}"), "node_id": format!("node:{index}"),
                    "run_id": "run", "turn_id": "turn", "producer_id": "server",
                    "clock_domain_id": "clock", "kind": "admission", "label": "Admission",
                    "transition": "started", "elapsed_ms": index,
                });
                format!("data: {event}\n\n")
            })
            .collect();
        let mut accum = ChatTurnSseAccum::default();
        for block in &blocks {
            dispatch_chat_turn_sse_event_block(block, &mut accum, &mut vec![]);
        }
        for (index, block) in blocks.iter().enumerate().rev() {
            let mut replay: Value =
                serde_json::from_str(block.trim().strip_prefix("data: ").unwrap()).unwrap();
            replay["index"] = serde_json::json!(index);
            let block = format!("data: {replay}\n\n");
            dispatch_chat_turn_sse_event_block(&block, &mut accum, &mut vec![]);
        }
        assert_eq!(accum.explain_analyze_events.len(), 1024);
        assert!(accum.error_kind.is_none());
        for (index, event) in accum.explain_analyze_events.iter().enumerate() {
            assert_eq!(event.event_id, format!("clock:{index}"));
        }
    }

    #[test]
    fn explain_analyze_event_rejects_conflicting_reuse_of_stable_id() {
        let event = serde_json::json!({
            "type": "explain_analyze",
            "schema_version": 1,
            "event_id": "clock-1:1",
            "run_id": "run-1",
            "turn_id": "turn-1",
            "node_id": "turn-1/admission",
            "producer_id": "server-loop",
            "clock_domain_id": "clock-1",
            "kind": "admission",
            "label": "Semantic admission",
            "transition": "started",
            "elapsed_ms": 12,
        });
        let mut conflicting = event.clone();
        conflicting["label"] = serde_json::json!("Changed label");
        let blocks = [event, conflicting]
            .map(|event| format!("data: {}\n\n", serde_json::to_string(&event).unwrap()));
        let mut a = ChatTurnSseAccum::default();
        for block in blocks {
            dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);
        }

        assert_eq!(a.explain_analyze_events.len(), 1);
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
        assert!(a.error_message.as_deref().is_some_and(|message| {
            message.contains("event_id was reused with different fact content")
        }));
    }

    #[test]
    fn durable_tool_call_start_with_empty_id_fails_closed() {
        let mut a = ChatTurnSseAccum::default();
        // Simulate a model returning a tool_call with empty id
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_call_start",
                ",\"call_id\":\"\",\"tool\":\"bash\",\"arguments\":\"{\\\"command\\\":\\\"ls\\\"}\"",
            ),
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }

    #[test]
    fn durable_tool_call_start_with_missing_id_fails_closed() {
        let mut a = ChatTurnSseAccum::default();
        // No id field at all
        dispatch_chat_turn_sse_event_block(
            &sse("tool_call_start", ",\"tool\":\"grep\",\"arguments\":\"{}\""),
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }

    /// Durable replay and healthy live delivery merge by the exact call id.
    #[test]
    fn tool_call_merges_into_existing_tool_call_start() {
        let mut a = ChatTurnSseAccum::default();
        let mut p = vec![];
        // The durable wire adapter arrives first.
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_call_start",
                ",\"call_id\":\"tc-1\",\"tool\":\"git\",\"arguments\":{\"action\":\"log\",\"n\":5}",
            ),
            &mut a,
            &mut p,
        );
        assert_eq!(a.tool_calls.len(), 1);
        assert_eq!(a.tool_call_id_index.get("tc-1"), Some(&0));
        // The admitted live wrapper carries the same canonical execution fact.
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_call",
                ",\"tool_call\":{\"id\":\"tc-1\",\"type\":\"function\",\"function\":{\"name\":\"git\",\"arguments\":\"{\\\"action\\\":\\\"log\\\",\\\"n\\\":5}\"}}",
            ),
            &mut a,
            &mut p,
        );
        // Must still be 1 entry, not 2
        assert_eq!(
            a.tool_calls.len(),
            1,
            "tool_call should merge, not duplicate"
        );
        assert_eq!(a.tool_calls[0]["id"].as_str(), Some("tc-1"));
        assert_eq!(
            a.tool_calls[0]["function"]["arguments"].as_str(),
            Some("{\"action\":\"log\",\"n\":5}")
        );
        assert_eq!(a.tool_call_id_index.get("tc-1"), Some(&0));
    }

    /// tool_call with a new id (no prior tool_call_start) appends normally.
    #[test]
    fn tool_call_without_prior_start_appends() {
        let mut a = ChatTurnSseAccum::default();
        let mut p = vec![];
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_call",
                ",\"tool_call\":{\"id\":\"tc-new\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"{}\"}}",
            ),
            &mut a,
            &mut p,
        );
        assert_eq!(a.tool_calls.len(), 1);
        assert_eq!(a.tool_calls[0]["id"].as_str(), Some("tc-new"));
        assert_eq!(a.tool_call_id_index.get("tc-new"), Some(&0));
    }

    /// The Edge delivery path intentionally projects the canonical execution
    /// object into a flat public SSE card before emitting the matching
    /// `tool_request`.  The shared client adapter must consume that current
    /// wire shape without weakening the canonical execution boundary.
    #[test]
    fn edge_tool_call_projection_is_adapted_back_to_canonical_accum_shape() {
        let canonical = serde_json::json!({
            "id": "edge-call-1",
            "type": "function",
            "function": {
                "name": "bash",
                "arguments": "{\"command\":\"pwd\"}"
            }
        });
        let event = crate::stream_events::build_edge_tool_call_event(
            canonical.as_object().expect("canonical tool-call object"),
        );
        let block = format!(
            "data: {}\n\n",
            serde_json::to_string(&event).expect("serialize edge event")
        );

        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(&block, &mut a, &mut vec![]);

        assert_eq!(a.tool_calls, vec![canonical]);
        assert_eq!(a.tool_call_id_index.get("edge-call-1"), Some(&0));
        assert_eq!(a.error_kind, None);
        assert_eq!(a.error_message, None);
    }

    // ── Phase-R adversarial regression: usage nested fallback (Bug B) ──

    /// Regression: a provider that nests usage counters under
    /// `"usage": {...}` must still be decoded correctly. Before the fix,
    /// these counters silently zeroed out.
    #[test]
    fn usage_nested_fallback_captures_all_four_counters() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"usage\",\"usage\":{\"input_tokens\":101,\"output_tokens\":42,\"cached_input_tokens\":7,\"cache_creation_tokens\":13}}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(a.has_usage);
        assert_eq!(a.prompt_tokens, 101);
        assert_eq!(a.completion_tokens, 42);
        assert_eq!(a.cache_read_tokens, 7);
        assert_eq!(a.cache_creation_tokens, 13);
        assert!(
            a.error_message.is_none(),
            "no invalid-usage error for nested shape"
        );
    }

    /// Contract pin: when BOTH flat and nested are present, flat wins.
    #[test]
    fn usage_flat_wins_over_nested() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"usage\",\"input_tokens\":1,\"output_tokens\":2,\"cached_input_tokens\":3,\"cache_creation_tokens\":4,\"usage\":{\"input_tokens\":999,\"output_tokens\":999,\"cached_input_tokens\":999,\"cache_creation_tokens\":999}}\n\n",
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.prompt_tokens, 1);
        assert_eq!(a.completion_tokens, 2);
        assert_eq!(a.cache_read_tokens, 3);
        assert_eq!(a.cache_creation_tokens, 4);
    }

    /// Mixed shape: flat prompt/completion, nested cache_* still decoded.
    #[test]
    fn usage_mixed_flat_and_nested_per_field() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"usage\",\"input_tokens\":50,\"output_tokens\":10,\"usage\":{\"cached_input_tokens\":11,\"cache_creation_tokens\":22}}\n\n",
            &mut a,
            &mut vec![],
        );
        assert_eq!(a.prompt_tokens, 50);
        assert_eq!(a.completion_tokens, 10);
        assert_eq!(a.cache_read_tokens, 11);
        assert_eq!(a.cache_creation_tokens, 22);
    }

    // ── Phase-R adversarial regression: nested function.id (Bug C) ──

    #[test]
    fn live_tool_call_rejects_nested_function_id() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"tool_call\",\"tool_call\":{\"function\":{\"id\":\"real-id-42\",\"name\":\"bash\",\"arguments\":\"{}\"}}}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }

    #[test]
    fn live_tool_call_rejects_nested_function_call_id() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"tool_call\",\"tool_call\":{\"function\":{\"call_id\":\"real-call-7\",\"name\":\"bash\",\"arguments\":\"{}\"}}}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }

    #[test]
    fn live_tool_call_rejects_conflicting_nested_function_id() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"tool_call\",\"tool_call\":{\"id\":\"top-id\",\"type\":\"function\",\"function\":{\"id\":\"nested-id\",\"name\":\"bash\",\"arguments\":\"{}\"}}}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }

    #[test]
    fn live_tool_call_with_no_id_fails_closed() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"tool_call\",\"tool_call\":{\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"{}\"}}}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }

    // ── SSE dispatch contract pins ─────────────────────────────────────

    /// `[DONE]` is a terminal transport marker, not an ordinary ignored
    /// event. A malformed or malicious transport must not be able to append
    /// text or queue edge work after it has declared the stream complete.
    #[test]
    fn done_marker_stops_current_and_later_event_blocks() {
        let mut a = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let block =
            "data: [DONE]\n\ndata: {\"type\":\"text_delta\",\"content\":\"after-done\"}\n\n";
        dispatch_chat_turn_sse_event_block(block, &mut a, &mut pending);
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"tool_request\",\"request_id\":\"after-done\",\"tool\":\"bash\",\"args\":{}}\n\n",
            &mut a,
            &mut pending,
        );
        assert!(a.stream_complete);
        assert!(a.full_text.is_empty());
        assert!(pending.is_empty());
    }

    /// Contract pin: only the FIRST malformed JSON line sets
    /// `error_message`. Later malformed lines must NOT overwrite the
    /// earlier message — the consumer surfaces the first symptom.
    #[test]
    fn malformed_json_only_first_sets_error_message() {
        let mut a = ChatTurnSseAccum::default();
        let block = "data: {not json one}\ndata: {not json two}\n\n";
        dispatch_chat_turn_sse_event_block(block, &mut a, &mut vec![]);
        assert_eq!(
            a.error_message.as_deref(),
            Some("Error: invalid JSON in SSE data"),
            "first malformed line sets the canonical error"
        );
        // Now simulate a subsequent block with another malformed line and
        // verify the prior error_message is preserved (not overwritten).
        let before = a.error_message.clone();
        dispatch_chat_turn_sse_event_block("data: {still not}\n\n", &mut a, &mut vec![]);
        assert_eq!(a.error_message, before);
    }

    #[test]
    fn live_tool_call_flat_wrapper_fields_fail_closed() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"tool_call\",\"id\":\"classic-1\",\"function\":{\"name\":\"bash\",\"arguments\":\"{}\"}}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }

    #[test]
    fn live_tool_call_mixed_wrapper_and_canonical_payload_fails_closed() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"tool_call\",\"id\":\"legacy\",\"tool_call\":{\"id\":\"call-1\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"{}\"}}}\n\n",
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }

    #[test]
    fn durable_tool_call_start_with_partial_arguments_fails_closed() {
        let mut a = ChatTurnSseAccum::default();
        dispatch_chat_turn_sse_event_block(
            &sse(
                "tool_call_start",
                ",\"call_id\":\"call-1\",\"tool\":\"bash\",\"arguments\":\"{\\\"command\\\":\"",
            ),
            &mut a,
            &mut vec![],
        );
        assert!(a.tool_calls.is_empty());
        assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    }
}

#[cfg(test)]
mod context_manifest_trace_sse_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn context_meta_sse_parses_context_manifest_trace() {
        let mut accum = ChatTurnSseAccum {
            system_prompt_breakdown: Some(json!({"memory_admission_recorded": true})),
            ..Default::default()
        };
        let mut effects = Vec::new();
        let trace = json!({
            "source": "llm_context",
            "wire": {
                "message_count": 3,
                "total_cache_control_count": 2
            }
        });
        let block = format!(
            "data: {{\"type\":\"context_meta\",\"system_prompt_tokens\":42,\"context_manifest_trace\":{trace}}}\n\n"
        );

        dispatch_chat_turn_sse_event_block(&block, &mut accum, &mut effects);

        assert_eq!(accum.system_prompt_tokens, Some(42));
        assert!(accum.system_prompt_breakdown.is_none());
        assert_eq!(accum.context_manifest_trace, Some(trace));
    }

    #[test]
    fn prepared_wire_budget_clears_the_previous_physical_request_measurement() {
        let mut accum = ChatTurnSseAccum {
            current_request_input_tokens: Some(9_000),
            ..Default::default()
        };
        dispatch_chat_turn_sse_event_block(
            &format!(
                "data: {}\n\n",
                json!({
                    "type": "context_meta",
                    "context_manifest_trace": {
                        "wire": { "budget": {
                            "estimated_input_tokens": 2_000,
                            "effective_input_limit": 4_000
                        }}
                    }
                })
            ),
            &mut accum,
            &mut Vec::new(),
        );
        assert_eq!(accum.measured_request_input_tokens(), None);
    }

    #[test]
    fn terminal_seals_prompt_evidence_for_the_final_request() {
        let identity = json!({"request_id":"A","request_hash":"hash","round":1,"attempt":0});
        let window = json!({"used_tokens":100,"limit_tokens":500,"source":"provider_reported"});
        let prompt =
            json!({"memory_admission_recorded":true,"repository_memories":[{"memory_id":"first"}]});
        for (context, keep) in [
            (json!({"window":window,"request_identity":identity}), true),
            (
                json!({"window":window,"request_identity":{"request_id":"B","request_hash":"hash","round":2,"attempt":0}}),
                false,
            ),
            (json!({"window":window}), false),
            (Value::Null, false),
        ] {
            let mut accum = ChatTurnSseAccum {
                run_id: Some("run-1".into()),
                ..Default::default()
            };
            // A saturated progress lane can drop all metadata for B while
            // the reliable terminal still identifies the last request.
            for event in [
                json!({"type":"context_meta","context_manifest_trace":{"request_identity":identity},
                    "system_prompt_tokens":42,"system_prompt_breakdown":prompt}),
                json!({"type":"run_finished","run_id":"run-1","status":"completed","last_request_context":context}),
                // A late progress frame cannot override the terminal's decision.
                json!({"type":"context_meta","run_id":"run-1","system_prompt_tokens":99,
                    "system_prompt_breakdown":{"memory_admission_recorded":true,"repository_memories":[]}}),
            ] {
                dispatch_chat_turn_sse_event_block(
                    &format!("data: {event}\n\n"),
                    &mut accum,
                    &mut Vec::new(),
                );
            }
            assert!(accum.run_terminal.is_some());
            assert_eq!(
                accum.system_prompt_breakdown.as_ref(),
                keep.then_some(&prompt),
                "{context}"
            );
            assert_eq!(accum.system_prompt_tokens, keep.then_some(42));
        }
    }

    #[test]
    fn changed_request_manifest_invalidates_equal_total_from_an_older_cache_split() {
        let mut accum = ChatTurnSseAccum {
            run_id: Some("run-1".into()),
            current_request_input_tokens: Some(100),
            current_request_cache_read_tokens: Some(90),
            current_request_usage: Some(
                astra_turn_types::RequestTokenUsage::try_new(10, 90, 0, 2).unwrap(),
            ),
            context_manifest_trace: Some(json!({"request_identity":{"request_id":"previous"}})),
            ..Default::default()
        };
        let next = astra_turn_types::ModelRequestTraceIdentity {
            request_id: "next".into(),
            request_hash: "hash".into(),
            round: 2,
            attempt: 0,
            provider_response_id: None,
        };
        for event in [
            json!({"type":"context_meta","context_manifest_trace":{
                "wire":{"budget":{"estimated_input_tokens":99,"effective_input_limit":500}},
                "request_identity":next
            }}),
            json!({"type":"run_finished","run_id":"run-1","status":"completed","last_request_context":{
                "window":{"used_tokens":100,"limit_tokens":500,"source":"provider_reported"},
                "request_identity":next
            }}),
        ] {
            dispatch_chat_turn_sse_event_block(
                &format!("data: {event}\n\n"),
                &mut accum,
                &mut Vec::new(),
            );
        }
        assert_eq!(accum.measured_request_input_tokens(), Some(100));
        assert_eq!(accum.current_request_usage, None);
        assert_eq!(accum.current_request_cache_read_tokens, None);
    }

    #[test]
    fn context_meta_keeps_first_selection_separate_from_latest_tool_surface() {
        let mut accum = ChatTurnSseAccum::default();
        let mut effects = Vec::new();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"context_meta\",\"visible_tools\":[\"start_work\",\"agent\",\"agent\"],\"deferred_available\":7}\n\n",
            &mut accum,
            &mut effects,
        );
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"context_meta\",\"visible_tools\":[\"bash\"],\"deferred_available\":0}\n\n",
            &mut accum,
            &mut effects,
        );

        assert_eq!(
            accum.first_provider_visible_tools,
            Some(vec!["start_work".to_string(), "agent".to_string()])
        );
        let latest = accum.latest_provider_tools.unwrap();
        assert_eq!(latest.visible_tools, ["bash"]);
        assert_eq!(latest.deferred_available, Some(0));
    }

    #[test]
    fn context_meta_sse_deduplicates_compaction_snapshots_but_keeps_distinct_retries() {
        let mut accum = ChatTurnSseAccum::default();
        let mut effects = Vec::new();
        let initial = json!({
            "id": "initial",
            "kind": "wire_assembly",
            "tier": "compact_history",
            "messages_before": 18,
            "messages_after": 10,
            "tokens_before": 12_000,
            "tokens_after": 7_000,
            "tokens_saved": 5_000
        });
        let retry = json!({
            "id": "context_window_retry:2:1",
            "kind": "wire_context_retry",
            "tier": "aggressive_prune",
            "messages_before": 22,
            "messages_after": 8,
            "tokens_before": 16_000,
            "tokens_after": 6_000,
            "tokens_saved": 10_000
        });
        let inconsistent = json!({
            "id": "inconsistent",
            "kind": "wire_context_retry",
            "tier": "aggressive_prune",
            "messages_before": 8,
            "messages_after": 12,
            "tokens_before": 6_000,
            "tokens_after": 7_000,
            "tokens_saved": 99
        });

        for compactions in [
            json!([initial.clone()]),
            json!([initial.clone()]),
            json!([initial, retry.clone()]),
            json!([inconsistent]),
        ] {
            let block = format!(
                "data: {}\n\n",
                json!({"type": "context_meta", "compactions": compactions})
            );
            dispatch_chat_turn_sse_event_block(&block, &mut accum, &mut effects);
        }

        assert_eq!(accum.context_compactions.len(), 2);
        assert_eq!(accum.context_compactions[0].id, "initial");
        assert_eq!(accum.context_compactions[0].tokens_saved, 5_000);
        assert_eq!(
            accum.context_compactions[1],
            serde_json::from_value(retry).unwrap()
        );
    }

    #[test]
    fn server_compaction_frames_become_live_notices_for_the_root_run() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"run_started\",\"run_id\":\"root-run\"}\n\n",
            &mut accum,
            &mut pending,
        );
        let summary = json!({
            "kind": "pre_turn_summary",
            "compaction_id": "89f1ac13-fdc0-4b61-92b7-57f825ca3250",
            "layer_descriptions": ["llm_summary"],
            "max_tokens": 102_400,
            "messages_after": 38,
            "messages_removed": 32,
            "pressure": 0.756,
            "summary": "server display text is not rendered",
            "tokens_after": 47_625,
            "tokens_before": 77_447,
            "tokens_freed": 29_822
        });
        let live = json!({"type": "compaction", "run_id": "root-run", "data": summary.clone()});
        let mut replayed = summary.as_object().unwrap().clone();
        replayed.insert("type".into(), json!("compaction"));
        let warning = json!({"type": "compaction", "data": {
            "kind": "pressure_warning", "layer_descriptions": [], "max_tokens": 102_400,
            "messages_after": 64, "messages_removed": 0, "pressure": 0.69,
            "tokens_after": 71_313, "tokens_before": 71_313, "tokens_freed": 0
        }});

        let mut notices = Vec::new();
        // Replay of a live notice can add a journal index. Neither that nor
        // a pressure warning represents another history reduction.
        let mut replay = Value::Object(replayed);
        replay["index"] = json!(77);
        for (frame, expected_savings) in [(live, 29_822), (replay, 0), (warning, 0)] {
            let effects = dispatch_chat_turn_sse_event_block(
                &format!("data: {frame}\n\n"),
                &mut accum,
                &mut pending,
            );
            assert_eq!(
                accum.projected_compactions.take_tokens_freed(),
                expected_savings
            );
            notices.extend(effects.into_iter().filter_map(|effect| match effect {
                SseRenderEffect::Compaction(event) => Some(event),
                _ => None,
            }));
        }

        assert_eq!(notices.len(), 2);
        assert_eq!(notices[0].kind, CompactionKind::PreTurnSummary);
        assert_eq!(notices[0].tokens_after, 47_625);
        assert_eq!(
            notices[0].user_notice(),
            Some(
                "  ♻ pre_turn_summary: freed ~29822 tokens (77447→47625 of 102400), pressure 76% — rm 32 msgs\n    (llm_summary)"
            )
        );
        assert_eq!(notices[1].kind, CompactionKind::PressureWarning);
        assert!(
            notices[1]
                .user_notice()
                .unwrap()
                .contains("context pressure 69%")
        );
    }

    #[test]
    fn server_compaction_frames_without_a_user_notice_or_valid_fields_are_ignored() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"run_started\",\"run_id\":\"root-run\"}\n\n",
            &mut accum,
            &mut pending,
        );
        let valid = json!({
            "kind": "pre_turn_summary", "layer_descriptions": [], "max_tokens": 10_000,
            "messages_after": 4, "messages_removed": 6, "pressure": 0.8,
            "tokens_after": 3_000, "tokens_before": 8_000, "tokens_freed": 5_000
        });
        let mut wire = valid.clone();
        wire["kind"] = json!("wire_assembly");
        let mut unknown_kind = valid.clone();
        unknown_kind["kind"] = json!("not_a_kind");
        let mut freed_too_much = valid.clone();
        freed_too_much["tokens_freed"] = json!(9_000);
        let mut zero_limit = valid.clone();
        zero_limit["max_tokens"] = json!(0);
        let mut inconsistent = valid.clone();
        inconsistent["tokens_after"] = json!(99);
        let mut replayed = inconsistent.clone();
        replayed["type"] = json!("compaction");
        replayed["run_id"] = json!("root-run");
        let mut missing_limit = valid.clone();
        missing_limit.as_object_mut().unwrap().remove("max_tokens");

        let frames = [
            json!({"type": "compaction", "data": wire}),
            json!({"type": "compaction", "data": unknown_kind}),
            json!({"type": "compaction", "data": freed_too_much}),
            json!({"type": "compaction", "data": missing_limit}),
            json!({"type": "compaction", "data": zero_limit}),
            replayed,
            json!({"type": "compaction", "data": inconsistent}),
            json!({"type": "compaction", "run_id": "child-run", "data": valid}),
        ];
        for frame in frames {
            let effects = dispatch_chat_turn_sse_event_block(
                &format!("data: {frame}\n\n"),
                &mut accum,
                &mut pending,
            );
            assert!(
                !effects
                    .iter()
                    .any(|effect| matches!(effect, SseRenderEffect::Compaction(_))),
                "{frame}"
            );
        }
        assert!(accum.context_compactions.is_empty());
        assert_eq!(accum.projected_compactions.take_tokens_freed(), 0);
    }

    #[test]
    fn root_applied_guidance_is_retained_once_for_conversation_commit() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let stream = concat!(
            "data: {\"type\":\"run_started\",\"run_id\":\"root-run\"}\n\n",
            "data: {\"type\":\"user_intent_applied\",\"run_id\":\"root-run\",\"intent_id\":\"intent-1\",\"delivery\":\"guide_current_run\",\"status\":\"applied\",\"event_index\":7,\"content\":\"wait\"}\n\n",
            "data: {\"type\":\"user_intent_applied\",\"run_id\":\"root-run\",\"intent_id\":\"intent-1\",\"delivery\":\"guide_current_run\",\"status\":\"applied\",\"event_index\":7,\"content\":\"wait\"}\n\n",
            "data: {\"type\":\"user_intent_applied\",\"run_id\":\"child-run\",\"intent_id\":\"child-intent\",\"delivery\":\"guide_current_run\",\"status\":\"applied\",\"event_index\":9,\"content\":\"child\"}\n\n"
        );

        let mut effects = Vec::new();
        for block in ChatTurnSseFramer::new()
            .push_bytes(stream.as_bytes())
            .unwrap()
        {
            effects.extend(dispatch_chat_turn_sse_event_block(
                &block,
                &mut accum,
                &mut pending,
            ));
        }

        assert_eq!(
            accum.applied_user_intents,
            vec![StreamAppliedUserIntent {
                intent_id: "intent-1".into(),
                delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
                event_index: 7,
                content: "wait".into(),
            }]
        );
        assert!(accum.error_kind.is_none());
        assert_eq!(
            effects
                .iter()
                .filter(|effect| matches!(effect, SseRenderEffect::GuidanceDisposition { .. }))
                .count(),
            1,
            "a replay or a child must not cause a second live disposition"
        );
    }

    #[test]
    fn guidance_dispositions_require_bound_root_and_matching_status() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let applied = r#"data: {"type":"user_intent_applied","intent_id":"x","delivery":"guide_current_run","status":"applied","event_index":1,"content":"hi"}

"#;
        assert!(dispatch_chat_turn_sse_event_block(applied, &mut accum, &mut pending).is_empty());
        assert!(accum.applied_user_intents.is_empty());
        let returned = concat!(
            "data: {\"type\":\"run_started\",\"run_id\":\"root\"}\n\n",
            "data: {\"type\":\"user_intent_returned\",\"run_id\":\"root\",\"intent_id\":\"x\",\"delivery\":\"guide_current_run\",\"status\":\"returned\",\"event_index\":1,\"content\":\"hi\"}\n\n",
        );
        let effects = dispatch_chat_turn_sse_event_block(returned, &mut accum, &mut pending);
        assert!(
            matches!(effects.as_slice(), [SseRenderEffect::GuidanceDisposition { intent, status: astra_turn_types::UserIntentStatus::Returned }] if intent.intent_id == "x")
        );
        assert!(accum.applied_user_intents.is_empty());
        let malformed = "data: {\"type\":\"user_intent_applied\",\"run_id\":\"root\",\"intent_id\":\"x\",\"delivery\":\"guide_current_run\",\"status\":\"returned\",\"event_index\":1,\"content\":\"hi\"}\n\n";
        assert!(dispatch_chat_turn_sse_event_block(malformed, &mut accum, &mut pending).is_empty());
        assert!(accum.error_kind.is_some());
    }

    #[test]
    fn conflicting_applied_guidance_replay_fails_closed() {
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let stream = concat!(
            "data: {\"type\":\"run_started\",\"run_id\":\"root-run\"}\n\n",
            "data: {\"type\":\"user_intent_applied\",\"run_id\":\"root-run\",\"intent_id\":\"intent-1\",\"delivery\":\"guide_current_run\",\"status\":\"applied\",\"event_index\":7,\"content\":\"wait\"}\n\n",
            "data: {\"type\":\"user_intent_applied\",\"run_id\":\"root-run\",\"intent_id\":\"intent-1\",\"delivery\":\"guide_current_run\",\"status\":\"applied\",\"event_index\":8,\"content\":\"different\"}\n\n"
        );

        dispatch_chat_turn_sse_event_block(stream, &mut accum, &mut pending);

        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
    }
}
