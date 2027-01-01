//! Shared LLM context assembly entry points.
//!
//! This module is the runtime boundary for cache-sensitive prompt assembly.
//! Callers may collect context differently (CLI edge payloads, web-agent
//! server state, bridge requests), but once they have normalized inputs they
//! should route through this module instead of hand-assembling system prompts,
//! volatile preambles, provider cache placement, or tier-pruned tool schemas.

use std::collections::{BTreeMap, HashSet};

use astra_services::SessionArtifactStore;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use super::super::agentic::turn_intent::{
    MESSAGE_PREVIEW_MAX_CHARS, message_preview, previous_exchange,
};
use super::super::agentic_loop::host::AgenticLoopState;
use super::super::prompt_cache::PromptCacheConfig;

const ACTIVE_TURN_FRAME_INSTRUCTION: &str =
    "This frame identifies the latest human request and its immediately preceding exchange.";

/// Build the dynamic, typed anchor for one real human turn.
///
/// The full canonical transcript remains available to the model. This frame
/// only identifies the latest request and its immediately preceding exchange so an
/// elliptical follow-up does not accidentally promote an old topic. It lives
/// in the volatile lane; the stable focus policy remains the cacheable rule.
fn active_turn_frame_payload(messages: &[Value], user_content: &str) -> Option<Value> {
    let current_index = messages
        .iter()
        .rposition(astra_turn_types::is_human_user_message)?;
    let current_text =
        astra_turn_core::prompt_facing::extract_text_content(messages.get(current_index)?)?;
    // Only the latest canonical human message can own this frame. If the host
    // has not appended the current request yet, do not accidentally anchor an
    // older identical request.
    if current_text.trim() != user_content.trim() {
        return None;
    }

    let previous = previous_exchange(&messages[..current_index]);
    let prior_assistant = previous.assistant_text().map(message_preview);
    let (current_preview, current_truncated) = message_preview(&current_text);
    let mut payload = json!({
        "schema": "active_turn_frame.v1",
        "instruction": ACTIVE_TURN_FRAME_INSTRUCTION,
        "latest_user_message_preview": current_preview,
        "latest_user_message_truncated": current_truncated,
        "canonical_source": "conversation_history",
        "preview_limit_chars": MESSAGE_PREVIEW_MAX_CHARS,
    });
    if let Some(text) = previous.user {
        let (prior_user, truncated) = message_preview(&text);
        payload["immediate_prior_user_request_preview"] = Value::String(prior_user);
        payload["immediate_prior_user_request_truncated"] = Value::Bool(truncated);
    }
    if let Some((prior_assistant, truncated)) = prior_assistant {
        payload["immediate_prior_assistant_response_preview"] = Value::String(prior_assistant);
        payload["immediate_prior_assistant_response_truncated"] = Value::Bool(truncated);
    }
    Some(payload)
}

fn enqueue_active_turn_frame(state: &mut AgenticLoopState, user_content: &str) {
    // Round zero is the one provider boundary for a human turn. Internal
    // re-assemblies in that round replace the singleton with the same
    // canonical payload; later tool rounds must not create another frame.
    if state.current_round_index != 0 {
        return;
    }
    let Some(payload) = active_turn_frame_payload(&state.messages, user_content) else {
        return;
    };
    // Preserve the exact frame through context-memory reruns and bounded
    // history recomposition. Rebuilding from a shorter projection would make
    // the same human turn lose context or change its cache suffix.
    if state.volatile_pending.iter().any(|injection| {
        injection.kind == crate::turn::agentic_loop::host::VolatileKind::ActiveTurnFrame
    }) || state.messages.iter().enumerate().any(|(index, message)| {
        astra_turn_types::runtime_authority_kind(message) == Some("active_turn_frame")
            && astra_turn_types::append_only_runtime_authority_is_active(&state.messages, index)
    }) {
        return;
    }
    state.push_volatile_payload(
        crate::turn::agentic_loop::host::VolatileKind::ActiveTurnFrame,
        payload,
    );
}

pub(crate) fn cache_capability_from_model_metadata(
    value: Option<astra_services::PromptCacheCapabilityData>,
) -> Option<astra_turn_core::cache_placement::CacheCapability> {
    let value = value?;
    let protocol = match value.protocol {
        astra_services::PromptCacheProtocolData::MarkerExplicit => {
            astra_turn_core::cache_placement::CacheProtocol::MarkerExplicit
        }
        astra_services::PromptCacheProtocolData::BedrockCachePoint => {
            astra_turn_core::cache_placement::CacheProtocol::BedrockCachePoint
        }
        astra_services::PromptCacheProtocolData::OpenAiAutoPrefix => {
            astra_turn_core::cache_placement::CacheProtocol::OpenAiAutoPrefix
        }
        astra_services::PromptCacheProtocolData::StrictHistoryMatch => {
            astra_turn_core::cache_placement::CacheProtocol::StrictHistoryMatch
        }
        astra_services::PromptCacheProtocolData::None => {
            astra_turn_core::cache_placement::CacheProtocol::None
        }
    };
    let volatile_placement = match value.volatile_placement {
        astra_services::PromptCacheVolatilePlacementData::MarkerIsolated => {
            astra_turn_core::cache_placement::VolatilePlacement::MarkerIsolated
        }
        astra_services::PromptCacheVolatilePlacementData::TailSuffix => {
            astra_turn_core::cache_placement::VolatilePlacement::TailSuffix
        }
        astra_services::PromptCacheVolatilePlacementData::TailAfterUser => {
            astra_turn_core::cache_placement::VolatilePlacement::TailAfterUser
        }
        astra_services::PromptCacheVolatilePlacementData::AppendOnlyUserTail => {
            astra_turn_core::cache_placement::VolatilePlacement::AppendOnlyUserTail
        }
        astra_services::PromptCacheVolatilePlacementData::CurrentUserOnly => {
            astra_turn_core::cache_placement::VolatilePlacement::CurrentUserOnly
        }
        astra_services::PromptCacheVolatilePlacementData::Free => {
            astra_turn_core::cache_placement::VolatilePlacement::Free
        }
    };
    let volatile_delivery = match value.volatile_delivery {
        astra_services::PromptCacheVolatileDeliveryData::All => {
            astra_turn_core::cache_placement::VolatileDeliveryPolicy::All
        }
        astra_services::PromptCacheVolatileDeliveryData::RequiredOnly => {
            astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly
        }
    };
    let reuse_scope = value.reuse_scope.map(|scope| match scope {
        astra_services::PromptCacheReuseScopeData::ConversationTurns => {
            astra_turn_core::cache_placement::CacheReuseScope::ConversationTurns
        }
        astra_services::PromptCacheReuseScopeData::IntraTurnRounds => {
            astra_turn_core::cache_placement::CacheReuseScope::IntraTurnRounds
        }
    });
    Some(astra_turn_core::cache_placement::CacheCapability {
        protocol,
        volatile_placement,
        volatile_delivery,
        reuse_scope,
    })
}

fn estimate_json_tokens(value: &Value) -> u32 {
    estimate_json_tokens_u64(value).min(u32::MAX as u64) as u32
}

fn estimate_json_tokens_u64(value: &Value) -> u64 {
    match value {
        Value::Null => 1,
        Value::Bool(_) => 1,
        Value::Number(number) => u64::from(
            astra_turn_core::section_types::estimate_text_tokens(&number.to_string()).max(1),
        ),
        Value::String(text) => {
            u64::from(astra_turn_core::section_types::estimate_text_tokens(text).saturating_add(1))
        }
        Value::Array(items) => {
            let structural_tokens = 1_u64;
            items
                .iter()
                .map(estimate_json_tokens_u64)
                .fold(structural_tokens, u64::saturating_add)
        }
        Value::Object(map) => {
            let structural_tokens = 1_u64;
            map.iter()
                .map(|(key, value)| {
                    u64::from(
                        astra_turn_core::section_types::estimate_text_tokens(key).saturating_add(1),
                    )
                    .saturating_add(estimate_json_tokens_u64(value))
                })
                .fold(structural_tokens, u64::saturating_add)
        }
    }
}

fn resolve_pipeline_session_current_date(
    pipeline_session: Option<&astra_turn_core::pipeline_session::PipelineSession>,
    user_id: Option<&str>,
    session_id: &str,
) -> String {
    pipeline_session
        .map(|session| session.current_date().to_string())
        .unwrap_or_else(|| match user_id {
            Some(user_id) => {
                crate::turn::session_current_date::resolve_session_current_date_for_user(
                    user_id, session_id,
                )
            }
            None => crate::turn::session_current_date::resolve_session_current_date(session_id),
        })
}

/// Input for the shared context-pipeline assembly phase.
///
/// This is intentionally still close to the current server/web host state so
/// the first migration can preserve behavior. Follow-up adapters can build this
/// from CLI and web-agent source catalogs without changing the pipeline path.
pub(crate) struct LlmContextAssemblyInput<'a> {
    pub state: &'a mut AgenticLoopState,
    pub session_id: &'a str,
    pub tool_surface: ToolSurfacePlan<'a>,
    pub runtime_signals: RuntimeSignals<'a>,
    pub cache_cfg: &'a PromptCacheConfig,
    pub provider: &'a str,
    pub model_name: &'a str,
    pub context_window: Option<u32>,
    pub max_completion_tokens: Option<u32>,
    pub cache_capability: Option<astra_turn_core::cache_placement::CacheCapability>,
    pub responses_reasoning_history: Option<astra_core::model_wire::responses::ReasoningHistory>,
    pub planning_messages: Option<&'a [Value]>,
    pub user_content: &'a str,
    pub query_source: &'a str,
}

/// Normalized tool visibility for one LLM call.
///
/// CLI and web/server can populate this from different catalogs, selectors, or
/// executors. The shared assembler only sees the selected visible schemas.
pub(crate) struct ToolSurfacePlan<'a> {
    pub visible_tools: &'a [Value],
    pub always_load_tools: &'a [Value],
    pub dynamic_tools: &'a [Value],
    pub required_tools: &'a [Value],
    pub deferred_tools_block: &'a str,
    pub restricted_tools: &'a HashSet<String>,
}

impl<'a> ToolSurfacePlan<'a> {
    pub(crate) fn from_visible_tools(
        visible_tools: &'a [Value],
        restricted_tools: &'a HashSet<String>,
    ) -> Self {
        Self {
            visible_tools,
            always_load_tools: visible_tools,
            dynamic_tools: &[],
            required_tools: &[],
            deferred_tools_block: "",
            restricted_tools,
        }
    }

    fn effective_tools(&self) -> Vec<Value> {
        let tools = effective_tool_schemas(
            self.visible_tools,
            self.always_load_tools,
            self.dynamic_tools,
            self.required_tools,
        );
        filter_restricted_tool_schemas(tools, self.restricted_tools)
    }

    pub(crate) fn with_deferred_tools_block(mut self, block: &'a str) -> Self {
        self.deferred_tools_block = block;
        self
    }

    pub(crate) fn with_required_tools(mut self, tools: &'a [Value]) -> Self {
        self.required_tools = tools;
        self
    }
}

/// Normalized runtime prompt signals for one LLM call.
///
/// This keeps host-specific source collection outside the shared assembler.
pub(crate) struct RuntimeSignals<'a> {
    pub edge_profile: &'a Map<String, Value>,
    request_history: Option<Vec<Value>>,
    pub plan_resume_hint: Option<String>,
    pub extra_stable_sections: &'a [crate::prompts::PromptSection],
    pub extra_volatile_sections: &'a [crate::prompts::PromptSection],
    pub memory_entries: &'a [astra_turn_core::context_sources::MemoryEntry],
    pub memory_provider_source: Option<&'a str>,
}

impl<'a> RuntimeSignals<'a> {
    pub(crate) fn new(
        edge_profile: &'a Map<String, Value>,
        plan_resume_hint: Option<String>,
    ) -> Self {
        Self {
            edge_profile,
            request_history: None,
            plan_resume_hint,
            extra_stable_sections: &[],
            extra_volatile_sections: &[],
            memory_entries: &[],
            memory_provider_source: None,
        }
    }

    pub(crate) fn with_request_history(mut self, history: Option<Vec<Value>>) -> Self {
        self.request_history = history;
        self
    }

    pub(crate) fn with_extra_sections(
        mut self,
        stable: &'a [crate::prompts::PromptSection],
        volatile: &'a [crate::prompts::PromptSection],
    ) -> Self {
        self.extra_stable_sections = stable;
        self.extra_volatile_sections = volatile;
        self
    }

    pub(crate) fn with_memory_entries(
        mut self,
        memory_entries: &'a [astra_turn_core::context_sources::MemoryEntry],
    ) -> Self {
        self.memory_entries = memory_entries;
        self
    }

    pub(crate) fn with_memory_provider_source(mut self, source: Option<&'a str>) -> Self {
        self.memory_provider_source = source;
        self
    }
}

/// Output of the shared context-pipeline assembly phase.
///
/// The LLM caller should consume these fields directly. In particular,
/// `tool_schemas` is already pruned by the pipeline tier; downstream code may
/// add provider wire annotations, but must not re-derive the pruning decision.
pub(crate) struct LlmContextAssemblyOutput {
    pub system_messages: Vec<Value>,
    pub volatile_preamble: Vec<Value>,
    /// Conversation history after the pipeline's tier-aware optimization.
    ///
    /// Callers must feed this view into any later semantic compactor instead
    /// of restarting from the unoptimized session history.
    pub messages: Vec<Value>,
    pub system_plain: String,
    pub breakdown: astra_turn_core::context_assembly_trace::SystemPromptBreakdown,
    pub tier: astra_turn_core::compaction_types::CompactionTier,
    pub tool_schemas: Vec<Value>,
    /// Source-level text estimates from the final serialized pipeline output.
    /// This excludes later request-envelope assembly and provider usage.
    pub explain_analyze_context_assembly: Option<astra_turn_types::ExplainAnalyzeContextAssemblyV1>,
    pub manifest_trace: LlmContextManifestTrace,
}

const EXPLAIN_ANALYZE_CONTEXT_SOURCE_ORDER: [astra_turn_types::ExplainAnalyzeContextSourceKindV1;
    12] = [
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::Identity,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::SelfModel,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::ProjectContext,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::DeferredTools,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::AvailableSkills,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::Memory,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::WorkingMemory,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::History,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::Constraints,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::Skills,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::RuntimeIdentity,
    astra_turn_types::ExplainAnalyzeContextSourceKindV1::RuntimeVolatile,
];

fn explain_analyze_source_kind(
    kind: astra_turn_core::section_types::SectionKind,
) -> astra_turn_types::ExplainAnalyzeContextSourceKindV1 {
    use astra_turn_core::section_types::SectionKind;
    use astra_turn_types::ExplainAnalyzeContextSourceKindV1 as SourceKind;

    match kind {
        SectionKind::Identity => SourceKind::Identity,
        SectionKind::SelfModel => SourceKind::SelfModel,
        SectionKind::ProjectContext => SourceKind::ProjectContext,
        SectionKind::DeferredTools => SourceKind::DeferredTools,
        SectionKind::AvailableSkills => SourceKind::AvailableSkills,
        SectionKind::Memory => SourceKind::Memory,
        SectionKind::WorkingMemory => SourceKind::WorkingMemory,
        SectionKind::History => SourceKind::History,
        SectionKind::Constraints => SourceKind::Constraints,
        SectionKind::Skills => SourceKind::Skills,
        SectionKind::RuntimeIdentity => SourceKind::RuntimeIdentity,
        SectionKind::RuntimeVolatile => SourceKind::RuntimeVolatile,
    }
}

/// Aggregate only the final serializer's non-empty section blocks. Text stays
/// inside the runtime; the event receives bounded source names, counts, and
/// coarse token estimates only.
fn explain_analyze_context_assembly_metrics(
    blocks: &[astra_turn_core::context_serializer::SerializedSystemBlock],
) -> Option<astra_turn_types::ExplainAnalyzeContextAssemblyV1> {
    let mut sources = EXPLAIN_ANALYZE_CONTEXT_SOURCE_ORDER
        .iter()
        .copied()
        .map(|kind| astra_turn_types::ExplainAnalyzeContextSourceV1 {
            kind,
            section_count: 0,
            estimated_tokens: 0,
        })
        .collect::<Vec<_>>();

    for block in blocks {
        let source_kind = explain_analyze_source_kind(block.kind);
        let source = sources
            .iter_mut()
            .find(|source| source.kind == source_kind)?;
        source.section_count = source.section_count.checked_add(1)?;
        source.estimated_tokens = source.estimated_tokens.checked_add(u64::from(
            astra_turn_core::section_types::estimate_text_tokens(&block.text),
        ))?;
        if source.estimated_tokens > astra_turn_types::EXPLAIN_ANALYZE_MAX_SAFE_INTEGER {
            return None;
        }
    }

    let assembly = astra_turn_types::ExplainAnalyzeContextAssemblyV1 {
        basis: astra_turn_types::ExplainAnalyzeContextAssemblyBasisV1::RuntimeTextEstimate,
        sources: sources
            .into_iter()
            .filter(|source| source.section_count > 0)
            .collect(),
    };
    assembly.is_valid().then_some(assembly)
}

/// A compaction rerun is the authoritative final assembly even if it cannot
/// produce metrics. `None` for the outer option means there was no rerun.
pub(crate) fn final_explain_analyze_context_assembly(
    initial: Option<astra_turn_types::ExplainAnalyzeContextAssemblyV1>,
    rerun: Option<Option<astra_turn_types::ExplainAnalyzeContextAssemblyV1>>,
) -> Option<astra_turn_types::ExplainAnalyzeContextAssemblyV1> {
    rerun.unwrap_or(initial)
}

#[derive(Clone, Debug)]
pub(crate) struct LlmContextManifestTrace {
    pub source: &'static str,
    pub provider: String,
    pub model_name: String,
    pub model_context_window_tokens: u32,
    pub context_window_policy: crate::prompts::ContextWindowPolicy,
    pub compaction_tier: String,
    pub system_prompt_tokens: u32,
    pub stable_system_message_count: usize,
    /// Tokens in the runtime preamble that was selected for this provider
    /// request.  The stable system lane and this lane are tracked separately
    /// because only the former is part of the reusable cache prefix.
    pub volatile_preamble_tokens: u32,
    pub volatile_preamble_count: usize,
    pub tool_schema_count: usize,
    pub runtime_manifest: Option<Value>,
}

impl LlmContextManifestTrace {
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "source": self.source,
            "provider": self.provider.clone(),
            "model_name": self.model_name.clone(),
            "model_context_window_tokens": self.model_context_window_tokens,
            "context_window_policy": self.context_window_policy,
            "compaction_tier": self.compaction_tier.clone(),
            "system_prompt_tokens": self.system_prompt_tokens,
            "stable_system_message_count": self.stable_system_message_count,
            "volatile_preamble_tokens": self.volatile_preamble_tokens,
            "volatile_preamble_count": self.volatile_preamble_count,
            "tool_schema_count": self.tool_schema_count,
            "runtime_manifest": self.runtime_manifest.clone(),
        })
    }
}

/// Attach every observed physical request, its exact serialized
/// provider-body composition, and its complete terminal when present.
///
/// Each physical attempt is observed from the same immutable bytes used by its
/// HTTP body. The complete array preserves the in-process observations; `request_identity` is only
/// a latest-attempt projection for the existing turn-trace summary.
pub(crate) fn augment_manifest_trace_with_provider_attempts(
    trace: &mut Value,
    attempts: &[crate::turn::llm::client::ProviderAttemptObservation],
    round: u32,
) {
    let Some(latest) = attempts.last() else {
        return;
    };
    let Some(trace) = trace.as_object_mut() else {
        return;
    };
    let latest_response_id = latest
        .terminal
        .as_ref()
        .and_then(|terminal| terminal.provider_response_id.as_deref());
    trace.insert(
        "request_identity".to_string(),
        json!({
            "request_id": latest.request.request_id,
            "request_hash": latest.request.request_hash,
            "round": round,
            "attempt": latest.request.attempt,
            "provider_response_id": latest_response_id,
        }),
    );
    trace.insert(
        "provider_request_attempts".to_string(),
        Value::Array(
            attempts
                .iter()
                .map(|attempt| {
                    let request = &attempt.request;
                    let terminal = attempt.terminal.as_ref();
                    json!({
                        "authority": "exact_serialized_provider_body_v1",
                        "transport_stage": if attempt.dispatch_started {
                            "dispatch_started"
                        } else {
                            "prepared_and_admitted"
                        },
                        "request_id": request.request_id,
                        "request_hash": request.request_hash,
                        "round": round,
                        "attempt": request.attempt,
                        "protocol": request.protocol.as_str(),
                        "provider_response_id": terminal
                            .and_then(|terminal| terminal.provider_response_id.as_deref()),
                        "terminal_status": terminal.map(|terminal| terminal.status.as_str()),
                        "usage_status": terminal.map(|terminal| terminal.usage_status.as_str()),
                        "usage": terminal.map(|terminal| json!({
                            "input": terminal.usage.input,
                            "output_tokens": terminal.usage.output_tokens,
                        })),
                        "error_kind": terminal
                            .and_then(|terminal| terminal.error_kind.as_deref()),
                        "error_message": terminal
                            .and_then(|terminal| terminal.error_message.as_deref()),
                        "serialized_bytes": request.provider_wire_bytes,
                        "composition_bytes": {
                            "system": request.composition.system_bytes,
                            "conversation": request.composition.conversation_bytes,
                            "tool_schema": request.composition.tool_schema_bytes,
                            "provider_envelope": request.composition.provider_envelope_bytes,
                            "total": request.composition.total_bytes(),
                        },
                        "composition_items": {
                            "system": request.composition.system_items,
                            "conversation": request.composition.conversation_items,
                            "tool_schema": request.composition.tool_schema_items,
                        },
                        "provider_final_fingerprints": {
                            "message_sequence_sha256": request.fingerprints.message_sequence_sha256,
                            "system_sequence_sha256": request.fingerprints.system_sequence_sha256,
                            "cache_key_system_sha256": request.fingerprints.cache_key_system_sha256,
                            "conversation_sequence_sha256": request.fingerprints.conversation_sequence_sha256,
                            "tool_schema_sequence_sha256": request.fingerprints.tool_schema_sequence_sha256,
                            "cache_key_tool_schema_sequence_sha256": request.fingerprints.cache_key_tool_schema_sequence_sha256,
                            "cache_capability": request.fingerprints.cache_capability,
                        },
                    })
                })
                .collect(),
        ),
    );
}

/// Match the same last physical request used for usage accounting. Never
/// substitute an earlier dispatch or the planned pre-client projection.
pub(crate) fn dispatched_prompt_cache_identity(
    trace: &Value,
) -> Option<astra_turn_types::PromptCacheIdentityV1> {
    use astra_turn_core::cache_placement::{CacheCapability, CacheProtocol};
    let attempt = trace.get("provider_request_attempts")?.as_array()?.last()?;
    if attempt["authority"] != "exact_serialized_provider_body_v1"
        || attempt["transport_stage"] != "dispatch_started"
    {
        return None;
    }
    let hashes = &attempt["provider_final_fingerprints"];
    let capability: CacheCapability =
        serde_json::from_value(hashes["cache_capability"].clone()).ok()?;
    let layout = match capability.protocol {
        CacheProtocol::MarkerExplicit | CacheProtocol::BedrockCachePoint => {
            "explicit-breakpoints-v1"
        }
        CacheProtocol::OpenAiAutoPrefix | CacheProtocol::StrictHistoryMatch => "provider-prefix-v1",
        CacheProtocol::None => return None,
    };
    astra_turn_types::PromptCacheIdentityV1::from_hashes(
        format!("sha256:{}", hashes["cache_key_system_sha256"].as_str()?),
        format!(
            "sha256:{}",
            hashes["cache_key_tool_schema_sequence_sha256"].as_str()?
        ),
        layout,
    )
    .ok()
}

pub(crate) fn clear_manifest_provider_request(trace: &mut Value) {
    let Some(trace) = trace.as_object_mut() else {
        return;
    };
    trace.remove("request_identity");
    trace.remove("provider_request_attempts");
}

fn runtime_manifest_with_memory_context(
    mut manifest: Option<Value>,
    provider_source: Option<&str>,
    prompt_entry_count: usize,
) -> Option<Value> {
    if provider_source.is_none() && prompt_entry_count == 0 {
        return manifest;
    }
    let root = manifest.get_or_insert_with(|| json!({}));
    if !root.is_object() {
        *root = json!({});
    }
    root["memory_context"] = json!({
        "provider_source": provider_source,
        "prompt_entry_count": prompt_entry_count,
        "delivery": "typed_runtime_dynamic",
    });
    manifest
}

#[cfg(test)]
pub(crate) fn context_meta_event(
    breakdown: &astra_turn_core::context_assembly_trace::SystemPromptBreakdown,
    context_manifest_trace: Option<&Value>,
) -> Value {
    context_meta_event_with_compactions(breakdown, context_manifest_trace, &[])
}

pub(crate) fn context_meta_event_with_compactions(
    breakdown: &astra_turn_core::context_assembly_trace::SystemPromptBreakdown,
    context_manifest_trace: Option<&Value>,
    compactions: &[astra_turn_core::chat_turn_sse_dispatch::ContextCompactionObservation],
) -> Value {
    let mut event = json!({
        "type": "context_meta",
        "system_prompt_tokens": breakdown.total_tokens,
        "system_prompt_breakdown": breakdown,
    });
    if let Some(trace) = context_manifest_trace {
        astra_core::history_work::record_serialized_value(
            astra_core::history_work::HistoryWorkSite::LlmWireTraceClone,
            trace,
        );
        event["context_manifest_trace"] = trace.clone();
    }
    if !compactions.is_empty() {
        event["compactions"] = json!(compactions);
    }
    event
}

pub(crate) fn context_meta_event_with_tool_surface(
    breakdown: &astra_turn_core::context_assembly_trace::SystemPromptBreakdown,
    context_manifest_trace: Option<&Value>,
    compactions: &[astra_turn_core::chat_turn_sse_dispatch::ContextCompactionObservation],
    visible_tools: &[Value],
    deferred_available: usize,
) -> Value {
    let mut event =
        context_meta_event_with_compactions(breakdown, context_manifest_trace, compactions);
    let mut names = visible_tools
        .iter()
        .filter_map(tool_name)
        .map(str::to_string)
        .collect::<Vec<_>>();
    let mut seen = HashSet::new();
    names.retain(|name| seen.insert(name.clone()));
    event["visible_tools"] = json!(names);
    event["deferred_available"] = json!(deferred_available);
    event["visible_tool_actions"] = json!(visible_tool_action_surface(visible_tools));
    event
}

/// Return the action union from the exact schemas sent to the provider.
/// Names alone are insufficient for audit: a tool can remain visible while a
/// hard authority projection removes its `start`/`write` branch. Keep this
/// projection deterministic and bounded so it can be persisted alongside the
/// round without retaining the full (potentially sensitive) schemas.
pub(crate) fn visible_tool_action_surface(
    visible_tools: &[Value],
) -> BTreeMap<String, Vec<String>> {
    visible_tools
        .iter()
        .filter_map(|schema| {
            let name = tool_name(schema)?;
            let mut actions = schema
                .pointer("/function/parameters/properties/action/enum")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<Vec<_>>();
            for branch in schema
                .pointer("/function/parameters/oneOf")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                if let Some(action) = branch
                    .pointer("/properties/action/const")
                    .and_then(Value::as_str)
                {
                    actions.push(action.to_string());
                }
                actions.extend(
                    branch
                        .pointer("/properties/action/enum")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_string),
                );
            }
            actions.sort();
            actions.dedup();
            (!actions.is_empty()).then(|| (name.to_string(), actions))
        })
        .collect::<BTreeMap<_, _>>()
}

fn cache_control_count(value: &Value) -> usize {
    match value {
        Value::Object(map) => {
            usize::from(map.contains_key("cache_control"))
                + map.values().map(cache_control_count).sum::<usize>()
        }
        Value::Array(values) => values.iter().map(cache_control_count).sum(),
        _ => 0,
    }
}

fn canonical_wire_value(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(canonical_wire_value).collect()),
        Value::Object(map) => {
            let sorted = map
                .iter()
                .map(|(key, value)| (key.clone(), canonical_wire_value(value)))
                .collect::<BTreeMap<_, _>>();
            Value::Object(sorted.into_iter().collect())
        }
        other => other.clone(),
    }
}

fn canonical_wire_sha256(value: &Value) -> String {
    let canonical = canonical_wire_value(value);
    let bytes =
        serde_json::to_vec(&canonical).expect("serde_json::Value serialization is infallible");
    if astra_core::history_work::instrumentation_enabled() {
        let bytes_len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        astra_core::history_work::record_bytes(
            astra_core::history_work::HistoryWorkSite::LlmWireTraceClone,
            bytes_len,
        );
        astra_core::history_work::record_bytes(
            astra_core::history_work::HistoryWorkSite::LlmWireTraceHash,
            bytes_len,
        );
    }
    let digest = Sha256::digest(bytes);
    format!("sha256:{digest:x}")
}

fn message_role(message: &Value) -> String {
    message
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string()
}

fn tool_name(schema: &Value) -> Option<&str> {
    schema
        .get("function")
        .and_then(|function| function.get("name"))
        .and_then(Value::as_str)
}

fn push_unique_tool(out: &mut Vec<Value>, seen: &mut HashSet<String>, schema: &Value) {
    let Some(name) = tool_name(schema) else {
        out.push(schema.clone());
        return;
    };
    if seen.insert(name.to_string()) {
        out.push(schema.clone());
    }
}

fn effective_tool_schemas(
    visible_tools: &[Value],
    always_load_tools: &[Value],
    dynamic_tools: &[Value],
    required_tools: &[Value],
) -> Vec<Value> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for schema in always_load_tools {
        push_unique_tool(&mut out, &mut seen, schema);
    }
    for schema in required_tools {
        push_unique_tool(&mut out, &mut seen, schema);
    }
    for schema in dynamic_tools {
        push_unique_tool(&mut out, &mut seen, schema);
    }
    for schema in visible_tools {
        push_unique_tool(&mut out, &mut seen, schema);
    }
    out
}

fn filter_restricted_tool_schemas(
    schemas: Vec<Value>,
    restricted_tools: &HashSet<String>,
) -> Vec<Value> {
    if restricted_tools.is_empty() {
        return schemas;
    }
    schemas
        .into_iter()
        .filter(|schema| {
            tool_name(schema)
                .map(|name| !restricted_tools.contains(name))
                .unwrap_or(true)
        })
        .collect()
}

/// Input for the final wire-message stitching phase.
pub(crate) struct LlmWireAssemblyInput<'a> {
    pub artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute,
    pub system_messages: Vec<Value>,
    pub volatile_preamble: Vec<Value>,
    pub compacted_messages: Vec<Value>,
    pub state: &'a mut AgenticLoopState,
    pub thinking: &'a astra_turn_core::thinking_config::ThinkingConfig,
    pub session_id: &'a str,
    pub provider: &'a str,
    pub model_name: &'a str,
    pub cache_capability: Option<astra_turn_core::cache_placement::CacheCapability>,
    pub cache_cfg: &'a PromptCacheConfig,
}

pub(crate) fn assemble_context_pipeline(
    input: LlmContextAssemblyInput<'_>,
) -> Result<LlmContextAssemblyOutput, astra_core::ClassifiedError> {
    use crate::turn::context_pipeline_adapter::{
        build_external_sources, build_session_context, build_turn_state,
    };
    use astra_turn_core::cache_placement::{CacheCapability, VolatilePlacement};
    use astra_turn_core::context_sources::AgentContext;
    use astra_turn_core::pipeline_session::AdaptiveTurnInput;
    use astra_turn_core::section_types::CacheScope;

    let state = input.state;
    let effective_tools = input.tool_surface.effective_tools();
    let _tool_surface_metadata = (
        input.tool_surface.always_load_tools.len(),
        input.tool_surface.dynamic_tools.len(),
        input.tool_surface.required_tools.len(),
        input.tool_surface.restricted_tools.len(),
    );
    let tool_names_owned: Vec<String> = effective_tools
        .iter()
        .filter_map(|t| {
            t.get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .collect();
    let tool_names: Vec<&str> = tool_names_owned.iter().map(String::as_str).collect();
    let cache_cap =
        CacheCapability::from_explicit_or_provider(input.cache_capability, input.provider);
    if state.pipeline_session.is_none() {
        return Err(astra_core::ClassifiedError::new(
            astra_core::ErrorKind::InvalidRequest,
            format!(
                "pipeline_session missing during context assembly for session {}",
                input.session_id
            ),
        ));
    }

    if input.runtime_signals.request_history.is_none() {
        enqueue_active_turn_frame(state, input.user_content);
    }

    let mut external = build_external_sources(
        input.runtime_signals.edge_profile,
        state,
        &tool_names,
        input.runtime_signals.plan_resume_hint.as_deref(),
        Some(cache_cap),
    );
    external
        .memory_entries
        .extend(input.runtime_signals.memory_entries.iter().cloned());
    external
        .extra_stable_sections
        .extend(input.runtime_signals.extra_stable_sections.iter().cloned());
    external.extra_dynamic_sections.extend(
        input
            .runtime_signals
            .extra_volatile_sections
            .iter()
            .cloned(),
    );
    if tool_names.contains(&"memory")
        && let Some(selection) =
            astra_tools::memoria::MemoriaToolGateway::latest_selection_context(input.session_id)
    {
        external
            .extra_dynamic_sections
            .push(crate::prompts::PromptSection::dynamic(
                selection,
                crate::prompts::PromptTokenBucket::Environment,
            ));
    }
    external
        .extra_dynamic_sections
        .push(crate::turn::prompt_cache::model_identity_prompt_section(
            input.model_name,
        ));
    let required_runtime_texts = astra_turn_core::chat_turn_edge_profile::edge_profile_texts(
        input.runtime_signals.edge_profile,
        astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS,
    );
    let runtime_volatile_injections =
        astra_turn_core::chat_turn_edge_profile::edge_profile_runtime_volatile_injections(
            input.runtime_signals.edge_profile,
        );
    let mut turn_state = build_turn_state(
        state,
        input.user_content,
        input.runtime_signals.request_history,
    );
    if input.responses_reasoning_history
        == Some(astra_core::model_wire::responses::ReasoningHistory::CurrentTurn)
    {
        // This is the disposable context view. Preserve canonical messages
        // and their hashes while excluding reasoning the route will not send.
        crate::turn::llm::private_continuation::discard_completed_turn_reasoning(
            &mut turn_state.messages,
        );
    }
    let rehomed_append_only_authority = if matches!(
        cache_cap.volatile_placement,
        VolatilePlacement::AppendOnlyUserTail
    ) {
        Vec::new()
    } else {
        crate::turn::wire_assembly::rehome_append_only_runtime_authority(&mut turn_state.messages)
            .map_err(|error| {
            astra_core::ClassifiedError::new(
                astra_core::ErrorKind::ContractViolation,
                error.to_string(),
            )
        })?
    };
    // `AgenticLoopState::max_turn_input_tokens` is an input-budget/wind-down
    // cap, and `0` is its legacy "unlimited" sentinel. The pipeline's
    // `SessionContext::model_limit` is different: it must be the concrete
    // model context window used for section budgeting and pressure planning.
    let window_policy = crate::prompts::budget_for_model_with_metadata_and_threshold(
        Some(input.model_name),
        input.context_window,
        input.max_completion_tokens,
        state.pre_turn_compaction_trigger(),
    )
    .window_policy();
    let model_context_limit =
        u64::try_from(window_policy.usable_input_limit_tokens).unwrap_or(u64::MAX);
    let session_current_date = resolve_pipeline_session_current_date(
        state.pipeline_session.as_ref(),
        state.owner_user_id.as_deref(),
        input.session_id,
    );
    let mut session_ctx = build_session_context(
        input.session_id,
        state.current_run_id.as_deref(),
        input.model_name,
        model_context_limit,
        input.runtime_signals.edge_profile,
        input.provider,
        state.project_context.as_deref(),
        Some(cache_cap),
        &session_current_date,
        state.owner_user_id.as_deref(),
    );
    session_ctx.pre_reserved_output_tokens =
        u32::try_from(window_policy.reserved_output_tokens).unwrap_or(u32::MAX);
    if !input.tool_surface.deferred_tools_block.is_empty() {
        session_ctx.deferred_tools_block = input.tool_surface.deferred_tools_block.to_string();
    }
    // Prompt overrides are stable within one pipeline session, but a newly
    // created/restored session must observe the current override files. Cache
    // the compiled sections on PipelineSession rather than for the process.
    let statics = state
        .pipeline_session
        .as_mut()
        .expect("pipeline_session checked before context assembly")
        .static_sections_or_init(crate::prompts::build_pipeline_static_sections);
    let agent = AgentContext {
        tool_schemas: effective_tools,
        ..Default::default()
    };

    let adaptive = AdaptiveTurnInput {
        planning_messages: input.planning_messages,
        statics: &statics,
        agent: &agent,
        session: &session_ctx,
        turn: &turn_state,
        external: &external,
        model_id: input.model_name,
        query_source: input.query_source,
    };

    let pipeline_result = {
        let pipeline_sess = state
            .pipeline_session
            .as_mut()
            .expect("pipeline_session checked before context assembly");
        if let Some(session_id) = state.current_session_id.as_deref()
            && let Ok(session_dir) = match state.owner_user_id.as_deref() {
                Some(user_id) => astra_services::OwnerScope::user(user_id).and_then(|owner| {
                    astra_services::local_session_artifact_store()
                        .session_dir_for_owner(&owner, session_id)
                }),
                None => astra_services::local_session_artifact_store().session_dir(session_id),
            }
        {
            pipeline_sess.set_prompt_cache_diff_dir(session_dir.join("prompt-cache-diffs"));
        }
        pipeline_sess.run_turn_adaptive_with_history_owner(
            adaptive,
            astra_turn_core::context_pipeline::HistoryOptimizationOwner::
                DownstreamSemanticCompactor,
        )
    };

    let mut pipeline_output = match pipeline_result {
        Ok(out) => out,
        Err(abort) => {
            record_pipeline_abort(state, &abort);
            return Err(classify_pipeline_abort(abort));
        }
    };
    // Adaptive optimization may remove optional schemas, but an explicitly
    // required request/delegation capability is part of the executable wire
    // contract. Restore only those already admitted and restriction-filtered
    // schemas after optimization; this cannot widen authority and keeps a
    // narrow child from losing its sole useful tool.
    let mut optimized_tool_names = pipeline_output
        .optimized
        .tool_schemas
        .iter()
        .filter_map(tool_name)
        .map(str::to_string)
        .collect::<HashSet<_>>();
    for schema in input.tool_surface.required_tools {
        let Some(name) = tool_name(schema) else {
            continue;
        };
        if optimized_tool_names.insert(name.to_string()) {
            pipeline_output.optimized.tool_schemas.push(schema.clone());
        }
    }

    let plain = astra_turn_core::context_serializer::flatten_serialized_system_blocks(
        &pipeline_output.serialized,
    );
    let explain_analyze_context_assembly =
        explain_analyze_context_assembly_metrics(&pipeline_output.serialized.system_blocks);
    let system_prompt_override = input
        .runtime_signals
        .edge_profile
        .get("system_prompt_override")
        .and_then(Value::as_str)
        .is_some_and(|text| !text.trim().is_empty());
    let mut breakdown = astra_turn_core::context_assembly_trace::SystemPromptBreakdown {
        total_tokens: 0,
        memory_admission_recorded: true,
        context_signals: astra_turn_core::context_assembly_trace::PromptContextSignals {
            system_prompt_override,
            ..Default::default()
        },
        ..Default::default()
    };

    let round_within_turn = state.current_round_index;
    let inject_volatile = cache_cap.should_inject_volatile_on_round(round_within_turn);
    if inject_volatile {
        breakdown.repository_memories = pipeline_output.memory_injections;
    }
    let prompt_memory_count = breakdown.repository_memories.len();

    // System blocks are independent sections. Preserve stable bytes and
    // cache markers while keeping adjacent runtime sections on separate lines.
    let blocks = &pipeline_output.serialized.system_blocks;
    let stable = blocks
        .iter()
        .filter(|block| block.scope != CacheScope::None);
    let stable_content = match cache_cap.volatile_placement {
        VolatilePlacement::MarkerIsolated => Value::Array(
            stable
                .map(|block| {
                    let mut v = json!({"type": "text", "text": block.text});
                    if input.cache_cfg.should_annotate()
                        && let Some(ref cc) = block.cache_control
                    {
                        v["cache_control"] = cc.clone();
                    }
                    v
                })
                .collect(),
        ),
        _ => Value::String(stable.map(|block| block.text.as_str()).collect()),
    };
    let mut system_messages = vec![json!({"role": "system", "content": stable_content})];
    let mut volatile_text = String::new();
    let mut memory_context = None;
    if inject_volatile {
        for block in blocks
            .iter()
            .filter(|block| block.scope == CacheScope::None && !block.text.is_empty())
        {
            if block.kind == astra_turn_core::section_types::SectionKind::Memory {
                memory_context = crate::turn::wire_assembly::memory_context_message(&block.text);
                continue;
            }
            if !volatile_text.is_empty()
                && !volatile_text.ends_with('\n')
                && !block.text.starts_with('\n')
            {
                volatile_text.push('\n');
            }
            volatile_text.push_str(&block.text);
        }
    }
    let mut volatile_preamble = if volatile_text.is_empty() {
        Vec::new()
    } else if cache_cap.volatile_placement == VolatilePlacement::CurrentUserOnly {
        vec![json!({
            "role": "user",
            "content": crate::turn::wire_assembly::system_reminder_wrapped_text(&volatile_text),
        })]
    } else {
        crate::turn::wire_assembly::runtime_system_context_message(&volatile_text, false)
            .into_iter()
            .collect()
    };
    if matches!(
        cache_cap.volatile_placement,
        VolatilePlacement::AppendOnlyUserTail
    ) {
        crate::turn::wire_assembly::ensure_append_only_runtime_authority_policy(
            &mut system_messages,
        );
    }
    use astra_turn_core::chat_turn_edge_profile::VolatileDeliveryClass;
    // Keep advisory provenance until wire placement. Folding it into the
    // generic volatile text would make every hint invalidate the Git snapshot.
    if inject_volatile {
        volatile_preamble.extend(
            runtime_volatile_injections
                .iter()
                .filter(|item| item.delivery_class == VolatileDeliveryClass::AdvisoryEvidence)
                .filter_map(crate::turn::wire_assembly::runtime_volatile_preamble_message),
        );
    }
    volatile_preamble.extend(memory_context);
    volatile_preamble.splice(0..0, rehomed_append_only_authority);
    volatile_preamble.extend(
        crate::turn::wire_assembly::required_runtime_preamble_message(
            &required_runtime_texts.join("\n\n"),
            crate::turn::wire_assembly::RuntimeAuthorityKind::EdgeRequiredContext,
            astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
        ),
    );
    for injection in runtime_volatile_injections.iter().filter(|injection| {
        matches!(
            injection.delivery_class,
            VolatileDeliveryClass::RequiredContext | VolatileDeliveryClass::DecisionFeedback
        )
    }) {
        volatile_preamble.extend(
            crate::turn::wire_assembly::runtime_volatile_preamble_messages(injection).map_err(
                |error| {
                    astra_core::ClassifiedError::new(
                        astra_core::ErrorKind::ContractViolation,
                        error.to_string(),
                    )
                },
            )?,
        );
    }
    let stable_system_message_count = system_messages.len();
    let volatile_preamble_count = volatile_preamble.len();
    let system_prompt_tokens = system_messages
        .iter()
        .map(estimate_json_tokens)
        .fold(0_u32, u32::saturating_add);
    let volatile_preamble_tokens = volatile_preamble
        .iter()
        .map(estimate_json_tokens)
        .fold(0_u32, u32::saturating_add);
    breakdown.total_tokens = system_prompt_tokens;
    let tool_schema_count = pipeline_output.optimized.tool_schemas.len();
    let tier = pipeline_output.plan.compact_tier;
    let compaction_tier = format!("{:?}", tier);
    let model_context_window_tokens =
        u32::try_from(window_policy.raw_context_window_tokens).unwrap_or(u32::MAX);

    Ok(LlmContextAssemblyOutput {
        system_messages,
        volatile_preamble,
        messages: pipeline_output.optimized.messages,
        system_plain: plain,
        breakdown,
        tier,
        tool_schemas: pipeline_output.optimized.tool_schemas,
        explain_analyze_context_assembly,
        manifest_trace: LlmContextManifestTrace {
            source: "llm_context",
            provider: input.provider.to_string(),
            model_name: input.model_name.to_string(),
            model_context_window_tokens,
            context_window_policy: window_policy,
            compaction_tier,
            system_prompt_tokens,
            stable_system_message_count,
            volatile_preamble_tokens,
            volatile_preamble_count,
            tool_schema_count,
            runtime_manifest: runtime_manifest_with_memory_context(
                state.runtime_manifest.clone(),
                input.runtime_signals.memory_provider_source,
                prompt_memory_count,
            ),
        },
    })
}

fn record_pipeline_abort(
    state: &mut AgenticLoopState,
    abort: &astra_turn_core::context_pipeline::PipelineAbort,
) {
    let turn = state.current_session_turn_number();
    let alert = astra_turn_core::trace_alert::TraceAlert {
        severity: astra_turn_core::trace_alert::AlertSeverity::Error,
        rule: "system_prompt_abort".into(),
        message: abort.to_string(),
        turn,
    };
    if let Some(ref mut buf) = state.turn_event_buffer {
        let alert_evt = astra_turn_core::pipeline_journal::PipelineJournalEvent::from_alert(&alert);
        if let Ok(payload) = serde_json::to_value(&alert_evt) {
            buf.record(
                astra_services::session_journal::JournalEvent::pipeline_alert(
                    state.current_session_id.as_deref(),
                    turn,
                    payload,
                )
                .with_producer_scope(state.current_run_id.as_deref()),
            );
        }
    }
    astra_core::agent_warn!(
        "pipeline",
        "pipeline aborted during system-message build: {abort}"
    );
}

fn classify_pipeline_abort(
    abort: astra_turn_core::context_pipeline::PipelineAbort,
) -> astra_core::ClassifiedError {
    let message = abort.to_string();
    let kind = match abort {
        astra_turn_core::context_pipeline::PipelineAbort::InvalidModelLimit { .. } => {
            astra_core::ErrorKind::InvalidRequest
        }
    };
    astra_core::ClassifiedError::new(kind, message)
}

/// Assemble final wire-ready LLM messages from the shared pipeline output and
/// runtime state.
///
/// This centralizes state-derived post-compaction attachments so CLI and web
/// paths can share the same message ordering and cache-sensitive volatile
/// placement instead of each host rebuilding this logic.  The caller must
/// explicitly mark a real history rewrite; ordinary provider rounds must not
/// replay skill bodies that are already carried by canonical history.
#[cfg(test)]
pub(crate) fn assemble_wire_messages(
    mut input: LlmWireAssemblyInput<'_>,
) -> Result<Vec<Value>, astra_core::ClassifiedError> {
    let drained = lease_wire_runtime_context(input.state)?;
    let protocol = astra_core::model_wire::llm_provider_protocol(input.provider);
    let assembly = match assemble_wire_messages_with_drained(&mut input, &drained, protocol) {
        Ok(assembly) => assembly,
        Err(error) => {
            // A failed pure assembly did not consume the authority. Release
            // the lease so the exact typed context is projected on retry.
            // The caller owns no partial append-only history at this point.
            input.state.restore_volatile_attempt_lease();
            return Err(error);
        }
    };
    if let Err(error) = input
        .state
        .extend_append_only_runtime_messages(assembly.new_append_only_runtime_messages)
    {
        input.state.restore_volatile_attempt_lease();
        return Err(error);
    }
    Ok(assembly.messages)
}

/// Lease the runtime authority used by one provider request.  Keeping the
/// lease separate from pure assembly lets a host reassemble a final wire
/// payload after a bounded history trim without consuming or duplicating the
/// same volatile facts.
pub(crate) fn lease_wire_runtime_context(
    state: &mut AgenticLoopState,
) -> Result<Vec<crate::turn::agentic_loop::host::VolatileInjection>, astra_core::ClassifiedError> {
    // Exact user content stays in canonical history. The bounded focus policy
    // is appended once by the shared wire assembler to the stable system lane;
    // do not enqueue a second per-turn copy in the volatile lane. A real
    // compaction boundary changes history, not this invariant policy.
    state.lease_volatile_pending()
}

/// Assemble from an already leased runtime lane without mutating canonical
/// state.  The returned append-only frames are committed only after the host
/// has chosen the final provider wire projection.
pub(crate) fn assemble_wire_messages_with_drained(
    input: &mut LlmWireAssemblyInput<'_>,
    drained: &[crate::turn::agentic_loop::host::VolatileInjection],
    protocol: astra_core::model_wire::LlmProviderProtocol,
) -> Result<crate::turn::wire_assembly::LlmMessageAssembly, astra_core::ClassifiedError> {
    // This is a disposable request view. Keep the first complete immutable
    // result and compact only later identical observations, leaving canonical
    // history and previously sent result bodies intact.
    crate::turn::cloud::compaction::compact_duplicate_outputs_for_request(
        &mut input.compacted_messages,
    );
    crate::turn::wire_assembly::project_artifact_recovery_guidance(
        &mut input.volatile_preamble,
        &input.compacted_messages,
        input.artifact_recovery_route,
    );
    crate::server::context_history_artifact::project_history_refs(
        &mut input.compacted_messages,
        &input.state.messages,
    );
    let mut skills: Vec<_> = input.state.skills.execution.invoked.values().collect();
    skills.sort_by(|left, right| {
        right
            .invoked_at_turn
            .cmp(&left.invoked_at_turn)
            .then_with(|| left.name.cmp(&right.name))
    });
    let invoked_skills = skills
        .into_iter()
        .map(|skill| crate::turn::wire_assembly::InvokedSkillRef {
            name: skill.name.as_str(),
            content: skill.content.as_str(),
        })
        .collect();
    let active_guidance = if input.state.user_intents.applied_user_intents().is_empty() {
        None
    } else {
        input
            .state
            .current_run_id
            .as_deref()
            .map(|run_id| crate::turn::wire_assembly::ActiveGuidance { run_id, protocol })
    };
    let attachments = crate::turn::wire_assembly::PostCompactAttachments {
        invoked_skills,
        active_guidance,
    };

    let assembly =
        match crate::turn::wire_assembly::assemble_llm_messages_with_cache_capability_output(
            std::mem::take(&mut input.system_messages),
            std::mem::take(&mut input.volatile_preamble),
            drained.to_vec(),
            std::mem::take(&mut input.compacted_messages),
            &attachments,
            input.session_id,
            input.provider,
            input.model_name,
            input.thinking,
            input.cache_capability,
            input.cache_cfg,
        ) {
            Ok(assembly) => assembly,
            Err(error) => {
                input.state.restore_volatile_attempt_lease();
                return Err(astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::ContractViolation,
                    error.to_string(),
                ));
            }
        };
    Ok(assembly)
}

/// Apply provider-specific cache annotations to the final visible tool schemas.
pub(crate) fn annotate_tool_schemas_for_cache(
    tool_schemas: &mut [Value],
    cache_cfg: &PromptCacheConfig,
    always_load_names: &std::collections::HashSet<String>,
) {
    canonicalize_tool_schemas_for_wire(tool_schemas);
    stabilize_tool_schema_wire_order(tool_schemas, always_load_names);
    crate::turn::prompt_cache::annotate_tool_schemas_for_caching_with_always_load(
        tool_schemas,
        cache_cfg,
        always_load_names,
    );
    canonicalize_tool_schemas_for_wire(tool_schemas);
}

fn stabilize_tool_schema_wire_order(
    tool_schemas: &mut [Value],
    always_load_names: &std::collections::HashSet<String>,
) {
    tool_schemas.sort_by(|left, right| {
        let left_name = tool_name(left);
        let right_name = tool_name(right);
        let left_bucket = tool_schema_wire_bucket(left_name, always_load_names);
        let right_bucket = tool_schema_wire_bucket(right_name, always_load_names);
        left_bucket
            .cmp(&right_bucket)
            .then_with(|| left_name.unwrap_or("").cmp(right_name.unwrap_or("")))
            .then_with(|| {
                serialized_tool_schema_wire_sort_key(left)
                    .cmp(&serialized_tool_schema_wire_sort_key(right))
            })
    });
}

fn serialized_tool_schema_wire_sort_key(schema: &Value) -> String {
    let site = astra_core::history_work::HistoryWorkSite::ToolSchemaWireSortSerialization;
    match serde_json::to_string(schema) {
        Ok(serialized) => {
            if astra_core::history_work::instrumentation_enabled() {
                astra_core::history_work::record_bytes(
                    site,
                    serialized.len().try_into().unwrap_or(u64::MAX),
                );
            }
            serialized
        }
        Err(error) => {
            astra_core::history_work::record_serialization_failure(site, &error);
            String::new()
        }
    }
}

fn tool_schema_wire_bucket(
    name: Option<&str>,
    always_load_names: &std::collections::HashSet<String>,
) -> u8 {
    match name {
        Some(name) if always_load_names.contains(name) => 0,
        Some(_) => 1,
        None => 2,
    }
}

fn canonicalize_tool_schemas_for_wire(tool_schemas: &mut [Value]) {
    for schema in tool_schemas {
        canonicalize_json_for_wire(schema);
    }
}

fn canonicalize_json_for_wire(value: &mut Value) {
    match value {
        Value::Array(items) => {
            for item in items {
                canonicalize_json_for_wire(item);
            }
        }
        Value::Object(map) => {
            let mut entries: Vec<(String, Value)> = std::mem::take(map).into_iter().collect();
            entries.sort_by(|(left_key, _), (right_key, _)| left_key.cmp(right_key));

            let mut canonical = Map::new();
            for (key, mut value) in entries {
                canonicalize_json_for_wire(&mut value);
                canonical.insert(key, value);
            }
            *map = canonical;
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

pub(crate) fn stabilize_tool_schemas_for_cache(
    current_tool_schemas: &[Value],
    previous_tool_schemas: &[Value],
    visible_tool_schemas: &[Value],
    cache_capability: astra_turn_core::cache_placement::CacheCapability,
    round_in_turn: u32,
) -> Vec<Value> {
    if round_in_turn == 0
        || previous_tool_schemas.is_empty()
        || matches!(
            cache_capability.protocol,
            astra_turn_core::cache_placement::CacheProtocol::None
        )
    {
        astra_core::history_work::record_serialized_value(
            astra_core::history_work::HistoryWorkSite::ToolSchemaCacheStabilizationClone,
            current_tool_schemas,
        );
        return current_tool_schemas.to_vec();
    }

    let visible_names: HashSet<&str> = visible_tool_schemas.iter().filter_map(tool_name).collect();
    let current_by_name = current_tool_schemas
        .iter()
        .filter_map(|schema| tool_name(schema).map(|name| (name, schema)))
        .collect::<BTreeMap<_, _>>();
    let mut stabilized = Vec::new();
    let mut seen = HashSet::new();

    // Previous declarations contribute ordering only. Their JSON schema is
    // not authority: a same-named tool may have lost an action or parameter
    // branch since the preceding request. Reusing the old value would put a
    // forbidden action back on the provider wire merely to preserve cache
    // bytes, while the terminal admission gate correctly rejects it. Keep the
    // stable name order but always publish the current authoritative schema.
    for previous_schema in previous_tool_schemas {
        let Some(name) = tool_name(previous_schema) else {
            continue;
        };
        if visible_names.contains(name)
            && let Some(current_schema) = current_by_name.get(name)
        {
            push_unique_tool(&mut stabilized, &mut seen, current_schema);
        }
    }
    for schema in current_tool_schemas {
        push_unique_tool(&mut stabilized, &mut seen, schema);
    }

    if stabilized.is_empty() {
        astra_core::history_work::record_serialized_value(
            astra_core::history_work::HistoryWorkSite::ToolSchemaCacheStabilizationClone,
            current_tool_schemas,
        );
        current_tool_schemas.to_vec()
    } else {
        astra_core::history_work::record_serialized_value(
            astra_core::history_work::HistoryWorkSite::ToolSchemaCacheStabilizationClone,
            &stabilized,
        );
        stabilized
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WireTraceDetail {
    MetricsOnly,
    Debug,
}

#[cfg(test)]
fn augment_manifest_trace_with_wire(trace: &mut Value, messages: &[Value], tool_schemas: &[Value]) {
    augment_manifest_trace_with_wire_detail(trace, messages, tool_schemas, WireTraceDetail::Debug);
}

/// Add final pre-provider request facts without making production
/// observability another history-sized payload.
///
/// The metrics path walks the already-materialized message slice once for
/// low-cardinality counts and hashes only the stable system/tool prefix.
/// Per-message hashes and whole-request canonical clones are debug capture:
/// they are useful diagnostically, but scale with the complete session and
/// must not be paid on every request in a long-running production session.
pub(crate) fn augment_manifest_trace_with_wire_detail(
    trace: &mut Value,
    messages: &[Value],
    tool_schemas: &[Value],
    detail: WireTraceDetail,
) {
    augment_manifest_trace_with_wire_detail_from_identity(
        trace,
        messages,
        tool_schemas,
        messages,
        detail,
    );
}

/// Add final provider-request facts while using the typed pre-provider
/// projection to identify the cacheable system prefix.
///
/// The runtime assembles volatile system messages with internal provenance
/// markers, then the provider projector removes those markers. On an
/// auto-prefix provider the first request can therefore be laid out as
/// `[stable system, runtime system, user]`, while a later tool round is
/// `[stable system, assistant, tool, runtime system, user]`. The final
/// provider projection is intentionally marker-free, so looking only at it
/// makes the first runtime message look stable and reports a false cache
/// epoch change. `identity_messages` is the immediately preceding typed
/// projection and is used only for the stable-system hash; all counts,
/// fingerprints, and debug payloads continue to describe `messages`, the
/// final pre-client provider projection.
pub(crate) fn augment_manifest_trace_with_wire_detail_from_identity(
    trace: &mut Value,
    messages: &[Value],
    tool_schemas: &[Value],
    identity_messages: &[Value],
    detail: WireTraceDetail,
) {
    let message_cache_control_count = messages.iter().map(cache_control_count).sum::<usize>();
    let tool_cache_control_count = tool_schemas.iter().map(cache_control_count).sum::<usize>();
    let mut message_role_counts = BTreeMap::<String, usize>::new();
    let mut conversation_role_counts = BTreeMap::<String, usize>::new();
    let mut conversation_message_count = 0_usize;
    let mut system_messages = Vec::new();
    let mut leading_system_messages = Vec::new();
    let mut leading_system_prefix_open = true;
    for message in messages {
        let role = message_role(message);
        *message_role_counts.entry(role.clone()).or_default() += 1;
        if role == "system" {
            // The complete system-message sequence is debug-only. Metrics
            // needs role/cardinality facts and the bounded stable-prefix
            // hash, not a second history-sized allocation of system content.
            if detail == WireTraceDetail::Debug {
                system_messages.push(message.clone());
            }
        } else {
            conversation_message_count = conversation_message_count.saturating_add(1);
            *conversation_role_counts.entry(role).or_default() += 1;
        }
    }
    // Runtime-owned system messages are deliberately inserted at the
    // current-turn boundary after conversation history. They are not part of
    // the provider's stable system prefix. Use the typed pre-provider view so
    // the marker is still available even though the final provider
    // projection strips it. Stop at the first runtime-owned message (or any
    // non-system message); static system blocks before it remain cache
    // identity.
    for message in identity_messages {
        let role = message_role(message);
        if role == "system"
            && leading_system_prefix_open
            && !crate::turn::wire_assembly::is_runtime_system_context(message)
        {
            leading_system_messages.push(message.clone());
        } else {
            leading_system_prefix_open = false;
        }
    }
    if detail == WireTraceDetail::Debug {
        astra_core::history_work::record_serialized_value(
            astra_core::history_work::HistoryWorkSite::LlmWireTraceClone,
            &system_messages,
        );
    }
    let stable_system_prefix = stable_cache_prefix(&leading_system_messages);
    let stable_tool_prefix = stable_cache_prefix(tool_schemas);
    // This is an estimate of the provider-visible reusable prefix only. Keep
    // it separate from provider-reported cache reads: a provider may cache a
    // longer conversation prefix, and a short stable prefix can legitimately
    // have a lower share when dynamic history is large. Computing this from
    // the already-isolated stable slices keeps metrics mode O(prefix), not
    // another history-sized traversal.
    let estimated_stable_system_tokens = stable_system_prefix
        .iter()
        .map(estimate_json_tokens)
        .map(u64::from)
        .sum::<u64>();
    let estimated_tool_schema_tokens = stable_tool_prefix
        .iter()
        .map(estimate_json_tokens)
        .map(u64::from)
        .sum::<u64>();
    let estimated_cache_eligible_tokens =
        estimated_stable_system_tokens.saturating_add(estimated_tool_schema_tokens);
    let cache_layout = if message_cache_control_count + tool_cache_control_count > 0 {
        "explicit-breakpoints-v1"
    } else {
        "provider-prefix-v1"
    };
    let prompt_cache_identity = astra_turn_types::PromptCacheIdentityV1::from_prefixes(
        stable_system_prefix,
        stable_tool_prefix,
        cache_layout,
    )
    .expect("wire prompt cache identity inputs are bounded constants and JSON");

    if let Some(trace_obj) = trace.as_object_mut() {
        let mut wire = serde_json::json!({
            "projection_authority": "planned_pre_client_projection_v1",
            "trace_detail": match detail {
                WireTraceDetail::MetricsOnly => "metrics_only",
                WireTraceDetail::Debug => "debug",
            },
            "message_count": messages.len(),
            "leading_system_message_count": leading_system_messages.len(),
            "tool_schema_count": tool_schemas.len(),
            "message_role_counts": message_role_counts,
            "message_cache_control_count": message_cache_control_count,
            "tool_cache_control_count": tool_cache_control_count,
            "total_cache_control_count": message_cache_control_count + tool_cache_control_count,
            "conversation_projection": {
                "message_count": conversation_message_count,
                "role_counts": conversation_role_counts,
            },
            "cache_estimate": {
                "stable_system_tokens": estimated_stable_system_tokens,
                "tool_schema_tokens": estimated_tool_schema_tokens,
                "eligible_tokens": estimated_cache_eligible_tokens,
                "basis": "provider_visible_stable_prefix_only",
            },
            "fingerprint": {
                "prompt_cache_identity": prompt_cache_identity,
            },
        });
        if detail == WireTraceDetail::Debug {
            let message_roles: Vec<String> = messages.iter().map(message_role).collect();
            let conversation_messages: Vec<Value> = messages
                .iter()
                .filter(|message| message_role(message) != "system")
                .cloned()
                .collect();
            let conversation_roles: Vec<String> =
                conversation_messages.iter().map(message_role).collect();
            let message_hashes: Vec<Value> = messages
                .iter()
                .enumerate()
                .map(|(index, message)| {
                    json!({
                        "index": index,
                        "role": message_role(message),
                        "sha256": canonical_wire_sha256(message),
                    })
                })
                .collect();
            let estimated_message_tokens: u64 = messages
                .iter()
                .map(estimate_json_tokens)
                .map(u64::from)
                .sum();
            let estimated_conversation_tokens: u64 = conversation_messages
                .iter()
                .map(estimate_json_tokens)
                .map(u64::from)
                .sum();
            astra_core::history_work::record_serialized_value(
                astra_core::history_work::HistoryWorkSite::LlmWireTraceClone,
                messages,
            );
            astra_core::history_work::record_serialized_value(
                astra_core::history_work::HistoryWorkSite::LlmWireTraceClone,
                &conversation_messages,
            );
            astra_core::history_work::record_serialized_value(
                astra_core::history_work::HistoryWorkSite::LlmWireTraceClone,
                tool_schemas,
            );
            wire["message_roles"] = json!(message_roles);
            wire["estimated_message_tokens"] = json!(estimated_message_tokens);
            wire["conversation_projection"]["message_roles"] = json!(conversation_roles);
            wire["conversation_projection"]["estimated_tokens"] =
                json!(estimated_conversation_tokens);
            wire["fingerprint"]["message_sequence_sha256"] =
                json!(canonical_wire_sha256(&Value::Array(messages.to_vec())));
            wire["fingerprint"]["system_message_sequence_sha256"] = json!(canonical_wire_sha256(
                &Value::Array(system_messages.clone())
            ));
            wire["fingerprint"]["conversation_message_sequence_sha256"] =
                json!(canonical_wire_sha256(&Value::Array(conversation_messages)));
            wire["fingerprint"]["tool_schema_sequence_sha256"] =
                json!(canonical_wire_sha256(&Value::Array(tool_schemas.to_vec())));
            wire["fingerprint"]["system_and_tools_sha256"] = json!(canonical_wire_sha256(&json!({
                "system_messages": system_messages,
                "tool_schemas": tool_schemas,
            })));
            wire["fingerprint"]["message_hashes"] = json!(message_hashes);
        }
        trace_obj.insert("wire".to_string(), wire);
    }
}

fn stable_cache_prefix(values: &[Value]) -> &[Value] {
    let prefix = match values
        .iter()
        .rposition(|value| cache_control_count(value) > 0)
    {
        Some(last_marker) => &values[..=last_marker],
        None => values,
    };
    astra_core::history_work::record_serialized_value(
        astra_core::history_work::HistoryWorkSite::LlmWireTraceClone,
        prefix,
    );
    prefix
}

#[cfg(test)]
mod context_cache_contract_tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashSet;

    fn tool(name: &str) -> Value {
        json!({
            "type": "function",
            "function": {
                "name": name,
                "description": format!("tool {name}"),
                "parameters": {"type": "object", "properties": {}}
            }
        })
    }

    fn tool_names(tools: &[Value]) -> Vec<String> {
        tools
            .iter()
            .filter_map(|tool| tool_name(tool).map(str::to_string))
            .collect()
    }

    fn explain_context_block(
        kind: astra_turn_core::section_types::SectionKind,
        text: &str,
    ) -> astra_turn_core::context_serializer::SerializedSystemBlock {
        astra_turn_core::context_serializer::SerializedSystemBlock {
            kind,
            scope: astra_turn_core::section_types::CacheScope::Global,
            text: text.to_string(),
            cache_control: None,
        }
    }

    #[test]
    fn explain_context_assembly_aggregates_only_bounded_source_costs() {
        let private_identity = "private prompt text that must never leave the runtime";
        let private_memory = "private retrieved memory that is not a protocol field";
        let blocks = [
            explain_context_block(
                astra_turn_core::section_types::SectionKind::Identity,
                private_identity,
            ),
            explain_context_block(
                astra_turn_core::section_types::SectionKind::Identity,
                "additional identity rules",
            ),
            explain_context_block(
                astra_turn_core::section_types::SectionKind::Memory,
                private_memory,
            ),
        ];

        let assembly = explain_analyze_context_assembly_metrics(&blocks).expect("metrics");
        let identity = assembly
            .sources
            .iter()
            .find(|source| {
                source.kind == astra_turn_types::ExplainAnalyzeContextSourceKindV1::Identity
            })
            .expect("identity source");
        let memory = assembly
            .sources
            .iter()
            .find(|source| {
                source.kind == astra_turn_types::ExplainAnalyzeContextSourceKindV1::Memory
            })
            .expect("memory source");
        assert_eq!(identity.section_count, 2);
        assert_eq!(memory.section_count, 1);
        assert!(identity.estimated_tokens > 0);
        assert!(memory.estimated_tokens > 0);

        let encoded = serde_json::to_string(&assembly).expect("wire metrics");
        assert!(encoded.contains("runtime_text_estimate"));
        assert!(encoded.contains("identity"));
        assert!(encoded.contains("memory"));
        assert!(!encoded.contains(private_identity));
        assert!(!encoded.contains(private_memory));
    }

    #[test]
    fn compaction_rerun_metrics_replace_sources_removed_from_final_assembly() {
        let initial = explain_analyze_context_assembly_metrics(&[
            explain_context_block(
                astra_turn_core::section_types::SectionKind::Identity,
                "identity",
            ),
            explain_context_block(
                astra_turn_core::section_types::SectionKind::Memory,
                "removed retrieval",
            ),
        ])
        .expect("initial metrics");
        let rerun = explain_analyze_context_assembly_metrics(&[explain_context_block(
            astra_turn_core::section_types::SectionKind::Identity,
            "identity",
        )])
        .expect("rerun metrics");

        let final_assembly =
            final_explain_analyze_context_assembly(Some(initial), Some(Some(rerun)))
                .expect("final assembly");
        assert!(final_assembly.sources.iter().all(|source| {
            source.kind != astra_turn_types::ExplainAnalyzeContextSourceKindV1::Memory
        }));

        assert!(
            final_explain_analyze_context_assembly(Some(final_assembly), Some(None)).is_none(),
            "an unmeasurable rerun must not fall back to stale pre-rerun costs"
        );
    }

    #[test]
    fn explain_context_source_mapping_covers_every_pipeline_section_kind() {
        let mapped = astra_turn_core::section_types::SectionKind::all_planned()
            .iter()
            .copied()
            .map(explain_analyze_source_kind)
            .collect::<HashSet<_>>();
        assert_eq!(
            mapped.len(),
            astra_turn_core::section_types::SectionKind::all_planned().len()
        );
        assert_eq!(
            mapped,
            EXPLAIN_ANALYZE_CONTEXT_SOURCE_ORDER.into_iter().collect()
        );
    }

    #[test]
    fn estimate_json_tokens_does_not_discount_dense_unicode_text() {
        let message = json!({
            "role": "user",
            "content": "你好世界🚀🔥💻"
        });

        let estimate = estimate_json_tokens(&message);
        let content_floor = astra_turn_core::section_types::estimate_text_tokens("你好世界🚀🔥💻");

        assert!(
            estimate >= content_floor,
            "json estimate must preserve the shared text-token floor: estimate={estimate}, floor={content_floor}"
        );
    }

    #[test]
    fn pipeline_abort_journal_event_uses_session_turn() {
        let mut state = crate::turn::agentic_loop::host::tests::make_state();
        state.current_session_id = Some("session-1".to_string());
        state.current_run_id = Some("run-1".to_string());
        state.session_turn = 9;
        state.llm_rounds_completed = 1;
        state.turn_event_buffer = Some(
            astra_services::session_journal::TurnEventBuffer::begin_turn(
                state.current_session_id.as_deref(),
                state.session_turn,
            ),
        );

        record_pipeline_abort(
            &mut state,
            &astra_turn_core::context_pipeline::PipelineAbort::InvalidModelLimit { model_limit: 0 },
        );

        let mut buffer = state
            .turn_event_buffer
            .take()
            .expect("pipeline abort should be buffered");
        let events = buffer.drain();
        let alert_event = events
            .iter()
            .find(|event| {
                event.event_type == astra_services::session_journal::JournalEventType::PipelineAlert
            })
            .expect("pipeline alert event");
        assert_eq!(alert_event.turn, Some(9));
        assert_eq!(
            alert_event
                .producer_scope
                .as_ref()
                .map(|scope| scope.run_id.as_str()),
            Some("run-1")
        );
        assert_eq!(
            alert_event
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("turn"))
                .and_then(|turn| turn.as_u64()),
            Some(9)
        );
    }

    fn message_text(message: &Value) -> String {
        match message.get("content") {
            Some(Value::String(text)) => text.clone(),
            Some(Value::Array(blocks)) => blocks
                .iter()
                .filter_map(|block| block.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n"),
            _ => String::new(),
        }
    }

    /// Defaults only: every test still invokes the production assembler with
    /// its real typed tool surface, runtime signals, and session state.
    fn context_contract_input<'a>(
        state: &'a mut AgenticLoopState,
        tool_surface: ToolSurfacePlan<'a>,
        runtime_signals: RuntimeSignals<'a>,
        cache_cfg: &'a PromptCacheConfig,
    ) -> LlmContextAssemblyInput<'a> {
        LlmContextAssemblyInput {
            planning_messages: None,
            state,
            session_id: "sid-context-contract",
            tool_surface,
            runtime_signals,
            cache_cfg,
            provider: "openai",
            model_name: "gpt-4o",
            context_window: Some(200_000),
            max_completion_tokens: None,
            cache_capability: None,
            responses_reasoning_history: None,
            user_content: "continue the task",
            query_source: "test",
        }
    }

    #[test]
    fn ordinary_run_provenance_does_not_add_wire_history() {
        use crate::turn::agentic_loop::host::make_test_loop_state;
        use astra_turn_core::cache_placement::{CacheCapability, VolatilePlacement};
        use astra_turn_types::mark_run_user_input;

        let history = (0..1_000)
            .flat_map(|turn| {
                [
                    json!({"role":"user", "content":format!("Question {turn}")}),
                    json!({"role":"assistant", "content":format!("Answer {turn}")}),
                ]
            })
            .chain([json!({"role":"user", "content":"Current question"})])
            .collect::<Vec<_>>();
        let mut marked = history.clone();
        for (turn, pair) in marked.chunks_mut(2).enumerate() {
            mark_run_user_input(&mut pair[0], &format!("{turn:064x}"), true);
        }
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let cache_cfg = PromptCacheConfig::latch("openai");
        for placement in [
            VolatilePlacement::TailSuffix,
            VolatilePlacement::AppendOnlyUserTail,
        ] {
            let assemble = |messages: &[Value]| {
                let mut state = make_test_loop_state();
                state.messages = messages.to_vec();
                assemble_wire_messages(LlmWireAssemblyInput {
                    artifact_recovery_route:
                        crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
                    system_messages: vec![json!({"role":"system", "content":"stable"})],
                    volatile_preamble: Vec::new(),
                    compacted_messages: messages.to_vec(),
                    state: &mut state,
                    thinking: &thinking,
                    session_id: "ordinary-run-provenance",
                    provider: "openai",
                    model_name: "fixture-model",
                    cache_capability: Some(CacheCapability {
                        volatile_placement: placement,
                        ..CacheCapability::for_provider("openai")
                    }),
                    cache_cfg: &cache_cfg,
                })
                .unwrap()
            };
            let ordinary = assemble(&history);
            let marked = assemble(&marked);
            for provider in ["openai", "anthropic", "bedrock"] {
                let body = |messages: &[Value]| {
                    crate::turn::llm::client::build_provider_request_body(
                        messages,
                        &[],
                        "fixture-model",
                        provider,
                        Some(1024),
                        None,
                        false,
                        &thinking,
                    )
                };
                let ordinary_body = body(&ordinary);
                let marked_body = body(&marked);
                assert_eq!(
                    serde_json::to_vec(&marked_body).unwrap().len(),
                    serde_json::to_vec(&ordinary_body).unwrap().len(),
                    "ordinary provenance changed provider payload size for {provider} {placement:?}"
                );
                assert!(
                    marked_body == ordinary_body,
                    "provider payload changed for {provider} {placement:?}"
                );
            }
        }
    }

    #[test]
    fn ordinary_run_reuses_bounded_guidance_history_after_recovery() {
        use crate::turn::agentic_loop::host::make_test_loop_state;
        use astra_turn_core::cache_placement::{
            CacheCapability, CacheProtocol, VolatileDeliveryPolicy, VolatilePlacement,
        };
        use astra_turn_types::mark_run_user_input;

        let make_history = |mark_all: bool| {
            let mut history = Vec::new();
            for run in 0..1000 {
                let run = format!("completed-run-{run}");
                let mut opening = json!({"role":"user", "content":format!("Start {run}")});
                mark_run_user_input(&mut opening, &run, true);
                history.push(opening);
                let mut guide = json!({"role":"user", "content":format!("Guide {run}")});
                if mark_all {
                    mark_run_user_input(&mut guide, &run, false);
                }
                history.push(guide);
                history.push(json!({"role":"assistant", "content":format!("Finished {run}")}));
            }
            astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(
                serde_json::from_slice(&serde_json::to_vec(&history).unwrap()).unwrap(),
            ).unwrap()
        };
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let cache_cfg = PromptCacheConfig::latch("openai");
        for placement in [
            VolatilePlacement::TailSuffix,
            VolatilePlacement::AppendOnlyUserTail,
        ] {
            let request = |mut messages: Vec<Value>, next: bool| {
                if next {
                    let mut opening = json!({"role":"user", "content":"A fresh ordinary question"});
                    mark_run_user_input(&mut opening, "next-run", true);
                    messages.push(opening);
                }
                let mut state = make_test_loop_state();
                state.current_run_id = Some("next-run".into());
                state.messages = messages.clone();
                let wire = assemble_wire_messages(LlmWireAssemblyInput {
                    artifact_recovery_route:
                        crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
                    system_messages: vec![json!({"role":"system", "content":"stable"})],
                    volatile_preamble: Vec::new(),
                    compacted_messages: messages,
                    state: &mut state,
                    thinking: &thinking,
                    session_id: "restored-guided-conversation",
                    provider: "openai",
                    model_name: "fixture-model",
                    cache_capability: Some(CacheCapability {
                        protocol: CacheProtocol::StrictHistoryMatch,
                        volatile_placement: placement,
                        volatile_delivery: VolatileDeliveryPolicy::RequiredOnly,
                        ..CacheCapability::for_provider("openai")
                    }),
                    cache_cfg: &cache_cfg,
                })
                .unwrap();
                crate::turn::llm::client::build_provider_request_body(
                    &wire,
                    &[],
                    "fixture-model",
                    "openai",
                    Some(1024),
                    None,
                    false,
                    &thinking,
                )
            };
            let historical = make_history(true);
            let unmarked_guidance = make_history(false);
            let prior = request(historical.clone(), false);
            let reference = request(unmarked_guidance.clone(), true);
            let restored = request(historical, true);
            let messages = restored["messages"].as_array().unwrap();
            assert_eq!(
                crate::prompts::estimate_wire_input_tokens(messages, 0),
                crate::prompts::estimate_wire_input_tokens(
                    reference["messages"].as_array().unwrap(),
                    0
                ),
                "extra historical guidance provenance cannot inflate the final wire budget in {placement:?}",
            );
            assert!(
                restored == reference,
                "preserve the human history and stable boundaries in {placement:?}"
            );
            assert_eq!(
                crate::prompts::estimate_tokens(&make_history(true), 0, 3900),
                crate::prompts::estimate_tokens(&unmarked_guidance, 0, 3900),
                "completed guidance cannot add pre-turn context pressure"
            );
            if placement == VolatilePlacement::AppendOnlyUserTail {
                assert!(
                    messages.starts_with(prior["messages"].as_array().unwrap()),
                    "a new ordinary Run must keep the earlier guided history as a prefix"
                );
            }
            assert_eq!(
                messages.last().unwrap()["content"],
                "A fresh ordinary question"
            );
        }
    }

    #[test]
    fn active_run_guidance_uses_recovered_message_ownership_across_cache_placements() {
        use crate::turn::agentic_loop::host::{AppliedUserIntent, make_test_loop_state};
        use crate::turn::wire_assembly::RUN_GUIDANCE_BOUNDARY_TEXT;
        use astra_turn_core::cache_placement::{
            CacheCapability, VolatileDeliveryPolicy, VolatilePlacement,
        };
        use astra_turn_types::{UserIntentDelivery, UserIntentStatus, mark_run_user_input};

        fn user_texts(body: &Value) -> Vec<&str> {
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| message["role"] == "user")
                .flat_map(|message| match &message["content"] {
                    Value::String(text) => vec![text.as_str()],
                    Value::Array(blocks) => blocks
                        .iter()
                        .filter_map(|block| block["text"].as_str())
                        .collect(),
                    _ => Vec::new(),
                })
                .collect()
        }

        let common_prefix = "The same opening text. ".repeat(100);
        let topics = [
            format!("{common_prefix}Task A"),
            format!("{common_prefix}Task B"),
        ];
        for placement in [
            VolatilePlacement::TailSuffix,
            VolatilePlacement::AppendOnlyUserTail,
        ] {
            for (opening_index, remove_opening) in [(0, false), (1, false), (1, true)] {
                let mut state = make_test_loop_state();
                state.current_run_id = Some("active".into());
                state.user_intent = "Different internal intent label".into();
                for (index, text) in topics.iter().enumerate() {
                    let mut message = json!({"role":"user", "content":text});
                    let run = if index < opening_index {
                        "previous"
                    } else {
                        "active"
                    };
                    mark_run_user_input(&mut message, run, index <= opening_index);
                    state.messages.push(message);
                    if index < opening_index {
                        let mut guide = json!({"role":"user", "content":[
                            {"type":"text", "text":"Please quote this syntax:"},
                            {"type":"text", "text":RUN_GUIDANCE_BOUNDARY_TEXT}
                        ]});
                        mark_run_user_input(&mut guide, run, false);
                        state.messages.push(guide);
                        state
                            .messages
                            .push(json!({"role":"assistant", "content":"Task A completed."}));
                    }
                }
                for turn in 0..5 {
                    let content = if turn == 4 {
                        RUN_GUIDANCE_BOUNDARY_TEXT
                    } else {
                        "How many files?"
                    };
                    let mut message = json!({"role":"user", "content":content});
                    mark_run_user_input(&mut message, "active", false);
                    state.messages.push(message);
                    state
                        .user_intents
                        .record_applied_user_intents(&[AppliedUserIntent {
                            intent_id: turn.to_string(),
                            delivery: UserIntentDelivery::GuideCurrentRun,
                            status: UserIntentStatus::Applied,
                            event_index: turn + 2,
                            content: content.into(),
                        }]);
                }
                if remove_opening {
                    state.messages.retain(|message| {
                        astra_turn_types::run_user_input_provenance(message)
                            .is_none_or(|input| input.run_id != "active" || !input.opening)
                    });
                }
                state.messages = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(
                    serde_json::from_str(&serde_json::to_string(&state.messages).unwrap()).unwrap()
                ).unwrap();
                let expected_inputs = state
                    .messages
                    .iter()
                    .filter_map(|message| {
                        let input = astra_turn_types::run_user_input_provenance(message)?;
                        (input.run_id == "active" && !input.opening)
                            .then(|| message["content"].as_str().unwrap().to_owned())
                    })
                    .collect::<Vec<_>>();
                let capability = CacheCapability {
                    volatile_placement: placement,
                    volatile_delivery: VolatileDeliveryPolicy::RequiredOnly,
                    ..CacheCapability::for_provider("openai")
                };
                let assemble = |state: &mut crate::turn::agentic_loop::host::AgenticLoopState| {
                    assemble_wire_messages(LlmWireAssemblyInput {
                        artifact_recovery_route:
                            crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
                        system_messages: vec![json!({"role":"system", "content":"stable"})],
                        volatile_preamble: Vec::new(),
                        compacted_messages: state.messages.clone(),
                        state,
                        thinking: &astra_turn_core::thinking_config::ThinkingConfig::Off,
                        session_id: "sid-context-contract",
                        provider: "openai",
                        model_name: "gpt-4o",
                        cache_capability: Some(capability),
                        cache_cfg: &PromptCacheConfig::latch("openai"),
                    })
                    .unwrap()
                };
                let before_first_guidance = state
                    .messages
                    .iter()
                    .take_while(|message| {
                        astra_turn_types::run_user_input_provenance(message)
                            .is_none_or(|input| input.opening || input.run_id != "active")
                    })
                    .cloned()
                    .collect();
                let mut before = make_test_loop_state();
                before.messages = before_first_guidance;
                let prefix = assemble(&mut before);
                let mut first = make_test_loop_state();
                first.current_run_id.clone_from(&state.current_run_id);
                first.messages = state.messages[..before.messages.len() + 1].to_vec();
                first
                    .user_intents
                    .record_applied_user_intents(&state.user_intents.applied_user_intents()[..1]);
                let first_guided_wire = assemble(&mut first);
                let canonical = state.messages.clone();
                let wire = assemble(&mut state);
                assert_eq!(state.messages, canonical, "active guidance stays wire-only");
                let without_boundaries = wire
                    .iter()
                    .filter(|message| {
                        message["content"] != RUN_GUIDANCE_BOUNDARY_TEXT
                            || !astra_turn_types::is_runtime_owned_message(message)
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                assert!(
                    crate::prompts::estimate_wire_input_tokens(&wire, 0)
                        > crate::prompts::estimate_wire_input_tokens(&without_boundaries, 0),
                    "provider-visible boundaries consume the final wire budget"
                );
                for provider in ["openai", "anthropic", "bedrock"] {
                    let request = |messages: &[Value]| {
                        crate::turn::llm::client::build_provider_request_body(
                            messages,
                            &[],
                            "fixture-model",
                            provider,
                            Some(1024),
                            None,
                            false,
                            &astra_turn_core::thinking_config::ThinkingConfig::Off,
                        )
                    };
                    let before_body = request(&prefix);
                    let first_body = request(&first_guided_wire);
                    assert!(
                        user_texts(&first_body).windows(2).any(|pair| {
                            pair == [RUN_GUIDANCE_BOUNDARY_TEXT, expected_inputs[0].as_str()]
                        }),
                        "the active delimiter immediately precedes its guidance in {provider} {placement:?}"
                    );
                    let body = request(&wire);
                    let texts = user_texts(&body);
                    assert!(
                        texts.starts_with(&user_texts(&before_body)),
                        "{provider} {placement:?}"
                    );
                    if provider == "openai" && placement == VolatilePlacement::AppendOnlyUserTail {
                        let guided_prefix = first_body["messages"].as_array().unwrap();
                        assert!(
                            guided_prefix.starts_with(before_body["messages"].as_array().unwrap()),
                            "first guidance must extend the previously sent append-only request"
                        );
                        assert!(
                            body["messages"]
                                .as_array()
                                .unwrap()
                                .starts_with(guided_prefix),
                            "later guidance and literal copies must extend the guided prefix"
                        );
                    }
                    let active_frame = texts
                        .iter()
                        .copied()
                        .chain(
                            body["system"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .filter_map(|block| block["text"].as_str()),
                        )
                        .flat_map(str::lines)
                        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                        .find(|frame| frame["schema"] == "active_run_guidance.v1")
                        .expect("a model-visible active Run frame");
                    assert_eq!(active_frame["opening_retained"], !remove_opening);
                    let occurrence = active_frame["boundary_occurrence"]
                        .as_u64()
                        .expect("runtime-selected one-based occurrence")
                        as usize;
                    let boundary = texts
                        .iter()
                        .enumerate()
                        .filter(|(_, text)| **text == RUN_GUIDANCE_BOUNDARY_TEXT)
                        .nth(occurrence - 1)
                        .map(|(index, _)| index)
                        .expect("boundary before the first active guidance");
                    if !remove_opening {
                        assert_eq!(
                            texts[..boundary].last().copied(),
                            Some(topics[opening_index].as_str()),
                            "{provider} {placement:?}"
                        );
                    }
                    let guided = texts[boundary + 1..]
                        .iter()
                        .copied()
                        .filter(|text| expected_inputs.iter().any(|input| input == text))
                        .collect::<Vec<_>>();
                    assert_eq!(guided, expected_inputs, "{provider} {placement:?}");
                    assert!(
                        !body
                            .to_string()
                            .contains(astra_turn_types::RUN_USER_INPUT_PROVENANCE_FIELD)
                    );
                }
            }
        }
    }

    #[test]
    fn responses_guidance_uses_the_projected_text_occurrence() {
        use crate::turn::agentic_loop::host::{AppliedUserIntent, make_test_loop_state};
        use crate::turn::wire_assembly::RUN_GUIDANCE_BOUNDARY_TEXT;
        use astra_core::model_wire::LlmProviderProtocol;
        use astra_turn_types::{UserIntentDelivery, UserIntentStatus, mark_run_user_input};

        let marker = RUN_GUIDANCE_BOUNDARY_TEXT;
        for (provider, parts) in [
            ("chatgpt", ["Please quote this syntax: ", marker]),
            ("openai", ["<astra-", "guidance/>"]),
        ] {
            let mut state = make_test_loop_state();
            state.current_run_id = Some("active-run".into());
            let mut opening = json!({"role":"user", "content":"Summarize the source"});
            let mut guidance = json!({"role":"user", "content":"Also count pages"});
            mark_run_user_input(&mut opening, "active-run", true);
            mark_run_user_input(&mut guidance, "active-run", false);
            state.messages = vec![
                json!({"role":"user", "content":[
                    {"type":"text", "text":parts[0]},
                    {"type":"text", "text":parts[1]},
                ]}),
                json!({"role":"assistant", "content":"Earlier reply"}),
                opening,
                guidance,
            ];
            state
                .user_intents
                .record_applied_user_intents(&[AppliedUserIntent {
                    intent_id: "page-count".into(),
                    delivery: UserIntentDelivery::GuideCurrentRun,
                    status: UserIntentStatus::Applied,
                    event_index: 1,
                    content: "Also count pages".into(),
                }]);
            let wire = assemble_wire_messages_with_drained(
                &mut LlmWireAssemblyInput {
                    artifact_recovery_route:
                        crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
                    system_messages: vec![json!({"role":"system", "content":"stable"})],
                    volatile_preamble: Vec::new(),
                    compacted_messages: state.messages.clone(),
                    state: &mut state,
                    thinking: &astra_turn_core::thinking_config::ThinkingConfig::Off,
                    session_id: "responses-guidance-contract",
                    provider,
                    model_name: "fixture-model",
                    cache_capability: None,
                    cache_cfg: &PromptCacheConfig::latch(provider),
                },
                &[],
                LlmProviderProtocol::OpenAiResponses,
            )
            .unwrap()
            .messages;
            let projected = crate::turn::llm::client::consolidate_system_messages_for_protocol(
                &wire,
                provider,
                None,
                LlmProviderProtocol::OpenAiResponses,
            );
            let body = astra_core::model_wire::responses::request(
                "fixture-model",
                &projected,
                None,
                "fixture-connection",
                false,
                Some(1024),
            )
            .unwrap();
            let inputs = body["input"].as_array().unwrap();
            let user_texts: Vec<_> = inputs
                .iter()
                .filter(|item| item["role"] == "user")
                .filter_map(|item| item["content"][0]["text"].as_str())
                .collect();
            assert_eq!(user_texts[0], parts.concat());
            let frame = user_texts
                .iter()
                .flat_map(|text| text.lines())
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .find(|frame| frame["schema"] == "active_run_guidance.v1")
                .expect("active guidance frame on the Responses wire");
            let occurrence = frame["boundary_occurrence"].as_u64().unwrap() as usize;
            let boundary = user_texts
                .iter()
                .enumerate()
                .filter(|(_, text)| **text == marker)
                .nth(occurrence - 1)
                .map(|(index, _)| index);
            assert_eq!(
                boundary.and_then(|index| user_texts.get(index + 1).copied()),
                Some("Also count pages"),
                "ordinal {occurrence} with earlier text parts {parts:?}"
            );
        }
    }

    #[test]
    fn shared_assembly_preserves_normal_tool_descriptions() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        let mut schema = tool("bash");
        schema["function"]["description"] =
            json!("Execute a shell command. Runs inside a sandbox with a two-minute timeout.");
        let tools = vec![schema];
        let restricted = HashSet::new();
        let edge = Map::new();
        let cache = PromptCacheConfig {
            cache_enabled: false,
            is_anthropic: false,
            cache_ttl: None,
        };
        let output = assemble_context_pipeline(context_contract_input(
            &mut state,
            ToolSurfacePlan::from_visible_tools(&tools, &restricted),
            RuntimeSignals::new(&edge, None),
            &cache,
        ))
        .expect("shared pipeline");
        assert_eq!(
            output.tier,
            astra_turn_core::compaction_types::CompactionTier::Normal
        );
        assert_eq!(output.tool_schemas, tools);
        assert!(!output.system_messages.is_empty());
        assert!(output.breakdown.repository_memories.is_empty());
        assert_eq!(
            output.breakdown.total_tokens,
            output
                .system_messages
                .iter()
                .map(estimate_json_tokens)
                .sum::<u32>()
        );
    }

    #[test]
    fn shared_assembly_keeps_profiles_lessons_and_plain_text_in_their_real_lanes() {
        let _lock = astra_core::sync_poison::recover_mutex_lock(
            &crate::turn::prompt_cache::CACHE_ENV_MUTEX,
        );
        let available = astra_tools::schemas::all_tool_schemas()
            .into_iter()
            .filter(|schema| matches!(schema["function"]["name"].as_str(), Some("bash" | "memory")))
            .collect::<Vec<_>>();
        assert_eq!(available.len(), 2);
        for tools in [Vec::new(), available] {
            for profile in [false, true] {
                let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
                let restricted = HashSet::new();
                let mut edge = Map::new();
                let entries = if profile {
                    edge.insert("cwd".into(), json!("/tmp/TestProj"));
                    edge.insert("git_branch".into(), json!("fixture-profile-main"));
                    edge.insert(astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS.into(), json!(["## System Prompt Override\nOrdinary required context"]));
                    vec![
                        astra_turn_core::context_sources::MemoryEntry::new("prefers Rust")
                            .with_memory_identity("profile-rust", "profile"),
                    ]
                } else {
                    Vec::new()
                };
                let cache = PromptCacheConfig {
                    cache_enabled: false,
                    is_anthropic: false,
                    cache_ttl: None,
                };
                let output = assemble_context_pipeline(context_contract_input(
                    &mut state,
                    ToolSurfacePlan::from_visible_tools(&tools, &restricted),
                    RuntimeSignals::new(&edge, None).with_memory_entries(&entries),
                    &cache,
                ))
                .expect("actual context pipeline");
                assert_eq!(output.tool_schemas, tools);
                assert!(!output.system_messages.is_empty());
                assert!(
                    output
                        .system_messages
                        .iter()
                        .all(|message| !message_text(message).trim().is_empty())
                );
                let model_text = output
                    .system_messages
                    .iter()
                    .chain(&output.volatile_preamble)
                    .map(message_text)
                    .collect::<Vec<_>>()
                    .join("\n");
                assert!(model_text.contains("NEVER fabricate"));
                assert!(!model_text.contains("Memory Rules"));
                assert!(
                    !output.breakdown.context_signals.system_prompt_override,
                    "ordinary text does not grant override provenance"
                );
                assert_eq!(model_text.contains("prefers Rust"), profile);
                if profile {
                    assert!(model_text.contains("/tmp/TestProj"));
                    assert!(model_text.contains("Branch: fixture-profile-main"));
                    assert!(model_text.contains("## System Prompt Override"));
                    assert_eq!(
                        output.breakdown.repository_memories[0].memory_id,
                        "profile-rust"
                    );
                }
            }
        }
    }

    #[test]
    fn shared_assembly_measures_history_without_lossy_reduction() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.messages = (0..16)
            .map(|index| {
                json!({
                    "role": if index % 2 == 0 { "user" } else { "assistant" },
                    "content": format!("round {index}: {}", "working context ".repeat(700)),
                })
            })
            .collect();
        let history = state.messages.clone();
        let tools = vec![
            astra_tools::schemas::all_tool_schemas()
                .into_iter()
                .find(|schema| schema["function"]["name"] == "introspect")
                .expect("canonical introspect schema"),
        ];
        let restricted = HashSet::new();
        let edge = Map::new();
        let cache = PromptCacheConfig {
            cache_enabled: false,
            is_anthropic: false,
            cache_ttl: None,
        };
        let mut input = context_contract_input(
            &mut state,
            ToolSurfacePlan::from_visible_tools(&tools, &restricted),
            RuntimeSignals::new(&edge, None),
            &cache,
        );
        input.context_window = Some(8_000);
        let output = assemble_context_pipeline(input).expect("shared pipeline");
        assert_eq!(
            output.tier,
            astra_turn_core::compaction_types::CompactionTier::AggressivePrune
        );
        assert_eq!(output.messages, history);
        assert_eq!(state.messages, history);
        for field in ["explain", "artifact", "offset", "max_bytes"] {
            assert!(
                output.tool_schemas[0]["function"]["parameters"]["properties"]
                    .get(field)
                    .is_some(),
                "pressure must retain recovery field {field}"
            );
        }
    }

    #[test]
    fn shared_assembly_preserves_large_runtime_section_sets() {
        use crate::prompts::{CacheScope, PromptSection, PromptTokenBucket};
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        let stable: Vec<_> = (0..125)
            .map(|index| {
                PromptSection::stable(format!("[stable-extra-{index}]"), CacheScope::Session)
            })
            .collect();
        let volatile: Vec<_> = (0..125)
            .map(|index| {
                PromptSection::dynamic(
                    format!("[volatile-extra-{index}]"),
                    PromptTokenBucket::Environment,
                )
            })
            .collect();
        let tools = vec![tool("bash")];
        let restricted = HashSet::new();
        let edge = Map::new();
        let cache = PromptCacheConfig {
            cache_enabled: false,
            is_anthropic: false,
            cache_ttl: None,
        };
        let output = assemble_context_pipeline(context_contract_input(
            &mut state,
            ToolSurfacePlan::from_visible_tools(&tools, &restricted),
            RuntimeSignals::new(&edge, None).with_extra_sections(&stable, &volatile),
            &cache,
        ))
        .expect("shared pipeline");
        let stable_text = output
            .system_messages
            .iter()
            .map(message_text)
            .collect::<Vec<_>>()
            .join("\n");
        let volatile_text = output
            .volatile_preamble
            .iter()
            .map(message_text)
            .collect::<Vec<_>>()
            .join("\n");
        for index in 0..125 {
            assert!(stable_text.contains(&format!("[stable-extra-{index}]")));
            assert!(volatile_text.contains(&format!("[volatile-extra-{index}]")));
        }
        assert!(!stable_text.contains("[volatile-extra-"));
        assert!(!volatile_text.contains("[stable-extra-"));
    }

    #[test]
    fn compaction_notice_survives_a_tighter_prompt_budget() {
        use crate::turn::cloud::memoria_compact::build_retrieved_working_memory_entries;
        use astra_memoria::MemoriaMemory;
        use astra_turn_core::section_types::SectionKind;

        let working = |id: &str, content: String, score| MemoriaMemory {
            memory_id: id.into(),
            memory_type: "working".into(),
            content,
            retrieval_score: Some(score),
            ..Default::default()
        };
        let cache = PromptCacheConfig {
            cache_enabled: true,
            is_anthropic: false,
            cache_ttl: None,
        };
        use astra_turn_core::context_sources::MemoryEntry;
        let bind = |entries: Vec<MemoryEntry>| {
            let reserved: usize = entries
                .iter()
                .map(|e| crate::prompts::estimate_str_tokens(&e.content))
                .sum();
            assert!(reserved <= 4_000);
            let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
            state
                .pipeline_session
                .as_mut()
                .unwrap()
                .stats
                .record_section_usage(&[(SectionKind::Memory, 1)].into());
            let output = assemble_context_pipeline(context_contract_input(
                &mut state,
                ToolSurfacePlan::from_visible_tools(&[], &HashSet::new()),
                RuntimeSignals::new(&Map::new(), None).with_memory_entries(&entries),
                &cache,
            ))
            .unwrap();
            let text = output
                .volatile_preamble
                .iter()
                .map(message_text)
                .collect::<String>();
            (text, output.breakdown.repository_memories)
        };
        let assemble = |memories: &[MemoriaMemory], more| {
            bind(build_retrieved_working_memory_entries(
                memories, 4_000, more,
            ))
        };
        // A complete profile is not a substitute for current work. Exercise
        // both ranking orders and both retrieval- and binding-time omissions.
        for (score, more) in [(1.0, false), (-1.0, true)] {
            let mut entries = build_retrieved_working_memory_entries(
                &[working("active", "检查日志".repeat(300), score)],
                4_000,
                more,
            );
            let mut profile = MemoryEntry::new("Saved preference: concise")
                .with_memory_identity("style", "profile")
                .with_source("memoria.profile");
            profile.profile_cursor = true;
            entries.push(profile);
            let (text, notes) = bind(entries);
            assert_eq!(text.matches("working memories may be missing").count(), 1);
            assert!(text.contains("Saved preference: concise"));
            assert!(text.contains("检查日志") && text.ends_with('…'), "{text}");
            assert_eq!(notes.len(), 2);
            assert!(
                notes.iter().any(|note| note.memory_id == "active"
                    && note.content_preview.starts_with("检查日志"))
            );
        }
        // Including headers and both markers, every pair costs 225 section tokens.
        for unit in ["abcd", "猫", "é", "🚲"] {
            let (text, notes) = assemble(
                &[
                    working("working-1", unit.repeat(100), 1.0),
                    working("working-2", unit.repeat(31), 0.8),
                ],
                false,
            );
            assert!(text.contains("id=working-1") && text.contains("id=working-2"));
            assert!(!text.contains("may be missing"));
            assert_eq!(notes.len(), 2);
        }
        for body in [
            "猫".repeat(2800),
            "a".repeat(20000),
            format!("{}猫", "a".repeat(20000)),
            "🚲".repeat(2000),
            "a".repeat(1500),
        ] {
            let mut note = working("long", body, 1.0);
            note.updated_at = Some("2020-01-01T00:00:00Z".into());
            let memories = &[note];
            let entries = build_retrieved_working_memory_entries(memories, 4000, false);
            if entries.len() > 1 {
                let used: usize = entries
                    .iter()
                    .map(|e| crate::prompts::estimate_str_tokens(&e.content))
                    .sum();
                assert!((3997..=4000).contains(&used), "retrieval used {used}");
                assert!(entries[0].content.ends_with('…'));
            }
            let (text, notes) = assemble(memories, false);
            assert_eq!(text.matches("working memories may be missing").count(), 1);
            assert!(text.contains("stale — verify first"));
            assert_eq!(notes.len(), 1);
            let body = memories[0].content.chars().take(10).collect::<String>();
            assert!(notes[0].content_preview.starts_with(&body));
            assert!(text.split_once(&body).unwrap().1.contains('…'));
        }
        // Both records fit retrieval. The final 256-token section fits the
        // notice and the small record, but not the notice and the large one.
        for (prefix, more_may_exist) in [("000", true), ("001", true), ("000", false)] {
            let (text, notes) = assemble(
                &[
                    working("working-1", format!("{prefix}{}", "a".repeat(716)), 1.0),
                    working("short", "Verify the release".into(), 0.8),
                ],
                more_may_exist,
            );
            assert_eq!(
                text.matches("working memories may be missing").count(),
                1,
                "{prefix}, more={more_may_exist}"
            );
            assert!(text.contains("Verify the release"));
            assert!(!text.contains("working-1"));
            assert_eq!(notes.len(), 1);
            assert_eq!(notes[0].memory_id, "short");
        }
    }

    #[test]
    fn shared_assembly_ranks_recall_and_keeps_memory_volatile() {
        use astra_turn_core::cache_placement::{CacheCapability, VolatileDeliveryPolicy};
        use astra_turn_core::context_sources::MemoryEntry;
        for provider in ["openai", "anthropic"] {
            let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
            let tools = vec![tool("bash")];
            let restricted = HashSet::new();
            let edge = Map::new();
            let cache = PromptCacheConfig {
                cache_enabled: true,
                is_anthropic: provider == "anthropic",
                cache_ttl: None,
            };
            let entries = vec![
                MemoryEntry::scored("higher value memory", 0.1),
                MemoryEntry::scored(" ", 0.8),
                MemoryEntry::scored("lower value memory", 1.0)
                    .with_memory_identity("lower", "working"),
                MemoryEntry::scored("higher value memory", 2.0)
                    .with_memory_identity("higher", "working"),
                MemoryEntry::inventory_notice(),
            ];
            let mut input = context_contract_input(
                &mut state,
                ToolSurfacePlan::from_visible_tools(&tools, &restricted),
                RuntimeSignals::new(&edge, None).with_memory_entries(&entries),
                &cache,
            );
            input.provider = provider;
            let output = assemble_context_pipeline(input).expect("shared pipeline");
            let stable = output
                .system_messages
                .iter()
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n");
            let volatile = output
                .volatile_preamble
                .iter()
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                volatile.lines().any(|line| line == "## User Memories"),
                "memory needs a separate heading for {provider}"
            );
            let high = volatile
                .find("higher value memory")
                .expect("high-priority recall visible");
            let low = volatile
                .find("lower value memory")
                .expect("low-priority recall visible");
            let traced = output.breakdown.admitted_memories().unwrap();
            assert_eq!(traced.len(), 2);
            assert_eq!(traced[1].memory_id, "lower");
            assert_eq!(traced[0].content_preview, "higher value memory");
            assert_eq!(traced[0].relevance_score, 2.0);
            assert!(traced.iter().all(|m| volatile.contains(&m.content_preview)));
            assert!(high < low);
            assert!(volatile.contains("working memories may be missing"));
            for text in [
                "higher value memory",
                "lower value memory",
                "working memories may be missing",
            ] {
                assert!(
                    !stable.contains(text),
                    "memory must stay outside stable prefix: {provider}"
                );
            }
            let mut input = context_contract_input(
                &mut state,
                ToolSurfacePlan::from_visible_tools(&tools, &restricted),
                RuntimeSignals::new(&edge, None).with_memory_entries(&entries),
                &cache,
            );
            input.provider = provider;
            let mut capability = CacheCapability::from_explicit_or_provider(None, provider);
            capability.volatile_delivery = VolatileDeliveryPolicy::RequiredOnly;
            input.cache_capability = Some(capability);
            let suppressed = assemble_context_pipeline(input).unwrap();
            assert_eq!(suppressed.breakdown.admitted_memories().unwrap().len(), 0);
        }
    }

    #[test]
    fn shared_assembly_places_system_override_in_runtime_identity() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        let tools = vec![tool("bash")];
        let restricted = HashSet::new();
        let mut edge = Map::new();
        edge.insert(
            "system_prompt_override".into(),
            json!("Stable custom instruction"),
        );
        let cache = PromptCacheConfig {
            cache_enabled: false,
            is_anthropic: false,
            cache_ttl: None,
        };
        let output = assemble_context_pipeline(context_contract_input(
            &mut state,
            ToolSurfacePlan::from_visible_tools(&tools, &restricted),
            RuntimeSignals::new(&edge, None),
            &cache,
        ))
        .expect("shared pipeline");
        assert!(
            output
                .system_messages
                .iter()
                .any(|message| message_text(message).contains("Stable custom instruction"))
        );
        assert!(
            !output
                .volatile_preamble
                .iter()
                .any(|message| message_text(message).contains("Stable custom instruction"))
        );
        assert!(output.breakdown.context_signals.system_prompt_override);
    }

    #[test]
    fn shared_assembly_preserves_typed_recall_identity_without_prefix_churn() {
        let _lock = astra_core::sync_poison::recover_mutex_lock(
            &crate::turn::prompt_cache::CACHE_ENV_MUTEX,
        );
        use astra_turn_core::context_sources::MemoryEntry;
        let tools = vec![tool("bash")];
        let restricted = HashSet::new();
        let edge = Map::new();
        let cache = PromptCacheConfig {
            cache_enabled: true,
            is_anthropic: true,
            cache_ttl: None,
        };
        let assemble = |id: &str, content: &str| {
            let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
            let entries = vec![
                MemoryEntry::scored(content, 0.9)
                    .with_memory_identity(id, "semantic")
                    .with_source("memoria.prefetch"),
            ];
            let mut input = context_contract_input(
                &mut state,
                ToolSurfacePlan::from_visible_tools(&tools, &restricted),
                RuntimeSignals::new(&edge, None).with_memory_entries(&entries),
                &cache,
            );
            input.provider = "anthropic";
            let output = assemble_context_pipeline(input).expect("shared pipeline");
            assert_eq!(
                output.breakdown.repository_memories[0].tokens,
                entries[0].token_estimate
            );
            output
        };
        let first = assemble("m1", "first typed recall evidence");
        let second = assemble("m2", "second typed recall evidence");
        assert_eq!(first.system_messages, second.system_messages);
        assert_ne!(first.volatile_preamble, second.volatile_preamble);
        for (output, id, text) in [
            (&first, "m1", "first typed recall evidence"),
            (&second, "m2", "second typed recall evidence"),
        ] {
            assert!(
                output
                    .volatile_preamble
                    .iter()
                    .any(|message| message_text(message).contains(text))
            );
            assert!(
                !output
                    .system_messages
                    .iter()
                    .any(|message| message_text(message).contains(text))
            );
            let recall = &output.breakdown.repository_memories[0];
            assert_eq!(recall.memory_id, id);
            assert_eq!(recall.memory_type, "semantic");
            assert_eq!(recall.relevance_score, 0.9);
        }
    }

    #[test]
    fn shared_assembly_versions_capability_prefix_from_real_surfaces() {
        let _lock = astra_core::sync_poison::recover_mutex_lock(
            &crate::turn::prompt_cache::CACHE_ENV_MUTEX,
        );
        for provider in ["openai", "anthropic"] {
            let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
            let restricted = HashSet::new();
            let edge = Map::new();
            let cache = PromptCacheConfig {
                cache_enabled: true,
                is_anthropic: provider == "anthropic",
                cache_ttl: None,
            };
            let mut assemble = |tools: &[Value], manifest: &str| {
                let mut input = context_contract_input(
                    &mut state,
                    ToolSurfacePlan::from_visible_tools(tools, &restricted)
                        .with_deferred_tools_block(manifest),
                    RuntimeSignals::new(&edge, None),
                    &cache,
                );
                input.provider = provider;
                assemble_context_pipeline(input).expect("shared pipeline")
            };
            let bash = vec![tool("bash")];
            let first = assemble(&bash, "<deferred-tools>github</deferred-tools>");
            let changed_manifest =
                assemble(&bash, "<deferred-tools>github web_fetch</deferred-tools>");
            assert_ne!(first.system_messages, changed_manifest.system_messages);
            assert_eq!(first.volatile_preamble, changed_manifest.volatile_preamble);
            let changed_tools = assemble(
                &[tool("bash"), tool("tool_search")],
                "<deferred-tools>github web_fetch</deferred-tools>",
            );
            assert_ne!(
                changed_manifest.system_messages,
                changed_tools.system_messages
            );
            assert_eq!(
                changed_manifest.volatile_preamble,
                changed_tools.volatile_preamble
            );
            let stable = changed_tools
                .system_messages
                .iter()
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n");
            assert!(stable.contains("tool_search"));
            assert!(stable.contains("<deferred-tools>"));
            let dynamic = changed_tools
                .volatile_preamble
                .iter()
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n");
            assert!(!dynamic.contains("<deferred-tools>"));
            if provider == "anthropic" {
                assert!(cache_control_count(&json!(changed_tools.system_messages)) > 0);
            }
        }
    }

    #[test]
    fn shared_assembly_keeps_edge_runtime_advice_and_extra_text_volatile() {
        let _lock = astra_core::sync_poison::recover_mutex_lock(
            &crate::turn::prompt_cache::CACHE_ENV_MUTEX,
        );
        use crate::prompts::{PromptSection, PromptTokenBucket};
        let tools = vec![tool("bash")];
        let restricted = HashSet::new();
        let cache = PromptCacheConfig {
            cache_enabled: false,
            is_anthropic: false,
            cache_ttl: None,
        };
        let extra = vec![
            PromptSection::dynamic(
                "## Session Anchor\nKeep the accepted goal.",
                PromptTokenBucket::Environment,
            ),
            PromptSection::dynamic(
                "## Feedback Rules\nReport validation failures.",
                PromptTokenBucket::Environment,
            ),
        ];
        let assemble = |advice: &str| {
            let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
            let mut edge = Map::new();
            edge.insert(
                "system_prompt_override".into(),
                json!("Stable session contract"),
            );
            edge.insert(
                astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_VOLATILE_TEXTS
                    .into(),
                json!([format!(
                    "## Runtime Turn Context\n{{\"raw_advice\":\"{advice}\"}}"
                )]),
            );
            assemble_context_pipeline(context_contract_input(
                &mut state,
                ToolSurfacePlan::from_visible_tools(&tools, &restricted),
                RuntimeSignals::new(&edge, None).with_extra_sections(&[], &extra),
                &cache,
            ))
            .expect("shared pipeline")
        };
        let first = assemble("first");
        let second = assemble("second");
        assert_eq!(first.system_messages, second.system_messages);
        assert_ne!(first.volatile_preamble, second.volatile_preamble);
        for (output, advice) in [(&first, "first"), (&second, "second")] {
            let stable = output
                .system_messages
                .iter()
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n");
            let dynamic = output
                .volatile_preamble
                .iter()
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n");
            assert!(stable.contains("Stable session contract"));
            assert!(!stable.contains("raw_advice"));
            assert!(dynamic.contains(&format!("\"raw_advice\":\"{advice}\"")));
            for text in [
                "## Session Anchor\nKeep the accepted goal.",
                "## Feedback Rules\nReport validation failures.",
            ] {
                assert!(dynamic.contains(text));
                assert!(!stable.contains(text));
            }
        }
    }

    #[test]
    fn shared_assembly_uses_declared_layout_and_stable_bytes() {
        let _lock = astra_core::sync_poison::recover_mutex_lock(
            &crate::turn::prompt_cache::CACHE_ENV_MUTEX,
        );
        use astra_turn_core::cache_placement::{
            CacheCapability, CacheProtocol, VolatileDeliveryPolicy, VolatilePlacement,
        };
        let explicit = CacheCapability {
            protocol: CacheProtocol::MarkerExplicit,
            volatile_placement: VolatilePlacement::MarkerIsolated,
            volatile_delivery: VolatileDeliveryPolicy::All,
            reuse_scope: None,
        };
        for (provider, capability, blocks) in [
            ("openai", None, false),
            ("anthropic", None, true),
            ("openai", Some(explicit), true),
        ] {
            let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
            let tools = vec![tool("bash")];
            let restricted = HashSet::new();
            let edge = Map::new();
            let cache = PromptCacheConfig {
                cache_enabled: true,
                is_anthropic: blocks,
                cache_ttl: None,
            };
            let mut assemble = || {
                let mut input = context_contract_input(
                    &mut state,
                    ToolSurfacePlan::from_visible_tools(&tools, &restricted),
                    RuntimeSignals::new(&edge, None),
                    &cache,
                );
                input.provider = provider;
                input.cache_capability = capability;
                assemble_context_pipeline(input).expect("shared pipeline")
            };
            let first = assemble();
            let second = assemble();
            assert_eq!(
                serde_json::to_vec(&first.system_messages).unwrap(),
                serde_json::to_vec(&second.system_messages).unwrap()
            );
            assert!(!first.system_messages.is_empty());
            for message in &first.system_messages {
                if blocks {
                    assert!(
                        message["content"]
                            .as_array()
                            .is_some_and(|blocks| !blocks.is_empty())
                    );
                } else {
                    assert!(
                        message["content"]
                            .as_str()
                            .is_some_and(|text| !text.is_empty())
                    );
                }
            }
            assert_eq!(
                cache_control_count(&json!(first.system_messages)) > 0,
                blocks
            );
            let stable = first
                .system_messages
                .iter()
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n");
            let dynamic = first
                .volatile_preamble
                .iter()
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n");
            assert!(!stable.contains("Model: gpt-4o"));
            assert!(dynamic.contains("Model: gpt-4o"));
        }
    }

    #[test]
    fn shared_assembly_prompt_override_is_cached_until_new_session() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("core_rules.txt");
        let tools = vec![tool("bash")];
        let restricted = HashSet::new();
        let edge = Map::new();
        let cache = PromptCacheConfig {
            cache_enabled: false,
            is_anthropic: false,
            cache_ttl: None,
        };
        let assemble = |state: &mut AgenticLoopState| {
            // Use the session's normal one-time initializer with a private
            // directory. A process-wide override leaks into concurrent turns.
            state
                .pipeline_session
                .as_mut()
                .unwrap()
                .static_sections_or_init(|| {
                    crate::prompts::static_sections_for_test(Some(dir.path()))
                });
            let output = assemble_context_pipeline(context_contract_input(
                state,
                ToolSurfacePlan::from_visible_tools(&tools, &restricted),
                RuntimeSignals::new(&edge, None),
                &cache,
            ))
            .expect("shared pipeline");
            output
                .system_messages
                .iter()
                .map(message_text)
                .collect::<Vec<_>>()
                .join("\n")
        };
        std::fs::write(&path, "FIRST_OVERRIDE_SENTINEL").unwrap();
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        let first = assemble(&mut state);
        assert!(first.contains("FIRST_OVERRIDE_SENTINEL"));
        std::fs::write(&path, "SECOND_OVERRIDE_SENTINEL").unwrap();
        let cached = assemble(&mut state);
        assert!(cached.contains("FIRST_OVERRIDE_SENTINEL"));
        assert!(!cached.contains("SECOND_OVERRIDE_SENTINEL"));
        let refreshed = assemble(&mut crate::turn::agentic_loop::host::make_test_loop_state());
        assert!(refreshed.contains("SECOND_OVERRIDE_SENTINEL"));
        assert!(!refreshed.contains("FIRST_OVERRIDE_SENTINEL"));
    }

    #[test]
    fn normalized_volatile_delivery_maps_without_behavior_guessing() {
        let capability =
            cache_capability_from_model_metadata(Some(astra_services::PromptCacheCapabilityData {
                protocol: astra_services::PromptCacheProtocolData::StrictHistoryMatch,
                volatile_placement:
                    astra_services::PromptCacheVolatilePlacementData::CurrentUserOnly,
                volatile_delivery: astra_services::PromptCacheVolatileDeliveryData::All,
                reuse_scope: None,
            }))
            .expect("declared capability");

        assert_eq!(
            capability.volatile_delivery,
            astra_turn_core::cache_placement::VolatileDeliveryPolicy::All,
            "runtime must map the total metadata value without inferring a behavior policy"
        );
    }

    #[test]
    fn declared_volatile_delivery_survives_model_metadata_mapping() {
        let capability =
            cache_capability_from_model_metadata(Some(astra_services::PromptCacheCapabilityData {
                protocol: astra_services::PromptCacheProtocolData::OpenAiAutoPrefix,
                volatile_placement: astra_services::PromptCacheVolatilePlacementData::TailSuffix,
                volatile_delivery: astra_services::PromptCacheVolatileDeliveryData::RequiredOnly,
                reuse_scope: Some(astra_services::PromptCacheReuseScopeData::ConversationTurns),
            }))
            .expect("declared capability");

        assert_eq!(
            capability.protocol,
            astra_turn_core::cache_placement::CacheProtocol::OpenAiAutoPrefix
        );
        assert_eq!(
            capability.volatile_placement,
            astra_turn_core::cache_placement::VolatilePlacement::TailSuffix
        );
        assert_eq!(
            capability.volatile_delivery,
            astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly
        );
        assert_eq!(
            capability.reuse_scope,
            Some(astra_turn_core::cache_placement::CacheReuseScope::ConversationTurns)
        );
    }

    fn tool_with_parameter_insert_order(name: &str, parameter_names: &[&str]) -> Value {
        let mut properties = Map::new();
        for parameter_name in parameter_names {
            properties.insert(
                (*parameter_name).to_string(),
                json!({"type": "string", "description": format!("{name} {parameter_name}")}),
            );
        }

        let mut parameters = Map::new();
        parameters.insert("properties".to_string(), Value::Object(properties));
        parameters.insert("type".to_string(), Value::String("object".to_string()));

        let mut function = Map::new();
        function.insert("parameters".to_string(), Value::Object(parameters));
        function.insert(
            "description".to_string(),
            Value::String(format!("tool {name}")),
        );
        function.insert("name".to_string(), Value::String(name.to_string()));

        let mut schema = Map::new();
        schema.insert("function".to_string(), Value::Object(function));
        schema.insert("type".to_string(), Value::String("function".to_string()));
        Value::Object(schema)
    }

    fn strict_history_cache_capability() -> astra_turn_core::cache_placement::CacheCapability {
        astra_turn_core::cache_placement::CacheCapability {
            protocol: astra_turn_core::cache_placement::CacheProtocol::StrictHistoryMatch,
            volatile_placement:
                astra_turn_core::cache_placement::VolatilePlacement::CurrentUserOnly,
            volatile_delivery:
                astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
            reuse_scope: Some(astra_turn_core::cache_placement::CacheReuseScope::ConversationTurns),
        }
    }

    #[test]
    fn final_tool_wire_list_is_byte_stable_across_input_order() {
        let mut left = vec![tool("aaa_dynamic"), tool("read_file"), tool("bash")];
        let mut right = vec![tool("bash"), tool("aaa_dynamic"), tool("read_file")];
        let always_load_names = HashSet::from(["bash".to_string(), "read_file".to_string()]);
        let cache_cfg = PromptCacheConfig {
            cache_enabled: true,
            is_anthropic: true,
            cache_ttl: None,
        };

        annotate_tool_schemas_for_cache(&mut left, &cache_cfg, &always_load_names);
        annotate_tool_schemas_for_cache(&mut right, &cache_cfg, &always_load_names);

        assert_eq!(tool_names(&left), vec!["bash", "read_file", "aaa_dynamic"]);
        assert_eq!(tool_names(&right), tool_names(&left));
        assert_eq!(
            serde_json::to_vec(&left).expect("tool list serializes"),
            serde_json::to_vec(&right).expect("tool list serializes"),
            "final tool list must be byte-stable for the same CLI/provider surface"
        );
        assert!(left[0].get("cache_control").is_none());
        assert_eq!(
            left[1]["cache_control"]["type"].as_str(),
            Some("ephemeral"),
            "cache marker stays on the last always-load tool in the stable prefix"
        );
        assert!(left[2].get("cache_control").is_none());
    }

    #[test]
    fn final_tool_wire_list_is_byte_stable_across_multi_round_cli_surface() {
        let cache_cfg = PromptCacheConfig {
            cache_enabled: true,
            is_anthropic: true,
            cache_ttl: None,
        };
        let always_load_names = HashSet::from(["bash".to_string(), "read_file".to_string()]);
        let round_zero_current = vec![
            tool_with_parameter_insert_order("read_file", &["path", "start_line"]),
            tool_with_parameter_insert_order("aaa_dynamic", &["query", "limit"]),
            tool_with_parameter_insert_order("bash", &["cmd", "timeout"]),
        ];
        let round_zero_visible = round_zero_current.clone();
        let round_zero_sticky = stabilize_tool_schemas_for_cache(
            &round_zero_current,
            &[],
            &round_zero_visible,
            strict_history_cache_capability(),
            0,
        );
        let mut round_zero_wire = round_zero_sticky.clone();
        annotate_tool_schemas_for_cache(&mut round_zero_wire, &cache_cfg, &always_load_names);

        let round_one_current = vec![
            tool_with_parameter_insert_order("bash", &["timeout", "cmd"]),
            tool_with_parameter_insert_order("read_file", &["start_line", "path"]),
            tool_with_parameter_insert_order("aaa_dynamic", &["limit", "query"]),
        ];
        let round_one_visible = round_one_current.clone();
        let mut round_one_wire = stabilize_tool_schemas_for_cache(
            &round_one_current,
            &round_zero_sticky,
            &round_one_visible,
            strict_history_cache_capability(),
            1,
        );
        annotate_tool_schemas_for_cache(&mut round_one_wire, &cache_cfg, &always_load_names);

        assert_eq!(
            tool_names(&round_zero_wire),
            vec!["bash", "read_file", "aaa_dynamic"]
        );
        assert_eq!(tool_names(&round_one_wire), tool_names(&round_zero_wire));
        assert_eq!(
            serde_json::to_vec(&round_zero_wire).expect("round zero tools serialize"),
            serde_json::to_vec(&round_one_wire).expect("round one tools serialize"),
            "a stable CLI/provider surface must produce byte-identical final tool lists across rounds"
        );
        assert!(round_one_wire[0].get("cache_control").is_none());
        assert_eq!(
            round_one_wire[1]["cache_control"]["type"].as_str(),
            Some("ephemeral"),
            "the cache marker remains on the deterministic always-load prefix boundary"
        );
        assert!(round_one_wire[2].get("cache_control").is_none());
    }

    #[test]
    fn effective_tool_schemas_merges_priority_dedupes_and_filters_restricted() {
        let visible = vec![tool("visible_a"), tool("always_load_a"), tool("dynamic_a")];
        let always_load = vec![tool("always_load_a"), tool("always_load_b")];
        let dynamic = vec![tool("dynamic_a"), tool("dynamic_b")];
        let required = vec![tool("required_a"), tool("always_load_b")];
        let restricted = HashSet::from(["dynamic_b".to_string()]);

        let merged = filter_restricted_tool_schemas(
            effective_tool_schemas(&visible, &always_load, &dynamic, &required),
            &restricted,
        );

        assert_eq!(
            tool_names(&merged),
            vec![
                "always_load_a",
                "always_load_b",
                "required_a",
                "dynamic_a",
                "visible_a"
            ]
        );
    }

    #[test]
    fn turn_clock_crosses_local_midnight_without_rewriting_the_cached_prefix() {
        use crate::server::run::lifecycle::AgenticRunLifecycleService;
        use astra_turn_core::cache_placement::{
            CacheCapability, CacheProtocol, CacheReuseScope, VolatileDeliveryPolicy,
            VolatilePlacement,
        };
        use astra_turn_core::pipeline_config::PipelineConfig;
        use astra_turn_core::pipeline_session::PipelineSession;

        let capability = CacheCapability {
            protocol: CacheProtocol::OpenAiAutoPrefix,
            volatile_placement: VolatilePlacement::AppendOnlyUserTail,
            volatile_delivery: VolatileDeliveryPolicy::RequiredOnly,
            reuse_scope: Some(CacheReuseScope::ConversationTurns),
        };
        let cfg = PromptCacheConfig::latch("openai");
        let question = "What date was yesterday?";
        let assemble = |state: &mut AgenticLoopState, instant: &str| {
            let mut profile = serde_json::Map::new();
            AgenticRunLifecycleService::install_turn_clock(
                &mut profile,
                instant.parse().unwrap(),
                Some("Asia/Shanghai"),
            );
            let tools = vec![tool("bash")];
            let restricted = HashSet::new();
            let output = assemble_context_pipeline(LlmContextAssemblyInput {
                planning_messages: None,
                state,
                session_id: "turn-clock",
                tool_surface: ToolSurfacePlan::from_visible_tools(&tools, &restricted),
                runtime_signals: RuntimeSignals::new(&profile, None),
                cache_cfg: &cfg,
                provider: "openai",
                model_name: "deepseek-v4-flash",
                context_window: Some(100_000),
                max_completion_tokens: Some(4096),
                cache_capability: Some(capability),
                responses_reasoning_history: None,
                user_content: question,
                query_source: "test",
            })
            .unwrap();
            let stable = output.system_messages.clone();
            let wire = assemble_wire_messages(LlmWireAssemblyInput {
                artifact_recovery_route:
                    crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
                system_messages: output.system_messages,
                volatile_preamble: output.volatile_preamble,
                compacted_messages: output.messages,
                state,
                thinking: &astra_turn_core::thinking_config::ThinkingConfig::Off,
                session_id: "turn-clock",
                provider: "openai",
                model_name: "deepseek-v4-flash",
                cache_capability: Some(capability),
                cache_cfg: &cfg,
            })
            .unwrap();
            (stable, wire)
        };
        for restore in [false, true] {
            let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
            state.pipeline_session = Some(PipelineSession::new_with_current_date(
                PipelineConfig::default(),
                "2026-11-26",
            ));
            state.messages = vec![json!({"role": "user", "content": question})];
            let (first_prefix, first) = assemble(&mut state, "2026-11-26T15:59:00Z");
            state.commit_volatile_attempt_lease();
            assert!(!json!(first_prefix).to_string().contains("2026-11-26"));
            assert!(
                json!(first)
                    .to_string()
                    .contains("2026-11-26T23:59:00+08:00")
            );
            if restore {
                let snapshot = state
                    .pipeline_session
                    .as_ref()
                    .unwrap()
                    .snapshot_full_state();
                state.pipeline_session = Some(PipelineSession::from_snapshot(
                    PipelineConfig::default(),
                    snapshot,
                    "2026-11-27",
                ));
            }
            state
                .messages
                .push(json!({"role": "assistant", "content": "November 25"}));
            state
                .messages
                .push(json!({"role": "user", "content": question}));
            state.session_turn += 1;
            let history = state.messages.clone();
            let (second_prefix, second) = assemble(&mut state, "2026-11-26T16:01:00Z");
            assert_eq!(first_prefix, second_prefix);
            assert!(state.messages.starts_with(&history));
            assert!(second.starts_with(&first));
            assert!(
                json!(&second[first.len()..])
                    .to_string()
                    .contains("2026-11-27T00:01:00+08:00")
            );
            state.restore_volatile_attempt_lease();
            let (_, retry) = assemble(&mut state, "2026-11-26T16:01:00Z");
            state.commit_volatile_attempt_lease();
            assert_eq!(second, retry);
        }
    }

    #[test]
    fn assemble_context_pipeline_keeps_required_runtime_system_context_for_strict_history() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.session_turn = 1;
        state
            .messages
            .push(json!({"role": "user", "content": "which model are you?"}));
        let history_before = state.messages.clone();
        let runtime_policy =
            "Terminal Control Policy: the delegated action must be first and terminal.";
        let mut edge_profile = serde_json::Map::new();
        edge_profile.insert(
            astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS
                .to_string(),
            json!([runtime_policy]),
        );
        edge_profile.insert(
            astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_VOLATILE_TEXTS
                .to_string(),
            json!(["## Volatile\nmust be suppressed"]),
        );
        let visible_tools = vec![tool("bash"), tool("agent")];
        let restricted_tools = HashSet::new();
        let cache_cfg = PromptCacheConfig {
            cache_enabled: false,
            is_anthropic: false,
            cache_ttl: None,
        };
        let strict_history = astra_turn_core::cache_placement::CacheCapability {
            protocol: astra_turn_core::cache_placement::CacheProtocol::StrictHistoryMatch,
            volatile_placement:
                astra_turn_core::cache_placement::VolatilePlacement::CurrentUserOnly,
            volatile_delivery:
                astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
            reuse_scope: None,
        };

        let output = assemble_context_pipeline(LlmContextAssemblyInput {
            planning_messages: None,
            state: &mut state,
            session_id: "sid-deepseek",
            tool_surface: ToolSurfacePlan::from_visible_tools(&visible_tools, &restricted_tools),
            runtime_signals: RuntimeSignals::new(&edge_profile, None),
            cache_cfg: &cache_cfg,
            provider: "openai",
            model_name: "deepseek-v4-pro-official(thinking:high)",
            context_window: Some(1_000_000),
            max_completion_tokens: Some(64_000),
            cache_capability: Some(strict_history),
            responses_reasoning_history: None,
            user_content: "which model are you?",
            query_source: "test",
        })
        .expect("context pipeline should assemble");

        let primary_text = output
            .system_messages
            .first()
            .and_then(|msg| msg.get("content"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        assert!(
            !primary_text.contains("Model: deepseek-v4-pro-official(thinking:high)"),
            "runtime model identity must stay out of the strict-history prefix: {primary_text}"
        );
        assert!(!primary_text.contains("via openai"));
        assert!(
            !primary_text.contains("must be suppressed"),
            "ordinary volatile content must stay out of strict-history stable prompt: {primary_text}"
        );
        assert!(
            primary_text.contains("## Tool Availability Protocol"),
            "strict-history providers must retain the generic typed availability contract: {primary_text}"
        );
        assert!(
            !primary_text.contains("<deferred-tools>")
                && !primary_text.contains("## Durable Work")
                && !primary_text.contains("`start_work` is the first tool call"),
            "the prompt must not advertise deferred or Work capabilities absent from the admitted tool surface: {primary_text}"
        );
        assert_eq!(
            output.volatile_preamble.len(),
            1,
            "strict-history placement suppresses all ordinary dynamic context"
        );
        assert!(output.volatile_preamble.iter().all(|message| {
            !message
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .contains("Model:")
        }));
        let required_context = output
            .volatile_preamble
            .iter()
            .find(|message| crate::turn::wire_assembly::is_required_runtime_preamble(message))
            .expect("required runtime context must remain independently typed");
        assert_eq!(
            required_context["role"].as_str(),
            Some("system"),
            "required control policy must remain runtime-owned before provider wire adaptation"
        );
        assert_eq!(
            required_context["content"].as_str(),
            Some(runtime_policy),
            "required control policy must survive strict-history suppression"
        );
        assert_eq!(
            state.messages, history_before,
            "required runtime policy must not enter persistent conversation history"
        );
        assert_eq!(
            output.messages, history_before,
            "normal-pressure pipeline output must preserve the conversation history"
        );
        assert_eq!(
            output.breakdown.total_tokens,
            output
                .system_messages
                .iter()
                .map(estimate_json_tokens)
                .fold(0_u32, u32::saturating_add),
            "stable system prompt telemetry must not absorb volatile runtime bytes"
        );
        assert_eq!(output.manifest_trace.volatile_preamble_count, 1);
        assert_eq!(
            output.manifest_trace.volatile_preamble_tokens,
            output
                .volatile_preamble
                .iter()
                .map(estimate_json_tokens)
                .fold(0_u32, u32::saturating_add),
            "volatile prompt telemetry must use the same typed JSON estimator"
        );
        assert_eq!(
            output.manifest_trace.system_prompt_tokens,
            output.breakdown.total_tokens
        );
        assert!(state.messages.iter().all(|message| {
            !message
                .get("content")
                .and_then(Value::as_str)
                .is_some_and(|content| content.contains(runtime_policy))
        }));
        let manifest_context_window =
            output.manifest_trace.to_json()["model_context_window_tokens"].clone();

        let wire = crate::turn::wire_assembly::assemble_llm_messages_with_cache_capability(
            output.system_messages,
            output.volatile_preamble,
            Vec::new(),
            output.messages,
            &crate::turn::wire_assembly::PostCompactAttachments::default(),
            "sid-deepseek",
            "openai",
            "deepseek-v4-pro-official(thinking:high)",
            &astra_turn_core::thinking_config::ThinkingConfig::Off,
            Some(strict_history),
            &cache_cfg,
        );
        assert!(
            wire.iter().any(|message| {
                message
                    .get("content")
                    .and_then(Value::as_str)
                    .is_some_and(|content| content.contains(runtime_policy))
            }),
            "required control policy must reach the strict-history provider wire: {wire:#?}"
        );
        assert!(
            wire.iter().any(
                |message| message
                    .get("content")
                    .and_then(Value::as_str)
                    .is_some_and(|text| text
                        .contains("the first native call is `agent(action=\"spawn\", ...)`"))
            ),
            "ordinary delegation guidance must survive strict-history wire assembly"
        );
        assert_eq!(
            wire.last(),
            Some(&json!({"role": "user", "content": "which model are you?"}))
        );
        assert!(
            wire[..wire.len() - 1]
                .iter()
                .all(|message| { message.get("role").and_then(Value::as_str) == Some("system") })
        );
        assert_eq!(
            state.messages, history_before,
            "wire assembly must not persist required runtime policy as user history"
        );
        assert_eq!(
            manifest_context_window,
            json!(1_000_000),
            "context assembly must use registry context_window, not model-name heuristics or 200K default"
        );
    }

    #[test]
    fn assemble_context_pipeline_rejects_missing_pipeline_session() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.pipeline_session = None;
        state
            .messages
            .push(json!({"role": "user", "content": "hello"}));
        let edge_profile = serde_json::Map::new();
        let visible_tools = vec![tool("bash")];
        let restricted_tools = HashSet::new();
        let cache_cfg = PromptCacheConfig {
            cache_enabled: false,
            is_anthropic: false,
            cache_ttl: None,
        };

        let err = match assemble_context_pipeline(LlmContextAssemblyInput {
            planning_messages: None,
            state: &mut state,
            session_id: "sid-missing-pipeline",
            tool_surface: ToolSurfacePlan::from_visible_tools(&visible_tools, &restricted_tools),
            runtime_signals: RuntimeSignals::new(&edge_profile, None),
            cache_cfg: &cache_cfg,
            provider: "openai",
            model_name: "gpt-4",
            context_window: Some(200_000),
            max_completion_tokens: Some(16_384),
            cache_capability: None,
            responses_reasoning_history: None,
            user_content: "hello",
            query_source: "test",
        }) {
            Ok(_) => panic!("missing pipeline session must be a lifecycle error"),
            Err(err) => err,
        };

        assert_eq!(err.kind, astra_core::ErrorKind::InvalidRequest);
        assert!(
            err.message.contains("pipeline_session missing"),
            "error must identify the lifecycle invariant, got {err}"
        );
    }

    #[test]
    fn assemble_wire_messages_uses_one_stable_focus_policy() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.message = "相关的测试够硬核吗？".to_string();
        state.user_intent = state.message.clone();
        state.session_turn = 7;
        state.llm_rounds_completed = 3;
        state.messages = vec![
            json!({"role": "user", "content": "一共多少 changes？"}),
            json!({"role": "assistant", "content": "148 files"}),
            json!({"role": "user", "content": "相关的测试够硬核吗？"}),
        ];
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let cache_cfg = PromptCacheConfig::latch("openai");

        let messages = assemble_wire_messages(LlmWireAssemblyInput {
            artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
            system_messages: vec![json!({"role": "system", "content": "sys"})],
            volatile_preamble: Vec::new(),
            compacted_messages: state.messages.clone(),
            state: &mut state,
            thinking: &thinking,
            session_id: "sid",
            provider: "openai",
            model_name: "gpt-4",
            cache_capability: None,
            cache_cfg: &cache_cfg,
        })
        .unwrap();

        let user_text = messages
            .iter()
            .filter(|message| message.get("role").and_then(Value::as_str) == Some("user"))
            .map(message_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(user_text.contains("相关的测试够硬核吗"));
        assert_eq!(
            messages.last().unwrap(),
            &json!({"role": "user", "content": "相关的测试够硬核吗？"})
        );
        let focus_policy = message_text(&messages[0]);
        assert_eq!(messages[0]["role"], "system");
        assert!(focus_policy.contains("active_turn_focus_policy.v1"));
        assert!(!focus_policy.contains(&state.message));
        assert!(!focus_policy.contains("一共多少 changes？"));
        assert!(
            messages
                .iter()
                .all(|message| !message_text(message).contains("<runtime-required-context>"))
        );
        assert!(state.volatile_pending.is_empty());
    }

    #[test]
    fn active_focus_cost_is_bounded_independently_of_user_input_size() {
        for text in [
            "short request".to_string(),
            "bounded input data ".repeat(5_000),
        ] {
            for round in [0, 3] {
                let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
                state.message = text.clone();
                state.user_intent = text.clone();
                state.current_round_index = round;
                state.messages = vec![json!({"role":"user", "content":text})];
                let original = state.messages.clone();
                let canonical_bytes = serde_json::to_vec(&original).unwrap().len();
                let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
                let cache_cfg = PromptCacheConfig::latch("openai");
                let wire = assemble_wire_messages(LlmWireAssemblyInput {
                    artifact_recovery_route:
                        crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
                    system_messages: vec![json!({"role":"system", "content":"stable contract"})],
                    volatile_preamble: Vec::new(),
                    compacted_messages: original.clone(),
                    state: &mut state,
                    thinking: &thinking,
                    session_id: "focus-bound",
                    provider: "openai",
                    model_name: "deployment-alias",
                    cache_capability: None,
                    cache_cfg: &cache_cfg,
                })
                .unwrap();
                assert_eq!(state.messages, original);
                assert_eq!(
                    wire.iter()
                        .filter(|m| astra_turn_types::is_human_user_message(m))
                        .collect::<Vec<_>>(),
                    original.iter().collect::<Vec<_>>()
                );
                assert!(serde_json::to_vec(&wire).unwrap().len() <= canonical_bytes + 2_048);
                assert!(state.volatile_pending.is_empty());
                assert!(wire.iter().any(|message| {
                    message.get("role").and_then(Value::as_str) == Some("system")
                        && message_text(message).contains("active_turn_focus_policy.v1")
                }));
            }
        }
    }

    fn projected_request(
        messages: &[Value],
        compacted_messages: Vec<Value>,
        provider: &str,
    ) -> Value {
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.messages = messages.to_vec();
        let cache_cfg = PromptCacheConfig::latch(provider);
        let wire = assemble_wire_messages(LlmWireAssemblyInput {
            artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
            system_messages: vec![json!({"role":"system", "content":"stable"})],
            volatile_preamble: Vec::new(),
            compacted_messages,
            state: &mut state,
            thinking: &thinking,
            session_id: "projection-session",
            provider,
            model_name: "fixture-model",
            cache_capability: None,
            cache_cfg: &cache_cfg,
        })
        .unwrap();
        assert_eq!(
            state.messages, messages,
            "request projection changed canonical history"
        );
        crate::turn::llm::client::build_provider_request_body(
            &wire,
            &[],
            "fixture-model",
            provider,
            Some(1024),
            None,
            false,
            &thinking,
        )
    }

    #[test]
    fn plain_text_prefix_survives_budget_changes_and_history_trimming() {
        use crate::turn::cloud::compaction::compact_tiered_impl;
        use astra_turn_core::compaction_types::CompactionTier;
        let mut history = vec![json!({"role":"user","content":"run the task"})];
        let observation = "repeated tool output ".repeat(24);
        let project = |messages: &[Value], tier| {
            let compacted = compact_tiered_impl(messages, 1, tier, None);
            let body = projected_request(messages, compacted.messages, "openai");
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|msg| matches!(msg["role"].as_str(), Some("assistant" | "tool")))
                .cloned()
                .collect::<Vec<_>>()
        };
        let mut previous = Vec::new();
        for index in 0..4 {
            let id = format!("canonical-{index}");
            history.extend([
                json!({"role":"assistant","tool_calls":[{"id":id,"type":"function",
                    astra_turn_core::tool::args::shape::PROVIDER_TOOL_CALL_ID_FIELD:format!("wire-{index}"),
                    "function":{"name":"invoke_tool","arguments":r#"{"name":"write_file","arguments":{}}"#}}]}),
                json!({"role":"tool","tool_call_id":id,"content":observation}),
            ]);
            let normal = project(&history, CompactionTier::Normal);
            let pressure = project(&history, CompactionTier::CompactHistory);
            assert_eq!(
                normal, pressure,
                "budget changed the provider-visible prefix"
            );
            assert!(normal.starts_with(&previous));
            assert_eq!(normal[1]["content"], observation);
            if index > 0 {
                assert_eq!(
                    normal.last().unwrap()["content"],
                    "[identical output retained in tool result wire-0, occurrence 1]"
                );
            }
            previous = normal;
        }
        let trimmed = [&history[..1], &history[3..]].concat();
        let rebuilt = project(&trimmed, CompactionTier::CompactHistory);
        assert_eq!(rebuilt[1]["content"], observation);
        assert_eq!(
            rebuilt[3]["content"],
            "[identical output retained in tool result wire-1, occurrence 1]"
        );
    }

    #[test]
    fn repeated_artifact_windows_are_projected_once_and_survive_history_trimming() {
        use astra_turn_core::tool_result_storage as storage;
        let dir = tempfile::tempdir().unwrap();
        let source = storage::persist_tool_result_with_descriptor(
            dir.path(),
            "run-1",
            "source",
            "reader",
            &"source evidence ".repeat(9_000),
        )
        .unwrap();
        let artifact = storage::session_tool_result_artifact_uri_for_descriptor(&source.descriptor);
        let args = json!({"artifact":artifact, "offset":65000, "max_bytes":35000});
        let mut history = vec![json!({"role":"user", "content":"inspect the artifact"})];
        let mut window = String::new();
        let request = |messages: &[Value], provider: &str| {
            projected_request(messages, messages.to_vec(), provider)
        };
        let mut previous: Option<Vec<Value>> = None;
        for index in 0..3 {
            // Each call reads the actual artifact and persists its own result;
            // projection must not bypass either execution or recovery.
            let result = storage::resolve_session_tool_result_artifact_request(dir.path(), &args)
                .unwrap()
                .unwrap();
            if index == 0 {
                window = result.clone();
            } else {
                assert_eq!(result, window);
            }
            assert!(result.contains("Bytes: [65000..100000)"));
            let id = format!("canonical-{index}");
            let persisted = storage::persist_tool_result_with_descriptor(
                dir.path(),
                "run-1",
                &id,
                "introspect",
                &result,
            )
            .unwrap();
            let mut message = json!({"role":"tool", "tool_call_id":id, "content":result});
            storage::mark_tool_result_run_id(&mut message, Some("run-1")).unwrap();
            storage::mark_tool_result_artifact_descriptor(
                &mut message,
                Some(&persisted.descriptor),
            )
            .unwrap();
            history.extend([
                json!({"role":"assistant", "tool_calls":[{"id":id, "type":"function",
                    astra_turn_core::tool::args::shape::PROVIDER_TOOL_CALL_ID_FIELD:format!("provider-{index}"),
                    "function":{"name":"introspect", "arguments":args.to_string()}}]}),
                message,
            ]);
            let body = request(&history, "openai");
            let encoded = body.to_string();
            assert_eq!(encoded.matches("<tool-result-window>").count(), 1);
            if index > 0 {
                assert!(encoded.contains(
                    "[identical output retained in tool result provider-0, occurrence 1]"
                ));
            }
            // Tail-placed runtime guidance can move independently of the
            // conversation. Earlier assistant/tool messages stay byte-stable.
            let messages = body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| matches!(message["role"].as_str(), Some("assistant" | "tool")))
                .cloned()
                .collect::<Vec<_>>();
            if let Some(previous) = &previous {
                assert!(
                    messages.starts_with(previous),
                    "new results must not rewrite earlier assistant/tool messages"
                );
            }
            previous = Some(messages);
            let anthropic = request(&history, "anthropic").to_string();
            assert_eq!(anthropic.matches("<tool-result-window>").count(), 1);
        }
        // Request-local links are rebuilt from the retained full messages.
        // Removing the earlier pair must not strand the remaining evidence.
        let trimmed = [&history[..1], &history[3..]].concat();
        let body = request(&trimmed, "openai").to_string();
        assert_eq!(body.matches("<tool-result-window>").count(), 1);
        assert!(
            body.contains("[identical output retained in tool result provider-1, occurrence 1]")
        );

        // A provider may reuse an ID in another round. The model-visible
        // reference must still identify the retained occurrence unambiguously.
        let mut reused_ids = history.clone();
        for index in [1, 3, 5] {
            reused_ids[index]["tool_calls"][0]
                [astra_turn_core::tool::args::shape::PROVIDER_TOOL_CALL_ID_FIELD] = json!("reused");
        }
        let body = request(&reused_ids, "openai").to_string();
        assert_eq!(body.matches("<tool-result-window>").count(), 1);
        assert!(body.contains("[identical output retained in tool result reused, occurrence 1]"));

        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.messages = history;
        let tools = vec![tool("introspect")];
        let restricted = HashSet::new();
        let edge = Map::new();
        let cache = PromptCacheConfig::latch("openai");
        let pipeline = assemble_context_pipeline(context_contract_input(
            &mut state,
            ToolSurfacePlan::from_visible_tools(&tools, &restricted),
            RuntimeSignals::new(&edge, None),
            &cache,
        ))
        .unwrap();
        let body = request(&pipeline.messages, "openai").to_string();
        assert_eq!(body.matches("<tool-result-window>").count(), 1);
    }

    #[test]
    fn artifact_recovery_append_only_retry_is_stable_after_compaction() {
        use crate::turn::wire_assembly::ArtifactRecoveryRoute;
        use astra_turn_core::tool_result_storage as storage;
        let prepared = storage::prepare_tool_result_for_compaction(
            "run-artifact",
            "call-artifact",
            "reader",
            "retained evidence",
        )
        .unwrap();
        let mut result =
            json!({"role":"tool", "tool_call_id":"call-artifact", "content":prepared.replacement});
        storage::mark_tool_result_run_id(&mut result, Some("run-artifact")).unwrap();
        storage::mark_tool_result_artifact_descriptor(&mut result, Some(&prepared.descriptor))
            .unwrap();
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.messages = vec![
            json!({"role":"user","content":"inspect evidence"}),
            json!({"role":"assistant","tool_calls":[{"id":"call-artifact","type":"function","function":{"name":"reader","arguments":"{}"}}]}),
            result,
        ];
        let capability = astra_turn_core::cache_placement::CacheCapability {
            protocol: astra_turn_core::cache_placement::CacheProtocol::OpenAiAutoPrefix,
            volatile_placement:
                astra_turn_core::cache_placement::VolatilePlacement::AppendOnlyUserTail,
            volatile_delivery:
                astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
            reuse_scope: None,
        };
        let cache_cfg = PromptCacheConfig::from_cache_capability(Some(capability), "openai");
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let assemble = |state: &mut AgenticLoopState, route| {
            assemble_wire_messages(LlmWireAssemblyInput {
                artifact_recovery_route: route,
                system_messages: vec![json!({"role":"system","content":"stable"})],
                volatile_preamble: Vec::new(),
                compacted_messages: state.messages.clone(),
                state,
                thinking: &thinking,
                session_id: "artifact-session",
                provider: "openai",
                model_name: "deployment",
                cache_capability: Some(capability),
                cache_cfg: &cache_cfg,
            })
            .unwrap()
        };
        let first = assemble(&mut state, ArtifactRecoveryRoute::Deferred);
        let history_after_first = state.messages.clone();
        let second = assemble(&mut state, ArtifactRecoveryRoute::Deferred);
        assert_eq!(
            first, second,
            "same-attempt retry must preserve exact wire bytes"
        );
        assert_eq!(
            state.messages, history_after_first,
            "retry must not append another guide"
        );
        assert_eq!(
            state
                .messages
                .iter()
                .filter(|message| astra_turn_types::runtime_authority_kind(message)
                    == Some("artifact_recovery"))
                .count(),
            1
        );
        state
            .messages
            .push(json!({"role":"assistant","content":"Need more evidence."}));
        state.current_round_index += 1;
        let prefix = state.messages.clone();
        let changed = assemble(&mut state, ArtifactRecoveryRoute::Unavailable);
        assert!(
            state.messages.starts_with(&prefix),
            "new decision must not rewrite the cache prefix"
        );
        assert_eq!(
            state.messages.len(),
            prefix.len() + 1,
            "one new authority frame per decision"
        );
        let latest = state.messages.last().unwrap();
        assert_eq!(
            astra_turn_types::runtime_authority_kind(latest),
            Some("artifact_recovery")
        );
        assert!(
            serde_json::to_string(latest)
                .unwrap()
                .contains("no authorized reader")
        );
        assert_eq!(
            changed,
            assemble(&mut state, ArtifactRecoveryRoute::Unavailable)
        );
    }

    #[test]
    fn failed_wire_assembly_restores_pending_authority_transactionally() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.current_round_index = 1;
        state.message = "finish".to_string();
        state.messages = vec![json!({"role": "user", "content": "finish"})];
        state.push_volatile_payload(
            crate::turn::agentic_loop::host::VolatileKind::FinalAnswerSettlement,
            json!({"reason": "post_mutation_observation_required"}),
        );
        let pending_before = state.volatile_pending.clone();
        let canonical_before = state.messages.clone();
        let capability = astra_turn_core::cache_placement::CacheCapability {
            protocol: astra_turn_core::cache_placement::CacheProtocol::OpenAiAutoPrefix,
            volatile_placement:
                astra_turn_core::cache_placement::VolatilePlacement::AppendOnlyUserTail,
            volatile_delivery:
                astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
            reuse_scope: None,
        };
        let cache_cfg = PromptCacheConfig::from_cache_capability(Some(capability), "openai");
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let malformed = crate::turn::wire_assembly::runtime_system_context_message(
            "missing typed authority kind",
            true,
        )
        .unwrap();

        let error = assemble_wire_messages(LlmWireAssemblyInput {
            artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
            system_messages: vec![json!({"role": "system", "content": "sys"})],
            volatile_preamble: vec![malformed],
            compacted_messages: state.messages.clone(),
            state: &mut state,
            thinking: &thinking,
            session_id: "sid",
            provider: "openai",
            model_name: "alias",
            cache_capability: Some(capability),
            cache_cfg: &cache_cfg,
        })
        .unwrap_err();
        assert_eq!(error.kind, astra_core::ErrorKind::ContractViolation);
        assert_eq!(state.messages, canonical_before);
        assert_eq!(state.volatile_pending.len(), pending_before.len());
        assert_eq!(state.volatile_pending[0].kind, pending_before[0].kind);
        assert_eq!(state.volatile_pending[0].payload, pending_before[0].payload);
        assert!(!state.volatile_pending[0].attempt_leased);

        let wire = assemble_wire_messages(LlmWireAssemblyInput {
            artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
            system_messages: vec![json!({"role": "system", "content": "sys"})],
            volatile_preamble: Vec::new(),
            compacted_messages: state.messages.clone(),
            state: &mut state,
            thinking: &thinking,
            session_id: "sid",
            provider: "openai",
            model_name: "alias",
            cache_capability: Some(capability),
            cache_cfg: &cache_cfg,
        })
        .expect("retry must retain and deliver the original authority");
        assert_eq!(state.volatile_pending.len(), 1);
        assert!(state.volatile_pending[0].attempt_leased);
        assert!(state.messages.iter().any(|message| {
            astra_turn_types::runtime_authority_kind(message) == Some("final_answer_settlement")
        }));
        assert!(wire.iter().any(|message| {
            message_text(message).contains("post_mutation_observation_required")
        }));
        state.commit_volatile_attempt_lease();
        assert!(state.volatile_pending.is_empty());
    }

    #[test]
    fn active_turn_frame_stops_at_unanswered_human_input() {
        let image =
            json!({"type": "image_url", "image_url": {"url": "data:image/png;base64,AA=="}});
        for (content, expected) in [
            (json!([image]), None),
            (
                json!([image, {"type": "text", "text": "new task"}]),
                Some("new task"),
            ),
        ] {
            let messages = [
                json!({"role": "user", "content": "old task"}),
                json!({"role": "assistant", "content": "old reply"}),
                json!({"role": "user", "content": content}),
                json!({"role": "user", "content": "continue"}),
            ];
            let frame = active_turn_frame_payload(&messages, "continue").unwrap();
            assert_eq!(
                frame["immediate_prior_user_request_preview"].as_str(),
                expected
            );
            assert!(
                frame
                    .get("immediate_prior_assistant_response_preview")
                    .is_none()
            );
        }
    }

    #[test]
    fn restored_receipts_supply_follow_up_previews_without_feedback_references() {
        use crate::turn::cloud::compaction::{
            SummaryCoverage, budgeted_summary_tail, conversation_summary_message,
            prepare_conversation_summary,
        };
        use astra_turn_core::cloud::answered_history::{ANSWERED, bind_final_answer};
        use astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics as restore;

        const FOLLOW_UP: &str = "Choose the second option";
        const RETAINED: &str = "[Assistant Summary] First is A, second is B.";
        let answer = "final answer ".repeat(3_000);
        let mut opening = json!({"role":"user","content":"Which option is better?"});
        astra_turn_types::mark_run_user_input(&mut opening, "settled-run", true);
        let mut response = json!({"role":"assistant","content":answer.clone()});
        bind_final_answer(&mut response, "settled-run", &answer);
        let source = vec![opening, response];
        assert_eq!(
            budgeted_summary_tail(&source, 32_000, 1, &[], SummaryCoverage::Semantic),
            0
        );
        let summary = conversation_summary_message(
            2,
            "### Primary Request\nCompare the options\n### Pending Tasks\nNone\n### Current Work\nOption comparison completed\n### Current State\n[Reply 1] First is A, second is B.",
        );
        let (candidate, _) =
            prepare_conversation_summary(&source, 2, summary, 0, 32_000, None, None).unwrap();
        let mut history = restore(candidate.messages).unwrap();
        assert_eq!(history[0][ANSWERED], RETAINED);
        history.push(json!({"role":"user","content":FOLLOW_UP}));

        let frame = active_turn_frame_payload(&history, FOLLOW_UP).unwrap();
        assert_eq!(
            frame["immediate_prior_assistant_response_preview"],
            RETAINED
        );
        let judge = crate::turn::agentic::turn_intent::build_turn_intent_judge_context(
            &history,
            FOLLOW_UP,
            FOLLOW_UP,
            2,
            &[],
            &Default::default(),
        );
        assert_eq!(judge.prior_assistant_message.as_deref(), Some(RETAINED));
        assert!(judge.has_prior_assistant_turn);
        assert!(judge.source.unwrap().feedback_response.is_none());

        let mut omitted =
            json!({"role":"user","content":"Latest question with no retained answer"});
        astra_turn_types::mark_run_user_input(&mut omitted, "omitted-run", true);
        omitted[ANSWERED] = json!("[Answer omitted]");
        let history = vec![
            json!({"role":"user","content":"Older question"}),
            json!({"role":"assistant","content":"Older answer must not be reused"}),
            omitted,
            json!({"role":"user","content":FOLLOW_UP}),
        ];
        let frame = active_turn_frame_payload(&history, FOLLOW_UP).unwrap();
        assert!(
            frame
                .get("immediate_prior_assistant_response_preview")
                .is_none()
        );
        let judge = crate::turn::agentic::turn_intent::build_turn_intent_judge_context(
            &history,
            FOLLOW_UP,
            FOLLOW_UP,
            3,
            &[],
            &Default::default(),
        );
        assert_eq!(judge.prior_assistant_message, None);
        assert!(!judge.has_prior_assistant_turn);
        assert!(judge.source.unwrap().feedback_response.is_none());
    }

    #[test]
    fn active_turn_frame_anchors_elliptical_follow_up_to_immediate_exchange() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.message = "问题总结？".to_string();
        state.session_turn = 9;
        state.messages = vec![
            json!({"role": "user", "content": "分析整个 task 系统"}),
            json!({"role": "assistant", "content": "旧话题分析"}),
            json!({"role": "user", "content": "不要修改，只读 review uncommitted changes"}),
            json!({"role": "assistant", "content": "发现 cursor pagination 和测试覆盖问题"}),
            json!({"role": "user", "content": "问题总结？"}),
        ];
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let cache_capability = strict_history_cache_capability();
        let cache_cfg = PromptCacheConfig::from_cache_capability(Some(cache_capability), "openai");
        let messages = assemble_wire_messages(LlmWireAssemblyInput {
            artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
            system_messages: vec![json!({"role": "system", "content": "sys"})],
            volatile_preamble: Vec::new(),
            compacted_messages: state.messages.clone(),
            state: &mut state,
            thinking: &thinking,
            session_id: "sid",
            provider: "openai",
            model_name: "deployment-alias",
            cache_capability: Some(cache_capability),
            cache_cfg: &cache_cfg,
        })
        .unwrap();

        assert_eq!(
            messages.last(),
            Some(&json!({"role": "user", "content": "问题总结？"})),
            "runtime focus context must not be appended to user speech"
        );
        let focus_policy = messages
            .iter()
            .rev()
            .find(|message| {
                message.get("role").and_then(Value::as_str) == Some("system")
                    && message_text(message).contains("<runtime-focus-policy>")
            })
            .map(message_text)
            .expect("stable strict-history focus policy");
        assert!(focus_policy.contains("immediately preceding user-assistant exchange"));
        assert!(focus_policy.contains("explicitly broadens the scope"));
        assert!(!focus_policy.contains("问题总结？"));
        assert!(!focus_policy.contains("不要修改，只读 review uncommitted changes"));
        assert!(messages.iter().any(|message| {
            message.get("role").and_then(Value::as_str) == Some("user")
                && message_text(message) == "不要修改，只读 review uncommitted changes"
        }));
    }

    #[test]
    fn active_turn_frame_is_canonical_once_per_human_turn() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.messages = vec![
            json!({"role": "user", "content": "investigate the old issue"}),
            json!({"role": "assistant", "content": "old issue findings"}),
            json!({"role": "user", "content": "summarize the current issue"}),
        ];

        enqueue_active_turn_frame(&mut state, "summarize the current issue");
        let first = state
            .volatile_pending
            .iter()
            .find(|injection| {
                injection.kind == crate::turn::agentic_loop::host::VolatileKind::ActiveTurnFrame
            })
            .expect("first human turn gets one active frame")
            .clone();
        assert_eq!(first.round_index, 0);
        assert_eq!(first.payload["schema"], "active_turn_frame.v1");
        assert_eq!(
            first.payload["latest_user_message_preview"],
            "summarize the current issue"
        );
        assert_eq!(first.payload["latest_user_message_truncated"], false);
        assert_eq!(
            first.payload["immediate_prior_user_request_preview"],
            "investigate the old issue"
        );
        assert_eq!(
            first.payload["immediate_prior_assistant_response_preview"],
            "old issue findings"
        );

        // Context-memory reruns in the same provider round replace the
        // singleton with the same payload instead of stacking prompt noise.
        enqueue_active_turn_frame(&mut state, "summarize the current issue");
        assert_eq!(
            state
                .volatile_pending
                .iter()
                .filter(|injection| {
                    injection.kind == crate::turn::agentic_loop::host::VolatileKind::ActiveTurnFrame
                })
                .count(),
            1
        );
        assert_eq!(state.volatile_pending[0].payload, first.payload);

        // Later tool rounds already have the current goal in canonical
        // history and must not mint a second frame.
        state.current_round_index = 1;
        enqueue_active_turn_frame(&mut state, "summarize the current issue");
        assert_eq!(state.volatile_pending.len(), 1);
        assert_eq!(state.volatile_pending[0].payload, first.payload);
    }

    #[test]
    fn active_turn_frame_projects_to_append_only_runtime_authority() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.messages = vec![
            json!({"role": "user", "content": "investigate the old issue"}),
            json!({"role": "assistant", "content": "old issue findings"}),
            json!({"role": "user", "content": "summarize the current issue"}),
        ];
        enqueue_active_turn_frame(&mut state, "summarize the current issue");

        let capability = astra_turn_core::cache_placement::CacheCapability {
            protocol: astra_turn_core::cache_placement::CacheProtocol::OpenAiAutoPrefix,
            volatile_placement:
                astra_turn_core::cache_placement::VolatilePlacement::AppendOnlyUserTail,
            volatile_delivery:
                astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
            reuse_scope: Some(astra_turn_core::cache_placement::CacheReuseScope::ConversationTurns),
        };
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let wire = assemble_wire_messages(LlmWireAssemblyInput {
            artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
            system_messages: vec![json!({"role": "system", "content": "stable"})],
            volatile_preamble: Vec::new(),
            compacted_messages: state.messages.clone(),
            state: &mut state,
            thinking: &thinking,
            session_id: "active-frame-append-only",
            provider: "openai",
            model_name: "deepseek-v4-flash",
            cache_capability: Some(capability),
            cache_cfg: &PromptCacheConfig::latch("openai"),
        })
        .expect("append-only active frame must assemble");

        let frame = state
            .messages
            .iter()
            .find(|message| {
                astra_turn_types::runtime_authority_kind(message) == Some("active_turn_frame")
            })
            .expect("append-only frame persisted in canonical history");
        assert_eq!(frame["role"], "user");
        assert_eq!(
            astra_turn_types::runtime_authority_lifetime(frame),
            Some(astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn)
        );
        assert!(!astra_turn_types::is_human_user_message(frame));
        assert!(wire.iter().any(|message| {
            astra_turn_types::runtime_authority_kind(message) == Some("active_turn_frame")
        }));
        assert!(wire.iter().any(|message| {
            message_text(message).contains("immediate_prior_assistant_response_preview")
        }));
    }

    #[test]
    fn active_turn_frame_reuses_immutable_context_after_failed_retry_and_history_trim() {
        let long_current = format!(
            "Keep workspace α. {} keep this scope and disable tools at the end",
            "x".repeat(2_200)
        );
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.messages = vec![
            json!({"role": "user", "content": "investigate the old issue"}),
            json!({"role": "assistant", "content": "old issue findings"}),
            json!({"role": "user", "content": long_current}),
        ];
        enqueue_active_turn_frame(&mut state, &long_current);
        let original = state.volatile_pending[0].payload.clone();
        assert_eq!(original["latest_user_message_truncated"], true);
        let preview = original["latest_user_message_preview"].as_str().unwrap();
        assert!(preview.starts_with("Keep workspace α."));
        assert!(preview.ends_with("disable tools at the end"));
        assert!(preview.chars().count() <= MESSAGE_PREVIEW_MAX_CHARS);
        assert_eq!(
            state
                .messages
                .last()
                .and_then(|message| message.get("content")),
            Some(&Value::String(long_current.clone())),
            "the full current request remains in canonical conversation history"
        );
        assert_eq!(
            original["canonical_source"], "conversation_history",
            "the bounded field must identify itself as a non-authoritative preview"
        );

        state.lease_volatile_pending().expect("lease first attempt");
        state.restore_volatile_attempt_lease();
        state.messages.truncate(1);
        state
            .messages
            .push(json!({"role": "user", "content": long_current}));
        enqueue_active_turn_frame(&mut state, &long_current);
        assert_eq!(state.volatile_pending.len(), 1);
        assert_eq!(
            state.volatile_pending[0].payload, original,
            "retry must reuse the exact frame instead of rebuilding from trimmed history"
        );

        let append_only = astra_turn_core::cache_placement::CacheCapability {
            protocol: astra_turn_core::cache_placement::CacheProtocol::OpenAiAutoPrefix,
            volatile_placement:
                astra_turn_core::cache_placement::VolatilePlacement::AppendOnlyUserTail,
            volatile_delivery:
                astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
            reuse_scope: Some(astra_turn_core::cache_placement::CacheReuseScope::ConversationTurns),
        };
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let _wire = assemble_wire_messages(LlmWireAssemblyInput {
            artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
            system_messages: vec![json!({"role": "system", "content": "stable"})],
            volatile_preamble: Vec::new(),
            compacted_messages: state.messages.clone(),
            state: &mut state,
            thinking: &thinking,
            session_id: "active-frame-canonical",
            provider: "openai",
            model_name: "deepseek-v4-flash",
            cache_capability: Some(append_only),
            cache_cfg: &PromptCacheConfig::latch("openai"),
        })
        .expect("append-only frame must commit after retry");
        let canonical = state
            .messages
            .iter()
            .find(|message| {
                astra_turn_types::runtime_authority_kind(message) == Some("active_turn_frame")
            })
            .expect("committed active frame")
            .clone();
        state.messages = vec![
            json!({"role": "user", "content": long_current}),
            canonical.clone(),
        ];
        state.volatile_pending.clear();
        enqueue_active_turn_frame(&mut state, &long_current);
        assert!(state.volatile_pending.is_empty());
        assert!(state.messages.iter().any(|message| message == &canonical));

        state.current_round_index = 0;
        state
            .messages
            .push(json!({"role": "assistant", "content": "done"}));
        state
            .messages
            .push(json!({"role": "user", "content": "new request"}));
        state.volatile_pending.clear();
        enqueue_active_turn_frame(&mut state, "new request");
        assert_eq!(state.volatile_pending.len(), 1);
        assert_ne!(state.volatile_pending[0].payload, original);
        assert_eq!(
            state.volatile_pending[0].payload["latest_user_message_preview"],
            "new request"
        );
    }

    #[test]
    fn edge_profile_advisory_delivery_respects_cache_capability() {
        fn provider_messages(
            frame_value: &str,
            cache_cap: astra_turn_core::cache_placement::CacheCapability,
        ) -> Vec<Value> {
            let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
            state.messages = vec![
                json!({"role": "user", "content": "review the current change"}),
                json!({"role": "assistant", "content": "I found one issue"}),
                json!({"role": "user", "content": "summarize it"}),
            ];
            let mut edge_profile = serde_json::Map::new();
            edge_profile.insert(
                astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS
                    .to_string(),
                json!([
                    astra_turn_core::chat_turn_edge_profile::RuntimeVolatileInjection {
                        kind: "active_turn_frame".to_string(),
                        delivery_class: astra_turn_core::chat_turn_edge_profile::VolatileDeliveryClass::RequiredContext,
                        payload: json!({"latest_user_message": frame_value, "turn_id": frame_value}),
                        round_index: 1,
                        authority_lifetime: None,
                    },
                    astra_turn_core::chat_turn_edge_profile::RuntimeVolatileInjection {
                        kind: "active_workspace".to_string(),
                        delivery_class: astra_turn_core::chat_turn_edge_profile::VolatileDeliveryClass::RequiredContext,
                        payload: json!(format!("workspace snapshot: {frame_value}")),
                        round_index: 1,
                        authority_lifetime: Some(astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn),
                    },
                    astra_turn_core::chat_turn_edge_profile::RuntimeVolatileInjection {
                        kind: "policy_advisory".to_string(),
                        delivery_class: astra_turn_core::chat_turn_edge_profile::VolatileDeliveryClass::AdvisoryEvidence,
                        payload: json!({"revision": 3, "instruction": frame_value}),
                        round_index: 1,
                        authority_lifetime: None,
                    }
                ]),
            );
            let visible_tools = vec![tool("bash")];
            let restricted_tools = HashSet::new();
            let cache_cfg = PromptCacheConfig::latch("openai");
            let output = assemble_context_pipeline(LlmContextAssemblyInput {
                planning_messages: None,
                state: &mut state,
                session_id: "sid-edge-frame",
                tool_surface: ToolSurfacePlan::from_visible_tools(
                    &visible_tools,
                    &restricted_tools,
                ),
                runtime_signals: RuntimeSignals::new(&edge_profile, None),
                cache_cfg: &cache_cfg,
                provider: "openai",
                model_name: "deepseek-v4-flash",
                context_window: Some(200_000),
                max_completion_tokens: Some(16_384),
                cache_capability: Some(cache_cap),
                responses_reasoning_history: None,
                user_content: "summarize it",
                query_source: "test",
            })
            .expect("context pipeline should assemble");
            let wire = crate::turn::wire_assembly::assemble_llm_messages_with_cache_capability(
                output.system_messages,
                output.volatile_preamble,
                Vec::new(),
                output.messages,
                &crate::turn::wire_assembly::PostCompactAttachments::default(),
                "sid-edge-frame",
                "openai",
                "deepseek-v4-flash",
                &astra_turn_core::thinking_config::ThinkingConfig::Off,
                Some(cache_cap),
                &cache_cfg,
            );
            crate::turn::llm::client::consolidate_system_messages_for_provider(
                &wire,
                "openai",
                Some(cache_cap),
            )
        }

        let strict = strict_history_cache_capability();
        let first = provider_messages("frame-alpha-dynamic-value", strict);
        let second = provider_messages("frame-beta-dynamic-value", strict);
        assert_eq!(first[0]["role"], "system");
        assert_eq!(
            first[0], second[0],
            "typed edge-profile frames must not alter the consolidated strict-provider prefix"
        );
        let system = message_text(&first[0]);
        assert!(system.contains("active_turn_focus_policy.v1"));
        assert!(!system.contains("frame-alpha-dynamic-value"));
        assert!(!message_text(&second[0]).contains("frame-beta-dynamic-value"));
        assert!(
            first.iter().any(|message| message_text(message)
                .contains("workspace snapshot: frame-alpha-dynamic-value")),
            "required workspace must reach strict-history provider wire"
        );
        assert!(
            first
                .iter()
                .all(|message| { !message_text(message).contains("runtime-advisory-evidence") }),
            "required-only cache capability must suppress optional advisory"
        );
        let all = astra_turn_core::cache_placement::CacheCapability {
            volatile_delivery: astra_turn_core::cache_placement::VolatileDeliveryPolicy::All,
            ..strict
        };
        let append_only = astra_turn_core::cache_placement::CacheCapability {
            volatile_placement:
                astra_turn_core::cache_placement::VolatilePlacement::AppendOnlyUserTail,
            ..all
        };
        let appended = provider_messages("frame-alpha-dynamic-value", append_only);
        let advisories = appended
            .iter()
            .map(message_text)
            .filter(|text| text.contains("runtime-advisory-evidence"))
            .collect::<Vec<_>>();
        assert_eq!(advisories.len(), 1);
        assert!(advisories[0].contains("runtime_feedback_snapshot"));
        assert!(!advisories[0].contains("runtime_context_snapshot"));

        let delivered_first = provider_messages("frame-alpha-dynamic-value", all);
        let delivered_second = provider_messages("frame-beta-dynamic-value", all);
        let advisory_index = delivered_first
            .iter()
            .position(|message| message_text(message).contains("runtime-advisory-evidence"))
            .expect("all-delivery capability must include advisory on the wire");
        assert!(
            advisory_index >= 3,
            "current-user placement must retain the preceding conversation prefix"
        );
        assert_eq!(
            delivered_first[advisory_index + 1]["role"],
            "user",
            "required active-turn context must remain after optional advisory"
        );
        assert!(message_text(&delivered_first[advisory_index + 1]).contains("active_turn_frame"));
        assert_eq!(delivered_first[advisory_index + 2]["role"], "user");
        assert!(message_text(&delivered_first[advisory_index + 2]).contains("active_workspace"));
        assert_eq!(delivered_first[advisory_index + 3]["role"], "user");
        assert_eq!(
            message_text(&delivered_first[advisory_index + 3]),
            "summarize it"
        );
        assert_eq!(
            &delivered_first[..advisory_index],
            &delivered_second[..advisory_index],
            "dynamic advisory must not churn the provider prefix before its tail"
        );
        assert!(delivered_first.iter().any(|message| {
            message_text(message).contains("runtime-advisory-evidence")
                && message_text(message).contains("frame-alpha-dynamic-value")
        }));
        assert!(delivered_second.iter().any(|message| {
            message_text(message).contains("runtime-advisory-evidence")
                && message_text(message).contains("frame-beta-dynamic-value")
        }));
        assert!(first.iter().any(|message| {
            message.get("role").and_then(Value::as_str) == Some("user")
                && message_text(message) == "summarize it"
        }));
    }

    #[test]
    fn later_tool_round_does_not_repeat_the_current_goal_frame() {
        let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
        state.message = "continue the current investigation".to_string();
        state.session_turn = 7;
        state.current_round_index = 1;
        state.messages = vec![
            json!({"role": "user", "content": state.message.clone()}),
            json!({"role": "assistant", "content": "", "tool_calls": []}),
            json!({"role": "tool", "content": "evidence", "tool_call_id": "c1"}),
        ];
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Off;
        let messages = assemble_wire_messages(LlmWireAssemblyInput {
            artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
            system_messages: vec![json!({"role": "system", "content": "sys"})],
            volatile_preamble: Vec::new(),
            compacted_messages: state.messages.clone(),
            state: &mut state,
            thinking: &thinking,
            session_id: "sid",
            provider: "openai",
            model_name: "gpt-4",
            cache_capability: None,
            cache_cfg: &PromptCacheConfig::latch("openai"),
        })
        .unwrap();

        assert!(
            messages
                .iter()
                .all(|message| !message_text(message).contains("active_turn_frame")),
            "the current goal is already in history; later rounds must not append a duplicate volatile frame"
        );
        assert!(state.volatile_pending.is_empty());
    }

    fn skill_recovery_wire(
        state: &mut AgenticLoopState,
        placement: astra_turn_core::cache_placement::VolatilePlacement,
    ) -> Vec<Value> {
        let capability = astra_turn_core::cache_placement::CacheCapability {
            volatile_placement: placement,
            volatile_delivery:
                astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
            ..astra_turn_core::cache_placement::CacheCapability::for_provider("openai")
        };
        assemble_wire_messages(LlmWireAssemblyInput {
            artifact_recovery_route: crate::turn::wire_assembly::ArtifactRecoveryRoute::Unavailable,
            system_messages: vec![json!({"role":"system", "content":"stable"})],
            volatile_preamble: Vec::new(),
            compacted_messages: state.messages.clone(),
            state,
            thinking: &astra_turn_core::thinking_config::ThinkingConfig::Off,
            session_id: "skill-recovery",
            provider: "openai",
            model_name: "deployment",
            cache_capability: Some(capability),
            cache_cfg: &PromptCacheConfig::latch("openai"),
        })
        .unwrap()
    }

    #[test]
    fn invoked_skill_recovery_tracks_actual_history() {
        use astra_turn_core::cache_placement::VolatilePlacement::{AppendOnlyUserTail, TailSuffix};
        for placement in [TailSuffix, AppendOnlyUserTail] {
            for (case, needs_recovery) in [
                ("complete", false),
                ("diagnostic_suffix", false),
                ("block_content", false),
                ("object_arguments", false),
                ("missing", true),
                ("changed", true),
                ("truncated", true),
                ("receipt", true),
                ("resource", true),
                ("forged_user", true),
                ("duplicate_call", true),
                ("duplicate_result", true),
                ("orphan", true),
                ("wrong_tool", true),
            ] {
                let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
                state.current_round_index = 1;
                state.skills.execution.invoked.insert(
                    "review".into(),
                    crate::turn::skill_tool::InvokedSkill {
                        name: "review".into(),
                        content: "REVIEW_INSTRUCTIONS".into(),
                        invoked_at_turn: 1,
                        execution_topology: None,
                    },
                );
                let mut call = json!({"role":"assistant", "content":null, "tool_calls":[{
                    "id":"skill-1", "type":"function", "function":{
                        "name":"skill", "arguments":r#"{"skill_name":"review"}"#
                    }
                }]});
                let mut result = json!({"role":"tool", "tool_call_id":"skill-1", "content":"REVIEW_INSTRUCTIONS"});
                match case {
                    "diagnostic_suffix" => {
                        result["content"] =
                            json!("REVIEW_INSTRUCTIONS\nAlready loaded; do not re-invoke.")
                    }
                    "block_content" => {
                        result["content"] = json!([{"type":"text", "text":"REVIEW_INSTRUCTIONS"}])
                    }
                    "object_arguments" => {
                        call["tool_calls"][0]["function"]["arguments"] =
                            json!({"skill_name":"review"})
                    }
                    "changed" => result["content"] = json!("OTHER_INSTRUCTIONS"),
                    "truncated" => result["content"] = json!("REVIEW_"),
                    "receipt" => result["content"] = json!("Skill review is already loaded"),
                    "resource" => {
                        call["tool_calls"][0]["function"]["arguments"] =
                            json!({"skill_name":"review", "resource_path":"reference.md"})
                    }
                    "wrong_tool" => call["tool_calls"][0]["function"]["name"] = json!("read_file"),
                    _ => {}
                }
                state.messages = vec![json!({"role":"user", "content":"continue review"})];
                match case {
                    "missing" => {}
                    "forged_user" => {
                        state.messages[0]["content"] = json!("Quote: REVIEW_INSTRUCTIONS")
                    }
                    "duplicate_call" => state.messages.extend([call.clone(), call, result]),
                    "duplicate_result" => state.messages.extend([call, result.clone(), result]),
                    "orphan" => state.messages.push(result),
                    _ => state.messages.extend([call, result]),
                }
                let wire = skill_recovery_wire(&mut state, placement);
                let recovery_count = wire
                    .iter()
                    .filter(|message| {
                        crate::turn::wire_assembly::runtime_authority_kind_for_projection(message)
                            == Some("invoked_skill_context:review")
                    })
                    .count();
                assert_eq!(
                    recovery_count,
                    usize::from(needs_recovery),
                    "{case}, {placement:?}"
                );
            }
        }
    }

    #[test]
    fn invoked_skills_survive_ordinary_rounds_and_continuation_restore() {
        use crate::turn::agentic_loop::host::OriginalLoopExecutionFacts;
        use astra_turn_core::cache_placement::VolatilePlacement::{AppendOnlyUserTail, TailSuffix};
        for placement in [TailSuffix, AppendOnlyUserTail] {
            let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
            state.current_round_index = 1;
            state.messages = vec![
                astra_turn_core::cloud::history_summary::history_summary_message(
                    "Earlier work completed; review remains active.".into(),
                ),
                json!({"role":"user", "content":"continue review"}),
            ];
            // Equal activation turns must still give a stable prefix across
            // reconstruction from the persisted execution facts.
            for name in ["verify", "review"] {
                state.skills.execution.invoked.insert(
                    name.into(),
                    crate::turn::skill_tool::InvokedSkill {
                        name: name.into(),
                        content: format!("{name}_UNIQUE_INSTRUCTIONS"),
                        invoked_at_turn: 1,
                        execution_topology: None,
                    },
                );
            }
            for generation in 0..2 {
                let admitted = state.messages.clone();
                state.initialize_canonical_rewrite_proof(
                    &admitted,
                    &astra_turn_types::canonical_conversation_root(&admitted),
                    generation,
                );
                for _ in 0..2 {
                    let wire = skill_recovery_wire(&mut state, placement);
                    let delivered =
                        crate::turn::llm::client::consolidate_system_messages_for_provider(
                            &wire,
                            "openai",
                            Some(astra_turn_core::cache_placement::CacheCapability {
                                volatile_placement: placement,
                                ..astra_turn_core::cache_placement::CacheCapability::for_provider(
                                    "openai",
                                )
                            }),
                        );
                    let body = crate::turn::llm::client::build_provider_request_body(
                        &delivered,
                        &[],
                        "deployment",
                        "openai",
                        Some(256),
                        None,
                        true,
                        &astra_turn_core::thinking_config::ThinkingConfig::Off,
                    );
                    let text = body.to_string();
                    for name in ["review", "verify"] {
                        assert_eq!(
                            text.matches(&format!("{name}_UNIQUE_INSTRUCTIONS")).count(),
                            1,
                            "{placement:?}, generation {generation}"
                        );
                    }
                    assert!(
                        text.find("review_UNIQUE").unwrap() < text.find("verify_UNIQUE").unwrap()
                    );
                    state
                        .messages
                        .push(json!({"role":"assistant", "content":"Continue authorized checks"}));
                    state.current_round_index += 1;
                }
                let facts = OriginalLoopExecutionFacts::capture(&state).unwrap();
                let restored: OriginalLoopExecutionFacts =
                    serde_json::from_value(serde_json::to_value(facts).unwrap()).unwrap();
                let (mode, packs) = crate::turn::canonical_commit::canonical_commit_delta(
                    &admitted,
                    true,
                    &state.messages,
                    state.canonical_rewrite_proof(),
                    false,
                )
                .unwrap()
                .unwrap();
                assert_eq!(mode, astra_turn_types::CanonicalDeltaModeV1::Append);
                let mut committed = admitted;
                committed.extend(packs.into_iter().flatten());
                let history = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(
                    committed,
                ).unwrap();
                state = crate::turn::agentic_loop::host::make_test_loop_state();
                state.current_round_index = 3;
                state.messages = history;
                state.skills.execution = restored.skill_execution;
            }
        }
    }

    #[test]
    fn stabilize_tool_schemas_does_not_restore_currently_pruned_tools_mid_turn() {
        let visible = vec![tool("bash"), tool("read_file"), tool("git")];
        let previous = vec![tool("bash"), tool("read_file"), tool("git")];
        let current = vec![tool("bash"), tool("read_file")];

        let stabilized = stabilize_tool_schemas_for_cache(
            &current,
            &previous,
            &visible,
            astra_turn_core::cache_placement::CacheCapability {
                protocol: astra_turn_core::cache_placement::CacheProtocol::StrictHistoryMatch,
                volatile_placement:
                    astra_turn_core::cache_placement::VolatilePlacement::CurrentUserOnly,
                volatile_delivery:
                    astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
                reuse_scope: Some(
                    astra_turn_core::cache_placement::CacheReuseScope::ConversationTurns,
                ),
            },
            1,
        );

        assert_eq!(tool_names(&stabilized), vec!["bash", "read_file"]);
    }

    #[test]
    fn stabilize_tool_schemas_never_restores_a_pruned_action_branch() {
        let previous = vec![json!({
            "type": "function",
            "function": {
                "name": "agent_fanout",
                "description": "fanout",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["start", "get_results"]}
                    }
                }
            }
        })];
        let current = vec![json!({
            "type": "function",
            "function": {
                "name": "agent_fanout",
                "description": "fanout",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["get_results"]}
                    }
                }
            }
        })];

        let stabilized = stabilize_tool_schemas_for_cache(
            &current,
            &previous,
            &current,
            strict_history_cache_capability(),
            1,
        );

        assert_eq!(stabilized, current);
        assert_eq!(
            stabilized[0]["function"]["parameters"]["properties"]["action"]["enum"],
            json!(["get_results"]),
            "cache stabilization may preserve order, never stale execution authority"
        );
    }

    #[test]
    fn stabilize_tool_schemas_resets_on_first_round() {
        let visible = vec![tool("bash"), tool("read_file"), tool("git")];
        let previous = vec![tool("bash"), tool("read_file"), tool("git")];
        let current = vec![tool("bash"), tool("read_file")];

        let stabilized = stabilize_tool_schemas_for_cache(
            &current,
            &previous,
            &visible,
            astra_turn_core::cache_placement::CacheCapability {
                protocol: astra_turn_core::cache_placement::CacheProtocol::StrictHistoryMatch,
                volatile_placement:
                    astra_turn_core::cache_placement::VolatilePlacement::CurrentUserOnly,
                volatile_delivery:
                    astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
                reuse_scope: Some(
                    astra_turn_core::cache_placement::CacheReuseScope::ConversationTurns,
                ),
            },
            0,
        );

        assert_eq!(tool_names(&stabilized), vec!["bash", "read_file"]);
    }

    #[test]
    fn stabilize_tool_schemas_drops_no_longer_visible_tools() {
        let visible = vec![tool("bash"), tool("read_file")];
        let previous = vec![tool("bash"), tool("read_file"), tool("git")];
        let current = vec![tool("bash"), tool("read_file")];

        let stabilized = stabilize_tool_schemas_for_cache(
            &current,
            &previous,
            &visible,
            astra_turn_core::cache_placement::CacheCapability {
                protocol: astra_turn_core::cache_placement::CacheProtocol::StrictHistoryMatch,
                volatile_placement:
                    astra_turn_core::cache_placement::VolatilePlacement::CurrentUserOnly,
                volatile_delivery:
                    astra_turn_core::cache_placement::VolatileDeliveryPolicy::RequiredOnly,
                reuse_scope: Some(
                    astra_turn_core::cache_placement::CacheReuseScope::ConversationTurns,
                ),
            },
            1,
        );

        assert_eq!(tool_names(&stabilized), vec!["bash", "read_file"]);
    }

    #[test]
    fn context_meta_event_preserves_manifest_trace() {
        let breakdown = astra_turn_core::context_assembly_trace::SystemPromptBreakdown {
            total_tokens: 123,
            ..Default::default()
        };
        let trace = json!({
            "source": "llm_context",
            "wire": {"total_cache_control_count": 2}
        });

        let event = context_meta_event(&breakdown, Some(&trace));

        assert_eq!(event["type"], "context_meta");
        assert_eq!(event["system_prompt_tokens"], 123);
        assert_eq!(event["context_manifest_trace"], trace);
    }

    #[test]
    fn context_meta_event_reports_exact_provider_tool_surface() {
        let breakdown = astra_turn_core::context_assembly_trace::SystemPromptBreakdown::default();
        let action_tool = json!({
            "type": "function",
            "function": {
                "name": "agent_fanout",
                "parameters": {
                    "type": "object",
                    "oneOf": [
                        {"properties": {"action": {"const": "get_results"}}},
                        {"properties": {"action": {"enum": ["stop_slot", "stop_group"]}}}
                    ]
                }
            }
        });
        let event = context_meta_event_with_tool_surface(
            &breakdown,
            None,
            &[],
            &[
                tool("start_work"),
                tool("agent"),
                tool("agent"),
                action_tool,
            ],
            9,
        );

        assert_eq!(event["deferred_available"], 9);
        assert_eq!(
            event["visible_tools"],
            json!(["start_work", "agent", "agent_fanout"])
        );
        assert_eq!(
            event["visible_tool_actions"]["agent_fanout"],
            json!(["get_results", "stop_group", "stop_slot"])
        );
    }

    #[test]
    fn context_meta_event_carries_compaction_observations_as_runtime_facts() {
        let breakdown = astra_turn_core::context_assembly_trace::SystemPromptBreakdown {
            total_tokens: 42,
            ..Default::default()
        };
        let compactions = vec![
            astra_turn_core::chat_turn_sse_dispatch::ContextCompactionObservation {
                id: "initial".to_string(),
                kind: astra_turn_core::compaction_types::CompactionKind::WireAssembly,
                tier: astra_turn_core::compaction_types::CompactionTier::CompactHistory,
                messages_before: 18,
                messages_after: 10,
                tokens_before: 12_000,
                tokens_after: 7_000,
                tokens_saved: 5_000,
                post_compaction_target_tokens: Some(7_000),
                effectiveness: astra_turn_core::chat_turn_sse_dispatch::ContextCompactionEffectiveness::Sufficient,
            },
        ];

        let event = context_meta_event_with_compactions(&breakdown, None, &compactions);

        assert_eq!(event["compactions"][0]["id"], "initial");
        assert_eq!(event["compactions"][0]["tokens_saved"], 5_000);
        assert!(
            event.get("context_manifest_trace").is_none(),
            "runtime facts must not fabricate a context-manifest trace"
        );
    }

    #[test]
    fn every_physical_request_identity_is_derived_from_its_exact_serialized_bytes() {
        let messages = vec![
            json!({"role": "system", "content": "stable"}),
            json!({"role": "user", "content": "task"}),
        ];
        let tools = vec![tool("read_file")];
        let mut attempts = Vec::new();
        for (attempt, max_tokens, status, response_id, usage, error_kind, error_message) in [
            (
                0_u32,
                4_096_u32,
                astra_services::InferenceTerminalStatus::DeliveryUnknown,
                "provider-partial",
                astra_services::InferenceUsage {
                    input: astra_turn_types::NormalizedPromptCacheUsage::new(200, 800, 100),
                    output_tokens: 50,
                },
                Some("stream_transport"),
                Some("provider stream ended after partial delivery"),
            ),
            (
                1,
                2_048,
                astra_services::InferenceTerminalStatus::Succeeded,
                "provider-success",
                astra_services::InferenceUsage {
                    input: astra_turn_types::NormalizedPromptCacheUsage::new(120, 400, 20),
                    output_tokens: 30,
                },
                None,
                None,
            ),
        ] {
            let body = json!({
                "model": "provider-model",
                "messages": [
                    {"role":"system", "content":format!("final system {attempt}")},
                    {"role":"user","content":"task"},
                ],
                "tools": tools,
                "max_tokens": max_tokens,
                "stream": true,
            });
            let prepared =
                crate::turn::llm::client::PreparedProviderRequest::from_json_with_cache_capability(
                    &body,
                    crate::turn::llm::client::LlmProviderProtocol::OpenAiCompatible,
                    Some(astra_turn_core::cache_placement::CacheCapability::for_provider("openai")),
                )
                .expect("prepare provider body once");
            let wire = prepared.identity();
            attempts.push(crate::turn::llm::client::ProviderAttemptObservation {
                http_status: None,
                upstream_request_id: None,
                started_at: None,
                ended_at: None,
                measured_input_tokens: None,
                qualified_usage: Some(
                    astra_turn_types::CanonicalTokenUsage::new(None, None, None, None).unwrap(),
                ),
                request: crate::turn::llm::client::ProviderRequestObservation {
                    request_id: format!("attempt-{attempt}"),
                    request_hash: wire.provider_wire_hash.clone(),
                    attempt,
                    protocol: wire.protocol,
                    provider_wire_bytes: wire.provider_wire_bytes,
                    composition: wire.composition.clone(),
                    fingerprints: wire.fingerprints.clone(),
                },
                dispatch_started: true,
                terminal: Some(astra_services::InferenceInvocationTerminal {
                    status,
                    usage,
                    usage_status: if status == astra_services::InferenceTerminalStatus::Succeeded {
                        astra_services::InferenceUsageStatus::ProviderExact
                    } else {
                        astra_services::InferenceUsageStatus::ProviderPartial
                    },
                    provider_response_id: Some(response_id.to_string()),
                    error_kind: error_kind.map(str::to_string),
                    error_message: error_message.map(str::to_string),
                }),
            });
        }
        let mut trace = json!({"source": "llm_context"});
        augment_manifest_trace_with_wire(&mut trace, &messages, &tools);
        augment_manifest_trace_with_provider_attempts(&mut trace, &attempts, 3);

        assert_eq!(
            trace["provider_request_attempts"].as_array().unwrap().len(),
            2
        );
        for (index, attempt) in attempts.iter().enumerate() {
            let projected = &trace["provider_request_attempts"][index];
            assert_eq!(
                projected["composition_bytes"]["total"],
                projected["serialized_bytes"]
            );
            assert_eq!(projected["request_id"], attempt.request.request_id);
            assert_eq!(projected["request_hash"], attempt.request.request_hash);
            assert_eq!(projected["transport_stage"], "dispatch_started");
            assert_eq!(
                projected["provider_final_fingerprints"]["message_sequence_sha256"],
                attempt.request.fingerprints.message_sequence_sha256
            );
        }
        assert_ne!(
            trace["provider_request_attempts"][0]["request_hash"],
            trace["provider_request_attempts"][1]["request_hash"]
        );
        assert_eq!(
            trace["provider_request_attempts"][0]["terminal_status"],
            "delivery_unknown"
        );
        assert_eq!(
            trace["provider_request_attempts"][0]["usage_status"],
            "provider_partial"
        );
        assert_eq!(
            trace["provider_request_attempts"][0]["provider_response_id"],
            "provider-partial"
        );
        assert_eq!(
            trace["provider_request_attempts"][0]["usage"],
            json!({
                "input": {
                    "fresh_input_tokens": 200,
                    "cache_read_tokens": 800,
                    "cache_creation_tokens": 100,
                },
                "output_tokens": 50,
            })
        );
        assert_eq!(
            trace["provider_request_attempts"][0]["error_kind"],
            "stream_transport"
        );
        assert_eq!(
            trace["provider_request_attempts"][0]["error_message"],
            "provider stream ended after partial delivery"
        );
        assert_eq!(
            trace["provider_request_attempts"][1]["terminal_status"],
            "succeeded"
        );
        assert_eq!(
            trace["provider_request_attempts"][1]["usage_status"],
            "provider_exact"
        );
        assert_eq!(
            trace["provider_request_attempts"][1]["usage"],
            json!({
                "input": {
                    "fresh_input_tokens": 120,
                    "cache_read_tokens": 400,
                    "cache_creation_tokens": 20,
                },
                "output_tokens": 30,
            })
        );
        assert!(trace["provider_request_attempts"][1]["error_kind"].is_null());
        assert!(trace["provider_request_attempts"][1]["error_message"].is_null());
        assert_eq!(
            trace["request_identity"]["request_id"],
            attempts[1].request.request_id
        );
        assert_eq!(
            trace["request_identity"]["provider_response_id"],
            "provider-success"
        );
        assert_eq!(
            trace["wire"]["projection_authority"], "planned_pre_client_projection_v1",
            "the planned projection remains explicitly distinct from exact body facts"
        );

        let identity = dispatched_prompt_cache_identity(&trace).unwrap();
        let last = &attempts[1].request.fingerprints;
        assert_eq!(
            identity.stable_system_prefix_hash,
            format!("sha256:{}", last.cache_key_system_sha256)
        );
        assert_eq!(
            identity.stable_tool_prefix_hash,
            format!("sha256:{}", last.cache_key_tool_schema_sequence_sha256)
        );
        assert_eq!(identity.cache_layout, "provider-prefix-v1");
        assert_ne!(
            json!(identity),
            trace["wire"]["fingerprint"]["prompt_cache_identity"]
        );

        attempts[1].dispatch_started = false;
        augment_manifest_trace_with_provider_attempts(&mut trace, &attempts, 3);
        assert!(
            dispatched_prompt_cache_identity(&trace).is_none(),
            "no fallback to the first dispatch"
        );
        attempts[1].dispatch_started = true;
        attempts[1].request.fingerprints.cache_capability = None;
        augment_manifest_trace_with_provider_attempts(&mut trace, &attempts, 3);
        assert!(dispatched_prompt_cache_identity(&trace).is_none());
        clear_manifest_provider_request(&mut trace);
        assert!(dispatched_prompt_cache_identity(&trace).is_none());
        assert!(trace.get("request_identity").is_none());
        assert!(trace.get("provider_request_attempts").is_none());
        assert!(trace["wire"].get("projection_authority").is_some());
    }

    #[test]
    fn augment_manifest_trace_records_final_wire_cache_control_counts() {
        let mut trace = json!({"source": "llm_context"});
        let messages = vec![
            json!({
                "role": "system",
                "content": [{
                    "type": "text",
                    "text": "stable",
                    "cache_control": {"type": "ephemeral"}
                }]
            }),
            json!({"role": "user", "content": "hi"}),
        ];
        let tools = vec![json!({
            "type": "function",
            "function": {"name": "read_file", "parameters": {"type": "object"}},
            "cache_control": {"type": "ephemeral"}
        })];

        augment_manifest_trace_with_wire(&mut trace, &messages, &tools);

        assert_eq!(trace["wire"]["message_count"], 2);
        assert_eq!(
            trace["wire"]["projection_authority"],
            "planned_pre_client_projection_v1"
        );
        assert_eq!(trace["wire"]["tool_schema_count"], 1);
        assert_eq!(trace["wire"]["message_cache_control_count"], 1);
        assert_eq!(trace["wire"]["tool_cache_control_count"], 1);
        assert_eq!(trace["wire"]["total_cache_control_count"], 2);
        assert_eq!(
            trace["wire"]["cache_estimate"]["basis"],
            "provider_visible_stable_prefix_only"
        );
        assert!(
            trace["wire"]["cache_estimate"]["eligible_tokens"]
                .as_u64()
                .is_some_and(|tokens| tokens > 0)
        );
        assert_eq!(
            trace["wire"]["cache_estimate"]["eligible_tokens"],
            serde_json::json!(
                trace["wire"]["cache_estimate"]["stable_system_tokens"]
                    .as_u64()
                    .unwrap()
                    + trace["wire"]["cache_estimate"]["tool_schema_tokens"]
                        .as_u64()
                        .unwrap()
            )
        );
        assert_eq!(trace["wire"]["message_roles"], json!(["system", "user"]));
        assert_eq!(
            trace["wire"]["message_role_counts"],
            json!({"system": 1, "user": 1})
        );
        assert_eq!(trace["wire"]["conversation_projection"]["message_count"], 1);
        assert_eq!(
            trace["wire"]["conversation_projection"]["role_counts"],
            json!({"user": 1})
        );
        assert!(
            trace["wire"]["fingerprint"]["message_sequence_sha256"]
                .as_str()
                .unwrap()
                .starts_with("sha256:")
        );
        assert!(
            trace["wire"]["fingerprint"]["system_and_tools_sha256"]
                .as_str()
                .unwrap()
                .starts_with("sha256:")
        );
        assert_eq!(
            trace["wire"]["fingerprint"]["message_hashes"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        let prompt_identity = &trace["wire"]["fingerprint"]["prompt_cache_identity"];
        assert_eq!(
            prompt_identity["contract_version"],
            astra_turn_types::PROMPT_CACHE_IDENTITY_CONTRACT_VERSION
        );
        assert!(
            prompt_identity["content_id"]
                .as_str()
                .unwrap()
                .starts_with("sha256:")
        );
    }

    #[test]
    fn metrics_wire_trace_is_bounded_and_keeps_only_low_cardinality_facts() {
        let secret = "message-content-must-not-enter-metrics-trace";
        let messages = (0..2_048)
            .map(|index| {
                json!({
                    "role": if index % 2 == 0 { "user" } else { "assistant" },
                    "content": format!("{secret}-{index}"),
                })
            })
            .collect::<Vec<_>>();
        let mut trace = json!({"source": "llm_context"});

        augment_manifest_trace_with_wire_detail(
            &mut trace,
            &messages,
            &[],
            WireTraceDetail::MetricsOnly,
        );

        assert_eq!(trace["wire"]["trace_detail"], "metrics_only");
        assert_eq!(trace["wire"]["message_count"], 2_048);
        assert_eq!(
            trace["wire"]["message_role_counts"],
            json!({"assistant": 1024, "user": 1024})
        );
        assert!(trace["wire"].get("message_roles").is_none());
        assert!(trace["wire"].get("estimated_message_tokens").is_none());
        assert!(
            trace["wire"]["fingerprint"]
                .get("message_sequence_sha256")
                .is_none()
        );
        assert!(trace["wire"]["fingerprint"].get("message_hashes").is_none());
        assert_eq!(
            trace["wire"]["cache_estimate"]["basis"],
            "provider_visible_stable_prefix_only"
        );
        assert_eq!(trace["wire"]["cache_estimate"]["eligible_tokens"], 0);
        assert!(!trace.to_string().contains(secret));
        assert!(
            trace.to_string().len() < 2_048,
            "metrics trace size must not grow with message count"
        );
    }

    #[test]
    fn prompt_cache_identity_hashes_only_the_contiguous_leading_system_prefix() {
        let mut baseline = json!({});
        let mut with_later_runtime_system = json!({});
        augment_manifest_trace_with_wire(
            &mut baseline,
            &[
                json!({"role": "system", "content": "stable"}),
                json!({"role": "user", "content": "work"}),
            ],
            &[],
        );
        augment_manifest_trace_with_wire(
            &mut with_later_runtime_system,
            &[
                json!({"role": "system", "content": "stable"}),
                json!({"role": "user", "content": "work"}),
                json!({"role": "system", "content": "volatile settlement"}),
            ],
            &[],
        );

        assert_eq!(
            baseline["wire"]["fingerprint"]["prompt_cache_identity"]["stable_system_prefix_hash"],
            with_later_runtime_system["wire"]["fingerprint"]["prompt_cache_identity"]["stable_system_prefix_hash"]
        );
        assert_ne!(
            baseline["wire"]["fingerprint"]["system_message_sequence_sha256"],
            with_later_runtime_system["wire"]["fingerprint"]["system_message_sequence_sha256"]
        );
    }

    #[test]
    fn prompt_cache_identity_excludes_runtime_system_suffix_even_when_contiguous() {
        let mut first_round = json!({});
        let mut next_round = json!({});
        let runtime = crate::turn::wire_assembly::runtime_system_context_message(
            "round-specific authority",
            true,
        )
        .expect("runtime context message");

        // With an empty history the runtime message is physically adjacent to
        // the static system message.  Once a tool round exists it moves behind
        // the assistant/tool history.  The stable identity must describe the
        // same static prefix in both layouts, rather than turning that valid
        // placement change into a cache break.
        augment_manifest_trace_with_wire(
            &mut first_round,
            &[
                json!({"role": "system", "content": "stable"}),
                runtime.clone(),
                json!({"role": "user", "content": "work"}),
            ],
            &[],
        );
        augment_manifest_trace_with_wire(
            &mut next_round,
            &[
                json!({"role": "system", "content": "stable"}),
                json!({"role": "assistant", "content": "tool call"}),
                json!({"role": "tool", "content": "result"}),
                runtime,
                json!({"role": "user", "content": "continue"}),
            ],
            &[],
        );

        assert_eq!(
            first_round["wire"]["fingerprint"]["prompt_cache_identity"]["stable_system_prefix_hash"],
            next_round["wire"]["fingerprint"]["prompt_cache_identity"]["stable_system_prefix_hash"],
            "runtime placement must not churn the stable prefix identity"
        );
    }

    #[test]
    fn prompt_cache_identity_uses_typed_projection_before_marker_stripping() {
        let runtime = crate::turn::wire_assembly::runtime_system_context_message(
            "round-specific authority",
            true,
        )
        .expect("runtime context message");
        let pre_provider = vec![
            json!({"role": "system", "content": "stable"}),
            runtime,
            json!({"role": "user", "content": "work"}),
        ];
        let provider_projection =
            crate::turn::llm::client::consolidate_system_messages_for_provider(
                &pre_provider,
                "openai",
                None,
            );

        let mut traced = json!({});
        augment_manifest_trace_with_wire_detail_from_identity(
            &mut traced,
            &provider_projection,
            &[],
            &pre_provider,
            WireTraceDetail::Debug,
        );

        let mut expected = json!({});
        augment_manifest_trace_with_wire(
            &mut expected,
            &[
                json!({"role": "system", "content": "stable"}),
                json!({"role": "user", "content": "work"}),
            ],
            &[],
        );

        assert_eq!(
            traced["wire"]["fingerprint"]["prompt_cache_identity"],
            expected["wire"]["fingerprint"]["prompt_cache_identity"],
            "marker-stripped runtime context must not become stable cache identity"
        );
        assert_eq!(
            traced["wire"]["message_count"], 3,
            "wire metrics must still describe the final provider projection"
        );
    }

    #[test]
    fn prompt_cache_identity_excludes_volatile_tail_and_invalidates_schema_changes() {
        let messages = vec![
            json!({
                "role": "system",
                "content": [{
                    "type": "text",
                    "text": "stable policy",
                    "cache_control": {"type": "ephemeral"}
                }]
            }),
            json!({"role": "system", "content": "volatile task state A"}),
            json!({"role": "user", "content": "request A"}),
        ];
        let tools = vec![json!({
            "type": "function",
            "function": {"name": "read_file", "parameters": {"type": "object"}},
            "cache_control": {"type": "ephemeral"}
        })];
        let mut baseline = json!({"source": "llm_context"});
        augment_manifest_trace_with_wire(&mut baseline, &messages, &tools);

        let mut changed_tail_messages = messages.clone();
        changed_tail_messages[1]["content"] = json!("volatile task state B");
        changed_tail_messages[2]["content"] = json!("request B");
        let mut changed_tail = json!({"source": "llm_context"});
        augment_manifest_trace_with_wire(&mut changed_tail, &changed_tail_messages, &tools);
        assert_eq!(
            baseline["wire"]["fingerprint"]["prompt_cache_identity"],
            changed_tail["wire"]["fingerprint"]["prompt_cache_identity"],
            "task/resource/user volatility after the marker must not churn the stable prefix"
        );

        let mut changed_tools = tools.clone();
        changed_tools[0]["function"]["parameters"] = json!({
            "type": "object",
            "properties": {"path": {"type": "string"}}
        });
        let mut changed_schema = json!({"source": "llm_context"});
        augment_manifest_trace_with_wire(&mut changed_schema, &messages, &changed_tools);
        assert_ne!(
            baseline["wire"]["fingerprint"]["prompt_cache_identity"],
            changed_schema["wire"]["fingerprint"]["prompt_cache_identity"],
            "a stable tool-schema change must invalidate the prompt identity"
        );
    }

    #[test]
    fn augment_manifest_trace_records_wire_fingerprints_without_prompt_content() {
        let prompt_secret = "PROMPT_SECRET_DO_NOT_LOG";
        let tool_secret = "TOOL_SECRET_DO_NOT_LOG";
        let messages = vec![
            json!({"role": "system", "content": "stable policy"}),
            json!({"role": "user", "content": prompt_secret}),
        ];
        let tools = vec![json!({
            "type": "function",
            "function": {
                "name": "secret_tool",
                "description": tool_secret,
                "parameters": {"type": "object"}
            }
        })];
        let mut trace = json!({"source": "llm_context"});

        augment_manifest_trace_with_wire(&mut trace, &messages, &tools);

        let rendered = trace.to_string();
        assert!(!rendered.contains(prompt_secret), "{rendered}");
        assert!(!rendered.contains(tool_secret), "{rendered}");
        let baseline_message_hash = trace["wire"]["fingerprint"]["message_sequence_sha256"]
            .as_str()
            .unwrap()
            .to_string();
        let baseline_tool_hash = trace["wire"]["fingerprint"]["tool_schema_sequence_sha256"]
            .as_str()
            .unwrap()
            .to_string();

        let mut changed_messages = messages.clone();
        changed_messages[1]["content"] = json!("changed user content");
        let mut changed_message_trace = json!({"source": "llm_context"});
        augment_manifest_trace_with_wire(&mut changed_message_trace, &changed_messages, &tools);

        assert_ne!(
            changed_message_trace["wire"]["fingerprint"]["message_sequence_sha256"]
                .as_str()
                .unwrap(),
            baseline_message_hash
        );
        assert_eq!(
            changed_message_trace["wire"]["fingerprint"]["tool_schema_sequence_sha256"]
                .as_str()
                .unwrap(),
            baseline_tool_hash
        );

        let mut changed_tools = tools.clone();
        changed_tools[0]["function"]["parameters"] = json!({
            "type": "object",
            "properties": {"path": {"type": "string"}}
        });
        let mut changed_tool_trace = json!({"source": "llm_context"});
        augment_manifest_trace_with_wire(&mut changed_tool_trace, &messages, &changed_tools);

        assert_eq!(
            changed_tool_trace["wire"]["fingerprint"]["message_sequence_sha256"]
                .as_str()
                .unwrap(),
            baseline_message_hash
        );
        assert_ne!(
            changed_tool_trace["wire"]["fingerprint"]["tool_schema_sequence_sha256"]
                .as_str()
                .unwrap(),
            baseline_tool_hash
        );
    }

    #[test]
    fn resolve_pipeline_session_current_date_uses_journal_anchor_without_pipeline_session() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(temp.path());
        let session_id = "00000000-0000-0000-0000-000000000291";
        let writer = astra_services::session_journal::JournalWriter::new(session_id)
            .expect("journal writer");

        let mut start =
            astra_services::session_journal::JournalEvent::session_start(Some(session_id), None);
        start.ts = "2026-05-24T23:59:50Z".to_string();
        writer.append(&start).unwrap();

        let mut later = astra_services::session_journal::JournalEvent::llm_request_full(
            Some(session_id),
            1,
            0,
            serde_json::json!({"provider": "openai", "request": {"messages": []}}),
        );
        later.ts = "2026-05-25T00:10:00Z".to_string();
        writer.append(&later).unwrap();

        assert_eq!(
            resolve_pipeline_session_current_date(None, None, session_id),
            "2026-05-24",
            "context assembly must use the journal-anchored session date when no pipeline session exists yet"
        );
    }

    #[test]
    fn resolve_pipeline_session_current_date_prefers_pipeline_session_date() {
        let session = astra_turn_core::pipeline_session::PipelineSession::new_with_current_date(
            astra_turn_core::pipeline_config::PipelineConfig::default(),
            "2026-05-21",
        );

        assert_eq!(
            resolve_pipeline_session_current_date(Some(&session), None, "ignored-session-id"),
            "2026-05-21"
        );
    }
}
