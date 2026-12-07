//! Budget and observation facts for mechanical history compaction.
//! Canonical messages remain JSON values owned by the runtime; this module
//! does not define another message codec or a plug-in execution framework.

use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

// Compaction references are canonical continuation facts. Their shape and
// same-history validation are shared by rewriting and durable projection;
// neither rendered prose nor projection-dropped attribution can create a link.
pub const DUPLICATE_OUTPUT_CALL_ID_FIELD: &str = "_astra_duplicate_output_call_id";

pub fn duplicate_output_notice(target: &str) -> String {
    format!("[identical output retained in tool result {target}]")
}

pub fn duplicate_output_reference(message: &Value) -> Option<&str> {
    if message.get("role").and_then(Value::as_str) != Some("tool")
        || message.get("_synthetic").and_then(Value::as_bool) != Some(true)
    {
        return None;
    }
    message
        .get(DUPLICATE_OUTPUT_CALL_ID_FIELD)?
        .as_str()
        .filter(|id| !id.is_empty())
}

/// A result needs one earlier producer, one result, and an unambiguous provider
/// identity in that producer's group.
/// Borrow canonical call Values so unknown function/provider fields survive.
pub fn unique_tool_observations(messages: &[Value]) -> HashMap<&str, (usize, &Value)> {
    let mut calls: HashMap<&str, Option<(usize, &Value)>> = HashMap::new();
    let mut results: HashMap<&str, Option<usize>> = HashMap::new();
    for (index, message) in messages.iter().enumerate() {
        if message.get("role").and_then(Value::as_str) == Some("assistant") {
            let group = message
                .get("tool_calls")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let ambiguous = crate::tool::args::shape::ambiguous_tool_call_ids(group);
            for call in group {
                if let Some(id) = call
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                {
                    calls
                        .entry(id)
                        .and_modify(|entry| *entry = None)
                        .or_insert_with(|| (!ambiguous.contains(id)).then_some((index, call)));
                }
            }
        } else if message.get("role").and_then(Value::as_str) == Some("tool")
            && let Some(id) = message
                .get("tool_call_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
        {
            results
                .entry(id)
                .and_modify(|entry| *entry = None)
                .or_insert(Some(index));
        }
    }
    results
        .into_iter()
        .filter_map(|(id, result)| {
            let index = result?;
            let &(call_index, call) = calls.get(id)?.as_ref()?;
            (call_index < index).then_some((id, (index, call)))
        })
        .collect()
}

pub fn calls_have_same_identity(left: &Value, right: &Value) -> bool {
    // Name/arguments are required, and every other provider call field except
    // invocation IDs must agree. Never normalize argument JSON.
    let valid = |call: &Value| {
        call.get("function").is_some_and(|function| {
            function.get("name").and_then(Value::as_str).is_some()
                && function.get("arguments").and_then(Value::as_str).is_some()
        }) && (call
            .get(crate::tool::args::shape::PROVIDER_TOOL_CALL_ID_FIELD)
            .is_none()
            || crate::tool::args::shape::provider_tool_call_id(call).is_some())
    };
    let is_invocation_id = |key: &str| {
        matches!(
            key,
            "id" | crate::tool::args::shape::PROVIDER_TOOL_CALL_ID_FIELD
        )
    };
    valid(left)
        && valid(right)
        && left
            .as_object()
            .expect("call object")
            .iter()
            .filter(|(key, _)| !is_invocation_id(key))
            .eq(right
                .as_object()
                .expect("call object")
                .iter()
                .filter(|(key, _)| !is_invocation_id(key)))
}

/// Only typed links emitted by successful compaction establish dependencies.
/// Revalidate them against the canonical same-history invocation identities;
/// stub wording (including identical user/tool prose) carries no authority.
pub fn duplicate_output_targets(messages: &[Value]) -> Vec<Option<usize>> {
    if !messages
        .iter()
        .any(|message| duplicate_output_reference(message).is_some())
    {
        return vec![None; messages.len()];
    }
    let observations = unique_tool_observations(messages);
    let mut verified_artifacts = HashMap::new();
    messages
        .iter()
        .enumerate()
        .map(|(index, message)| {
            let target_id = duplicate_output_reference(message)?;
            let source_id = message.get("tool_call_id")?.as_str()?;
            let &(source, source_call) = observations.get(source_id)?;
            let &(target, target_call) = observations.get(target_id)?;
            (source == index
                && target != index
                && messages[target].get("_synthetic").and_then(Value::as_bool) != Some(true)
                && calls_have_same_identity(source_call, target_call)
                && matching_result_attribution(message, &messages[target])
                && (message
                    .get(crate::tool_result_storage::TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD)
                    .is_none()
                    || *verified_artifacts
                        .entry(target)
                        .or_insert_with(|| artifact_result_matches_body(&messages[target]))))
            .then_some(target)
        })
        .collect()
}

/// A descriptor identifies the complete persisted result, which need not be
/// the same as its model projection. Only the complete body can back a typed
/// duplicate link without losing or inventing recoverable evidence.
pub fn artifact_result_matches_body(message: &Value) -> bool {
    let Some(descriptor) = crate::tool_result_storage::tool_result_artifact_descriptor(message)
    else {
        return false;
    };
    let Some(content) = message.get("content").and_then(Value::as_str) else {
        return false;
    };
    descriptor.byte_len == content.len() as u64
        && descriptor.content_sha256 == format!("{:x}", Sha256::digest(content.as_bytes()))
}

/// Results referenced by a retained duplicate placeholder must remain intact.
pub fn duplicate_output_referenced_targets(messages: &[Value]) -> Vec<bool> {
    let mut referenced = vec![false; messages.len()];
    for target in duplicate_output_targets(messages).into_iter().flatten() {
        referenced[target] = true;
    }
    referenced
}

pub fn matching_result_attribution(left: &Value, right: &Value) -> bool {
    use crate::tool_result_storage::{
        TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD, tool_result_artifact_descriptor,
    };

    // Different invocations have different result descriptors. Only ignore
    // that identity when both are bound to their own call and run and prove
    // the same immutable bytes. All other attribution must still match.
    let artifacts_match = match (
        left.get(TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD),
        right.get(TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD),
    ) {
        (None, None) => false,
        (Some(_), Some(_)) => {
            let (Some(left), Some(right)) = (
                tool_result_artifact_descriptor(left),
                tool_result_artifact_descriptor(right),
            ) else {
                return false;
            };
            if left.version != right.version
                || left.document_kind != right.document_kind
                || left.byte_len != right.byte_len
                || left.content_sha256 != right.content_sha256
            {
                return false;
            }
            true
        }
        _ => return false,
    };
    let ignored = |key: &str| {
        (artifacts_match && key == TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD)
            || matches!(
                key,
                "content"
                    | "tool_call_id"
                    | "_timestamp"
                    | "_round_index"
                    | "_synthetic"
                    | DUPLICATE_OUTPUT_CALL_ID_FIELD
            )
    };
    match (left.as_object(), right.as_object()) {
        (Some(left), Some(right)) => left
            .iter()
            .filter(|(key, _)| !ignored(key))
            .eq(right.iter().filter(|(key, _)| !ignored(key))),
        _ => false,
    }
}

/// Token budget for a single turn.
#[derive(Debug, Clone)]
pub struct TokenBudget {
    /// Maximum prompt tokens for the current turn.
    pub max_prompt_tokens: u64,
    /// Last measured prompt tokens from the LLM response.
    pub last_measured_tokens: u64,
    /// Current LLM round index (0-based). Used to protect current-round tool
    /// results from compression — they haven't been seen by the LLM yet.
    pub current_round_index: Option<u32>,
    /// Current wall-clock time in seconds since UNIX epoch.
    /// Makes compaction layers deterministic when set explicitly.
    pub now_secs: u64,
}

impl TokenBudget {
    pub fn is_over_budget(&self) -> bool {
        self.max_prompt_tokens > 0 && self.last_measured_tokens > self.max_prompt_tokens
    }

    /// Estimated excess tokens (0 if under budget).
    pub fn excess_tokens(&self) -> u64 {
        self.last_measured_tokens
            .saturating_sub(self.max_prompt_tokens)
    }

    /// Rough pressure ratio (0.0 = no pressure, 1.0+ = over budget).
    pub fn pressure(&self) -> f64 {
        if self.max_prompt_tokens == 0 {
            return 0.0;
        }
        self.last_measured_tokens as f64 / self.max_prompt_tokens as f64
    }
}

/// Result of a single compression layer execution.
#[derive(Debug, Clone, Default)]
pub struct CompressionResult {
    /// How many messages were removed or replaced.
    pub messages_removed: usize,
    /// Estimated tokens freed (approximate).
    pub estimated_tokens_freed: u64,
    /// Human-readable description of what this layer did.
    pub description: String,
    /// Turn indices that were compressed/modified by this layer.
    pub affected_turns: Vec<u32>,
}

/// Outcome of running the full compression pipeline.
#[derive(Debug, Clone)]
pub struct PipelineOutcome {
    /// Per-layer results in execution order.
    pub layer_results: Vec<(String, CompressionResult)>,
    /// Total estimated tokens freed across all layers.
    pub total_tokens_freed: u64,
    /// Whether we believe the budget is now satisfied.
    pub budget_satisfied: bool,
}
