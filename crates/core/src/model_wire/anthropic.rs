//! Shared Anthropic Messages replay metadata for signed thinking and redacted
//! thinking blocks.
//!
//! Opaque provider payloads (`signature`, `data`) belong only to same-provider,
//! same-model continuations and must never leak into user-visible text,
//! diagnostics, summaries, or foreign-model requests.
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

/// Assistant history field carrying the ordered Anthropic content blocks needed
/// to reconstruct signed `thinking` and `redacted_thinking` blocks verbatim.
pub const REPLAY_BLOCKS_KEY: &str = "_astra_anthropic_blocks";

/// Upper bound matching the Responses continuation item limit.
pub const MAX_REPLAY_BLOCKS: usize = 4096;

/// Ordered assistant content block captured from an Anthropic Messages reply.
///
/// Tool calls remain authoritative in the assistant message's canonical
/// `tool_calls` array; [`AnthropicReplayBlock::ToolUseRef`] records only their
/// relative position so admission and ID remapping keep a single source of
/// truth.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AnthropicReplayBlock {
    Thinking { thinking: String, signature: String },
    RedactedThinking { data: String },
    Text { text: String },
    ToolUseRef { id: String },
}

/// Per-field bound for streamed tool IDs and names, aligned with canonical call IDs.
pub const MAX_TOOL_IDENTITY_BYTES: usize = 512;

#[must_use]
pub fn is_valid_tool_use_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_TOOL_IDENTITY_BYTES
        && id.trim() == id
        && !id.chars().any(char::is_control)
}

#[must_use]
pub fn has_opaque_thinking(blocks: &[AnthropicReplayBlock]) -> bool {
    blocks.iter().any(|block| {
        matches!(
            block,
            AnthropicReplayBlock::Thinking { .. } | AnthropicReplayBlock::RedactedThinking { .. }
        )
    })
}

#[must_use]
pub fn validate_replay_blocks(blocks: &[AnthropicReplayBlock]) -> bool {
    if blocks.is_empty() || blocks.len() > MAX_REPLAY_BLOCKS || !has_opaque_thinking(blocks) {
        return false;
    }
    blocks.iter().all(|block| match block {
        AnthropicReplayBlock::Thinking { signature, .. } => !signature.is_empty(),
        AnthropicReplayBlock::RedactedThinking { data } => !data.is_empty(),
        AnthropicReplayBlock::Text { .. } => true,
        AnthropicReplayBlock::ToolUseRef { id } => is_valid_tool_use_id(id),
    })
}

/// Return the single thinking signature only when the reply contains exactly
/// one signed `thinking` block matching the flat text and no redacted blocks.
///
/// Multiple thinking blocks carry distinct per-block signatures that must never
/// be concatenated into a flat string.
#[must_use]
pub fn single_thinking_signature<'a>(
    blocks: &'a [AnthropicReplayBlock],
    reasoning: &str,
) -> Option<&'a str> {
    let mut found: Option<&str> = None;
    for block in blocks {
        match block {
            AnthropicReplayBlock::Thinking {
                signature,
                thinking,
            } => {
                if thinking != reasoning || signature.is_empty() || found.is_some() {
                    return None;
                }
                found = Some(signature.as_str());
            }
            AnthropicReplayBlock::RedactedThinking { .. } => return None,
            AnthropicReplayBlock::Text { .. } | AnthropicReplayBlock::ToolUseRef { .. } => {}
        }
    }
    found
}

/// Extract and validate structured Anthropic replay blocks from an assistant
/// message.
#[must_use]
pub fn validated_replay_blocks(message: &Value) -> Option<Vec<AnthropicReplayBlock>> {
    if message.get("role").and_then(Value::as_str) != Some("assistant") {
        return None;
    }
    let raw = message.get(REPLAY_BLOCKS_KEY)?;
    let blocks: Vec<AnthropicReplayBlock> = serde_json::from_value(raw.clone()).ok()?;
    validate_replay_blocks(&blocks).then_some(blocks)
}

/// Canonical JSON array representation of validated Anthropic replay blocks.
#[must_use]
pub fn validated_replay_blocks_value(message: &Value) -> Option<Value> {
    let blocks = validated_replay_blocks(message)?;
    serde_json::to_value(blocks).ok()
}

/// Whether `message` carries validated Anthropic signed/redacted thinking
/// replay blocks.
#[must_use]
pub fn has_replay_blocks(message: &Value) -> bool {
    validated_replay_blocks(message).is_some()
}

/// Strip opaque Anthropic replay state (and flat `reasoning_signature`) for
/// diagnostics or consumers that do not own same-provider replay.
#[must_use]
pub fn without_opaque_reasoning(message: &Value) -> Value {
    match message.as_object() {
        Some(object)
            if object.contains_key(REPLAY_BLOCKS_KEY)
                || object.contains_key("reasoning_signature") =>
        {
            let filtered: Map<String, Value> = object
                .iter()
                .filter(|(key, _)| {
                    key.as_str() != REPLAY_BLOCKS_KEY && key.as_str() != "reasoning_signature"
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            Value::Object(filtered)
        }
        _ => message.clone(),
    }
}

/// Serialize a validated slice of replay blocks into a canonical JSON value.
#[must_use]
pub fn serialize_replay_blocks(blocks: &[AnthropicReplayBlock]) -> Option<Value> {
    validate_replay_blocks(blocks)
        .then(|| json!(blocks))
        .filter(Value::is_array)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_empty_signed_thinking_and_redacted_blocks() {
        let msg = json!({
            "role": "assistant",
            REPLAY_BLOCKS_KEY: [
                {"type": "thinking", "thinking": "", "signature": "sig-empty"},
                {"type": "redacted_thinking", "data": "opaque-data"},
                {"type": "text", "text": "between"},
                {"type": "tool_use_ref", "id": "toolu_1"}
            ]
        });
        let blocks = validated_replay_blocks(&msg).expect("valid blocks");
        assert_eq!(blocks.len(), 4);
        assert!(single_thinking_signature(&blocks, "").is_none());
    }

    #[test]
    fn rejects_unsigned_thinking_and_unknown_fields() {
        let unsigned = json!({
            "role": "assistant",
            REPLAY_BLOCKS_KEY: [
                {"type": "thinking", "thinking": "x", "signature": ""}
            ]
        });
        assert!(validated_replay_blocks(&unsigned).is_none());

        let unknown_field = json!({
            "role": "assistant",
            REPLAY_BLOCKS_KEY: [
                {"type": "thinking", "thinking": "x", "signature": "sig", "extra": true}
            ]
        });
        assert!(validated_replay_blocks(&unknown_field).is_none());
    }

    #[test]
    fn single_thinking_signature_never_concatenates_multiple_blocks() {
        let single = vec![
            AnthropicReplayBlock::Thinking {
                thinking: String::new(),
                signature: "sig-only".into(),
            },
            AnthropicReplayBlock::ToolUseRef {
                id: "toolu_1".into(),
            },
        ];
        assert_eq!(single_thinking_signature(&single, ""), Some("sig-only"));

        assert_eq!(single_thinking_signature(&single, "extra"), None);
        let multi = vec![
            AnthropicReplayBlock::Thinking {
                thinking: "a".into(),
                signature: "sig-1".into(),
            },
            AnthropicReplayBlock::Thinking {
                thinking: "b".into(),
                signature: "sig-2".into(),
            },
        ];
        assert_eq!(single_thinking_signature(&multi, "a"), None);
    }
}
