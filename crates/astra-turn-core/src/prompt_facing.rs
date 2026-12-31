//! Prompt-facing conversation message normalization.
//!
//! Display projections omit execution detail. Canonical continuation retains
//! complete tool call/result groups as model evidence; only the context
//! optimizer decides when pressure justifies compaction. Do not substitute a
//! display projection for canonical history.

use crate::compression_types::{
    DUPLICATE_OUTPUT_CALL_ID_FIELD, duplicate_output_notice, duplicate_output_reference,
    duplicate_output_targets,
};
use crate::conversation_log::SessionStateCompact;
use astra_turn_types::{
    RuntimeMessageDelivery, is_runtime_owned_message, runtime_message_delivery,
    runtime_owned_message,
};
use serde_json::{Value, json};

const MAX_PROMPT_FACING_MESSAGES: usize = 40;
const RUNTIME_RECAP_HEADING: &str = "[Session runtime recap]";

/// Canonical evidence that a tool group's calls or results cannot be verified.
/// This is not a provider message field and grants no tool execution authority.
pub const INCOMPLETE_TOOL_GROUP_FIELD: &str = "_astra_incomplete_tool_group";

pub fn extract_text_content(msg: &Value) -> Option<String> {
    if let Some(s) = msg.get("content").and_then(|c| c.as_str()) {
        return Some(s.to_string());
    }
    if let Some(arr) = msg.get("content").and_then(|c| c.as_array()) {
        let texts: Vec<&str> = arr
            .iter()
            .filter_map(|block| {
                let kind = block.get("type").and_then(|t| t.as_str()).unwrap_or("");
                match kind {
                    "text" | "output_text" => block
                        .get("text")
                        .or_else(|| block.get("content"))
                        .and_then(|t| t.as_str()),
                    _ => None,
                }
            })
            .collect();
        if !texts.is_empty() {
            return Some(texts.join("\n"));
        }
    }
    None
}

fn user_images(message: &Value) -> impl Iterator<Item = &Value> {
    message["content"]
        .as_array()
        .filter(|_| astra_turn_types::is_human_user_message(message))
        .into_iter()
        .flatten()
        .filter(|part| astra_core::model_wire::token_estimate::inline_image_url(part).is_some())
}

/// A text summary must retain the turn boundary without inventing user text
/// for retrieval, display history or the canonical conversation.
pub(crate) fn summary_text(message: &Value) -> Option<String> {
    extract_text_content(message)
        .filter(|text| !text.trim().is_empty())
        .or_else(|| {
            user_images(message)
                .next()
                .map(|_| "[Image-only user message]".to_owned())
        })
}

pub fn sanitize_prompt_facing_messages(messages: Vec<Value>) -> Vec<Value> {
    sanitize_prompt_facing_messages_impl(&messages, false)
}

/// Canonical continuation/resume projection that retains validated user-turn
/// semantics between runtime boundaries. Provider-facing projections
/// use [`sanitize_prompt_facing_messages`] and therefore never receive this
/// internal metadata.
pub fn sanitize_prompt_facing_messages_with_turn_semantics(messages: &[Value]) -> Vec<Value> {
    sanitize_prompt_facing_messages_impl(messages, true)
}

/// Strict canonical continuation projection. Invalid producer-owned metadata
/// is returned to the restore boundary instead of being rewritten as absence.
pub fn try_sanitize_prompt_facing_messages_with_turn_semantics(
    messages: Vec<Value>,
) -> Result<Vec<Value>, astra_turn_types::UserTurnSemanticsError> {
    for message in &messages {
        if message
            .get(astra_turn_types::USER_TURN_SEMANTICS_FIELD)
            .is_some()
        {
            astra_turn_types::user_turn_semantics(message)?;
        }
    }
    Ok(sanitize_prompt_facing_messages_with_turn_semantics(
        &messages,
    ))
}

fn sanitize_prompt_facing_messages_impl(
    messages: &[Value],
    preserve_turn_semantics: bool,
) -> Vec<Value> {
    let mut out = Vec::new();
    let start = latest_compaction_boundary_start(messages).unwrap_or(0);
    let mut has_user_context = false;

    for msg in &messages[start..] {
        if msg.get("_compact_boundary").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        if is_runtime_owned_message(msg) {
            continue;
        }
        let role = msg.get("role").and_then(|r| r.as_str()).unwrap_or("");
        if !matches!(role, "user" | "assistant" | "system") {
            continue;
        }

        if role == "assistant" && (!has_user_context || contains_tool_call_frame(msg)) {
            continue;
        }

        let Some(raw_content) = summary_text(msg) else {
            continue;
        };
        let Some(content) = prompt_facing_content_for_role(role, &raw_content) else {
            continue;
        };
        let mut projected = json!({
            "role": role,
            "content": content,
        });
        if preserve_turn_semantics
            && msg
                .get(crate::cloud::history_summary::HISTORY_SUMMARY_FIELD)
                .and_then(Value::as_u64)
                == Some(1)
            && crate::cloud::history_summary::history_summary_text(msg).is_some()
        {
            projected[crate::cloud::history_summary::HISTORY_SUMMARY_FIELD] = json!(1);
        }
        if preserve_turn_semantics && role == "user" {
            match astra_turn_types::user_turn_semantics(msg) {
                Ok(Some(semantics)) => {
                    astra_turn_types::mark_user_turn_semantics(&mut projected, semantics);
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        "dropping invalid user-turn semantics from prompt-facing projection"
                    );
                }
            }
        }
        out.push(projected);
        if role == "user" {
            has_user_context = true;
        }
    }

    trim_to_recent_messages(out)
}

pub fn sanitize_prompt_facing_messages_with_state(
    messages: Vec<Value>,
    state: &SessionStateCompact,
) -> Result<Vec<Value>, astra_turn_types::UserTurnSemanticsError> {
    // This boundary feeds canonical continuation/resume state. Preserve typed
    // objective metadata while provider-facing sanitizers continue to strip it.
    let mut out = try_sanitize_prompt_facing_messages_with_turn_semantics(messages)?;
    if let Some(recap) = runtime_recap_message(state) {
        out.push(recap);
    }
    Ok(trim_to_recent_messages(out))
}

/// Project canonical runtime history into a continuation-safe conversation.
///
/// Unlike the compact prompt-facing transcript above, a continuation is fed
/// back through the context optimizer. It therefore retains completed tool
/// call/result groups as model evidence instead of deleting them before the
/// optimizer can make a pressure-aware decision. Durable append-only required
/// controls retain their exact position and provenance for provider-prefix
/// reconstruction; other runtime-owned controls and orphaned tool frames are
/// still removed at this trust boundary.
pub fn sanitize_canonical_continuation_messages_with_turn_semantics(
    messages: Vec<Value>,
) -> Result<Vec<Value>, astra_turn_types::UserTurnSemanticsError> {
    sanitize_canonical_continuation_messages_impl(messages, CanonicalProjection::Restore, false)
}

/// Project a current-turn delta for canonical commit, independent of outcome.
///
/// Tiered compaction has already removed the compacted middle from this
/// vector. Only an explicit typed replacement in the retained tail supersedes
/// the protected head. Refinements, corrections, continuations, and unjudged
/// user messages retain the objective they depend on. `has_prior_user_context`
/// comes only from the immutable admitted prefix, not from runtime scaffolding;
/// it lets a resumed suffix continue that user turn without copying its anchor.
pub fn sanitize_canonical_turn_delta_with_turn_semantics(
    messages: Vec<Value>,
    has_prior_user_context: bool,
) -> Result<Vec<Value>, astra_turn_types::UserTurnSemanticsError> {
    sanitize_canonical_continuation_messages_impl(
        messages,
        CanonicalProjection::TurnDelta,
        has_prior_user_context,
    )
}

/// Project an authorized compaction replacement while retaining unresolved
/// recovery evidence whose original user anchor may have been lost.
pub fn sanitize_canonical_replacement_with_turn_semantics(
    messages: Vec<Value>,
) -> Result<Vec<Value>, astra_turn_types::UserTurnSemanticsError> {
    sanitize_canonical_continuation_messages_impl(messages, CanonicalProjection::Replacement, false)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CanonicalProjection {
    Restore,
    TurnDelta,
    Replacement,
}

fn sanitize_canonical_continuation_messages_impl(
    messages: Vec<Value>,
    projection: CanonicalProjection,
    mut has_user_context: bool,
) -> Result<Vec<Value>, astra_turn_types::UserTurnSemanticsError> {
    for message in &messages {
        if message
            .get(astra_turn_types::USER_TURN_SEMANTICS_FIELD)
            .is_some()
        {
            astra_turn_types::user_turn_semantics(message)?;
        }
    }

    // Validate before the canonical projection removes result attribution.
    // Otherwise two different owners could become indistinguishable and an
    // invalid reference could gain authority when this history is restored.
    let duplicate_targets = duplicate_output_targets(&messages);
    let mut start = if projection != CanonicalProjection::Restore {
        compacted_canonical_turn_start(&messages)?
    } else {
        latest_compaction_boundary_start(&messages).unwrap_or(0)
    };
    if projection == CanonicalProjection::Restore && start > 0 {
        let human = messages
            .iter()
            .rposition(astra_turn_types::is_human_user_message);
        let active_start = human.map_or(0, |index| index + 1);
        if human.is_some_and(|index| index < start)
            && messages[active_start..]
                .iter()
                .any(|message| message["role"] == "assistant" && contains_tool_call_frame(message))
        {
            // A compaction boundary can follow retained current-turn evidence.
            // Keep its human anchor so restoring the history cannot erase it.
            start = human.unwrap_or(0);
        } else if human.is_none()
            && messages[..start]
                .iter()
                .any(|message| message["role"] == "assistant" && contains_tool_call_frame(message))
        {
            start = 0;
        }
    }
    // A compaction boundary does not supersede a retained provider's state.
    // Keep its human anchor so canonical projection can retain the group.
    if let Some(index) = messages[..start]
        .iter()
        .position(astra_core::model_wire::responses::has_reasoning_continuation)
    {
        start = messages[..index]
            .iter()
            .rposition(astra_turn_types::is_human_user_message)
            .unwrap_or(0);
    }
    // A retained duplicate may now refer to an earlier full result. Keep its
    // human anchor and producer if a boundary would otherwise strand the link.
    // Scan backwards so newly retained references are closed in the same pass.
    if duplicate_targets[start..]
        .iter()
        .flatten()
        .any(|target| *target < start)
    {
        let mut anchor = 0;
        let mut call_anchors = std::collections::HashMap::new();
        let mut anchors = vec![0; messages.len()];
        for (index, message) in messages.iter().enumerate() {
            if astra_turn_types::is_human_user_message(message) {
                anchor = index;
            }
            if message["role"] == "assistant" {
                for call in message["tool_calls"].as_array().into_iter().flatten() {
                    if let Some(id) = call["id"].as_str() {
                        call_anchors.insert(id, anchor);
                    }
                }
            } else if message["role"] == "tool"
                && let Some(id) = message["tool_call_id"].as_str()
            {
                anchors[index] = call_anchors.get(id).copied().unwrap_or(0);
            }
        }
        for index in (0..messages.len()).rev() {
            if index >= start
                && let Some(target) = duplicate_targets[index]
                && target < start
            {
                start = anchors[target];
            }
        }
    }
    let messages = messages
        .into_iter()
        .enumerate()
        .skip(start)
        .filter_map(|(index, mut message)| {
            let append_only_required = runtime_message_delivery(&message)
                == Some(RuntimeMessageDelivery::AppendOnlyRequiredContext);
            let keep = message.get("_compact_boundary").and_then(Value::as_bool) != Some(true)
                && (append_only_required || !is_runtime_owned_message(&message));
            if !keep {
                return None;
            }
            if duplicate_targets[index].is_none() {
                let dangling = duplicate_output_reference(&message)
                    .is_some_and(|target| message["content"] == duplicate_output_notice(target));
                if dangling {
                    let handle = crate::tool_result_storage::tool_result_artifact_descriptor(&message)
                        .map(|descriptor| {
                            crate::tool_result_storage::session_tool_result_artifact_uri_for_descriptor(&descriptor)
                        });
                    message["content"] = json!(match handle {
                        Some(handle) => format!("The referenced duplicate output is unavailable in this context. The original result may be available using artifact handle {handle}."),
                        None => "The referenced duplicate output is unavailable in this context.".to_string(),
                    });
                }
                if let Some(object) = message.as_object_mut() {
                    object.remove(DUPLICATE_OUTPUT_CALL_ID_FIELD);
                }
            }
            astra_turn_types::clear_turn_message_provenance(&mut message);
            Some(message)
        })
        .collect::<Vec<_>>();

    let last_human = messages
        .iter()
        .rposition(astra_turn_types::is_human_user_message);
    let mut out = Vec::new();
    let mut index = 0;
    while index < messages.len() {
        let message = &messages[index];
        if runtime_message_delivery(message)
            == Some(RuntimeMessageDelivery::AppendOnlyRequiredContext)
        {
            out.push(message.clone());
            index += 1;
            continue;
        }
        let role = message.get("role").and_then(Value::as_str).unwrap_or("");
        match role {
            // Provider tool-result envelopes may use the user role, but they
            // do not establish a new human turn or authorize its tool history.
            "user" if !astra_turn_types::is_human_user_message(message) => {
                index += 1;
            }
            "user" | "system" => {
                if let Some(projected) = canonical_text_message(message, role, role == "user") {
                    out.push(projected);
                    has_user_context |= role == "user";
                }
                index += 1;
            }
            "assistant" if contains_tool_call_frame(message) => {
                let block_end = consecutive_tool_block_end(&messages, index + 1);
                if has_user_context {
                    append_complete_tool_group(
                        &mut out,
                        message,
                        &messages[index + 1..block_end],
                        false,
                    );
                } else if projection != CanonicalProjection::TurnDelta
                    && last_human.is_none_or(|human| index > human)
                {
                    // A damaged restored history may have lost its user anchor.
                    // Keep unresolved evidence, but do not admit a complete
                    // tool round as a new conversation without that anchor.
                    append_complete_tool_group(
                        &mut out,
                        message,
                        &messages[index + 1..block_end],
                        true,
                    );
                }
                index = block_end;
            }
            "assistant" => {
                if has_user_context
                    && let Some(projected) = canonical_text_message(message, role, false)
                {
                    out.push(projected);
                }
                index += 1;
            }
            // Tool messages are admitted only by `append_complete_tool_group`,
            // which guarantees that every retained result has a matching call.
            _ => index += 1,
        }
    }
    Ok(out)
}

/// Recovery projection for continuation sources that may contain one corrupt
/// producer-owned turn-semantics field.
///
/// Invalid metadata is removed per message before the normal strict
/// continuation sanitizer runs. The raw message vector is never returned:
/// compaction boundaries, runtime-owned controls, and tool-call pairing remain
/// enforced even when one metadata field is damaged.
pub fn recover_canonical_continuation_messages_with_turn_semantics(
    mut messages: Vec<Value>,
) -> (Vec<Value>, usize) {
    let mut invalid_turn_semantics_dropped = 0;
    for message in &mut messages {
        let has_semantics = message
            .get(astra_turn_types::USER_TURN_SEMANTICS_FIELD)
            .is_some();
        if has_semantics && astra_turn_types::user_turn_semantics(message).is_err() {
            if let Some(object) = message.as_object_mut() {
                object.remove(astra_turn_types::USER_TURN_SEMANTICS_FIELD);
                invalid_turn_semantics_dropped += 1;
            }
        }
    }

    let sanitized = sanitize_canonical_continuation_messages_with_turn_semantics(messages)
        .expect("invalid turn semantics were removed before strict continuation sanitization");
    (sanitized, invalid_turn_semantics_dropped)
}

pub fn sanitize_canonical_continuation_messages_with_state(
    messages: Vec<Value>,
    state: &SessionStateCompact,
) -> Result<Vec<Value>, astra_turn_types::UserTurnSemanticsError> {
    let mut out = sanitize_canonical_continuation_messages_with_turn_semantics(messages)?;
    if let Some(recap) = runtime_recap_message(state) {
        out.push(recap);
    }
    Ok(out)
}

fn continuation_loss_marker(message: &Value) -> Value {
    let saved = &message[astra_core::model_wire::responses::CONTINUATION_KEY];
    if saved["model"]
        .as_str()
        .is_some_and(astra_core::model_wire::responses::is_model_binding)
    {
        let candidate = json!({"role":"assistant", astra_core::model_wire::responses::CONTINUATION_KEY:{
            "connection_id":saved["connection_id"], "model":saved["model"],
            astra_core::model_wire::responses::HISTORY_INCOMPLETE:true
        }});
        if let Some(marker) = astra_core::model_wire::responses::validated_continuation(&candidate)
        {
            return marker;
        }
    }
    json!({"invalid":true})
}

fn canonical_provider_continuation(message: &Value) -> Option<Value> {
    message.get(astra_core::model_wire::responses::CONTINUATION_KEY)?;
    let Some(mut saved) = astra_core::model_wire::responses::validated_continuation(message) else {
        // Preserve only the fact that replay evidence was invalid, never its
        // untrusted content. The active turn must not silently resume without it.
        return Some(continuation_loss_marker(message));
    };
    if !saved["model"]
        .as_str()
        .is_some_and(astra_core::model_wire::responses::is_model_binding)
    {
        return Some(continuation_loss_marker(message));
    }
    if saved[astra_core::model_wire::responses::HISTORY_INCOMPLETE] == true {
        return Some(saved);
    }
    if saved["items"].as_array()?.iter().any(|item| {
        item.get(astra_core::model_wire::responses::SEALED_ITEM)
            .is_none()
    }) {
        return Some(continuation_loss_marker(message));
    }
    // Provider-encrypted state and IDs are opaque protocol fields. Free text
    // follows the existing credential-redaction boundary before persistence.
    for item in saved["items"].as_array_mut()? {
        if let Some(text) = item.get_mut("content") {
            astra_text_utils::credential_redaction::redact_credentials_in_json(text);
        }
    }
    Some(saved)
}

fn canonical_text_message(
    message: &Value,
    role: &str,
    preserve_turn_semantics: bool,
) -> Option<Value> {
    let saved = canonical_provider_continuation(message).filter(|saved| {
        // Calls require the complete assistant/tool group handled separately.
        !saved["items"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item["type"] == "function_call"))
    });
    let anthropic_blocks = (role == "assistant")
        .then(|| astra_core::model_wire::anthropic::validated_replay_blocks_value(message))
        .flatten();
    let content =
        extract_text_content(message).and_then(|raw| prompt_facing_content_for_role(role, &raw));
    let mut images = user_images(message).peekable();
    let content = if images.peek().is_some() {
        Some(Value::Array(
            content
                .map(|text| json!({"type":"text","text":text}))
                .into_iter()
                .chain(images.cloned())
                .collect(),
        ))
    } else {
        content.map(Value::String)
    };
    // A completed Responses item can carry replayable reasoning without
    // visible text. Preserve only validated provider state at this canonical
    // boundary; display projections still omit reasoning-only messages.
    if content.is_none() && saved.is_none() && anthropic_blocks.is_none() {
        return None;
    }
    let mut projected = json!({
        "role": role,
        "content": content.unwrap_or_else(|| Value::String(String::new())),
    });
    if let Some(saved) = saved {
        projected[astra_core::model_wire::responses::CONTINUATION_KEY] = saved;
    }
    if let Some(blocks) = anthropic_blocks {
        projected[astra_core::model_wire::anthropic::REPLAY_BLOCKS_KEY] = blocks;
    }
    if role == "assistant" {
        preserve_model_replay_identity(message, &mut projected);
    }
    if message
        .get(crate::cloud::history_summary::HISTORY_SUMMARY_FIELD)
        .and_then(Value::as_u64)
        == Some(1)
        && crate::cloud::history_summary::history_summary_text(message).is_some()
    {
        projected[crate::cloud::history_summary::HISTORY_SUMMARY_FIELD] = json!(1);
    }
    if preserve_turn_semantics {
        if let Ok(Some(semantics)) = astra_turn_types::user_turn_semantics(message) {
            astra_turn_types::mark_user_turn_semantics(&mut projected, semantics);
        }
        if let Some(provenance) = astra_turn_types::run_user_input_provenance(message) {
            astra_turn_types::mark_run_user_input(
                &mut projected,
                provenance.run_id,
                provenance.opening,
            );
        }
    }
    // Internal pairing survives canonical restore and repeated compression.
    // Display messages and provider requests never inherit these fields.
    use crate::cloud::answered_history::{ANSWERED, COMPLETED_FOR, completed_answer};
    if let Some((run, _)) = completed_answer(message) {
        projected[COMPLETED_FOR] = json!(run);
    }
    if let Some(answer) = message.get(ANSWERED).and_then(Value::as_str)
        && astra_turn_types::run_user_input_provenance(&projected).is_some_and(|p| p.opening)
    {
        projected[ANSWERED] = json!(answer);
    }
    Some(projected)
}

fn preserve_model_replay_identity(source: &Value, projected: &mut Value) {
    if let Some(origin) = astra_turn_types::model_replay_origin(source)
        && astra_turn_types::model_item_id(source) == Some(origin.item_id.as_str())
    {
        astra_turn_types::mark_model_message(projected, Some(&origin.item_id));
        astra_turn_types::mark_model_replay_origin(projected, &origin);
    }
}

fn consecutive_tool_block_end(messages: &[Value], mut index: usize) -> usize {
    while messages
        .get(index)
        .and_then(|message| message.get("role"))
        .and_then(Value::as_str)
        == Some("tool")
    {
        index += 1;
    }
    index
}

fn append_complete_tool_group(
    out: &mut Vec<Value>,
    assistant: &Value,
    tools: &[Value],
    only_incomplete: bool,
) {
    let calls = assistant
        .get("tool_calls")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();

    let mut results_by_id = std::collections::HashMap::<&str, Option<&Value>>::new();
    for tool in tools {
        if let Some(id) = tool.get("tool_call_id").and_then(Value::as_str)
            && !id.is_empty()
        {
            results_by_id
                .entry(id)
                .and_modify(|result| *result = None)
                .or_insert(Some(tool));
        }
    }

    let mut matched_calls = Vec::new();
    let mut matched_results = Vec::new();
    let ambiguous = crate::tool::args::shape::ambiguous_tool_call_ids(calls);
    let mut missing_result = false;
    for call in calls {
        let Some(id) = call.get("id").and_then(Value::as_str) else {
            continue;
        };
        if id.is_empty() || ambiguous.contains(id) {
            continue;
        }
        match results_by_id.get(id) {
            Some(Some(result)) => {
                matched_calls.push(call.clone());
                matched_results.push(project_tool_result(result, id));
            }
            None => {
                // Keep the provider conversation valid without inventing an
                // execution fact when cancellation or disconnection lost the result.
                if let Ok(call) =
                    crate::tool::args::shape::canonicalize_tool_call_for_execution(call)
                {
                    matched_calls.push(call);
                    matched_results.push(json!({
                        "role": "tool", "tool_call_id": id,
                        "content": "The tool result was not recorded. The call may not have started, may have changed state, or may still be running. Inspect the current state before retrying."
                    }));
                    missing_result = true;
                }
            }
            Some(None) => {} // Duplicate results are ambiguous, not evidence.
        }
    }

    let saved = canonical_provider_continuation(assistant);
    let incomplete = missing_result
        || assistant.get(INCOMPLETE_TOOL_GROUP_FIELD).is_some()
        || calls.is_empty()
        || matched_calls.len() != calls.len()
        || matched_results.len() != tools.len()
        || saved.as_ref().is_some_and(|value| {
            value["invalid"] == true
                || !astra_core::model_wire::responses::continuation_group_matches(
                    assistant,
                    &matched_results,
                    crate::tool::args::shape::provider_tool_call_id,
                )
        })
        || assistant["content"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["type"] == "tool_use"));
    if only_incomplete && !incomplete {
        return;
    }
    if matched_calls.is_empty() {
        let content = extract_text_content(assistant)
            .and_then(|text| prompt_facing_content_for_role("assistant", &text))
            .unwrap_or_default();
        let mut projected = json!({"role":"assistant", "content":content, "tool_calls":[]});
        preserve_model_replay_identity(assistant, &mut projected);
        projected[INCOMPLETE_TOOL_GROUP_FIELD] = Value::Bool(true);
        if let Some(saved) = saved {
            projected[astra_core::model_wire::responses::CONTINUATION_KEY] = saved;
        }
        out.push(projected);
        return;
    }

    let mut projected = serde_json::Map::from_iter([
        ("role".to_string(), Value::String("assistant".to_string())),
        ("tool_calls".to_string(), Value::Array(matched_calls)),
    ]);
    if let Some(content) = assistant.get("content") {
        let content = if let Some(parts) = content.as_array()
            && parts.iter().any(|part| part["type"] == "tool_use")
        {
            let retained: Vec<_> = parts
                .iter()
                .filter(|part| part["type"] != "tool_use")
                .cloned()
                .collect();
            if retained.is_empty() {
                Value::Null
            } else {
                Value::Array(retained)
            }
        } else {
            content.clone()
        };
        projected.insert("content".to_string(), content);
    }
    for field in ["reasoning_content", "reasoning_signature"] {
        if let Some(reasoning) = assistant.get(field).filter(|value| value.is_string()) {
            projected.insert(field.to_string(), reasoning.clone());
        }
    }
    if let Some(blocks) =
        astra_core::model_wire::anthropic::validated_replay_blocks_value(assistant)
    {
        projected.insert(
            astra_core::model_wire::anthropic::REPLAY_BLOCKS_KEY.into(),
            blocks,
        );
    }
    // Keep protocol evidence even for an interrupted group. The codec checks
    // it against canonical pairs before replaying any part of that group.
    if let Some(saved) = saved {
        projected.insert(
            astra_core::model_wire::responses::CONTINUATION_KEY.into(),
            saved,
        );
    }
    if incomplete {
        projected.insert(INCOMPLETE_TOOL_GROUP_FIELD.into(), Value::Bool(true));
    }
    let mut projected = Value::Object(projected);
    preserve_model_replay_identity(assistant, &mut projected);
    out.push(projected);
    out.extend(matched_results);
}

fn project_tool_result(tool: &Value, tool_call_id: &str) -> Value {
    let content = Value::String(canonical_tool_result_content(
        tool.get("content"),
        tool_call_id,
    ));
    let mut projected = serde_json::Map::from_iter([
        ("role".to_string(), Value::String("tool".to_string())),
        (
            "tool_call_id".to_string(),
            Value::String(tool_call_id.to_string()),
        ),
        ("content".to_string(), content),
    ]);
    if let Some(name) = tool.get("name").and_then(Value::as_str)
        && !name.is_empty()
    {
        projected.insert("name".to_string(), Value::String(name.to_string()));
    }
    // Keep only the existing identity-bound recovery metadata. A descriptor
    // from another call or run must not become a recovery authority.
    if let Some(run_id) = crate::tool_result_storage::tool_result_run_id(tool) {
        projected.insert(
            crate::tool_result_storage::TOOL_RESULT_RUN_ID_FIELD.into(),
            Value::String(run_id.to_string()),
        );
        if let Some(descriptor) = crate::tool_result_storage::tool_result_artifact_descriptor(tool)
            && descriptor.call_id == tool_call_id
            && let Ok(value) = serde_json::to_value(descriptor)
        {
            projected.insert(
                crate::tool_result_storage::TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD.into(),
                value,
            );
        }
    }
    if let Some(target) = duplicate_output_reference(tool) {
        projected.insert("_synthetic".to_string(), Value::Bool(true));
        projected.insert(
            DUPLICATE_OUTPUT_CALL_ID_FIELD.to_string(),
            Value::String(target.to_string()),
        );
    }
    crate::tool::result::advisory::set_advisories(
        &mut projected,
        &crate::tool::result::advisory::advisories(tool.as_object()),
    );
    Value::Object(projected)
}

fn canonical_tool_result_content(content: Option<&Value>, tool_call_id: &str) -> String {
    let Some(content) = content else {
        return String::new();
    };
    match content {
        Value::String(text) => text.clone(),
        Value::Array(blocks)
            if !blocks.is_empty()
                && blocks
                    .iter()
                    .all(|block| is_tool_result_block_for(block, tool_call_id)) =>
        {
            blocks
                .iter()
                .filter_map(|block| block.get("content"))
                .map(canonical_tool_result_payload)
                .collect::<Vec<_>>()
                .join("\n")
        }
        other => canonical_tool_result_payload(other),
    }
}

fn canonical_tool_result_payload(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(blocks) if !blocks.is_empty() && blocks.iter().all(is_text_block) => blocks
            .iter()
            .filter_map(|block| {
                block
                    .get("text")
                    .or_else(|| block.get("content"))
                    .and_then(Value::as_str)
            })
            .collect::<Vec<_>>()
            .join(""),
        other => serde_json::to_string(other).unwrap_or_else(|_| other.to_string()),
    }
}

fn is_tool_result_block_for(value: &Value, tool_call_id: &str) -> bool {
    value.get("type").and_then(Value::as_str) == Some("tool_result")
        && value.get("tool_use_id").and_then(Value::as_str) == Some(tool_call_id)
        && value.get("content").is_some()
}

fn is_text_block(value: &Value) -> bool {
    matches!(
        value.get("type").and_then(Value::as_str),
        Some("text" | "output_text")
    ) && value
        .get("text")
        .or_else(|| value.get("content"))
        .and_then(Value::as_str)
        .is_some()
}

pub fn sanitize_user_visible_messages(messages: Vec<Value>) -> Vec<Value> {
    messages
        .into_iter()
        .filter_map(|msg| user_visible_message(&msg))
        .collect()
}

pub fn user_visible_message(msg: &Value) -> Option<Value> {
    if is_runtime_owned_message(msg) {
        return None;
    }
    let role = msg.get("role").and_then(|v| v.as_str()).unwrap_or("");
    if !matches!(role, "user" | "assistant" | "system") {
        return None;
    }
    let content = extract_text_content(msg)
        .and_then(|text| prompt_facing_content_for_role(role, &text))
        .map(|text| sanitize_user_visible_text(&text))
        .unwrap_or_default();
    if content.trim().is_empty() && user_images(msg).next().is_none() {
        return None;
    }
    Some(json!({
        "role": role,
        "content": content,
    }))
}

pub fn runtime_recap_message(state: &SessionStateCompact) -> Option<Value> {
    let mut lines = Vec::new();
    if !state.recent_tools.is_empty() {
        lines.push(format!("Recent tools: {}", state.recent_tools.join(", ")));
    }
    // Deferred activation is represented structurally by the injected tool
    // schema and retained as recovery sidecar state. Repeating it as prose
    // creates a second, stale-able source of truth and needlessly changes the
    // provider cache prefix.
    // Checkpoint headroom is recovery diagnostics, not model policy. In
    // particular, `budget_remaining_tokens` historically measured assembled
    // context headroom while `budget_remaining_rounds` measured agent-loop
    // rounds. Rendering those unrelated values as one "budget" made a normal
    // `tokens=0, rounds=N` checkpoint look like an execution stop signal and
    // allowed a local accounting mismatch to steer the next turn. Runtime
    // budget guidance is injected from live authoritative state instead.
    if state.consecutive_ctx_errors > 0 {
        lines.push(format!(
            "Context-window recovery attempts: {}",
            state.consecutive_ctx_errors
        ));
    }
    if let Some(delegation) = &state.delegation {
        lines.push(format!(
            "Delegation: id={}, pattern={}, completed_sub_runs={}",
            delegation.id,
            delegation.pattern,
            delegation.completed_sub_runs.len()
        ));
    }
    if lines.is_empty() {
        return None;
    }
    Some(runtime_owned_message(
        "system",
        format!("{RUNTIME_RECAP_HEADING}\n{}", lines.join("\n")),
        RuntimeMessageDelivery::Projection,
    ))
}

/// Start of the latest canonical compaction boundary, when present.
pub fn latest_compaction_boundary_start(messages: &[Value]) -> Option<usize> {
    messages.iter().rposition(|message| {
        message.get("_compact_boundary").and_then(Value::as_bool) == Some(true)
    })
}

fn compacted_canonical_turn_start(
    messages: &[Value],
) -> Result<usize, astra_turn_types::UserTurnSemanticsError> {
    let Some(boundary_index) = latest_compaction_boundary_start(messages) else {
        return Ok(0);
    };
    for (index, message) in messages.iter().enumerate().skip(boundary_index + 1).rev() {
        if !is_runtime_owned_message(message)
            && message.get("role").and_then(Value::as_str) == Some("user")
            && canonical_text_message(message, "user", false).is_some()
            && astra_turn_types::user_turn_semantics(message)?.is_some_and(|semantics| {
                semantics.objective_relation == astra_turn_types::ObjectiveRelation::Replace
            })
        {
            return Ok(index);
        }
    }
    Ok(0)
}

fn prompt_facing_content_for_role(role: &str, content: &str) -> Option<String> {
    let _ = role;
    let content = content.trim().to_string();
    if content.trim().is_empty() {
        return None;
    }
    Some(content)
}

fn contains_tool_call_frame(msg: &Value) -> bool {
    if msg.get(INCOMPLETE_TOOL_GROUP_FIELD).is_some()
        || astra_core::model_wire::responses::has_tool_continuation(msg)
    {
        return true;
    }
    if msg.get("tool_calls").is_some_and(|calls| match calls {
        Value::Null => false,
        Value::Array(calls) => !calls.is_empty(),
        _ => true,
    }) {
        return true;
    }
    if let Some(content) = msg.get("content").and_then(|c| c.as_array()) {
        return content
            .iter()
            .any(|block| block.get("type").and_then(|t| t.as_str()) == Some("tool_use"));
    }
    false
}

fn sanitize_user_visible_text(content: &str) -> String {
    let mut out = String::with_capacity(content.len());
    let mut chars = content.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            strip_escape_sequence(&mut chars);
            continue;
        }
        if ch.is_control() && !matches!(ch, '\n' | '\r' | '\t') {
            continue;
        }
        out.push(ch);
    }
    out.trim().to_string()
}

fn strip_escape_sequence<I>(chars: &mut std::iter::Peekable<I>)
where
    I: Iterator<Item = char>,
{
    match chars.peek().copied() {
        Some('[') => {
            chars.next();
            for ch in chars.by_ref() {
                if ('@'..='~').contains(&ch) {
                    break;
                }
            }
        }
        Some(']') => {
            chars.next();
            while let Some(ch) = chars.next() {
                if ch == '\u{7}' {
                    break;
                }
                if ch == '\u{1b}' && chars.peek().copied() == Some('\\') {
                    chars.next();
                    break;
                }
            }
        }
        Some(_) => {
            chars.next();
        }
        None => {}
    }
}

fn trim_to_recent_messages(mut messages: Vec<Value>) -> Vec<Value> {
    if messages.len() <= MAX_PROMPT_FACING_MESSAGES {
        return messages;
    }
    messages.drain(0..messages.len() - MAX_PROMPT_FACING_MESSAGES);
    messages
}

#[cfg(test)]
mod tests {
    use super::{
        recover_canonical_continuation_messages_with_turn_semantics, runtime_recap_message,
        sanitize_canonical_continuation_messages_with_state,
        sanitize_canonical_turn_delta_with_turn_semantics, sanitize_prompt_facing_messages,
        sanitize_prompt_facing_messages_with_state, sanitize_user_visible_messages,
    };
    use crate::conversation_log::{DelegationCompact, SessionStateCompact};
    use astra_turn_types::{
        RuntimeAuthorityLifetime, RuntimeMessageDelivery, mark_append_only_required_context,
        runtime_owned_message,
    };
    use serde_json::{Value, json};

    // The runtime owns encryption and replay; these fixtures exercise only
    // canonical grouping and preservation of already-sealed metadata.
    fn sealed_continuation(connection: &str, mut items: Vec<Value>) -> Value {
        for item in &mut items {
            item[astra_core::model_wire::responses::SEALED_ITEM] =
                json!({"origin":"session", "ciphertext":"opaque"});
        }
        json!({"connection_id":connection,
            "model":astra_core::model_wire::responses::model_binding("model"), "items":items})
    }

    #[test]
    fn replay_preserves_user_images_and_excludes_external_urls() {
        let image =
            json!({"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgo="}});
        let external = json!({"type":"image_url","image_url":{"url":"https://example.org/image"}});
        for (parts, expected) in [
            (vec![image.clone(), external.clone()], vec![image.clone()]),
            (
                vec![json!({"type":"text","text":"inspect"}), image.clone()],
                vec![json!({"type":"text","text":"inspect"}), image],
            ),
        ] {
            let message = json!({"role":"user","content":parts});
            let answer = json!({"role":"assistant","content":"answer"});
            let projected = super::sanitize_canonical_turn_delta_with_turn_semantics(
                vec![message, answer.clone()],
                false,
            )
            .unwrap();
            assert_eq!(
                projected,
                vec![json!({"role":"user","content":expected}), answer]
            );
        }
    }

    #[test]
    fn canonical_tool_results_keep_only_identity_bound_recovery_metadata() {
        use crate::tool_result_storage::{
            mark_tool_result_artifact_descriptor, mark_tool_result_run_id,
            persist_tool_result_with_descriptor, tool_result_artifact_descriptor,
            tool_result_run_id,
        };
        let dir = tempfile::tempdir().unwrap();
        let artifact = persist_tool_result_with_descriptor(
            dir.path(),
            "run-1",
            "call-1",
            "read_file",
            "large result",
        )
        .unwrap();
        let mut result =
            json!({"role":"tool", "tool_call_id":"call-1", "content":"result retained"});
        mark_tool_result_run_id(&mut result, Some("run-1")).unwrap();
        mark_tool_result_artifact_descriptor(&mut result, Some(&artifact.descriptor)).unwrap();
        let messages = vec![
            json!({"role":"user", "content":"inspect"}),
            json!({"role":"assistant", "tool_calls":[{"id":"call-1", "type":"function", "function":{"name":"read_file", "arguments":"{}"}}]}),
            result.clone(),
        ];
        let committed = sanitize_canonical_turn_delta_with_turn_semantics(messages, false).unwrap();
        assert_eq!(tool_result_run_id(&committed[2]), Some("run-1"));
        assert_eq!(
            tool_result_artifact_descriptor(&committed[2]),
            Some(artifact.descriptor)
        );
        result["tool_call_id"] = json!("different-call");
        let projected = super::project_tool_result(&result, "different-call");
        assert!(tool_result_artifact_descriptor(&projected).is_none());
    }

    #[test]
    fn canonical_restore_keeps_earlier_duplicate_evidence_across_a_boundary() {
        use crate::tool_result_storage as storage;
        let call = |id: &str| {
            json!({"role":"assistant", "tool_calls":[{
                "id":id, "type":"function", "function":{"name":"introspect", "arguments":"{}"}
            }]})
        };
        let artifact_result = |id: &str, content: &str| {
            let artifact = storage::prepare_tool_result_for_compaction(
                "run",
                id,
                "introspect",
                "complete evidence",
            )
            .unwrap();
            let mut result = json!({"role":"tool", "tool_call_id":id, "content":content});
            storage::mark_tool_result_run_id(&mut result, Some("run")).unwrap();
            storage::mark_tool_result_artifact_descriptor(&mut result, Some(&artifact.descriptor))
                .unwrap();
            result
        };
        let mut duplicate = artifact_result(
            "later",
            "[identical output retained in tool result earlier]",
        );
        duplicate["_synthetic"] = json!(true);
        duplicate[crate::compression_types::DUPLICATE_OUTPUT_CALL_ID_FIELD] = json!("earlier");
        let messages = vec![
            json!({"role":"user", "content":"first request"}),
            call("earlier"),
            artifact_result("earlier", "complete evidence"),
            json!({"role":"system", "content":"compacted", "_compact_boundary":true}),
            json!({"role":"user", "content":"continue"}),
            call("later"),
            duplicate,
        ];
        let restored =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(messages).unwrap();
        assert!(
            restored
                .iter()
                .any(|message| message["content"] == "complete evidence")
        );
        let targets = crate::compression_types::duplicate_output_targets(&restored);
        assert_eq!(targets.iter().flatten().count(), 1);
        astra_turn_types::validate_canonical_tool_pairing(&restored).unwrap();
    }

    #[test]
    fn canonical_history_preserves_scoped_sealed_provider_state() {
        use astra_core::model_wire::responses::CONTINUATION_KEY;
        let connection = uuid::Uuid::new_v4().to_string();
        let mut assistant = json!({"role":"assistant","content":"Done"});
        assistant[CONTINUATION_KEY] = sealed_continuation(
            &connection,
            vec![
                json!({"type":"reasoning"}),
                json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"Done"}]}),
            ],
        );
        let messages = vec![json!({"role":"user","content":"explain"}), assistant];
        let canonical =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(messages.clone())
                .unwrap();
        assert_eq!(
            canonical[1][CONTINUATION_KEY],
            messages[1][CONTINUATION_KEY]
        );
        assert!(
            sanitize_prompt_facing_messages(messages)[1]
                .get(CONTINUATION_KEY)
                .is_none()
        );
    }

    #[test]
    fn canonical_history_preserves_valid_anthropic_replay_blocks_and_drops_invalid() {
        use astra_core::model_wire::anthropic::REPLAY_BLOCKS_KEY;

        let valid_assistant = json!({
            "role": "assistant",
            "content": null,
            "tool_calls": [{"id": "toolu_1", "type": "function", "function": {"name": "lookup", "arguments": "{}"}}],
            REPLAY_BLOCKS_KEY: [
                {"type": "redacted_thinking", "data": "opaque-data"},
                {"type": "thinking", "thinking": "", "signature": "sig-empty"},
                {"type": "tool_use_ref", "id": "toolu_1"}
            ]
        });
        let messages = vec![
            json!({"role": "user", "content": "run"}),
            valid_assistant.clone(),
            json!({"role": "tool", "tool_call_id": "toolu_1", "content": "ok"}),
        ];
        let canonical =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(messages).unwrap();
        assert_eq!(
            canonical[1][REPLAY_BLOCKS_KEY],
            valid_assistant[REPLAY_BLOCKS_KEY]
        );

        let invalid_assistant = json!({
            "role": "assistant",
            "content": "hi",
            REPLAY_BLOCKS_KEY: [
                {"type": "thinking", "thinking": "unsigned", "signature": ""}
            ]
        });
        let invalid_canonical =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
                json!({"role": "user", "content": "hi"}),
                invalid_assistant,
            ])
            .unwrap();
        assert!(invalid_canonical[1].get(REPLAY_BLOCKS_KEY).is_none());
    }

    #[test]
    fn unsealed_plaintext_reasoning_is_not_committed() {
        use astra_core::model_wire::responses::{CONTINUATION_KEY, ResponseOutput, request};
        let connection = uuid::Uuid::new_v4().to_string();
        let secret = "ghp_abcdefghijklmnopqrstuvwxyz0123456789";
        let output = ResponseOutput {
            items: vec![
                json!({"type":"reasoning", "id":"rs", "summary":[], "content":[
                    {"type":"reasoning_text", "text":format!("inspect {secret}")}
                ]}),
                json!({"type":"function_call", "id":"fc", "call_id":"c1", "name":"read_file"}),
            ],
            ..Default::default()
        };
        let mut assistant = json!({"role":"assistant", "content":"", "tool_calls":[
            {"id":"c1", "type":"function", "function":{"name":"read_file", "arguments":"{}"}}
        ]});
        assistant[CONTINUATION_KEY] = output.continuation(&connection, "model");
        let messages = vec![
            json!({"role":"user", "content":"inspect"}),
            assistant,
            json!({"role":"tool", "tool_call_id":"c1", "content":"done"}),
        ];
        let committed = sanitize_canonical_turn_delta_with_turn_semantics(messages, false).unwrap();
        assert!(!json!(committed).to_string().contains(secret));
        let restored =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(committed).unwrap();
        assert_eq!(restored[1][CONTINUATION_KEY], json!({"invalid":true}));
        assert!(request("model", &restored, None, &connection, false, None).is_err());
        assert!(
            !json!(sanitize_user_visible_messages(restored))
                .to_string()
                .contains("reasoning_text")
        );
    }

    #[test]
    fn canonical_history_preserves_reasoning_only_responses_after_restore() {
        use astra_core::model_wire::responses::CONTINUATION_KEY;
        let connection = uuid::Uuid::new_v4().to_string();
        let mut assistant = json!({"role":"assistant", "content":""});
        assistant[CONTINUATION_KEY] =
            sealed_continuation(&connection, vec![json!({"type":"reasoning"})]);
        let expected = assistant[CONTINUATION_KEY].clone();
        let retry_content = astra_turn_types::render_append_only_runtime_authority_frame(
            "canonical_work_establishment_retry",
            RuntimeAuthorityLifetime::NextAssistantDecision,
            "retry",
        )
        .unwrap();
        let mut retry = json!({"role":"user", "content":retry_content});
        mark_append_only_required_context(
            &mut retry,
            "canonical_work_establishment_retry",
            RuntimeAuthorityLifetime::NextAssistantDecision,
        );
        let original = vec![json!({"role":"user", "content":"goal"}), assistant, retry];
        let committed = super::sanitize_canonical_turn_delta_with_turn_semantics(original, false)
            .expect("canonical commit");
        let restored =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(committed)
                .expect("canonical restore");
        assert_eq!(restored.len(), 3);
        assert_eq!(restored[1]["role"], "assistant");
        assert_eq!(restored[1]["content"], "");
        assert_eq!(restored[1][CONTINUATION_KEY], expected);
        assert_eq!(sanitize_prompt_facing_messages(restored.clone()).len(), 1);

        let mut invalid = restored;
        invalid[1][CONTINUATION_KEY]["connection_id"] = json!("invalid");
        let sanitized =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(invalid)
                .expect("invalid provider state is safely marked");
        assert_eq!(sanitized.len(), 3);
        assert_eq!(sanitized[1][CONTINUATION_KEY], json!({"invalid":true}));

        let mut orphan = json!({"role":"assistant", "content":""});
        orphan[CONTINUATION_KEY] = sealed_continuation(
            &connection,
            vec![json!({"type":"function_call", "call_id":"c", "name":"read_file"})],
        );
        let sanitized = super::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
            json!({"role":"user", "content":"goal"}),
            orphan,
        ])
        .unwrap();
        assert_eq!(sanitized.len(), 2);
        assert!(sanitized[1].get(CONTINUATION_KEY).is_some());
        assert_eq!(sanitized[1][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
    }

    #[test]
    fn canonical_history_preserves_provider_state_from_interrupted_tool_groups() {
        use astra_core::model_wire::responses::CONTINUATION_KEY;
        let continuation = || {
            sealed_continuation(
                &uuid::Uuid::new_v4().to_string(),
                vec![
                    json!({"type":"function_call","call_id":"c1","name":"read_file"}),
                    json!({"type":"function_call","call_id":"c2","name":"read_file"}),
                ],
            )
        };
        for matched in [0, 1, 2] {
            let mut assistant = json!({"role":"assistant","content":"Checking","tool_calls":[
                {"id":"c1","function":{"name":"read_file","arguments":"{}"}},
                {"id":"c2","function":{"name":"read_file","arguments":"{}"}}
            ]});
            assistant[CONTINUATION_KEY] = continuation();
            let mut messages = vec![json!({"role":"user","content":"inspect"}), assistant];
            for id in ["c1", "c2"].into_iter().take(matched) {
                messages.push(json!({"role":"tool","tool_call_id":id,"content":"file"}));
            }
            let canonical =
                super::sanitize_canonical_continuation_messages_with_turn_semantics(messages)
                    .unwrap();
            let restored =
                super::sanitize_canonical_continuation_messages_with_turn_semantics(canonical)
                    .unwrap();
            assert!(restored[1].get(CONTINUATION_KEY).is_some());
            assert_eq!(
                restored[1][super::INCOMPLETE_TOOL_GROUP_FIELD] == true,
                matched != 2,
                "{matched} recorded results"
            );
        }
        // An older projection may already have lost one call while retaining
        // its provider state. Count and identity must still match the group.
        let mut partial = json!({"role":"assistant", "tool_calls":[
            {"id":"c1", "function":{"name":"read_file", "arguments":"{}"}}
        ]});
        partial[CONTINUATION_KEY] = continuation();
        let restored = super::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
            json!({"role":"user", "content":"inspect"}),
            partial,
            json!({"role":"tool", "tool_call_id":"c1", "content":"file"}),
        ])
        .unwrap();
        assert_eq!(restored[1][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
        assert_eq!(restored[2]["tool_call_id"], "c1");
        for (id, name) in [("c2", "read_file"), ("c1", "write_file")] {
            let mut mismatch = restored[1].clone();
            mismatch
                .as_object_mut()
                .unwrap()
                .remove(super::INCOMPLETE_TOOL_GROUP_FIELD);
            mismatch[CONTINUATION_KEY] = sealed_continuation(
                &uuid::Uuid::new_v4().to_string(),
                vec![json!({"type":"function_call", "call_id":id, "name":name})],
            );
            let projected =
                super::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
                    json!({"role":"user", "content":"inspect"}),
                    mismatch,
                    restored[2].clone(),
                ])
                .unwrap();
            assert_eq!(projected[1][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
        }
        let mut complete = restored[1].clone();
        complete
            .as_object_mut()
            .unwrap()
            .remove(super::INCOMPLETE_TOOL_GROUP_FIELD);
        complete[CONTINUATION_KEY] = sealed_continuation(
            &uuid::Uuid::new_v4().to_string(),
            vec![json!({"type":"function_call", "call_id":"c1", "name":"read_file"})],
        );
        for extra in [
            json!({"role":"tool", "tool_call_id":"orphan", "content":"unrelated"}),
            json!({"role":"tool", "tool_call_id":"c1", "content":"duplicate"}),
            json!({"role":"tool", "content":"missing identity"}),
        ] {
            let projected =
                super::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
                    json!({"role":"user", "content":"inspect"}),
                    complete.clone(),
                    restored[2].clone(),
                    extra,
                ])
                .unwrap();
            assert_eq!(projected[1][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
            let restored =
                super::sanitize_canonical_continuation_messages_with_turn_semantics(projected)
                    .unwrap();
            assert_eq!(restored[1][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
        }
    }

    #[test]
    fn canonical_history_preserves_incomplete_tool_evidence_without_unmatched_calls() {
        let calls = json!([
            {"id":"c1", "function":{"name":"write_file", "arguments":"{}"}},
            {"id":"c2", "function":{"name":"read_file", "arguments":"{}"}}
        ]);
        for (tool_calls, results, expected_pairs) in [
            (calls.clone(), vec![], 2),
            (
                calls.clone(),
                vec![json!({"role":"tool", "tool_call_id":"c1", "content":"done"})],
                2,
            ),
            (
                json!([
                    {"id":"c1", "function":{"name":"write_file"}},
                    {"id":"c1", "function":{"name":"delete_file"}}
                ]),
                vec![json!({"role":"tool", "tool_call_id":"c1", "content":"done"})],
                0,
            ),
            (
                json!([{"id":"c1"}, {"id":"c1"}, {"id":"c2"}]),
                vec![
                    json!({"role":"tool", "tool_call_id":"c1", "content":"ambiguous"}),
                    json!({"role":"tool", "tool_call_id":"c2", "content":"unique"}),
                ],
                1,
            ),
            (
                json!([
                    {"id":"c1", "_astra_provider_tool_call_id":"same"},
                    {"id":"c2", "_astra_provider_tool_call_id":"same"},
                    {"id":"c3"}
                ]),
                vec![
                    json!({"role":"tool", "tool_call_id":"c1", "content":"first"}),
                    json!({"role":"tool", "tool_call_id":"c2", "content":"second"}),
                    json!({"role":"tool", "tool_call_id":"c3", "content":"unique"}),
                ],
                1,
            ),
            (
                json!([{"id":"c1"}]),
                vec![
                    json!({"role":"tool", "tool_call_id":"c1", "content":"first"}),
                    json!({"role":"tool", "tool_call_id":"c1", "content":"conflicting"}),
                ],
                0,
            ),
            (json!([{"id":"broken"}]), vec![], 0),
            (
                json!([{"id":"broken", "function":{"name":"bash", "arguments":"{"}}]),
                vec![],
                0,
            ),
            (json!([{"function":{"name":"write_file"}}]), vec![], 0),
            (json!({"invalid":true}), vec![], 0),
        ] {
            let mut suffix =
                vec![json!({"role":"assistant", "content":"", "tool_calls":tool_calls})];
            suffix.extend(results);
            let committed =
                sanitize_canonical_turn_delta_with_turn_semantics(suffix, true).unwrap();
            assert_eq!(committed[0][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
            assert_eq!(
                committed[0]["tool_calls"].as_array().unwrap().len(),
                expected_pairs
            );
            assert_eq!(committed.len(), 1 + expected_pairs);

            let mut full = vec![json!({"role":"user", "content":"work"})];
            full.extend(committed);
            let restored =
                super::sanitize_canonical_continuation_messages_with_turn_semantics(full).unwrap();
            assert_eq!(restored[1][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
            assert_eq!(
                super::sanitize_canonical_continuation_messages_with_turn_semantics(
                    restored.clone()
                )
                .unwrap(),
                restored,
            );
        }

        let complete = vec![
            json!({"role":"user", "content":"work"}),
            json!({"role":"assistant", "tool_calls":calls}),
            json!({"role":"tool", "tool_call_id":"c1", "content":"done"}),
            json!({"role":"tool", "tool_call_id":"c2", "content":"done"}),
        ];
        let complete =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(complete).unwrap();
        assert!(
            complete[1]
                .get(super::INCOMPLETE_TOOL_GROUP_FIELD)
                .is_none()
        );
    }

    #[test]
    fn incomplete_tool_group_preserves_recorded_results_and_reports_missing_outcomes() {
        let input = vec![
            json!({"role":"user", "content":"work"}),
            json!({"role":"assistant", "tool_calls":[
                {"id":"first", "function":{"name":"write_file", "arguments":"{}"}},
                {"id":"second", "function":{"name":"bash", "arguments":"{}"}}
            ]}),
            json!({"role":"tool", "tool_call_id":"first", "content":"written"}),
        ];
        let history =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(input).unwrap();
        assert_eq!(history[2]["content"], "written");
        assert_eq!(history[3]["tool_call_id"], "second");
        assert!(
            history[3]["content"]
                .as_str()
                .unwrap()
                .contains("may not have started")
        );
        assert!(
            history[3]["content"]
                .as_str()
                .unwrap()
                .contains("before retrying")
        );
    }

    #[test]
    fn canonical_restore_keeps_active_tool_evidence_across_compaction_boundaries() {
        let user = json!({"role":"user", "content":"work"});
        let pending = json!({"role":"assistant", "tool_calls":[
            {"id":"c1", "function":{"name":"write_file", "arguments":"{}"}}
        ]});
        let boundary = json!({"role":"system", "content":"compacted", "_compact_boundary":true});
        for messages in [
            vec![user.clone(), pending.clone(), boundary.clone()],
            vec![user.clone(), boundary.clone(), pending.clone()],
        ] {
            let restored =
                super::sanitize_canonical_continuation_messages_with_turn_semantics(messages)
                    .unwrap();
            assert_eq!(restored[0], user);
            assert_eq!(restored[1][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
        }

        let mut marker = json!({"role":"assistant", "content":"", "tool_calls":[]});
        marker[super::INCOMPLETE_TOOL_GROUP_FIELD] = Value::Bool(true);
        let runtime_context = runtime_owned_message(
            "user",
            "runtime retry",
            RuntimeMessageDelivery::EphemeralControl,
        );
        let unanchored_call =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
                pending,
                boundary.clone(),
                runtime_context,
            ])
            .unwrap();
        assert_eq!(unanchored_call[0][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
        let unanchored = super::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
            marker.clone(),
            boundary.clone(),
        ])
        .unwrap();
        assert_eq!(unanchored[0][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
        let new_turn = super::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
            user,
            marker,
            boundary,
            json!({"role":"user", "content":"new turn"}),
        ])
        .unwrap();
        assert_eq!(new_turn, vec![json!({"role":"user", "content":"new turn"})]);
    }

    #[test]
    fn unanchored_restore_keeps_only_unresolved_tool_evidence() {
        let calls = json!([
            {"id":"c1", "function":{"name":"write_file", "arguments":"{}"}},
            {"id":"c2", "function":{"name":"write_file", "arguments":"{}"}}
        ]);
        let assistant = json!({"role":"assistant", "tool_calls":calls});
        let first = json!({"role":"tool", "tool_call_id":"c1", "content":"done"});
        let second = json!({"role":"tool", "tool_call_id":"c2", "content":"done"});
        let user = json!({"role":"user", "content":"new turn"});

        let complete = vec![assistant.clone(), first.clone(), second];
        assert!(
            super::sanitize_canonical_continuation_messages_with_turn_semantics(complete.clone())
                .unwrap()
                .is_empty()
        );
        assert!(
            super::sanitize_canonical_replacement_with_turn_semantics(complete.clone())
                .unwrap()
                .is_empty()
        );
        let mut followed = complete;
        followed.push(user.clone());
        assert_eq!(
            super::sanitize_canonical_continuation_messages_with_turn_semantics(followed).unwrap(),
            vec![user.clone()]
        );

        let incomplete = vec![assistant, first];
        assert!(
            super::sanitize_canonical_turn_delta_with_turn_semantics(incomplete.clone(), false)
                .unwrap()
                .is_empty()
        );
        let restored =
            super::sanitize_canonical_continuation_messages_with_turn_semantics(incomplete)
                .unwrap();
        assert_eq!(restored[0][super::INCOMPLETE_TOOL_GROUP_FIELD], true);
        assert_eq!(
            super::sanitize_canonical_continuation_messages_with_turn_semantics(restored.clone())
                .unwrap(),
            restored
        );
        let mut followed = restored;
        followed.push(user.clone());
        assert_eq!(
            super::sanitize_canonical_continuation_messages_with_turn_semantics(followed).unwrap(),
            vec![user]
        );
    }

    #[test]
    fn compresses_completed_tool_pair_and_drops_reasoning_only_messages() {
        let messages = vec![
            json!({"role": "user", "content": "fix it"}),
            json!({"role": "assistant", "reasoning_content": "I should inspect files"}),
            json!({"role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "read_file"}}]}),
            json!({"role": "tool", "tool_call_id": "c1", "content": "file"}),
            json!({"role": "assistant", "content": "done"}),
        ];

        let got = sanitize_prompt_facing_messages(messages);

        assert_eq!(
            got,
            vec![
                json!({"role": "user", "content": "fix it"}),
                json!({"role": "assistant", "content": "done"}),
            ]
        );
    }

    #[test]
    fn canonical_continuation_keeps_complete_tool_evidence_as_an_atomic_group() {
        let runtime_scaffold = runtime_owned_message(
            "user",
            "retry this tool round",
            RuntimeMessageDelivery::EphemeralControl,
        );
        let messages = vec![
            json!({"role": "user", "content": "inspect the manifest"}),
            runtime_scaffold,
            json!({
                "role": "assistant",
                "content": "",
                "reasoning_content": "I should inspect it",
                "tool_calls": [
                    {
                        "id": "call-1",
                        "type": "function",
                        "function": {
                            "name": "read_file",
                            "arguments": "{\"path\":\"Cargo.toml\"}"
                        }
                    }
                ]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "call-1",
                "content": "[package]\nname = \"astra\"",
                "_astra_tool_result_advisories": ["inspect the relevant section"]
            }),
            json!({"role": "assistant", "content": "manifest inspected"}),
        ];

        let got = sanitize_canonical_continuation_messages_with_state(
            messages,
            &SessionStateCompact::default(),
        )
        .expect("valid canonical history");

        assert_eq!(got.len(), 4);
        assert_eq!(got[0]["role"], "user");
        assert_eq!(got[1]["tool_calls"][0]["id"], "call-1");
        assert_eq!(got[2]["role"], "tool");
        assert_eq!(got[2]["content"], "[package]\nname = \"astra\"");
        assert_eq!(
            got[2]["_astra_tool_result_advisories"],
            json!(["inspect the relevant section"])
        );
        let mut wire_tool = got[2].clone();
        crate::tool::result::advisory::project_advisories(&mut wire_tool);
        assert!(
            wire_tool["content"]
                .as_str()
                .unwrap()
                .contains("inspect the relevant section")
        );
        assert_eq!(got[3]["content"], "manifest inspected");
        assert!(
            got.iter()
                .all(|message| message["content"] != "retry this tool round"),
            "runtime-owned control messages must not cross a continuation boundary"
        );
    }

    fn typed_user(content: &str, relation: astra_turn_types::ObjectiveRelation) -> Value {
        let mut message = json!({"role": "user", "content": content});
        astra_turn_types::mark_user_turn_semantics(
            &mut message,
            astra_turn_types::UserTurnSemantics::new(relation, None),
        );
        message
    }

    #[test]
    fn compacted_current_turn_preserves_objective_until_typed_replacement() {
        use astra_turn_types::ObjectiveRelation;
        for relation in [
            None,
            Some(ObjectiveRelation::Unknown),
            Some(ObjectiveRelation::Acknowledge),
            Some(ObjectiveRelation::Continue),
            Some(ObjectiveRelation::Refine),
            Some(ObjectiveRelation::Correct),
            Some(ObjectiveRelation::Replace),
        ] {
            let head = typed_user("initial objective", ObjectiveRelation::Replace);
            // Identical text deliberately cannot tell the projection what to do.
            let tail = relation.map_or_else(
                || json!({"role": "user", "content": "follow-up input"}),
                |relation| typed_user("follow-up input", relation),
            );
            let answer = json!({"role": "assistant", "content": "done"});
            let messages = vec![
                head.clone(),
                json!({"role": "system", "content": "boundary", "_compact_boundary": true}),
                tail.clone(),
                answer.clone(),
            ];
            let mut expected = vec![tail, answer];
            if relation != Some(ObjectiveRelation::Replace) {
                expected.insert(0, head);
            }
            let projected = sanitize_canonical_turn_delta_with_turn_semantics(messages, false)
                .expect("valid compacted turn");
            assert_eq!(projected, expected, "relation: {relation:?}");
        }
    }

    #[test]
    fn compacted_current_turn_starts_at_last_explicit_replacement() {
        use astra_turn_types::ObjectiveRelation;
        let replacement = typed_user("replacement objective", ObjectiveRelation::Replace);
        let refinement = typed_user("additional constraint", ObjectiveRelation::Refine);
        let messages = vec![
            typed_user("obsolete head", ObjectiveRelation::Replace),
            json!({"role": "system", "content": "boundary", "_compact_boundary": true}),
            typed_user("obsolete refinement", ObjectiveRelation::Refine),
            typed_user("superseded replacement", ObjectiveRelation::Replace),
            json!({"role": "assistant", "content": "obsolete answer"}),
            replacement.clone(),
            refinement.clone(),
        ];
        let projected = sanitize_canonical_turn_delta_with_turn_semantics(messages, false)
            .expect("valid compacted turn");
        assert_eq!(projected, vec![replacement, refinement]);
    }

    #[test]
    fn compacted_current_turn_ignores_runtime_owned_replacement() {
        use astra_turn_types::ObjectiveRelation;
        let head = typed_user("initial objective", ObjectiveRelation::Replace);
        let mut control =
            runtime_owned_message("user", "control", RuntimeMessageDelivery::EphemeralControl);
        astra_turn_types::mark_user_turn_semantics(
            &mut control,
            astra_turn_types::UserTurnSemantics::new(ObjectiveRelation::Replace, None),
        );
        let messages = vec![
            head.clone(),
            json!({"role": "system", "content": "boundary", "_compact_boundary": true}),
            control,
            typed_user("  ", ObjectiveRelation::Replace),
        ];
        let projected = sanitize_canonical_turn_delta_with_turn_semantics(messages, false)
            .expect("valid compacted turn");
        assert_eq!(projected, vec![head]);
    }

    #[test]
    fn compacted_current_turn_rejects_corrupt_semantics() {
        let messages = vec![
            json!({"role": "user", "content": "objective"}),
            json!({"role": "system", "content": "boundary", "_compact_boundary": true}),
            json!({
                "role": "user", "content": "input",
                (astra_turn_types::USER_TURN_SEMANTICS_FIELD): {
                    "schema_version": 1, "objective_relation": "invalid",
                },
            }),
        ];
        assert!(sanitize_canonical_turn_delta_with_turn_semantics(messages, false).is_err());
    }

    #[test]
    fn canonical_continuation_preserves_append_only_authority_without_making_it_user_visible() {
        let mut authority = json!({
            "role": "user",
            "content": "<runtime-authority-frame>\nsettlement\n</runtime-authority-frame>"
        });
        mark_append_only_required_context(
            &mut authority,
            "final_answer_settlement",
            RuntimeAuthorityLifetime::NextAssistantDecision,
        );
        let messages = vec![
            json!({"role": "user", "content": "finish the change"}),
            authority.clone(),
            json!({"role": "assistant", "content": "I need one verification"}),
        ];

        let continuation = sanitize_canonical_continuation_messages_with_state(
            messages.clone(),
            &SessionStateCompact::default(),
        )
        .expect("valid canonical history");
        assert_eq!(continuation[1], authority);
        let completed = sanitize_canonical_turn_delta_with_turn_semantics(messages.clone(), false)
            .expect("valid completed history");
        assert_eq!(completed[1], authority);
        assert_eq!(sanitize_prompt_facing_messages(messages).len(), 2);
    }

    #[test]
    fn canonical_continuation_normalizes_structured_tool_results_to_provider_neutral_text() {
        let messages = vec![
            json!({"role": "user", "content": "inspect"}),
            json!({
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": "object-result",
                        "type": "function",
                        "function": {"name": "read_file", "arguments": "{}"}
                    },
                    {
                        "id": "annotated-result",
                        "type": "function",
                        "function": {"name": "grep", "arguments": "{}"}
                    },
                    {
                        "id": "empty-array-result",
                        "type": "function",
                        "function": {"name": "query", "arguments": "{}"}
                    },
                    {
                        "id": "lookalike-result",
                        "type": "function",
                        "function": {"name": "query", "arguments": "{}"}
                    }
                ]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "object-result",
                "content": {"error": "boom", "code": 42}
            }),
            json!({
                "role": "tool",
                "tool_call_id": "annotated-result",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "annotated-result",
                    "content": [{"type": "text", "text": "durable evidence"}],
                    "cache_control": {"type": "ephemeral"}
                }]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "empty-array-result",
                "content": []
            }),
            json!({
                "role": "tool",
                "tool_call_id": "lookalike-result",
                "content": [{"type": "tool_result", "value": {"row": 1}}]
            }),
        ];

        let got = sanitize_canonical_continuation_messages_with_state(
            messages,
            &SessionStateCompact::default(),
        )
        .expect("valid canonical history");

        assert_eq!(
            got[2]["content"].as_str(),
            Some("{\"code\":42,\"error\":\"boom\"}"),
            "provider-neutral history must keep structured JSON as readable text"
        );
        assert_eq!(
            got[3]["content"].as_str(),
            Some("durable evidence"),
            "provider cache annotations must not leak across continuation/provider boundaries"
        );
        assert_eq!(
            got[4]["content"].as_str(),
            Some("[]"),
            "unknown structured results, including empty arrays, must round-trip as stable JSON text"
        );
        assert_eq!(
            got[5]["content"].as_str(),
            Some("[{\"type\":\"tool_result\",\"value\":{\"row\":1}}]"),
            "a discriminant lookalike without the provider envelope must remain ordinary JSON data"
        );
    }

    #[test]
    fn canonical_continuation_does_not_relabel_a_mismatched_provider_tool_envelope() {
        let messages = vec![
            json!({"role": "user", "content": "inspect"}),
            json!({
                "role": "assistant",
                "tool_calls": [{
                    "id": "outer-call",
                    "type": "function",
                    "function": {"name": "read_file", "arguments": "{}"}
                }]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "outer-call",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "different-call",
                    "content": "evidence owned by a different call"
                }]
            }),
        ];

        let got = sanitize_canonical_continuation_messages_with_state(
            messages,
            &SessionStateCompact::default(),
        )
        .expect("valid canonical history");

        assert_eq!(
            got[2]["content"].as_str(),
            Some(
                "[{\"content\":\"evidence owned by a different call\",\"tool_use_id\":\"different-call\",\"type\":\"tool_result\"}]"
            ),
            "a provider envelope may be unwrapped only when its tool identity matches the canonical result"
        );
    }

    #[test]
    fn recovery_drops_corrupt_semantics_and_pre_boundary_history() {
        let messages = vec![
            json!({"role": "user", "content": "stale objective"}),
            json!({"role": "system", "content": "boundary", "_compact_boundary": true}),
            runtime_owned_message(
                "system",
                "runtime-only control",
                RuntimeMessageDelivery::EphemeralControl,
            ),
            json!({
                "role": "user",
                "content": "current objective",
                (astra_turn_types::USER_TURN_SEMANTICS_FIELD): {
                    "schema_version": "invalid",
                    "objective_relation": "replace"
                }
            }),
            json!({"role": "tool", "tool_call_id": "orphan", "content": "orphan result"}),
            json!({"role": "assistant", "content": "current answer"}),
        ];

        let (got, invalid_turn_semantics_dropped) =
            recover_canonical_continuation_messages_with_turn_semantics(messages);

        assert_eq!(invalid_turn_semantics_dropped, 1);
        assert_eq!(
            got,
            vec![
                json!({"role": "user", "content": "current objective"}),
                json!({"role": "assistant", "content": "current answer"}),
            ]
        );
    }

    #[test]
    fn canonical_continuation_drops_orphans_and_closes_missing_tool_results() {
        let messages = vec![
            json!({"role": "tool", "tool_call_id": "orphan-result", "content": "ignore me"}),
            json!({"role": "user", "content": "inspect"}),
            json!({
                "role": "assistant",
                "tool_calls": [
                    {"id": "paired", "type": "function", "function": {"name": "read_file", "arguments": "{}"}},
                    {"id": "missing", "type": "function", "function": {"name": "read_file", "arguments": "{}"}}
                ]
            }),
            json!({"role": "tool", "tool_call_id": "paired", "content": "durable evidence"}),
            json!({"role": "assistant", "content": "done"}),
        ];

        let got = sanitize_canonical_continuation_messages_with_state(
            messages,
            &SessionStateCompact::default(),
        )
        .expect("valid canonical history");

        assert_eq!(got.len(), 5);
        assert_eq!(got[1]["tool_calls"].as_array().unwrap().len(), 2);
        assert_eq!(got[1]["tool_calls"][0]["id"], "paired");
        assert_eq!(got[2]["tool_call_id"], "paired");
        assert_eq!(got[2]["content"], "durable evidence");
        assert_eq!(got[3]["tool_call_id"], "missing");
        assert!(got[3]["content"].as_str().unwrap().contains("not recorded"));
        assert!(
            got.iter()
                .all(|message| message["tool_call_id"] != "orphan-result"),
            "an orphan result must not be attached to a different call"
        );
    }

    #[test]
    fn tool_results_do_not_become_prompt_facing_system_messages() {
        let messages = vec![
            json!({"role": "user", "content": "inspect"}),
            json!({"role": "assistant", "tool_calls": [
                {"id": "c1", "function": {"name": " read_file "}},
                {"id": "c2", "function": {"name": "  "}}
            ]}),
            json!({"role": "tool", "tool_call_id": "c1", "content": "file"}),
            json!({"role": "tool", "tool_call_id": "c2", "content": "blank-name result"}),
        ];

        let got = sanitize_prompt_facing_messages(messages);

        assert_eq!(got, vec![json!({"role": "user", "content": "inspect"})]);
    }

    #[test]
    fn drops_assistant_only_visible_text_without_user_context() {
        let messages = vec![
            json!({"role": "assistant", "content": "Earlier context compacted."}),
            json!({"role": "system", "content": "status note"}),
            json!({"role": "assistant", "content": "orphan answer"}),
            json!({"role": "user", "content": "continue"}),
            json!({"role": "assistant", "content": "ok"}),
        ];

        let got = sanitize_prompt_facing_messages(messages);

        assert_eq!(
            got,
            vec![
                json!({"role": "system", "content": "status note"}),
                json!({"role": "user", "content": "continue"}),
                json!({"role": "assistant", "content": "ok"}),
            ]
        );
    }

    #[test]
    fn compaction_boundary_replaces_older_goal_stack() {
        let messages = vec![
            json!({"role": "user", "content": "3 agents review everything"}),
            json!({"role": "assistant", "content": "review summary"}),
            json!({"role": "system", "content": "arbitrary boundary text", "_compact_boundary": true}),
            json!({"role": "user", "content": "不要review啊！"}),
            json!({"role": "assistant", "reasoning_content": "Maybe review anyway"}),
            json!({"role": "assistant", "content": "明白，不做 review。"}),
        ];

        let got = sanitize_prompt_facing_messages(messages);

        assert_eq!(got.len(), 2);
        assert_eq!(got[0]["content"], "不要review啊！");
        assert_eq!(got[1]["content"], "明白，不做 review。");
        assert!(
            got.iter()
                .all(|msg| !msg["content"].as_str().unwrap_or("").contains("3 agents"))
        );
    }

    #[test]
    fn orphan_tool_result_and_unresolved_tool_call_do_not_reach_prompt() {
        let messages = vec![
            json!({"role": "user", "content": "continue"}),
            json!({"role": "tool", "tool_call_id": "missing", "content": "stale"}),
            json!({"role": "assistant", "content": "I will run bash.", "tool_calls": [{"id": "dangling", "function": {"name": "bash"}}]}),
            json!({"role": "assistant", "content": "visible"}),
        ];

        let got = sanitize_prompt_facing_messages(messages);

        assert_eq!(
            got,
            vec![
                json!({"role": "user", "content": "continue"}),
                json!({"role": "assistant", "content": "visible"}),
            ]
        );
    }

    #[test]
    fn runtime_ownership_not_text_controls_prompt_projection() {
        let ordinary = json!({"role": "user", "content": "Tools used: literal user text"});
        let owned = runtime_owned_message(
            "user",
            "arbitrary owned payload",
            RuntimeMessageDelivery::EphemeralControl,
        );
        let messages = vec![
            ordinary.clone(),
            owned,
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "skill-auto-route-analyze-session",
                    "type": "function",
                    "function": {
                        "name": "skill",
                        "arguments": "{\"skill_name\":\"analyze-session\",\"task\":\"我说过的所有话，还有回复\"}"
                    }
                }]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "skill-auto-route-analyze-session",
                "content": "<skill-loaded name=\"analyze-session\"/>\nUse this workflow."
            }),
            json!({"role": "assistant", "content": "done"}),
        ];

        let got = sanitize_prompt_facing_messages(messages);

        assert_eq!(
            got,
            vec![ordinary, json!({"role": "assistant", "content": "done"}),]
        );
    }

    #[test]
    fn anthropic_style_tool_blocks_are_compacted_without_provider_frames() {
        let messages = vec![
            json!({"role": "user", "content": "inspect"}),
            json!({
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "I will inspect."},
                    {"type": "tool_use", "id": "toolu_1", "name": "read_file", "input": {"path": "a.rs"}},
                ],
            }),
            json!({
                "role": "user",
                "content": [
                    {"type": "tool_result", "tool_use_id": "toolu_1", "content": [{"type": "text", "text": "line 1"}]},
                ],
            }),
            json!({"role": "assistant", "content": "done"}),
        ];

        let got = sanitize_prompt_facing_messages(messages);

        assert_eq!(
            got,
            vec![
                json!({"role": "user", "content": "inspect"}),
                json!({"role": "assistant", "content": "done"}),
            ]
        );
    }

    #[test]
    fn tool_result_rounds_are_dropped_instead_of_recap_injected() {
        let mut messages = vec![json!({"role": "user", "content": "inspect"})];
        for i in 0..12 {
            messages.push(json!({
                "role": "assistant",
                "tool_calls": [{"id": format!("c{i}"), "function": {"name": "grep"}}],
            }));
            messages.push(json!({
                "role": "tool",
                "tool_call_id": format!("c{i}"),
                "content": format!("match {i} {}", "x".repeat(900)),
            }));
        }

        let got = sanitize_prompt_facing_messages(messages);

        assert_eq!(got, vec![json!({"role": "user", "content": "inspect"})]);
    }

    #[test]
    fn runtime_recap_surfaces_structured_state_without_legacy_controls() {
        let state = SessionStateCompact {
            blocked_tools: vec!["stale_block".into()],
            recent_tools: vec!["read_file".into(), "grep".into()],
            budget_remaining_tokens: 1234,
            budget_remaining_rounds: 7,
            consecutive_ctx_errors: 2,
            delegation: Some(DelegationCompact {
                id: "del-1".into(),
                pattern: "fanout".into(),
                completed_sub_runs: vec![],
            }),
            ..Default::default()
        };

        let recap = runtime_recap_message(&state).expect("runtime recap");
        let content = recap["content"].as_str().unwrap();

        assert!(content.starts_with("[Session runtime recap]"));
        assert!(content.contains("Recent tools: read_file, grep"));
        assert!(
            !content.contains("write_file"),
            "schema materialization belongs in the tool surface, not recap prose"
        );
        assert!(!content.contains("checkpoint budget"));
        assert!(!content.contains("tokens=1234"));
        assert!(content.contains("Context-window recovery attempts: 2"));
        assert!(content.contains("Delegation: id=del-1, pattern=fanout, completed_sub_runs=0"));
        assert!(!content.contains("stale_block"));
    }

    #[test]
    fn sanitize_with_state_replaces_stale_runtime_recap_for_resume_prompt() {
        let semantics = astra_turn_types::UserTurnSemantics::new(
            astra_turn_types::ObjectiveRelation::Continue,
            None,
        );
        let mut user = json!({"role": "user", "content": "continue"});
        astra_turn_types::mark_user_turn_semantics(&mut user, semantics.clone());
        let messages = vec![
            user,
            runtime_owned_message(
                "system",
                "stale projection",
                RuntimeMessageDelivery::Projection,
            ),
        ];
        let state = SessionStateCompact {
            recent_tools: vec!["bash".into()],
            ..Default::default()
        };

        let got = sanitize_prompt_facing_messages_with_state(messages, &state)
            .expect("valid typed continuation metadata");

        assert_eq!(got.len(), 2);
        assert_eq!(got[0]["content"], "continue");
        assert_eq!(
            astra_turn_types::user_turn_semantics(&got[0]).unwrap(),
            Some(semantics)
        );
        let recap = got[1]["content"].as_str().unwrap();
        assert!(recap.contains("Recent tools: bash"));
        assert!(!recap.contains("stale"));
    }

    #[test]
    fn sanitize_with_state_rejects_corrupt_typed_metadata() {
        let messages = vec![json!({
            "role": "user",
            "content": "continue",
            (astra_turn_types::USER_TURN_SEMANTICS_FIELD): {
                "schema_version": "invalid",
                "objective_relation": "continue"
            }
        })];

        assert!(matches!(
            sanitize_prompt_facing_messages_with_state(messages, &SessionStateCompact::default(),),
            Err(astra_turn_types::UserTurnSemanticsError::Malformed(_))
        ));
    }

    #[test]
    fn user_visible_messages_drop_prompt_internal_recaps_and_control_bytes() {
        let messages = vec![
            json!({"role": "user", "content": "hello\u{0}"}),
            runtime_owned_message(
                "system",
                "arbitrary internal trace",
                RuntimeMessageDelivery::EphemeralControl,
            ),
            runtime_owned_message(
                "system",
                "arbitrary internal recap",
                RuntimeMessageDelivery::Projection,
            ),
            json!({"role": "tool", "content": "raw tool output"}),
            json!({"role": "assistant", "content": ""}),
            json!({"role": "assistant", "content": "\u{1b}[31mdone\u{1b}[0m"}),
            json!({"role": "system", "content": "visible status"}),
        ];

        let got = sanitize_user_visible_messages(messages);

        assert_eq!(
            got,
            vec![
                json!({"role": "user", "content": "hello"}),
                json!({"role": "assistant", "content": "done"}),
                json!({"role": "system", "content": "visible status"}),
            ]
        );
    }
}
