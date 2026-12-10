//! Select conversation evidence for the session-memory extractor.

use serde_json::Value;

use crate::tool::deferred_activation::parse_deferred_tool_invocation;

fn is_memory_call(name: &str, input: &Value) -> bool {
    if name == "memory" {
        return true;
    }
    if name != "invoke_tool" {
        return false;
    }
    let decoded;
    let input = if let Some(raw) = input.as_str() {
        decoded = serde_json::from_str::<Value>(raw).ok();
        let Some(decoded) = decoded.as_ref() else {
            return false;
        };
        decoded
    } else {
        input
    };
    parse_deferred_tool_invocation(input).is_ok_and(|invocation| invocation.name == "memory")
}

/// Avoid re-learning memory results or replaying the current memory write. A
/// memory operation must not discard independent facts in the user's input.
/// Retain only human input for those turns: assistant output may quote memory.
pub fn filter_memory_operation_turns(messages: &[Value]) -> Vec<Value> {
    let mut filtered = Vec::with_capacity(messages.len());
    let mut start = 0;
    let append = |filtered: &mut Vec<Value>, segment: &[Value]| {
        let mut has_call = false;
        let mut has_result = false;
        for message in segment {
            has_result |= message.get("role").and_then(Value::as_str) == Some("tool")
                && message.get("name").and_then(Value::as_str) == Some("memory");
            if message.get("role").and_then(Value::as_str) != Some("assistant") {
                continue;
            }
            let calls = message
                .get("tool_calls")
                .and_then(Value::as_array)
                .into_iter()
                .flatten();
            for call in calls {
                let function = &call["function"];
                if let Some(name) = function.get("name").and_then(Value::as_str) {
                    has_call |= is_memory_call(name, &function["arguments"]);
                }
            }
            let blocks = message
                .get("content")
                .and_then(Value::as_array)
                .into_iter()
                .flatten();
            for block in blocks {
                if block.get("type").and_then(Value::as_str) != Some("tool_use") {
                    continue;
                }
                if let Some(name) = block.get("name").and_then(Value::as_str) {
                    has_call |= is_memory_call(name, &block["input"]);
                }
            }
        }
        let has_memory = has_call || has_result;
        filtered.extend(
            segment
                .iter()
                .filter(|message| {
                    !astra_turn_types::is_runtime_owned_message(message)
                        && (!has_memory || astra_turn_types::is_human_user_message(message))
                })
                .map(astra_core::model_wire::responses::without_continuation),
        );
    };
    for (index, message) in messages.iter().enumerate() {
        if index > start && astra_turn_types::is_human_user_message(message) {
            append(&mut filtered, &messages[start..index]);
            start = index;
        }
    }
    append(&mut filtered, &messages[start..]);
    filtered
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn memory_read_keeps_user_evidence_without_relearning_results() {
        for call in [
            json!({"role":"assistant", "tool_calls":[{"function":{"name":"memory", "arguments":"{\"action\":\"recall\"}"}}]}),
            json!({"role":"assistant", "tool_calls":[{"function":{"name":"invoke_tool", "arguments":"{\"name\":\"memory\",\"arguments\":{\"action\":\"recall\"}}"}}]}),
            json!({"role":"assistant", "content":[{"type":"tool_use", "name":"memory", "input":{"action":"recall"}}]}),
        ] {
            let messages = vec![
                json!({"role":"user", "content":"I prefer concise responses; what did I choose before?"}),
                call,
                json!({"role":"tool", "name":"memory", "content":"old preference"}),
                json!({"role":"user", "content":[{"type":"tool_result", "tool_use_id":"lookup", "content":"old preference"}]}),
                json!({"role":"assistant", "content":"Your old preference was verbose."}),
            ];
            assert_eq!(
                filter_memory_operation_turns(&messages),
                vec![messages[0].clone()]
            );
        }
    }

    #[test]
    fn writes_unknown_calls_and_orphan_memory_results_keep_only_user_evidence() {
        let mut calls = vec![
            json!({"role":"assistant", "tool_calls":[{"function":{"name":"memory", "arguments":"{\"action\":\"forget\"}"}}]}),
            json!({"role":"assistant", "tool_calls":[{"function":{"name":"memory", "arguments":"not json"}}]}),
            json!({"role":"tool", "name":"memory", "content":"unknown"}),
        ];
        for action in ["remember", "update", "forget"] {
            calls.push(json!({"role":"assistant", "tool_calls":[{"function":{
                "name":"invoke_tool",
                "arguments":json!({"name":"memory","arguments":{"action":action}}).to_string()
            }}]}));
        }
        for call in calls {
            let messages = vec![
                json!({"role":"user","content":"Forget this preference; I also prefer concise answers."}),
                call,
                json!({"role":"assistant","content":"The old preference was verbose."}),
            ];
            assert_eq!(
                filter_memory_operation_turns(&messages),
                vec![messages[0].clone()]
            );
        }
    }

    #[test]
    fn ordinary_turns_remove_runtime_owned_and_private_provider_state() {
        let mut runtime = json!({"role":"user", "content":"runtime state"});
        astra_turn_types::mark_append_only_required_context(
            &mut runtime,
            "test",
            astra_turn_types::RuntimeAuthorityLifetime::NextAssistantDecision,
        );
        let messages = vec![
            json!({"role":"user","content":"inspect"}),
            runtime,
            json!({"role":"assistant","content":"done", "_astra_responses":{"items":[]}}),
        ];
        assert_eq!(
            filter_memory_operation_turns(&messages),
            vec![
                json!({"role":"user","content":"inspect"}),
                json!({"role":"assistant","content":"done"})
            ]
        );
    }
}
