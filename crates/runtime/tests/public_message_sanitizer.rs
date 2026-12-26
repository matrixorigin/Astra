use astra_runtime::turn::strip_internal_runtime_markers;
use serde_json::json;

#[test]
fn hosts_can_sanitize_messages_without_losing_provider_state() {
    let mut messages = vec![
        json!({
            "role": "assistant",
            "content": "checking",
            "reasoning_content": "provider reasoning",
            "_round_index": 2,
            "_timestamp": 123,
            "tool_calls": [{
                "id": "call_internal",
                "_astra_provider_tool_call_id": "call_provider",
                "type": "function",
                "function": {"name": "lookup", "arguments": "{}"}
            }]
        }),
        json!({
            "role": "tool",
            "tool_call_id": "call_internal",
            "content": "ok",
            "_tool_name": "lookup",
            "_round_index": 2
        }),
    ];

    strip_internal_runtime_markers(&mut messages);

    assert_eq!(
        messages,
        vec![
            json!({
                "role": "assistant",
                "content": "checking",
                "reasoning_content": "provider reasoning",
                "tool_calls": [{
                    "id": "call_provider",
                    "type": "function",
                    "function": {"name": "lookup", "arguments": "{}"}
                }]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "call_provider",
                "content": "ok"
            }),
        ]
    );
}
