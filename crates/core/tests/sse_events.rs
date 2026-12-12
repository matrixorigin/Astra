//! A framed SSE block is one JSON event for every consumer.
use astra_core::sse_blocks::{SseJsonEvent, validated_sse_event};
use serde_json::json;

#[test]
fn multiline_data_and_optional_space_form_one_event() {
    let block = ": keepalive\nevent: message\ndata:{\"split\":\"ok\",\ndata: \"second\":42}\n";
    assert_eq!(
        validated_sse_event(block).unwrap(),
        Some(SseJsonEvent::Data(json!({"split": "ok", "second": 42})))
    );
}

#[test]
fn heartbeat_done_and_invalid_payloads_have_distinct_meanings() {
    assert_eq!(validated_sse_event("data:").unwrap(), None);
    for block in [
        "data: not-json",
        "data: [DONE]\ndata: {}",
        "data: {\"a\":1}\ndata: {\"b\":2}",
    ] {
        assert!(validated_sse_event(block).is_err(), "{block:?}");
    }
    assert_eq!(
        validated_sse_event("data:[DONE]").unwrap(),
        Some(SseJsonEvent::Done)
    );
}
