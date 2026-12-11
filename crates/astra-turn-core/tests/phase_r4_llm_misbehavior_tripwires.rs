//! Phase R4 — LLM-misbehavior / unhappy-path tripwires.
//!
//! ## Goal
//!
//! Plan item 3: "acknowledge that LLMs hallucinate and do not follow
//! instructions; assert the fallback/tolerance paths exist for each
//! class of misbehavior."
//!
//! These are **contract pins on the dispatch layer's tolerance** — not
//! tests of LLM correctness. They answer: *when the model or its
//! proxy emits garbage, does the accumulator stay sane?*
//!
//! Every test here constructs the specific garbage shape a real
//! misbehaving LLM (or a buggy proxy) has been observed to emit, and
//! asserts the accumulator does one of:
//!   - silently drop the event,
//!   - record an `error_message`,
//!   - or hold a defensible default value.
//!
//! No test here asserts that dispatch *accepts* the misbehavior — the
//! point is no-panic + no-wrong-positive. If dispatch ever panics on
//! any of these inputs, the agent loop aborts mid-turn and user work
//! is lost.

use astra_turn_core::chat_turn_sse_dispatch::{
    ChatTurnEdgePending, ChatTurnSseAccum, dispatch_chat_turn_sse_event_block,
};
use serde_json::{Value, json};

fn sse_block(event: &Value) -> String {
    format!("data: {}\n\n", event)
}

fn drive_all(events: &[Value]) -> ChatTurnSseAccum {
    let mut accum = ChatTurnSseAccum::default();
    let mut edge: Vec<ChatTurnEdgePending> = Vec::new();
    for e in events {
        dispatch_chat_turn_sse_event_block(&sse_block(e), &mut accum, &mut edge);
    }
    accum
}

// ─── Hallucinated tool names ─────────────────────────────────────────────

/// Contract: dispatch must NEVER panic on an empty tool name. The
/// normalizer's empty-string guard drops the event; no ill state.
#[test]
fn hallucinated_empty_tool_name_is_dropped_no_panic() {
    let ev = json!({
        "type": "tool_call_start",
        "call_id": "call-hallucinated",
        "tool": "",
        "arguments": "{}"
    });
    let a = drive_all(&[ev]);
    assert_eq!(
        a.tool_calls.len(),
        0,
        "empty tool name must not produce a tool call"
    );
}

/// Contract: dispatch must not crash on a tool name containing
/// whitespace / XML artifacts that slipped past provider-side
/// validation (matching is_valid_tool_name upstream).
#[test]
fn hallucinated_xml_artifact_tool_name_no_panic() {
    // bridge_llm_stream filters these upstream, but dispatch must
    // remain robust if something slips through a different provider.
    for name in ["<write_file>", "write file", "foo\nbar", "\"tool\""] {
        let ev = json!({
            "type": "tool_call_start",
            "call_id": "call-x",
            "tool": name,
            "arguments": "{}"
        });
        let a = drive_all(&[ev]);
        // Either captured-with-weird-name OR silently dropped — no panic.
        let _ = a.tool_calls.len();
    }
}

// ─── Malformed tool arguments ────────────────────────────────────────────

/// Contract: a `tool_call_start` with syntactically invalid arguments remains
/// observable as a batch-boundary contract violation. It must not manufacture
/// executable arguments or a partially admitted tool call.
#[test]
fn tool_call_with_malformed_args_json_remains_observable() {
    let ev = json!({
        "type": "tool_call_start",
        "call_id": "call-repair",
        "tool": "write_file",
        "arguments": r#"{"path": "/tmp/x", "content": "unterminated"#, // missing closing quote+brace
    });
    let a = drive_all(&[ev]);
    assert!(a.tool_calls.is_empty());
    assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
    assert!(
        a.error_message
            .as_deref()
            .is_some_and(|message| message.contains("arguments are malformed"))
    );
}

/// Contract: `arguments` as a non-string, non-object Value (e.g.,
/// number) — should not panic. Behaviour is best-effort: either
/// captured or dropped, but never a crash.
#[test]
fn tool_call_with_non_string_non_object_args_no_panic() {
    for bogus_args in [json!(42), json!(true), json!(null), json!([1, 2])] {
        let ev = json!({
            "type": "tool_call_start",
            "call_id": "call-bogus",
            "tool": "write_file",
            "arguments": bogus_args,
        });
        let _a = drive_all(&[ev]);
    }
}

// ─── Contradictory / out-of-order events ─────────────────────────────────

/// Contract: `text_done` is the server-owned terminal text boundary. It may
/// replace a provisional streamed prefix when a bounded provider retry (or a
/// durable replay) produced a different final answer. The typed terminal
/// boundary wins over transport-time deltas.
#[test]
fn text_done_after_deltas_replaces_provisional_accumulated_text() {
    let events = vec![
        json!({"type": "text_delta", "content": "hello "}),
        json!({"type": "text_delta", "content": "world"}),
        json!({"type": "text_done", "full_text": "something ELSE entirely"}),
    ];
    let a = drive_all(&events);
    assert_eq!(a.full_text, "something ELSE entirely");
}

/// Contract: stream identity is immutable after the authoritative
/// `session_info` bootstrap. A conflicting duplicate is a contract violation,
/// and neither identifier may be replaced because cleanup must retain the
/// original physical owner.
#[test]
fn duplicate_session_info_preserves_first_authoritative_identity() {
    let events = vec![
        json!({"type": "session_info", "session_id": "s1", "run_id": "r1"}),
        json!({"type": "session_info", "session_id": "s2", "run_id": "r2"}),
    ];
    let a = drive_all(&events);
    assert_eq!(a.session_id.as_deref(), Some("s1"));
    assert_eq!(a.run_id.as_deref(), Some("r1"));
    assert_eq!(a.error_kind, Some(astra_core::ErrorKind::ContractViolation));
}

#[test]
fn duplicate_session_info_rejects_each_identity_dimension_independently() {
    for (second_session_id, second_run_id) in [("s2", "r1"), ("s1", "r2")] {
        let events = vec![
            json!({"type": "session_info", "session_id": "s1", "run_id": "r1"}),
            json!({
                "type": "session_info",
                "session_id": second_session_id,
                "run_id": second_run_id,
            }),
        ];
        let a = drive_all(&events);
        assert_eq!(a.session_id.as_deref(), Some("s1"));
        assert_eq!(a.run_id.as_deref(), Some("r1"));
        assert_eq!(
            a.error_kind,
            Some(astra_core::ErrorKind::ContractViolation),
            "conflict session_id={second_session_id}, run_id={second_run_id}"
        );
    }
}

#[test]
fn duplicate_session_info_with_same_identity_is_idempotent() {
    let event = json!({"type": "session_info", "session_id": "s1", "run_id": "r1"});
    let a = drive_all(&[event.clone(), event]);
    assert_eq!(a.session_id.as_deref(), Some("s1"));
    assert_eq!(a.run_id.as_deref(), Some("r1"));
    assert!(a.error_kind.is_none());
}

/// Contract: `error` event after successful text streaming — the error
/// must still be recorded even if text was streaming successfully
/// before it. Upstream is responsible for deciding whether partial
/// text is usable; dispatch must not silently swallow the error.
#[test]
fn late_error_after_text_is_still_recorded() {
    let events = vec![
        json!({"type": "text_delta", "content": "partial answer"}),
        json!({"type": "error", "message": "stream stalled"}),
    ];
    let a = drive_all(&events);
    assert!(
        a.error_message.is_some(),
        "late errors must never be silently dropped"
    );
    assert!(
        a.error_message
            .as_deref()
            .unwrap()
            .contains("stream stalled"),
        "error message content must survive; got {:?}",
        a.error_message
    );
    assert_eq!(a.full_text, "partial answer");
}

// ─── Unknown / future event types ────────────────────────────────────────

/// Contract: unknown `type` values are NOT errors. Future providers
/// may introduce new event types; dispatch must ignore them silently
/// (forward-compatibility).
#[test]
fn unknown_event_type_is_ignored_no_error() {
    let ev = json!({"type": "future_event_type_v99", "payload": {"a": 1}});
    let a = drive_all(&[ev]);
    assert!(a.error_message.is_none());
    assert_eq!(a.tool_calls.len(), 0);
}

/// Contract: event with missing `type` field — treated as unknown,
/// not an error.
#[test]
fn event_missing_type_field_is_ignored_no_panic() {
    let ev = json!({"some_other_field": 123});
    let a = drive_all(&[ev]);
    assert!(a.error_message.is_none());
}

/// Contract: event with `type` that is not a string (e.g., number) —
/// must not panic; treated as unknown.
#[test]
fn event_with_non_string_type_no_panic() {
    for bad_type in [json!(42), json!(null), json!({"nested": "type"})] {
        let ev = json!({"type": bad_type, "content": "x"});
        let _a = drive_all(&[ev]);
    }
}

// ─── Error message defensive parsing ─────────────────────────────────────

/// Structured error envelopes retain a useful, bounded message without
/// exposing unrelated object fields.
#[test]
fn structured_error_message_reaches_the_caller() {
    let ev = json!({
        "type": "error",
        "message": {"detail": "db down", "code": "SERVICE_UNAVAILABLE"},
    });
    let a = drive_all(&[ev]);
    assert_eq!(a.error_message.as_deref(), Some("Error: db down"));
    let nested = drive_all(&[
        json!({"type":"error", "message":{"error":{"message":"service unavailable"}}}),
    ]);
    assert_eq!(
        nested.error_message.as_deref(),
        Some("Error: service unavailable")
    );
    let list =
        drive_all(&[json!({"type":"error", "message":{"detail":[{"msg":"invalid input"}]}})]);
    assert_eq!(list.error_message.as_deref(), Some("Error: invalid input"));
    let top_level = drive_all(&[json!({"type":"error", "error":{"message":"connection lost"}})]);
    assert_eq!(
        top_level.error_message.as_deref(),
        Some("Error: connection lost")
    );
    for status in [None, Some(500)] {
        let event = astra_turn_core::stream_events::build_runtime_error_event(
            json!({"detail":"runtime unavailable"}),
            Some("server_error"),
            status,
            None,
        );
        let received = drive_all(&[serde_json::Value::Object(event)]);
        assert_eq!(
            received.error_message.as_deref(),
            Some("Error: runtime unavailable")
        );
    }
    let opaque =
        drive_all(&[json!({"type":"error", "message":{"secret":"fixture-private-value"}})]);
    assert_eq!(
        opaque.error_message.as_deref(),
        Some("Error: unknown error")
    );
    let sensitive =
        drive_all(&[json!({"type":"error", "message":{"detail":"failed password=abcdefghijkl"}})]);
    let visible = sensitive.error_message.unwrap();
    assert!(visible.contains("failed"));
    assert!(!visible.contains("abcdefghijkl"));
    let oversized = drive_all(&[json!({"type":"error", "message":{"detail":"x".repeat(4097)}})]);
    assert_eq!(
        oversized.error_message.as_deref(),
        Some("Error: unknown error")
    );
}
