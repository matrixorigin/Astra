//! Misbehaving provider responses through real parsing, admission and recovery.
#![cfg(feature = "e2e-hooks")]

use astra_runtime::server::provider_test_support::{
    ProviderGateway, ProviderObservationsFixture, ProviderResponse, ProviderScript,
    bind_server_workspace, loop_state, server_host_builder,
};
use astra_runtime::server::tool_transport::{
    ExecutionBindingSnapshot, ExecutorBinding, WorkspaceBinding,
};
use astra_runtime::turn::agentic_loop::finalization::run_agentic_loop_with_host;
use astra_services::models::{
    PromptCacheCapabilityData, PromptCacheProtocolData, PromptCacheReuseScopeData,
    PromptCacheVolatileDeliveryData, PromptCacheVolatilePlacementData,
};
use serde_json::{Value, json};

const RECOVERY: &str = "The request could not be executed; no changes were made.";

async fn recover_from_call(
    name: &str,
    arguments: &str,
    preliminary_text: &str,
) -> (Vec<Value>, Vec<Value>) {
    let message = json!({
        "role":"assistant", "content":preliminary_text,
        "tool_calls":[{"id":"call-unhappy","type":"function","function":{"name":name,"arguments":arguments}}]
    });
    let (messages, records, text, interruption, _) = run_recovery_sequence(
        message,
        &[json!({"role":"assistant","content":RECOVERY})],
        None,
    )
    .await;
    assert_eq!(text, RECOVERY);
    assert!(interruption.is_none());
    (messages, records)
}

async fn run_recovery(
    message: Value,
    recovery_content: &str,
    cache: Option<PromptCacheCapabilityData>,
) -> (
    Vec<Value>,
    Vec<Value>,
    String,
    Option<astra_turn_core::interruption::InterruptionKind>,
) {
    let (messages, records, text, interruption, _) = run_recovery_sequence(
        message,
        &[json!({"role":"assistant","content":recovery_content})],
        cache,
    )
    .await;
    (messages, records, text, interruption)
}

type RecoveryOutcome = (
    Vec<Value>,
    Vec<Value>,
    String,
    Option<astra_turn_core::interruption::InterruptionKind>,
    Vec<Value>,
);

async fn run_recovery_sequence(
    message: Value,
    followups: &[Value],
    cache: Option<PromptCacheCapabilityData>,
) -> RecoveryOutcome {
    run_scripted_recovery(message, followups, cache, None).await
}

async fn run_scripted_recovery(
    message: Value,
    followups: &[Value],
    cache: Option<PromptCacheCapabilityData>,
    first_split: Option<usize>,
) -> RecoveryOutcome {
    let workspace = tempfile::TempDir::new().unwrap();
    std::fs::write(
        workspace.path().join("evidence.txt"),
        "unchanged evidence\n",
    )
    .unwrap();
    let mut responses = vec![message.clone()];
    responses.extend(followups.iter().cloned());
    let expected_completion = responses
        .iter()
        .map(|message| {
            if message.get("tool_calls").is_some() {
                5u64
            } else {
                6u64
            }
        })
        .sum::<u64>();
    let scripted = responses.into_iter().enumerate().map(|(index, message)| {
        let body = json!({
            "id": format!("unhappy-response-{index}"),
            "model": "provider-fixture-model",
            "choices": [{
                "index": 0,
                "message": message.clone(),
                "finish_reason": if message.get("tool_calls").is_some() { "tool_calls" } else { "stop" }
            }],
            "usage": {
                "prompt_tokens_details": {"cached_tokens": 0, "cache_write_tokens": 0},
                "prompt_tokens": if index == 0 { 10 } else { 15 },
                "completion_tokens": if message.get("tool_calls").is_some() { 5 } else { 6 },
                "total_tokens": 21
            }
        });
        if index == 0 && let Some(split) = first_split {
            let (prefix, suffix) = message["content"].as_str().unwrap().split_at(split);
            let first = json!({"choices":[{"index":0,"delta":{"role":"assistant","content":prefix}}]});
            let last = json!({"choices":[{"index":0,"delta":{"content":suffix},"finish_reason":"stop"}],"usage":body["usage"]});
            return ProviderResponse::Stream {
                content_type: "text/event-stream",
                chunks: vec![
                    format!("data: {first}\n\n").into_bytes(),
                    format!("data: {last}\n\ndata: [DONE]\n\n").into_bytes(),
                ],
                release_before_chunk: None,
            };
        }
        ProviderResponse::OpenAi(body)
    }).collect();
    let gateway = ProviderGateway::start(vec![ProviderScript::new(
        "bounded recovery",
        |r| r.path == "/v1/chat/completions" && r.body["model"] == "provider-fixture-model",
        scripted,
    )])
    .await;
    let ledger = ProviderObservationsFixture::default();
    let session = format!("unhappy-fixture-{}", uuid::Uuid::new_v4());
    let mut host = server_host_builder(
        &gateway,
        &ledger,
        &session,
        "openai",
        "provider-fixture-model",
        cache,
    )
    .with_static_tool_catalog_admissible(true)
    .with_execution_binding_snapshot(ExecutionBindingSnapshot::inferred(
        WorkspaceBinding::server_sandbox(workspace.path()),
        ExecutorBinding::server_local(),
    ))
    .build();
    let mut state = loop_state(
        &session,
        Vec::new(),
        "Explain the evidence without making any changes.",
    );
    bind_server_workspace(&mut state, workspace.path()).await;
    state.skills.request_constraints.allowed_tools =
        Some(["read_file".to_owned()].into_iter().collect());
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        Box::pin(run_agentic_loop_with_host(&mut host, &mut state)),
    )
    .await
    .expect("bounded recovery")
    .unwrap();
    assert_eq!(state.llm_rounds_completed as usize, 1 + followups.len());
    assert_eq!(state.total_prompt, 10 + 15 * followups.len() as u64);
    assert_eq!(state.total_completion, expected_completion);
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("evidence.txt")).unwrap(),
        "unchanged evidence\n"
    );
    assert_eq!(ledger.attempt_count(), 1 + followups.len());
    ledger.assert_quiescent();
    gateway.assert_complete();
    let requests = gateway.requests.lock().await;
    assert_eq!(requests.len(), 1 + followups.len());
    let messages = requests.last().expect("at least the initial request").body["messages"]
        .as_array()
        .unwrap()
        .clone();
    let request_bodies = requests
        .iter()
        .map(|request| request.body.clone())
        .collect();
    let records = state
        .stall
        .tool_call_records
        .iter()
        .map(|record| serde_json::to_value(record).unwrap())
        .collect();
    let interruption_kind = state.interruption.as_ref().map(|r| r.kind);
    (
        messages,
        records,
        state.final_text,
        interruption_kind,
        request_bodies,
    )
}
fn paired_failure(messages: &[Value]) -> &str {
    let assistant = messages
        .iter()
        .find(|m| m.pointer("/tool_calls/0/id").and_then(Value::as_str) == Some("call-unhappy"))
        .expect("real assistant tool request");
    assert_eq!(assistant["tool_calls"].as_array().unwrap().len(), 1);
    let results: Vec<_> = messages
        .iter()
        .filter(|m| m["role"] == "tool" && m["tool_call_id"] == "call-unhappy")
        .collect();
    assert_eq!(results.len(), 1, "exactly one actual admission result");
    results[0]["content"].as_str().unwrap()
}

#[tokio::test]
async fn unhappy_tool_call_with_invalid_json_args() {
    let (messages, records) = recover_from_call("read_file", "{broken", "").await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["disposition"], "rejected");
    assert_eq!(records[0]["ok"], false);
    let rejection: Value =
        serde_json::from_str(records[0]["result_full"].as_str().unwrap()).unwrap();
    assert_eq!(rejection["status"], "rejected");
    assert_eq!(rejection["error_kind"], "tool_call_arguments_invalid");
    let (body, guidance) = paired_failure(&messages)
        .split_once("\n\n[Runtime tool guidance]\n")
        .expect("the model receives both the rejection and its execution facts");
    let wire_rejection: Value = serde_json::from_str(body).unwrap();
    assert_eq!(wire_rejection["error_kind"], "tool_call_arguments_invalid");
    assert!(guidance.contains("\"execution\":\"not_executed\""));
}

#[tokio::test]
async fn unhappy_tool_call_to_unknown_tool_name() {
    for prose in ["", "I will check the evidence."] {
        let (messages, records) = recover_from_call("nonexistent_synth_tool", "{}", prose).await;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["disposition"], "rejected");
        assert_eq!(records[0]["ok"], false);
        let (body, guidance) = paired_failure(&messages)
            .split_once("\n\n[Runtime tool guidance]\n")
            .expect("paired rejection with execution facts");
        let rejection: Value = serde_json::from_str(body).unwrap();
        assert_eq!(rejection["error_kind"], "tool_unavailable");
        assert_eq!(rejection["reason"], "tool_not_offered");
        assert_eq!(records[0]["error_kind"], "tool_unavailable");
        assert_eq!(rejection["executed"], false);
        assert!(body.contains("nonexistent_synth_tool"));
        assert!(guidance.contains(r#""execution":"not_executed""#));
    }
}

#[tokio::test]
async fn malformed_sibling_preserves_wire_rejections_and_valid_execution() {
    let message = json!({"role":"assistant","content":"","tool_calls":[
        {"id":"absent","type":"function","function":{"name":"old_tool","arguments":"{}"}},
        {"id":"bad","type":"function","function":{"name":"read_file","arguments":"{broken"}},
        {"id":"read","type":"function","function":{"name":"read_file","arguments":r#"{"path":"evidence.txt"}"#}},
        {"id":"also-absent","type":"function","function":{"name":"another_tool","arguments":"{}"}}
    ]});
    let (messages, records, answer, interruption) = run_recovery(message, RECOVERY, None).await;
    assert_eq!(answer, RECOVERY);
    assert!(interruption.is_none());
    assert_eq!(records.len(), 4);
    let calls = messages
        .iter()
        .find_map(|m| m["tool_calls"].as_array())
        .unwrap();
    assert_eq!(
        calls.iter().map(|call| &call["id"]).collect::<Vec<_>>(),
        ["absent", "bad", "read", "also-absent"]
    );
    for id in ["absent", "bad", "read", "also-absent"] {
        let mut results = messages.iter().filter(|m| m["tool_call_id"] == id);
        let text = results.next().unwrap()["content"].as_str().unwrap();
        assert!(results.next().is_none());
        assert!(
            text.contains(match id {
                "read" => "unchanged evidence",
                "bad" => "tool_call_arguments_invalid",
                _ => "tool_not_offered",
            }),
            "{text}"
        );
    }
}

fn assert_textless_settlement(messages: &[Value], records: &[Value]) {
    assert!(records.is_empty(), "no tool invocation was admitted");
    assert!(
        messages
            .iter()
            .all(|message| message.get("tool_calls").is_none() && message["role"] != "tool")
    );
    let settlement = messages
        .iter()
        .filter_map(|message| message["content"].as_str())
        .filter_map(|content| content.strip_prefix("<astra-runtime-context>\n"))
        .filter_map(|content| content.strip_suffix("\n</astra-runtime-context>"))
        .filter_map(|content| serde_json::from_str::<Value>(content).ok())
        .find(|context| context["schema"] == "final_answer_settlement.v1")
        .expect("text-only settlement accompanies recovery");
    assert_eq!(settlement["signal"], "textless_provider_response");
    assert_eq!(settlement["authority"], "runtime_bounded_text_only_retry");
    assert_eq!(settlement["evidence"]["rounds_completed"], 1);
    assert_eq!(settlement["evidence"]["tool_calls_completed"], 0);
}

#[tokio::test]
async fn unhappy_assistant_final_then_extra_tool_calls() {
    let (messages, records) = recover_from_call(
        "read_file",
        "{\"path\":\"missing-file\"}",
        "Premature final answer.",
    )
    .await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["disposition"], "executed");
    assert_eq!(records[0]["ok"], false);
    assert!(paired_failure(&messages).contains("PATH_RESOLUTION_FAILED"));
    // The public loop delivers only the later answer after real tool completion.
}

#[tokio::test]
async fn text_only_degraded_tool_request_is_rejected_and_reported_before_final_answer() {
    let unknown = r#"<|tool_calls_section_begin|><|tool_call_begin|>functions.nonexistent_synth_tool:0<|tool_call_argument_begin|>{}<|tool_call_end|><|tool_calls_section_end|>"#;
    let attempted_read = r#"<|tool_calls_section_begin|><|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"evidence.txt"}<|tool_call_end|><|tool_calls_section_end|>"#;
    let no_cache = PromptCacheCapabilityData {
        protocol: PromptCacheProtocolData::None,
        volatile_placement: PromptCacheVolatilePlacementData::Free,
        volatile_delivery: PromptCacheVolatileDeliveryData::All,
        reuse_scope: None,
    };
    let cached = PromptCacheCapabilityData {
        protocol: PromptCacheProtocolData::OpenAiAutoPrefix,
        volatile_placement: PromptCacheVolatilePlacementData::AppendOnlyUserTail,
        volatile_delivery: PromptCacheVolatileDeliveryData::RequiredOnly,
        reuse_scope: Some(PromptCacheReuseScopeData::ConversationTurns),
    };
    let native_read = json!({
        "role":"assistant", "content":"",
        "tool_calls":[{"id":"call-text-only-read","type":"function","function":{
            "name":"read_file","arguments":"{\"path\":\"evidence.txt\"}"
        }}]
    });
    let cases = [
        (
            "default cache, prose plus K2",
            None,
            format!("I will read the evidence now.\n{attempted_read}"),
        ),
        (
            "explicit no-cache, bare K2",
            Some(no_cache),
            attempted_read.to_owned(),
        ),
        (
            "cached route, prose plus K2",
            Some(cached),
            format!("I will read the evidence now.\n{attempted_read}"),
        ),
    ];

    for (label, cache, reply) in cases {
        let (messages, records, answer, interruption, requests) = run_recovery_sequence(
            json!({"role":"assistant","content":unknown}),
            &[
                json!({"role":"assistant","content":reply}),
                json!({"role":"assistant","content":"The evidence is unchanged."}),
            ],
            cache,
        )
        .await;
        assert_eq!(answer, "The evidence is unchanged.", "{label}");
        assert!(interruption.is_none(), "{label}");
        assert_eq!(requests.len(), 3, "{label}");
        assert!(
            records.iter().any(|record| {
                record["name"] == "read_file"
                    && record["ok"] == false
                    && record["disposition"] == "rejected"
            }),
            "{label}: {records:?}"
        );
        assert!(
            !records.iter().any(|record| {
                record["name"] == "read_file" && record["disposition"] == "executed"
            }),
            "{label}: {records:?}"
        );
        assert!(
            messages.iter().any(|entry| {
                entry["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("text-only") || text.contains("read_file"))
            }),
            "{label}"
        );
    }

    // The provider can also return a native call on the same text-only route;
    // it must reach the same rejection receipt without gaining execution authority.
    let (messages, records, answer, interruption, requests) = run_recovery_sequence(
        json!({"role":"assistant","content":unknown}),
        &[
            native_read,
            json!({"role":"assistant","content":"The evidence is unchanged."}),
        ],
        Some(no_cache),
    )
    .await;
    assert_eq!(answer, "The evidence is unchanged.");
    assert!(interruption.is_none());
    assert_eq!(requests.len(), 3);
    assert!(records.iter().any(|record| {
        record["name"] == "read_file"
            && record["ok"] == false
            && record["disposition"] == "rejected"
    }));
    assert!(
        !records
            .iter()
            .any(|record| { record["name"] == "read_file" && record["disposition"] == "executed" })
    );
    assert!(messages.iter().any(|entry| {
        entry["content"]
            .as_str()
            .is_some_and(|text| text.contains("read_file"))
    }));
}

#[tokio::test]
async fn indented_kimi_examples_remain_literal_in_the_agent_loop_for_all_line_endings() {
    let call = r#"<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"evidence.txt"}<|tool_call_end|>"#;
    for line_ending in ["\n", "\r\n", "\r"] {
        let answer = format!("Example.\n\n    {call}").replace('\n', line_ending);
        let (messages, records, delivered, interruption, requests) =
            run_recovery_sequence(json!({"role":"assistant","content":answer}), &[], None).await;
        assert_eq!(delivered, answer, "line_ending={line_ending:?}");
        assert!(
            records.is_empty(),
            "line_ending={line_ending:?}: {records:?}"
        );
        assert!(interruption.is_none(), "line_ending={line_ending:?}");
        assert_eq!(requests.len(), 1, "line_ending={line_ending:?}");
        assert!(messages.iter().all(|message| message["role"] != "tool"));
    }
}

#[tokio::test]
async fn unhappy_degraded_tool_call_to_unknown_tool_name_uses_bounded_recovery_and_exhaustion() {
    let message = |payload: &str| json!({"role":"assistant","content":payload});
    let degraded_payloads = [
        r#"<|tool_calls_section_begin|><|tool_call_begin|>functions.nonexistent_synth_tool:0<|tool_call_argument_begin|>{}<|tool_call_end|><|tool_calls_section_end|>"#,
        r#"<|open|>tools<|sep|><|open|>call tool="nonexistent_synth_tool"<|sep|>{}<|close|>call<|sep|><|close|>tools<|sep|>"#,
        r#"<invoke name="nonexistent_synth_tool"></invoke>"#,
        r#"<tool_call>nonexistent_synth_tool {}</tool_call>"#,
        r#"<｜DSML｜ calls><｜DSML｜ invoke name="nonexistent_synth_tool"></｜DSML｜ invoke></｜DSML｜ calls>"#,
    ];

    for payload in degraded_payloads {
        let (messages, records, final_text, interruption) =
            run_recovery(message(payload), RECOVERY, None).await;
        assert_eq!(final_text, RECOVERY, "payload={payload}");
        assert!(interruption.is_none(), "payload={payload}");
        assert_textless_settlement(&messages, &records);
    }

    // Cache-preserving recovery keeps the tool surface. With caching disabled
    // the same settlement uses tool_choice=none. Neither can expose a call.
    let no_cache = PromptCacheCapabilityData {
        protocol: PromptCacheProtocolData::None,
        volatile_placement: PromptCacheVolatilePlacementData::Free,
        volatile_delivery: PromptCacheVolatileDeliveryData::All,
        reuse_scope: None,
    };
    let mixed = format!("{RECOVERY}\n{}", degraded_payloads[0]);
    for cache in [None, Some(no_cache)] {
        for (reply, expected) in [
            ("", ""),
            (degraded_payloads[0], ""),
            (&mixed, RECOVERY),
            (RECOVERY, RECOVERY),
        ] {
            let (messages, records, final_text, interruption) =
                run_recovery(message(degraded_payloads[0]), reply, cache).await;
            assert_textless_settlement(&messages, &records);
            assert_eq!(final_text.trim(), expected);
            assert_eq!(
                interruption,
                expected
                    .is_empty()
                    .then_some(astra_turn_core::interruption::InterruptionKind::EmptyCompletion)
            );
        }
    }
}

#[tokio::test]
async fn nested_markdown_examples_cannot_dispatch_a_read() {
    let call = r#"<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"evidence.txt"}<|tool_call_end|>"#;
    for prefix in [
        "* Item\n\n  \t>     ",
        "* Item\n\n    >     ",
        "> item\n> - example\n    \n>     ",
    ] {
        let answer = format!("{prefix}{call}");
        for split in [None, Some(prefix.find('>').unwrap()), Some(prefix.len())] {
            let (_, records, delivered, interruption, requests) = run_scripted_recovery(
                json!({"role":"assistant","content":answer}),
                &[],
                None,
                split,
            )
            .await;
            assert!(records.is_empty(), "{prefix:?}, {split:?}");
            assert_eq!(requests.len(), 1, "{prefix:?}, {split:?}");
            assert_eq!(delivered, answer);
            assert!(interruption.is_none());
        }
    }
}

#[tokio::test]
async fn discarded_attempts_with_prose_require_bounded_recovery() {
    let plan = "I will check the evidence.";
    let unknown = r#"<|tool_call_begin|>functions.nonexistent_synth_tool:0<|tool_call_argument_begin|>{}<|tool_call_end|>"#;
    for message in [
        json!({"role":"assistant","content":plan,"tool_calls":[{
            "id":"call-unknown","type":"function",
            "function":{"name":"bad name","arguments":"{}"}
        }]}),
        json!({"role":"assistant","content":format!("{plan}\n{unknown}")}),
    ] {
        let (messages, records, answer, interruption) =
            run_recovery(message.clone(), RECOVERY, None).await;
        assert_textless_settlement(&messages, &records);
        assert_eq!(answer, RECOVERY);
        assert!(interruption.is_none());
        let (messages, records, answer, interruption) = run_recovery(message, "", None).await;
        assert_textless_settlement(&messages, &records);
        assert!(answer.is_empty());
        assert_eq!(
            interruption,
            Some(astra_turn_core::interruption::InterruptionKind::EmptyCompletion)
        );
    }
}

#[tokio::test]
async fn unoffered_calls_stop_with_a_tool_reason_and_never_settle_on_a_plan() {
    // Reordering, duplication and invalid arguments cannot make a missing
    // name executable. Each call must keep its own rejection on exhaustion.
    let attempt =
        |round: usize, names: &[&str]| {
            let calls: Vec<_> = names.iter().enumerate().map(|(index, name)| json!({
            "id":format!("call-{round}-{index}"), "type":"function",
            "function":{"name":name,"arguments":if round == 2 { "{broken" } else { "{}" }}
        })).collect();
            json!({"role":"assistant","content":"I will check the evidence.","tool_calls":calls})
        };
    for names in [&["absent"][..], &["first", "second"][..]] {
        let mut reordered = names.to_vec();
        reordered.reverse();
        reordered.push(names[0]);
        let (_, records, answer, interruption, requests) = run_recovery_sequence(
            attempt(1, names),
            &[attempt(2, &reordered), attempt(3, names)],
            None,
        )
        .await;
        assert_eq!(requests.len(), 3);
        assert_eq!(records.len(), 3 * names.len() + 1);
        for record in records {
            assert_eq!(record["disposition"], "rejected");
            let result: Value =
                serde_json::from_str(record["result_full"].as_str().unwrap()).unwrap();
            assert_eq!(result["reason"], "tool_not_offered");
            assert_eq!(result["retryable"], false);
            assert!(
                result["error"]
                    .as_str()
                    .unwrap()
                    .contains(record["name"].as_str().unwrap())
            );
        }
        assert!(answer.is_empty(), "{answer:?}");
        assert_eq!(
            interruption,
            Some(astra_turn_core::interruption::InterruptionKind::ExecutionIncomplete)
        );
    }
    // A changed tool set is a different attempt. Let the model recover.
    let (_, _, answer, interruption, requests) = run_recovery_sequence(
        attempt(1, &["first"]),
        &[
            attempt(2, &["first"]),
            attempt(3, &["other"]),
            json!({"role":"assistant", "content":RECOVERY}),
        ],
        None,
    )
    .await;
    assert_eq!(requests.len(), 4);
    assert!(interruption.is_none());
    assert_eq!(answer, RECOVERY);
}

#[tokio::test]
async fn repeated_discarded_actions_cannot_settle_on_a_plan() {
    let attempt = |id: &str| {
        json!({
            "role":"assistant","content":"I will check the evidence.","tool_calls":[{
                "id":id,"type":"function",
                "function":{"name":"bad name","arguments":"{}"}
            }]
        })
    };
    let (messages, records, answer, interruption, requests) =
        run_recovery_sequence(attempt("first"), &[attempt("second")], None).await;
    assert_textless_settlement(&messages, &records);
    assert_eq!(requests.len(), 2);
    assert!(answer.is_empty(), "{answer:?}");
    assert_eq!(
        interruption,
        Some(astra_turn_core::interruption::InterruptionKind::EmptyCompletion)
    );
}
