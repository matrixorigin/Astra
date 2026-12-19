use super::*;
use astra_services::chatgpt::{ChatgptConfig, ConnectionOperation};
use astra_services::{
    DatabaseModelService, FernetTokenEncryptor, ModelService, UserModelCreateRequestData,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU32, Ordering},
};

#[allow(dead_code)]
mod fixture {
    use astra_services as services;
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../services/tests/common/chatgpt_fixture.rs"
    ));
}

#[derive(Default)]
struct Attempts {
    next: AtomicU32,
    finished: Mutex<Vec<astra_services::InferenceInvocationTerminal>>,
    measured_inputs: Mutex<Vec<u64>>,
    snapshots: Mutex<Vec<super::UsageSnapshot>>,
}

fn test_responses_route() -> LlmExecutionRoute<'static> {
    LlmExecutionRoute {
        usage_attestation: None,
        device_binding: None,
        inference_protocol: Some(LlmProviderProtocol::OpenAiResponses),
        response_scope: Some("scope"),
        subscription: None,
        fixed_temperature: None,
        supported_reasoning_efforts: None,
        thinking_protocol: None,
        model_name: "model",
        wire_model_name: None,
        api_key: "key",
        base_url: "http://localhost",
        provider: "openai",
        header_overrides: None,
        request_body_overrides: None,
        completions_url_override: None,
        request_timeout: None,
    }
}

#[test]
fn provider_diagnostic_distinguishes_opaque_and_filtered_fields_without_echoing_them() {
    let route = LlmExecutionRoute {
        api_key: "model_not_found",
        ..test_responses_route()
    };
    let inspect = |event| {
        json!(stream_rejection_diagnostics(
            &route, None, None, &event, false
        ))
    };
    assert_eq!(
        inspect(json!({"type":"error","message":"private"})),
        json!({"code":"missing","error_type":"missing"})
    );
    assert_eq!(
        inspect(
            json!({"type":"error","status":503,"error":{"status":502,"code":"model_not_found","type":42}})
        ),
        json!({"code":"filtered","error_type":"malformed"})
    );
    let refusal = inspect(
        json!({"type":"error","error":{"code":"cyber_policy","type":"invalid_request","message":"private"}}),
    );
    assert_eq!(
        refusal,
        json!({"code":{"recognized":"cyber_policy"},"error_type":{"recognized":"invalid_request_error"},"policy":"cybersecurity"})
    );
    let filtered = inspect(
        json!({"type":"response.incomplete","response":{"incomplete_details":{"reason":"content_filter"}}}),
    );
    assert_eq!(filtered["code"]["recognized"], "content_filter");
    assert_eq!(filtered["policy"], "content");
    for event in [
        json!({"type":"error","error":{"code":"cyber_policy","type":"content_filter"}}),
        json!({"type":"error","code":"cyber_policy","error":{"code":"content_filter"}}),
        json!({"type":"response.failed","error":{"type":"content_filter"},"response":{"error":{"type":"cyber_policy"}}}),
        json!({"type":"response.incomplete","response":{"error":{"code":"cyber_policy"},"incomplete_details":{"reason":"content_filter"}}}),
    ] {
        let diagnostic = inspect(event);
        assert!(diagnostic.get("policy").is_none(), "{diagnostic}");
    }
    let consistent = inspect(
        json!({"type":"error","code":"content_policy_violation","error":{"code":"content_filter"}}),
    );
    assert_eq!(consistent["policy"], "content");
    let nested =
        inspect(json!({"type":"response.failed","response":{"error":{"status_code":503}}}));
    assert_eq!(nested["event_status"], 503);
    let opaque = |code, message| {
        inspect(json!({"type":"error","error":{
            "status_code":503,"code":code,"type":"invalid_request_error","message":message
        }}))
    };
    let evidence = opaque("private", "one");
    assert!(evidence["fingerprint"].is_u64());
    assert_eq!(evidence, opaque("private", "two"));
    assert_ne!(
        evidence["fingerprint"],
        opaque("other", "one")["fingerprint"]
    );
    assert_eq!(evidence["code"], "unrecognized");
    assert_eq!(evidence["event_status"], 503);
    assert_eq!(
        evidence["error_type"]["recognized"],
        "invalid_request_error"
    );
    assert!(!evidence.to_string().contains("private"));
    for code in ["private text", "model_not_found", &"x".repeat(129)] {
        assert!(opaque(code, "one").get("fingerprint").is_none());
    }
}

#[test]
fn stream_logs_limit_provider_fields_to_direct_http_and_filter_credentials() {
    use tracing_subscriber::prelude::*;
    let capture = super::super::tests::ProviderLogCapture::default();
    let route = LlmExecutionRoute {
        api_key: "private-credential-canary",
        ..test_responses_route()
    };
    let event = json!({"type":"response.failed","response":{
        "output":"private output",
        "error":{"code":"unknown_code","type":"private-credential-canary",
                 "message":format!("diagnostic line\n{}", "x".repeat(600))}
    }});
    tracing::subscriber::with_default(tracing_subscriber::registry().with(capture.clone()), || {
        for direct_http in [false, true] {
            let diagnostic = stream_rejection_diagnostics(
                &route,
                None,
                Some("req_0123456789abcdef"),
                &event,
                direct_http,
            );
            let public = json!(diagnostic).to_string();
            assert!(!public.contains("diagnostic line") && !public.contains("unknown_code"));
        }
    });
    let logs = capture.0.lock().unwrap();
    let details: Vec<_> = logs
        .iter()
        .filter(|e| e.contains_key("upstream_message"))
        .collect();
    assert_eq!(details.len(), 1);
    assert_eq!(details[0]["upstream_code"], "unknown_code");
    assert_eq!(details[0]["provider_request_id"], "req_0123456789abcdef");
    assert!(details[0]["upstream_message"].starts_with("diagnostic line "));
    assert!(details[0]["upstream_message"].len() <= 512);
    assert!(!format!("{logs:?}").contains("private"));
}

#[test]
fn output_observation_fails_closed_for_contradictory_or_malformed_metadata() {
    for event in [
        json!({"type":"response.output_item.done","item":{"type":"reasoning","status":"in_progress"}}),
        json!({"type":"response.output_item.done","item":{"type":"message","role":"assistant","content":[],"status":"incomplete"}}),
        json!({"type":"response.created","response":{"id":"resp-1","output":[],"status":"completed"}}),
        json!({"type":"response.in_progress","response":{"id":"resp-1","output":[],"status":"queued"}}),
        json!({"type":"response.queued","response":{"id":"resp-1","output":[],"completed_at":123}}),
        json!({"type":"error","code":"server_error","response":{"id":"resp-1","output":[],"status":"completed"}}),
        json!({"type":"response.created","response":{"id":"resp-1","output":[],"object":"other"}}),
        json!({"type":"response.created","response":{}}),
        json!({"type":"response.created","response":{"id":"resp-1"}}),
        json!({"type":"response.created","response":{"id":"resp-1","output":[],"tool_calls":[{"name":"lookup"}]}}),
        json!({"type":"response.created","response":{"id":"resp-1","output":[],"extension":{"tool_calls":[{"name":"lookup"}]}}}),
        json!({"type":"response.reasoning_text.delta","delta":"thinking","item_id":{"bad":"id"}}),
        json!({"type":"error","error":{"code":"server_error","param":{"bad":"param"}}}),
        json!({"type":"error","code":"server_error","request_id":{"tool_calls":[{"name":"lookup"}]}}),
        json!({"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[]},"tool_calls":[{"name":"lookup"}]}),
        json!({"type":"response.output_item.added","item":{"type":"reasoning","summary":[{"type":"summary_text","text":"thinking","tool_calls":[{"name":"lookup"}]}]}}),
        json!({"type":"response.reasoning_text.delta","delta":"thinking","tool_calls":[{"name":"lookup"}]}),
        json!({"type":"response.reasoning_text.delta","delta":"thinking","text":"visible"}),
        json!({"type":"error","error":{"code":"server_error","tool_calls":[{"name":"lookup"}]}}),
    ] {
        assert!(!before_response_output(&event), "{event}");
    }
    for event in [
        json!({"type":"response.created","response":{"id":"resp-1","output":[]}}),
        json!({"type":"response.created","response":{"id":"resp-1","output":[],"status":"in_progress","completed_at":null}}),
        json!({"type":"response.queued","response":{"id":"resp-1","output":[],"status":"queued"}}),
        json!({"type":"response.reasoning_summary_text.delta","delta":"thinking"}),
        json!({"type":"response.reasoning_summary_part.added","part":{"type":"summary_text","text":""}}),
        json!({"type":"response.output_item.done","item":{"type":"reasoning","summary":[{"type":"summary_text","text":"thinking"}]}}),
        json!({"type":"error","error":{"code":"server_error","message":"temporary"}}),
    ] {
        assert!(before_response_output(&event), "{event}");
    }
}

#[tokio::test(start_paused = true)]
async fn malformed_sse_frames_and_unread_error_tail_forbid_recovery() {
    let error = "data: {\"type\":\"error\",\"error\":{\"code\":\"server_error\"}}\n\n";
    let cases = [
        (format!(": ping\n\n{error}"), true),
        (format!("event: message\n{error}"), true),
        (format!("event: other\nevent: message\n{error}"), true),
        (format!("event: message\nevent: other\n{error}"), false),
        (
            format!("event: response.function_call_arguments.delta\ndata:\n\n{error}"),
            false,
        ),
        (
            format!(
                "event: response.output_text.delta\ndata: {{\"type\":\"response.reasoning_text.delta\",\"delta\":\"thinking\"}}\n\n{error}"
            ),
            false,
        ),
        (
            format!(
                "{error}data: {{\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}}\n\n"
            ),
            false,
        ),
        (format!("{error}data: {{"), false),
        (
            "data: {\"type\":\"error\",\"error\":{\"code\":\"server_error\"}}\r\n\r\n".to_string(),
            true,
        ),
    ];
    for (body, expected) in cases {
        let response = reqwest::Response::from(
            axum::http::Response::builder()
                .status(200)
                .body(reqwest::Body::from(body.clone()))
                .unwrap(),
        );
        let Err(StreamCollectError::Provider {
            error, rejected, ..
        }) = collect(
            response,
            None,
            &test_responses_route(),
            &HashSet::new(),
            LlmCancel::None,
            None,
            Instant::now(),
            None,
            None,
            None,
        )
        .await
        else {
            panic!("expected provider error for {body:?}")
        };
        assert!(rejected);
        assert_eq!(error.kind, astra_core::ErrorKind::ServerError);
        let details: Value = serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
        assert_eq!(details["stream_before_output"], expected, "{body:?}");
    }

    // Identical wire data must not change the recovery decision just because
    // the transport split it after the terminal error frame.
    for (tail, delay_ms, expected) in [
        ("", 0, true),
        ("\n", 0, true),
        ("\n", 50, true),
        // At the grace boundary the timer wins, even if a blank chunk and
        // EOF are both ready in the same poll.
        ("\n", 200, false),
        (
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\n",
            0,
            false,
        ),
        ("data: {", 0, false),
    ] {
        let chunks = futures_util::stream::iter([Ok::<_, std::io::Error>(error)]).chain(
            futures_util::stream::once(async move {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                Ok(tail)
            }),
        );
        let response = reqwest::Response::from(
            axum::http::Response::builder()
                .status(200)
                .body(reqwest::Body::wrap_stream(chunks))
                .unwrap(),
        );
        let Err(StreamCollectError::Provider { error, .. }) = collect(
            response,
            None,
            &test_responses_route(),
            &HashSet::new(),
            LlmCancel::None,
            None,
            Instant::now(),
            None,
            None,
            None,
        )
        .await
        else {
            panic!("expected provider error")
        };
        let details: Value = serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            details["stream_before_output"], expected,
            "tail={tail:?}, delay_ms={delay_ms}"
        );
    }

    // An open tail cannot erase the rejection. Only a recoverable error
    // spends any of the remaining budget waiting for EOF.
    for (code, budget_ms, wait_ms) in [
        ("server_error", None, 200),
        ("server_error", Some(50), 50),
        ("subscription_sharing_usage_unavailable", Some(50), 0),
    ] {
        let started = TokioInstant::now();
        let summary = json!({"type":"response.reasoning_summary_text.delta","delta":"thinking"});
        let event = json!({"type":"error","error":{"code":code}});
        let body = format!("data: {summary}\n\ndata: {event}\n\n");
        let chunks = futures_util::stream::iter([Ok::<_, std::io::Error>(body)])
            .chain(futures_util::stream::pending());
        let response = reqwest::Response::from(
            axum::http::Response::builder()
                .status(200)
                .body(reqwest::Body::wrap_stream(chunks))
                .unwrap(),
        );
        let Err(StreamCollectError::Provider {
            error,
            partial,
            rejected,
        }) = collect(
            response,
            None,
            &test_responses_route(),
            &HashSet::new(),
            LlmCancel::None,
            None,
            started.into_std(),
            budget_ms.map(Duration::from_millis),
            None,
            None,
        )
        .await
        else {
            panic!("expected provider error")
        };
        assert!(rejected);
        assert_eq!(partial.reasoning, "thinking");
        assert_eq!(started.elapsed(), Duration::from_millis(wait_ms));
        assert_eq!(error.kind, astra_core::ErrorKind::ServerError);
        let details: Value = serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
        assert_eq!(details["code"], code);
        assert_eq!(details["stream_failure_reason"], "provider_error_event");
        assert_eq!(
            details["stream_delivery"],
            if wait_ms > 0 {
                "tail_timeout"
            } else {
                "reasoning_only"
            }
        );
        if code == "server_error" {
            assert_eq!(details["stream_before_output"], false);
        }
        let terminal = provider_attempt_terminal_from_error_with_partial(&error, Some(&partial));
        assert_eq!(
            terminal.status,
            astra_services::InferenceTerminalStatus::Failed
        );
    }
}

#[tokio::test(start_paused = true)]
async fn caller_cancellation_interrupts_the_eof_check() {
    let token = CancellationToken::new();
    let trigger = token.clone();
    let chunks = futures_util::stream::once(async {
        Ok::<_, std::io::Error>("data: {\"type\":\"error\",\"code\":\"server_error\"}\n\n")
    })
    .chain(futures_util::stream::once(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        trigger.cancel();
        std::future::pending().await
    }));
    let response = reqwest::Response::from(axum::http::Response::new(reqwest::Body::wrap_stream(
        chunks,
    )));
    let started = TokioInstant::now();
    let Err(StreamCollectError::Provider {
        error, rejected, ..
    }) = collect(
        response,
        None,
        &test_responses_route(),
        &HashSet::new(),
        LlmCancel::Token(&token),
        None,
        started.into_std(),
        None,
        None,
        None,
    )
    .await
    else {
        panic!("expected cancellation while checking EOF")
    };
    assert!(rejected);
    assert_eq!(error.kind, astra_core::ErrorKind::Cancelled);
    assert_eq!(started.elapsed(), Duration::from_millis(10));
}

#[tokio::test]
async fn interrupted_responses_report_transport_and_in_flight_output_without_replay() {
    use std::io::{Error, ErrorKind};
    let created = json!({"type":"response.created","sequence_number":0,"response":{
        "id":"resp-1","status":"in_progress","output":[],
        "access_programs":{"cyber":"default"},"image":{"context_compression":"auto"},
        "input_transformations":[],"moderation":null,
        "tool_usage":{"image_gen":{
            "input_tokens":0,"output_tokens":0,"total_tokens":0,
            "input_tokens_details":{"text_tokens":0,"image_tokens":0},
            "output_tokens_details":{"image_tokens":0,"text_tokens":0}
        },"web_search":{"num_requests":0}}
    }});
    let usage = &created["response"]["tool_usage"];
    let mut minimal = usage.clone();
    minimal["image_gen"]
        .as_object_mut()
        .unwrap()
        .remove("output_tokens_details");
    let mut cached = usage.clone();
    cached["image_gen"]["cached_tokens"] = json!(0);
    cached["image_gen"]["cached_tokens_details"] =
        json!({"cached_image_tokens":0,"cached_text_tokens":0});
    let with_usage = |value: Value| {
        json!({"type":"response.in_progress","sequence_number":1,
        "response":{"id":"resp-1","status":"in_progress","output":[],"tool_usage":value}})
    };
    let invalid_usage = |path: &str, value: Value| {
        let mut event = cached.clone();
        *event.pointer_mut(path).unwrap() = value;
        (with_usage(event), false)
    };
    for (event, before_output) in [
        (with_usage(minimal.clone()), true),
        (with_usage(cached.clone()), true),
        (with_usage(json!({})), false),
        (with_usage(json!({"web_search":usage["web_search"]})), false),
        (with_usage(json!({"image_gen":usage["image_gen"]})), false),
        invalid_usage("/web_search/num_requests", json!(1)),
        invalid_usage("/web_search/num_requests", json!({"not_a_counter":0})),
        invalid_usage("/image_gen/input_tokens", json!("0")),
        invalid_usage("/image_gen/output_tokens_details", json!({"unknown":0})),
        invalid_usage("/image_gen/input_tokens_details/text_tokens", json!(1)),
        invalid_usage("/image_gen/cached_tokens", json!(1)),
        invalid_usage(
            "/image_gen/cached_tokens_details/cached_text_tokens",
            json!(1),
        ),
        invalid_usage("", json!({"unknown_tool":{"num_requests":0}})),
        (
            json!({"type":"response.reasoning_text.delta","delta":"private"}),
            true,
        ),
        (
            json!({"type":"response.output_item.added","item":{"type":"reasoning"}}),
            true,
        ),
        (
            json!({"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[]}}),
            true,
        ),
        (
            json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","role":"assistant","content":[]}}),
            true,
        ),
        (
            json!({"type":"response.content_part.added","part":{"type":"output_text","text":"","annotations":[]}}),
            true,
        ),
        (
            json!({"type":"response.content_part.done","part":{"type":"output_text","text":""}}),
            true,
        ),
        (
            json!({"type":"response.in_progress","response":{"id":"resp-1","output":[{"type":"message","role":"assistant","content":[]}]}}),
            true,
        ),
        (
            json!({"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}}),
            false,
        ),
        (
            json!({"type":"response.output_item.added","item":{"type":"message","role":"user","content":[]}}),
            false,
        ),
        (
            json!({"type":"response.content_part.added","part":{"type":"output_text","text":"answer","annotations":[]}}),
            false,
        ),
        (
            json!({"type":"response.content_part.added","part":{"type":"output_text","text":"","annotations":[{}]}}),
            false,
        ),
        (
            json!({"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[],"tool_calls":[{"name":"lookup"}]}}),
            false,
        ),
        (
            json!({"type":"response.content_part.added","part":{"type":"output_text","text":"","refusal":"denied"}}),
            false,
        ),
        (json!({"type":"response.created"}), false),
        (json!({"type":"response.created","response":null}), false),
        (
            json!({"type":"response.created","response":"malformed"}),
            false,
        ),
        (
            json!({"type":"response.output_item.added","item":{"type":"reasoning","tool_calls":[{"name":"lookup"}]}}),
            false,
        ),
        (
            json!({"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[],"id":{"bad":"id"}}}),
            false,
        ),
        (json!({"type":"response.reasoning_unknown"}), false),
        (
            json!({"type":"response.output_item.added","item":{"type":"function_call","name":"lookup"}}),
            false,
        ),
        (
            json!({"type":"response.function_call_arguments.delta","delta":"{"}),
            false,
        ),
        (
            json!({"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","name":"lookup","arguments":"{}"}}),
            false,
        ),
        (
            json!({"type":"response.output_text.delta","delta":"answer"}),
            false,
        ),
        (json!({"type":"response.unknown"}), false),
        (
            json!({"type":"response.in_progress","response":{"output":{}}}),
            false,
        ),
    ] {
        for (reset, tail) in [(false, ""), (true, ""), (true, "data: {")] {
            let body = format!("data: {created}\n\ndata: {event}\n\n{tail}");
            let frames = std::iter::once(Ok(body)).chain(reset.then(|| {
                Err(Error::new(
                    ErrorKind::ConnectionReset,
                    "private network detail",
                ))
            }));
            let response = reqwest::Response::from(
                axum::http::Response::builder()
                    .status(200)
                    .body(reqwest::Body::wrap_stream(futures_util::stream::iter(
                        frames,
                    )))
                    .unwrap(),
            );
            let result = collect(
                response,
                None,
                &test_responses_route(),
                &HashSet::from(["lookup".into()]),
                LlmCancel::None,
                None,
                Instant::now(),
                None,
                None,
                None,
            )
            .await;
            let Err(StreamCollectError::Provider {
                error,
                partial,
                rejected: false,
            }) = result
            else {
                panic!("expected interrupted stream, got {result:?}");
            };
            assert!(partial.tool_calls.is_empty());
            assert_eq!(error.kind, astra_core::ErrorKind::StreamTransport);
            let error = attach_llm_result_details(error, &partial);
            let raw = error.details_json.unwrap();
            assert!(!raw.contains("private"));
            let details: Value = serde_json::from_str(&raw).unwrap();
            assert!(details.get("provider_diagnostic").is_none());
            match event["type"].as_str() {
                Some("response.output_text.delta") => {
                    assert_eq!(details["stream_delivery"], "assistant_text")
                }
                Some("response.output_item.added" | "response.output_item.done")
                    if event["item"]["type"] == "function_call" =>
                {
                    assert_eq!(details["stream_delivery"], "tool_selection")
                }
                Some("response.in_progress") if !before_output => {
                    assert_eq!(details["stream_delivery"], "unverified_event")
                }
                Some("response.function_call_arguments.delta") => {
                    assert_eq!(details["stream_delivery"], "unverified_event")
                }
                _ => {}
            }
            assert_eq!(details["provider_response_id"], "resp-1");
            assert_eq!(
                details["stream_before_output"],
                before_output && tail.is_empty(),
                "{event}"
            );
            assert_eq!(
                details["stream_failure_reason"],
                if reset {
                    "connection_reset"
                } else {
                    "eof_before_terminal"
                }
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn raw_reasoning_is_private_but_keeps_the_stream_alive() {
    use futures_util::{StreamExt, stream};
    use std::collections::HashSet;

    struct Timeouts;
    impl Drop for Timeouts {
        fn drop(&mut self) {
            super::super::TEST_STREAM_IDLE_TIMEOUT.with(|value| *value.borrow_mut() = None);
            super::super::TEST_STREAM_IDLE_TIMEOUT_AFTER_PROGRESS
                .with(|value| *value.borrow_mut() = None);
        }
    }
    super::super::TEST_STREAM_IDLE_TIMEOUT
        .with(|value| *value.borrow_mut() = Some(Duration::from_millis(100)));
    super::super::TEST_STREAM_IDLE_TIMEOUT_AFTER_PROGRESS
        .with(|value| *value.borrow_mut() = Some(Duration::from_millis(100)));
    let _timeouts = Timeouts;
    let terminal = json!({"type":"response.completed", "response":{
        "status":"completed", "output":[{"type":"message", "role":"assistant", "content":[
            {"type":"output_text", "text":"done"}
        ]}]
    }});
    for (delta, budget, should_succeed, done_first) in [
        (json!("private reasoning"), None, true, false),
        (json!("  "), None, false, false),
        (json!(12), None, false, false),
        (
            json!("private reasoning"),
            Some(Duration::from_millis(250)),
            false,
            false,
        ),
        (json!("private reasoning"), None, false, true),
    ] {
        let raw = json!({"type":"response.reasoning_text.delta", "delta":delta});
        let events = if done_first {
            vec![json!("[DONE]"), terminal.clone()]
        } else {
            vec![raw.clone(), raw.clone(), raw, terminal.clone()]
        };
        let terminal_frame = terminal.to_string();
        let stream = stream::iter(events).then(move |event| {
            let terminal_frame = terminal_frame.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(80)).await;
                let event = event.to_string();
                let frame = if event == "\"[DONE]\"" {
                    format!("data: [DONE]\n\ndata: {terminal_frame}\n\n")
                } else if event.contains("response.completed") {
                    let (first, rest) = event.split_once(',').unwrap();
                    format!("data:{first},\r\ndata: {rest}\r\n\r\n")
                } else {
                    format!("data: {event}\n\n")
                };
                Ok::<_, std::io::Error>(frame)
            }
        });
        let response = reqwest::Response::from(
            axum::http::Response::builder()
                .status(200)
                .body(reqwest::Body::wrap_stream(stream))
                .unwrap(),
        );
        let route = test_responses_route();
        let mut updates = Vec::new();
        let mut callback = |update| updates.push(update);
        let result = collect(
            response,
            None,
            &route,
            &HashSet::new(),
            LlmCancel::None,
            Some(&mut callback),
            tokio::time::Instant::now().into_std(),
            budget,
            None,
            None,
        )
        .await;
        assert_eq!(result.is_ok(), should_succeed);
        if done_first {
            assert!(
                matches!(&result, Err(StreamCollectError::Provider { error, .. }) if error.details_json.as_ref().is_some_and(|raw| raw.contains("done_before_terminal")))
            );
        }
        if let Ok(result) = result {
            assert_eq!(result.full_text, "done");
            assert!(result.reasoning.is_empty());
        }
        assert!(
            updates.is_empty(),
            "raw reasoning must not reach user callbacks"
        );
    }
}

#[tokio::test]
async fn clean_eof_responses_requires_a_valid_semantic_terminal() {
    use std::collections::HashSet;

    let terminal = json!({"type":"response.completed", "response":{
        "id":"resp-1", "status":"completed", "output":[{"type":"message", "role":"assistant", "content":[
            {"type":"output_text", "text":"done"}
        ]}]
    }});
    let cases = [
        (format!("data: {terminal}\n"), true),
        (format!("data: {terminal}"), true),
        ("data: {\"type\":\"response.completed\"".to_string(), false),
        ("data: {\"type\":\"response.created\"}\n".to_string(), false),
    ];
    for (body, expected) in cases {
        let response = reqwest::Response::from(
            axum::http::Response::builder()
                .status(200)
                .body(reqwest::Body::from(body))
                .unwrap(),
        );
        let route = test_responses_route();
        let result = collect(
            response,
            None,
            &route,
            &HashSet::new(),
            LlmCancel::None,
            None,
            Instant::now(),
            None,
            None,
            None,
        )
        .await;
        assert_eq!(result.is_ok(), expected, "{result:?}");
        if let Ok(result) = result {
            assert_eq!(result.full_text, "done");
        }
    }
}

#[test]
fn conflicting_stream_error_facts_never_become_temporary_recovery() {
    let failure = ResponsesStreamError::Provider(Some("server_error".to_string()));
    for event in [
        json!({"type":"error","code":"invalid_api_key","status_code":401,"error":{"code":"server_error"}}),
        json!({"type":"error","code":"server_error","status_code":403}),
        json!({"type":"error","code":"server_error","response":{"error":{"status":403}}}),
        json!({"type":"error","code":"server_error","error":{"type":"authentication_error"}}),
        json!({"type":"error","code":"server_error","error":{"code":"unknown_code"}}),
    ] {
        assert_ne!(
            classify_stream_failure(&event, &failure, true).kind,
            astra_core::ErrorKind::ServerError,
            "{event}"
        );
    }
    for event in [
        json!({"type":"error","message":"503 unavailable"}),
        json!({"type":"error","status":501}),
        json!({"type":"error","response":{"error":{"status":503}}}),
        json!({"type":"error","status":503,"response":{"error":{"status":403}}}),
        json!({"type":"error","status":"503"}),
        json!({"type":"error","status":503,"error":{"status":401}}),
        json!({"type":"error","status":503,"status_code":501}),
        json!({"type":"error","status":503,"error":{"type":"unrecognized"}}),
        json!({"type":"response.failed","status":503}),
    ] {
        let failure = ResponsesStreamError::Provider(None);
        assert_eq!(
            classify_stream_failure(&event, &failure, true).kind,
            astra_core::ErrorKind::ProviderFailure,
            "{event}"
        );
    }
    let consistent = json!({"type":"error","code":"server_error","status_code":503,"error":{"code":"upstream_error"}});
    assert_eq!(
        classify_stream_failure(&consistent, &failure, true).kind,
        astra_core::ErrorKind::ServerError
    );
}

#[tokio::test]
async fn provider_terminal_errors_reach_the_runtime_with_the_right_kind() {
    use std::collections::HashSet;
    for (code, expected) in [
        ("cyber_policy", astra_core::ErrorKind::ProviderFailure),
        ("rate_limit_exceeded", astra_core::ErrorKind::RateLimit),
        (
            "insufficient_quota",
            astra_core::ErrorKind::ProviderQuotaExhausted,
        ),
        (
            "insufficient_balance",
            astra_core::ErrorKind::ProviderQuotaExhausted,
        ),
        ("invalid_api_key", astra_core::ErrorKind::Auth),
        ("invalid_token", astra_core::ErrorKind::Auth),
        ("authentication_error", astra_core::ErrorKind::Auth),
        ("server_error", astra_core::ErrorKind::ServerError),
        ("internal_server_error", astra_core::ErrorKind::ServerError),
        ("upstream_error", astra_core::ErrorKind::ServerError),
        ("overloaded_error", astra_core::ErrorKind::ServerError),
        ("api_error", astra_core::ErrorKind::ServerError),
        (
            "subscription_sharing_usage_unavailable",
            astra_core::ErrorKind::ServerError,
        ),
        (
            "private-unknown-code",
            astra_core::ErrorKind::ProviderFailure,
        ),
    ] {
        for shape in [
            "top-level-code",
            "error-code",
            "failed-code",
            "error-type",
            "incomplete-code",
        ] {
            let event = match shape {
                "top-level-code" => {
                    json!({"type":"error","code":code,"message":"private-provider-text"})
                }
                "error-code" => {
                    json!({"type":"error","error":{"code":code,"message":"private-provider-text"}})
                }
                "failed-code" => {
                    json!({"type":"response.failed","response":{"error":{"code":code,"message":"private-provider-text"}}})
                }
                "incomplete-code" => {
                    json!({"type":"response.incomplete","response":{"status":"incomplete","error":{"code":code,"message":"private-provider-text"}}})
                }
                _ => {
                    json!({"type":"error","error":{"code":null,"type":code,"message":"private-provider-text"}})
                }
            };
            for gateway in ["none", "request", "response"] {
                let mut builder = axum::http::Response::builder().status(200);
                if gateway == "response" {
                    builder = builder.header(
                        astra_services::models::MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER,
                        "v1",
                    );
                }
                let response = reqwest::Response::from(
                    builder
                        .body(reqwest::Body::from(format!("data: {event}\n\n")))
                        .unwrap(),
                );
                let gateway_headers = (gateway == "request").then(|| {
                    std::collections::HashMap::from([(
                        astra_services::models::MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER.to_string(),
                        "v1".to_string(),
                    )])
                });
                let route = LlmExecutionRoute {
                    header_overrides: gateway_headers.as_ref(),
                    ..test_responses_route()
                };
                let failure = collect(
                    response,
                    None,
                    &route,
                    &HashSet::new(),
                    LlmCancel::None,
                    None,
                    Instant::now(),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap_err();
                let StreamCollectError::Provider {
                    error, rejected, ..
                } = failure
                else {
                    panic!("expected provider failure")
                };
                use astra_core::ErrorKind;
                let expected = match expected {
                    ErrorKind::Auth | ErrorKind::ProviderQuotaExhausted if gateway != "none" => {
                        ErrorKind::ProviderFailure
                    }
                    ErrorKind::ServerError
                        if code != "subscription_sharing_usage_unavailable"
                            && (gateway != "none" || shape == "incomplete-code") =>
                    {
                        ErrorKind::ProviderFailure
                    }
                    _ => expected,
                };
                assert_eq!(error.kind, expected, "{code} {shape} {gateway}");
                assert!(rejected);
                let details: Value =
                    serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
                assert_eq!(details["source"], "responses");
                if expected == ErrorKind::ServerError {
                    assert_eq!(
                        details["code"],
                        if code == "subscription_sharing_usage_unavailable" {
                            code
                        } else {
                            "server_error"
                        }
                    );
                }
                assert_eq!(
                    details["stream_failure_reason"],
                    match shape {
                        "failed-code" => "provider_failed_event",
                        "incomplete-code" => "provider_incomplete_event",
                        _ => "provider_error_event",
                    }
                );
                if code == "cyber_policy" {
                    assert!(error.message.contains("cybersecurity policy"), "{error:?}");
                    assert_eq!(
                        ProviderStreamDiagnostic::from_value(&details["provider_diagnostic"])
                            .unwrap()
                            .policy_message(),
                        Some(error.message.as_str())
                    );
                } else if expected == astra_core::ErrorKind::ProviderFailure {
                    assert!(error.message.contains(if shape == "incomplete-code" {
                        "incomplete response"
                    } else {
                        "response failure"
                    }));
                    assert!(!error.message.contains("rejected the request"));
                }
                assert!(!error.message.contains("private"));
                assert!(
                    !error
                        .details_json
                        .as_deref()
                        .unwrap_or_default()
                        .contains("private")
                );
            }
        }
    }
}

#[test]
fn stream_diagnostics_only_include_recognized_machine_values() {
    for (upstream, expected) in [
        ("invalid_request", Some("invalid_request_error")),
        ("server_error", Some("server_error")),
        ("internal_server_error", Some("internal_server_error")),
        ("upstream_error", Some("upstream_error")),
        ("overloaded_error", Some("overloaded_error")),
        ("api_error", Some("api_error")),
        ("rate_limit_exceeded", Some("provider_rate_limited")),
        ("authentication_error", Some("auth")),
        ("customer_status_confidential", None),
        ("opaqueSessionValueQ9", None),
        ("", None),
    ] {
        assert_eq!(
            recognized_stream_diagnostic(upstream),
            expected,
            "{upstream}"
        );
    }
}

#[tokio::test]
async fn transient_errors_keep_pending_tool_and_text_delivery_evidence() {
    let error = json!({"type":"error","error":{"code":"server_error"}});
    for (events, before_output, expected_text, delivery) in [
        (
            vec![json!({"type":"error","status":503,"response":{
                "id":"resp-1","status":"failed","output":[],"error":null
            }})],
            true,
            "",
            "no_output_observed",
        ),
        (
            vec![json!({"type":"error","status":503})],
            true,
            "",
            "no_output_observed",
        ),
        (
            vec![
                json!({"type":"response.output_text.delta","delta":"answer"}),
                json!({"type":"error","error":{"status_code":502}}),
            ],
            false,
            "answer",
            "assistant_text",
        ),
        (
            vec![
                json!({"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[]}}),
                json!({"type":"response.content_part.added","part":{"type":"output_text","text":"","annotations":[]}}),
                error.clone(),
            ],
            true,
            "",
            "no_output_observed",
        ),
        (
            vec![
                json!({"type":"response.output_item.added","item":{"id":"call-item","type":"function_call","name":"lookup"}}),
                json!({"type":"response.function_call_arguments.delta","item_id":"call-item","delta":"{"}),
                error.clone(),
            ],
            false,
            "",
            "tool_selection",
        ),
        (
            vec![
                json!({"type":"response.output_text.delta","delta":"answer"}),
                error.clone(),
            ],
            false,
            "answer",
            "assistant_text",
        ),
        (
            vec![
                json!({"type":"error","error":{"code":"server_error"},"response":{
                    "output":[{"type":"function_call","name":"lookup"}]
                }}),
            ],
            false,
            "",
            "unverified_event",
        ),
        (
            vec![
                json!({"type":"response.function_call_arguments.delta","item_id":null,"delta":null}),
                error.clone(),
            ],
            false,
            "",
            "unverified_event",
        ),
        (
            vec![
                json!({"type":"response.function_call_arguments.done","item_id":"orphan","arguments":"{}"}),
                error.clone(),
            ],
            false,
            "",
            "unverified_event",
        ),
    ] {
        let body = events
            .iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<Vec<_>>()
            .concat();
        let response = reqwest::Response::from(
            axum::http::Response::builder()
                .status(200)
                .body(reqwest::Body::from(body))
                .unwrap(),
        );
        let failure = collect(
            response,
            None,
            &test_responses_route(),
            &HashSet::from(["lookup".into()]),
            LlmCancel::None,
            None,
            Instant::now(),
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
        let StreamCollectError::Provider {
            error,
            partial,
            rejected,
        } = failure
        else {
            panic!("expected a provider rejection");
        };
        assert!(rejected);
        assert_eq!(error.kind, astra_core::ErrorKind::ServerError);
        assert_eq!(partial.full_text, expected_text);
        assert!(partial.tool_calls.is_empty());
        let details: Value = serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
        assert_eq!(details["stream_failure_reason"], "provider_error_event");
        assert_eq!(details["stream_before_output"], before_output);
        assert_eq!(details["stream_delivery"], delivery);
    }
}

#[test]
fn rate_limit_diagnostics_only_use_recognized_structured_dimensions() {
    for (event, expected) in [
        (
            json!({"error":{"code":"rate_limit_exceeded","type":"tokens","message":"private 123"}}),
            "token rate limit",
        ),
        (
            json!({"response":{"error":{"code":"slow_down","type":"requests","message":"private 123"}}}),
            "request rate limit",
        ),
        (
            json!({"error":{"code":"rate_limit_exceeded","type":"private 123"}}),
            "rate limiting requests",
        ),
        (
            json!({"error":{"code":"invalid_api_key","type":"tokens"}}),
            "rate limiting requests",
        ),
        (
            json!({"error":{"code":"rate_limit_exceeded","type":{}}}),
            "rate limiting requests",
        ),
        (
            json!({"response":{"error":{"code":"rate_limit_exceeded","type":"unknown"}}, "error":{"code":"rate_limit_exceeded","type":"tokens"}}),
            "rate limiting requests",
        ),
    ] {
        let failure = rate_limit_error(&event);
        assert!(failure.message.contains(expected), "{}", failure.message);
        assert!(!failure.message.contains("private"));
        assert!(!failure.details_json.unwrap().contains("private"));
    }
}

#[tokio::test]
async fn streamed_rate_limit_settles_once_and_can_continue_later() {
    use axum::{Router, extract::State, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};

    for progress in [
        "none",
        "text",
        "reasoning",
        "item",
        "inline",
        "usage",
        "gateway",
    ] {
        let requests = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/responses", post(move |State(count): State<Arc<AtomicUsize>>| async move {
                if count.fetch_add(1, Ordering::SeqCst) == 0 {
                    let first = json!({"type":"response.created","response":{"id":"response-1"}});
                    let delta = match progress {
                        "text" => Some(json!({"type":"response.output_text.delta","delta":"partial"})),
                        "reasoning" => Some(json!({"type":"response.reasoning_text.delta","delta":"partial"})),
                        "item" => Some(json!({"type":"response.output_item.added","item":{"type":"reasoning","id":"item-1"}})),
                        _ => None,
                    };
                    let failure = if progress == "inline" {
                        json!({"type":"response.failed","response":{"error":{"code":"rate_limit_exceeded","type":"tokens","message":"private provider data"},"output":[{"type":"reasoning","id":"item-1"}]}})
                    } else if progress == "usage" {
                        json!({"type":"response.failed","response":{"error":{"code":"rate_limit_exceeded","type":"tokens","message":"private provider data"},"usage":{"input_tokens":12,"output_tokens":2}}})
                    } else {
                        json!({"type":"error","error":{"code":"rate_limit_exceeded","type":"tokens","message":"private provider data"}})
                    };
                    format!("data: {first}\n\n{}data: {failure}\n\n", delta.map_or_else(String::new, |delta| format!("data: {delta}\n\n")))
                } else {
                    let done = json!({"type":"response.completed","response":{"id":"response-2","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}});
                    format!("data: {done}\n\n")
                }
            }))
            .with_state(Arc::clone(&requests));
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let messages = [json!({"role":"user","content":"hi"})];
        let thinking = ThinkingConfig::ModelDefault;
        let attempts = Attempts::default();
        let gateway_headers = (progress == "gateway").then(|| {
            std::collections::HashMap::from([(
                astra_services::models::MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER.to_string(),
                "v1".to_string(),
            )])
        });
        let call = || LlmCall {
            purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
            messages: &messages,
            tools: &[],
            cache_capability: None,
            route: LlmExecutionRoute {
                inference_protocol: Some(LlmProviderProtocol::OpenAiResponses),
                response_scope: Some("scope"),
                subscription: None,
                device_binding: None,
                fixed_temperature: None,
                supported_reasoning_efforts: None,
                thinking_protocol: None,
                model_name: "fixture-rate-limit",
                wire_model_name: None,
                api_key: "key",
                base_url: &base,
                provider: "openai",
                header_overrides: gateway_headers.as_ref(),
                request_body_overrides: None,
                completions_url_override: None,
                request_timeout: None,
                usage_attestation: None,
            },
            max_output_tokens: Some(128),
            temperature: None,
            thinking: &thinking,
        };
        let failure = call_llm_and_collect_with_stream_callback(
            call(),
            LlmCancel::None,
            None,
            Some(&attempts),
            RuntimeToolChoice::Auto,
            Some(Duration::from_secs(8)),
        )
        .await
        .unwrap_err();
        assert_eq!(failure.kind, astra_core::ErrorKind::RateLimit, "{progress}");
        assert_eq!(
            failure.message.contains("token rate limit"),
            progress != "gateway"
        );
        assert!(!failure.message.contains("private"));
        assert_eq!(requests.load(Ordering::SeqCst), 1, "{progress}");
        assert_eq!(attempts.next.load(Ordering::SeqCst), 1);
        assert_eq!(attempts.finished.lock().unwrap().len(), 1);
        if progress == "text" {
            assert!(failure.details_json.as_deref().unwrap().contains("partial"));
        }

        let continued = call_llm_and_collect_with_stream_callback(
            call(),
            LlmCancel::None,
            None,
            Some(&attempts),
            RuntimeToolChoice::Auto,
            Some(Duration::from_secs(8)),
        )
        .await
        .expect("a later explicit call can continue on the same route");
        assert_eq!(continued.full_text, "done");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert_eq!(attempts.finished.lock().unwrap().len(), 2);
        server.abort();
    }
}

#[tokio::test]
async fn concurrent_streamed_rate_limits_do_not_multiply_attempts() {
    assert_concurrent_streamed_rate_limits(32).await;
}

#[tokio::test]
#[ignore = "local 1000-session load check; requires a sufficient open-file limit"]
async fn thousand_concurrent_streamed_rate_limits_do_not_multiply_attempts() {
    assert_concurrent_streamed_rate_limits(1000).await;
}

async fn assert_concurrent_streamed_rate_limits(concurrency: usize) {
    use axum::{Router, extract::State, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let requests = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/responses",
            post(|State(count): State<Arc<AtomicUsize>>| async move {
                count.fetch_add(1, Ordering::SeqCst);
                "data: {\"type\":\"error\",\"error\":{\"code\":\"rate_limit_exceeded\"}}\n\n"
            }),
        )
        .with_state(Arc::clone(&requests));
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let messages = [json!({"role":"user","content":"hi"})];
    let thinking = ThinkingConfig::ModelDefault;
    let attempts = Attempts::default();
    let calls = (0..concurrency).map(|_| {
        call_llm_and_collect_with_stream_callback(
            LlmCall {
                purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
                messages: &messages,
                tools: &[],
                cache_capability: None,
                route: LlmExecutionRoute {
                    inference_protocol: Some(LlmProviderProtocol::OpenAiResponses),
                    response_scope: Some("scope"),
                    subscription: None,
                    device_binding: None,
                    fixed_temperature: None,
                    supported_reasoning_efforts: None,
                    thinking_protocol: None,
                    model_name: "fixture-concurrent-limit",
                    wire_model_name: None,
                    api_key: "key",
                    base_url: &base,
                    provider: "openai",
                    header_overrides: None,
                    request_body_overrides: None,
                    completions_url_override: None,
                    request_timeout: None,
                    usage_attestation: None,
                },
                max_output_tokens: Some(128),
                temperature: None,
                thinking: &thinking,
            },
            LlmCancel::None,
            None,
            Some(&attempts),
            RuntimeToolChoice::Auto,
            Some(Duration::from_secs(8)),
        )
    });
    let results = futures_util::future::join_all(calls).await;
    assert!(
        results
            .into_iter()
            .all(|result| result.unwrap_err().kind == astra_core::ErrorKind::RateLimit)
    );
    assert_eq!(requests.load(Ordering::SeqCst), concurrency);
    assert_eq!(attempts.next.load(Ordering::SeqCst) as usize, concurrency);
    assert_eq!(attempts.finished.lock().unwrap().len(), concurrency);
    server.abort();
}

#[tokio::test]
async fn api_key_responses_replays_tool_round_with_scoped_reasoning() {
    use axum::{
        Json, Router,
        extract::State,
        http::{HeaderMap, StatusCode},
        response::IntoResponse,
        routing::post,
    };
    fn assert_unverified_tool_outcome(error: &astra_core::ClassifiedError) {
        assert_eq!(error.kind, astra_core::ErrorKind::ToolOutcomeUnknown);
        let details: Value = serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
        assert_eq!(details["code"], "tool_continuation_incomplete");
        let message = error.message.to_ascii_lowercase();
        assert!(message.contains("effect"), "{message}");
        assert!(message.contains("retry"), "{message}");
        assert!(message.contains("new turn"), "{message}");
    }
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let wire_requests = Arc::clone(&requests);
    let app = Router::new().route("/responses", post(
        |State(requests): State<Arc<Mutex<Vec<Value>>>>, uri: axum::http::Uri, headers: HeaderMap, Json(body): Json<Value>| async move {
            if body["input"].to_string().contains("look up") {
                assert_eq!(uri.path(), "/responses");
                assert_eq!(uri.query(), Some("workspace=one"));
                let authorization = headers.get_all("authorization").iter().collect::<Vec<_>>();
                assert_eq!(authorization, ["Basic dXNlcjpwYXNz", "Bearer custom"]);
                assert_eq!(headers.get("x-tenant").unwrap(), "tenant-a");
                assert_eq!(headers.get_all("x-tenant").iter().count(), 1);
            } else {
                assert_eq!(headers.get("authorization").unwrap(), "Bearer test-key");
            }
            if body.get("include").is_some()
                || body["tools"].as_array().is_some_and(|tools| tools.iter().any(|tool| tool["type"] != "function"))
            {
                return (StatusCode::BAD_REQUEST, Json(json!({"error":{"code":"unsupported_parameter"}}))).into_response();
            }
            if body["input"].to_string().contains("context failure") {
                return (StatusCode::BAD_REQUEST, Json(json!({"error":{"code":"context_length_exceeded","message":"maximum context length secret provider detail"}}))).into_response();
            }
            if body["input"].to_string().contains("billing failure") {
                return (StatusCode::PAYMENT_REQUIRED, Json(json!({"error":{"code":"insufficient_credit"}}))).into_response();
            }
            if body["input"].to_string().contains("reject this") {
                return (StatusCode::BAD_REQUEST, Json(json!({"error":{"code":"unsupported_parameter","param":"temperature","message":"secret provider detail"}}))).into_response();
            }
            if body["input"].to_string().contains("too large failure") {
                return (StatusCode::PAYLOAD_TOO_LARGE, Json(json!({"error":{"code":"request_body_too_large","type":"request_body_too_large","message":"secret provider detail","request_id":"req_4c5d6e7f-8091-4ab2-9cbd-ef3456789012"}}))).into_response();
            }
            if body["input"].to_string().contains("reject effort") {
                return (StatusCode::BAD_REQUEST, Json(json!({"error":{"code":"invalid_value","param":"reasoning.effort","message":"secret provider detail"}}))).into_response();
            }
            if body["input"].to_string().contains("low only") && body["reasoning"]["effort"] != "low" {
                return (StatusCode::BAD_REQUEST, Json(json!({"error":{"code":"invalid_value","param":"reasoning.effort"}}))).into_response();
            }
            let malformed = body["input"].to_string().contains("malformed terminal");
            let oversized = body["input"].to_string().contains("oversized terminal");
            let plaintext = body["input"].to_string().contains("plaintext case");
            let fresh_turn = body["input"].to_string().contains("start a new turn");
            let continued = body["input"].as_array().unwrap().iter().any(|item| item["type"] == "function_call_output");
            requests.lock().unwrap().push(body);
            let output = if malformed {
                json!([{"type":"message","content":[{"type":"output_text","text":"working"}]},
                    {"type":"function_call","name":"lookup","call_id":"call-bad","arguments":"{}"}])
            } else if oversized {
                let mut items = vec![json!({"type":"function_call","name":"lookup","call_id":"call-large","arguments":"{}"})];
                items.extend((0..4096).map(|_| json!({"type":"reasoning","encrypted_content":"ciphertext"})));
                json!(items)
            } else if continued || fresh_turn {
                json!([{"type":"message","id":"msg-1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"done","annotations":[]}]}])
            } else if plaintext {
                json!([{"type":"reasoning","id":"rs-plain","summary":[],"content":[{"type":"reasoning_text","text":"check the file"}]},
                    {"type":"function_call","id":"fn-1","name":"lookup","call_id":"call-1","arguments":"{}","status":"completed"}])
            } else {
                json!([{"type":"reasoning","id":"reason-1","encrypted_content":"ciphertext","summary":[]},
                    {"type":"function_call","id":"fn-1","name":"lookup","call_id":"call-1","arguments":"{}","status":"completed"}])
            };
            let mut events = String::new();
            if !malformed && !oversized {
                for (index, item) in output.as_array().unwrap().iter().enumerate() {
                    events.push_str(&format!("data: {}\n\n", json!({"type":"response.output_item.done","output_index":index,"item":item})));
                }
            }
            events.push_str(&format!("data: {}\n\n", json!({"type":"response.completed","response":{"id":"response-1","status":"completed","model":"model","output":if malformed || oversized { output } else { json!([]) },"usage":{"input_tokens":20,"output_tokens":5}}})));
            ([("content-type", "text/event-stream")], events).into_response()
        }
    )).route("/chat/completions", post(|| async {
        (StatusCode::BAD_REQUEST, Json(json!({"error":{"code":"unsupported_parameter","param":"reasoning_effort","message":"secret provider detail"}})))
    })).with_state(requests.clone());
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut offering = astra_services::ResolvedModelOffering {
        offering_id: "offering".into(),
        model: astra_services::ResolvedActiveLlmModel {
            responses_reasoning_history: None,
            inference_protocol: Some(LlmProviderProtocol::OpenAiResponses),
            response_scope_key: Some(astra_services::models::ResponseScopeKey::for_model(
                &FernetTokenEncryptor::new("test-scope-secret").unwrap(),
                "model",
            )),
            supported_reasoning_efforts: None,
            price_snapshot: None,
            model_name: "model".into(),
            wire_model_name: None,
            api_key: "test-key".into(),
            base_url: format!(
                "{}?workspace=one#first",
                base.replacen("http://", "http://user:pass@", 1)
            ),
            provider: "openai".into(),
            tags: Vec::new(),
            request_body_overrides: None,
            fixed_temperature: None,
            thinking_protocol: Some(
                astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning,
            ),
            prompt_cache_capability: None,
            thinking_capability: None,
            context_window: None,
            max_completion_tokens: None,
            request_headers: Some(
                json!({"X-Tenant":"tenant-a", "Authorization":"Bearer custom"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        },
    };
    let first_execution =
        astra_services::AdmittedModelExecution::from_offering(offering.clone()).unwrap();
    offering.model.request_headers = Some(
        json!({"x-tenant":"tenant-a", "authorization":"Bearer custom"})
            .as_object()
            .unwrap()
            .clone(),
    );
    offering.model.api_key = "unused-rotated-key".into();
    offering.model.base_url = format!(
        "{}\\?workspace=one",
        base.replacen("http://", "http://%75ser:%70ass@", 1)
    );
    let second_execution = astra_services::AdmittedModelExecution::from_offering(offering).unwrap();
    assert_eq!(
        first_execution.response_scope,
        second_execution.response_scope
    );
    let scope = first_execution.response_scope.clone().unwrap();
    fn cache_capability() -> CacheCapability {
        CacheCapability {
            protocol: astra_turn_core::cache_placement::CacheProtocol::StrictHistoryMatch,
            volatile_placement: VolatilePlacement::AppendOnlyUserTail,
            volatile_delivery: astra_turn_core::cache_placement::VolatileDeliveryPolicy::All,
            reuse_scope: None,
        }
    }
    fn call<'a>(
        messages: &'a [Value],
        tools: &'a [Value],
        scope: &'a str,
        base: &'a str,
        thinking: &'a ThinkingConfig,
    ) -> LlmCall<'a> {
        LlmCall {
            purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
            messages,
            tools,
            cache_capability: Some(cache_capability()),
            route: LlmExecutionRoute {
                usage_attestation: None,
                device_binding: None,
                inference_protocol: Some(LlmProviderProtocol::OpenAiResponses),
                response_scope: Some(scope),
                subscription: None,
                fixed_temperature: None,
                supported_reasoning_efforts: None,
                thinking_protocol: Some(
                    astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning,
                ),
                model_name: "model",
                wire_model_name: None,
                api_key: "test-key",
                base_url: base,
                provider: "openai",
                header_overrides: None,
                request_body_overrides: None,
                completions_url_override: None,
                request_timeout: None,
            },
            max_output_tokens: Some(1024),
            temperature: None,
            thinking,
        }
    }
    let tools = vec![
        json!({"type":"function","function":{"name":"lookup","description":"look up","parameters":{"type":"object","properties":{}}}}),
    ];
    let snapshot = |content: &str| {
        crate::turn::wire_assembly::required_append_only_runtime_authority_message(
            content,
            crate::turn::wire_assembly::RuntimeAuthorityKind::RuntimeContextSnapshot,
            astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
        )
        .unwrap()
        .unwrap()
    };
    let mut first_messages = vec![json!({"role":"system","content":"stable policy"})];
    crate::turn::wire_assembly::ensure_append_only_runtime_authority_policy(&mut first_messages);
    first_messages.extend([
        json!({"role":"user","content":"look up"}),
        snapshot("first optional observation"),
    ]);
    let thinking = ThinkingConfig::Adaptive {
        effort: astra_turn_core::thinking_config::ThinkingEffort::Max,
    };
    let mut first_call = call(&first_messages, &tools, &scope, &base, &thinking);
    first_call.route = LlmExecutionRoute::from_admitted(&first_execution);
    let first = call_llm_and_collect_with_stream_callback(
        first_call,
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap();
    let mut messages = first_messages;
    let continuation = first.provider_continuation.unwrap();
    let continuation_text = continuation.to_string();
    for secret in [
        "test-key",
        "Bearer custom",
        "user:pass",
        "test-scope-secret",
    ] {
        assert!(!continuation_text.contains(secret));
    }
    messages.push(json!({"role":"assistant","content":"","tool_calls":first.tool_calls,astra_core::model_wire::responses::CONTINUATION_KEY:continuation}));
    let mut interrupted = messages.clone();
    interrupted.push(snapshot("runtime context is not a new human turn"));
    let mut interrupted_call = call(&interrupted, &tools, &scope, &base, &thinking);
    interrupted_call.route = LlmExecutionRoute::from_admitted(&second_execution);
    let failure = call_llm_and_collect_with_stream_callback(
        interrupted_call,
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap_err();
    assert!(
        failure
            .details_json
            .unwrap()
            .contains("responses_continuation_incomplete")
    );
    assert_eq!(
        requests.lock().unwrap().len(),
        1,
        "incomplete evidence must fail before provider dispatch"
    );
    // A result without a matching call in the same group can be the only
    // surviving evidence of an already executed tool.
    let mut extra_result = messages.clone();
    let replay_key = FernetTokenEncryptor::new("responses-replay-fixture").unwrap();
    let seal_history = |history: &mut [Value]| {
        let saved = history
            .iter_mut()
            .find_map(|message| {
                message.get_mut(astra_core::model_wire::responses::CONTINUATION_KEY)
            })
            .unwrap();
        crate::turn::llm::private_continuation::seal(saved, &replay_key, "owner", "session")
            .unwrap();
    };
    let open_history = |history: &mut [Value]| {
        crate::turn::llm::private_continuation::open(
            history,
            &replay_key,
            "owner",
            &HashSet::from(["session".to_string()]),
            &scope,
            "model",
        )
        .unwrap();
    };
    seal_history(&mut extra_result);
    extra_result.push(json!({"role":"tool", "tool_call_id":"call-1", "content":"found"}));
    extra_result
        .push(json!({"role":"tool", "tool_call_id":"missing-call", "content":"effect occurred"}));
    let mut extra_result = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(extra_result).unwrap();
    extra_result = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(extra_result).unwrap();
    open_history(&mut extra_result);
    for protocol in [
        LlmProviderProtocol::OpenAiResponses,
        LlmProviderProtocol::OpenAiCompatible,
    ] {
        let mut attempt = call(&extra_result, &tools, &scope, &base, &thinking);
        attempt.route.inference_protocol = Some(protocol);
        let error = call_llm_and_collect_with_stream_callback(
            attempt,
            LlmCancel::None,
            None,
            None,
            RuntimeToolChoice::Auto,
            Some(Duration::from_secs(10)),
        )
        .await
        .unwrap_err();
        assert_unverified_tool_outcome(&error);
        assert_eq!(
            requests.lock().unwrap().len(),
            1,
            "{protocol:?} dispatched an incomplete group"
        );
    }
    extra_result.push(json!({"role":"user", "content":"start a new turn"}));
    for protocol in [
        LlmProviderProtocol::OpenAiResponses,
        LlmProviderProtocol::OpenAiCompatible,
    ] {
        let mut attempt = call(&extra_result, &tools, &scope, &base, &thinking);
        attempt.route.inference_protocol = Some(protocol);
        assert!(prepare_streaming_call(attempt, RuntimeToolChoice::Auto).is_ok());
    }

    let mut lost_interrupted = interrupted;
    lost_interrupted
        .iter_mut()
        .find(|message| message["role"] == "assistant" && message["tool_calls"].is_array())
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove(astra_core::model_wire::responses::CONTINUATION_KEY);
    let mut recovered_histories = Vec::new();
    for tool_result in [
        json!({"role":"user", "tool_call_id":"call-1", "content":"tool result"}),
        json!({"role":"user", "content":[
            {"type":"text", "text":"tool output"},
            {"type":"tool_result", "tool_use_id":"call-1", "content":"tool result"}
        ]}),
    ] {
        let mut history = lost_interrupted.clone();
        history.push(tool_result);
        let mut restored = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(history).unwrap();
        for protocol in [
            LlmProviderProtocol::OpenAiResponses,
            LlmProviderProtocol::OpenAiCompatible,
        ] {
            let mut attempt = call(&restored, &tools, &scope, &base, &thinking);
            attempt.route.inference_protocol = Some(protocol);
            let error = call_llm_and_collect_with_stream_callback(
                attempt,
                LlmCancel::None,
                None,
                None,
                RuntimeToolChoice::Auto,
                Some(Duration::from_secs(10)),
            )
            .await
            .unwrap_err();
            assert_unverified_tool_outcome(&error);
            assert_eq!(requests.lock().unwrap().len(), 1);
        }
        restored.push(json!({"role":"user", "content":"start a new turn"}));
        assert!(
            prepare_streaming_call(
                call(&restored, &tools, &scope, &base, &thinking),
                RuntimeToolChoice::Auto,
            )
            .is_ok()
        );
        recovered_histories.push(restored);
    }
    let mut lost_interrupted = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(lost_interrupted).unwrap();
    for protocol in [
        LlmProviderProtocol::OpenAiResponses,
        LlmProviderProtocol::OpenAiCompatible,
    ] {
        let mut attempt = call(&lost_interrupted, &tools, &scope, &base, &thinking);
        attempt.route.inference_protocol = Some(protocol);
        let error = call_llm_and_collect_with_stream_callback(
            attempt,
            LlmCancel::None,
            None,
            None,
            RuntimeToolChoice::Auto,
            Some(Duration::from_secs(10)),
        )
        .await
        .unwrap_err();
        assert_unverified_tool_outcome(&error);
        assert_eq!(
            requests.lock().unwrap().len(),
            1,
            "{protocol:?} dispatched an incomplete turn"
        );
    }
    for (provider, protocol) in [
        ("anthropic", LlmProviderProtocol::AnthropicMessages),
        ("bedrock", LlmProviderProtocol::BedrockConverse),
    ] {
        let mut attempt = call(&lost_interrupted, &tools, &scope, &base, &thinking);
        attempt.route.provider = provider;
        attempt.route.inference_protocol = Some(protocol);
        let error = match prepare_streaming_call(attempt, RuntimeToolChoice::Auto) {
            Err(error) => error,
            Ok(_) => panic!("{protocol:?} accepted an incomplete turn"),
        };
        assert_unverified_tool_outcome(&error);
    }
    let mut unanchored_call = messages.last().unwrap().clone();
    unanchored_call
        .as_object_mut()
        .unwrap()
        .remove(astra_core::model_wire::responses::CONTINUATION_KEY);
    let mut unanchored = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
        unanchored_call,
        json!({"role":"system", "content":"compacted", "_compact_boundary":true}),
        astra_turn_types::runtime_owned_message(
            "user", "runtime retry", astra_turn_types::RuntimeMessageDelivery::EphemeralControl,
        ),
    ]).unwrap();
    let failure = call_llm_and_collect_with_stream_callback(
        call(&unanchored, &tools, &scope, &base, &thinking),
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap_err();
    assert_unverified_tool_outcome(&failure);
    assert_eq!(requests.lock().unwrap().len(), 1);
    let mut with_runtime_authority = unanchored.clone();
    with_runtime_authority.push(snapshot("runtime context is not a user turn"));
    let with_runtime_authority = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(with_runtime_authority).unwrap();
    assert!(with_runtime_authority.iter().any(|message| {
        message["role"] == "user"
            && astra_turn_types::runtime_message_delivery(message)
                == Some(astra_turn_types::RuntimeMessageDelivery::AppendOnlyRequiredContext)
            && !astra_turn_types::is_human_user_message(message)
    }));
    let failure = call_llm_and_collect_with_stream_callback(
        call(&with_runtime_authority, &tools, &scope, &base, &thinking),
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap_err();
    assert_unverified_tool_outcome(&failure);
    assert_eq!(requests.lock().unwrap().len(), 1);
    unanchored.push(json!({"role":"user", "content":"start again"}));
    assert!(
        prepare_streaming_call(
            call(&unanchored, &tools, &scope, &base, &thinking),
            RuntimeToolChoice::Auto,
        )
        .is_ok()
    );
    lost_interrupted.push(json!({"role":"user", "content":"continue in a new turn"}));
    for protocol in [
        LlmProviderProtocol::OpenAiResponses,
        LlmProviderProtocol::OpenAiCompatible,
    ] {
        let mut attempt = call(&lost_interrupted, &tools, &scope, &base, &thinking);
        attempt.route.inference_protocol = Some(protocol);
        let prepared = prepare_streaming_call(attempt, RuntimeToolChoice::Auto).unwrap();
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        let wire = body.to_string();
        assert!(!wire.contains(astra_turn_core::prompt_facing::INCOMPLETE_TOOL_GROUP_FIELD));
        assert!(
            wire.contains("call-1") && wire.contains("not recorded"),
            "the next turn must receive the call and its unknown result for {protocol:?}"
        );
    }
    for (provider, protocol) in [
        ("anthropic", LlmProviderProtocol::AnthropicMessages),
        ("bedrock", LlmProviderProtocol::BedrockConverse),
    ] {
        let projected =
            consolidate_system_messages_for_protocol(&lost_interrupted, provider, None, protocol);
        let wire = json!(projected).to_string();
        assert!(!wire.contains(astra_turn_core::prompt_facing::INCOMPLETE_TOOL_GROUP_FIELD));
        assert!(wire.contains("call-1") && wire.contains("not recorded"));
    }
    let mut ambiguous = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(vec![
        json!({"role":"user", "content":"inspect"}),
        json!({"role":"assistant", "content":[
            {"type":"text", "text":"checking"},
            {"type":"tool_use", "id":"hidden-call", "name":"hidden_operation", "input":{}}
        ], "tool_calls":[
            {"id":"duplicate-call", "type":"function", "function":{"name":"write_file", "arguments":"{}"}},
            {"id":"duplicate-call", "type":"function", "function":{"name":"delete_file", "arguments":"{}"}},
            {"id":"alias-call-1", "_astra_provider_tool_call_id":"duplicate-provider-id", "type":"function", "function":{"name":"write_file", "arguments":"{}"}},
            {"id":"alias-call-2", "_astra_provider_tool_call_id":"duplicate-provider-id", "type":"function", "function":{"name":"delete_file", "arguments":"{}"}},
            {"id":"safe-call", "type":"function", "function":{"name":"lookup", "arguments":"{}"}}
        ]}),
        json!({"role":"tool", "tool_call_id":"duplicate-call", "content":"ambiguous"}),
        json!({"role":"tool", "tool_call_id":"alias-call-1", "content":"first"}),
        json!({"role":"tool", "tool_call_id":"alias-call-2", "content":"second"}),
        json!({"role":"tool", "tool_call_id":"safe-call", "content":"found"}),
    ]).unwrap();
    assert_eq!(
        ambiguous[1][astra_turn_core::prompt_facing::INCOMPLETE_TOOL_GROUP_FIELD],
        true
    );
    ambiguous.push(json!({"role":"user", "content":"continue in a new turn"}));
    for protocol in [
        LlmProviderProtocol::OpenAiResponses,
        LlmProviderProtocol::OpenAiCompatible,
    ] {
        let mut attempt = call(&ambiguous, &tools, &scope, &base, &thinking);
        attempt.route.inference_protocol = Some(protocol);
        let prepared = prepare_streaming_call(attempt, RuntimeToolChoice::Auto).unwrap();
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        let wire = body.to_string();
        assert!(wire.contains("safe-call"));
        for discarded in [
            "duplicate-call",
            "alias-call-1",
            "alias-call-2",
            "duplicate-provider-id",
            "write_file",
            "delete_file",
            "hidden-call",
            "hidden_operation",
        ] {
            assert!(
                !wire.contains(discarded),
                "{discarded} reached {protocol:?}"
            );
        }
    }
    messages.push(json!({"role":"tool","tool_call_id":"call-1","content":"found"}));
    messages.push(snapshot("updated optional observation"));
    let mut inconsistent = messages.clone();
    inconsistent
        .iter_mut()
        .find(|message| message["role"] == "assistant" && message["tool_calls"].is_array())
        .unwrap()[astra_core::model_wire::responses::CONTINUATION_KEY]["items"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"function_call", "call_id":"call-2", "name":"lookup"}));
    seal_history(&mut inconsistent);
    let mut inconsistent = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(inconsistent).unwrap();
    open_history(&mut inconsistent);
    for protocol in [
        LlmProviderProtocol::OpenAiResponses,
        LlmProviderProtocol::OpenAiCompatible,
    ] {
        let mut attempt = call(&inconsistent, &tools, &scope, &base, &thinking);
        attempt.route.inference_protocol = Some(protocol);
        let error = match prepare_streaming_call(attempt, RuntimeToolChoice::Auto) {
            Err(error) => error,
            Ok(_) => panic!("{protocol:?} accepted inconsistent saved calls"),
        };
        assert_unverified_tool_outcome(&error);
    }
    inconsistent.push(json!({"role":"user", "content":"continue in a new turn"}));
    for protocol in [
        LlmProviderProtocol::OpenAiResponses,
        LlmProviderProtocol::OpenAiCompatible,
    ] {
        let mut attempt = call(&inconsistent, &tools, &scope, &base, &thinking);
        attempt.route.inference_protocol = Some(protocol);
        let prepared = prepare_streaming_call(attempt, RuntimeToolChoice::Auto);
        if protocol == LlmProviderProtocol::OpenAiResponses {
            let error = match prepared {
                Err(error) => error,
                Ok(_) => panic!("Responses silently discarded inconsistent reasoning"),
            };
            assert!(
                error
                    .details_json
                    .unwrap()
                    .contains("responses_continuation_history_incomplete")
            );
            continue;
        }
        let prepared = prepared.unwrap();
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        let wire = body.to_string();
        assert!(wire.contains("call-1"));
        assert!(!wire.contains("call-2"));
    }
    let mut lost = messages.clone();
    lost.iter_mut()
        .find(|message| message["role"] == "assistant" && message["tool_calls"].is_array())
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove(astra_core::model_wire::responses::CONTINUATION_KEY);
    let mut lost = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(lost)
        .unwrap();
    let changed_scope = format!("sha256:{}", "b".repeat(64));
    for route_scope in [&scope, &changed_scope] {
        let failure = call_llm_and_collect_with_stream_callback(
            call(&lost, &tools, route_scope, &base, &thinking),
            LlmCancel::None,
            None,
            None,
            RuntimeToolChoice::Auto,
            Some(Duration::from_secs(10)),
        )
        .await
        .unwrap_err();
        assert!(
            failure
                .details_json
                .unwrap()
                .contains("responses_continuation_incomplete")
        );
        assert_eq!(
            requests.lock().unwrap().len(),
            1,
            "missing state must stop before dispatch"
        );
    }
    lost.push(json!({"role":"user", "content":"continue in a new turn"}));
    let mut historical_call = call(&lost, &tools, &changed_scope, &base, &thinking);
    historical_call.route = LlmExecutionRoute::from_admitted(&second_execution);
    historical_call.route.response_scope = Some(&changed_scope);
    let historical = call_llm_and_collect_with_stream_callback(
        historical_call,
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap();
    assert_eq!(historical.full_text, "done");
    assert_eq!(requests.lock().unwrap().len(), 2);
    let mut switched = call(&messages, &tools, &scope, &base, &thinking);
    switched.route = LlmExecutionRoute::from_admitted(&second_execution);
    switched.route.inference_protocol = Some(LlmProviderProtocol::OpenAiCompatible);
    let failure = match prepare_streaming_call(switched, RuntimeToolChoice::Auto) {
        Err(failure) => failure,
        Ok(_) => panic!("a different protocol cannot continue the active tool round"),
    };
    assert!(
        failure
            .details_json
            .unwrap()
            .contains("responses_continuation_scope_changed")
    );
    let mut second_call = call(&messages, &tools, &scope, &base, &thinking);
    second_call.route = LlmExecutionRoute::from_admitted(&second_execution);
    let second = call_llm_and_collect_with_stream_callback(
        second_call,
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap();
    assert_eq!(second.full_text, "done");
    let requests = requests.lock().unwrap();
    assert_eq!(requests[0]["reasoning"]["effort"], "max");
    assert!(requests[0].get("include").is_none());
    assert!(
        requests[2]["input"]
            .as_array()
            .unwrap()
            .starts_with(requests[0]["input"].as_array().unwrap()),
        "Responses must preserve the complete preceding request, including all runtime context"
    );
    assert_eq!(requests[0]["tools"], requests[2]["tools"]);
    assert!(
        requests[2]["input"]
            .to_string()
            .contains("updated optional observation")
    );
    assert!(
        requests[2]["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["type"] == "reasoning")
    );
    assert!(
        requests[2]["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["type"] == "function_call_output")
    );
    drop(requests);
    messages.push(
        crate::turn::wire_assembly::runtime_system_context_message("runtime state", true).unwrap(),
    );
    messages.push(
        crate::turn::wire_assembly::required_append_only_runtime_authority_message(
            "remaining_seconds=10",
            crate::turn::wire_assembly::RuntimeAuthorityKind::ExecutionTimeBudget,
            astra_turn_types::RuntimeAuthorityLifetime::NextAssistantDecision,
        )
        .unwrap()
        .unwrap(),
    );
    let other_scope = format!("sha256:{}", "b".repeat(64));
    let error = match prepare_streaming_call(
        call(&messages, &tools, &other_scope, &base, &thinking),
        RuntimeToolChoice::Auto,
    ) {
        Ok(_) => panic!("changed continuation scope must fail"),
        Err(error) => error,
    };
    assert!(error.message.contains("Start a new turn"));
    for tool_result in [
        json!({"role":"user", "tool_call_id":"call-1", "content":"tool result"}),
        json!({"role":"user", "content":[{"type":"tool_result", "tool_use_id":"call-1", "content":"tool result"}]}),
    ] {
        messages.push(tool_result);
        assert!(matches!(
            prepare_streaming_call(
                call(&messages, &tools, &other_scope, &base, &thinking),
                RuntimeToolChoice::Auto,
            ),
            Err(error) if error.message.contains("Start a new turn")
        ));
        messages.pop();
    }
    // A user-authorized model switch may reuse complete tool evidence in the
    // same human turn, without forwarding the previous provider's private
    // continuation. Exercise the actual request and mock provider boundary.
    let key = astra_services::FernetTokenEncryptor::new("model-switch-fixture").unwrap();
    let old = crate::turn::llm::model_origin::ReplayScope {
        encryptor: &key,
        user_id: "owner",
        session_id: "session",
        allowed_session_ids: None,
        run_id: "run",
        selection_revision: None,
        route: "old-route",
    };
    let current = crate::turn::llm::model_origin::ReplayScope {
        selection_revision: Some(1),
        route: "new-route",
        ..old
    };
    let mut recorded = messages.clone();
    for message in &mut recorded {
        crate::turn::llm::model_origin::attest(&old, message);
    }
    let projected = crate::turn::llm::model_origin::project(&current, &recorded).unwrap();
    let mut handoff_call = call(&projected, &tools, &other_scope, &base, &thinking);
    handoff_call.route = LlmExecutionRoute::from_admitted(&second_execution);
    handoff_call.route.response_scope = Some(&other_scope);
    let prepared = crate::turn::llm::client::prepare_streaming_call_with_origin(
        handoff_call,
        RuntimeToolChoice::Auto,
        Some(&current),
    )
    .unwrap();
    let handoff_body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    let input = handoff_body["input"].to_string();
    assert!(input.contains("call-1") && input.contains("found"));
    assert!(!input.contains("ciphertext"));
    let result = crate::turn::llm::client::call_prepared_llm_and_collect_with_stream_callback(
        prepared,
        LlmCancel::None,
        None,
        None,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap();
    assert_eq!(result.full_text, "done");

    messages.push(json!({"role":"user", "content":"a new human turn"}));
    let prepared = prepare_streaming_call(
        call(&messages, &tools, &other_scope, &base, &thinking),
        RuntimeToolChoice::Auto,
    )
    .unwrap();
    let resumed_body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    let resumed_input = resumed_body["input"].as_array().unwrap();
    assert!(
        resumed_input
            .iter()
            .any(|item| item["type"] == "function_call" && item["call_id"] == "call-1")
    );
    assert!(
        resumed_input
            .iter()
            .any(|item| item["type"] == "function_call_output" && item["call_id"] == "call-1")
    );
    assert!(!resumed_body.to_string().contains("ciphertext"));
    let off = ThinkingConfig::Off;
    let mut explicit_temperature = call(&messages, &tools, &scope, &base, &thinking);
    explicit_temperature.temperature = Some(0.0);
    assert!(prepare_streaming_call(explicit_temperature, RuntimeToolChoice::Auto).is_err());
    assert!(
        prepare_streaming_call(
            call(&messages, &tools, &scope, &base, &off),
            RuntimeToolChoice::Auto
        )
        .is_err()
    );
    let efforts = vec!["none".to_owned()];
    let mut off_call = call(&messages, &tools, &scope, &base, &off);
    off_call.route.supported_reasoning_efforts = Some(&efforts);
    let prepared = prepare_streaming_call(off_call, RuntimeToolChoice::Auto).unwrap();
    let off_body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    assert_eq!(off_body["reasoning"]["effort"], "none");
    let rejected = vec![json!({"role":"user","content":"reject this"})];
    let error = call_llm_and_collect_with_stream_callback(
        call(&rejected, &tools, &scope, &base, &thinking),
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind, astra_core::ErrorKind::InvalidRequest);
    assert!(error.message.contains("temperature"));
    assert!(!format!("{error:?}").contains("secret provider detail"));
    let rejected_effort = vec![json!({"role":"user","content":"reject effort"})];
    let error = call_llm_and_collect_with_stream_callback(
        call(&rejected_effort, &tools, &scope, &base, &thinking),
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind, astra_core::ErrorKind::InvalidRequest);
    assert!(error.message.contains("max reasoning setting"));
    assert!(error.message.contains("Model default"));
    assert!(!format!("{error:?}").contains("secret provider detail"));
    let low_only = vec![json!({"role":"user","content":"low only"})];
    let low = ThinkingConfig::Adaptive {
        effort: astra_turn_core::thinking_config::ThinkingEffort::Low,
    };
    let result = call_llm_and_collect_with_stream_callback(
        call(&low_only, &tools, &scope, &base, &low),
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap();
    assert_eq!(
        result.tool_calls.len(),
        1,
        "the provider accepted the unverified low effort"
    );
    for input in ["malformed terminal", "oversized terminal"] {
        let messages = vec![json!({"role":"user", "content":input})];
        let before = wire_requests.lock().unwrap().len();
        let failure = call_llm_and_collect_with_stream_callback(
            call(&messages, &tools, &scope, &base, &thinking),
            LlmCancel::None,
            None,
            None,
            RuntimeToolChoice::Auto,
            Some(Duration::from_secs(10)),
        )
        .await
        .unwrap_err();
        assert_eq!(failure.kind, astra_core::ErrorKind::StreamTransport);
        assert_eq!(wire_requests.lock().unwrap().len(), before + 1);
    }
    for (text, kind) in [
        ("context failure", astra_core::ErrorKind::ContextWindow),
        ("billing failure", astra_core::ErrorKind::PaymentRequired),
    ] {
        let messages = vec![json!({"role":"user","content":text})];
        let error = call_llm_and_collect_with_stream_callback(
            call(&messages, &tools, &scope, &base, &thinking),
            LlmCancel::None,
            None,
            None,
            RuntimeToolChoice::Auto,
            Some(Duration::from_secs(10)),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind, kind);
        assert!(!format!("{error:?}").contains("secret provider detail"));
    }
    // A Responses 413 with a structured TaaS envelope is the gateway byte
    // cap, not model context overflow: the whitelisted code and validated
    // request id name the cause while the provider message stays hidden
    // (#19075).
    let too_large = vec![json!({"role":"user","content":"too large failure"})];
    let error = call_llm_and_collect_with_stream_callback(
        call(&too_large, &tools, &scope, &base, &thinking),
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind, astra_core::ErrorKind::InvalidRequest);
    assert!(error.message.contains("request_body_too_large"));
    assert!(
        error
            .message
            .contains("req_4c5d6e7f-8091-4ab2-9cbd-ef3456789012")
    );
    assert!(!format!("{error:?}").contains("secret provider detail"));
    let details: Value =
        serde_json::from_str(error.details_json.as_deref().expect("structured details"))
            .expect("valid details");
    assert_eq!(details["code"], "request_body_too_large");
    assert_eq!(
        details["request_id"],
        "req_4c5d6e7f-8091-4ab2-9cbd-ef3456789012"
    );
    let mut chat_call = call(&rejected, &tools, &scope, &base, &thinking);
    chat_call.route.inference_protocol = None;
    let error = call_llm_and_collect_with_stream_callback(
        chat_call,
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind, astra_core::ErrorKind::InvalidRequest);
    assert!(error.message.contains("reasoning_effort"));
    assert!(!format!("{error:?}").contains("secret provider detail"));
    let before = wire_requests.lock().unwrap().len();
    let mut resumed = call(&lost_interrupted, &tools, &scope, &base, &thinking);
    resumed.route = LlmExecutionRoute::from_admitted(&first_execution);
    call_llm_and_collect_with_stream_callback(
        resumed,
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap();
    let requests = wire_requests.lock().unwrap();
    assert_eq!(requests.len(), before + 1);
    let input = requests.last().unwrap()["input"].to_string();
    assert!(input.contains("call-1") && input.contains("not recorded"));
    assert!(
        !requests
            .last()
            .unwrap()
            .to_string()
            .contains(astra_turn_core::prompt_facing::INCOMPLETE_TOOL_GROUP_FIELD)
    );
    drop(requests);
    for history in recovered_histories {
        let mut attempt = call(&history, &tools, &scope, &base, &thinking);
        attempt.route = LlmExecutionRoute::from_admitted(&first_execution);
        let result = call_llm_and_collect_with_stream_callback(
            attempt,
            LlmCancel::None,
            None,
            None,
            RuntimeToolChoice::Auto,
            Some(Duration::from_secs(10)),
        )
        .await
        .unwrap();
        assert_eq!(result.full_text, "done");
        assert!(result.tool_calls.is_empty());
        let requests = wire_requests.lock().unwrap();
        let input = requests.last().unwrap()["input"].to_string();
        assert!(input.contains("start a new turn"));
        assert!(input.contains("call-1") && input.contains("not recorded"));
    }
    let mut attempt = call(&extra_result, &tools, &scope, &base, &thinking);
    attempt.route = LlmExecutionRoute::from_admitted(&first_execution);
    let result = call_llm_and_collect_with_stream_callback(
        attempt,
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap();
    assert_eq!(result.full_text, "done");
    assert!(
        !wire_requests
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .to_string()
            .contains("missing-call")
    );
    let mut plaintext_history = vec![json!({"role":"user", "content":"plaintext case"})];
    let default_thinking = ThinkingConfig::ModelDefault;
    let first = call_llm_and_collect_with_stream_callback(
        call(&plaintext_history, &tools, &scope, &base, &default_thinking),
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap();
    let key = astra_services::FernetTokenEncryptor::new("responses-fixture").unwrap();
    let mut continuation = first.provider_continuation.unwrap();
    crate::turn::llm::private_continuation::seal(&mut continuation, &key, "owner", "session")
        .unwrap();
    plaintext_history.push(
        json!({"role":"assistant", "content":"", "tool_calls":first.tool_calls,
        astra_core::model_wire::responses::CONTINUATION_KEY:continuation}),
    );
    plaintext_history.push(json!({"role":"tool", "tool_call_id":"call-1", "content":"found"}));
    let committed =
        astra_turn_core::prompt_facing::sanitize_canonical_turn_delta_with_turn_semantics(
            plaintext_history,
            false,
        )
        .unwrap();
    assert!(!json!(committed).to_string().contains("check the file"));
    let mut restored = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(committed).unwrap();
    crate::turn::llm::private_continuation::open(
        &mut restored,
        &key,
        "owner",
        &HashSet::from(["session".to_string()]),
        &scope,
        "model",
    )
    .unwrap();
    let second = call_llm_and_collect_with_stream_callback(
        call(&restored, &tools, &scope, &base, &default_thinking),
        LlmCancel::None,
        None,
        None,
        RuntimeToolChoice::Auto,
        Some(Duration::from_secs(10)),
    )
    .await
    .unwrap();
    assert_eq!(second.full_text, "done");
    let requests = wire_requests.lock().unwrap();
    let input = &requests.last().unwrap()["input"];
    assert!(
        input
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["type"] == "reasoning"
                && item["content"][0]["text"] == "check the file")
    );
    assert!(
        input
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["type"] == "function_call_output" && item["call_id"] == "call-1")
    );
    server.abort();
}
#[async_trait]
impl ProviderAttemptObserver for Attempts {
    async fn begin_attempt(
        &self,
        _: &ProviderWireRequestIdentity,
        _: Option<u32>,
    ) -> Result<ProviderAttemptAdmission, astra_core::ClassifiedError> {
        Ok(ProviderAttemptAdmission::Admitted(
            self.next.fetch_add(1, Ordering::SeqCst),
        ))
    }
    fn note_usage_presence(&self, _: u32, presence: crate::turn::token_usage::TokenUsagePresence) {
        if let Some(total) = presence.measured_input_tokens {
            self.measured_inputs.lock().unwrap().push(total);
        }
    }
    fn note_usage_snapshot(
        &self,
        _: u32,
        usage: crate::turn::token_usage::TokenUsage,
        presence: crate::turn::token_usage::TokenUsagePresence,
    ) {
        self.snapshots.lock().unwrap().push((usage, presence));
    }
    async fn finish_attempt(
        &self,
        _: u32,
        terminal: &astra_services::InferenceInvocationTerminal,
    ) -> Result<(), astra_core::ClassifiedError> {
        self.finished.lock().unwrap().push(terminal.clone());
        Ok(())
    }
}
async fn infer(
    execution: &astra_services::AdmittedModelExecution,
    messages: &[Value],
    tools: &[Value],
    attempts: &Attempts,
) -> Result<LlmCallResult, astra_core::ClassifiedError> {
    infer_with_budget(
        execution,
        messages,
        tools,
        attempts,
        Duration::from_secs(12),
        &ThinkingConfig::ModelDefault,
    )
    .await
}
async fn infer_with_budget(
    execution: &astra_services::AdmittedModelExecution,
    messages: &[Value],
    tools: &[Value],
    attempts: &Attempts,
    budget: Duration,
    thinking: &ThinkingConfig,
) -> Result<LlmCallResult, astra_core::ClassifiedError> {
    call_llm_and_collect_with_stream_callback(
        LlmCall {
            purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
            messages,
            tools,
            cache_capability: None,
            route: LlmExecutionRoute::from_admitted(execution),
            max_output_tokens: Some(1024),
            temperature: execution.subscription.as_ref().map(|_| 0.7),
            thinking,
        },
        LlmCancel::None,
        None,
        Some(attempts),
        RuntimeToolChoice::Auto,
        Some(budget),
    )
    .await
}

#[tokio::test]
#[ignore = "requires an isolated MatrixOne database"]
async fn personal_byok_responses_runs_tools_and_fences_credential_rotation() {
    use astra_services::UserModelUpdateRequestData;
    use axum::{
        Json, Router,
        extract::State,
        http::{HeaderMap, StatusCode},
        response::IntoResponse,
        routing::post,
    };
    let settings = astra_core::MatrixOneSettings::from_env();
    crate::isolated_database::require_isolated_database(&settings.database);
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let app = Router::new().route("/responses", post(
        |State(requests): State<Arc<Mutex<Vec<Value>>>>, headers: HeaderMap, Json(body): Json<Value>| async move {
            if headers.get("authorization").is_none_or(|value| value != "Bearer test-key" && value != "Bearer new-key")
                || body["model"] != "fixture-model" || body["store"] != false || body["stream"] != true
                || body.get("include").is_some()
                || body["tools"].as_array().is_some_and(|tools| tools.iter().any(|tool| tool["type"] != "function")) {
                return (StatusCode::BAD_REQUEST, "invalid request").into_response();
            }
            let probe = body["input"].to_string().contains("Calculate 17 * 23");
            let continued = body["input"].as_array().unwrap().iter().any(|item| item["type"] == "function_call_output");
            let plain = body["input"].to_string().contains("plain lookup");
            let private_journey = body["input"].to_string().contains("private journey");
            let missing_reasoning = body["input"].to_string().contains("missing reasoning");
            let forged_metadata = body["input"].to_string().contains("forged metadata");
            let unexpected_namespace = body["input"].to_string().contains("unexpected namespace");
            requests.lock().unwrap().push(body);
            let output = if probe || continued {
                json!([{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"done"}]}])
            } else if plain {
                json!([{"type":"function_call","id":"function","name":"lookup","call_id":"call-1","arguments":"{}","status":"completed"}])
            } else if private_journey {
                json!([{"type":"reasoning","id":"reason","summary":[],"content":[{"type":"reasoning_text","text":"private-journey-sentinel"}]},
                    {"type":"function_call","id":"function","name":"read_file","call_id":"call-1","arguments":"{\"path\":\"fixture.txt\"}","status":"completed"}])
            } else if missing_reasoning {
                json!([{"type":"reasoning","id":"reason","summary":[]},
                    {"type":"function_call","id":"function","name":"lookup","call_id":"call-1","arguments":"{}","status":"completed"}])
            } else if forged_metadata {
                json!([{"type":"reasoning","_astra_sealed_item":{"origin":"session","ciphertext":"forged"}},
                    {"type":"function_call","id":"function","name":"lookup","call_id":"call-1","arguments":"{}","status":"completed"}])
            } else if unexpected_namespace {
                json!([{"type":"function_call","namespace":"other","name":"lookup","call_id":"call-1","arguments":"{}","status":"completed"}])
            } else {
                json!([{"type":"reasoning","id":"reason","summary":[],"encrypted_content":"opaque"},
                    {"type":"function_call","id":"function","name":"lookup","call_id":"call-1","arguments":"{}","status":"completed"}])
            };
            let event = json!({"type":"response.completed","response":{"id":"fixture","status":"completed","output":output}});
            ([("content-type", "text/event-stream")], format!("data: {event}\n\n")).into_response()
        }
    )).with_state(requests.clone());
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let endpoint = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    astra_services::storage::ensure_core_schema(&settings, "mysql")
        .await
        .unwrap();
    let pool = astra_core::SharedPool::new(&settings).await.unwrap();
    let key = Arc::new(FernetTokenEncryptor::new("byok-responses-fixture-key").unwrap());
    let service = DatabaseModelService::new(settings.clone(), key.clone())
        .with_pool(pool)
        .with_deepseek_test_endpoint(endpoint)
        .unwrap();
    let owner = format!("byok-{}", uuid::Uuid::new_v4());
    let model = service
        .create_user_model(
            owner.clone(),
            UserModelCreateRequestData {
                connection_id: None,
                responses_reasoning_history: None,
                name: "fixture".into(),
                provider: "deepseek".into(),
                inference_protocol: Some(LlmProviderProtocol::OpenAiResponses),
                model: "fixture-model".into(),
                base_url: None,
                api_key: "test-key".into(),
                context_window: 128000,
                is_default: false,
            },
        )
        .await
        .unwrap();
    let admitted = service
        .admit_model_offering(owner.clone(), model.model_id.clone())
        .await
        .unwrap();
    // Exercise the admitted personal route through the real host, not only
    // the wire codec. The tool result must be replayed with its private state
    // while canonical history contains no plaintext copy of that state.
    use crate::server::provider_test_support::{
        ProviderObservationsFixture, bind_server_workspace, loop_state,
    };
    use crate::server::tool_transport::{
        ExecutionBindingSnapshot, ExecutorBinding, WorkspaceBinding,
    };
    let workspace = tempfile::TempDir::new().unwrap();
    std::fs::write(workspace.path().join("fixture.txt"), "fixture contents").unwrap();
    let session = format!("byok-journey-{}", uuid::Uuid::new_v4());
    let mut host = crate::server::server_loop_host::ServerAgenticLoopHostBuilder::new(
        settings.clone(),
        key.clone(),
        owner.clone(),
        session.clone(),
    )
    .with_provider_observations(ProviderObservationsFixture::default())
    .with_model_service(Some(Arc::new(service.clone())))
    .with_admitted_model_execution(Some(admitted.clone()))
    .with_turn_intent_policy(astra_services::runs::TurnIntentExecutionPolicy::FixedDefault)
    .with_skill_auto_route_policy(astra_services::runs::SkillAutoRouteExecutionPolicy::Disabled)
    .with_static_tool_catalog_admissible(true)
    .with_execution_binding_snapshot(ExecutionBindingSnapshot::inferred(
        WorkspaceBinding::server_sandbox(workspace.path()),
        ExecutorBinding::server_local(),
    ))
    .build();
    let mut state = loop_state(&session, Vec::new(), "private journey: read fixture.txt");
    state.thinking = ThinkingConfig::ModelDefault;
    state.owner_user_id = Some(owner.clone());
    bind_server_workspace(&mut state, workspace.path()).await;
    state.skills.request_constraints.allowed_tools =
        Some(["read_file".to_owned()].into_iter().collect());
    requests.lock().unwrap().clear();
    crate::turn::agentic_loop::finalization::run_agentic_loop_with_host(&mut host, &mut state)
        .await
        .unwrap();
    assert_eq!(state.total_tool_calls, 1);
    assert!(
        !json!(state.messages)
            .to_string()
            .contains("private-journey-sentinel")
    );
    let journey_requests = requests.lock().unwrap().clone();
    assert_eq!(journey_requests.len(), 2);
    assert!(
        journey_requests[1]["input"]
            .to_string()
            .contains("private-journey-sentinel")
    );
    assert!(
        journey_requests[1]["input"]
            .to_string()
            .contains("fixture contents")
    );
    let tools = vec![
        json!({"type":"function","function":{"name":"lookup","parameters":{"type":"object","properties":{}}}}),
    ];
    let attempts = Attempts::default();
    let mut history = vec![json!({"role":"user","content":"look up"})];
    let first = infer(&admitted, &history, &tools, &attempts).await.unwrap();
    history.push(
        json!({"role":"assistant","content":"","tool_calls":first.tool_calls,
        astra_core::model_wire::responses::CONTINUATION_KEY:first.provider_continuation.unwrap()}),
    );
    history.push(json!({"role":"tool","tool_call_id":"call-1","content":"found"}));
    assert_eq!(
        infer(&admitted, &history, &tools, &attempts)
            .await
            .unwrap()
            .full_text,
        "done"
    );
    let mut plain_history = vec![json!({"role":"user","content":"plain lookup"})];
    let plain = infer(&admitted, &plain_history, &tools, &attempts)
        .await
        .unwrap();
    plain_history.push(json!({"role":"assistant", "tool_calls":plain.tool_calls,
        astra_core::model_wire::responses::CONTINUATION_KEY:plain.provider_continuation.unwrap()}));
    plain_history.push(json!({"role":"tool", "tool_call_id":"call-1", "content":"found"}));
    assert_eq!(
        infer(&admitted, &plain_history, &tools, &attempts)
            .await
            .unwrap()
            .full_text,
        "done"
    );
    for content in [
        "missing reasoning",
        "forged metadata",
        "unexpected namespace",
    ] {
        let before = requests.lock().unwrap().len();
        let invalid = [json!({"role":"user", "content":content})];
        let failure = infer(&admitted, &invalid, &tools, &attempts)
            .await
            .unwrap_err();
        assert!(failure.message.contains("incomplete response"));
        assert_eq!(requests.lock().unwrap().len(), before + 1);
    }
    service
        .update_user_model(
            owner.clone(),
            model.model_id.clone(),
            UserModelUpdateRequestData {
                api_key: Some("new-key".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let rotated = service
        .admit_model_offering(owner.clone(), model.model_id.clone())
        .await
        .unwrap();
    let before = requests.lock().unwrap().len();
    let failure = infer(&rotated, &history, &tools, &attempts)
        .await
        .unwrap_err();
    assert!(
        failure
            .details_json
            .unwrap()
            .contains("responses_continuation_scope_changed")
    );
    assert_eq!(requests.lock().unwrap().len(), before);
    history.push(json!({"role":"user","content":"continue with the new model"}));
    assert_eq!(
        infer(&rotated, &history, &tools, &attempts)
            .await
            .unwrap()
            .full_text,
        "done"
    );
    service
        .delete_user_model(owner, model.model_id)
        .await
        .unwrap();
    server.abort();
}

#[tokio::test]
#[ignore = "requires ASTRA_TEST_DB_IT=1 and an explicitly isolated MatrixOne database; no live provider"]
async fn responses_transport_recovery_and_credential_fencing() {
    let mut settings = astra_core::MatrixOneSettings::from_env();
    crate::isolated_database::require_isolated_database(&settings.database);
    settings.db_pool_max_connections = 8;
    settings.db_pool_min_connections = 0;
    astra_services::storage::ensure_core_schema(&settings, "mysql")
        .await
        .unwrap();
    let pool = astra_core::SharedPool::new(&settings).await.unwrap();
    let mut provider = fixture::ProviderFixture::start().await;
    let key = Arc::new(FernetTokenEncryptor::new("responses-runtime-test-key").unwrap());
    let config = ChatgptConfig::for_test(&provider.base);
    let service = DatabaseModelService::new(settings.clone(), key.clone())
        .with_pool(pool.clone())
        .with_chatgpt_config(config.clone());
    let replica = DatabaseModelService::new(settings.clone(), key.clone())
        .with_pool(pool.clone())
        .with_chatgpt_config(config);
    let owner = format!("runtime-{}", uuid::Uuid::new_v4());
    fixture::ensure_owner(pool.get(), &owner).await;
    let connection = provider.connect(&service, &owner).await;
    let model = service
        .create_user_model(
            owner.clone(),
            UserModelCreateRequestData {
                inference_protocol: None,
                responses_reasoning_history: None,
                name: "coding".into(),
                provider: "chatgpt".into(),
                model: "fixture-model".into(),
                base_url: None,
                api_key: String::new(),
                connection_id: Some(connection.clone()),
                context_window: 128000,
                is_default: true,
            },
        )
        .await
        .unwrap();
    let admitted = service
        .admit_model_offering(owner.clone(), model.model_id)
        .await
        .unwrap();
    let tools = vec![
        json!({"type":"function","function":{"name":"read_file","parameters":{"type":"object","properties":{}}}}),
    ];
    let mut messages = vec![
        json!({"role":"system","content":"Use the admitted tool."}),
        json!({"role":"user","content":"Read the fixture"}),
    ];
    // A terminal budget hit may contain a function item with valid JSON, but
    // neither that item nor its private protocol state can authorize execution.
    provider.state.output_limit.store(true, Ordering::SeqCst);
    let limited_attempts = Attempts::default();
    let partial = infer(&admitted, &messages, &tools, &limited_attempts)
        .await
        .unwrap();
    assert_eq!(partial.finish_reason.as_deref(), Some("length"));
    assert!(partial.tool_calls.is_empty());
    assert!(
        astra_turn_core::xml_tool_call_fallback::parse_degraded_tool_calls(&partial.full_text)
            .is_some()
    );
    assert!(partial.provider_continuation.is_none());
    assert_eq!(partial.usage["output_tokens"], 5);
    assert_eq!(limited_attempts.finished.lock().unwrap().len(), 1);
    // Run the same typed terminal through the real Server host and tool
    // executor. The provider's one continuation also exhausts its output cap.
    use crate::server::provider_test_support::{
        ProviderObservationsFixture, bind_server_workspace, loop_state,
    };
    use crate::server::tool_transport::{
        ExecutionBindingSnapshot, ExecutorBinding, WorkspaceBinding,
    };
    use crate::turn::agentic_loop::finalization::run_agentic_loop_with_host;
    let workspace = tempfile::TempDir::new().unwrap();
    let build_host = |session: &str, ledger: ProviderObservationsFixture| {
        crate::server::server_loop_host::ServerAgenticLoopHostBuilder::new(
            settings.clone(),
            key.clone(),
            owner.clone(),
            session.to_owned(),
        )
        .with_provider_observations(ledger)
        .with_model_service(Some(Arc::new(service.clone())))
        .with_admitted_model_execution(Some(admitted.clone()))
        .with_turn_intent_policy(astra_services::runs::TurnIntentExecutionPolicy::FixedDefault)
        .with_skill_auto_route_policy(astra_services::runs::SkillAutoRouteExecutionPolicy::Disabled)
        .with_static_tool_catalog_admissible(true)
        .with_execution_binding_snapshot(ExecutionBindingSnapshot::inferred(
            WorkspaceBinding::server_sandbox(workspace.path()),
            ExecutorBinding::server_local(),
        ))
        .build()
    };
    let session = format!("capped-{}", uuid::Uuid::new_v4());
    let ledger = ProviderObservationsFixture::default();
    let mut host = build_host(&session, ledger.clone());
    let mut state = loop_state(&session, Vec::new(), "Write the requested file.");
    state.thinking = ThinkingConfig::ModelDefault;
    state.owner_user_id = Some(owner.clone());
    bind_server_workspace(&mut state, workspace.path()).await;
    state.skills.request_constraints.allowed_tools =
        Some(["write_file".to_owned()].into_iter().collect());
    provider.state.scripted.store(true, Ordering::SeqCst);
    *provider.state.script.lock().unwrap() = vec![
        (
            "write_file".into(),
            json!({"path":"side-effects.txt","content":"executed"})
        );
        2
    ];
    provider.state.requests.lock().unwrap().clear();
    run_agentic_loop_with_host(&mut host, &mut state)
        .await
        .unwrap();
    let interruption = state.interruption.as_ref().expect("exhausted output cap");
    assert_eq!(
        interruption.kind,
        astra_turn_core::interruption::InterruptionKind::ExecutionIncomplete
    );
    assert_eq!(
        interruption.resume_action,
        astra_turn_core::interruption::ResumeAction::ContinueImmediately
    );
    assert_eq!(state.total_tool_calls, 0);
    assert!(state.stall.tool_call_records.is_empty());
    assert!(!workspace.path().join("side-effects.txt").exists());
    assert!(state.pending_provider_continuation.is_none());
    assert!(state.messages.iter().all(|message| {
        message.get("tool_calls").is_none()
            && message
                .get(astra_core::model_wire::responses::CONTINUATION_KEY)
                .is_none()
    }));
    let requests = provider.state.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    assert!(requests[0]["tools"].to_string().contains("write_file"));
    assert!(requests[1]["input"].as_array().unwrap().iter().all(|item| {
        !matches!(
            item["type"].as_str(),
            Some("function_call" | "function_call_output" | "reasoning")
        )
    }));
    assert!(provider.state.script.lock().unwrap().is_empty());
    assert_eq!(ledger.attempt_count(), 2);
    ledger.assert_quiescent();

    provider.state.output_limit.store(false, Ordering::SeqCst);
    provider.state.requests.lock().unwrap().clear();
    *provider.state.terminal_output.lock().unwrap() = Some(json!([
        {"type":"message", "content":[{"type":"output_text", "text":"working"}]},
        {"type":"function_call", "name":"write_file", "call_id":"bad-call",
         "arguments":json!({"path":"malformed-effect.txt", "content":"executed"}).to_string()}
    ]));
    let invalid_session = format!("invalid-{}", uuid::Uuid::new_v4());
    let invalid_ledger = ProviderObservationsFixture::default();
    let mut invalid_host = build_host(&invalid_session, invalid_ledger.clone());
    let mut invalid_state = loop_state(&invalid_session, Vec::new(), "Write the requested file.");
    invalid_state.thinking = ThinkingConfig::ModelDefault;
    invalid_state.owner_user_id = Some(owner.clone());
    bind_server_workspace(&mut invalid_state, workspace.path()).await;
    invalid_state.skills.request_constraints.allowed_tools =
        Some(["write_file".to_owned()].into_iter().collect());
    let outcome = run_agentic_loop_with_host(&mut invalid_host, &mut invalid_state).await;
    assert!(outcome.is_err() || invalid_state.interruption.is_some());
    assert_eq!(invalid_state.total_tool_calls, 0);
    assert!(!workspace.path().join("malformed-effect.txt").exists());
    assert_eq!(
        provider.state.requests.lock().unwrap().len(),
        1,
        "outcome: {outcome:?}, interruption: {:?}",
        invalid_state.interruption
    );
    invalid_ledger.assert_quiescent();

    provider.state.scripted.store(false, Ordering::SeqCst);
    provider.state.requests.lock().unwrap().clear();
    provider.state.unterminated.store(true, Ordering::SeqCst);
    let attempts = Attempts::default();
    let first = infer(&admitted, &messages, &tools, &attempts)
        .await
        .unwrap();
    assert_eq!(first.tool_calls[0]["id"], "call-1");
    assert_eq!(first.usage_presence.measured_input_tokens, Some(20));
    let mut calls = first.tool_calls;
    calls[0]["id"] = json!("internal-call");
    calls[0][astra_turn_core::tool::args::shape::PROVIDER_TOOL_CALL_ID_FIELD] = json!("call-1");
    messages.push(json!({"role":"assistant","content":"","tool_calls":calls,astra_core::model_wire::responses::CONTINUATION_KEY:first.provider_continuation.unwrap()}));
    messages
        .push(json!({"role":"tool","tool_call_id":"internal-call","content":"fixture contents"}));
    messages.push(
        crate::turn::wire_assembly::runtime_system_context_message(
            "FRESH_CHILD_FACT_transport",
            true,
        )
        .unwrap(),
    );
    let second = infer(&admitted, &messages, &tools, &attempts)
        .await
        .unwrap();
    assert_eq!(second.full_text, "Continued successfully");
    let requests = provider.state.requests.lock().unwrap().clone();
    let replay = requests.last().unwrap()["input"].as_array().unwrap();
    let result_index = replay
        .iter()
        .position(|item| item["type"] == "function_call_output")
        .unwrap();
    assert_eq!(replay[result_index + 1]["role"], "user");
    assert!(
        replay[result_index + 1]
            .to_string()
            .contains("FRESH_CHILD_FACT_transport")
    );
    assert!(!replay[0].to_string().contains("FRESH_CHILD_FACT_transport"));
    assert!(
        replay
            .iter()
            .any(|item| item["encrypted_content"] == "sk-fixtureciphertextciphertextciphertext")
    );
    assert!(
        replay
            .iter()
            .any(|item| item["type"] == "function_call" && item["call_id"] == "call-1")
    );
    assert!(
        replay
            .iter()
            .any(|item| item["type"] == "function_call_output" && item["call_id"] == "call-1")
    );
    assert_eq!(attempts.next.load(Ordering::SeqCst), 2);
    assert_eq!(attempts.finished.lock().unwrap().len(), 2);

    // Both requests are sent with one token. Delay the second 401 until the
    // first request has rotated and successfully used the replacement token.
    let stale = admitted
        .subscription
        .as_ref()
        .unwrap()
        .acquire(None)
        .await
        .unwrap();
    provider.reject_access_token(stale.bearer(), true);
    drop(stale);
    let refreshes = provider.state.refresh_calls.load(Ordering::SeqCst);
    let (left, right) = tokio::join!(
        infer(&admitted, &messages, &[], &attempts),
        infer(&admitted, &messages, &[], &attempts)
    );
    assert!(left.is_ok() && right.is_ok(), "{left:?} {right:?}");
    assert_eq!(provider.state.stale_requests.load(Ordering::SeqCst), 2);
    assert_eq!(
        provider.state.refresh_calls.load(Ordering::SeqCst),
        refreshes + 1,
        "late old-token 401 must reuse the winning credential version"
    );
    *provider.state.reject_token.lock().unwrap() = None;

    // Both recovery and retry exhaustion preserve their physical-attempt counts.
    {
        let _backoff = super::super::set_test_retry_backoff_ms(1);
        for failures in [1, LLM_MAX_RETRIES as usize + 1] {
            let before = provider.state.responses_calls.load(Ordering::SeqCst);
            provider
                .state
                .transient_responses
                .store(failures, Ordering::SeqCst);
            let result = infer(&admitted, &messages, &[], &attempts).await;
            assert_eq!(
                provider.state.responses_calls.load(Ordering::SeqCst),
                before + failures + usize::from(failures == 1)
            );
            if failures == 1 {
                assert!(result.is_ok());
            } else {
                let failure = result.unwrap_err();
                assert_eq!(failure.kind, astra_core::ErrorKind::ServerError);
                assert!(
                    failure
                        .message
                        .contains("subscription_sharing_usage_unavailable")
                );
                assert!(!failure.message.contains("private upstream prose"));
            }
        }
    }

    for (flag, kind, code, has_usage) in [
        (
            &provider.state.context_failure,
            astra_core::ErrorKind::ContextWindow,
            "context_length_exceeded",
            false,
        ),
        (
            &provider.state.quota,
            astra_core::ErrorKind::RateLimit,
            "subscription_sharing_usage_limit_exceeded",
            false,
        ),
        (
            &provider.state.stream_quota,
            astra_core::ErrorKind::RateLimit,
            "subscription_sharing_usage_limit_exceeded",
            true,
        ),
    ] {
        flag.store(true, Ordering::SeqCst);
        let before = provider.state.responses_calls.load(Ordering::SeqCst);
        let failure = infer(&admitted, &messages, &[], &attempts)
            .await
            .unwrap_err();
        assert_eq!(failure.kind, kind);
        assert!(failure.message.contains(code));
        assert!(!failure.message.contains("private upstream prose"));
        assert_eq!(
            provider.state.responses_calls.load(Ordering::SeqCst),
            before + 1,
            "terminal provider errors must not retry"
        );
        assert_eq!(
            provider.state.refresh_calls.load(Ordering::SeqCst),
            refreshes + 1
        );
        if has_usage {
            let terminals = attempts.finished.lock().unwrap();
            let terminal = terminals.last().unwrap();
            assert_eq!(
                attempts.measured_inputs.lock().unwrap().last().copied(),
                Some(17)
            );
            assert_eq!(terminal.usage.output_tokens, 23);
            assert_eq!(
                terminal.provider_response_id.as_deref(),
                Some("failed-response")
            );
        }
        flag.store(false, Ordering::SeqCst);
    }

    for effort in ["low", "medium", "high", "xhigh", "max"] {
        let thinking: ThinkingConfig =
            serde_json::from_value(json!({"mode":"adaptive","effort":effort})).unwrap();
        let result = infer_with_budget(
            &admitted,
            &messages,
            &[],
            &attempts,
            Duration::from_secs(12),
            &thinking,
        )
        .await
        .unwrap();
        assert_eq!(result.full_text, "Continued successfully");
        let requests = provider.state.requests.lock().unwrap();
        assert_eq!(
            requests.last().unwrap()["reasoning"],
            json!({"effort":effort})
        );
        assert!(requests.last().unwrap().get("reasoning_effort").is_none());
    }
    let mut restricted = admitted.clone();
    restricted.supported_reasoning_efforts = Some(vec!["high".into()]);
    let before = provider.state.responses_calls.load(Ordering::SeqCst);
    let low: ThinkingConfig =
        serde_json::from_value(json!({"mode":"adaptive","effort":"low"})).unwrap();
    assert!(
        infer_with_budget(
            &restricted,
            &messages,
            &[],
            &attempts,
            Duration::from_secs(12),
            &low
        )
        .await
        .is_err()
    );
    assert_eq!(
        provider.state.responses_calls.load(Ordering::SeqCst),
        before,
        "unsupported control must fail before HTTP dispatch"
    );
    assert!(
        provider.state.requests.lock().unwrap()[0]
            .get("reasoning")
            .is_none()
    );

    provider.state.truncate.store(true, Ordering::SeqCst);
    let before = provider.state.responses_calls.load(Ordering::SeqCst);
    assert!(
        infer(&admitted, &messages, &tools, &attempts)
            .await
            .is_err()
    );
    assert_eq!(
        provider.state.responses_calls.load(Ordering::SeqCst),
        before + 1,
        "partial output must not be retried"
    );
    assert_eq!(
        attempts
            .finished
            .lock()
            .unwrap()
            .last()
            .map(|terminal| terminal.status),
        Some(astra_services::InferenceTerminalStatus::DeliveryUnknown)
    );
    provider.state.truncate.store(false, Ordering::SeqCst);
    // A refused connection schedules retry backoff. The original invocation
    // deadline must expire during that sleep, before another attempt begins.
    provider.stop().await;
    let before_attempts = attempts.next.load(Ordering::SeqCst);
    let started = Instant::now();
    {
        let _backoff = super::super::set_test_retry_backoff_ms(1000);
        let failure = infer_with_budget(
            &admitted,
            &messages,
            &tools,
            &attempts,
            Duration::from_millis(100),
            &ThinkingConfig::ModelDefault,
        )
        .await
        .unwrap_err();
        assert_eq!(failure.kind, astra_core::ErrorKind::ProviderDeadline);
    }
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "retry sleep escaped the invocation budget"
    );
    assert_eq!(attempts.next.load(Ordering::SeqCst), before_attempts + 1);
    provider.restart().await;
    provider.state.hold_responses.store(true, Ordering::SeqCst);
    let before = provider.state.responses_calls.load(Ordering::SeqCst);
    let disconnect_started = Instant::now();
    let calls = futures_util::future::join_all(
        (0..16).map(|_| infer(&admitted, &messages, &tools, &attempts)),
    );
    let disconnect = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            while provider.state.responses_calls.load(Ordering::SeqCst) < before + 16 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let binding = admitted.subscription.as_ref().unwrap();
        let reads = binding.connection_read_queries_for_test();
        tokio::time::sleep(Duration::from_millis(2200)).await;
        assert!(
            (1..=2).contains(&(binding.connection_read_queries_for_test() - reads)),
            "active requests must share one connection watcher"
        );
        replica
            .model_connection_operation(owner, ConnectionOperation::Disconnect(connection))
            .await
            .unwrap();
    };
    let (failures, ()) = tokio::join!(calls, disconnect);
    assert!(
        disconnect_started.elapsed() < Duration::from_secs(8),
        "a different replica must fence the request before its ordinary deadline"
    );
    assert!(failures.iter().all(Result::is_err));
    assert_eq!(
        attempts.finished.lock().unwrap().len(),
        attempts.next.load(Ordering::SeqCst) as usize,
        "every admitted request must settle"
    );
    assert_eq!(
        attempts
            .finished
            .lock()
            .unwrap()
            .last()
            .map(|terminal| terminal.status),
        Some(astra_services::InferenceTerminalStatus::DeliveryUnknown)
    );
}

#[test]
fn responses_mixed_tool_results_plan_and_prepare_the_same_next_round() {
    use crate::turn::wire_assembly::runtime_system_context_message;
    use astra_core::model_wire::responses::CONTINUATION_KEY;
    use astra_turn_core::tool::args::shape::PROVIDER_TOOL_CALL_ID_FIELD;

    let continuation = ResponseOutput {
        items: vec![
            json!({"type":"reasoning","summary":[],"encrypted_content":"private-canary"}),
            json!({"type":"function_call","name":"introspect","call_id":"cloud"}),
            json!({"type":"function_call","name":"bash","call_id":"edge"}),
        ],
        ..Default::default()
    }
    .continuation("scope", "model");
    let assistant = json!({"role":"assistant", CONTINUATION_KEY:continuation,"tool_calls":[
        {"id":"local-a", PROVIDER_TOOL_CALL_ID_FIELD:"cloud", "type":"function","function":{"name":"introspect","arguments":"{}"}},
        {"id":"local-b", PROVIDER_TOOL_CALL_ID_FIELD:"edge", "type":"function","function":{"name":"bash","arguments":"{\"command\":\"rg\"}"}}
    ]});
    let mut history = vec![
        json!({"role":"user","content":"inspect"}),
        assistant,
        json!({"role":"tool","tool_call_id":"local-a","content":"ok"}),
        json!({"role":"tool","tool_call_id":"local-b","content":"exit 127: rg not found"}),
        runtime_system_context_message("not a human turn", true).unwrap(),
    ];
    let plan = |messages: &[Value], model: &str| {
        project_responses_input(messages, "openai", None, model, "scope", false)
    };
    let prepare_next = |messages: &[Value], model: &str| {
        let call = LlmCall {
            purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
            messages,
            tools: &[],
            cache_capability: None,
            route: LlmExecutionRoute {
                wire_model_name: Some(model),
                ..test_responses_route()
            },
            max_output_tokens: Some(1024),
            temperature: None,
            thinking: &ThinkingConfig::ModelDefault,
        };
        prepare_streaming_call(call, RuntimeToolChoice::Auto).map(|prepared| {
            let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
            body["input"].clone()
        })
    };
    for _ in 0..2 {
        let input = prepare_next(&history, "model").unwrap();
        assert_eq!(input, Value::Array(plan(&history, "model").unwrap()));
        let outputs: Vec<_> = input
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["type"] == "function_call_output")
            .collect();
        assert_eq!(outputs.len(), 2);
        for (item, result) in outputs.into_iter().zip(&history[2..4]) {
            let id = if result["tool_call_id"] == "local-a" {
                "cloud"
            } else {
                "edge"
            };
            assert_eq!(item["call_id"], id);
            assert_eq!(item["output"], result["content"]);
        }
        history.swap(2, 3);
    }

    let check = |messages: &[Value], model: &str, reason: &str| {
        for failure in [
            plan(messages, model).unwrap_err(),
            prepare_next(messages, model).unwrap_err(),
        ] {
            assert_eq!(failure.kind, astra_core::ErrorKind::InvalidRequest);
            let details: Value =
                serde_json::from_str(failure.details_json.as_deref().unwrap()).unwrap();
            assert_eq!(details["stage"], "active_continuation");
            assert_eq!(details["reason"], reason);
            assert!(
                failure
                    .to_string()
                    .contains(&format!("[responses:active_continuation:{reason}]"))
            );
            for private in ["private-canary", "local-a", "exit 127", "command"] {
                assert!(!failure.to_string().contains(private));
                assert!(!details.to_string().contains(private));
            }
        }
    };
    let mut bad = history.clone();
    bad.remove(3);
    check(&bad, "model", "missing_result");
    let mut bad = history.clone();
    bad[3]["tool_call_id"] = json!("local-a");
    check(&bad, "model", "duplicate_result");
    bad[3]["tool_call_id"] = json!("edge");
    check(&bad, "model", "unmatched_result");
    let mut bad = history.clone();
    bad[1]["tool_calls"][1]["id"] = json!("local-a");
    check(&bad, "model", "duplicate_call_id");
    let mut bad = history.clone();
    bad[1]["tool_calls"][1][PROVIDER_TOOL_CALL_ID_FIELD] = json!("cloud");
    check(&bad, "model", "duplicate_call_id");
    check(&history, "changed-model", "scope_changed");

    // Only a real human boundary makes this a previous turn. The old
    // encrypted state stays off the new route; public tool pairs survive.
    history.push(json!({"role":"user", "content":"continue"}));
    let switched = prepare_next(&history, "changed-model").unwrap();
    assert_eq!(
        switched,
        Value::Array(plan(&history, "changed-model").unwrap())
    );
    assert!(!switched.to_string().contains("private-canary"));
    assert!(switched.to_string().contains("exit 127"));
}

#[test]
fn responses_and_openai_share_runtime_role_projection() {
    use crate::turn::wire_assembly::{
        RuntimeAuthorityKind, required_runtime_preamble_message, runtime_system_context_message,
    };
    use astra_core::model_wire::responses::{CONTINUATION_KEY, ResponseOutput, request};
    use astra_turn_core::tool::args::shape::PROVIDER_TOOL_CALL_ID_FIELD;
    let connection = "00000000-0000-0000-0000-000000000001";
    let continuation = ResponseOutput {
        items: vec![
            json!({"type":"reasoning","encrypted_content":"opaque","summary":[]}),
            json!({"type":"message","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"Working"}]}),
            json!({"type":"function_call","name":"read_file","call_id":"provider-call"}),
        ],
        ..Default::default()
    }.continuation(connection, "fixture-model");
    let mut prefix = None;
    for fact in ["FRESH_CHILD_FACT_first", "FRESH_CHILD_FACT_changed"] {
        let messages = vec![
            json!({"role":"system","content":[{"type":"text","text":"stable policy"}]}),
            json!({"role":"user","content":"Finish the current task"}),
            json!({"role":"assistant","content":"Working","phase":"commentary","tool_calls":[{
                "id":"internal-call",PROVIDER_TOOL_CALL_ID_FIELD:"provider-call","type":"function",
                "function":{"name":"read_file","arguments":"{}"}
            }],CONTINUATION_KEY:continuation}),
            json!({"role":"tool","tool_call_id":"internal-call","content":"still_running"}),
            runtime_system_context_message(fact, true).unwrap(),
            required_runtime_preamble_message(
                &json!({"instruction":"Continue the assigned item","work_item_id":fact})
                    .to_string(),
                RuntimeAuthorityKind::ActiveWorkAttemptStart,
                astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
            )
            .unwrap(),
        ];
        let openai = consolidate_system_messages_for_provider(&messages, "openai", None);
        let responses = consolidate_system_messages_for_provider(&messages, "chatgpt", None);
        let mut comparable = responses.clone();
        comparable[2]
            .as_object_mut()
            .unwrap()
            .remove(CONTINUATION_KEY);
        assert_eq!(comparable, openai, "runtime authority and order must match");
        assert_eq!(responses[2][CONTINUATION_KEY], continuation);
        assert_eq!(responses[2]["tool_calls"][0]["id"], "provider-call");
        assert_eq!(responses[3]["tool_call_id"], "provider-call");
        assert_eq!(responses[4]["role"], "user");
        assert_eq!(responses[5]["role"], "user");
        assert!(responses[5].to_string().contains("boundary_instruction"));
        assert!(
            responses[5]
                .to_string()
                .contains("Continue the assigned item")
        );
        assert!(!responses[0].to_string().contains(fact));
        if let Some(prefix) = &prefix {
            assert_eq!(&responses[0], prefix);
        }
        prefix = Some(responses[0].clone());
        assert_eq!(
            consolidate_system_messages_for_provider(&responses, "chatgpt", None),
            responses
        );

        let body = request("fixture-model", &responses, None, connection, false, None).unwrap();
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["role"], "developer");
        assert!(!input[0].to_string().contains(fact));
        assert_eq!(input[2]["encrypted_content"], "opaque");
        assert_eq!(input[3]["phase"], "commentary");
        assert_eq!(input[4]["type"], "function_call");
        assert_eq!(input[4]["call_id"], "provider-call");
        assert_eq!(input[4]["arguments"], "{}");
        assert_eq!(input[5]["type"], "function_call_output");
        assert_eq!(input[5]["call_id"], "provider-call");
        assert_eq!(input[5]["output"], "still_running");
        assert_eq!(input[6]["role"], "user");
        assert!(input[6].to_string().contains(fact));
        assert_eq!(input[7]["role"], "user");
        assert!(input[7].to_string().contains("boundary_instruction"));
        assert!(!body.to_string().contains(CONTINUATION_KEY));
    }
}

#[test]
fn provider_cache_prefix_survives_tool_failure_and_user_correction_on_both_wires() {
    use astra_core::model_wire::{responses::CONTINUATION_KEY, thinking::ThinkingProtocol};
    use astra_turn_core::cache_placement::{
        CacheProtocol, CacheReuseScope, VolatileDeliveryPolicy,
    };
    let thinking: ThinkingConfig =
        serde_json::from_value(json!({"mode":"adaptive","effort":"max"})).unwrap();
    let tools = [json!({"type":"function","function":{
        "name":"read_file","description":"Read a file",
        "parameters":{"type":"object","properties":{"path":{"type":"string"}}}
    }})];
    for (protocol, control, key) in [
        (
            LlmProviderProtocol::OpenAiResponses,
            ThinkingProtocol::ResponsesReasoning,
            "input",
        ),
        (
            LlmProviderProtocol::OpenAiCompatible,
            ThinkingProtocol::ReasoningEffort,
            "messages",
        ),
    ] {
        let responses = protocol == LlmProviderProtocol::OpenAiResponses;
        let capability = responses.then_some(CacheCapability {
            protocol: CacheProtocol::StrictHistoryMatch,
            volatile_placement: VolatilePlacement::AppendOnlyUserTail,
            volatile_delivery: VolatileDeliveryPolicy::All,
            reuse_scope: Some(CacheReuseScope::ConversationTurns),
        });
        let prepare = |messages: &[Value]| {
            let prepared = prepare_streaming_call(
                LlmCall {
                    purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
                    route: LlmExecutionRoute {
                        inference_protocol: Some(protocol),
                        thinking_protocol: Some(control),
                        response_scope: responses.then_some("scope"),
                        ..test_responses_route()
                    },
                    cache_capability: capability,
                    messages,
                    tools: &tools,
                    thinking: &thinking,
                    max_output_tokens: Some(1024),
                    temperature: None,
                },
                RuntimeToolChoice::Auto,
            )
            .unwrap();
            let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
            assert_eq!(
                body.pointer(if responses {
                    "/reasoning/effort"
                } else {
                    "/reasoning_effort"
                })
                .unwrap(),
                "max"
            );
            assert_eq!(body["tools"].as_array().unwrap().len(), 1);
            body
        };
        let mut messages = vec![
            json!({"role":"system","content":"Stable instructions"}),
            json!({"role":"user","content":"Check the first file"}),
        ];
        let start = prepare(&messages);
        let mut call = json!({"role":"assistant","tool_calls":[{
            "id":"call-1","type":"function","function":{"name":"read_file","arguments":"{}"}
        }]});
        if responses {
            call[CONTINUATION_KEY] = ResponseOutput {
                items: vec![
                    json!({"type":"reasoning","summary":[],"encrypted_content":"opaque"}),
                    json!({"type":"function_call","name":"read_file","call_id":"call-1","arguments":"{}"}),
                ],
                ..Default::default()
            }.continuation("scope", "model");
        }
        messages.extend([
            call,
            json!({"role":"tool","tool_call_id":"call-1","content":"file unavailable"}),
        ]);
        let after_tool = prepare(&messages);
        let tool_prefix_len = messages.len();
        messages.extend([
            json!({"role":"assistant","content":"The file is unavailable."}),
            json!({"role":"user","content":"Use the second file instead"}),
        ]);
        let corrected = prepare(&messages);
        for (before, after) in [(&start, &after_tool), (&after_tool, &corrected)] {
            assert_eq!(before["tools"], after["tools"]);
            let prefix = serde_json::to_vec(&before[key]).unwrap();
            let extended = serde_json::to_vec(&after[key]).unwrap();
            assert!(
                extended.len() > prefix.len() && extended.starts_with(&prefix[..prefix.len() - 1]),
                "the provider-visible {key} prefix changed"
            );
        }
        if !responses {
            use crate::turn::wire_assembly::{
                insert_runtime_system_context, runtime_system_context_message,
            };
            // A tool round ends with optional context. At the next human
            // turn that context moves past the answer and before the user.
            // The whole call/result pair must still be a byte-stable prefix.
            let with_suffix = |history: &[Value], hint: &str| {
                let mut request = history.to_vec();
                insert_runtime_system_context(
                    &mut request,
                    vec![runtime_system_context_message(hint, false).unwrap()],
                    VolatilePlacement::TailSuffix,
                );
                prepare(&request)
            };
            let first = with_suffix(&messages[..tool_prefix_len], "first snapshot");
            let next = with_suffix(&messages, "updated snapshot");
            let prefix = |body: &Value| {
                let ms = body[key].as_array().unwrap();
                assert_eq!(ms[tool_prefix_len - 1]["role"], "tool");
                serde_json::to_vec(&ms[..tool_prefix_len]).unwrap()
            };
            assert_eq!(prefix(&first), prefix(&next));
            assert!(first[key].to_string().contains("first snapshot"));
            assert!(next[key].to_string().contains("updated snapshot"));
            assert!(!next[key].to_string().contains("first snapshot"));
        }
        assert!(corrected[key].to_string().contains("file unavailable"));
        assert!(
            corrected[key]
                .to_string()
                .contains("Use the second file instead")
        );
    }
}

#[test]
fn responses_continuation_is_private_to_its_protocol() {
    let mut messages = vec![
        json!({"role":"assistant","content":"visible","_astra_responses":{"items":[{"encrypted_content":"private"}]}}),
    ];
    strip_internal_runtime_markers(&mut messages);
    assert!(
        messages[0]
            .get(astra_core::model_wire::responses::CONTINUATION_KEY)
            .is_none()
    );
    assert_eq!(messages[0]["content"], "visible");
}

#[test]
fn responses_wire_output_limit_reads_the_subscription_budget_key() {
    // The Responses protocol cap is `max_output_tokens`; Chat Completions and
    // Bedrock keys keep their existing precedence.
    assert_eq!(
        super::super::provider_request_output_limit(&json!({"max_output_tokens": 512})),
        Some(512)
    );
    assert_eq!(
        super::super::provider_request_output_limit(
            &json!({"max_completion_tokens": 128, "max_output_tokens": 512})
        ),
        Some(128)
    );
    assert_eq!(
        super::super::provider_request_output_limit(&json!({})),
        None
    );
}

#[test]
fn responses_finish_reason_comes_from_provider_truncation_evidence() {
    use astra_core::model_wire::responses::ResponseOutput;
    // A provider-declared max_output_tokens truncation is terminal `length`.
    let truncated = super::result(
        ResponseOutput {
            text: "partial".into(),
            finish_reason: Some("length".into()),
            ..Default::default()
        },
        "conn",
        "model",
        "display-model",
        None,
    );
    assert_eq!(truncated.finish_reason.as_deref(), Some("length"));
    assert_eq!(truncated.full_text, "partial");
    // Without truncation evidence the stop/tool_calls distinction is kept.
    let stopped = super::result(
        ResponseOutput::default(),
        "conn",
        "model",
        "display-model",
        None,
    );
    assert_eq!(stopped.finish_reason.as_deref(), Some("stop"));
    let calls = super::result(
        ResponseOutput {
            tool_calls: vec![
                json!({"id":"c","type":"function","function":{"name":"read_file","arguments":"{}"}}),
            ],
            ..Default::default()
        },
        "conn",
        "model",
        "display-model",
        None,
    );
    assert_eq!(calls.finish_reason.as_deref(), Some("tool_calls"));
}

#[test]
fn truncated_multi_item_text_reaches_runtime_without_provider_replay() {
    let mut accumulator = ResponseAccumulator::default();
    for event in [
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"prefix "}]}}),
        json!({"type":"response.output_text.delta","output_index":1,"content_index":0,"delta":"partial tail"}),
        json!({"type":"response.incomplete","response":{"id":"partial","status":"incomplete","output":[],"incomplete_details":{"reason":"max_output_tokens"},"usage":{"input_tokens":12,"output_tokens":34}}}),
    ] {
        accumulator.observe(&event).unwrap();
    }
    let value = result(
        accumulator.finish().unwrap(),
        "connection",
        "wire",
        "display",
        None,
    );
    assert_eq!(value.full_text, "prefix partial tail");
    assert_eq!(value.finish_reason.as_deref(), Some("length"));
    assert_eq!(value.usage["output_tokens"], 34);
    assert!(value.tool_calls.is_empty());
    assert!(value.provider_continuation.is_none());
}

#[test]
fn response_result_couples_normalized_values_and_presence() {
    let output = ResponseOutput {
        usage: json!({"prompt_tokens":100,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":40,"cache_write_tokens":30}}).as_object().unwrap().clone(),
        ..Default::default()
    };
    let actual = result(output, "connection", "wire-model", "display-model", None);
    assert_eq!(actual.usage["input_tokens"], 30);
    assert_eq!(actual.usage["cached_input_tokens"], 40);
    assert_eq!(actual.usage["cache_creation_tokens"], 30);
    assert!(
        actual.usage_presence.fresh_input_tokens && actual.usage_presence.cache_creation_tokens
    );
}
#[test]
fn responses_usage_tracks_only_codec_accepted_bounded_fields() {
    let mut accumulator = ResponseAccumulator::default();
    let mut reported = serde_json::Map::new();
    let mut latest = None;
    let event = json!({"type":"response.created","response":{"usage":{"input_tokens":17,"extension":{"private":999}}}});
    super::observe_with_usage(&mut accumulator, &event, &mut reported, &mut latest, None).unwrap();
    let (_, presence) = latest.unwrap();
    assert_eq!(presence.measured_input_tokens, Some(17));
    assert!(!presence.output_tokens);
    let malformed = json!({"response":{"usage":{"input_tokens":999}}});
    assert!(
        super::observe_with_usage(
            &mut accumulator,
            &malformed,
            &mut reported,
            &mut latest,
            None
        )
        .is_err()
    );
    assert_eq!(latest.unwrap().1.measured_input_tokens, Some(17));
    let event = json!({"type":"response.failed","response":{"usage":{"input_tokens":-1,"output_tokens":5},"error":{"code":"failure"}}});
    assert!(
        super::observe_with_usage(&mut accumulator, &event, &mut reported, &mut latest, None)
            .is_err()
    );
    let (usage, presence) = latest.unwrap();
    assert!(presence.input_invalid);
    assert!(!presence.output_invalid);
    assert_eq!(usage.output_tokens, 5);
    assert!(presence.output_tokens);
    assert!(!reported.contains_key("extension"));
    assert!(reported.len() <= 2);
}

#[test]
fn responses_usage_stays_bounded_and_invalid_output_does_not_erase_input() {
    let mut accumulator = ResponseAccumulator::default();
    let mut reported = serde_json::Map::new();
    let mut latest = None;
    for index in 0..1000 {
        let event = json!({"type":"response.in_progress","response":{"usage":{
            "input_tokens":17, (format!("extra_{index}")): index,
            "input_tokens_details":{"cached_tokens":3,"ignored":index}
        }}});
        super::observe_with_usage(&mut accumulator, &event, &mut reported, &mut latest, None)
            .unwrap();
    }
    assert_eq!(reported.len(), 2);
    assert_eq!(
        reported["prompt_tokens_details"].as_object().unwrap().len(),
        1
    );
    let event = json!({"type":"response.in_progress","response":{"usage":{"output_tokens":-1}}});
    super::observe_with_usage(&mut accumulator, &event, &mut reported, &mut latest, None).unwrap();
    let (usage, presence) = latest.unwrap();
    assert_eq!(presence.measured_input_tokens, Some(17));
    assert!(presence.output_invalid);
    assert_eq!(usage.cached_input_tokens, 3);
}

#[test]
fn responses_usage_aliases_cannot_hide_invalid_or_conflicting_evidence() {
    for (raw, input_valid, output_valid) in [
        (
            json!({"input_tokens":17,"prompt_tokens":-1,"output_tokens":3}),
            false,
            true,
        ),
        (
            json!({"input_tokens":17,"prompt_tokens":18,"output_tokens":3}),
            false,
            true,
        ),
        (
            json!({"input_tokens":17,"output_tokens":3,"completion_tokens":-1}),
            true,
            false,
        ),
        (
            json!({"input_tokens":17,"output_tokens":3,"completion_tokens":4}),
            true,
            false,
        ),
        (
            json!({"input_tokens":17,"prompt_tokens":null,"output_tokens":3,"completion_tokens":3}),
            true,
            true,
        ),
        (
            json!({"input_tokens":17,"output_tokens":3,"input_tokens_details":{"cached_tokens":1},"prompt_tokens_details":{"cached_tokens":-1}}),
            false,
            true,
        ),
        (
            json!({"input_tokens":17,"output_tokens":3,"input_tokens_details":null,"prompt_tokens_details":{"cached_tokens":1}}),
            true,
            true,
        ),
    ] {
        let mut accumulator = ResponseAccumulator::default();
        let mut reported = serde_json::Map::new();
        let mut latest = None;
        let observer = Attempts::default();
        let event = json!({"type":"response.in_progress","response":{"usage":raw}});
        super::observe_with_usage(
            &mut accumulator,
            &event,
            &mut reported,
            &mut latest,
            Some((&observer, 0)),
        )
        .unwrap();
        let (_, presence) = observer.snapshots.lock().unwrap()[0];
        assert_eq!(!presence.input_invalid, input_valid, "{event}");
        assert_eq!(!presence.output_invalid, output_valid, "{event}");
        assert_eq!(
            presence.measured_input_tokens,
            input_valid.then_some(17),
            "{event}"
        );
        assert_eq!(presence.output_tokens, output_valid, "{event}");
    }
}
