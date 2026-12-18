// Included in the existing server host test module to reuse its real provider,
// inference-ledger, route admission and loop fixtures.

#[test]
fn recovery_generation_control_and_budget_follow_admitted_capabilities() {
    use astra_core::model_wire::thinking::ThinkingProtocol;
    use astra_services::models::ThinkingCapability;
    use astra_turn_core::cache_placement::CacheProtocol;
    use astra_turn_core::thinking_config::ThinkingEffort;
    let requested = ThinkingConfig::Adaptive {
        effort: ThinkingEffort::Max,
    };
    for (capability, protocol, expected, fast) in [
        (
            Some(ThinkingCapability::Both),
            ThinkingProtocol::ThinkingObject,
            ThinkingConfig::Off,
            true,
        ),
        (
            Some(ThinkingCapability::Both),
            ThinkingProtocol::ReasoningEffort,
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Low,
            },
            false,
        ),
        (
            Some(ThinkingCapability::EffortOnly),
            ThinkingProtocol::ReasoningEffort,
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Low,
            },
            false,
        ),
        (
            Some(ThinkingCapability::NativeOnly),
            ThinkingProtocol::Unknown,
            requested.clone(),
            false,
        ),
        (None, ThinkingProtocol::Unknown, requested.clone(), false),
        (
            Some(ThinkingCapability::None),
            ThinkingProtocol::Unknown,
            ThinkingConfig::Off,
            true,
        ),
    ] {
        let mut config = summary_test_config(String::new());
        config.thinking_capability = capability;
        config.thinking_protocol = Some(protocol);
        let boundary = ProviderAttemptBoundary::new(true, false);
        let effective = primary_thinking_for_attempt(
            &requested,
            false,
            false,
            false,
            boundary,
            CacheProtocol::None,
            &config,
        );
        assert_eq!(effective, expected, "{capability:?}/{protocol:?}");
        let boundary = boundary.with_generation_control(&effective, &config);
        assert_eq!(boundary.budget(), fast.then_some(Duration::from_secs(30)));
        assert!(!boundary.allows_host_continuation());
        let remaining = Duration::from_secs(7);
        assert_eq!(
            boundary.provider_work_budget(Some(ProviderWorkBudget(remaining))),
            Some(remaining)
        );
        assert_eq!(
            boundary.provider_work_budget(Some(ProviderWorkBudget(Duration::from_secs(80)))),
            Some(Duration::from_secs(if fast { 30 } else { 80 }))
        );
        for exact in [
            ThinkingConfig::Enabled {
                budget_tokens: 4096,
            },
            requested.clone(),
        ] {
            let effective = primary_thinking_for_attempt(
                &exact,
                true,
                true,
                true,
                boundary,
                CacheProtocol::None,
                &config,
            );
            assert_eq!(effective, exact);
            assert_eq!(
                boundary
                    .with_generation_control(&effective, &config)
                    .budget(),
                None
            );
        }
    }
}

#[test]
fn exact_native_recovery_budget_is_not_silently_reduced() {
    use astra_services::models::ThinkingCapability;
    use astra_turn_core::cache_placement::CacheProtocol;
    let mut config = summary_test_config(String::new());
    config.provider = "anthropic".into();
    config.thinking_capability = Some(ThinkingCapability::Both);
    let exact = ThinkingConfig::Enabled {
        budget_tokens: 4096,
    };
    let boundary = ProviderAttemptBoundary::new(true, true);
    let effective = primary_thinking_for_attempt(
        &exact,
        false,
        true,
        true,
        boundary,
        CacheProtocol::None,
        &config,
    );
    assert_eq!(effective, exact);
    assert!(effective.is_supported_by(
        &config.provider,
        Some("both"),
        config.thinking_protocol.unwrap_or_default()
    ));
    assert_eq!(
        boundary
            .with_generation_control(&effective, &config)
            .budget(),
        None
    );
}

#[test]
fn recovery_empty_result_reports_only_its_resolved_budget() {
    for (config, expected) in [
        (nonthinking_test_config(), Some(30_000)),
        (summary_test_config(String::new()), None),
    ] {
        let boundary = ProviderAttemptBoundary::new(true, false)
            .with_generation_control(&ThinkingConfig::Off, &config);
        let error = validate_provider_convergence_result(
            boundary,
            false,
            &LlmCallResult::default(),
            &HashSet::new(),
        )
        .unwrap_err();
        let details: Value = serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
        assert_eq!(details["deadline"]["limit_ms"].as_u64(), expected);
        assert_eq!(details["deadline"]["retry_safety"], "none");
    }
}

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(auxiliary_llm_capacity_policy_env)]
async fn recovery_effort_only_wire_can_deliver_after_the_suppressed_cap() {
    use astra_core::model_wire::thinking::ThinkingProtocol;
    use astra_services::models::ThinkingCapability;
    use astra_turn_core::thinking_config::ThinkingEffort;
    let release = Arc::new(tokio::sync::Notify::new());
    let stream = ProviderResponse::Stream {
        content_type: "text/event-stream",
        chunks: vec![
            b"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"fixture reasoning\"},\"finish_reason\":null}]}\n\n".to_vec(),
            b"data: {\"choices\":[{\"delta\":{\"content\":\"recovered result\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".to_vec(),
        ],
        release_before_chunk: Some((1, release.clone())),
    };
    let provider = ProviderGateway::start(vec![ProviderScript::new(
        "mandatory-thinking recovery",
        |request| request.path == "/v1/chat/completions",
        vec![stream],
    )])
    .await;
    let ledger = crate::server::provider_test_support::ProviderObservationsFixture::default();
    let mut execution = test_gateway_execution(
        format!("{}/v1/chat/completions", provider.base_url),
        Some(2000),
    );
    execution.thinking_capability = Some(ThinkingCapability::EffortOnly);
    execution.thinking_protocol = Some(ThinkingProtocol::ReasoningEffort);
    let mut host = test_host_builder("recovery-user", "recovery-session")
        .with_provider_observations(ledger.clone())
        .with_admitted_model_execution(Some(execution))
        .build();
    let (tx, mut rx) = tokio::sync::mpsc::channel(128);
    host.set_event_tx(tx);
    let mut state = create_durable_execution_test_state("recovery-session");
    state.thinking = ThinkingConfig::Adaptive {
        effort: ThinkingEffort::Max,
    };
    state.provider_adaptation.safe_recovery_attempted = true;
    state.provider_adaptation.safe_recovery_pending = true;
    state
        .messages
        .push(json!({"role":"user","content":"retained request"}));
    state.message = "retained request".into();
    state.user_intent = state.message.clone();
    state.step_recorder.begin_turn(0);
    let result = {
        let turn = host.execute_turn(&mut state);
        tokio::pin!(turn);
        loop {
            tokio::select! {
                result = &mut turn => panic!("provider finished before fixture release: {}", result.err().map(|e| e.to_string()).unwrap_or_default()),
                event = rx.recv() => {
                    let event = event.expect("live provider event");
                    if event["type"] == "reasoning_delta" { break; }
                }
            }
        }
        // Warp only after the admitted provider is demonstrably streaming.
        // The old 30-second optimization would expire before this release.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(35)).await;
        release.notify_one();
        let result = turn.await;
        tokio::time::resume();
        result.expect("mandatory-thinking recovery keeps its ordinary bounded request slice")
    };
    assert_eq!(result.accum.full_text, "recovered result");
    assert!(!state.provider_adaptation.safe_recovery_pending);
    assert!(state.provider_adaptation.safe_recovery_attempted);
    let requests = provider.requests.lock().await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].body["reasoning_effort"], "low");
    assert!(
        requests[0].body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"] == "retained request")
    );
    drop(requests);
    assert_eq!(
        state
            .step_recorder
            .events()
            .iter()
            .filter(|event| event.event_type
                == astra_pipeline::step_protocol::StepEventType::LlmRoundCompleted)
            .count(),
        1
    );
    assert!(
        !state
            .step_recorder
            .events()
            .iter()
            .any(|event| event.event_type
                == astra_pipeline::step_protocol::StepEventType::LlmRoundFailed)
    );
    ledger.assert_quiescent();
    provider.assert_complete();
}

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(auxiliary_llm_capacity_policy_env)]
async fn exhausted_provider_recovery_is_visible_and_closes_each_trace() {
    for measured in [false, true] {
        assert_exhausted_provider_recovery_trace(measured).await;
    }
}

async fn assert_exhausted_provider_recovery_trace(measured: bool) {
    let response = || {
        let mut chunk =
            json!({"choices":[{"delta":{"reasoning_content":"fixture"},"finish_reason":null}]});
        if measured {
            chunk["usage"] =
                json!({"prompt_tokens":8,"prompt_cache_miss_tokens":8,"completion_tokens":3});
        }
        ProviderResponse::Stream {
            content_type: "text/event-stream",
            chunks: vec![format!("data: {chunk}\n\n").into_bytes()],
            release_before_chunk: None,
        }
    };
    let provider = ProviderGateway::start(vec![ProviderScript::new(
        "failed inference and one recovery",
        |request| request.path == "/v1/chat/completions",
        vec![response(), response()],
    )])
    .await;
    let ledger = crate::server::provider_test_support::ProviderObservationsFixture::default();
    let mut host = test_host_builder("recovery-user", "exhausted-recovery")
        .with_provider_observations(ledger.clone())
        .with_admitted_model_execution(Some(test_gateway_execution(
            format!("{}/v1/chat/completions", provider.base_url),
            Some(2000),
        )))
        .build();
    let mut state = create_durable_execution_test_state("exhausted-recovery");
    state
        .messages
        .push(json!({"role":"user","content":"implement the supplied change"}));
    state.message = "implement the supplied change".into();
    state.user_intent = state.message.clone();
    let outcome = run_agentic_loop_with_host(&mut host, &mut state).await;
    assert!(
        outcome.is_err(),
        "an incomplete stream must retain its error"
    );
    let interruption = state.interruption.as_ref().expect("typed provider blocker");
    assert!(matches!(
        interruption.resume_action,
        astra_turn_core::interruption::ResumeAction::RequiresIntervention { .. }
    ));
    assert!(interruption.user_message.contains("after one recovery"));
    assert!(interruption.user_message.contains("unfinished"));
    assert!(!interruption.user_message.contains("Continue this session"));
    assert_eq!(interruption.tool_calls_completed, 0);
    assert!(!interruption.has_checkpoint);
    let usage = state.qualified_usage.expect("two dispatched attempts");
    assert_eq!(usage.input_tokens(), measured.then_some(16));
    assert_eq!(usage.output_tokens(), measured.then_some(6));
    let events = host.take_emitted_events();
    let recovery = events
        .iter()
        .position(|event| event["code"] == "provider_recovery")
        .expect("recovery is visible before its wait");
    let starts: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| event["status"] == "llm_call_started")
        .map(|(index, _)| index)
        .collect();
    assert_eq!(starts.len(), 2);
    assert!(starts[0] < recovery && recovery < starts[1]);
    use astra_pipeline::step_protocol::StepEventType;
    let traces = state.step_recorder.events();
    let starts: Vec<_> = traces
        .iter()
        .filter(|event| event.event_type == StepEventType::LlmRoundStarted)
        .collect();
    let failures: Vec<_> = traces
        .iter()
        .filter(|event| event.event_type == StepEventType::LlmRoundFailed)
        .collect();
    assert_eq!(starts.len(), 2);
    assert_eq!(failures.len(), 2);
    for (start, failure) in starts.iter().zip(&failures) {
        assert_eq!(start.step_id, failure.step_id);
        assert!(failure.caused_by.contains(&start.event_id));
        assert!(start.payload.as_ref().unwrap()["invocation_id"].is_string());
        let usage = &failure.payload.as_ref().unwrap()["qualified_usage"];
        if measured {
            assert_eq!(usage["input_tokens"], 8);
            assert_eq!(usage["output_tokens"], 3);
            assert!(usage["cached_input_tokens"].is_null());
            assert!(usage["cache_creation_tokens"].is_null());
        } else {
            assert_eq!(
                usage,
                &json!({}),
                "dispatched usage stays explicitly unknown"
            );
        }
    }
    assert!(
        traces
            .iter()
            .filter(|event| event.event_type == StepEventType::StepCreated)
            .all(
                |created| traces.iter().any(|event| event.step_id == created.step_id
                    && matches!(
                        event.event_type,
                        StepEventType::StepIncomplete | StepEventType::StepCompleted
                    ))
            )
    );
    assert_eq!(provider.requests.lock().await.len(), 2);
    ledger.assert_quiescent();
    provider.assert_complete();
}

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(auxiliary_llm_capacity_policy_env)]
async fn clean_empty_recovery_reaches_run_finalizer_with_intervention() {
    let responses = [(8, 3), (5, 2)].map(|(input, output)| ProviderResponse::Stream {
        content_type: "text/event-stream",
        chunks: vec![format!(
            "data: {{\"choices\":[{{\"delta\":{{\"reasoning_content\":\"fixture\"}},\"finish_reason\":\"stop\"}}],\"usage\":{{\"prompt_tokens_details\":{{\"cached_tokens\":0,\"cache_write_tokens\":0}},\"prompt_tokens\":{input},\"completion_tokens\":{output}}}}}\n\ndata: [DONE]\n\n"
        ).into_bytes()],
        release_before_chunk: None,
    });
    let provider = ProviderGateway::start(vec![ProviderScript::new(
        "two clean empty completions",
        |request| request.path == "/v1/chat/completions",
        responses.into(),
    )])
    .await;
    let ledger = crate::server::provider_test_support::ProviderObservationsFixture::default();
    let mut host = test_host_builder("empty-user", "empty-recovery")
        .with_provider_observations(ledger.clone())
        .with_admitted_model_execution(Some(test_gateway_execution(
            format!("{}/v1/chat/completions", provider.base_url),
            Some(2000),
        )))
        .build();
    let mut state = create_durable_execution_test_state("empty-recovery");
    let hub = Arc::new(crate::observability::ObservabilityHub::new());
    state.telemetry.observability_session = Some(hub.start_session("empty-user", "empty-recovery"));
    state.telemetry.observability_hub = Some(hub.clone());
    state
        .messages
        .push(json!({"role":"user","content":"finish the supplied request"}));
    state.message = "finish the supplied request".into();
    state.user_intent = state.message.clone();
    let outcome = run_agentic_loop_with_host(&mut host, &mut state).await;
    crate::server::run::lifecycle::tests::assert_empty_recovery_run_finalization(outcome, &state);
    assert!(state.final_text.is_empty());
    assert!(
        state
            .interruption
            .as_ref()
            .is_some_and(|record| record.user_message.contains("unfinished"))
    );
    assert!(
        state
            .messages
            .iter()
            .all(|message| message["role"] != "assistant")
    );
    assert_eq!(provider.requests.lock().await.len(), 2);
    assert_eq!(state.qualified_usage.unwrap().input_tokens(), Some(13));
    assert_eq!(state.qualified_usage.unwrap().output_tokens(), Some(5));
    let completed: Vec<_> = state
        .step_recorder
        .events()
        .iter()
        .filter(|event| {
            event.event_type == astra_pipeline::step_protocol::StepEventType::LlmRoundCompleted
        })
        .collect();
    assert_eq!(completed.len(), 2);
    for (event, (input, output)) in completed.iter().zip([(8, 3), (5, 2)]) {
        let payload = event.payload.as_ref().unwrap();
        assert_eq!(payload["input_tokens"], input);
        assert_eq!(payload["output_tokens"], output);
    }
    ledger.assert_quiescent();
    provider.assert_complete();
    let signals: Vec<_> = hub
        .recent_feedback_signals()
        .into_iter()
        .filter(|signal| signal.turn_id == state.current_run_id)
        .collect();
    assert_eq!(signals.len(), 1, "{signals:?}");
    assert_eq!(
        signals[0].signal_type,
        astra_core::feedback::SignalType::Interruption
    );
    assert_eq!(signals[0].turn_id, state.current_run_id);
    assert_eq!(signals[0].context["session_id"], "empty-recovery");
}

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(auxiliary_llm_capacity_policy_env)]
async fn provider_completion_trace_needs_no_inference_receipt() {
    let _budget = EnvVarGuard::set("ASTRA_LLM_TOTAL_BUDGET_S", "1");
    let provider = ProviderGateway::start(vec![ProviderScript::new(
        "completed provider, delayed receipt",
        |request| request.path == "/v1/chat/completions",
        vec![ProviderResponse::OpenAi(json!({
            "choices":[{"message":{"content":"completed provider result"},"finish_reason":"stop"}],
            "usage":{"prompt_tokens":8,"prompt_cache_miss_tokens":8,"completion_tokens":3}
        }))],
    )])
    .await;
    let ledger = crate::server::provider_test_support::ProviderObservationsFixture::default();
    let mut host = test_host_builder("trace-user", "ledger-trace")
        .with_provider_observations(ledger.clone())
        .with_admitted_model_execution(Some(test_gateway_execution(
            format!("{}/v1/chat/completions", provider.base_url),
            Some(2000),
        )))
        .build();
    let mut state = create_durable_execution_test_state("ledger-trace");
    state
        .messages
        .push(json!({"role":"user","content":"return the supplied result"}));
    state.message = "return the supplied result".into();
    state.user_intent = state.message.clone();
    state.step_recorder.begin_turn(0);
    let result = host.execute_turn(&mut state).await.unwrap();
    assert!(result.error_kind.is_none());
    use astra_pipeline::step_protocol::StepEventType;
    let traces = state.step_recorder.events();
    let completed: Vec<_> = traces
        .iter()
        .filter(|event| event.event_type == StepEventType::LlmRoundCompleted)
        .collect();
    assert_eq!(completed.len(), 1);
    assert!(
        !traces
            .iter()
            .any(|event| event.event_type == StepEventType::LlmRoundFailed)
    );
    let payload = completed[0].payload.as_ref().unwrap();
    assert_eq!(payload["input_tokens"], 8);
    assert_eq!(payload["output_tokens"], 3);
    let usage = result.accum.qualified_usage.unwrap().to_json();
    assert_eq!(usage["input_tokens"], 8);
    assert_eq!(usage["output_tokens"], 3);
    assert!(usage["cached_input_tokens"].is_null());
    assert!(usage["cache_creation_tokens"].is_null());
    assert_eq!(provider.requests.lock().await.len(), 1);
    ledger.assert_quiescent();
    provider.assert_complete();
}

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(auxiliary_llm_capacity_policy_env)]
async fn completed_empty_response_uses_loop_settlement_once() {
    for final_text in ["settled answer", ""] {
        let response = |text: &str| {
            ProviderResponse::Stream {
            content_type: "text/event-stream",
            chunks: vec![format!("data: {}\n\ndata: [DONE]\n\n", json!({"choices":[{"delta":{"content":text},"finish_reason":"stop"}],"usage":{"prompt_tokens_details":{"cached_tokens":0,"cache_write_tokens":0},"prompt_tokens":8,"completion_tokens":3}})).into_bytes()],
            release_before_chunk: None,
        }
        };
        let provider = ProviderGateway::start(vec![ProviderScript::new(
            "complete empty response then one settlement",
            |request| request.path == "/v1/chat/completions",
            vec![response(""), response(final_text)],
        )])
        .await;
        let ledger = crate::server::provider_test_support::ProviderObservationsFixture::default();
        let mut host = test_host_builder("settlement-user", "empty-settlement")
            .with_provider_observations(ledger.clone())
            .with_admitted_model_execution(Some(test_gateway_execution(
                format!("{}/v1/chat/completions", provider.base_url),
                Some(2000),
            )))
            .build();
        let mut state = create_durable_execution_test_state("empty-settlement");
        state
            .messages
            .push(json!({"role":"user","content":"answer from available evidence"}));
        state.message = "answer from available evidence".into();
        state.user_intent = state.message.clone();
        let outcome = run_agentic_loop_with_host(&mut host, &mut state).await;
        assert!(outcome.is_ok(), "{outcome:?}");
        let requests = provider.requests.lock().await;
        assert_eq!(requests.len(), 2);
        assert!(
            requests[1].body["messages"]
                .to_string()
                .contains("textless_provider_response")
        );
        drop(requests);
        assert_eq!(state.final_text, final_text);
        assert_eq!(
            state.interruption.as_ref().map(|r| r.kind),
            final_text
                .is_empty()
                .then_some(astra_turn_core::interruption::InterruptionKind::EmptyCompletion)
        );
        ledger.assert_quiescent();
        provider.assert_complete();
    }
}

fn recovery_responses_execution(base_url: &str) -> AdmittedModelExecution {
    let mut execution = test_gateway_execution("unused", Some(2000));
    execution.inference_protocol = Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses);
    execution.response_scope = Some(format!("sha256:{}", "a".repeat(64)));
    execution.thinking_protocol = Some(astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning);
    execution.max_completion_tokens = Some(1024);
    execution.base_url = format!("{}/v1", base_url);
    execution.completions_url_override = None;
    execution
}

#[tokio::test]
async fn eof_before_headers_consumes_one_recovery_and_keeps_both_deliveries_unknown() {
    use crate::server::provider_test_support::{ProviderObservationsFixture, spawn_interrupted_http_server};
    let (base, server) = spawn_interrupted_http_server(None, 2).await;
    let ledger = ProviderObservationsFixture::default();
    let mut host = test_host_builder("recovery-user", "send-eof")
        .with_provider_observations(ledger.clone())
        .with_admitted_model_execution(Some(recovery_responses_execution(&base)))
        .build();
    let mut state = create_durable_execution_test_state("send-eof");
    state.thinking = ThinkingConfig::ModelDefault;
    state.message = "answer from available evidence".into();
    state.user_intent = state.message.clone();
    state.messages.push(json!({"role":"user","content":state.message}));
    let start = tokio::time::Instant::now();
    let error = run_agentic_loop_with_host(&mut host, &mut state).await.unwrap_err();
    assert_eq!(ledger.attempt_count(), 2, "{error:?}");
    assert!(start.elapsed() >= std::time::Duration::from_secs(3));
    let requests = server.await.unwrap();
    assert!(!requests[0].is_empty());
    assert!(requests[0] == requests[1], "cooldown changed the serialized provider request");
    ledger.assert_quiescent();
    assert_eq!(ledger.dispatched_attempt_statuses(), vec![astra_services::InferenceTerminalStatus::DeliveryUnknown; 2]);
    let metadata = astra_services::models::ModelErrorMetadata::from_error(&error).unwrap();
    metadata.validate().unwrap();
    let fields = metadata.wire_fields();
    assert_eq!(fields["stream_failure_reason"], "eof_before_headers");
    assert_eq!(fields["recovery_block"], "recovery_exhausted");
    assert!(!fields.contains_key("provider_http_status"));
    assert!(!fields.contains_key("stream_delivery"));
    let events = host.take_emitted_events();
    let mut retries = events.iter().filter(|event| event["code"] == "provider_recovery");
    assert!(retries.next().unwrap()["message"].as_str().unwrap().contains("before response headers"));
    assert!(retries.next().is_none());
}

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(auxiliary_llm_capacity_policy_env)]
async fn responses_server_error_recovery_respects_delivery_and_route() {
    let stream = |events: Vec<Value>| ProviderResponse::Stream {
        content_type: "text/event-stream",
        chunks: events
            .into_iter()
            .map(|event| match event.as_str() {
                Some("[DONE]") => b"data: [DONE]\n\n".to_vec(),
                _ => format!("data: {event}\n\n").into_bytes(),
            })
            .collect(),
        release_before_chunk: None,
    };
    let temporary = json!({"type":"error","error":{"code":"upstream_error"}});
    let refusal = json!({"type":"error","error":{"code":"cyber_policy","type":"invalid_request"}});
    let complete = json!({"type":"response.completed","response":{
        "id":"resp-ok","status":"completed","usage":{"input_tokens":50,"output_tokens":3},
        "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]
    }});
    let cases = [
        (
            "premature-done",
            vec![
                json!({"type":"response.created","response":{"id":"resp-start","output":[]}}),
                json!({"type":"response.reasoning_summary_text.delta","delta":"thinking"}),
                json!("[DONE]"),
            ],
            None,
            false,
            false,
        ),
        ("cooldown", vec![refusal.clone()], Some(vec![complete.clone()]), false, true),
        ("cooldown-exhausted", vec![refusal.clone()], Some(vec![refusal.clone()]), false, false),
        ("filtered-content", vec![json!({"type":"response.incomplete","response":{
            "status":"incomplete","output":[],"incomplete_details":{"reason":"content_filter"}
        }})], None, false, false),
        ("policy-type-only", vec![json!({"type":"error","error":{"type":"cyber_policy"}})], None, false, false),
        ("conflicting-policies", vec![json!({"type":"error","code":"content_filter","error":{"code":"cyber_policy"}})], None, false, false),
        ("policy-conflicting-code", vec![json!({"type":"error","code":"other","error":{"code":"cyber_policy"}})], None, false, false),
        ("policy-after-text", vec![json!({"type":"response.output_text.delta","delta":"answer"}),refusal.clone()], None, false, false),
        ("policy-extra-data", vec![refusal.clone(), json!("[DONE]")], None, false, false),
        ("policy-gateway", vec![refusal.clone()], None, true, false),
        ("policy-conflict", vec![json!({"type":"error","status":403,"error":{"code":"cyber_policy"}})], None, false, false),
        ("first-frame", vec![temporary.clone()], Some(vec![complete.clone()]), false, true),
        (
            "echoed-request-schemas",
            vec![
                json!({"type":"response.created","response":{
                    "id":"resp-start","output":[],
                    "tools":[{"type":"function","name":"format","parameters":{
                        "type":"object","properties":{"output_text":{"type":"string"}}
                    }}],
                    "text":{"format":{"type":"json_schema","schema":{"properties":{"tool_calls":{"type":"string"}}}}}
                }}),
                temporary.clone(),
            ],
            Some(vec![complete.clone()]),
            false,
            true,
        ),
        (
            "nested-temporary-status",
            vec![json!({"type":"error","error":{"code":"server_error","status_code":503}})],
            Some(vec![complete.clone()]),
            false,
            true,
        ),
        (
            "opaque-provider-rejection",
            vec![json!({"type":"error","error":{"code":"private-code","type":"invalid_request_error","message":"private prose"}})],
            None,
            false,
            false,
        ),
        (
            "conflicting-nested-status",
            vec![json!({"type":"error","status_code":503,"error":{"code":"server_error","status":401}})],
            None,
            false,
            false,
        ),
        (
            "conflicting-item-identity",
            vec![
                json!({"type":"response.output_item.added","item_id":"a","item":{
                    "id":"b","type":"message","role":"assistant","content":[]
                }}),
                temporary.clone(),
            ],
            None,
            false,
            false,
        ),
        (
            "empty-message-metadata",
            vec![
                json!({"type":"response.created","response":{"id":"resp-start","output":[]}}),
                json!({"type":"response.output_item.added","output_index":0,"item":{
                    "id":"msg-start","type":"message","status":"in_progress","role":"assistant","content":[]
                }}),
                json!({"type":"response.content_part.added","output_index":0,"content_index":0,
                    "part":{"type":"output_text","text":"","annotations":[]}}),
                temporary.clone(),
            ],
            Some(vec![complete.clone()]),
            false,
            true,
        ),
        (
            "visible-partial",
            vec![json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"partial"}), temporary.clone()],
            None,
            false,
            false,
        ),
        (
            "gateway-rejection",
            vec![json!({"type":"error","error":{"code":"subscription_sharing_usage_unavailable"}})],
            None,
            true,
            false,
        ),
        (
            "gateway-after-reasoning",
            vec![
                json!({"type":"response.reasoning_summary_text.delta","delta":"thinking"}),
                json!({"type":"error","error":{"code":"subscription_sharing_usage_unavailable"}}),
            ],
            None,
            true,
            false,
        ),
        (
            "malformed-tool-selection",
            vec![
                json!({"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[],"tool_calls":[{"name":"lookup"}]}}),
                temporary.clone(),
            ],
            None,
            false,
            false,
        ),
        (
            "malformed-reasoning-selection",
            vec![
                json!({"type":"response.reasoning_summary_text.delta","delta":"thinking","tool_calls":[{"name":"lookup"}]}),
                temporary.clone(),
            ],
            None,
            false,
            false,
        ),
        (
            "malformed-created",
            vec![json!({"type":"response.created"}), temporary.clone()],
            None,
            false,
            false,
        ),
        (
            "changed-response-identity",
            vec![
                json!({"type":"response.created","response":{"id":"resp-a","output":[]}}),
                json!({"type":"response.in_progress","response":{"id":"resp-b","output":[]}}),
                temporary.clone(),
            ],
            None,
            false,
            false,
        ),
        (
            "failed-terminal",
            vec![json!({"type":"response.failed","response":{"error":{"code":"server_error"}}})],
            None,
            false,
            false,
        ),
        ("exhausted", vec![temporary.clone()], Some(vec![temporary]), false, false),
    ];
    for (name, first, second, gateway, succeeds) in cases {
        let expected_attempts = 1 + usize::from(second.is_some());
        let mut responses = vec![stream(first)];
        if let Some(second) = second {
            responses.push(stream(second));
        }
        let provider = ProviderGateway::start(vec![ProviderScript::new(
            name,
            |request| request.path == "/v1/responses",
            responses,
        )])
        .await;
        let mut execution = recovery_responses_execution(&provider.base_url);
        if name == "cooldown-exhausted" {
            // Both machine labels overlap configured headers. Public diagnostics
            // must stay filtered without changing the decoder's recovery facts.
            execution.header_overrides.insert("x-service".into(), "policy-service".into());
            execution.header_overrides.insert("x-channel".into(), "request-channel".into());
        } else if name == "filtered-content" {
            execution.header_overrides.insert("x-service".into(), "filter-mode".into());
        }
        if gateway {
            execution.header_overrides.insert(
                astra_services::models::MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER.to_string(),
                astra_services::models::MOI_MODEL_GATEWAY_ERROR_CONTRACT_V1.to_string(),
            );
        }
        let ledger = crate::server::provider_test_support::ProviderObservationsFixture::default();
        let mut host = test_host_builder("recovery-user", "responses-server-error")
            .with_provider_observations(ledger.clone())
            .with_admitted_model_execution(Some(execution))
            .build();
        let mut state = create_durable_execution_test_state("responses-server-error");
        state.thinking = ThinkingConfig::ModelDefault;
        state.message = "answer from available evidence".into();
        state.user_intent = state.message.clone();
        state.messages.push(json!({"role":"user","content":state.message}));
        let started = tokio::time::Instant::now();
        let outcome = run_agentic_loop_with_host(&mut host, &mut state).await;
        assert_eq!(outcome.is_ok(), succeeds, "{name}: {outcome:?}");
        let requests = provider.requests.lock().await;
        assert_eq!(requests.len(), expected_attempts, "{name}");
        if name.starts_with("cooldown") {
            assert!(started.elapsed() >= std::time::Duration::from_secs(3));
            assert_eq!(requests[0].body, requests[1].body, "cooldown changed the provider request");
            if !succeeds {
                let error = outcome.as_ref().unwrap_err();
                let terminal = astra_services::models::ModelErrorMetadata::from_error(error).unwrap().wire_fields();
                assert_eq!(terminal["recovery_block"], "recovery_exhausted");
                assert_eq!(terminal["provider_diagnostic"]["policy"], "cybersecurity");
                assert_eq!(terminal["provider_diagnostic"]["code"], "filtered");
                assert_eq!(terminal["provider_diagnostic"]["error_type"], "filtered");
                assert!(error.message.contains("cybersecurity policy"));
                assert!(!error.details_json.as_deref().unwrap().contains("cyber_policy"));
            }
        }
        if name == "conflicting-policies" {
            let error = outcome.as_ref().unwrap_err();
            let terminal = astra_services::models::ModelErrorMetadata::from_error(error).unwrap().wire_fields();
            assert_eq!(terminal["provider_diagnostic"], json!({"code":{"recognized":"cyber_policy"},"error_type":"missing"}));
            assert!(error.message.contains("reported a response failure"), "{error:?}");
        }
        if name == "filtered-content" {
            let error = outcome.as_ref().unwrap_err();
            let terminal = astra_services::models::ModelErrorMetadata::from_error(error).unwrap().wire_fields();
            assert_eq!(terminal["provider_diagnostic"], json!({"code":"filtered","error_type":"missing","policy":"content"}));
            assert!(error.message.contains("content policy"));
            assert!(!error.details_json.as_deref().unwrap().contains("content_filter"));
        }
        if name == "opaque-provider-rejection" {
            let error = outcome.as_ref().unwrap_err();
            assert_eq!(error.kind, astra_core::ErrorKind::ProviderFailure);
            assert!(!error.kind.allows_provider_recovery());
            assert!(error.message.contains("invalid request"));
            let failure = state.step_recorder.events().iter()
                .find(|event| event.event_type == astra_pipeline::step_protocol::StepEventType::LlmRoundFailed)
                .unwrap().payload.as_ref().unwrap();
            let terminal = astra_services::models::ModelErrorMetadata::from_error(error).unwrap().wire_fields();
            assert_eq!(terminal["recovery_block"], "missing_recovery_evidence");
            assert_eq!(terminal["provider_http_status"], 200);
            assert_eq!(terminal["provider_diagnostic"], failure["provider_diagnostic"]);
            assert_eq!(failure["provider_diagnostic"]["code"], "unrecognized");
            assert_eq!(failure["provider_diagnostic"]["error_type"]["recognized"], "invalid_request_error");
            assert!(failure["request_budget"]["estimated_input_tokens"].as_u64().is_some_and(|n| n > 0));
            assert_eq!(failure["upstream_type"], "invalid_request_error");
            assert!(failure.get("upstream_code").is_none());
            assert_eq!(failure["stream_failure_reason"], "provider_error_event");
            let counts = &failure["request_composition"];
            let input = requests[0].body["input"].as_array().unwrap();
            assert_eq!(counts["conversation_items"].as_u64().unwrap() + counts["system_items"].as_u64().unwrap(), input.len() as u64);
            assert!(!failure.to_string().contains("private"));
            assert!(!failure.to_string().contains("answer from available evidence"));
        }
        if expected_attempts == 2 {
            let input = &requests[1].body["input"];
            assert!(input.to_string().contains("answer from available evidence"));
            assert!(input.as_array().unwrap().iter().all(|item| item["role"] != "assistant"));
        }
        drop(requests);
        let events = host.take_emitted_events();
        assert_eq!(
            events.iter().filter(|event| event["code"] == "provider_recovery").count(),
            usize::from(expected_attempts == 2),
            "{name}"
        );
        if succeeds {
            assert_eq!(state.final_text, "done", "{name}");
        } else if name == "visible-partial" {
            assert_eq!(state.final_text, "partial");
        }
        assert_eq!(ledger.attempt_count(), expected_attempts, "{name}");
        ledger.assert_quiescent();
        let mut statuses = ledger.dispatched_attempt_statuses();
        statuses.sort_by_key(|status| status.as_str());
        let mut expected_statuses = vec![astra_services::InferenceTerminalStatus::Failed; expected_attempts];
        if name == "premature-done" {
            assert_eq!(state.interruption.as_ref().unwrap().reason.as_deref(), Some("done_before_terminal"));
            expected_statuses[0] = astra_services::InferenceTerminalStatus::DeliveryUnknown;
        }
        if succeeds {
            *expected_statuses.last_mut().unwrap() = astra_services::InferenceTerminalStatus::Succeeded;
        }
        expected_statuses.sort_by_key(|status| status.as_str());
        assert_eq!(statuses, expected_statuses, "{name}");
        provider.assert_complete();
    }
}

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(auxiliary_llm_capacity_policy_env)]
async fn responses_without_public_output_get_one_bounded_request_with_no_fake_history() {
    let stream = |event: Option<&Value>| ProviderResponse::Stream {
        content_type: "text/event-stream",
        chunks: event.into_iter().map(|item| format!("data: {item}\n\n").into_bytes()).collect(),
        release_before_chunk: None,
    };
    let interrupted = json!({"type":"response.created", "response":{"id":"resp-1","output":[]}});
    let capped = json!({"type":"response.incomplete","response":{
        "id":"resp-1", "status":"incomplete", "incomplete_details":{"reason":"max_output_tokens"},
        "usage":{"input_tokens":40,"output_tokens":1024},
        "output":[{"type":"reasoning","encrypted_content":"do-not-replay","summary":[]}]
    }});
    let complete = json!({"type":"response.completed","response":{
        "id":"resp-2","status":"completed","usage":{"input_tokens":50,"output_tokens":3},
        "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]
    }});
    for (first, second) in [
        (None, Some(&complete)),
        (None, None),
        (Some(&interrupted), Some(&complete)),
        (Some(&capped), Some(&complete)),
        (Some(&capped), Some(&capped)),
        (Some(&interrupted), Some(&interrupted)),
    ] {
        let provider = ProviderGateway::start(vec![ProviderScript::new(
            "responses before delivery",
            |request| request.path == "/v1/responses",
            vec![stream(first), stream(second)],
        )])
        .await;
        let mut execution = test_gateway_execution("unused", Some(2000));
        execution.inference_protocol =
            Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses);
        execution.response_scope = Some(format!("sha256:{}", "a".repeat(64)));
        execution.thinking_protocol =
            Some(astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning);
        execution.max_completion_tokens = Some(1024);
        execution.base_url = format!("{}/v1", provider.base_url);
        execution.completions_url_override = None;
        if first == Some(&capped) && second == Some(&complete) {
            use astra_services::models::{
                PromptCacheCapabilityData, PromptCacheProtocolData, PromptCacheReuseScopeData,
                PromptCacheVolatileDeliveryData, PromptCacheVolatilePlacementData,
            };
            execution.cache_capability = Some(PromptCacheCapabilityData {
                protocol: PromptCacheProtocolData::OpenAiAutoPrefix,
                volatile_placement: PromptCacheVolatilePlacementData::AppendOnlyUserTail,
                volatile_delivery: PromptCacheVolatileDeliveryData::RequiredOnly,
                reuse_scope: Some(PromptCacheReuseScopeData::ConversationTurns),
            });
        }
        let ledger = crate::server::provider_test_support::ProviderObservationsFixture::default();
        let mut host = test_host_builder("recovery-user", "responses-recovery")
            .with_provider_observations(ledger.clone())
            .with_admitted_model_execution(Some(execution))
            .build();
        let mut state = create_durable_execution_test_state("responses-recovery");
        state.thinking = ThinkingConfig::ModelDefault;
        state.message = "answer from available evidence".into();
        state.user_intent = state.message.clone();
        state
            .messages
            .push(json!({"role":"user","content":state.message}));
        let outcome = run_agentic_loop_with_host(&mut host, &mut state).await;
        let requests = provider.requests.lock().await;
        assert_eq!(requests.len(), 2, "{first:?} -> {outcome:?}");
        let input = &requests[1].body["input"];
        assert!(input.to_string().contains("answer from available evidence"));
        assert!(!input.to_string().contains("do-not-replay"));
        assert!(
            input
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item["role"] != "assistant")
        );
        if first.is_none() {
            assert_eq!(ledger.attempt_count(), 2);
            let statuses = ledger.dispatched_attempt_statuses();
            assert_eq!(
                statuses.iter().filter(|s| **s == astra_services::InferenceTerminalStatus::DeliveryUnknown).count(),
                if second.is_none() { 2 } else { 1 }
            );
        }
        let events = host.take_emitted_events();
        let mut recoveries = events
            .iter()
            .filter(|event| event["code"] == "provider_recovery");
        let recovery = recoveries.next().expect("visible recovery");
        assert!(recoveries.next().is_none());
        if first == Some(&capped) {
            assert!(input.to_string().contains("output_cap_continuation"));
            assert!(input.to_string().contains("has_partial_response"));
            assert_eq!(recovery["reason"], "output_limit");
            if second == Some(&complete) {
                assert_eq!(state.total_completion, 1027);
            }
        } else {
            assert_eq!(recovery["error_kind"], "stream_transport");
        }
        if second == Some(&complete) {
            assert!(outcome.is_ok(), "{outcome:?}");
            assert!(state.interruption.is_none());
            assert_eq!(state.final_text, "done");
        } else if second == Some(&capped) {
            let interruption = state.interruption.as_ref().unwrap();
            assert_eq!(interruption.reason.as_deref(), Some("output_limit"));
            assert!(
                interruption
                    .error_detail
                    .as_deref()
                    .unwrap()
                    .contains("Continuations used: 1. Visible text received: false")
            );
        } else {
            assert!(outcome.is_err());
            assert_eq!(state.interruption.as_ref().unwrap().reason.as_deref(), Some("recovery_exhausted"));
            crate::server::run::lifecycle::tests::assert_exhausted_stream_terminal(outcome, &state);
            assert!(
                state
                    .interruption
                    .as_ref()
                    .unwrap()
                    .user_message
                    .contains("after one recovery")
            );
        }
        drop(requests);
        ledger.assert_quiescent();
        provider.assert_complete();
    }
}

#[tokio::test]
async fn length_continuation_failure_keeps_inclusive_input_when_cache_lane_becomes_unknown() {
    let temp = tempfile::tempdir().unwrap();
    let _journal = astra_services::session_journal::JournalDirGuard::new(temp.path());
    let provider = ProviderGateway::start(vec![ProviderScript::new(
        "length then failure", |request| request.path == "/v1/chat/completions",
        vec![
            ProviderResponse::OpenAi(json!({
                "choices":[{"message":{"content":"partial"},"finish_reason":"length"}],
                "usage":{"prompt_tokens":100,"prompt_tokens_details":{"cached_tokens":40},"completion_tokens":2}
            })),
            ProviderResponse::Json { status: axum::http::StatusCode::BAD_REQUEST,
                body: json!({"error":{"message":"continuation rejected"}}) },
        ],
    )]).await;
    let session = "00000000-0000-0000-0000-000000000129";
    let ledger = crate::server::provider_test_support::ProviderObservationsFixture::default();
    let mut host = test_host_builder("input-retry-owner", session)
        .with_provider_observations(ledger.clone())
        .with_admitted_model_execution(Some(test_gateway_execution(
            format!("{}/v1/chat/completions", provider.base_url),
            Some(2000),
        )))
        .build();
    let mut state = create_durable_execution_test_state(session);
    state
        .messages
        .push(json!({"role":"user","content":"continue the answer"}));
    state.message = "continue the answer".into();
    state.user_intent = state.message.clone();
    state.step_recorder.begin_turn(0);
    let error = host
        .execute_turn(&mut state)
        .await
        .err()
        .expect("second provider call fails");
    assert_eq!(
        provider.requests.lock().await.len(),
        2,
        "unexpected failure boundary: {}",
        error.message
    );
    assert_eq!(
        state.provider_input_tokens(),
        100,
        "unknown retry qualification must not erase the observed 40-token lane"
    );
    assert_eq!(
        state.total_prompt, 0,
        "inclusive input never becomes fresh input"
    );
    let details: Value = serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        details["qualified_usage"]["cached_input_tokens"],
        Value::Null
    );
    ledger.assert_quiescent();
    provider.assert_complete();
}

#[tokio::test]
async fn work_abort_settles_usage_received_before_terminal_once() {
    let release = Arc::new(tokio::sync::Notify::new());
    let provider = ProviderGateway::start(vec![ProviderScript::new(
        "interrupted auxiliary stream",
        |request| request.path == "/v1/chat/completions",
        vec![ProviderResponse::Stream {
            content_type: "text/event-stream",
            chunks: vec![
                b"data: {\"usage\":{\"prompt_tokens\":17,\"completion_tokens\":3},\"choices\":[{\"delta\":{\"content\":\"seen\"}}]}\n\n".to_vec(),
                b"data: [DONE]\n\n".to_vec(),
            ],
            release_before_chunk: Some((1, release.clone())),
        }],
    )]).await;
    let observations = crate::server::provider_test_support::ProviderObservationsFixture::default();
    let scope = astra_turn_types::InferenceInvocationScope::Run {
        session_id: "aux-session".into(),
        run_id: "aux-run".into(),
        turn: 1,
        round: 0,
        operation_id: "work_test".into(),
        logical_attempt: 0,
    };
    let config = summary_test_config(format!("{}/v1", provider.base_url));
    let authority = crate::turn::llm::durable::DurableInferenceRunAuthority::new(
        0, "owner", 0, None, None, None,
    );
    let client = RuntimeSummaryClient::new(config.execution_route(), 64, authority)
        .with_observations(observations.clone(), scope);
    let judge = SummaryClientWorkAdmissionJudge::new(Box::new(client));
    let usage = Arc::clone(&judge.usage);
    let handle = tokio::spawn(async move {
        let result = judge
            .summarize(
                "work_test",
                "initial",
                &[json!({"role":"user","content":"decide"})],
            )
            .await;
        (
            result.map(|_| unreachable!("terminal remains blocked")),
            Instant::now(),
        )
    });
    let mut host = test_host_builder("aux-user", "aux-session").build();
    host.pending_work_admission_judge = Some(PendingWorkAdmissionJudge {
        purpose: SemanticJudgmentPurpose::WorkAdmission,
        wait_node_id: None,
        handle,
        usage,
        started_at: Instant::now(),
        round_index: 0,
        source: None,
    });
    observations.wait_for_measured_input(17).await;
    host.abort_pending_work_admission().await;
    let mut state = create_test_state();
    let outcome = host
        .finalize_work_admission_usage_at_turn_exit(
            &mut state,
            Err(astra_core::ClassifiedError::new(
                astra_core::ErrorKind::Cancelled,
                "cancelled",
            )),
        )
        .await;
    assert!(outcome.is_err());
    assert_eq!(state.provider_input_tokens(), 17);
    assert_eq!(state.total_completion, 3);
    assert_eq!(state.qualified_usage.unwrap().input_tokens(), None);
    assert_eq!(state.qualified_usage.unwrap().output_tokens(), Some(3));
    let _ = host
        .finalize_work_admission_usage_at_turn_exit(&mut state, outcome)
        .await;
    assert_eq!(
        state.provider_input_tokens(),
        17,
        "settlement is exactly once"
    );
    assert_eq!(state.total_completion, 3);
    observations.assert_quiescent();
    release.notify_waiters();
    provider.assert_complete();
}

#[tokio::test]
async fn cancelled_compaction_settles_usage_before_turn_facts_once() {
    let release = Arc::new(tokio::sync::Notify::new());
    let provider = ProviderGateway::start(vec![ProviderScript::new(
        "interrupted compaction", |request| request.path == "/v1/chat/completions",
        vec![ProviderResponse::Stream { content_type: "text/event-stream", chunks: vec![
            b"data: {\"usage\":{\"prompt_tokens\":17,\"completion_tokens\":3},\"choices\":[{\"delta\":{\"content\":\"seen\"}}]}\n\n".to_vec(),
            b"data: [DONE]\n\n".to_vec(),
        ], release_before_chunk: Some((1, release.clone())) }],
    )]).await;
    let observations = crate::server::provider_test_support::ProviderObservationsFixture::default();
    let scope = astra_turn_types::InferenceInvocationScope::Run {
        session_id: "compact-session".into(),
        run_id: "compact-run".into(),
        turn: 1,
        round: 0,
        operation_id: "compact_test".into(),
        logical_attempt: 0,
    };
    let config = summary_test_config(format!("{}/v1", provider.base_url));
    let authority = crate::turn::llm::durable::DurableInferenceRunAuthority::new(
        0, "owner", 0, None, None, None,
    );
    let mut client = RuntimeSummaryClient::new(config.execution_route(), 64, authority)
        .with_observations(observations.clone(), scope);
    let mut host = test_host_builder("compact-user", "compact-session").build();
    install_interrupted_summary_sink(&mut client, &host.auxiliary_summary_usage);
    let accounted = AccountedSummaryClient::new(&client, Arc::clone(&host.auxiliary_summary_usage));
    let messages = [json!({"role":"user","content":"summarize"})];
    {
        let request = accounted.summarize(
            astra_turn_types::InferencePurpose::RequiredCompaction,
            &messages,
        );
        tokio::pin!(request);
        tokio::select! { biased; _ = observations.wait_for_measured_input(17) => {}, result = &mut request => panic!("unexpected completion: {result:?}") }
    }
    let mut state = create_test_state();
    host.on_turn_usage_settlement(&mut state).await;
    assert_eq!(state.provider_input_tokens(), 17);
    assert_eq!(state.total_completion, 3);
    assert_eq!(state.qualified_usage.unwrap().input_tokens(), None);
    assert_eq!(state.qualified_usage.unwrap().output_tokens(), Some(3));
    host.on_turn_usage_settlement(&mut state).await;
    assert_eq!(state.provider_input_tokens(), 17);
    assert_eq!(state.total_completion, 3);
    observations.assert_quiescent();
    release.notify_waiters();
    provider.assert_complete();
}

#[tokio::test]
async fn fenced_summary_settles_received_usage_once() {
    for (lease_loss, input, output) in [(false, 17, Some(3)), (true, 17, None), (false, 0, None)] {
        let release = Arc::new(tokio::sync::Notify::new());
        let usage = match (input, output) {
            (17, Some(3)) => json!({"prompt_tokens":17,"completion_tokens":3}),
            (17, None) => json!({"prompt_tokens":17}),
            (0, None) => json!({"prompt_tokens":0}),
            _ => unreachable!(),
        };
        let frame = format!(
            "data: {}\n\n",
            json!({"usage":usage,"choices":[{"delta":{"content":"seen"}}]})
        )
        .into_bytes();
        let provider = ProviderGateway::start(vec![ProviderScript::new(
            "fenced summary",
            |request| request.path == "/v1/chat/completions",
            vec![ProviderResponse::Stream {
                content_type: "text/event-stream",
                chunks: vec![frame, b"data: [DONE]\n\n".to_vec()],
                release_before_chunk: Some((1, release.clone())),
            }],
        )])
        .await;
        let observations =
            crate::server::provider_test_support::ProviderObservationsFixture::default();
        let scope = astra_turn_types::InferenceInvocationScope::Run {
            session_id: "fence-session".into(),
            run_id: "fence-run".into(),
            turn: 1,
            round: 0,
            operation_id: "fence_test".into(),
            logical_attempt: 0,
        };
        let cancelled = Arc::new(tokio_util::sync::CancellationToken::new());
        let lost = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let authority = crate::turn::llm::durable::DurableInferenceRunAuthority::new(
            0,
            "owner",
            0,
            None,
            Some(cancelled.clone()),
            Some(lost.clone()),
        );
        let config = summary_test_config(format!("{}/v1", provider.base_url));
        let mut client = RuntimeSummaryClient::new(config.execution_route(), 64, authority)
            .with_observations(observations.clone(), scope);
        let mut host = test_host_builder("fence-user", "fence-session").build();
        install_interrupted_summary_sink(&mut client, &host.auxiliary_summary_usage);
        let accounted =
            AccountedSummaryClient::new(&client, Arc::clone(&host.auxiliary_summary_usage));
        let messages = [json!({"role":"user","content":"summarize"})];
        let request = accounted.summarize(
            astra_turn_types::InferencePurpose::RequiredCompaction,
            &messages,
        );
        tokio::pin!(request);
        tokio::select! { biased; _ = observations.wait_for_measured_input(input) => {}, result = &mut request => panic!("unexpected completion: {result:?}") }
        if lease_loss {
            lost.store(true, std::sync::atomic::Ordering::Release);
        } else {
            cancelled.cancel();
        }
        let error = request.await.unwrap_err();
        assert_eq!(
            host.auxiliary_summary_usage
                .lock()
                .unwrap()
                .provider_reported,
            1
        );
        assert_eq!(
            error.kind,
            if lease_loss {
                astra_core::ErrorKind::ContractViolation
            } else {
                astra_core::ErrorKind::Cancelled
            }
        );
        let mut state = create_test_state();
        host.on_turn_usage_settlement(&mut state).await;
        assert_eq!(state.provider_input_tokens(), input);
        assert_eq!(state.total_completion, output.unwrap_or(0));
        assert_eq!(state.qualified_usage.unwrap().input_tokens(), None);
        assert_eq!(state.qualified_usage.unwrap().output_tokens(), output);
        host.on_turn_usage_settlement(&mut state).await;
        assert_eq!(state.provider_input_tokens(), input);
        assert_eq!(state.total_completion, output.unwrap_or(0));
        observations.assert_quiescent();
        release.notify_waiters();
        provider.assert_complete();
    }
}

#[tokio::test]
async fn dropped_delegation_judgment_settles_through_host() {
    let release = Arc::new(tokio::sync::Notify::new());
    let provider = ProviderGateway::start(vec![ProviderScript::new(
        "interrupted delegation", |request| request.path == "/v1/chat/completions",
        vec![ProviderResponse::Stream { content_type: "text/event-stream", chunks: vec![
            b"data: {\"usage\":{\"prompt_tokens\":17,\"completion_tokens\":3},\"choices\":[{\"delta\":{\"content\":\"seen\"}}]}\n\n".to_vec(),
            b"data: [DONE]\n\n".to_vec(),
        ], release_before_chunk: Some((1, release.clone())) }],
    )]).await;
    let observations = crate::server::provider_test_support::ProviderObservationsFixture::default();
    let scope = astra_turn_types::InferenceInvocationScope::Run {
        session_id: "delegation-session".into(),
        run_id: "delegation-run".into(),
        turn: 1,
        round: 0,
        operation_id: "delegation_test".into(),
        logical_attempt: 0,
    };
    let config = summary_test_config(format!("{}/v1", provider.base_url));
    let authority = crate::turn::llm::durable::DurableInferenceRunAuthority::new(
        0, "owner", 0, None, None, None,
    );
    let mut client = RuntimeSummaryClient::new(config.execution_route(), 64, authority)
        .with_observations(observations.clone(), scope);
    let mut host = test_host_builder("delegation-user", "delegation-session").build();
    install_interrupted_summary_sink(&mut client, &host.auxiliary_summary_usage);
    let messages = [json!({"role":"user","content":"decide"})];
    {
        let call = host.summarize_delegation_judgment_once(
            &client,
            "delegation_test",
            "initial",
            "initial",
            &messages,
        );
        tokio::pin!(call);
        tokio::select! { biased; _ = observations.wait_for_measured_input(17) => {}, result = &mut call => panic!("unexpected completion: {result:?}") }
    }
    let mut state = create_test_state();
    host.on_turn_usage_settlement(&mut state).await;
    assert_eq!(state.provider_input_tokens(), 17);
    assert_eq!(state.total_completion, 3);
    assert_eq!(state.qualified_usage.unwrap().output_tokens(), Some(3));
    host.on_turn_usage_settlement(&mut state).await;
    assert_eq!(state.provider_input_tokens(), 17);
    assert_eq!(state.total_completion, 3);
    observations.assert_quiescent();
    release.notify_waiters();
    provider.assert_complete();
}

#[tokio::test]
async fn tool_admission_settles_complete_work_usage_without_loss() {
    let mut host = test_host_builder("work-user", "work-session").build();
    host.work_admission_usage = WorkAdmissionUsage {
        attempts: 1,
        completed_calls: 1,
        provider_reported: 1,
        unpartitioned_input_tokens: 17,
        usage: crate::turn::token_usage::TokenUsage {
            output_tokens: 3,
            ..Default::default()
        },
        qualified_usage: Some(
            astra_turn_types::CanonicalTokenUsage::new(None, None, None, Some(3)).unwrap(),
        ),
    };
    let mut state = create_test_state();
    let outcome = host.handle_admitted_tool_invocations(&mut state, &[]).await;
    assert!(outcome.auxiliary_usage.is_none());
    assert_eq!(state.provider_input_tokens(), 17);
    assert_eq!(state.total_completion, 3);
    assert_eq!(state.qualified_usage.unwrap().output_tokens(), Some(3));
    host.on_turn_usage_settlement(&mut state).await;
    assert_eq!(state.provider_input_tokens(), 17);
    assert_eq!(state.total_completion, 3);
}
