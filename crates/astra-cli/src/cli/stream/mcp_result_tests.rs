//! Real stdio MCP -> CLI callback -> server pipeline -> model/journal regressions.

use super::*;
use astra_runtime::turn::agentic::headless_round::{
    HeadlessRoundOutcome, HeadlessToolRoundCtx, NoopHeadlessTerminal,
    run_agentic_headless_tool_round,
};
use astra_services::session_journal::{ToolCallDisposition, ToolCallRecord};
use astra_thin_client::ToolResultRequest;
use astra_turn_core::sse_stream_host::SseEdgeWork;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::RwLock;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn callback_through_pipeline(
    fixture_tool: &str,
    fail_reconnect: bool,
) -> (
    ToolResultRequest,
    Value,
    ToolCallRecord,
    Vec<crate::mcp_client::CallLogEntry>,
) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/tools/result"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok": true})))
        .expect(1)
        .mount(&server)
        .await;
    let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let counter = workspace.path().join("applied.txt");
    let tool = format!("mcp__result_path__{fixture_tool}");
    let lost_ack = fixture_tool == "apply_then_drop_ack";
    let uncertain = lost_ack || matches!(fixture_tool, "reject_unknown" | "reject_large");
    let applies_effect = matches!(fixture_tool, "apply_then_fail" | "apply_then_tool_failure");
    let args = if lost_ack || applies_effect {
        json!({"path": counter})
    } else {
        json!({})
    };
    let mut manager = crate::mcp_client::McpClientManager::new();
    manager
        .connect(crate::mcp_client::McpServerConfig {
            name: "result_path".into(),
            transport: crate::mcp_client::Transport::Stdio {
                command: vec![
                    crate::mcp_client::ensure_mock_mcp_server_binary()
                        .to_string_lossy()
                        .into_owned(),
                ],
                args: if fail_reconnect {
                    vec![
                        "--exit-if-file-exists".into(),
                        counter.to_string_lossy().into_owned(),
                    ]
                } else {
                    vec![]
                },
                env: Default::default(),
            },
            description: String::new(),
            enabled: true,
            retry: crate::mcp_client::RetryConfig {
                max_retries: 0,
                ..Default::default()
            },
        })
        .await
        .expect("connect real stdio fixture");
    let original_connection = manager.get("result_path").unwrap();
    let schemas = manager.all_tool_schemas();
    let manager = Arc::new(RwLock::new(manager));
    let mut executor = crate::edge_tools::ToolExecutor::new(workspace.path());
    executor.install_mcp_bundle(Arc::clone(&manager), schemas);
    let executor = Arc::new(executor);
    let mut host = CliSseStreamHost::from_edge_ctx(
        EdgeSseContext {
            api: &api,
            token: "tok",
            executor_id: "edge-test",
            executor: Arc::clone(&executor),
            render_policy: RenderPolicy::Silent,
            perm_manager: None,
            cancel_token: None,
            stream_event_tx: None,
            stream_event_sink: None,
            approval_request_tx: None,
            ask_user_request_tx: None,
            skill_resolver: None,
            compensate_non_file_on_failure: false,
            incremental_state: None,
            request_session_execution_lease: None,
        },
        80,
        false,
    );
    host.executor
        .accept_server_tool_surface_admission(&tool)
        .unwrap();
    let results = host
        .execute_tools_batch(vec![ToolBatchRequest {
            work_attribution: None,
            admitted_skill_names: None,
            skill_task: None,
            executor_permission_mode: crate::cli::permission_manager::PermissionMode::Auto,
            session_id: "mcp-session".into(),
            run_id: "mcp-run".into(),
            turn_chain_id: "mcp-chain".into(),
            request_id: format!("{fixture_tool}-{fail_reconnect}"),
            read_only_execution: false,
            tool: tool.clone(),
            args: args.clone(),
            execution_timeout_ms: 30_000,
            command_timeout_cap_ms: None,
            execution_deadline_unix_ms: u64::MAX,
            execution_deadline_at: tokio::time::Instant::now()
                + std::time::Duration::from_millis(30_000),
        }])
        .await;
    assert_eq!(results.len(), 1);
    if lost_ack || applies_effect {
        assert_eq!(std::fs::read_to_string(&counter).unwrap(), "applied\n");
    }
    let current_connection = manager.read().await.get("result_path");
    if fail_reconnect {
        assert!(
            current_connection.is_none(),
            "fixture must fail reconnection"
        );
        let binding = executor.runtime_environment_binding_for_tool(
            &tool,
            &astra_runtime_env::ToolRegistry::builtins(),
        );
        assert!(
            astra_runtime_env::CapabilityResolver
                .check_tool_call_for_surface(
                    &astra_runtime_env::ToolRegistry::builtins(),
                    &tool,
                    &args,
                    &binding.capabilities,
                    &binding.tool_surface,
                )
                .is_err(),
            "the removed route must not authorize future calls"
        );
    } else {
        assert_eq!(
            Arc::ptr_eq(&original_connection, &current_connection.unwrap()),
            !lost_ack,
            "only transport uncertainty should reconnect"
        );
    }
    let requests = server.received_requests().await.unwrap();
    let callback: ToolResultRequest = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(callback.session_id, "mcp-session");
    assert_eq!(callback.run_id, "mcp-run");
    assert_eq!(callback.turn_chain_id, "mcp-chain");
    assert_eq!(callback.edge_agent_id, "edge-test");
    assert_eq!(callback.request_id, results[0].request_id);
    assert_eq!(callback.tool_result_fields, results[0].tool_result_fields);
    assert_eq!(
        callback.tool_result_fields.as_ref().unwrap()["runtime_environment_advertisement"]["binding"]
            ["executor"]["kind"],
        "mcp"
    );

    let (mut message, record, _) = record_edge_callback(&api, &callback, tool, args).await;
    assert_eq!(
        record.effective_disposition(),
        if uncertain {
            ToolCallDisposition::Unknown
        } else {
            ToolCallDisposition::Executed
        }
    );
    assert_eq!(record.ok, callback.status == "completed");
    assert_eq!(
        record.tool_call_id.as_deref(),
        Some(callback.request_id.as_str())
    );
    // Check the durable journal representation, not just runtime-only fields.
    let record: ToolCallRecord =
        serde_json::from_value(serde_json::to_value(record).unwrap()).unwrap();
    astra_turn_core::tool::result::advisory::project_advisories(&mut message);
    let calls = original_connection
        .call_log
        .read()
        .await
        .iter()
        .cloned()
        .collect();
    (callback, message, record, calls)
}

pub(super) async fn record_edge_callback(
    api: &astra_thin_client::ThinClient,
    callback: &ToolResultRequest,
    tool: String,
    args: Value,
) -> (Value, ToolCallRecord, HeadlessRoundOutcome) {
    // Use the actual serialized HTTP callback for the server-side result row.
    // The cloud ledger supplies tool/args from the original dispatch identity.
    let edge_results = vec![EdgeToolExecResult {
        work_attribution: None,
        execution_completion: None,
        request_id: callback.request_id.clone(),
        tool: tool.clone(),
        args: args.clone(),
        output: callback.output.clone(),
        status: callback.status.clone(),
        duration_ms: callback.duration_ms,
        tool_result_fields: callback.tool_result_fields.clone(),
    }];
    let calls = vec![
        json!({"id": callback.request_id, "type": "function", "function": {
            "name": tool, "arguments": serde_json::to_string(&args).unwrap(),
        }}),
    ];
    let mut messages = Vec::new();
    let mut tool_results = Vec::new();
    let mut records = Vec::new();
    let mut recorder = astra_pipeline::step_recorder::StepRecorder::new(
        "test-user",
        &callback.session_id,
        "test-task",
    );
    recorder.begin_turn(1);
    let outcome = run_agentic_headless_tool_round(HeadlessToolRoundCtx {
        provider_continuation: None,
        anthropic_replay_blocks: None,
        canonical_result_budget: 1024 * 1024,
        round_records_start: 0,
        turn_index: 0,
        session_turn: 1,
        quiet: true,
        api,
        token: "tok",
        current_user_id: None,
        current_session_id: None,
        current_run_id: Some(&callback.run_id),
        current_turn_chain_id: Some(&callback.turn_chain_id),
        durable_dispatch_admission: None,
        delegation_model_admissions: None,
        physical_tool_calls: &calls,
        logical_tool_calls: &calls,
        deferred_activations_by_call_id: &HashMap::new(),
        runtime_control_calls_by_id: &HashMap::new(),
        edge_tool_round: &edge_results,
        assistant_content: "",
        reasoning_content: "",
        reasoning_signature: "",
        messages: &mut messages,
        tool_results: &mut tool_results,
        valid_tool_names: &HashSet::from([tool]),
        deferred_tool_names: &HashSet::new(),
        restricted_tools: &mut HashSet::new(),
        turn_guard: &mut astra_turn_core::turn_guard::TurnGuard::new(),
        step_recorder: &mut recorder,
        idempotency_cache: &mut astra_pipeline::step_protocol::InMemoryIdempotencyCache::new(),
        semantic_dedup: &mut astra_text_utils::semantic_dedup::SemanticDedup::new(0.95),
        call_counts: &mut HashMap::new(),
        max_identical_calls: 2,
        max_tools_per_turn: 15,
        max_consecutive_empty_name: 3,
        tool_call_records: &mut records,
        tool_event_hooks: &astra_runtime::skills::hooks::ToolEventHookRegistry::default(),
        client_skill_execution: None,
        term: &mut NoopHeadlessTerminal,
        mailbox: None,
        permission_context: None,
        progress_emitter: None,
        pre_resolved_results: &[],
        runtime_tool_executor: None,
        turn_start: None,
        llm_round: 0,
        plan_mode_active: false,
    })
    .await;
    assert_eq!(records.len(), 1);
    let record = records.pop().unwrap();
    let message = messages.into_iter().find(|m| m["role"] == "tool").unwrap();
    (message, record, outcome)
}

#[tokio::test]
async fn mcp_native_delegate_executes_through_cli_callback_and_shared_pipeline() {
    let (callback, message, record, calls) = callback_through_pipeline("delegate", false).await;
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].tool, "delegate");
    assert!(calls[0].success);
    assert_eq!(callback.status, "completed");
    assert_eq!(
        callback.tool_result_fields.as_ref().unwrap()["mcp_call_dispatched"],
        true
    );
    assert!(record.ok);
    assert_eq!(record.name, "mcp__result_path__delegate");
    assert!(
        message["content"]
            .as_str()
            .unwrap()
            .contains("mcp-native-delegate-result")
    );
    assert!(
        record
            .result_full
            .as_deref()
            .unwrap()
            .contains("mcp-native-delegate-result")
    );
}

#[tokio::test]
async fn mcp_lost_ack_reconnect_outcomes_preserve_uncertainty_through_callback_and_pipeline() {
    for fail_reconnect in [false, true] {
        let (callback, message, record, _) =
            callback_through_pipeline("apply_then_drop_ack", fail_reconnect).await;
        assert_eq!(callback.status, "failed");
        let fields = callback.tool_result_fields.unwrap();
        assert_eq!(fields["error_kind"], "tool_outcome_unknown");
        assert_eq!(fields["dispatch_certainty"], "unknown");
        assert_eq!(fields["side_effects_maybe"], true);
        assert_eq!(fields["retryable"], false);
        assert_eq!(
            record.error_kind,
            Some(astra_core::ErrorKind::ToolOutcomeUnknown)
        );
        assert!(
            record
                .result_full
                .as_deref()
                .unwrap()
                .contains("unknown outcome")
        );
        assert!(
            record
                .runtime_advisories
                .join("\n")
                .contains("reconcile the provider state or invocation receipt")
        );
        let content = message["content"].as_str().unwrap();
        assert!(content.contains("unknown outcome"), "{content}");
        assert!(
            content.contains("reconcile the provider state or invocation receipt"),
            "{content}"
        );
        assert!(
            content.contains("Before repeating any state-changing effect"),
            "{content}"
        );
        assert!(!content.contains("capability denied"), "{content}");
        assert!(
            !content.contains("retry only with corrected arguments"),
            "{content}"
        );
        assert!(!content.contains("capability-equivalent tool"), "{content}");
    }
}

#[tokio::test]
async fn mcp_acknowledged_rpc_error_preserves_correction_through_callback_and_pipeline() {
    let (callback, message, record, calls) =
        callback_through_pipeline("reject_parameters", false).await;
    assert_eq!(callback.status, "failed");
    let fields = callback.tool_result_fields.unwrap();
    assert_eq!(fields["error_kind"], "tool_invalid_args");
    assert_eq!(fields["dispatch_certainty"], "dispatched");
    assert_eq!(fields["execution_fact"], "failed");
    assert_eq!(fields["side_effects_maybe"], false);
    assert_eq!(fields["retryable"], false);
    assert_eq!(fields["mcp_rpc_error"]["code"], -32602);
    assert!(callback.output.contains("fixture parameter rejection"));
    assert!(callback.output.contains("\"field\":\"message\""));
    assert!(callback.output.contains("operation"));
    assert_eq!(
        record.error_kind,
        Some(astra_core::ErrorKind::ToolInvalidArgs)
    );
    let content = message["content"].as_str().unwrap();
    let fields = serde_json::to_string(&fields).unwrap();
    for observed in [
        fields.as_str(),
        callback.output.as_str(),
        calls[0].error.as_deref().unwrap(),
        content,
    ] {
        for secret in [
            "fake-secret-for-mcp-test",
            "short-fake-secret",
            "fake-prose-secret",
            "fake-partial-secret",
            "473829",
        ] {
            assert!(!observed.contains(secret));
        }
    }
    assert!(content.contains("fixture parameter rejection"), "{content}");
    assert!(!content.contains("unknown outcome"), "{content}");
    assert!(
        !content.contains("Before repeating any state-changing effect"),
        "{content}"
    );
    assert!(
        content.contains("Inspect the source error and tool contract"),
        "{content}"
    );
}

#[tokio::test]
async fn mcp_acknowledged_unknown_outcome_keeps_rpc_error_through_callback_and_pipeline() {
    let (callback, message, record, _) = callback_through_pipeline("reject_unknown", false).await;
    assert_eq!(callback.status, "failed");
    let fields = callback.tool_result_fields.unwrap();
    assert_eq!(fields["dispatch_certainty"], "dispatched");
    assert_eq!(fields["execution_fact"], "unknown");
    assert_eq!(fields["retryable"], false);
    assert_eq!(fields["mcp_rpc_error"]["code"], -32602);
    assert!(
        callback
            .output
            .contains("\"execution_outcome\":\"unknown\"")
    );
    assert_eq!(record.effective_disposition(), ToolCallDisposition::Unknown);
    let content = message["content"].as_str().unwrap();
    assert!(content.contains("fixture outcome uncertain"), "{content}");
    assert!(
        content.contains("reconcile the provider state"),
        "{content}"
    );
    assert!(
        !content.contains("reported invalid request parameters"),
        "{content}"
    );
}

#[tokio::test]
async fn mcp_method_error_does_not_invent_a_missing_resource() {
    let (callback, message, _, _) = callback_through_pipeline("reject_method", false).await;
    assert_eq!(
        callback.tool_result_fields.unwrap()["error_kind"],
        "unknown"
    );
    let content = message["content"].as_str().unwrap();
    assert!(
        content.contains("requires task-based invocation"),
        "{content}"
    );
    assert!(
        !content.contains("could not find the requested resource"),
        "{content}"
    );
    assert!(
        !content.contains("Do NOT retry the identical call"),
        "{content}"
    );
}

#[tokio::test]
async fn mcp_large_error_is_bounded_before_callback() {
    let (callback, message, record, calls) = callback_through_pipeline("reject_large", false).await;
    assert!(serde_json::to_vec(&callback).unwrap().len() < 200_000);
    assert!(calls[0].error.as_deref().unwrap().len() < 200_000);
    assert!(callback.output.contains("error data truncated"));
    assert!(callback.output.contains("list_issues"));
    assert!(callback.output.contains("operation"));
    assert!(callback.output.contains("artifact_file_1469"));
    assert!(!callback.output.contains("473829"));
    assert!(
        message["content"]
            .as_str()
            .unwrap()
            .contains("error data truncated")
    );
    assert_eq!(record.effective_disposition(), ToolCallDisposition::Unknown);
}

#[tokio::test]
async fn mcp_acknowledged_failure_can_have_partial_effects() {
    for tool in ["apply_then_fail", "apply_then_tool_failure"] {
        let (callback, message, record, _) = callback_through_pipeline(tool, false).await;
        let fields = callback.tool_result_fields.as_ref().unwrap();
        assert_eq!(fields["side_effects_maybe"], true);
        assert_eq!(
            record.effective_disposition(),
            ToolCallDisposition::Executed
        );
        assert!(
            message["content"]
                .as_str()
                .unwrap()
                .contains("partial effects")
        );
        if tool == "apply_then_tool_failure" {
            assert_eq!(
                serde_json::from_str::<Value>(&callback.output).unwrap(),
                json!({"error":"fixture failed after applying", "revision":"r42"})
            );
            assert!(!callback.output.contains("partial effects"));
        }
    }
}

#[tokio::test]
async fn mcp_is_error_response_remains_tool_failure_through_callback_and_pipeline() {
    let (callback, message, record, _) = callback_through_pipeline("tool_failure", false).await;
    assert_eq!(callback.status, "failed");
    assert!(callback.output.contains("fixture tool failure"));
    let fields = callback.tool_result_fields.as_ref().unwrap();
    assert_eq!(
        fields["structuredContent"]["message"],
        "useful structured detail"
    );
    assert!(
        !serde_json::to_string(&callback)
            .unwrap()
            .contains("fake-structured-secret")
    );
    assert_ne!(
        record.error_kind,
        Some(astra_core::ErrorKind::ToolOutcomeUnknown)
    );
    let content = message["content"].as_str().unwrap();
    assert!(content.contains("fixture tool failure"), "{content}");
    assert!(content.contains("useful structured detail"), "{content}");
    assert!(!content.contains("unknown outcome"), "{content}");
    assert!(!content.contains("First reconcile"), "{content}");
}

#[tokio::test]
async fn mcp_structured_only_results_reach_the_model() {
    for tool in ["structured_only_failure", "structured_only_success"] {
        let (callback, message, _, _) = callback_through_pipeline(tool, false).await;
        let content = message["content"].as_str().unwrap();
        if tool == "structured_only_failure" {
            assert_eq!(callback.status, "failed");
            assert!(content.contains("list_issues"), "{content}");
            assert!(content.contains("operation"), "{content}");
            assert!(!content.contains("short-secret"), "{content}");
        } else {
            assert_eq!(callback.status, "completed");
            assert!(content.contains("42"), "{content}");
        }
        assert!(!content.contains("completed with no output"), "{content}");
    }
}

#[tokio::test]
async fn mcp_multiple_json_text_blocks_are_redacted_through_callback() {
    let (callback, message, _, _) = callback_through_pipeline("multiple_text_failure", false).await;
    for text in [
        callback.output,
        message["content"].as_str().unwrap().to_string(),
    ] {
        assert!(!text.contains("short-secret"));
        assert!(!text.contains("another-secret"));
        assert!(!text.contains("fake-short-escaped-secret"));
        assert!(!text.contains("fake-nested-array-secret"));
        assert!(!text.contains("large-text-secret"));
        assert!(!text.contains("473829"));
        assert!(text.contains("operation"));
    }
}

#[tokio::test]
async fn mcp_duplicate_json_is_safe_through_callback_model_and_journal() {
    let (callback, message, record, _) =
        callback_through_pipeline("duplicate_json_failure", false).await;
    let callback = serde_json::to_string(&callback).unwrap();
    let model = message["content"].as_str().unwrap();
    let journal = serde_json::to_string(&record).unwrap();
    for text in [&callback, model, &journal] {
        assert!(!text.contains("fake-shadowed-secret"));
    }
    assert!(callback.contains("operation"));
    assert!(model.contains("operation"));
}

#[tokio::test]
async fn mcp_large_structured_result_fits_callback_and_preserves_execution_facts() {
    let (callback, message, _, _) =
        callback_through_pipeline("large_structured_failure", false).await;
    assert!(serde_json::to_vec(&callback).unwrap().len() < 200_000);
    let fields = callback.tool_result_fields.as_ref().unwrap();
    assert_eq!(fields["workspace_effect_settled"], true);
    assert!(fields.get("mcp_protocol_metadata").is_none());
    assert_eq!(fields["structuredContentTruncated"], true);
    assert_eq!(fields["structuredContent"]["field"], "operation");
    assert_eq!(
        fields["structuredContent"]["entries"][1]["artifact_id"],
        "artifact_file_1469"
    );
    let content = message["content"].as_str().unwrap();
    assert!(
        !serde_json::to_string(&callback)
            .unwrap()
            .contains("fake-large-structured-secret")
    );
    assert!(!content.contains("fake-large-structured-secret"));
    assert!(!content.contains("473829"));
    assert!(content.contains("artifact_file_1469"), "{content}");
    assert!(content.contains("list_issues"), "{content}");
    assert!(content.contains("operation"), "{content}");
    assert!(content.contains("structuredContentTruncated"), "{content}");
}
