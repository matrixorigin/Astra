//! Cache configuration, native usage and schema stability on real Server HTTP.
#![cfg(feature = "e2e-hooks")]

use std::ffi::OsString;
use std::path::Path;

use astra_runtime::server::provider_test_support::{
    ProviderGateway, ProviderObservationsFixture, ProviderResponse, ProviderScript,
    bind_server_workspace, loop_state, server_host_builder,
};
use astra_runtime::server::tool_transport::{
    ExecutionBindingSnapshot, ExecutorBinding, WorkspaceBinding,
};
use astra_runtime::turn::agentic_loop::finalization::run_agentic_loop_with_host;
use astra_runtime::turn::agentic_loop::host::AgenticLoopState;
use astra_services::models::{
    PromptCacheCapabilityData, PromptCacheProtocolData, PromptCacheVolatileDeliveryData,
    PromptCacheVolatilePlacementData,
};
use serde_json::{Value, json};

fn schema(name: &str, description: &str) -> Value {
    json!({"type":"function","function":{"name":name,"description":description,"parameters":{"type":"object","properties":{}}}})
}

async fn actual_requests(
    provider: &'static str,
    tools: Vec<Value>,
    workspace: &Path,
    turns: usize,
    usage: Value,
) -> (Vec<Value>, AgenticLoopState) {
    let responses = (0..turns).map(|index| {
        let text = format!("Explanation {index} is complete.");
        if provider == "anthropic" {
            ProviderResponse::Anthropic(json!({"id":format!("response-{index}"),"model":"cache-fixture-model","content":[{"type":"text","text":text}],"stop_reason":"end_turn","usage":usage}))
        } else {
            ProviderResponse::Bedrock(json!({"output":{"message":{"role":"assistant","content":[{"text":text}]}},"stopReason":"end_turn","usage":usage}))
        }
    }).collect();
    let gateway = ProviderGateway::start(vec![ProviderScript::new(
        format!("native {provider} cache responses"),
        move |request| {
            if provider == "anthropic" {
                request.path == "/v1/messages" && request.body["model"] == "cache-fixture-model"
            } else {
                request.path == "/model/cache-fixture-model/converse-stream"
            }
        },
        responses,
    )])
    .await;
    let cache = (provider == "bedrock").then_some(PromptCacheCapabilityData {
        protocol: PromptCacheProtocolData::BedrockCachePoint,
        volatile_placement: PromptCacheVolatilePlacementData::MarkerIsolated,
        volatile_delivery: PromptCacheVolatileDeliveryData::All,
        reuse_scope: None,
    });
    let session = format!("cache-core-{}", uuid::Uuid::new_v4());
    let ledger = ProviderObservationsFixture::default();
    let mut host = server_host_builder(
        &gateway,
        &ledger,
        &session,
        provider,
        "cache-fixture-model",
        cache,
    )
    .with_static_tool_catalog_admissible(true)
    .with_execution_binding_snapshot(ExecutionBindingSnapshot::inferred(
        WorkspaceBinding::server_sandbox(workspace),
        ExecutorBinding::server_local(),
    ))
    .with_edge_tools(tools)
    .build();
    let mut prefix = Vec::new();
    let mut last = None;
    for index in 0..turns {
        let mut state = loop_state(
            &session,
            prefix,
            &format!("Explain user turn {index} without making changes."),
        );
        bind_server_workspace(&mut state, workspace).await;
        state.skills.request_constraints.allowed_tools = Some(
            ["read_file", "glob", "grep", "web_fetch"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        );
        run_agentic_loop_with_host(&mut host, &mut state)
            .await
            .unwrap();
        assert_eq!(
            state.final_text,
            format!("Explanation {index} is complete.")
        );
        assert_eq!(state.llm_rounds_completed, 1);
        prefix = state.messages.clone();
        last = Some(state);
    }
    assert_eq!(ledger.attempt_count(), turns);
    ledger.assert_quiescent();
    gateway.assert_complete();
    let requests = gateway.requests.lock().await;
    assert_eq!(requests.len(), turns);
    (
        requests
            .iter()
            .map(|request| request.body.clone())
            .collect(),
        last.unwrap(),
    )
}

fn native_cache_marker_count(value: &Value) -> usize {
    match value {
        Value::Object(map) => {
            usize::from(map.contains_key("cache_control") || map.contains_key("cachePoint"))
                + map.values().map(native_cache_marker_count).sum::<usize>()
        }
        Value::Array(values) => values.iter().map(native_cache_marker_count).sum(),
        _ => 0,
    }
}

fn cached_prefix(wire: &Value) -> Value {
    let blocks = wire["system"].as_array().unwrap();
    let boundary = blocks
        .iter()
        .rposition(|block| native_cache_marker_count(block) > 0)
        .expect("actual system cache boundary");
    json!(&blocks[..=boundary])
}

#[tokio::test]
#[serial_test::serial(prompt_cache_env)]
async fn runtime_schema_override_and_input_order_preserve_real_wire_contract() {
    let workspace = tempfile::TempDir::new().unwrap();
    let usage = json!({"input_tokens":10,"output_tokens":5});
    let baseline = vec![
        schema("read_file", "Read a file"),
        schema("glob", "Find files"),
        schema("grep", "Search files"),
    ];
    let reversed: Vec<_> = baseline.iter().rev().cloned().collect();
    let (a, _) = actual_requests(
        "anthropic",
        baseline.clone(),
        workspace.path(),
        1,
        usage.clone(),
    )
    .await;
    let (b, _) = actual_requests("anthropic", reversed, workspace.path(), 1, usage.clone()).await;
    for wire in [&a[0], &b[0]] {
        let tools = wire["tools"].as_array().unwrap();
        for name in ["read_file", "glob", "grep"] {
            assert_eq!(
                tools.iter().filter(|tool| tool["name"] == name).count(),
                1,
                "actual native declaration {name}"
            );
        }
    }
    assert_eq!(a[0]["tools"], b[0]["tools"]);
    assert_eq!(
        cached_prefix(&a[0]),
        cached_prefix(&b[0]),
        "independent actual sessions retain the complete stable prefix"
    );
    let (builtin, _) =
        actual_requests("anthropic", Vec::new(), workspace.path(), 1, usage.clone()).await;
    let server_read = builtin[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "read_file")
        .expect("actual server workspace read_file baseline");
    let (changed, _) = actual_requests(
        "anthropic",
        vec![schema("read_file", "Runtime provider read schema")],
        workspace.path(),
        1,
        usage,
    )
    .await;
    let matches: Vec<_> = changed[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| tool["name"] == "read_file")
        .collect();
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0]["description"], "Runtime provider read schema");
    assert_ne!(server_read["description"], matches[0]["description"]);
}

struct CacheDisableGuard(Option<OsString>);

impl CacheDisableGuard {
    fn set(value: &str) -> Self {
        let previous = std::env::var_os("ASTRA_TEST_PROMPT_CACHE_DISABLED");
        // Every cache test in this process joins the same serial group; all
        // provider work is awaited before restoring the caller's environment.
        unsafe {
            std::env::set_var("ASTRA_TEST_PROMPT_CACHE_DISABLED", value);
        }
        Self(previous)
    }
}

impl Drop for CacheDisableGuard {
    fn drop(&mut self) {
        unsafe {
            match &self.0 {
                Some(value) => std::env::set_var("ASTRA_TEST_PROMPT_CACHE_DISABLED", value),
                None => std::env::remove_var("ASTRA_TEST_PROMPT_CACHE_DISABLED"),
            }
        }
    }
}

#[tokio::test]
#[serial_test::serial(prompt_cache_env)]
async fn cache_disabled_suppresses_native_annotations_across_user_turns() {
    let workspace = tempfile::TempDir::new().unwrap();
    for flag in ["1", "true"] {
        let _guard = CacheDisableGuard::set(flag);
        for provider in ["anthropic", "bedrock"] {
            let usage = if provider == "anthropic" {
                json!({"input_tokens":10,"output_tokens":5})
            } else {
                json!({"inputTokens":10,"outputTokens":5,"totalTokens":15})
            };
            let (requests, _) =
                actual_requests(provider, Vec::new(), workspace.path(), 2, usage).await;
            assert_eq!(requests.len(), 2);
            for request in requests {
                assert_eq!(
                    native_cache_marker_count(&request),
                    0,
                    "{provider}/{flag}: no Astra annotations"
                );
            }
        }
    }
}

#[tokio::test]
#[serial_test::serial(prompt_cache_env)]
async fn native_cache_usage_is_settled_as_disjoint_buckets() {
    let workspace = tempfile::TempDir::new().unwrap();
    for provider in ["anthropic", "bedrock"] {
        let usage = if provider == "anthropic" {
            json!({"input_tokens":100,"output_tokens":20,"cache_read_input_tokens":88,"cache_creation_input_tokens":12})
        } else {
            json!({"inputTokens":100,"outputTokens":20,"cacheReadInputTokens":88,"cacheWriteInputTokens":12})
        };
        let (_, state) = actual_requests(provider, Vec::new(), workspace.path(), 1, usage).await;
        assert_eq!(
            (
                state.total_prompt,
                state.total_completion,
                state.total_cache_read,
                state.total_cache_creation
            ),
            (100, 20, 88, 12),
            "{provider}: actual usage buckets"
        );
    }
}

/// Exercise the live tool ledger, HTTP transport, provider wire and next
/// ordinary request. Merely comparing prompt templates misses both leakage
/// into durable history and an unusable deferred tool.
#[tokio::test]
async fn memory_organization_reuses_its_bounded_view_then_returns_to_the_chat_prefix() {
    use astra_prompts::memory_types::ORGANIZE_MEMORY_REQUEST;
    use astra_runtime::turn::cloud::memoria_compact::HttpMemoriaPort;
    use astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_MEMORY_ORGANIZATION;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let session = format!("memory-cache-{}", uuid::Uuid::new_v4());
    let reads = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = Arc::new(
        HttpMemoriaPort::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "fixture".into(),
        )
        .with_owner_user_id("provider-fixture-user"),
    );
    let index = {
        let reads = reads.clone();
        let session = session.clone();
        type Query = axum::extract::Query<std::collections::HashMap<String, String>>;
        move |axum::extract::Query(q): Query| async move {
            assert_eq!(q["session_id"], session);
            if reads.fetch_add(1, Ordering::Relaxed) != 0 {
                return Err((
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "private backend detail",
                ));
            }
            Ok(axum::Json(json!({"items":[{
                "memory_id":"known", "user_id":"provider-fixture-user", "session_id": session,
                "memory_type":"semantic", "content":"Only in the session index"
            }],"next_cursor":null})))
        }
    };
    let store = {
        let writes = writes.clone();
        move |axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(body["subject_id"], "project:Juniper");
            writes.fetch_add(1, Ordering::Relaxed);
            axum::Json(json!({"memory_id":"saved-fixture"}))
        }
    };
    let db = axum::Router::new()
        .route("/v1/memories", axum::routing::get(index).post(store))
        .route(
            "/v1/memories/retrieve",
            axum::routing::post(|| async { axum::Json(json!([])) }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, db).await.unwrap() });

    let response = |message: Value| {
        ProviderResponse::OpenAi(json!({
            "choices":[{"index":0, "finish_reason": if message["tool_calls"].is_array() {"tool_calls"} else {"stop"}, "message":message}],
            "usage":{"prompt_tokens":33, "completion_tokens":10, "total_tokens":43}
        }))
    };
    let tool = |name: &str, args: Value| {
        response(json!({"role":"assistant","tool_calls":[{
            "id":name,"type":"function","function":{"name":"memory","arguments":args.to_string()}
        }]}))
    };
    let answer = |text: &str| response(json!({"role":"assistant","content":text}));
    let gateway = ProviderGateway::start(vec![ProviderScript::new(
        "chat, organize, continue",
        |r| r.body["model"] == "cache-fixture-model",
        vec![
            answer("Agreed."),
            tool(
                "read-topic",
                json!({"action":"recall","query":"Juniper migration"}),
            ),
            tool(
                "store-decision",
                json!({"action":"remember","project":"Juniper","memory_type":"semantic",
                "content":"Juniper uses phased migration to limit downtime."}),
            ),
            answer("Saved one decision."),
            answer("Continuing."),
        ],
    )])
    .await;
    let ledger = ProviderObservationsFixture::default();
    let workspace = tempfile::tempdir().unwrap();
    let mut history = vec![
        astra_turn_core::cloud::history_summary::history_summary_message(
            "Earlier rationale for phased migration.".into(),
        ),
        json!({"role":"user","content":"Consider these alternatives."}),
        json!({"role":"assistant","content":format!("{} ordinary-only-tail", "o".repeat(24_000))}),
    ];
    for (text, outage) in [
        ("We decided on phased migration for Juniper.", false),
        (ORGANIZE_MEMORY_REQUEST, false),
        (ORGANIZE_MEMORY_REQUEST, true),
        ("Continue.", false),
    ] {
        let organizing = text == ORGANIZE_MEMORY_REQUEST;
        let mut host = server_host_builder(
            &gateway,
            &ledger,
            &session,
            "openai",
            "cache-fixture-model",
            None,
        )
        .with_static_tool_catalog_admissible(true)
        .with_memoria_client(Some(port.clone()))
        .with_edge_profile(if organizing {
            serde_json::Map::from_iter([(EDGE_PROFILE_KEY_MEMORY_ORGANIZATION.into(), json!(true))])
        } else {
            Default::default()
        })
        .with_execution_binding_snapshot(ExecutionBindingSnapshot::inferred(
            WorkspaceBinding::server_sandbox(workspace.path()),
            ExecutorBinding::server_local(),
        ))
        .build();
        let mut state = loop_state(&session, history.clone(), text);
        let run = state.current_run_id.as_deref().unwrap();
        astra_turn_types::mark_run_user_input(state.messages.last_mut().unwrap(), run, true);
        bind_server_workspace(&mut state, workspace.path()).await;
        let exec = Arc::into_inner(state.runtime_tool_executor.take().unwrap()).unwrap();
        state.runtime_tool_executor = Some(Arc::new(exec.with_memoria_port(port.clone())));
        if organizing {
            state.skills.request_constraints.allowed_tools = Some(["memory".into()].into());
            state.skills.request_constraints.allowed_skills = Some(Default::default());
        }
        let result = run_agentic_loop_with_host(&mut host, &mut state).await;
        assert!(state.messages.starts_with(&history));
        if outage {
            let Err(error) = result else {
                panic!("failed list must stop organization before model dispatch")
            };
            assert_eq!(error.kind, astra_core::ErrorKind::ToolUnavailable);
            assert!(!error.to_string().contains("private backend detail"));
            continue;
        }
        result.unwrap();
        assert!(
            !state
                .messages
                .iter()
                .any(|message| message.to_string().contains("Only in the session index"))
        );
        history = state.messages;
    }
    server.abort();
    ledger.assert_quiescent();
    gateway.assert_complete();
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    assert_eq!(writes.load(Ordering::Relaxed), 1);
    let requests = gateway.requests.lock().await;
    assert_eq!(requests.len(), 5);
    let first = &requests[0].body;
    let last = &requests[4].body;
    assert_eq!(first["tools"], last["tools"]);
    let through = |body: &Value, marker: &str| {
        let messages = body["messages"].as_array().unwrap();
        messages
            .iter()
            .position(|message| message.to_string().contains(marker))
            .unwrap()
    };
    let chat_end = through(first, "ordinary-only-tail");
    assert!(
        last["messages"]
            .as_array()
            .unwrap()
            .starts_with(&first["messages"].as_array().unwrap()[..=chat_end]),
        "normal chat must reuse its stable prefix and original history"
    );
    assert!(last["messages"].to_string().contains("ordinary-only-tail"));
    assert!(
        !last["messages"]
            .to_string()
            .contains("Only in the session index")
    );
    let command = &requests[1].body;
    assert_eq!(command["tools"].as_array().unwrap().len(), 1);
    assert_eq!(command["tools"][0]["function"]["name"], "memory");
    let actions = &command["tools"][0]["function"]["parameters"]["properties"]["action"]["enum"];
    assert!(!actions.to_string().contains("forget"));
    for request in &requests[1..4] {
        let wire = &request.body;
        assert_eq!(wire["tools"], command["tools"]);
        let messages = wire["messages"].as_array().unwrap();
        let end = through(command, "Only in the session index");
        assert!(
            messages.starts_with(&command["messages"].as_array().unwrap()[..=end]),
            "organization evidence must stay stable across tool rounds"
        );
        let prompt = wire["messages"].to_string();
        assert!(prompt.contains("Earlier rationale"));
        assert!(prompt.contains("We decided on phased migration"));
        assert!(prompt.contains("Only in the session index"));
        assert!(!prompt.contains("ordinary-only-tail"));
    }
    let lookup = requests[2].body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool")
        .unwrap();
    assert_eq!(
        lookup["content"], "[]",
        "a completed lookup with zero matches needs no retry advice"
    );
    assert!(
        requests[3].body["messages"]
            .to_string()
            .contains("saved-fixture")
    );
}
