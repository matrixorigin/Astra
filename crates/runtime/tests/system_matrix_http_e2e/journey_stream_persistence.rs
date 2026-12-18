//! Phase B: `/chat/stream` (server-driven loop) persistence — verify session,
//! core events (`user_query`, `llm_response`), context trace events, and run
//! status in DB after web-agent mode chat.
//!
//! ## Architecture note
//!
//! The `/chat/stream` path uses the Server-owned agentic loop. Canonical append
//! and atomic terminal settlement persist user/assistant transcript items,
//! accepted trace events, run status, and usage under the execution owner fence.
//! Context trace events retain their existing publication owner.
//!
//! These tests verify that infrastructure.

use super::harness::{ProviderResponse, ProviderScript};
use axum::http::StatusCode;
use axum::{body::Body, http::Request};
use futures_util::StreamExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row;
use tower::util::ServiceExt;
use uuid::Uuid;

use super::harness::{
    E2E_PASSWORD, bootstrap, call_id_for, cleanup_session_data, delete_json, get_json,
    parse_sse_events, post_json, seeded_model_selection, sse_first_data_json_with_type,
    try_claim_interrupted_matrix_e2e_fixture,
};

/// Compare the durable receipt with actual model input and the bounded SSE projection.
async fn captured_tool_receipt(
    ctx: &super::harness::MatrixE2eCtx,
    events: &[Value],
    user_message: &str,
    tool: &str,
    call_id: &str,
    journaled: bool,
) -> Value {
    let requests = ctx.native_provider_requests().await;
    let model = format!("mock-{}", ctx.suffix);
    let outputs: Vec<_> = requests
        .iter()
        .filter(|request| request.body["model"] == model)
        .filter_map(|request| request.body["messages"].as_array())
        .filter(|messages| {
            messages
                .iter()
                .any(|message| message["role"] == "user" && message["content"] == user_message)
        })
        .flat_map(|messages| messages.iter())
        .filter(|message| message["role"] == "tool" && message["tool_call_id"] == call_id)
        .map(|message| {
            message["content"]
                .as_str()
                .expect("canonical tool receipt must be text")
        })
        .collect();
    let model_output = outputs
        .first()
        .expect("receipt must reach a real parent model request");
    assert!(
        outputs.iter().all(|candidate| candidate == model_output),
        "receipt changed between requests"
    );
    let wire_calls: Vec<_> = requests
        .iter()
        .filter_map(|request| request.body["messages"].as_array())
        .flatten()
        .filter_map(|message| message["tool_calls"].as_array())
        .flatten()
        .filter(|call| call["id"] == call_id)
        .collect();
    let wire_call = wire_calls
        .first()
        .expect("provider received its original invocation linkage");
    let wire_args: Value =
        serde_json::from_str(wire_call["function"]["arguments"].as_str().unwrap()).unwrap();
    let (logical_name, logical_args) = if wire_call["function"]["name"] == "invoke_tool" {
        (wire_args["name"].as_str().unwrap(), &wire_args["arguments"])
    } else {
        (wire_call["function"]["name"].as_str().unwrap(), &wire_args)
    };
    let canonical_id = call_id_for(events, logical_name, |args| args == logical_args);
    assert_ne!(canonical_id, call_id);
    let terminals: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "tool_call_end" && event["call_id"] == canonical_id)
        .collect();
    assert_eq!(terminals.len(), 1, "one terminal per invocation");
    let terminal = terminals[0];
    let root = events
        .iter()
        .find(|event| event["type"] == "session_info")
        .unwrap();
    assert_eq!(terminal["run_id"], root["run_id"]);
    assert_eq!(terminal["tool"], tool);
    assert_eq!(terminal["success"], true);
    assert!(serde_json::to_vec(terminal).unwrap().len() <= 64 * 1024);
    let output = if journaled {
        let chains: Vec<String> = sqlx::query_scalar(
            "SELECT turn_chain_id FROM tool_invocation_ledger
         WHERE user_id = ? AND session_id = ? AND run_id = ? AND invocation_id = ?",
        )
        .bind(&ctx.user_id)
        .bind(&ctx.session_id)
        .bind(root["run_id"].as_str().unwrap())
        .bind(&canonical_id)
        .fetch_all(&ctx.pool)
        .await
        .unwrap();
        assert_eq!(chains.len(), 1, "one authoritative invocation identity");
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            &ctx.user_id,
            &ctx.session_id,
            root["run_id"].as_str().unwrap(),
            &chains[0],
            &canonical_id,
        )
        .unwrap();
        let record = astra_services::tool_invocation_ledger::DatabaseToolInvocationLedger::new(
            ctx.shared_pool.clone(),
        )
        .get(&identity)
        .await
        .unwrap()
        .expect("durable receipt");
        let outcome = record.outcome.expect("terminal receipt");
        assert!(matches!(
            outcome,
            astra_turn_types::ToolInvocationTerminalOutcome::Succeeded { .. }
        ));
        outcome.result().output.clone()
    } else {
        (*model_output).to_string()
    };
    let receipt: Value = serde_json::from_str(&output).expect("receipt JSON");
    let encoded = serde_json::to_vec(&Value::String(output.clone())).unwrap();
    let digest = format!("{:x}", Sha256::digest(&encoded));
    let model_receipt: Value = serde_json::from_str(model_output).unwrap();
    if journaled {
        for key in [
            "status",
            "work_id",
            "branch_id",
            "graph_revision",
            "next_action",
        ] {
            assert_eq!(
                model_receipt[key], receipt[key],
                "model lifecycle field {key}"
            );
        }
        assert_eq!(
            model_receipt["task_board_update"]["work_id"],
            receipt["task_board_update"]["work_id"]
        );
        assert_eq!(
            model_receipt["task_board_update"]["tasks"]
                .as_array()
                .unwrap()
                .len(),
            receipt["task_board_update"]["tasks"]
                .as_array()
                .unwrap()
                .len()
        );
        for (model_task, task) in model_receipt["task_board_update"]["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .zip(receipt["task_board_update"]["tasks"].as_array().unwrap())
        {
            for key in [
                "item_id",
                "item_revision",
                "execution_status",
                "delivery_status",
            ] {
                assert_eq!(model_task[key], task[key], "model board field {key}");
            }
        }
    } else {
        assert_eq!(*model_output, output);
    }
    if terminal["result"].is_string() {
        assert_eq!(terminal["result"], output);
    } else {
        let summary = &terminal["result"];
        if let Some(observation) = receipt.get("work_unit_observation") {
            assert_eq!(summary["type"], "astra.external_tool_lifecycle_summary.v1");
            assert_eq!(summary["work_unit_observation"], *observation);
            for key in ["status", "group_id", "target_count", "transcript_location"] {
                assert_eq!(summary[key], receipt[key], "projected control fact {key}");
            }
        } else {
            assert_eq!(summary["type"], "astra.external_tool_result_summary.v1");
        }
        assert_eq!(summary["truncated"], true);
        assert_eq!(terminal["result_truncated"], true);
        assert_eq!(summary["original_bytes"], encoded.len());
        assert_eq!(terminal["result_bytes"], summary["original_bytes"]);
        assert_eq!(summary["content_sha256"], digest);
        assert_eq!(terminal["result_sha256"], digest);
        assert_eq!(terminal["result_integrity"]["content_sha256"], digest);
        assert_eq!(terminal["result_integrity"]["sha256_encoding"], "json");
    }
    receipt
}

/// Collect the FULL SSE stream body (up to deadline), not just until session_info.
/// Returns (status, body_text).
pub(super) async fn collect_full_sse_stream(
    app: &axum::Router,
    req: Request<Body>,
    timeout_secs: u64,
) -> (StatusCode, String) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
    let resp = tokio::time::timeout_at(deadline, app.clone().oneshot(req))
        .await
        .unwrap_or_else(|_| panic!("SSE request did not return headers within {timeout_secs}s"))
        .expect("oneshot");
    let status = resp.status();
    let mut stream = resp.into_body().into_data_stream();
    let mut acc = Vec::new();
    loop {
        match tokio::time::timeout_at(deadline, stream.next()).await {
            Ok(Some(chunk)) => {
                let chunk = chunk.expect("body chunk");
                acc.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(_) => {
                let events = parse_sse_events(&String::from_utf8_lossy(&acc));
                let recent = events
                    .iter()
                    .rev()
                    .take(8)
                    .map(|event| (event["type"].as_str(), event["status"].as_str()))
                    .collect::<Vec<_>>();
                panic!(
                    "SSE stream did not terminate within {timeout_secs}s; collected {} bytes; recent event type/status (newest first): {recent:?}",
                    acc.len()
                );
            }
        }
    }
    (status, String::from_utf8_lossy(&acc).into_owned())
}

/// Stream a chat, wait for the full stream to end, return (status, raw_body).
async fn stream_chat_full(app: &axum::Router, auth: &str, payload: Value) -> (StatusCode, String) {
    stream_chat_full_with_timeout(app, auth, payload, 30).await
}

async fn stream_chat_full_with_timeout(
    app: &axum::Router,
    auth: &str,
    payload: Value,
    timeout_secs: u64,
) -> (StatusCode, String) {
    let test_secret = std::env::var("ASTRA_TEST_E2E_SECRET").expect("bridge test secret");
    let req = Request::builder()
        .method("POST")
        .uri("/chat/stream")
        .header("authorization", auth)
        .header("content-type", "application/json")
        .header("x-astra-e2e-test-secret", &test_secret)
        .body(Body::from(payload.to_string()))
        .expect("stream request");
    collect_full_sse_stream(app, req, timeout_secs).await
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "SSE request did not return headers within 5s")]
async fn sse_deadline_covers_pending_request_headers() {
    let app = axum::Router::new().route("/", axum::routing::get(std::future::pending::<String>));
    collect_full_sse_stream(&app, Request::new(Body::empty()), 5).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "SSE stream did not terminate within 5s")]
async fn sse_deadline_is_shared_by_headers_and_body() {
    let app = axum::Router::new().route(
        "/",
        axum::routing::get(|| async {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            Body::from_stream(futures_util::stream::once(async {
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                Ok::<_, std::convert::Infallible>("data: {\"type\":\"done\"}\n\n")
            }))
        }),
    );
    collect_full_sse_stream(&app, Request::new(Body::empty()), 5).await;
}

#[tokio::test(start_paused = true)]
async fn sse_deadline_accepts_a_complete_stream() {
    let expected = "data: {\"type\":\"done\"}\n\n";
    let app = axum::Router::new().route("/", axum::routing::get(move || async move { expected }));
    let (status, body) = collect_full_sse_stream(&app, Request::new(Body::empty()), 5).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, expected);
}

fn delegation_assessment(body: &Value) -> Option<Value> {
    body["messages"].as_array()?.iter().find_map(|message| {
        let input: Value = serde_json::from_str(message["content"].as_str()?).ok()?;
        (input["user_text"].is_string()
            && input["candidates"].is_array()
            && input["slots"].is_array())
        .then_some(input)
    })
}

// A dropped observer must never strand a gated provider fixture.
struct ReleaseProviderGatesOnDrop(Vec<std::sync::Arc<tokio::sync::Notify>>);
impl Drop for ReleaseProviderGatesOnDrop {
    fn drop(&mut self) {
        for gate in &self.0 {
            gate.notify_one();
        }
    }
}

fn gated_native_delta(
    delta: Value,
    finish: &str,
    gate: std::sync::Arc<tokio::sync::Notify>,
) -> ProviderResponse {
    ProviderResponse::Stream {
        content_type: "text/event-stream",
        chunks: vec![
            format!(
                "data: {}\n\n",
                json!({"choices":[{"index":0,"delta":delta}]})
            )
            .into_bytes(),
            format!(
                "data: {}\n\n",
                json!({"choices":[{"index":0,"delta":{},"finish_reason":finish}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}})
            )
            .into_bytes(),
            b"data: [DONE]\n\n".to_vec(),
        ],
        release_before_chunk: Some((0, gate)),
    }
}

fn native_text_response(text: &str) -> ProviderResponse {
    ProviderResponse::OpenAi(
        json!({"choices":[{"index":0,"message":{"role":"assistant","content":text},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}}),
    )
}

fn native_tool_response(call: Value) -> ProviderResponse {
    ProviderResponse::OpenAi(
        json!({"choices":[{"index":0,"message":{"role":"assistant","content":"","tool_calls":[call]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}}),
    )
}

fn native_search_response(id: &str, names: &[&str]) -> ProviderResponse {
    native_tool_response(provider_tool_call(
        id,
        "tool_search",
        json!({"names": names}),
    ))
}

fn native_invoke_response(id: &str, tool: &str, arguments: Value) -> ProviderResponse {
    native_tool_response(provider_tool_call(
        id,
        "invoke_tool",
        json!({"name":tool,"arguments":arguments}),
    ))
}

fn native_child_script(
    model: String,
    root_message: &'static str,
    task: &'static str,
    response: ProviderResponse,
) -> ProviderScript {
    ProviderScript::new(
        format!("exact delegated task: {task}"),
        move |request| {
            request.path == "/v1/chat/completions"
                && request.body["model"] == model
                && request.body["stream"] == true
                && delegation_assessment(&request.body).is_none()
                && request.body["messages"].as_array().is_some_and(|messages| {
                    messages
                        .iter()
                        .any(|message| message["role"] == "user" && message["content"] == task)
                })
                && !request.body["messages"].as_array().is_some_and(|messages| {
                    messages.iter().any(|message| {
                        message["role"] == "user" && message["content"] == root_message
                    })
                })
        },
        vec![response],
    )
}

async fn assert_native_delegation_without_auxiliary_selector(
    ctx: &super::harness::MatrixE2eCtx,
    requests_per_child: usize,
    user_text: &str,
    slots: &[(&str, &str)],
) {
    let requests = ctx.native_provider_requests().await;
    assert_eq!(
        requests
            .iter()
            .filter(|request| delegation_assessment(&request.body).is_some())
            .count(),
        0,
        "ordinary delegation must not make an auxiliary selector request"
    );
    let request = requests
        .iter()
        .rfind(|request| {
            request.body["messages"].as_array().is_some_and(|messages| {
                messages
                    .iter()
                    .any(|message| message["role"] == "user" && message["content"] == user_text)
            })
        })
        .expect("parent must reach the provider");
    assert_eq!(request.body["model"], format!("mock-{}", ctx.suffix));
    assert_eq!(request.body["stream"], true);
    let mut actual = Vec::new();
    for call in request.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "assistant")
        .filter_map(|message| message["tool_calls"].as_array())
        .flatten()
    {
        let name = call["function"]["name"].as_str().unwrap();
        let args: Value =
            serde_json::from_str(call["function"]["arguments"].as_str().unwrap()).unwrap();
        let (name, args) = if name == "invoke_tool" {
            (args["name"].as_str().unwrap(), &args["arguments"])
        } else {
            (name, &args)
        };
        match (name, args["action"].as_str()) {
            ("agent", Some("spawn")) => actual.push(args.clone()),
            ("agent_fanout", Some("start")) => {
                actual.extend(args["slots"].as_array().unwrap().iter().cloned())
            }
            _ => {}
        }
    }
    assert_eq!(actual.len(), slots.len());
    for (index, (description, prompt)) in slots.iter().enumerate() {
        assert_eq!(actual[index]["description"], *description);
        assert_eq!(actual[index]["prompt"], *prompt);
        assert_eq!(
            requests
                .iter()
                .filter(
                    |request| request.body["model"] == format!("mock-{}", ctx.suffix)
                        && request.body["stream"] == true
                        && delegation_assessment(&request.body).is_none()
                        && request.body["messages"]
                            .as_array()
                            .is_some_and(|messages| messages
                                .iter()
                                .any(|message| message["role"] == "user"
                                    && message["content"] == *prompt))
                )
                .count(),
            requests_per_child,
            "each declared slot must issue only its bounded provider attempts with its complete task"
        );
    }
}

fn provider_tool_call(id: &str, name: &str, args: Value) -> Value {
    json!({
        "id": id,
        "type": "function",
        "function": {
            "name": name,
            "arguments": args.to_string()
        }
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OnlineFanoutTerminal {
    Completed,
    Failed,
    EmptyCompletion,
}

impl OnlineFanoutTerminal {
    fn child_event_type(self) -> &'static str {
        match self {
            Self::Completed => "agent_completed",
            Self::Failed | Self::EmptyCompletion => "agent_failed",
        }
    }

    fn child_run_status(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed | Self::EmptyCompletion => "failed",
        }
    }
}

#[derive(Clone, Debug)]
struct ConcurrentFanoutCase {
    name: String,
    auth: String,
    user_id: String,
    session_id: String,
    terminal: OnlineFanoutTerminal,
    final_reply: String,
    child_provenance: String,
}

#[derive(Debug)]
struct FanoutStreamEvidence {
    root_run_id: String,
    child_run_ids: Vec<String>,
}

fn concurrent_fanout_scripts(
    ctx: &super::harness::MatrixE2eCtx,
    case: &ConcurrentFanoutCase,
    shared_group_id: &str,
) -> Vec<ProviderScript> {
    let message = format!("Run the isolated fanout scenario {}.", case.name);
    let root_message = message.clone();
    let root_model = format!("mock-{}", ctx.suffix);
    let child_model = root_model.clone();
    let child_anchor = format!("{}: Return the", case.name);
    let call_id = format!("{}-fanout-start", case.name);
    let responses = vec![
        native_search_response(
            &format!("{}-tool-search", case.name),
            &["agent_fanout", "agent"],
        ),
        native_invoke_response(
            &call_id,
            "agent_fanout",
            json!({
                "action": "start",
                // Intentional collision: a fanout group is scoped
                // by owner + session + parent, never by this label.
                "group_id": shared_group_id,
                "title": "Concurrent isolation gate",
                "target_count": 2,
                "slots": [
                    {
                        "id": "first",
                        "description": "First isolated child",
                        "prompt": format!("{}: Return the first independent finding.",case.name)
                    },
                    {
                        "id": "second",
                        "description": "Second isolated child",
                        "prompt": format!("{}: Return the second independent finding.",case.name)
                    }
                ],
                "defaults": {"agent_type": "general-purpose"}
            }),
        ),
        native_invoke_response(
            "isolated-fanout-wait",
            "agent",
            json!({"action": "wait", "timeout_ms": 10000}),
        ),
        native_invoke_response(
            &format!("{}-fanout-results", case.name),
            "agent_fanout",
            json!({"action": "get_results", "group_id": shared_group_id}),
        ),
        native_text_response(&case.final_reply),
    ];
    let child_response = || match case.terminal {
        OnlineFanoutTerminal::Completed => native_text_response(&case.child_provenance),
        OnlineFanoutTerminal::EmptyCompletion => native_text_response(""),
        OnlineFanoutTerminal::Failed => ProviderResponse::Json {
            status: StatusCode::BAD_REQUEST,
            body: json!({"error":{"message":case.child_provenance}}),
        },
    };
    vec![
        ProviderScript::new(
            format!("{} exact root", case.name),
            move |request| {
                request.path == "/v1/chat/completions"
                    && request.body["model"] == root_model
                    && request.body["stream"] == true
                    && delegation_assessment(&request.body).is_none()
                    && request.body["messages"].as_array().is_some_and(|messages| {
                        messages
                            .iter()
                            .any(|m| m["role"] == "user" && m["content"] == root_message)
                    })
            },
            responses,
        ),
        ProviderScript::new(
            format!("{} exact children", case.name),
            move |request| {
                request.path == "/v1/chat/completions"
                    && request.body["model"] == child_model
                    && request.body["stream"] == true
                    && delegation_assessment(&request.body).is_none()
                    && request.body["messages"].as_array().is_some_and(|messages| {
                        messages.iter().any(|m| {
                            m["content"]
                                .as_str()
                                .is_some_and(|text| text.contains(&child_anchor))
                        })
                    })
                    && !request.body["messages"].as_array().is_some_and(|messages| {
                        messages
                            .iter()
                            .any(|m| m["role"] == "user" && m["content"] == message)
                    })
            },
            (0..if case.terminal == OnlineFanoutTerminal::EmptyCompletion {
                4
            } else {
                2
            })
                .map(|_| child_response())
                .collect(),
        ),
    ]
}

fn concurrent_fanout_payload(
    ctx: &super::harness::MatrixE2eCtx,
    case: &ConcurrentFanoutCase,
) -> Value {
    json!({"message":format!("Run the isolated fanout scenario {}.",case.name),"session_id":case.session_id,"model_selection":seeded_model_selection(ctx),"execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"}})
}

async fn captured_synthesis_children(
    ctx: &super::harness::MatrixE2eCtx,
    root_run_id: &str,
    prompt: &str,
    final_reply: &str,
    events: &[Value],
) -> Vec<Value> {
    let rounds = events
        .iter()
        .find(|event| event["type"] == "turn_complete")
        .and_then(|event| event["llm_rounds"].as_u64())
        .expect("accepted provider rounds");
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "text_delta" && event["content"] == final_reply)
    );
    let requests = ctx.native_provider_requests().await;
    let primary: Vec<_> = requests
        .iter()
        .filter(|request| {
            request.path == "/v1/chat/completions"
                && request.body["stream"] == true
                && request.body["model"] == format!("mock-{}", ctx.suffix)
                && request.body["messages"].as_array().is_some_and(|messages| {
                    messages
                        .iter()
                        .any(|message| message["role"] == "user" && message["content"] == prompt)
                })
        })
        .collect();
    assert_eq!(primary.len() as u64, rounds);
    let final_request = primary.last().expect("actual final provider request");
    let mut children = Vec::new();
    for message in final_request.body["messages"].as_array().unwrap() {
        let Some(content) = message["content"].as_str() else {
            continue;
        };
        let content = content
            .strip_prefix("<astra-runtime-context>\n")
            .and_then(|content| content.strip_suffix("\n</astra-runtime-context>"))
            .unwrap_or(content);
        let Some(payload) = content
            .strip_prefix("<runtime-required-context>\n")
            .and_then(|content| content.strip_suffix("\n</runtime-required-context>"))
            .and_then(|content| serde_json::from_str::<Value>(content).ok())
        else {
            continue;
        };
        if payload["context"]["schema"] != "direct_child_completion.v1" {
            continue;
        }
        assert_eq!(payload["kind"], "background_task_notification");
        let payload = &payload["context"];
        assert_eq!(payload["parent_run_id"], root_run_id);
        children.extend(payload["children"].as_array().unwrap().iter().cloned());
    }
    assert!(
        !children.is_empty(),
        "actual final request must carry direct-child completion: {}",
        final_request.body["messages"]
    );
    for child in &children {
        let result = child["result"]
            .as_str()
            .expect("authoritative child payload");
        assert_eq!(child["result_truncated"], false);
        assert_eq!(child["result_bytes"], result.len());
    }
    children
}

async fn assert_concurrent_fanout_stream(
    ctx: &super::harness::MatrixE2eCtx,
    case: &ConcurrentFanoutCase,
    shared_group_id: &str,
    all_child_provenances: &[String],
    raw_sse: &str,
) -> FanoutStreamEvidence {
    let events = parse_sse_events(raw_sse);
    let root_run_id = events
        .iter()
        .find(|event| event["type"].as_str() == Some("session_info"))
        .and_then(|event| event["run_id"].as_str())
        .unwrap_or_else(|| panic!("{}: missing root run id: {raw_sse}", case.name))
        .to_string();
    let terminal_positions = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"].as_str() == Some(case.terminal.child_event_type())
                || event["event_type"].as_str() == Some(case.terminal.child_event_type())
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    assert_eq!(
        terminal_positions.len(),
        2,
        "{}: every declared slot must emit exactly one child terminal: {raw_sse}",
        case.name
    );
    let final_positions = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"].as_str() == Some("text_delta")
                && event["content"].as_str() == Some(case.final_reply.as_str())
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    assert_eq!(
        final_positions.len(),
        1,
        "{}: the parent must synthesize exactly once: {raw_sse}",
        case.name
    );
    assert!(
        terminal_positions
            .iter()
            .all(|position| *position < final_positions[0]),
        "{}: parent synthesis preceded a child terminal: {raw_sse}",
        case.name
    );
    let terminal_events = events
        .iter()
        .filter(|event| event["type"].as_str() == Some("turn_complete"))
        .collect::<Vec<_>>();
    assert_eq!(
        terminal_events.len(),
        1,
        "{}: one user turn must expose one terminal boundary",
        case.name
    );
    let root_terminal = events.iter().find(|event| {
        event["type"] == "run_finished" && event["run_id"].as_str() == Some(root_run_id.as_str())
    });
    assert_eq!(
        root_terminal.and_then(|event| event["status"].as_str()),
        Some("completed"),
        "{}: parent synthesis must finish successfully, including when children fail: {root_terminal:?}",
        case.name,
    );

    let call_id = call_id_for(&events, "agent_fanout", |args| args["action"] == "start");
    let aggregate = events
        .iter()
        .find(|event| {
            event["type"].as_str() == Some("tool_call_end")
                && event["call_id"].as_str() == Some(call_id.as_str())
        })
        .and_then(|event| match &event["result"] {
            Value::String(result) => serde_json::from_str::<Value>(result).ok(),
            result @ Value::Object(_) => Some(result.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("{}: missing canonical fanout result: {raw_sse}", case.name));
    assert_eq!(aggregate["group_id"].as_str(), Some(shared_group_id));
    assert_eq!(aggregate["target_count"].as_u64(), Some(2));
    assert_eq!(aggregate["status"], "started");
    let launched = aggregate["agents"]
        .as_array()
        .expect("accepted launch identities");
    assert_eq!(launched.len(), 2);
    assert_eq!(
        launched
            .iter()
            .map(|child| child["slot_index"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    let results = captured_synthesis_children(
        ctx,
        &root_run_id,
        &format!("Run the isolated fanout scenario {}.", case.name),
        &case.final_reply,
        &events,
    )
    .await;
    assert_eq!(results.len(), 2, "{}: {results:?}", case.name);
    assert!(
        results
            .iter()
            .all(|result| result["status"] == case.terminal.child_run_status())
    );
    assert_eq!(
        results
            .iter()
            .map(|result| (
                result["agent_id"].as_str().unwrap(),
                result["run_id"].as_str().unwrap()
            ))
            .collect::<std::collections::HashSet<_>>(),
        launched
            .iter()
            .map(|child| (
                child["agent_id"].as_str().unwrap(),
                child["run_id"].as_str().unwrap()
            ))
            .collect::<std::collections::HashSet<_>>()
    );
    assert!(
        results.iter().all(|result| {
            if case.terminal == OnlineFanoutTerminal::Completed {
                result["result"].as_str() == Some(case.child_provenance.as_str())
            } else if case.terminal == OnlineFanoutTerminal::EmptyCompletion {
                // A live child reports its interruption in the error; a
                // recovered durable child carries the code separately and
                // exposes the public interruption message as its error.
                let interruption = astra_turn_core::interruption::InterruptionKind::EmptyCompletion;
                result["error"].as_str().is_some_and(|error| {
                    error.contains(interruption.label())
                        || (result["finish_reason"] == interruption.label()
                            && error.contains(interruption.user_description()))
                })
            } else {
                result["error"].as_str().is_some_and(|error| {
                    error.contains(
                        "[invalid_request] Model provider rejected the request (HTTP 400)",
                    )
                })
            }
        }),
        "{}: every fixed slot must retain its own payload provenance: {results:?}",
        case.name,
    );
    if case.terminal == OnlineFanoutTerminal::Failed {
        assert!(!raw_sse.contains(&case.child_provenance));
        assert!(!json!(results).to_string().contains(&case.child_provenance));
    }
    let aggregate_text = json!(results).to_string();
    assert!(
        all_child_provenances
            .iter()
            .filter(|provenance| *provenance != &case.child_provenance)
            .all(|provenance| !aggregate_text.contains(provenance)),
        "{}: foreign user/session payload leaked into its fanout aggregate: {aggregate}",
        case.name
    );
    let child_run_ids = launched
        .iter()
        .map(|result| {
            result["run_id"]
                .as_str()
                .unwrap_or_else(|| panic!("{}: child run identity missing: {aggregate}", case.name))
                .to_string()
        })
        .collect::<Vec<_>>();
    assert_ne!(
        child_run_ids[0], child_run_ids[1],
        "{}: each fixed slot owns one distinct run",
        case.name
    );
    FanoutStreamEvidence {
        root_run_id,
        child_run_ids,
    }
}

async fn assert_concurrent_fanout_durability(
    pool: &sqlx::MySqlPool,
    case: &ConcurrentFanoutCase,
    evidence: &FanoutStreamEvidence,
) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    let rows = loop {
        let rows = sqlx::query(
            "SELECT run_id, user_id, session_id, parent_run_id, root_run_id, depth, status \
             FROM agent_runs WHERE user_id = ? AND session_id = ? \
             ORDER BY depth ASC, run_id ASC",
        )
        .bind(&case.user_id)
        .bind(&case.session_id)
        .fetch_all(pool)
        .await
        .expect("load isolated durable fanout tree");
        if rows.len() == 3
            && rows.iter().all(|row| {
                matches!(
                    row.get::<String, _>("status").as_str(),
                    "completed" | "failed"
                )
            })
        {
            break rows;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{}: fanout tree did not settle to exactly three rows: {rows:?}",
            case.name
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    assert_eq!(rows.len(), 3, "{}: {rows:?}", case.name);
    assert!(rows.iter().all(|row| {
        row.get::<String, _>("user_id") == case.user_id
            && row.get::<String, _>("session_id") == case.session_id
    }));
    let root = rows
        .iter()
        .find(|row| row.get::<i32, _>("depth") == 0)
        .unwrap_or_else(|| panic!("{}: missing root row: {rows:?}", case.name));
    assert_eq!(
        root.get::<String, _>("run_id"),
        evidence.root_run_id,
        "{}: root identity drifted",
        case.name
    );
    assert_eq!(root.get::<String, _>("status"), "completed");
    let children = rows
        .iter()
        .filter(|row| row.get::<i32, _>("depth") == 1)
        .collect::<Vec<_>>();
    assert_eq!(children.len(), 2, "{}: {rows:?}", case.name);
    assert!(children.iter().all(|row| {
        row.get::<Option<String>, _>("parent_run_id").as_deref()
            == Some(evidence.root_run_id.as_str())
            && row.get::<String, _>("root_run_id") == evidence.root_run_id
            && row.get::<String, _>("status") == case.terminal.child_run_status()
    }));
    if case.terminal == OnlineFanoutTerminal::EmptyCompletion {
        for child in &children {
            let row = sqlx::query("SELECT terminal_receipt_json, error_code FROM agent_runs WHERE user_id = ? AND run_id = ?")
                .bind(&case.user_id).bind(child.get::<String, _>("run_id"))
                .fetch_one(pool).await.unwrap();
            assert!(
                row.get::<Option<String>, _>("terminal_receipt_json")
                    .is_some()
            );
            assert_eq!(
                row.get::<Option<String>, _>("error_code").as_deref(),
                Some("empty_completion")
            );
            let roles: Vec<String> = sqlx::query_scalar("SELECT role FROM session_transcript_items WHERE user_id = ? AND run_id = ? ORDER BY item_seq")
                .bind(&case.user_id).bind(child.get::<String, _>("run_id"))
                .fetch_all(pool).await.unwrap();
            assert_eq!(
                roles,
                vec!["user"],
                "an empty provider cannot author assistant history"
            );
        }
    }
    let mut durable_child_run_ids = children
        .iter()
        .map(|row| row.get::<String, _>("run_id"))
        .collect::<Vec<_>>();
    let mut streamed_child_run_ids = evidence.child_run_ids.clone();
    durable_child_run_ids.sort();
    streamed_child_run_ids.sort();
    assert_eq!(
        durable_child_run_ids, streamed_child_run_ids,
        "{}: stream and durable child identities diverged",
        case.name
    );

    let orphan_transcripts: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM session_transcript_items AS transcript \
         LEFT JOIN agent_runs AS run \
           ON run.user_id = transcript.user_id \
          AND run.session_id = transcript.session_id \
          AND run.run_id = transcript.run_id \
         WHERE transcript.user_id = ? AND transcript.session_id = ? \
           AND transcript.run_id IS NOT NULL AND run.run_id IS NULL",
    )
    .bind(&case.user_id)
    .bind(&case.session_id)
    .fetch_one(pool)
    .await
    .expect("count isolated orphan transcript identities");
    assert_eq!(orphan_transcripts, 0, "{}: orphan transcript", case.name);
    let reconciliations: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_events WHERE user_id = ? AND session_id = ? \
         AND event_type = 'runtime_reconciliation'",
    )
    .bind(&case.user_id)
    .bind(&case.session_id)
    .fetch_one(pool)
    .await
    .expect("count isolated runtime reconciliations");
    assert_eq!(
        reconciliations, 0,
        "{}: foreground fanout escaped its original root turn",
        case.name
    );
}

/// Starting another in-process app must not interpret an already-live Matrix
/// fixture as interrupted state. The second bootstrap crosses the same stale
/// cleanup path used after developer interrupts, then the first app proves its
/// session and mock Offering still form an executable user turn.
pub async fn run_stream_bootstrap_cleanup_preserves_live_fixture() {
    let first = bootstrap().await;
    let first_user_id = first.ctx.user_id.clone();
    let first_session_id = first.ctx.session_id.clone();
    let first_offering_id = first.ctx.model_offering_id.clone();

    // Model a long-running fixture: creation time alone is stale, while its
    // durable heartbeat remains fresh. A cleanup policy based only on age
    // would still destroy this active user in a parallel process.
    sqlx::query(
        "UPDATE auth_users
         SET created_at = DATE_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY),
             last_login_at = CURRENT_TIMESTAMP(6)
         WHERE user_id = ?",
    )
    .bind(&first_user_id)
    .execute(&first.ctx.pool)
    .await
    .expect("backdate live fixture while retaining its heartbeat");

    let stale = bootstrap().await;
    let stale_session_id = stale.ctx.session_id.clone();
    let stale_offering_id = stale.ctx.model_offering_id.clone();
    stale.ctx.expire_fixture_lease_for_test().await;
    // Reproduce the cross-process race at the linearization point: a cleaner
    // has already selected this expired candidate, then its owner renews
    // before the conditional claim. The stale snapshot must lose.
    sqlx::query("UPDATE auth_users SET last_login_at = CURRENT_TIMESTAMP(6) WHERE user_id = ?")
        .bind(&stale.ctx.user_id)
        .execute(&stale.ctx.pool)
        .await
        .expect("renew fixture after cleaner candidate selection");
    assert!(
        !try_claim_interrupted_matrix_e2e_fixture(&stale.ctx.shared_pool, &stale.ctx.user_id).await,
        "an owner renewal after candidate selection must defeat the cleanup claim"
    );
    stale.ctx.expire_fixture_lease_for_test().await;

    let second = bootstrap().await;

    let session_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_sessions WHERE user_id = ? AND session_id = ?",
    )
    .bind(&first_user_id)
    .bind(&first_session_id)
    .fetch_one(&first.ctx.pool)
    .await
    .expect("count first live session after second bootstrap");
    assert_eq!(
        session_count, 1,
        "a later bootstrap must not reclaim an active fixture session"
    );
    let offering_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM infra_llm_models WHERE model_id = ?")
            .bind(&first_offering_id)
            .fetch_one(&first.ctx.pool)
            .await
            .expect("count first live Offering after second bootstrap");
    assert_eq!(
        offering_count, 1,
        "a later bootstrap must not reclaim an active fixture Offering"
    );
    let stale_session_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_sessions WHERE session_id = ?")
            .bind(&stale_session_id)
            .fetch_one(&first.ctx.pool)
            .await
            .expect("count stale session after cleanup");
    assert_eq!(
        stale_session_count, 0,
        "a later bootstrap must reclaim an expired fixture session"
    );
    let stale_offering_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM infra_llm_models WHERE model_id = ?")
            .bind(&stale_offering_id)
            .fetch_one(&first.ctx.pool)
            .await
            .expect("count stale Offering after cleanup");
    assert_eq!(
        stale_offering_count, 0,
        "a later bootstrap must reclaim an expired fixture Offering"
    );

    let final_reply = "The first live fixture remains executable after a second bootstrap.";
    let fixture_model = format!("mock-{}", first.ctx.suffix);
    first.ctx.install_native_provider(&first.auth_header, vec![ProviderScript::new(
        "live fixture still owns its admitted Offering",
        move |request| request.path == "/v1/chat/completions" && request.body["model"] == fixture_model
            && request.body["stream"] == true,
        vec![ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":final_reply},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}}))],
    )]).await;
    let (status, raw_sse) = stream_chat_full(
        &first.ctx.app,
        &first.auth_header,
        json!({
            "message": "prove the first fixture still owns its session and model",
            "session_id": &first_session_id,
            "model_selection": seeded_model_selection(&first.ctx),
            "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "first chat/stream: {raw_sse}");
    assert!(
        parse_sse_events(&raw_sse).iter().any(|event| {
            event["type"].as_str() == Some("text_delta")
                && event["content"].as_str() == Some(final_reply)
        }),
        "the first fixture did not complete its user turn: {raw_sse}"
    );

    second.ctx.close().await;
    stale.ctx.close().await;
    first.ctx.close().await;
}

pub async fn run_guidance_isolates_a_confirmation_after_omitted_tool_output() {
    const OPENING: &str = "I prefer Rust. Have a child check the project language.";
    const TASK: &str = "Identify the project language.";
    const QUESTION: &str = "Should I use it instead?";
    const REPLY: &str = "Yes, that is correct.";
    const CHILD: &str = "Child check complete.";
    const ANSWER: &str = "Understood.";
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let child = ReleaseProviderGatesOnDrop(vec![std::sync::Arc::new(tokio::sync::Notify::new())]);
    // The confirmation and child result can wake the parent together or
    // separately. Require progress on every synthesis request in either case.
    let parent = ProviderScript::bounded(
        "parent asks before the child completes",
        |r| {
            r.body["stream"] == true
                && r.body["messages"].as_array().is_some_and(|ms| {
                    ms.iter()
                        .any(|m| m["role"] == "user" && m["content"] == OPENING)
                })
        },
        4,
        vec![
            native_search_response("select-agent", &["agent"]),
            native_invoke_response(
                "spawn-check",
                "agent",
                json!({
                    "action":"spawn", "description":"Check language", "prompt":TASK
                }),
            ),
            native_text_response(QUESTION),
            native_text_response(ANSWER),
            native_text_response(ANSWER),
        ],
    );
    ctx.install_native_provider(
        &b.auth_header,
        vec![
            parent,
            native_child_script(
                format!("mock-{}", ctx.suffix),
                OPENING,
                TASK,
                gated_native_delta(json!({"content":CHILD}), "stop", child.0[0].clone()),
            ),
        ],
    )
    .await;
    let request = Request::post("/chat/stream")
        .header("authorization", &b.auth_header).header("content-type","application/json")
        .body(Body::from(json!({
            "message":OPENING,"explain":true,"session_id":ctx.session_id,"model_selection":seeded_model_selection(ctx),
            "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"}
        }).to_string())).unwrap();
    let response = ctx.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut bytes = Vec::new();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    // This wait is emitted after the question has entered canonical history.
    let run_id = loop {
        let chunk = tokio::time::timeout_at(deadline, stream.next())
            .await
            .unwrap_or_else(|_| {
                let events = parse_sse_events(&String::from_utf8_lossy(&bytes));
                let phases: Vec<_> = events.iter().filter_map(|e| e["label"].as_str()).collect();
                panic!("parent did not reach child wait; observed phases {phases:?}")
            })
            .expect("parent must wait after asking the question")
            .unwrap();
        bytes.extend_from_slice(&chunk);
        if let Some(event) = parse_sse_events(&String::from_utf8_lossy(&bytes))
            .iter()
            .find(|e| {
                e["type"] == "explain_analyze"
                    && e["kind"] == "wait"
                    && e["transition"] == "started"
                    && e["node_id"]
                        .as_str()
                        .is_some_and(|id| id.contains("/children/wait/"))
            })
        {
            break event["run_id"].as_str().unwrap().to_owned();
        }
    };
    let (status, receipt) = post_json(
        &ctx.app,
        &format!("/chat/runs/{run_id}/intents"),
        Some(&b.auth_header),
        json!({"intent_id":"confirm-language","delivery":"guide_current_run",
        "input":{"content":REPLY}}),
    )
    .await;
    assert!(status.is_success(), "{receipt}");
    child.0[0].notify_one();
    while let Some(chunk) = tokio::time::timeout_at(deadline, stream.next())
        .await
        .unwrap()
    {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    let events = parse_sse_events(&String::from_utf8_lossy(&bytes));
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "text_delta" && event["content"] == ANSWER)
    );
    assert!(events.iter().any(|event| event["type"] == "run_finished"
        && event["run_id"] == run_id
        && event["status"] == "completed"));
    assert_eq!(
        events
            .iter()
            .filter(|e| e["type"] == "user_intent_applied")
            .count(),
        1
    );

    let deliveries: Vec<_> = ctx
        .native_provider_requests()
        .await
        .iter()
        .filter(|request| request.body["stream"] == true)
        .filter_map(|request| request.body["messages"].as_array())
        .filter(|messages| {
            messages
                .iter()
                .any(|m| m["role"] == "assistant" && m["content"] == QUESTION)
        })
        .map(|messages| {
            let received = |text: &str| {
                messages.iter().any(|m| {
                    m["role"] == "user"
                        && m["content"]
                            .as_str()
                            .is_some_and(|content| content.contains(text))
                })
            };
            (received(REPLY), received(CHILD))
        })
        .collect();
    assert!(
        matches!(
            deliveries.as_slice(),
            [(true, true)] | [(true, false) | (false, true), (true, true)]
        ),
        "each parent request must add evidence and the last must see both inputs: {deliveries:?}"
    );
    assert!(
        ctx.app_state
            .drain_background_runs(std::time::Duration::from_secs(5))
            .await
    );
    assert!(ctx.memoria.observations.lock().await.is_empty());
    ctx.close().await;
}

pub async fn run_stream_corrects_invalid_model_policy_before_child_execution(explain: bool) {
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let user_text =
        "Use the specified model for a child to calculate a value and report its result.";
    let child_task = "Calculate 13 times 17 and return only the integer.";
    let releases =
        ReleaseProviderGatesOnDrop(vec![std::sync::Arc::new(tokio::sync::Notify::new())]);
    let model = format!("mock-{}", ctx.suffix);
    let policy = json!({"mode":"fixed","selector":{"kind":"configured_name","model_name":model}});
    let corrected = json!({"action":"spawn","description":"Calculate a value","prompt":child_task,"requested_model_policy":policy});
    let mut invalid = corrected.clone();
    invalid["requested_model_policy"] = json!(policy.to_string());
    ctx.install_native_provider(
        &b.auth_header,
        vec![
            ProviderScript::new(
                "parent argument correction",
                move |request| {
                    request.path == "/v1/chat/completions"
                        && request.body["stream"] == true
                        && request.body["messages"].as_array().is_some_and(|messages| {
                            messages
                                .iter()
                                .any(|m| m["role"] == "user" && m["content"] == user_text)
                        })
                },
                vec![
                    native_tool_response(provider_tool_call("invalid-policy", "agent", invalid)),
                    native_tool_response(provider_tool_call(
                        "corrected-policy",
                        "agent",
                        corrected,
                    )),
                    native_search_response("select-observation", &["agent"]),
                    native_invoke_response(
                        "wait-for-result",
                        "agent",
                        json!({"action":"wait","timeout_ms":10000}),
                    ),
                    native_text_response("The observed child result is 221."),
                ],
            ),
            native_child_script(
                model.clone(),
                user_text,
                child_task,
                gated_native_delta(json!({"content":"221"}), "stop", releases.0[0].clone()),
            ),
        ],
    )
    .await;
    let payload = json!({
        "message":user_text,
        "explain":explain,
        "model_selection":seeded_model_selection(ctx),
        "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"}
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let response = tokio::time::timeout_at(
        deadline,
        ctx.app.clone().oneshot(
            Request::builder()
                .method("POST")
                .uri("/chat/stream")
                .header("authorization", &b.auth_header)
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        ),
    )
    .await
    .expect("bounded stream admission")
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut bytes = Vec::new();
    let mut wait_observed = false;
    // This scenario requires an admitted wait. Hold the child response
    // until that receipt is published; a child arriving during inference
    // correctly supersedes the stale response at the Action fence.
    while let Some(chunk) = tokio::time::timeout_at(deadline, stream.next())
        .await
        .expect("bounded correction/wait/final sequence")
    {
        bytes.extend_from_slice(&chunk.unwrap());
        if !wait_observed && {
            let events = parse_sse_events(&String::from_utf8_lossy(&bytes));
            events.iter().any(|event| {
                event["type"] == "tool_call"
                    && serde_json::from_str::<Value>(
                        event["tool_call"]["function"]["arguments"]
                            .as_str()
                            .unwrap_or("{}"),
                    )
                    .is_ok_and(|args| args["action"] == "wait")
            }) && events.iter().any(|event| {
                event["type"] == "tool_call_end"
                    && event["call_id"]
                        == call_id_for(&events, "agent", |args| args["action"] == "wait")
                    && event["success"] == true
            })
        } {
            wait_observed = true;
            releases.0[0].notify_one();
        }
    }
    assert!(
        wait_observed,
        "the wait must be admitted before releasing the child"
    );
    let raw = String::from_utf8(bytes).unwrap();
    let events = parse_sse_events(&raw);
    assert_eq!(
        events
            .iter()
            .filter(|e| e["type"] == "agent_spawned")
            .count(),
        1,
        "{raw}"
    );
    let requests = ctx.native_provider_requests().await;
    assert_eq!(
        requests
            .iter()
            .filter(|request| {
                request.body["messages"].as_array().is_some_and(|messages| {
                    messages
                        .iter()
                        .any(|m| m["role"] == "user" && m["content"] == user_text)
                })
            })
            .count(),
        5,
        "Explain capture must preserve correction/spawn/selection/wait/final execution"
    );
    let children: Vec<_> = requests
        .iter()
        .filter(|r| {
            r.body["messages"].as_array().is_some_and(|messages| {
                messages
                    .iter()
                    .any(|m| m["role"] == "user" && m["content"] == child_task)
            })
        })
        .collect();
    assert_eq!(
        children.len(),
        1,
        "only the corrected call may start a child"
    );
    assert_eq!(children[0].body["model"], model);
    let final_request = requests
            .iter()
            .find(|request| {
                request.body["messages"].as_array().is_some_and(|messages| {
                    messages
                        .iter()
                        .any(|message| message["tool_call_id"] == "wait-for-result")
                })
            })
            .unwrap_or_else(|| {
                let message_shapes: Vec<_> = requests
                    .iter()
                    .map(|request| {
                        request.body["messages"].as_array().map(|messages| {
                            messages
                                .iter()
                                .map(|message| {
                                    serde_json::json!({
                                        "role": message["role"],
                                        "tool_call_id": message["tool_call_id"],
                                        "tool_calls": message["tool_calls"],
                                    })
                                })
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                panic!(
                    "wait receipt must reach the final provider request; explain={explain}; messages={message_shapes:?}; events={raw}"
                );
            });
    let final_messages = final_request.body["messages"].as_array().unwrap();
    let wait: Value = final_messages
        .iter()
        .find(|message| message["tool_call_id"] == "wait-for-result")
        .and_then(|message| message["content"].as_str())
        .and_then(|content| serde_json::from_str(content).ok())
        .expect("typed wait receipt");
    assert_eq!(wait["success"], true);
    assert!(
        final_messages
            .iter()
            .filter_map(|message| message["content"].as_str())
            .flat_map(str::lines)
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(
                |payload| payload["context"]["schema"] == "direct_child_completion.v1"
                    && payload["context"]["children"]
                        .as_array()
                        .is_some_and(|children| {
                            children.iter().any(|child| {
                                child["status"] == "completed" && child["result"] == "221"
                            })
                        })
            ),
        "the final provider request must observe the actual completed child result"
    );
    let repair_request = requests
        .iter()
        .find(|r| {
            r.body["messages"].as_array().is_some_and(|messages| {
                messages
                    .iter()
                    .any(|m| m["tool_call_id"] == "invalid-policy")
            })
        })
        .expect("rejection must reach the next actual provider request");
    let content = repair_request.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["tool_call_id"] == "invalid-policy")
        .and_then(|m| m["content"].as_str())
        .expect("model-facing rejection");
    let (body, guidance) = content
        .split_once("\n\n[Runtime tool guidance]\n")
        .expect("the model receives execution facts alongside the rejection");
    let receipt: Value = serde_json::from_str(body).expect("typed model-facing rejection");
    assert_eq!(receipt["executed"], false);
    assert_eq!(receipt["retryable"], false);
    assert_eq!(receipt["error_kind"], "tool_invalid_args");
    assert!(guidance.contains("\"execution\":\"not_executed\""));
    assert_eq!(
        receipt["recovery_evidence"]["recovery_actions"],
        json!(["correct_arguments"])
    );
    let agent_schema = repair_request.body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["function"]["name"] == "agent")
        .expect("actual provider schema");
    assert_eq!(
        agent_schema["function"]["parameters"]["properties"]["requested_model_policy"]["type"],
        "object"
    );
    assert!(
        events.iter().any(|e| e["type"] == "text_delta"
            && e["content"].as_str().is_some_and(|s| s.contains("221"))),
        "{raw}"
    );
    let session_id = sse_first_data_json_with_type(&raw, "session_info").unwrap()["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    cleanup_session_data(&ctx.shared_pool, &ctx.user_id, &session_id).await;
    ctx.close().await;
}

/// B1: Session row persists, chat/stream completes, run status is queryable.
pub async fn run_stream_session_and_run_status() {
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let app = &ctx.app;
    let auth = &b.auth_header;
    let pool = &ctx.pool;
    let user_id = &ctx.user_id;

    // Create a fresh session for isolation.
    let (st_sess, sess) = post_json(
        app,
        "/sessions",
        Some(auth.as_str()),
        json!({ "title": "phase-b session+run", "metadata": { "suite": "stream_persistence" } }),
    )
    .await;
    assert_eq!(st_sess, StatusCode::CREATED, "create session: {sess}");
    let session_id = sess["session_id"].as_str().expect("session_id").to_string();

    // ── Verify session row exists in DB ──
    let row = sqlx::query(
        "SELECT user_id, status FROM agent_sessions WHERE session_id = ? AND user_id = ?",
    )
    .bind(&session_id)
    .bind(user_id)
    .fetch_optional(pool)
    .await
    .expect("select agent_sessions");
    let row = row.expect("agent_sessions row should exist after POST /sessions");
    assert_eq!(
        row.try_get::<String, _>("user_id").ok().as_deref(),
        Some(user_id.as_str()),
        "session user_id should match"
    );

    // Complete a real provider-backed Server turn before checking its durable state.
    let fixture_model = format!("mock-{}", ctx.suffix);
    ctx.install_native_provider(auth,vec![ProviderScript::new("run_stream_session_and_run_status",move |request| request.path=="/v1/chat/completions" && request.body["model"]==fixture_model && request.body["stream"]==true && request.body["messages"].as_array().is_some_and(|messages| messages.iter().any(|message|message["role"]=="user" && message["content"]=="phase-b persistence probe")),vec![ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"Persistence verified.","reasoning_content":"","tool_calls":[]},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}}))])]).await;
    let payload = json!({
        "message": "phase-b persistence probe",
    "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"},
        "session_id": &session_id,
        "model_selection": seeded_model_selection(ctx),
        "context": {

        }
    });
    let (status, body) = stream_chat_full(app, auth, payload).await;
    assert_eq!(status, StatusCode::OK, "chat/stream should return 200");
    assert!(body.contains("data: "), "should have SSE data frames");

    // Extract run_id from session_info event.
    let si = sse_first_data_json_with_type(&body, "session_info");
    assert!(si.is_some(), "should have session_info SSE event");
    let si = si.unwrap();
    let run_id = si["run_id"].as_str().expect("run_id in session_info");
    let sse_session_id = si["session_id"]
        .as_str()
        .expect("session_id in session_info");
    assert_eq!(sse_session_id, session_id, "session_id should match");

    // ── Verify run status after stream completes ──
    // The background task may not have finalized yet — poll briefly.
    let mut run_status = String::new();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        let (st_run, run_json) = get_json(
            app,
            &format!("/chat/runs/{run_id}"),
            Some(auth.as_str()),
            &[],
        )
        .await;
        assert_eq!(st_run, StatusCode::OK, "get run status: {run_json}");
        assert_eq!(run_json["run_id"].as_str(), Some(run_id));
        assert_eq!(run_json["session_id"].as_str(), Some(session_id.as_str()));
        run_status = run_json["status"].as_str().unwrap_or("").to_string();
        if run_status == "completed" {
            let events_count = run_json["events_count"].as_i64().unwrap_or(0);
            assert!(
                events_count > 0,
                "completed run should have events_count > 0, got {events_count}"
            );
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    assert_eq!(
        run_status, "completed",
        "run should be completed after stream finishes"
    );

    // ── Cleanup ──
    cleanup_session_data(&ctx.shared_pool, user_id, &session_id).await;
    ctx.close().await;
}

/// Online product gate for structured fan-in. This intentionally crosses the
/// full `/chat/stream` + dynamic child runtime + MatrixOne durability path:
/// three child runs must exist and settle before the one parent synthesis,
/// without fabricating a detached reconciliation turn or orphan transcript
/// ownership.
pub async fn run_stream_structured_fanout_has_one_parent_synthesis_and_durable_tree() {
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let app = &ctx.app;
    let auth = &b.auth_header;
    let pool = &ctx.pool;
    let user_id = &ctx.user_id;

    let (status, session) = post_json(
        app,
        "/sessions",
        Some(auth.as_str()),
        json!({
            "title": "structured fan-in online gate",
            "metadata": {"suite": "structured_fanout_online"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create session: {session}");
    let session_id = session["session_id"]
        .as_str()
        .expect("session_id")
        .to_string();

    let final_reply = "One parent synthesis after all three durable child results.";
    let fanout_args = json!({
        "action": "start",
        "group_id": "online-review-group",
        "title": "Online three-way review",
        "target_count": 3,
        "slots": [
            {
                "id": "storage",
                "description": "Online storage review",
                "prompt": "Inspect storage behavior and return one finding.",
                "agent_type": "general-purpose"
            },
            {
                "id": "runtime",
                "description": "Online runtime review",
                "prompt": "Inspect runtime behavior and return one finding.",
                "agent_type": "general-purpose"
            },
            {
                "id": "journey",
                "description": "Online journey review",
                "prompt": "Inspect the user journey and return one finding.",
                "agent_type": "general-purpose"
            }
        ]
    });
    let fixture_model = format!("mock-{}", ctx.suffix);
    let root_model = fixture_model.clone();
    let child_model = fixture_model.clone();
    let releases = ReleaseProviderGatesOnDrop(
        (0..4)
            .map(|_| std::sync::Arc::new(tokio::sync::Notify::new()))
            .collect(),
    );
    // Ordinary UTF-8/escaped output must reach synthesis in full, rather
    // than silently becoming the small diagnostic preview. Siblings retain
    // the existing lifecycle/order controls; no extra result-read call exists.
    let child_markers = [
        "durable storage finding".to_owned(),
        "runtime detail: 界\"\n".repeat(600) + "exact terminal tail",
        "durable journey finding".to_owned(),
    ];
    assert!(child_markers[1].len() > 4096);
    ctx.install_native_provider(
        auth,
        vec![
            ProviderScript::new(
                "actual parent fanout execution",
                move |request| {
                    request.path == "/v1/chat/completions"
                        && request.body["model"] == root_model
                        && request.body["stream"] == true
                        && delegation_assessment(&request.body).is_none()
                        && request.body["messages"].as_array().is_some_and(|messages| {
                            messages.iter().any(|message| {
                                message["role"] == "user"
                                    && message["content"]
                                        == "Run three reviews as one structured work group."
                            })
                        })
                },
                vec![
                    native_search_response("online-fanout-search", &["agent_fanout", "agent"]),
                    native_invoke_response("online-fanout-start", "agent_fanout", fanout_args),
                    gated_native_delta(json!({"tool_calls":[{"index":0,"id":"online-fanout-wait","type":"function","function":{"name":"invoke_tool","arguments":json!({"name":"agent","arguments":{"action":"wait","timeout_ms":10000}}).to_string()}}]}), "tool_calls", releases.0[3].clone()),
                    native_text_response(final_reply),
                ],
            ),
            native_child_script(
                child_model.clone(),
                "Run three reviews as one structured work group.",
                "Inspect storage behavior and return one finding.",
                gated_native_delta(json!({"content":child_markers[0]}), "stop", releases.0[0].clone()),
            ),
            native_child_script(
                child_model.clone(),
                "Run three reviews as one structured work group.",
                "Inspect runtime behavior and return one finding.",
                gated_native_delta(json!({"content":child_markers[1]}), "stop", releases.0[1].clone()),
            ),
            native_child_script(
                child_model.clone(),
                "Run three reviews as one structured work group.",
                "Inspect the user journey and return one finding.",
                gated_native_delta(json!({"content":child_markers[2]}), "stop", releases.0[2].clone()),
            ),
        ],
    )
    .await;
    let payload = json!({
        "message": "Run three reviews as one structured work group.",
    "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"},
        "session_id": &session_id,
        "model_selection": seeded_model_selection(ctx),
        "context": {

        }
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    let response = tokio::time::timeout_at(
        deadline,
        app.clone().oneshot(
            Request::builder()
                .method("POST")
                .uri("/chat/stream")
                .header("authorization", auth.as_str())
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        ),
    )
    .await
    .expect("bounded stream admission")
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut bytes = Vec::new();
    // The third root response stays in flight until every real child result
    // arrives. This exercises exactly one Action-fence supersession, rather
    // than depending on how a scheduler interleaves three independent inputs.
    loop {
        let requests = ctx.native_provider_requests().await;
        let entered = requests
            .iter()
            .filter(|request| {
                request.body["stream"] == true && delegation_assessment(&request.body).is_none()
            })
            .count();
        if entered == 6 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "all real provider requests must enter"
        );
        tokio::select! {
            chunk = stream.next() => {
                bytes.extend_from_slice(&chunk.expect("stream before provider entry").unwrap());
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
        }
    }
    for gate in &releases.0[..3] {
        gate.notify_one();
    }
    loop {
        let chunk = tokio::time::timeout_at(deadline, stream.next())
            .await
            .unwrap()
            .expect("live stream before child terminals")
            .unwrap();
        bytes.extend_from_slice(&chunk);
        let events = parse_sse_events(&String::from_utf8_lossy(&bytes));
        if events
            .iter()
            .filter(|event| {
                event["type"] == "agent_completed" || event["event_type"] == "agent_completed"
            })
            .count()
            == 3
        {
            break;
        }
    }
    releases.0[3].notify_one();
    while let Some(chunk) = tokio::time::timeout_at(deadline, stream.next())
        .await
        .unwrap()
    {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    let raw_sse = String::from_utf8(bytes).unwrap();
    let requests = ctx.native_provider_requests().await;
    let root: Vec<_> = requests
        .iter()
        .filter(|request| {
            request.body["stream"] == true
                && delegation_assessment(&request.body).is_none()
                && request.body["messages"].as_array().is_some_and(|messages| {
                    messages.iter().any(|m| {
                        m["role"] == "user"
                            && m["content"] == "Run three reviews as one structured work group."
                    })
                })
        })
        .collect();
    assert_eq!(root.len(), 4, "one supersession and one parent synthesis");
    let final_context = root[3].body["messages"].to_string();
    assert!(
        final_context.contains("runtime_input_action_fence.v1"),
        "the in-flight response must be fenced by real child input"
    );
    assert_native_delegation_without_auxiliary_selector(
        ctx,
        1,
        "Run three reviews as one structured work group.",
        &[
            (
                "Online storage review",
                "Inspect storage behavior and return one finding.",
            ),
            (
                "Online runtime review",
                "Inspect runtime behavior and return one finding.",
            ),
            (
                "Online journey review",
                "Inspect the user journey and return one finding.",
            ),
        ],
    )
    .await;
    let events = parse_sse_events(&raw_sse);
    let session_info = events
        .iter()
        .find(|event| event["type"].as_str() == Some("session_info"))
        .unwrap_or_else(|| panic!("missing session_info: {raw_sse}"));
    let root_run_id = session_info["run_id"]
        .as_str()
        .expect("root run_id")
        .to_string();
    let delivered = captured_synthesis_children(
        ctx,
        &root_run_id,
        "Run three reviews as one structured work group.",
        final_reply,
        &events,
    )
    .await;
    assert_eq!(delivered.len(), child_markers.len());
    for expected in &child_markers {
        assert_eq!(
            delivered
                .iter()
                .filter(|child| child["result"].as_str() == Some(expected))
                .count(),
            1,
            "actual parent provider request must contain each exact child result once",
        );
    }
    let child_terminal_positions = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"].as_str() == Some("agent_completed")
                || event["event_type"].as_str() == Some("agent_completed")
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    assert_eq!(
        child_terminal_positions.len(),
        3,
        "each child must have one terminal projection: {raw_sse}"
    );
    let final_positions = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"].as_str() == Some("text_delta")
                && event["content"].as_str() == Some(final_reply)
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    assert_eq!(
        final_positions.len(),
        1,
        "the root must synthesize exactly once: {raw_sse}"
    );
    assert!(
        child_terminal_positions
            .iter()
            .all(|position| *position < final_positions[0]),
        "parent synthesis appeared before the complete fanout: {raw_sse}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"].as_str() == Some("turn_complete"))
            .count(),
        1,
        "one user turn must have one terminal boundary"
    );

    let durable_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let completed: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_runs \
             WHERE user_id = ? AND session_id = ? AND status = 'completed'",
        )
        .bind(user_id)
        .bind(&session_id)
        .fetch_one(pool)
        .await
        .unwrap_or(0);
        if completed == 4 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < durable_deadline,
            "expected one root plus three completed durable child runs, got {completed}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let runs = sqlx::query(
        "SELECT run_id, parent_run_id, root_run_id, depth, status \
         FROM agent_runs WHERE user_id = ? AND session_id = ? \
         ORDER BY depth ASC, run_id ASC",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_all(pool)
    .await
    .expect("load durable run tree");
    assert_eq!(runs.len(), 4, "durable run tree: {runs:?}");
    let root = runs
        .iter()
        .find(|run| run.get::<i32, _>("depth") == 0)
        .expect("root run row");
    assert_eq!(root.get::<String, _>("run_id"), root_run_id);
    assert_eq!(root.get::<String, _>("root_run_id"), root_run_id);
    assert!(root.get::<Option<String>, _>("parent_run_id").is_none());
    let children = runs
        .iter()
        .filter(|run| run.get::<i32, _>("depth") == 1)
        .collect::<Vec<_>>();
    assert_eq!(children.len(), 3, "durable child runs: {runs:?}");
    assert!(children.iter().all(|run| {
        run.get::<Option<String>, _>("parent_run_id").as_deref() == Some(root_run_id.as_str())
            && run.get::<String, _>("root_run_id") == root_run_id
            && run.get::<String, _>("status") == "completed"
    }));

    let runtime_reconciliations: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_events \
         WHERE user_id = ? AND session_id = ? AND event_type = 'runtime_reconciliation'",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_one(pool)
    .await
    .expect("count runtime reconciliation events");
    assert_eq!(
        runtime_reconciliations, 0,
        "foreground fan-in must remain on the original root turn"
    );

    let assistant_rows = sqlx::query(
        "SELECT content, payload_json FROM session_transcript_items \
         WHERE user_id = ? AND session_id = ? AND role = 'assistant' \
         ORDER BY item_seq ASC",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_all(pool)
    .await
    .expect("load assistant transcript rows");
    let semantically_blank = assistant_rows
        .iter()
        .filter(|row| row.get::<String, _>("content").trim().is_empty())
        .filter(|row| {
            row.get::<Option<String>, _>("payload_json")
                .and_then(|payload| serde_json::from_str::<Value>(&payload).ok())
                .and_then(|payload| payload["tool_calls"].as_array().cloned())
                .is_none_or(|tool_calls| tool_calls.is_empty())
        })
        .count();
    assert_eq!(
        semantically_blank, 0,
        "an assistant transcript row must contain text or structured tool calls"
    );
    let (transcript_status, transcript) = get_json(
        app,
        &format!("/sessions/{session_id}/transcript?scope=root_conversation&limit=20"),
        Some(auth.as_str()),
        &[],
    )
    .await;
    assert_eq!(
        transcript_status,
        StatusCode::OK,
        "root transcript: {transcript}"
    );
    let items = transcript["items"]
        .as_array()
        .expect("canonical transcript items");
    assert!(
        items.iter().any(|item| {
            item["role"].as_str() == Some("assistant")
                && item["content"].as_str() == Some(final_reply)
        }),
        "the downstream transcript API must retain the final answer: {transcript}"
    );
    let orphan_transcript_runs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM session_transcript_items AS transcript \
         LEFT JOIN agent_runs AS run \
           ON run.user_id = transcript.user_id \
          AND run.session_id = transcript.session_id \
          AND run.run_id = transcript.run_id \
         WHERE transcript.user_id = ? AND transcript.session_id = ? \
           AND transcript.run_id IS NOT NULL AND run.run_id IS NULL",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_one(pool)
    .await
    .expect("count orphan transcript run identities");
    assert_eq!(
        orphan_transcript_runs, 0,
        "every non-null transcript run_id must resolve to the same durable run tree"
    );

    cleanup_session_data(&ctx.shared_pool, user_id, &session_id).await;
    ctx.close().await;
}

/// Four live fanouts intentionally reuse the same group/slot labels across
/// two users and two sessions per user. The registry, stream projection, and
/// durable tree must remain scoped by ownership rather than by presentation
/// identifiers while successful and rejected-provider groups settle together.
pub async fn run_stream_concurrent_fanout_isolates_users_sessions_and_group_ids() {
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let app = &ctx.app;
    let pool = &ctx.pool;

    let (status,a_first_session)=post_json(app,"/sessions",Some(b.auth_header.as_str()),json!({"title":"fanout isolation A session 1","metadata":{"suite":"fanout_concurrent_isolation","full_llm_capture":true}})).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "create A first capture session: {a_first_session}"
    );
    let a_first_session_id = a_first_session["session_id"].as_str().unwrap().to_string();
    let (status, a_second_session) = post_json(
        app,
        "/sessions",
        Some(b.auth_header.as_str()),
        json!({
            "title": "fanout isolation A second session",
            "metadata": {"suite": "fanout_concurrent_isolation", "full_llm_capture": true}
        }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "create A second session: {a_second_session}"
    );
    let a_second_session_id = a_second_session["session_id"]
        .as_str()
        .expect("A second session_id")
        .to_string();

    let suffix = Uuid::new_v4().simple().to_string();
    let b_username = format!("prod_matrix_fanout_iso_{suffix}");
    let (status, registration) = post_json(
        app,
        "/auth/register",
        None,
        json!({
            "username": b_username,
            "email": format!("{b_username}@e2e.test"),
            "password": E2E_PASSWORD,
            "display_name": "Fanout isolation user B"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "register B: {registration}");
    let b_user_id = registration["user_id"]
        .as_str()
        .expect("B user_id")
        .to_string();
    let b_auth = format!(
        "Bearer {}",
        registration["access_token"]
            .as_str()
            .expect("B access token")
    );
    let mut b_session_ids = Vec::with_capacity(2);
    for ordinal in 1..=2 {
        let (status, session) = post_json(
            app,
            "/sessions",
            Some(b_auth.as_str()),
            json!({
                "title": format!("fanout isolation B session {ordinal}"),
                "metadata": {"suite": "fanout_concurrent_isolation", "full_llm_capture": true}
            }),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "create B session {ordinal}: {session}"
        );
        b_session_ids.push(
            session["session_id"]
                .as_str()
                .expect("B session_id")
                .to_string(),
        );
    }

    let cases = [
        ConcurrentFanoutCase {
            name: "a-one-success".to_string(),
            auth: b.auth_header.clone(),
            user_id: ctx.user_id.clone(),
            session_id: a_first_session_id.clone(),
            terminal: OnlineFanoutTerminal::Completed,
            final_reply: "A1 synthesized its two successful children once.".to_string(),
            child_provenance: "A1 child evidence belongs only to A1.".to_string(),
        },
        ConcurrentFanoutCase {
            name: "a-two-failure".to_string(),
            auth: b.auth_header.clone(),
            user_id: ctx.user_id.clone(),
            session_id: a_second_session_id.clone(),
            terminal: OnlineFanoutTerminal::Failed,
            final_reply: "A2 synthesized its two preserved failures once.".to_string(),
            child_provenance: "A2 private provider body marker.".to_string(),
        },
        ConcurrentFanoutCase {
            name: "b-one-empty-completion".to_string(),
            auth: b_auth.clone(),
            user_id: b_user_id.clone(),
            session_id: b_session_ids[0].clone(),
            terminal: OnlineFanoutTerminal::EmptyCompletion,
            final_reply: "B1 synthesized its two preserved failures once.".to_string(),
            child_provenance: "B1 private provider body marker.".to_string(),
        },
        ConcurrentFanoutCase {
            name: "b-two-success".to_string(),
            auth: b_auth.clone(),
            user_id: b_user_id.clone(),
            session_id: b_session_ids[1].clone(),
            terminal: OnlineFanoutTerminal::Completed,
            final_reply: "B2 synthesized its two successful children once.".to_string(),
            child_provenance: "B2 child evidence belongs only to B2.".to_string(),
        },
    ];
    let shared_group_id = "same-group-label-across-four-live-roots";
    let scripts = cases
        .iter()
        .flat_map(|case| concurrent_fanout_scripts(ctx, case, shared_group_id))
        .collect::<Vec<_>>();
    ctx.install_native_provider(&b.auth_header, scripts).await;
    let payloads = cases
        .iter()
        .map(|case| concurrent_fanout_payload(ctx, case))
        .collect::<Vec<_>>();
    let started = tokio::time::Instant::now();
    let responses =
        futures_util::future::join_all(cases.iter().zip(payloads).map(|(case, payload)| {
            stream_chat_full_with_timeout(app, case.auth.as_str(), payload, 20)
        }))
        .await;
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "four bounded fanouts exceeded the online concurrency budget"
    );

    for case in &cases {
        assert_native_delegation_without_auxiliary_selector(
            ctx,
            if case.terminal == OnlineFanoutTerminal::EmptyCompletion {
                2
            } else {
                1
            },
            &format!("Run the isolated fanout scenario {}.", case.name),
            &[
                (
                    "First isolated child",
                    &format!("{}: Return the first independent finding.", case.name),
                ),
                (
                    "Second isolated child",
                    &format!("{}: Return the second independent finding.", case.name),
                ),
            ],
        )
        .await;
    }

    let all_child_provenances = cases
        .iter()
        .map(|case| case.child_provenance.clone())
        .collect::<Vec<_>>();
    let mut evidence = Vec::with_capacity(cases.len());
    for (case, (status, raw_sse)) in cases.iter().zip(responses) {
        assert_eq!(status, StatusCode::OK, "{}: {raw_sse}", case.name);
        evidence.push(
            assert_concurrent_fanout_stream(
                ctx,
                case,
                shared_group_id,
                &all_child_provenances,
                &raw_sse,
            )
            .await,
        );
    }
    let all_run_ids = evidence
        .iter()
        .flat_map(|item| {
            std::iter::once(item.root_run_id.as_str())
                .chain(item.child_run_ids.iter().map(String::as_str))
        })
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        all_run_ids.len(),
        12,
        "four isolated roots plus eight slots require twelve unique run identities"
    );

    for (case, item) in cases.iter().zip(&evidence) {
        assert_concurrent_fanout_durability(pool, case, item).await;
        let foreign_auth = if case.user_id == ctx.user_id {
            b_auth.as_str()
        } else {
            b.auth_header.as_str()
        };
        let (status, body) = get_json(
            app,
            &format!("/chat/runs/{}", item.root_run_id),
            Some(foreign_auth),
            &[],
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "{}: a foreign user observed its root run: {body}",
            case.name
        );
    }

    cleanup_session_data(&ctx.shared_pool, &ctx.user_id, &a_first_session_id).await;
    cleanup_session_data(&ctx.shared_pool, &ctx.user_id, &a_second_session_id).await;
    for session_id in &b_session_ids {
        cleanup_session_data(&ctx.shared_pool, &b_user_id, session_id).await;
    }
    ctx.close().await;
}

/// Cancelling a live root while every fanout child is inside provider latency
/// must settle the already-accepted fixed group once. No delayed child may
/// publish success and the cancelled root must never advance to synthesis.
pub async fn run_stream_root_cancel_settles_slow_fanout_without_late_synthesis() {
    let journey_started = tokio::time::Instant::now();
    let phase = |name: &str| {
        eprintln!(
            "root_cancel_phase={name} elapsed_ms={}",
            journey_started.elapsed().as_millis()
        );
    };
    phase("bootstrap_started");
    let b = bootstrap().await;
    phase("bootstrap_completed");
    let ctx = &b.ctx;
    let app = &ctx.app;
    let auth = b.auth_header.clone();
    let user_id = ctx.user_id.clone();

    // Keep one lifecycle owner. The fixture drains its run/finalizer tasks
    // before deleting this session; deleting an extra session first can race
    // the child finalizers even after their durable status is visible.
    let session_id = ctx.session_id.clone();
    // Preserve the original journey's metadata and configured trace defaults,
    // rather than inheriting bootstrap's explicit full_llm_capture=false.
    let (status, session) = super::harness::put_json(
        app,
        &format!("/sessions/{session_id}"),
        Some(auth.as_str()),
        json!({
            "title": "slow fanout root cancel gate",
            "metadata": {"suite": "fanout_root_cancel_online"}
        }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "configure cancel session: {session}"
    );
    let forbidden_late_reply = "This synthesis must not appear after root cancellation.";
    let fixture_model = format!("mock-{}", ctx.suffix);
    let root_model = fixture_model.clone();
    let child_model = fixture_model.clone();
    let releases = ReleaseProviderGatesOnDrop(
        (0..3)
            .map(|_| std::sync::Arc::new(tokio::sync::Notify::new()))
            .collect::<Vec<_>>(),
    );
    let mut child_responses:Vec<_>=releases.0.iter().map(|release|ProviderResponse::Stream { content_type:"text/event-stream", chunks:vec![format!("data: {}\n\n",json!({"choices":[{"index":0,"delta":{"content":"late child output must be suppressed"}}]})).into_bytes(),format!("data: {}\n\n",json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})).into_bytes(),b"data: [DONE]\n\n".to_vec()],release_before_chunk:Some((0,release.clone())) }).collect();
    ctx.install_native_provider(&auth,vec![
        ProviderScript::new("cancel root exact requests",move |request|request.path=="/v1/chat/completions" && request.body["model"]==root_model && request.body["stream"]==true && delegation_assessment(&request.body).is_none() && request.body["messages"].as_array().is_some_and(|messages|messages.iter().any(|m|m["role"]=="user" && m["content"]=="Start three slow reviews; the user will cancel the live root.")),vec![native_search_response("slow-fanout-tool-search", &["agent_fanout", "agent"]),native_invoke_response(
                    "slow-fanout-before-root-cancel",
                    "agent_fanout",
                    json!({
                        "action": "start",
                        "group_id": "slow-fanout-root-cancel",
                        "title": "Slow fanout cancellation gate",
                        "target_count": 3,
                        "slots": [
                            {"id": "one", "description": "Slow child one", "prompt": "Return finding one."},
                            {"id": "two", "description": "Slow child two", "prompt": "Return finding two."},
                            {"id": "three", "description": "Slow child three", "prompt": "Return finding three."}
                        ],
                        "defaults": {"agent_type": "general-purpose"}
                    }),
                ),native_invoke_response("slow-fanout-wait","agent",json!({"action":"wait","timeout_ms":10000}))]),
        native_child_script(child_model.clone(),"Start three slow reviews; the user will cancel the live root.","Return finding one.",child_responses.remove(0)),
native_child_script(child_model.clone(),"Start three slow reviews; the user will cancel the live root.","Return finding two.",child_responses.remove(0)),
native_child_script(child_model.clone(),"Start three slow reviews; the user will cancel the live root.","Return finding three.",child_responses.remove(0)),
    ]).await;
    phase("provider_scripts_installed");
    let payload = json!({
        "message": "Start three slow reviews; the user will cancel the live root.","execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"},
        "session_id": session_id,
        "model_selection": seeded_model_selection(ctx),
        "context": {

        }
    });
    let started = tokio::time::Instant::now();
    let test_secret = std::env::var("ASTRA_TEST_E2E_SECRET").expect("bridge test secret");
    let request = Request::builder()
        .method("POST")
        .uri("/chat/stream")
        .header("authorization", auth.as_str())
        .header("content-type", "application/json")
        .header("x-astra-e2e-test-secret", test_secret)
        .body(Body::from(payload.to_string()))
        .expect("root cancellation stream request");
    phase("root_stream_requested");
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("root cancellation stream response");
    let stream_status = response.status();
    assert_eq!(stream_status, StatusCode::OK);
    phase("root_stream_opened");
    let mut stream = response.into_body().into_data_stream();
    let mut stream_bytes = Vec::new();

    // `agent_spawned` is emitted before activation and therefore cannot prove
    // that provider cancellation was exercised. Wait for the canonical live
    // progress signal emitted immediately before each child LLM call instead.
    let provider_entry_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let provider_child_ids = loop {
        let chunk = tokio::time::timeout_at(provider_entry_deadline, stream.next())
            .await
            .unwrap_or_else(|_| {
                let observed = parse_sse_events(&String::from_utf8_lossy(&stream_bytes));
                let progress: Vec<_> = observed.iter().filter(|event| event["type"] == "agent_progress")
                    .map(|event| (&event["agent_id"], &event["status"])).collect();
                let failures: Vec<_> = observed.iter().filter(|event| event["type"] == "tool_call_end" && event["success"] == false).collect();
                panic!("all fanout children must enter provider I/O before cancellation; progress={progress:?}; failures={failures:?}")
            })
            .expect("stream ended before all fanout children entered provider I/O")
            .expect("root cancellation stream chunk");
        stream_bytes.extend_from_slice(&chunk);
        let raw = String::from_utf8_lossy(&stream_bytes);
        let child_ids = parse_sse_events(raw.as_ref())
            .into_iter()
            .filter(|event| {
                event["type"].as_str() == Some("agent_progress")
                    && event["status"].as_str() == Some("llm_call_started")
            })
            .filter_map(|event| event["agent_id"].as_str().map(ToString::to_string))
            .collect::<std::collections::HashSet<_>>();
        if child_ids.len() == 3 {
            break child_ids;
        }
    };

    phase("children_entered_provider");
    let root_run_id: String = sqlx::query_scalar(
        "SELECT run_id FROM agent_runs \
         WHERE user_id = ? AND session_id = ? AND depth = 0 \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(&user_id)
    .bind(&session_id)
    .fetch_one(&ctx.pool)
    .await
    .expect("load live root run after provider entry");
    let child_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_runs \
         WHERE user_id = ? AND session_id = ? AND depth = 1",
    )
    .bind(&user_id)
    .bind(&session_id)
    .fetch_one(&ctx.pool)
    .await
    .expect("count provider-entered slow fanout children");
    assert_eq!(child_count, 3);
    assert_eq!(provider_child_ids.len(), 3);

    loop {
        let requests = ctx.native_provider_requests().await;
        let calls = requests
            .iter()
            .filter(|request| {
                request.body["stream"] == true && delegation_assessment(&request.body).is_none()
            })
            .collect::<Vec<_>>();
        let root = calls
            .iter()
            .filter(|request| {
                request.body["messages"].as_array().is_some_and(|messages| {
                    messages.iter().any(|m| {
                        m["role"] == "user"
                            && m["content"]
                                == "Start three slow reviews; the user will cancel the live root."
                    })
                })
            })
            .count();
        if root == 3 && calls.len() == 6 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < provider_entry_deadline,
            "three child HTTP requests and parent wait must enter before cancellation"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_native_delegation_without_auxiliary_selector(
        ctx,
        1,
        "Start three slow reviews; the user will cancel the live root.",
        &[
            ("Slow child one", "Return finding one."),
            ("Slow child two", "Return finding two."),
            ("Slow child three", "Return finding three."),
        ],
    )
    .await;

    phase("cancellation_requested");
    let (cancel_status, cancel_body) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        delete_json(
            app,
            &format!("/chat/runs/{root_run_id}"),
            Some(auth.as_str()),
        ),
    )
    .await
    .expect("root cancellation exceeded its bounded HTTP deadline");
    assert_eq!(
        cancel_status,
        StatusCode::OK,
        "cancel live fanout root: {cancel_body}"
    );
    assert_eq!(
        cancel_body["status"].as_str(),
        Some("cancellation_requested"),
        "a live owner acknowledges intent before executor convergence: {cancel_body}"
    );
    assert_eq!(
        cancel_body["execution_settled"].as_bool(),
        Some(false),
        "the HTTP receipt must not claim a terminal state before the live executor settles"
    );

    phase("cancellation_acknowledged");
    let stream_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match tokio::time::timeout_at(stream_deadline, stream.next()).await {
            Ok(Some(chunk)) => {
                stream_bytes.extend_from_slice(&chunk.expect("cancelled fanout stream chunk"));
            }
            Ok(None) => break,
            Err(_) => panic!("cancelled fanout stream did not terminate"),
        }
    }
    phase("root_stream_completed");
    drop(releases);
    let raw_sse = String::from_utf8_lossy(&stream_bytes).into_owned();
    assert_eq!(stream_status, StatusCode::OK, "cancelled stream: {raw_sse}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(15),
        "root cancellation did not bound the slow fanout"
    );
    let events = parse_sse_events(&raw_sse);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"].as_str() == Some("agent_spawned"))
            .count(),
        3,
        "all accepted slots must be projected exactly once: {raw_sse}"
    );
    let cancelled = events
        .iter()
        .filter(|event| event["type"].as_str() == Some("agent_cancelled"))
        .collect::<Vec<_>>();
    // The root waits for cancellation ownership transfer, while each child
    // commits its terminal asynchronously. Verify any live terminals here;
    // the exact all-child terminal contract belongs to durable replay below.
    assert!(
        cancelled.len() <= 3,
        "duplicate cancellation terminals: {raw_sse}"
    );
    assert!(
        cancelled.iter().all(|event| {
            event["reason"]
                .as_str()
                .is_some_and(|reason| !reason.trim().is_empty() && reason.contains("cancel"))
        }),
        "child cancellation provenance must remain explicit: {raw_sse}"
    );
    assert!(
        cancelled
            .iter()
            .all(|event| event["cancellation_origin"].as_str() == Some("user")),
        "root DELETE must project the canonical user origin for every provider-entered child: {raw_sse}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event["type"].as_str() == Some("text_delta")
                    && event["content"].as_str() == Some(forbidden_late_reply)
            })
            .count(),
        0,
        "a cancelled root must not advance to parent synthesis: {raw_sse}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event["type"].as_str() == Some("text_delta")
                    && event["content"].as_str() == Some("late child output must be suppressed")
            })
            .count(),
        0,
        "cancelled provider latency must not leak late child output: {raw_sse}"
    );

    let settlement_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let rows = loop {
        let rows = sqlx::query(
            "SELECT run_id, parent_run_id, root_run_id, depth, status \
             FROM agent_runs WHERE user_id = ? AND session_id = ? \
             ORDER BY depth ASC, run_id ASC",
        )
        .bind(&user_id)
        .bind(&session_id)
        .fetch_all(&ctx.pool)
        .await
        .expect("load cancelled fanout tree");
        if rows.len() == 4
            && rows
                .iter()
                .all(|row| row.get::<String, _>("status") == "cancelled")
        {
            break rows;
        }
        assert!(
            tokio::time::Instant::now() < settlement_deadline,
            "cancelled fanout tree did not settle exactly once: {rows:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    phase("durable_tree_settled");
    assert_eq!(rows.len(), 4, "cancelled durable fanout tree: {rows:?}");
    assert_eq!(
        rows.iter()
            .filter(|row| row.get::<i32, _>("depth") == 0)
            .count(),
        1
    );
    assert!(
        rows.iter()
            .filter(|row| row.get::<i32, _>("depth") == 1)
            .all(|row| {
                row.get::<Option<String>, _>("parent_run_id").as_deref()
                    == Some(root_run_id.as_str())
                    && row.get::<String, _>("root_run_id") == root_run_id
            })
    );
    let durable_child_ids = rows
        .iter()
        .filter(|row| row.get::<i32, _>("depth") == 1)
        .map(|row| row.get::<String, _>("run_id"))
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(durable_child_ids.len(), 3, "one durable run per fixed slot");
    let streamed_child_ids = cancelled
        .iter()
        .filter_map(|event| event["run_id"].as_str().map(ToString::to_string))
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        streamed_child_ids.len(),
        cancelled.len(),
        "live child cancellation identities must not repeat"
    );
    assert!(
        streamed_child_ids.is_subset(&durable_child_ids),
        "live terminal must belong to the durable fixed group"
    );
    phase("child_replay_started");
    let replay_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    for child_run_id in &durable_child_ids {
        let response = tokio::time::timeout_at(
            replay_deadline,
            app.clone().oneshot(
                Request::builder()
                    .uri(format!(
                        "/chat/runs/{child_run_id}/stream?last_index=0&replay_only=true"
                    ))
                    .header("authorization", auth.as_str())
                    .body(Body::empty())
                    .unwrap(),
            ),
        )
        .await
        .expect("cancelled-child replay response exceeded shared 10s deadline")
        .expect("replay exact cancelled child");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = tokio::time::timeout_at(
            replay_deadline,
            axum::body::to_bytes(response.into_body(), 1024 * 1024),
        )
        .await
        .expect("cancelled-child replay body exceeded shared 10s deadline")
        .expect("read exact cancelled child replay");
        let replay = parse_sse_events(&String::from_utf8_lossy(&bytes));
        let terminal: Vec<_> = replay
            .iter()
            .filter(|event| event["type"] == "run_finished")
            .collect();
        assert_eq!(
            terminal.len(),
            1,
            "one durable cancellation receipt for {child_run_id}: {replay:?}"
        );
        assert_eq!(terminal[0]["run_id"], child_run_id.as_str());
        assert_eq!(terminal[0]["status"], "cancelled");
        assert_eq!(terminal[0]["cancellation_origin"], "user");
        assert!(!replay.iter().any(|event| {
            event["type"] == "text_done"
                && event["full_text"]
                    .as_str()
                    .is_some_and(|text| text.contains("late child output must be suppressed"))
        }));
    }
    phase("child_replay_completed");
    let orphan_transcripts: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM session_transcript_items AS transcript \
         LEFT JOIN agent_runs AS run \
           ON run.user_id = transcript.user_id \
          AND run.session_id = transcript.session_id \
          AND run.run_id = transcript.run_id \
         WHERE transcript.user_id = ? AND transcript.session_id = ? \
           AND transcript.run_id IS NOT NULL AND run.run_id IS NULL",
    )
    .bind(&user_id)
    .bind(&session_id)
    .fetch_one(&ctx.pool)
    .await
    .expect("count cancelled fanout orphan transcript identities");
    assert_eq!(orphan_transcripts, 0);

    phase("fixture_close_started");
    ctx.close().await;
    phase("completed");
}

/// A canonical Work graph is not decorative: after the root creates it, a
/// text-only root response must not be able to end the turn while either of
/// two ordered tasks is ready. This crosses the current-source HTTP server, MatrixOne Work graph,
/// internal scheduler, primary-session attempt, settlement, root transcript,
/// and final SSE projection. No child model loop is needed merely because a
/// task was declared.
pub async fn run_stream_canonical_work_scheduler_prevents_decorative_plan() {
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let app = &ctx.app;
    let auth = &b.auth_header;
    let pool = &ctx.pool;
    let user_id = &ctx.user_id;

    // This journey owns no extra session: the bootstrap fixture already gives
    // it a fresh, owner-scoped session, and `ctx.close()` is its sole cleanup
    // owner. The scheduler contract is independent of creating a second
    // session, while a second lifecycle owner can race fixture teardown.
    let session_id = ctx.session_id.clone();

    let premature_reply = "Both tasks are already complete before the first attempt ran.";
    let second_premature_reply = "The second task is complete before its attempt ran.";
    let final_reply = "Both canonical tasks settled, and the verified result is ready.";
    let fixture_model = format!("mock-{}", ctx.suffix);
    ctx.install_native_provider(auth,vec![ProviderScript::new("run_stream_canonical_work_scheduler_prevents_decorative_plan",move |request|request.path=="/v1/chat/completions" && request.body["model"]==fixture_model && request.body["stream"]==true && request.body["messages"].as_array().is_some_and(|messages| messages.iter().any(|message|message["role"]=="user" && message["content"]=="Track this as one durable task and complete it.")),vec![ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"","reasoning_content":"","tool_calls":[provider_tool_call(
                            "create-canonical-work",
                            "start_work",
                            json!({
                                "goal": "Produce two ordered durable results",
                                "activation": "start",
                                "tasks": [
                                    {
                                        "objective": "Prepare the bounded result",
                                        "expected_result": "One durable prepared result"
                                    },
                                    {
                                        "objective": "Verify the prepared result",
                                        "expected_result": "One durable verified result"
                                    }
                                ]
                            })
                        )]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}})),ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":premature_reply,"reasoning_content":"","tool_calls":[]},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}})),ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"","reasoning_content":"","tool_calls":[provider_tool_call(
                            "prepare-canonical-result",
                            "introspect",
                            json!({"facet":"session"})
                        )]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}})),ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"","reasoning_content":"","tool_calls":[provider_tool_call(
                            "settle-canonical-task",
                            "settle_work_item",
                            json!({
                                "outcome": "delivered",
                                "summary": "The primary session prepared the durable result."
                            })
                        )]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}})),ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":second_premature_reply,"reasoning_content":"","tool_calls":[]},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}})),ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"","reasoning_content":"","tool_calls":[provider_tool_call(
                            "verify-canonical-result",
                            "introspect",
                            json!({"facet":"overview"})
                        )]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}})),ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"","reasoning_content":"","tool_calls":[provider_tool_call(
                            "settle-canonical-verification",
                            "settle_work_item",
                            json!({
                                "outcome": "delivered",
                                "summary": "The primary session verified the durable result."
                            })
                        )]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}})),ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":final_reply,"reasoning_content":"","tool_calls":[]},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}}))])]).await;
    let (status, raw_sse) = stream_chat_full(
        app,
        auth,
        json!({
            "message": "Track this as one durable task and complete it.",
        "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"},
            "session_id": &session_id,
            "model_selection": seeded_model_selection(ctx),
            "context": {

            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "chat/stream: {raw_sse}");
    let events = parse_sse_events(&raw_sse);
    let start_receipt = captured_tool_receipt(
        ctx,
        &events,
        "Track this as one durable task and complete it.",
        "start_work",
        "create-canonical-work",
        true,
    )
    .await;
    let declared_tasks = start_receipt["declared_tasks"]
        .as_array()
        .unwrap_or_else(|| panic!("start receipt omitted task identities: {raw_sse}"));
    assert_eq!(
        declared_tasks.len(),
        2,
        "the server must issue one identity receipt per semantic task: {raw_sse}"
    );
    let declared_ids = declared_tasks
        .iter()
        .map(|task| {
            assert_eq!(task["item_revision"], 1, "initial receipt: {raw_sse}");
            task["item_id"]
                .as_str()
                .filter(|id| !id.trim().is_empty())
                .unwrap_or_else(|| panic!("server issued an empty task identity: {raw_sse}"))
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        declared_ids.len(),
        declared_tasks.len(),
        "the server must issue distinct task identities: {raw_sse}"
    );
    let initial_board = &start_receipt["task_board_update"];
    assert_eq!(
        initial_board["schema_version"], 1,
        "the start receipt must carry a versioned live-board snapshot: {raw_sse}"
    );
    assert_eq!(
        initial_board["kind"], "snapshot",
        "start receipt: {raw_sse}"
    );
    let initial_board_tasks = initial_board["tasks"]
        .as_array()
        .unwrap_or_else(|| panic!("start receipt omitted live-board tasks: {raw_sse}"));
    // The canonical board snapshot includes its synthetic root alongside the
    // declared task items. Validate by item identity rather than array
    // position so the lifecycle projection can evolve without weakening the
    // two task obligations.
    assert_eq!(
        initial_board_tasks.len(),
        declared_tasks.len() + 1,
        "start receipt must include the canonical root plus declared tasks: {raw_sse}"
    );
    let board_task = |item_id: &str| {
        initial_board_tasks
            .iter()
            .find(|task| task["item_id"].as_str() == Some(item_id))
            .unwrap_or_else(|| panic!("missing board item {item_id}: {raw_sse}"))
    };
    let root_board_task = board_task("root");
    assert_eq!(root_board_task["execution_status"], "not_started");
    assert_eq!(root_board_task["delivery_status"], "unreported");
    let first_declared_id = declared_tasks[0]["item_id"]
        .as_str()
        .expect("first declared task identity");
    let second_declared_id = declared_tasks[1]["item_id"]
        .as_str()
        .expect("second declared task identity");
    let first_board_task = board_task(first_declared_id);
    let second_board_task = board_task(second_declared_id);
    assert_eq!(
        first_board_task["execution_status"], "running",
        "the first durable task must be visible as active before the next model round: {raw_sse}"
    );
    assert_eq!(first_board_task["delivery_status"], "unreported");
    assert_eq!(
        second_board_task["execution_status"], "not_started",
        "the second durable task must be visible immediately, not discovered by a later poll: {raw_sse}"
    );
    assert_eq!(second_board_task["delivery_status"], "unreported");
    let first_settlement = captured_tool_receipt(
        ctx,
        &events,
        "Track this as one durable task and complete it.",
        "settle_work_item",
        "settle-canonical-task",
        true,
    )
    .await;
    let first_delta = &first_settlement["task_board_update"];
    assert_eq!(first_delta["kind"], "upsert", "first settlement: {raw_sse}");
    let first_delta_tasks = first_delta["tasks"]
        .as_array()
        .unwrap_or_else(|| panic!("first settlement omitted live-board transitions: {raw_sse}"));
    assert_eq!(
        first_delta_tasks.len(),
        declared_tasks.len() + 1,
        "settlement must publish the complete canonical board: {raw_sse}"
    );
    assert_eq!(first_delta["work_id"], initial_board["work_id"]);
    assert_eq!(first_delta["branch_id"], initial_board["branch_id"]);
    let settled_board_task = |item_id: &str| {
        first_delta_tasks
            .iter()
            .find(|task| task["item_id"].as_str() == Some(item_id))
            .unwrap_or_else(|| panic!("settlement omitted board item {item_id}: {raw_sse}"))
    };
    assert_eq!(
        settled_board_task("root")["execution_status"],
        "not_started"
    );
    assert_eq!(settled_board_task("root")["delivery_status"], "unreported");
    let settled_first = settled_board_task(first_declared_id);
    assert_eq!(settled_first["execution_status"], "completed");
    assert_eq!(settled_first["delivery_status"], "delivered");
    let settled_second = settled_board_task(second_declared_id);
    assert_eq!(
        settled_second["execution_status"], "running",
        "the successor must become visible in the same durable settlement receipt: {raw_sse}"
    );
    assert_eq!(settled_second["delivery_status"], "unreported");
    let runnable_items = start_receipt["runnable_items"]
        .as_array()
        .unwrap_or_else(|| panic!("start receipt omitted runnable tasks: {raw_sse}"));
    assert_eq!(
        runnable_items,
        &declared_tasks[..1],
        "ordered task lists must expose only their first server-issued task as initially runnable: {raw_sse}"
    );
    let visible_texts = events
        .iter()
        .filter(|event| event["type"].as_str() == Some("text_delta"))
        .filter_map(|event| event["content"].as_str())
        .collect::<Vec<_>>();
    assert!(
        !visible_texts.contains(&premature_reply),
        "root text cannot claim delivery while the durable queue is ready: {raw_sse}"
    );
    assert!(
        !visible_texts.contains(&second_premature_reply),
        "root text cannot skip the second dependency-ready task: {raw_sse}"
    );
    assert!(
        visible_texts.contains(&final_reply),
        "only the post-settlement root synthesis may reach the user: {raw_sse}"
    );
    let scheduler_position = events
        .iter()
        .position(|event| {
            event["type"].as_str() == Some("tool_call")
                && event["tool_call"]["function"]["name"].as_str() == Some("run_next_work_item")
        })
        .unwrap_or_else(|| panic!("missing internal Work scheduler dispatch: {raw_sse}"));
    let final_position = events
        .iter()
        .position(|event| {
            event["type"].as_str() == Some("text_delta")
                && event["content"].as_str() == Some(final_reply)
        })
        .expect("final post-settlement root synthesis");
    assert!(
        scheduler_position < final_position,
        "scheduler dispatch must precede the final root synthesis: {raw_sse}"
    );

    let task_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM work_item_revisions r \
         JOIN work_branches b ON b.owner_id = r.owner_id AND b.work_id = r.work_id \
         WHERE r.owner_id = ? AND b.session_id = ? \
           AND r.item_kind = 'task' AND r.declaration_state = 'active'",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_one(pool)
    .await
    .expect("count canonical task revisions");
    assert_eq!(task_count, 2, "both tasks must be durably declared");
    let settlement_rows = sqlx::query(
        "SELECT s.outcome, s.summary_text, s.status \
         FROM work_item_attempts s \
         JOIN work_branches b \
           ON b.owner_id = s.owner_id AND b.work_id = s.work_id AND b.branch_id = s.branch_id \
         WHERE s.owner_id = ? AND b.session_id = ?",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_all(pool)
    .await
    .expect("load canonical task settlement");
    assert_eq!(
        settlement_rows.len(),
        2,
        "each task must settle exactly once"
    );
    assert!(
        settlement_rows.iter().all(|row| {
            row.get::<String, _>("outcome") == "delivered"
                && row.get::<String, _>("status") == "completed"
                && row
                    .get::<String, _>("summary_text")
                    .contains("durable result")
        }),
        "primary-session settlement must be persisted rather than inferred from root prose"
    );
    let execution_carriers: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT s.executor_run_id) FROM work_item_attempts s
         JOIN work_branches b
           ON b.owner_id = s.owner_id AND b.work_id = s.work_id AND b.branch_id = s.branch_id
         WHERE s.owner_id = ? AND b.session_id = ?",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_one(pool)
    .await
    .expect("count attempt execution carriers");
    assert_eq!(
        execution_carriers, 1,
        "ordered task attempts should stay in one primary model loop"
    );
    let child_runs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_runs
         WHERE user_id = ? AND session_id = ? AND parent_run_id IS NOT NULL",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_one(pool)
    .await
    .expect("count child runs");
    assert_eq!(
        child_runs, 0,
        "declaring and completing ordered tasks must not construct a child model loop"
    );

    ctx.close().await;
}

/// A visible plan is not consent to execute it. A typed deferred activation
/// persists the graph without creating an attempt or letting the host's
/// completion guard synthesize a hidden dispatch.
pub async fn run_stream_deferred_work_does_not_start_an_attempt() {
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let app = &ctx.app;
    let auth = &b.auth_header;
    let pool = &ctx.pool;
    let user_id = &ctx.user_id;

    let (status, session) = post_json(
        app,
        "/sessions",
        Some(auth.as_str()),
        json!({
            "title": "deferred canonical Work online gate",
            "metadata": {"suite": "canonical_work_deferred"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create session: {session}");
    let session_id = session["session_id"]
        .as_str()
        .expect("session_id")
        .to_string();
    let final_reply = "The durable plan is ready; execution has not started.";
    let fixture_model = format!("mock-{}", ctx.suffix);
    ctx.install_native_provider(auth,vec![ProviderScript::new("run_stream_deferred_work_does_not_start_an_attempt",move |request|request.path=="/v1/chat/completions" && request.body["model"]==fixture_model && request.body["stream"]==true && request.body["messages"].as_array().is_some_and(|messages| messages.iter().any(|message|message["role"]=="user" && message["content"]=="Create a visible plan, but do not begin execution yet.")),vec![ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"","reasoning_content":"","tool_calls":[provider_tool_call(
                            "create-deferred-work",
                            "start_work",
                            json!({
                                "goal": "Prepare two bounded evidence tracks",
                                "activation": "defer",
                                "tasks": [
                                    {
                                        "objective": "Inspect the public surface",
                                        "expected_result": "One cited surface finding"
                                    },
                                    {
                                        "objective": "Inspect the direct route",
                                        "expected_result": "One cited route finding"
                                    }
                                ]
                            })
                        )]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}})),ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":final_reply,"reasoning_content":"","tool_calls":[]},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}}))])]).await;
    let (status, raw_sse) = stream_chat_full(
        app,
        auth,
        json!({
            "message": "Create a visible plan, but do not begin execution yet.",
        "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"},
            "session_id": &session_id,
            "model_selection": seeded_model_selection(ctx),
            "context": {

            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "chat/stream: {raw_sse}");
    let events = parse_sse_events(&raw_sse);
    assert!(
        events.iter().any(|event| {
            event["type"].as_str() == Some("text_delta")
                && event["content"].as_str() == Some(final_reply)
        }),
        "deferred Work must allow the truthful acknowledgement to finish: {raw_sse}"
    );
    assert!(
        events.iter().all(|event| {
            event["type"].as_str() != Some("tool_call")
                || event["tool_call"]["function"]["name"].as_str() != Some("run_next_work_item")
        }),
        "deferred Work must not synthesize an execution dispatch: {raw_sse}"
    );
    let attempt_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM work_item_attempts a
         JOIN work_branches b
           ON b.owner_id = a.owner_id AND b.work_id = a.work_id AND b.branch_id = a.branch_id
         WHERE a.owner_id = ? AND b.session_id = ?",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_one(pool)
    .await
    .expect("count deferred Work attempts");
    assert_eq!(attempt_count, 0, "deferred Work owns no execution attempt");
    let ready_task_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM work_item_revisions r
         JOIN work_branches b ON b.owner_id = r.owner_id AND b.work_id = r.work_id
         WHERE r.owner_id = ? AND b.session_id = ?
           AND r.item_kind = 'task' AND r.declaration_state = 'active'",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_one(pool)
    .await
    .expect("count deferred Work tasks");
    assert_eq!(ready_task_count, 2, "the deferred graph remains durable");

    cleanup_session_data(&ctx.shared_pool, user_id, &session_id).await;
    ctx.close().await;
}

/// Unhappy-path companion to the structured fan-in gate. Provider failure in
/// every child remains one fixed-size terminal group: no replacement agents,
/// no per-child parent analysis, and one synthesis over the preserved causes.
pub async fn run_stream_failed_fanout_settles_once_without_orphaning_children() {
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let app = &ctx.app;
    let auth = &b.auth_header;
    let pool = &ctx.pool;
    let user_id = &ctx.user_id;

    let (status, session) = post_json(
        app,
        "/sessions",
        Some(auth.as_str()),
        json!({
            "title": "failed structured fan-in online gate",
            "metadata": {"suite": "structured_fanout_failure_online", "full_llm_capture": true}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create session: {session}");
    let session_id = session["session_id"]
        .as_str()
        .expect("session_id")
        .to_string();
    let final_reply = "One parent synthesis disclosed all three failed child causes.";
    let fixture_model = format!("mock-{}", ctx.suffix);
    let releases =
        ReleaseProviderGatesOnDrop(vec![std::sync::Arc::new(tokio::sync::Notify::new())]);
    let root_model = fixture_model.clone();
    let child_model = fixture_model.clone();
    ctx.install_native_provider(auth,vec![
        ProviderScript::new("actual parent fanout execution",move |request| request.path=="/v1/chat/completions" && request.body["model"]==root_model && request.body["stream"]==true && delegation_assessment(&request.body).is_none() && request.body["messages"].as_array().is_some_and(|messages|messages.iter().any(|message|message["role"]=="user" && message["content"]=="Run three reviews and preserve every failure cause.")),vec![
                    native_search_response("online-failed-fanout-search", &["agent_fanout", "agent"]),
                    native_invoke_response(
                        "online-failed-fanout-start",
                        "agent_fanout",
                        json!({
                            "action": "start",
                            "group_id": "online-failed-review-group",
                            "title": "Online failed three-way review",
                            "target_count": 3,
                            "slots": [
                                {"id": "storage", "description": "Failed storage review", "prompt": "Inspect storage."},
                                {"id": "runtime", "description": "Failed runtime review", "prompt": "Inspect runtime."},
                                {"id": "journey", "description": "Failed journey review", "prompt": "Inspect journey."}
                            ],
                            "defaults": {"agent_type": "general-purpose"}
                        }),
                    ),
                    gated_native_delta(
                        json!({"tool_calls":[{"index":0,"id":"online-failed-fanout-wait","type":"function","function":{"name":"invoke_tool","arguments":json!({"name":"agent","arguments":{"action":"wait","timeout_ms":10000}}).to_string()}}]}),
                        "tool_calls", releases.0[0].clone(),
                    ), native_text_response(final_reply)]),
        native_child_script(child_model.clone(),"Run three reviews and preserve every failure cause.","Inspect storage.",ProviderResponse::Json {status:StatusCode::BAD_REQUEST,body:json!({"error":{"message":"private failed child marker"}})}),
native_child_script(child_model.clone(),"Run three reviews and preserve every failure cause.","Inspect runtime.",ProviderResponse::Json {status:StatusCode::BAD_REQUEST,body:json!({"error":{"message":"private failed child marker"}})}),
native_child_script(child_model.clone(),"Run three reviews and preserve every failure cause.","Inspect journey.",ProviderResponse::Json {status:StatusCode::BAD_REQUEST,body:json!({"error":{"message":"private failed child marker"}})}),
    ]).await;
    let payload = json!({
        "message": "Run three reviews and preserve every failure cause.",
        "execution_policy": {"turn_intent":"fixed_default","skill_auto_route":"disabled"},
        "session_id": &session_id,
        "model_selection": seeded_model_selection(ctx),
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let response = tokio::time::timeout_at(
        deadline,
        app.clone().oneshot(
            Request::builder()
                .method("POST")
                .uri("/chat/stream")
                .header("authorization", auth.as_str())
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        ),
    )
    .await
    .expect("bounded stream admission")
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut bytes = Vec::new();
    // Independent child failures can arrive across provider rounds. Hold the
    // third response until all real terminals arrive so this finite script
    // tests one synthesis over the whole group, not scheduler timing. An
    // agent wait is an input observation, not an all-children completion fence.
    loop {
        let chunk = tokio::time::timeout_at(deadline, stream.next())
            .await
            .unwrap_or_else(|_| {
                let mut counts = std::collections::BTreeMap::new();
                for event in parse_sse_events(&String::from_utf8_lossy(&bytes)) {
                    if let Some(kind) = event["type"].as_str() {
                        *counts.entry(kind.to_string()).or_insert(0_usize) += 1;
                    }
                }
                panic!("bounded child failure delivery; observed SSE event counts: {counts:?}");
            })
            .expect("live stream before child failures")
            .unwrap();
        bytes.extend_from_slice(&chunk);
        let events = parse_sse_events(&String::from_utf8_lossy(&bytes));
        // Observe actual terminals, not only the desired outcome. Otherwise
        // an unexpected interruption or cancellation is hidden as a timeout.
        let terminals = events
            .iter()
            .filter(|event| {
                matches!(
                    event["type"].as_str(),
                    Some(
                        "agent_failed"
                            | "agent_completed"
                            | "agent_interrupted"
                            | "agent_cancelled"
                    )
                )
            })
            .map(|event| (event["agent_id"].clone(), event["type"].clone()))
            .collect::<Vec<_>>();
        assert!(
            terminals.iter().all(|(_, kind)| kind == "agent_failed"),
            "provider rejection produced unexpected child terminals: {terminals:?}"
        );
        if terminals.len() >= 3 {
            break;
        }
    }
    releases.0[0].notify_one();
    while let Some(chunk) = tokio::time::timeout_at(deadline, stream.next())
        .await
        .expect("bounded parent synthesis")
    {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    let raw_sse = String::from_utf8(bytes).unwrap();
    assert_native_delegation_without_auxiliary_selector(
        ctx,
        1,
        "Run three reviews and preserve every failure cause.",
        &[
            ("Failed storage review", "Inspect storage."),
            ("Failed runtime review", "Inspect runtime."),
            ("Failed journey review", "Inspect journey."),
        ],
    )
    .await;
    let events = parse_sse_events(&raw_sse);
    let root_run_id = events
        .iter()
        .find(|event| event["type"].as_str() == Some("session_info"))
        .and_then(|event| event["run_id"].as_str())
        .expect("root run id")
        .to_string();
    let failed_positions = events
        .iter()
        .enumerate()
        .filter(|(_, event)| event["type"].as_str() == Some("agent_failed"))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    assert_eq!(
        failed_positions.len(),
        3,
        "each failed child gets one terminal projection: {raw_sse}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event["type"].as_str() == Some("agent_live_event")
                    && event["event_kind"].as_str() == Some("agent_terminated")
                    && event["termination"].as_str() == Some("failed")
            })
            .count(),
        3,
        "the workbench live lane also gets one failed terminal per child"
    );
    let final_positions = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"].as_str() == Some("text_delta")
                && event["content"].as_str() == Some(final_reply)
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    assert_eq!(
        final_positions.len(),
        1,
        "one failed-group synthesis: {raw_sse}"
    );
    assert!(
        failed_positions
            .iter()
            .all(|position| *position < final_positions[0]),
        "parent analyzed before the failed group settled: {raw_sse}"
    );
    let aggregate = captured_tool_receipt(
        ctx,
        &events,
        "Run three reviews and preserve every failure cause.",
        "agent_fanout",
        "online-failed-fanout-start",
        false,
    )
    .await;
    assert_eq!(aggregate["target_count"], 3, "{aggregate}");
    assert_eq!(aggregate["status"], "started");
    let launched = aggregate["agents"].as_array().unwrap();
    assert_eq!(launched.len(), 3);
    assert_eq!(
        launched
            .iter()
            .map(|child| child["slot_index"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    let children = captured_synthesis_children(
        ctx,
        &root_run_id,
        "Run three reviews and preserve every failure cause.",
        final_reply,
        &events,
    )
    .await;
    assert_eq!(children.len(), 3);
    assert!(children.iter().all(|child| child["status"] == "failed"));
    assert_eq!(
        children
            .iter()
            .map(|child| (
                child["agent_id"].as_str().unwrap(),
                child["run_id"].as_str().unwrap()
            ))
            .collect::<std::collections::HashSet<_>>(),
        launched
            .iter()
            .map(|child| (
                child["agent_id"].as_str().unwrap(),
                child["run_id"].as_str().unwrap()
            ))
            .collect::<std::collections::HashSet<_>>()
    );
    assert!(
        children
            .iter()
            .all(|child| child["error"].as_str().is_some_and(|error| error
                .contains("[invalid_request] Model provider rejected the request (HTTP 400)"))),
        "failure provenance was lost: {children:?}"
    );

    assert!(!raw_sse.contains("private failed child marker"));
    assert!(
        !json!(children)
            .to_string()
            .contains("private failed child marker")
    );
    let durable_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let terminal: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_runs WHERE user_id = ? AND session_id = ? \
             AND status IN ('completed', 'failed')",
        )
        .bind(user_id)
        .bind(&session_id)
        .fetch_one(pool)
        .await
        .unwrap_or(0);
        if terminal == 4 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < durable_deadline,
            "failed run tree did not settle: {terminal}/4"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let runs = sqlx::query(
        "SELECT run_id, parent_run_id, root_run_id, depth, status FROM agent_runs \
         WHERE user_id = ? AND session_id = ? ORDER BY depth ASC, run_id ASC",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_all(pool)
    .await
    .expect("failed durable run tree");
    assert_eq!(runs.len(), 4, "{runs:?}");
    assert!(
        runs.iter()
            .filter(|run| run.get::<i32, _>("depth") == 1)
            .all(|run| {
                run.get::<String, _>("status") == "failed"
                    && run.get::<Option<String>, _>("parent_run_id").as_deref()
                        == Some(root_run_id.as_str())
                    && run.get::<String, _>("root_run_id") == root_run_id
            })
    );
    let reconciliations: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_events WHERE user_id = ? AND session_id = ? \
         AND event_type = 'runtime_reconciliation'",
    )
    .bind(user_id)
    .bind(&session_id)
    .fetch_one(pool)
    .await
    .expect("count failure reconciliations");
    assert_eq!(reconciliations, 0);

    cleanup_session_data(&ctx.shared_pool, user_id, &session_id).await;
    ctx.close().await;
}

/// B2: Core events (user_query, llm_response) and context_trace_signal are persisted
/// to agent_events after stream_chat completes.
pub async fn run_stream_context_trace_persistence() {
    for continuation in [false, true] {
        stream_context_trace_and_restore(continuation).await;
    }
}

#[derive(Clone, Default)]
struct HistoryMetadataReads(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl tracing::field::Visit for HistoryMetadataReads {
    fn record_str(&mut self, field: &tracing::field::Field, sql: &str) {
        if field.name() == "db.statement"
            && sql.contains("FROM conversation_manifest_nodes")
            && !sql.contains("content_json")
        {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for HistoryMetadataReads {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "sqlx::query" {
            event.record(&mut self.clone());
        }
    }
}

pub async fn run_idle_continuation() {
    use astra_services::{
        AcquireWriterAndReserveTurnOutcome, AcquireWriterOutcome, SessionContextCoordinator,
    };
    use astra_turn_types::{
        ActorContextV1, ActorKindV1, AuthorityEpochsV1, CANONICAL_TURN_DELTA_SCHEMA_VERSION,
        CanonicalDeltaModeV1, CanonicalTurnDeltaV1, CoordinatorMutationV1,
        DEFAULT_CONVERSATION_BRANCH_ID, SessionCursorV1, SessionKeyV1, SessionSurfaceV1,
    };
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let auth = Some(b.auth_header.as_str());
    let key = SessionKeyV1::owner_session(
        "server",
        &ctx.user_id,
        &ctx.session_id,
        DEFAULT_CONVERSATION_BRANCH_ID,
    );
    let coordinator =
        astra_services::DatabaseSessionContextCoordinator::new(ctx.shared_pool.clone());
    let actor = ActorContextV1::owner_user(
        &ctx.user_id,
        "checkpoint-fixture",
        ActorKindV1::Server,
        SessionSurfaceV1::Server,
        None,
        AuthorityEpochsV1::default(),
    );
    let mut cursor = None;
    let mut first_root = String::new();
    let evidence = format!(
        "{} OLD-EVIDENCE-AT-END",
        "archived assistant output. ".repeat(12_000)
    );
    for turn in 1..=6 {
        let admission = coordinator
            .acquire_writer_and_reserve_turn(
                &key,
                cursor.as_ref(),
                &actor,
                std::time::Duration::from_secs(60),
                &format!("checkpoint-writer-{turn}"),
                &format!("checkpoint-turn-{turn}"),
                None,
            )
            .await
            .unwrap();
        let AcquireWriterAndReserveTurnOutcome::Ready { reservation, .. } = admission else {
            panic!("unexpected admission: {admission:?}");
        };
        let delta = CanonicalTurnDeltaV1 {
            schema_version: CANONICAL_TURN_DELTA_SCHEMA_VERSION,
            mode: CanonicalDeltaModeV1::Append,
            completed_turn: turn,
            journal_event_seq: u64::from(turn),
            conversation_seq: u64::from(turn),
            compaction_generation: 0,
            config_version_id: None,
            logical_segments: vec![vec![
                json!({"role":"user", "content":format!("Keep constraint {turn}")}),
                json!({"role":"assistant", "content":if turn == 1 { &evidence } else { "Recorded." }}),
            ]],
        };
        let result = coordinator
            .commit_turn_and_release_writer(
                &reservation,
                delta,
                &format!("checkpoint-commit-{turn}"),
            )
            .await
            .unwrap();
        let CoordinatorMutationV1::Applied { cursor: committed } = result else {
            panic!("unexpected canonical result: {result:?}");
        };
        if turn == 1 {
            first_root.clone_from(&committed.canonical_root_hash);
        }
        cursor = Some(committed);
    }
    let old = cursor.unwrap();
    let path = format!("/sessions/{}/continuation-checkpoint", ctx.session_id);
    let (unauthorized, _) = post_json(&ctx.app, &path, None, json!({})).await;
    assert_eq!(unauthorized, StatusCode::UNAUTHORIZED);
    let busy = coordinator
        .acquire_writer(
            &key,
            Some(&old),
            &actor,
            std::time::Duration::from_secs(60),
            "checkpoint-busy-writer",
        )
        .await
        .unwrap();
    let AcquireWriterOutcome::Acquired(lease) = busy else {
        panic!("expected writer, got {busy:?}");
    };
    let (busy_status, _) = post_json(&ctx.app, &path, auth, json!({})).await;
    assert_eq!(busy_status, StatusCode::CONFLICT);
    assert_eq!(
        coordinator.load_head(&key).await.unwrap().unwrap().cursor,
        old
    );
    coordinator.release_writer(&lease).await.unwrap();
    let event_count = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM agent_events WHERE user_id=? AND session_id=?",
        )
        .bind(&ctx.user_id)
        .bind(&ctx.session_id)
        .fetch_one(&ctx.pool)
        .await
        .unwrap()
    };
    let before = event_count().await;
    let (status, saved) = post_json(&ctx.app, &path, auth, json!({})).await;
    assert_eq!(status, StatusCode::OK, "{saved}");
    let saved: SessionCursorV1 = serde_json::from_value(saved).unwrap();
    assert_eq!(saved.completed_turn, old.completed_turn);
    assert_eq!(saved.compaction_generation, old.compaction_generation + 1);
    let (repeat_status, repeated) = post_json(&ctx.app, &path, auth, json!({})).await;
    assert_eq!(repeat_status, StatusCode::OK);
    assert_eq!(repeated, serde_json::to_value(&saved).unwrap());
    assert_eq!(event_count().await, before);
    let (resume_status, resumed) = post_json(
        &ctx.app,
        &format!("/sessions/{}/resume?continuation_only=true", ctx.session_id),
        auth,
        json!({}),
    )
    .await;
    assert_eq!(resume_status, StatusCode::OK, "{resumed}");
    let bundle: astra_turn_types::ResumeBundleV1 =
        serde_json::from_value(resumed["resume_bundle"].clone()).unwrap();
    assert_eq!(bundle.cursor, saved);
    assert!(bundle.validates_root());
    let content = serde_json::to_string(&bundle.conversation_messages).unwrap();
    assert!(content.len() < 32_000);
    assert!(content.contains("Keep constraint 1"));
    assert!(content.contains(&format!(
        "context-history/manifest-{}",
        old.canonical_root_hash
    )));
    assert!(!content.contains("OLD-EVIDENCE-AT-END"));
    let workspace = tempfile::tempdir().unwrap();
    let executor = |owner: &str, session: &str| {
        let mut executor = astra_runtime::server::runtime_tool_executor::RuntimeToolExecutor::new(
            workspace.path().to_path_buf(),
            owner.to_owned(),
            session.to_owned(),
            None,
            None,
        );
        executor.set_service_pool(ctx.shared_pool.clone());
        executor
    };
    let args = json!({
        "artifact": format!("artifact://session/context-history/manifest-{}", old.canonical_root_hash),
        "offset": evidence.len() - 1024,
        "max_bytes": 2048,
    });
    let recovered = executor(&ctx.user_id, &ctx.session_id)
        .execute_with_metadata("introspect", &args)
        .await;
    assert!(!recovered.is_error, "{recovered:?}");
    assert!(recovered.output.contains("OLD-EVIDENCE-AT-END"));
    let denied = executor("other-owner", &ctx.session_id)
        .execute_with_metadata("introspect", &args)
        .await;
    assert!(denied.is_error);
    assert!(!denied.output.contains("OLD-EVIDENCE-AT-END"));

    // Push the pin more than a batch away from the original source. An
    // ordinary append at the batch boundary is the exact predecessor of the
    // next replacement, so it cannot be substituted with the first node of
    // that generation.
    let mut append_root = None;
    let mut pin = saved.clone();
    for generation in 2..=100 {
        let mut head = coordinator.load_head(&key).await.unwrap().unwrap();
        if generation == 69 {
            let admission = coordinator
                .acquire_writer_and_reserve_turn(
                    &key,
                    Some(&head.cursor),
                    &actor,
                    std::time::Duration::from_secs(60),
                    "checkpoint-append-writer",
                    "checkpoint-append-turn",
                    None,
                )
                .await
                .unwrap();
            let AcquireWriterAndReserveTurnOutcome::Ready { reservation, .. } = admission else {
                panic!("unexpected admission: {admission:?}");
            };
            let delta = CanonicalTurnDeltaV1 {
                schema_version: CANONICAL_TURN_DELTA_SCHEMA_VERSION,
                mode: CanonicalDeltaModeV1::Append,
                completed_turn: head.cursor.completed_turn + 1,
                journal_event_seq: head.cursor.journal_event_seq + 1,
                conversation_seq: head.cursor.conversation_seq + 1,
                compaction_generation: head.cursor.compaction_generation,
                config_version_id: None,
                logical_segments: vec![vec![
                    json!({"role":"user", "content":"Intervening append"}),
                ]],
            };
            let result = coordinator
                .commit_turn_and_release_writer(&reservation, delta, "checkpoint-append-commit")
                .await
                .unwrap();
            let CoordinatorMutationV1::Applied { cursor } = result else {
                panic!("unexpected canonical result: {result:?}");
            };
            append_root = Some(cursor.canonical_root_hash);
            head = coordinator.load_head(&key).await.unwrap().unwrap();
        }
        pin = coordinator
            .save_idle_continuation(
                &head,
                Some(bundle.conversation_messages.clone()),
                256 * 1024,
            )
            .await
            .unwrap();
    }
    assert_eq!(pin.compaction_generation, 100);
    let (fork_status, fork) = post_json(
        &ctx.app,
        &format!("/sessions/{}/forks", ctx.session_id),
        auth,
        json!({"idempotency_key":"checkpoint-fork", "expected_parent_cursor": pin, "reason":"continue from checkpoint"}),
    ).await;
    assert!(fork_status.is_success(), "{fork_status}: {fork}");
    let fork_id = fork["fork_id"].as_str().unwrap();
    let child = fork["child_key"]["session_id"].as_str().unwrap();
    let (activate_status, activated) = post_json(
        &ctx.app,
        &format!(
            "/sessions/{}/forks/{fork_id}/activate-for-continuation",
            ctx.session_id
        ),
        auth,
        json!({}),
    )
    .await;
    assert!(
        activate_status.is_success(),
        "{activate_status}: {activated}"
    );
    let (resume_status, resumed) = post_json(
        &ctx.app,
        &format!("/sessions/{child}/resume?continuation_only=true"),
        auth,
        json!({}),
    )
    .await;
    assert_eq!(resume_status, StatusCode::OK, "{resumed}");
    let fork_bundle: astra_turn_types::ResumeBundleV1 =
        serde_json::from_value(resumed["resume_bundle"].clone()).unwrap();
    assert!(fork_bundle.validates_root());
    assert!(fork_bundle.conversation_messages.iter().any(|message| {
        message["content"]
            .as_str()
            .is_some_and(|text| text.contains(&old.canonical_root_hash))
    }));
    let recovered = executor(&ctx.user_id, child)
        .execute_with_metadata("introspect", &args)
        .await;
    assert!(!recovered.is_error, "{recovered:?}");
    assert!(recovered.output.contains("OLD-EVIDENCE-AT-END"));

    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;
    for offset in [0, 8192] {
        let page = json!({"artifact": args["artifact"], "offset": offset, "max_bytes": 8192});
        let owned = executor(&ctx.user_id, &ctx.session_id)
            .execute_with_metadata("introspect", &page)
            .await;
        let reads = HistoryMetadataReads::default();
        let inherited = executor(&ctx.user_id, child)
            .execute_with_metadata("introspect", &page)
            .with_subscriber(tracing_subscriber::registry().with(reads.clone()))
            .await;
        assert!(!owned.is_error && !inherited.is_error, "{inherited:?}");
        assert_eq!(inherited.output, owned.output);
        // Two exact root lookups and four batches of replacement/parent metadata.
        assert_eq!(reads.0.load(std::sync::atomic::Ordering::Relaxed), 10);
    }

    let append_root = append_root.unwrap();
    sqlx::query("UPDATE conversation_manifest_nodes SET reachable = 0 WHERE manifest_root = ?")
        .bind(&append_root)
        .execute(&ctx.pool)
        .await
        .unwrap();
    let revoked = executor(&ctx.user_id, child)
        .execute_with_metadata("introspect", &args)
        .await;
    assert!(revoked.is_error, "{revoked:?}");
    sqlx::query("UPDATE conversation_manifest_nodes SET reachable = 1 WHERE manifest_root = ?")
        .bind(&append_root)
        .execute(&ctx.pool)
        .await
        .unwrap();

    let off_path = executor(&ctx.user_id, child)
        .execute_with_metadata(
            "introspect",
            &json!({
                "artifact": format!("artifact://session/context-history/manifest-{first_root}"),
            }),
        )
        .await;
    assert!(off_path.is_error, "{off_path:?}");

    let marker = "Resume after idle checkpoint";
    ctx.install_native_provider(b.auth_header.as_str(), vec![ProviderScript::new(
        "checkpoint-next-turn",
        move |request| request.path == "/v1/chat/completions"
            && request.body["messages"].as_array().is_some_and(|messages| {
                let request = serde_json::to_string(messages).unwrap();
                request.contains(marker) && request.contains("Keep constraint 1")
                    && !request.contains("OLD-EVIDENCE-AT-END")
            }),
        vec![ProviderResponse::OpenAi(json!({
            "choices":[{"index":0,"message":{"role":"assistant","content":"Checkpoint continued."},"finish_reason":"stop"}],
            "usage":{"prompt_tokens":100, "completion_tokens":10},
        }))],
    )]).await;
    let (next_status, reply) = stream_chat_full(
        &ctx.app,
        &b.auth_header,
        json!({
            "message": marker,
            "session_id":ctx.session_id,
            "model_selection": seeded_model_selection(ctx),
            "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"},
        }),
    )
    .await;
    assert_eq!(next_status, StatusCode::OK, "{reply}");
    assert!(reply.contains("Checkpoint continued."), "{reply}");
    let continued = coordinator.load_head(&key).await.unwrap().unwrap();
    assert_eq!(continued.cursor.completed_turn, pin.completed_turn + 1);
    assert_eq!(
        continued.cursor.compaction_generation,
        pin.compaction_generation
    );
    let future = executor(&ctx.user_id, child)
        .execute_with_metadata("introspect", &json!({
            "artifact": format!("artifact://session/context-history/manifest-{}", continued.latest_manifest_root),
        }))
        .await;
    assert!(future.is_error, "{future:?}");

    let (created, large_session) = post_json(
        &ctx.app,
        "/sessions",
        auth,
        json!({"title": "Checkpoint projection size limit"}),
    )
    .await;
    assert_eq!(created, StatusCode::CREATED, "{large_session}");
    let large_session = large_session["session_id"].as_str().unwrap();
    let large_key = SessionKeyV1::owner_session(
        "server",
        &ctx.user_id,
        large_session,
        DEFAULT_CONVERSATION_BRANCH_ID,
    );
    let mut messages = vec![
        json!({"role":"user","content":"Take notes"}),
        json!({"role":"assistant","content":""}),
        json!({
            "role":"assistant",
            "content":"",
            (astra_turn_core::prompt_facing::INCOMPLETE_TOOL_GROUP_FIELD): true,
        }),
    ];
    messages.extend((0..6).map(|_| json!({"role":"assistant","content":"Recent note"})));
    let cap = astra_turn_types::MAX_CONTEXT_HISTORY_BYTES as u64;
    let overhead = astra_turn_types::canonical_conversation_serialized_len(&messages);
    messages[1]["content"] = json!("x".repeat((cap - overhead - 1) as usize));
    let admission = coordinator
        .acquire_writer_and_reserve_turn(
            &large_key,
            None,
            &actor,
            std::time::Duration::from_secs(60),
            "checkpoint-large-writer",
            "checkpoint-large-turn",
            None,
        )
        .await
        .unwrap();
    let AcquireWriterAndReserveTurnOutcome::Ready { reservation, .. } = admission else {
        panic!("unexpected admission: {admission:?}");
    };
    let large_delta = CanonicalTurnDeltaV1 {
        schema_version: CANONICAL_TURN_DELTA_SCHEMA_VERSION,
        mode: CanonicalDeltaModeV1::Append,
        completed_turn: 1,
        journal_event_seq: 1,
        conversation_seq: 1,
        compaction_generation: 0,
        config_version_id: None,
        logical_segments: vec![messages],
    };
    let mutation = coordinator
        .commit_turn_and_release_writer(&reservation, large_delta, "checkpoint-large-commit")
        .await
        .unwrap();
    assert!(matches!(mutation, CoordinatorMutationV1::Applied { .. }));
    let large_head = coordinator.load_head(&large_key).await.unwrap().unwrap();
    assert_eq!(large_head.total_canonical_bytes, cap - 1);
    let unrelated = executor(&ctx.user_id, child)
        .execute_with_metadata("introspect", &json!({
            "artifact": format!("artifact://session/context-history/manifest-{}", large_head.latest_manifest_root),
        }))
        .await;
    assert!(
        unrelated.is_error
            && unrelated
                .output
                .contains("Previous context is unavailable for this Session"),
        "{unrelated:?}"
    );
    let (status, error) = post_json(
        &ctx.app,
        &format!("/sessions/{large_session}/continuation-checkpoint"),
        auth,
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{error}");
    assert!(
        error.to_string().contains("Exact previous Context"),
        "{error}"
    );
    assert_eq!(
        coordinator.load_head(&large_key).await.unwrap().unwrap(),
        large_head
    );
}

async fn stream_context_trace_and_restore(continuation_race: bool) {
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let app = &ctx.app;
    let auth = &b.auth_header;
    let pool = &ctx.pool;
    let user_id = &ctx.user_id;

    let (st_sess, sess) = post_json(
        app,
        "/sessions",
        Some(auth.as_str()),
        json!({ "title": "phase-b trace signal", "metadata": { "suite": "ctx_trace" } }),
    )
    .await;
    assert_eq!(st_sess, StatusCode::CREATED, "create session: {sess}");
    let session_id = sess["session_id"].as_str().expect("session_id").to_string();

    sqlx::query("UPDATE agent_sessions SET status = 'paused' WHERE user_id=? AND session_id=?")
        .bind(user_id)
        .bind(&session_id)
        .execute(pool)
        .await
        .unwrap();
    for suffix in ["", "?continuation_only=true"] {
        let (status, _) = post_json(
            app,
            &format!("/sessions/{session_id}/resume{suffix}"),
            Some(auth.as_str()),
            json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    let status: String =
        sqlx::query_scalar("SELECT status FROM agent_sessions WHERE user_id=? AND session_id=?")
            .bind(user_id)
            .bind(&session_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(
        status, "paused",
        "failed restore must not activate an empty Session"
    );
    sqlx::query("UPDATE agent_sessions SET status = 'active' WHERE user_id=? AND session_id=?")
        .bind(user_id)
        .bind(&session_id)
        .execute(pool)
        .await
        .unwrap();

    let fixture_model = format!("mock-{}", ctx.suffix);
    ctx.install_native_provider(auth,vec![ProviderScript::new("run_stream_context_trace_persistence",move |request| request.path=="/v1/chat/completions" && request.body["model"]==fixture_model && request.body["stream"]==true && request.body["messages"].as_array().is_some_and(|messages| messages.iter().any(|message|message["role"]=="user" && message["content"]=="context trace persistence test")),vec![ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"Context trace reply.","reasoning_content":"","tool_calls":[]},"finish_reason":"stop"}],"usage":{ "prompt_tokens": 100, "completion_tokens": 50,
                    "prompt_tokens_details": {"cached_tokens": 0, "cache_creation_input_tokens": 0} }}))])]).await;
    let payload = json!({
        "message": "context trace persistence test",
        "explain": true,
    "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"},
        "session_id": &session_id,
        "model_selection": seeded_model_selection(ctx),
        "context": {

        }
    });
    let (status, body) = stream_chat_full(app, auth, payload).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "chat/stream: {}",
        &body[..body.len().min(300)]
    );

    super::harness::wait_for_agent_event_types(
        pool,
        user_id,
        &session_id,
        &["context_trace_signal"],
        std::time::Duration::from_secs(15),
    )
    .await;
    let trace: (String,) = sqlx::query_as("SELECT causal_chain_id FROM agent_events WHERE user_id=? AND session_id=? AND event_type='context_trace_signal' LIMIT 1")
        .bind(user_id).bind(&session_id).fetch_one(pool).await.unwrap();
    assert!(trace.0.contains("context-trace"));
    let (restore_status, restored) = post_json(
        app,
        &format!("/sessions/{session_id}/resume"),
        Some(auth.as_str()),
        json!({}),
    )
    .await;
    assert_eq!(restore_status, StatusCode::OK);
    let restored: astra_services::session_restore::RestoredSession =
        serde_json::from_value(restored).expect("versioned session restore response");
    assert!(restored.resume_messages().iter().any(|message| {
        message["role"] == "assistant"
            && message["content"].as_str() == Some("Context trace reply.")
    }));
    let audits_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM auth_audit_logs WHERE user_id = ? AND resource_type = 'session' AND resource_id = ? AND action = 'session_update'")
        .bind(user_id).bind(&session_id).fetch_one(pool).await.unwrap();
    let (continuation_status, continuation) = post_json(
        app,
        &format!("/sessions/{session_id}/resume?continuation_only=true"),
        Some(auth.as_str()),
        json!({}),
    )
    .await;
    assert_eq!(continuation_status, StatusCode::OK, "{continuation}");
    let audits_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM auth_audit_logs WHERE user_id = ? AND resource_type = 'session' AND resource_id = ? AND action = 'session_update'")
        .bind(user_id).bind(&session_id).fetch_one(pool).await.unwrap();
    assert_eq!(audits_after, audits_before);
    assert_eq!(continuation["session_id"], session_id);
    assert_eq!(
        continuation["resume_bundle"],
        serde_json::to_value(restored.resume_bundle.as_ref().unwrap()).unwrap()
    );
    assert!(continuation.get("total_tokens_in").is_none());
    sqlx::query("UPDATE agent_sessions SET status = 'paused' WHERE user_id = ? AND session_id = ?")
        .bind(user_id)
        .bind(&session_id)
        .execute(pool)
        .await
        .unwrap();
    let (reactivate_status, _) = post_json(
        app,
        &format!("/sessions/{session_id}/resume?continuation_only=true"),
        Some(auth.as_str()),
        json!({}),
    )
    .await;
    assert_eq!(reactivate_status, StatusCode::OK);
    let (status,): (String,) =
        sqlx::query_as("SELECT status FROM agent_sessions WHERE user_id = ? AND session_id = ?")
            .bind(user_id)
            .bind(&session_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(status, "active");
    let reactivation_audits: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM auth_audit_logs WHERE user_id = ? AND resource_type = 'session' AND resource_id = ? AND action = 'session_update'")
        .bind(user_id).bind(&session_id).fetch_one(pool).await.unwrap();
    assert_eq!(reactivation_audits, audits_after + 1);
    let (full_status, _) = post_json(
        app,
        &format!("/sessions/{session_id}/resume"),
        Some(auth.as_str()),
        json!({}),
    )
    .await;
    assert_eq!(full_status, StatusCode::OK);
    sqlx::query("UPDATE agent_sessions SET status='paused' WHERE user_id=? AND session_id=?")
        .bind(user_id)
        .bind(&session_id)
        .execute(pool)
        .await
        .unwrap();
    let original_head: String = sqlx::query_scalar("SELECT head_json FROM session_context_heads WHERE isolation_domain='server' AND owner_user_id=? AND session_id=?")
        .bind(user_id).bind(&session_id).fetch_one(pool).await.unwrap();
    let mut foreign_head: Value = serde_json::from_str(&original_head).unwrap();
    foreign_head["key"]["owner_user_id"] = json!("foreign-owner");
    for invalid in ["not-json".to_string(), foreign_head.to_string()] {
        sqlx::query("UPDATE session_context_heads SET head_json=? WHERE isolation_domain='server' AND owner_user_id=? AND session_id=?")
            .bind(invalid).bind(user_id).bind(&session_id).execute(pool).await.unwrap();
        for suffix in ["", "?continuation_only=true"] {
            let (status, _) = post_json(
                app,
                &format!("/sessions/{session_id}/resume{suffix}"),
                Some(auth.as_str()),
                json!({}),
            )
            .await;
            assert!(
                !status.is_success(),
                "invalid canonical state must fail closed"
            );
        }
        let status: String = sqlx::query_scalar(
            "SELECT status FROM agent_sessions WHERE user_id=? AND session_id=?",
        )
        .bind(user_id)
        .bind(&session_id)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(
            status, "paused",
            "invalid canonical state must not activate the Session"
        );
    }
    sqlx::query("UPDATE session_context_heads SET head_json=? WHERE isolation_domain='server' AND owner_user_id=? AND session_id=?")
        .bind(original_head).bind(user_id).bind(&session_id).execute(pool).await.unwrap();
    // Both requests use the production owners. Regardless of which wins
    // admission, deletion must finish and a resume must never recreate state.
    let suffix = if continuation_race {
        "?continuation_only=true"
    } else {
        ""
    };
    let resume_path = format!("/sessions/{session_id}/resume{suffix}");
    let delete_path = format!("/sessions/{session_id}");
    let ((resume_status, resume_body), (delete_status, deleted)) = tokio::join!(
        post_json(app, &resume_path, Some(auth.as_str()), json!({})),
        delete_json(app, &delete_path, Some(auth.as_str())),
    );
    assert_eq!(delete_status, StatusCode::NO_CONTENT, "{deleted}");
    assert!(
        matches!(resume_status, StatusCode::OK | StatusCode::NOT_FOUND),
        "{resume_status}: {resume_body}"
    );
    let (status, _) = post_json(app, &resume_path, Some(auth.as_str()), json!({})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let remaining: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_sessions WHERE user_id=? AND session_id=?")
            .bind(user_id)
            .bind(&session_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(remaining, 0, "resume cannot recreate a deleted Session");
    // ── Cleanup ──
    cleanup_session_data(&ctx.shared_pool, user_id, &session_id).await;
    ctx.close().await;
}

/// Ordinary turns persist refreshed history, provider context and session recency without diagnostics.
pub async fn run_stream_multi_turn_persistence() {
    let b = bootstrap().await;
    let ctx = &b.ctx;
    let app = &ctx.app;
    let auth = &b.auth_header;
    let pool = &ctx.pool;
    let user_id = &ctx.user_id;

    let (st_sess, sess) = post_json(
        app,
        "/sessions",
        Some(auth.as_str()),
        json!({ "title": "phase-b multi-turn", "metadata": { "suite": "multi_turn" } }),
    )
    .await;
    assert_eq!(st_sess, StatusCode::CREATED, "create session: {sess}");
    let session_id = sess["session_id"].as_str().expect("session_id").to_string();

    sqlx::query("UPDATE agent_sessions SET created_at='2020-01-01', updated_at='2020-01-01' WHERE user_id=? AND session_id=?")
        .bind(user_id).bind(&session_id).execute(pool).await.unwrap();
    let (competitor_status, competitor) = post_json(
        app,
        "/sessions",
        Some(auth.as_str()),
        json!({"title":"newer untouched session"}),
    )
    .await;
    assert_eq!(competitor_status, StatusCode::CREATED);
    let competitor_id = competitor["session_id"].as_str().unwrap().to_string();
    // ── Turn 1 ──
    let fixture_model = format!("mock-{}", ctx.suffix);
    ctx.install_native_provider(auth,vec![ProviderScript::new("run_stream_multi_turn_persistence",move |request| request.path=="/v1/chat/completions" && request.body["model"]==fixture_model && request.body["stream"]==true && request.body["messages"].as_array().is_some_and(|messages| messages.iter().any(|message|message["role"]=="user" && message["content"]=="multi-turn message one")),vec![ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"Response one.","reasoning_content":"","tool_calls":[]},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}}))])]).await;
    let payload1 = json!({
        "message": "multi-turn message one",
    "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"},
        "session_id": &session_id,
        "model_selection": seeded_model_selection(ctx),
        "context": {

        }
    });
    let (st1, body1) = stream_chat_full(app, auth, payload1).await;
    assert_eq!(
        st1,
        StatusCode::OK,
        "turn 1: {}",
        &body1[..body1.len().min(200)]
    );

    let (list_status, listed) = get_json(app, "/sessions?limit=1", Some(auth.as_str()), &[]).await;
    assert_eq!(list_status, StatusCode::OK, "{listed}");
    assert_eq!(listed["sessions"][0]["session_id"], session_id);
    let (detail_status, detail) = get_json(
        app,
        &format!("/sessions/{session_id}"),
        Some(auth.as_str()),
        &[],
    )
    .await;
    assert_eq!(detail_status, StatusCode::OK, "{detail}");
    assert_eq!(listed["sessions"][0]["updated_at"], detail["updated_at"]);
    let (resume_list_status, resume_list) =
        get_json(app, "/sessions/resumable?limit=1", Some(auth.as_str()), &[]).await;
    assert_eq!(resume_list_status, StatusCode::OK, "{resume_list}");
    assert_eq!(resume_list["sessions"][0]["session_id"], session_id);
    let stored: String=sqlx::query_scalar("SELECT DATE_FORMAT(updated_at,'%Y-%m-%dT%H:%i:%s') FROM agent_sessions WHERE user_id=? AND session_id=?")
        .bind(user_id).bind(&session_id).fetch_one(pool).await.unwrap();
    assert_eq!(
        stored, "2020-01-01T00:00:00",
        "ordinary conversation recency requires no metadata repair"
    );
    let (restored_status, restored) = post_json(
        app,
        &format!("/sessions/{session_id}/resume"),
        Some(auth.as_str()),
        json!({}),
    )
    .await;
    assert_eq!(restored_status, StatusCode::OK);
    let restored: astra_services::session_restore::RestoredSession =
        serde_json::from_value(restored).unwrap();
    assert!(
        restored
            .resume_messages()
            .iter()
            .any(|message| message["role"] == "assistant" && message["content"] == "Response one.")
    );
    // ── Turn 2 ──
    let fixture_model = format!("mock-{}", ctx.suffix);
    ctx.install_native_provider(auth,vec![ProviderScript::new("run_stream_multi_turn_persistence",move |request| request.path=="/v1/chat/completions" && request.body["model"]==fixture_model && request.body["stream"]==true && request.body["messages"].as_array().is_some_and(|messages| messages.iter().any(|message|message["role"]=="user" && astra_turn_core::prompt_facing::extract_text_content(message).as_deref()==Some("multi-turn message two")) && messages.iter().any(|message| message["role"]=="assistant" && astra_turn_core::prompt_facing::extract_text_content(message).as_deref()==Some("Response one."))),vec![ProviderResponse::OpenAi(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"Response two.","reasoning_content":"","tool_calls":[]},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}}))])]).await;
    let payload2 = json!({
        "message": "multi-turn message two",
    "execution_policy":{"turn_intent":"fixed_default","skill_auto_route":"disabled"},
        "session_id": &session_id,
        "model_selection": seeded_model_selection(ctx),
        "context": {

        }
    });
    let (st2, body2) = stream_chat_full(app, auth, payload2).await;
    assert_eq!(
        st2,
        StatusCode::OK,
        "turn 2: {}",
        &body2[..body2.len().min(200)]
    );

    assert!(
        body2.contains("Response two."),
        "second turn must actually complete: {body2}"
    );
    // Draining closes execution admission; only do it after the final turn.
    assert!(
        ctx.app_state
            .drain_background_runs(std::time::Duration::from_secs(5))
            .await
    );
    let (history_status, history) = get_json(
        app,
        &format!("/sessions/{session_id}/transcript?scope=root_conversation&limit=20"),
        Some(auth.as_str()),
        &[],
    )
    .await;
    assert_eq!(history_status, StatusCode::OK, "{history}");
    let actual = history["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            (
                item["role"].as_str().unwrap(),
                item["content"].as_str().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            ("user", "multi-turn message one"),
            ("assistant", "Response one."),
            ("user", "multi-turn message two"),
            ("assistant", "Response two.")
        ]
    );
    let diagnostic_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_events WHERE user_id=? AND session_id=?")
            .bind(user_id)
            .bind(&session_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(
        diagnostic_rows, 0,
        "durable conversation must not depend on diagnostics"
    );
    // Both runs should be queryable.
    let si1 = sse_first_data_json_with_type(&body1, "session_info");
    let si2 = sse_first_data_json_with_type(&body2, "session_info");
    assert!(
        si1.is_some() && si2.is_some(),
        "both turns should have session_info"
    );
    let si1_val = si1.unwrap();
    let si2_val = si2.unwrap();
    let run_id_1 = si1_val["run_id"].as_str().unwrap();
    let run_id_2 = si2_val["run_id"].as_str().unwrap();
    assert_ne!(
        run_id_1, run_id_2,
        "each turn should create a distinct run_id"
    );

    // Verify both runs are completed.
    for (label, rid) in [("run1", run_id_1), ("run2", run_id_2)] {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let (st, rj) =
                get_json(app, &format!("/chat/runs/{rid}"), Some(auth.as_str()), &[]).await;
            assert_eq!(st, StatusCode::OK, "{label} status: {rj}");
            if rj["status"].as_str() == Some("completed") {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("{label} did not reach completed within 10s: {rj}");
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }

    // ── Cleanup ──
    cleanup_session_data(&ctx.shared_pool, user_id, &session_id).await;
    cleanup_session_data(&ctx.shared_pool, user_id, &competitor_id).await;
    ctx.close().await;
}
