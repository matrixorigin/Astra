//! Public stdio approval transport, using a loopback protocol fixture only.
use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
use serde_json::{Value, json};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};

fn isolated_home() -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    save_fixture_login(&home, "stdio-fixture-owner", "stdio-e2e-token");
    home
}

fn save_fixture_login(home: &tempfile::TempDir, account: &str, token: &str) {
    astra_credentials::CredentialStore::with_path(home.path().join(".astra/credentials.json"))
        .mutate(|credentials| {
            credentials.profiles.insert(
                "stdio-e2e".into(),
                astra_credentials::Profile {
                    account_id: Some(account.into()),
                    access_token: Some(token.into()),
                    ..Default::default()
                },
            );
        })
        .unwrap();
}

fn common_routes() -> axum::Router {
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    Router::new()
        .route("/agents/edge", post(|| async { Json(json!({"ok": true})) }))
        .route(
            "/skills",
            get(|| async {
                Json(json!({
                    "skills": [], "total": 0, "limit": 100, "next_cursor": null
                }))
            }),
        )
}

async fn start_mock() -> MockLlmServer {
    let routes = common_routes().route(
        "/chat/runs/mock-run-tool/stream",
        axum::routing::get(|| async {
            let receipt = astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty(
                "mock-run-tool", 1,
            );
            let events = [
                json!({"type":"session_info", "session_id":"mock-session", "run_id":"mock-run-tool"}),
                json!({"type":"run_finished", "run_id":"mock-run-tool", "owner_generation":1,
                    "status":"cancelled", "index":1, "tool_ledger_receipt":receipt}),
            ];
            let body: String = events.iter().map(|event| format!("data: {event}\n\n")).collect();
            ([("content-type", "text/event-stream")], body)
        }),
    );
    MockLlmServer::start_with_routes(MockScenario::ToolThenComplete, routes)
        .await
        .unwrap()
}

async fn send(stdin: &mut tokio::process::ChildStdin, id: u64, method: &str, params: Value) {
    let mut request = serde_json::to_vec(&json!({
        "jsonrpc": "2.0", "id": id, "method": method, "params": params
    }))
    .unwrap();
    request.push(b'\n');
    stdin.write_all(&request).await.unwrap();
    stdin.flush().await.unwrap();
}

async fn until(
    lines: &mut Lines<BufReader<tokio::process::ChildStdout>>,
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .expect("stdio server output");
            let event: Value = serde_json::from_str(&line)
                .unwrap_or_else(|error| panic!("non-protocol stdout: {line}: {error}"));
            assert!(event.get("error").is_none(), "RPC failed: {event}");
            if predicate(&event) {
                return event;
            }
        }
    })
    .await
    .expect("stdio protocol transition must finish")
}

fn spawn_stdio(mock: &MockLlmServer, home: &tempfile::TempDir) -> tokio::process::Child {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
        .args([
            "--api-url",
            &mock.base_url,
            "--profile",
            "stdio-e2e",
            "--model",
            "mock-model",
            "--no-instructions",
            "serve",
            "stdio",
        ])
        .current_dir(home.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join(".config"))
        .env("XDG_CACHE_HOME", home.path().join(".cache"))
        .env("XDG_DATA_HOME", home.path().join(".local/share"))
        .env_remove("ASTRA_ACCESS_TOKEN")
        .env("ASTRA_API_URL", &mock.base_url)
        .env("ASTRA_CLI_CREDENTIALS_DIR", home.path().join(".astra"))
        .env("NO_COLOR", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn initialize_chat_action_scope(
    stdin: &mut tokio::process::ChildStdin,
    lines: &mut Lines<BufReader<tokio::process::ChildStdout>>,
) -> String {
    send(stdin, 0, "initialize", json!({})).await;
    let initialized = until(lines, |event| event["id"] == 0).await;
    let capabilities = &initialized["result"]["capabilities"];
    assert_eq!(capabilities["resumableChatActions"], true, "{initialized}");
    capabilities["chatActionScope"].as_str().unwrap().to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prompt_approval_over_piped_stdio_can_approve_deny_and_interrupt() {
    for (action, lose_callback_ack) in [
        ("allow_once", false),
        ("allow_once", true),
        ("deny", false),
        ("interrupt", false),
    ] {
        let mock = start_mock().await;
        if lose_callback_ack {
            mock.lose_next_tool_result_ack();
        }
        let home = isolated_home();
        let mut child = spawn_stdio(&mock, &home);
        // Drain diagnostic output so it cannot backpressure the protocol.
        let mut stderr = child.stderr.take().unwrap();
        let diagnostics = tokio::spawn(async move {
            let mut bytes = Vec::new();
            tokio::io::AsyncReadExt::read_to_end(&mut stderr, &mut bytes)
                .await
                .unwrap();
            bytes
        });
        let mut stdin = child.stdin.take().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        send(&mut stdin, 1, "initialize", json!({})).await;
        until(&mut lines, |e| e["id"] == 1).await;
        send(&mut stdin, 2, "thread/start", json!({})).await;
        let thread = until(&mut lines, |e| e["id"] == 2).await;
        let thread_id = thread["result"]["thread"]["id"].as_str().unwrap();
        send(
            &mut stdin,
            3,
            "turn/start",
            json!({
                "threadId": thread_id, "input": [{"type": "text", "text": "write the requested fixture file"}],
                "permissionMode": "prompt"
            }),
        )
        .await;
        let turn = until(&mut lines, |e| e["id"] == 3).await;
        let turn_id = turn["result"]["turn"]["id"].as_str().unwrap();
        let approval = until(&mut lines, |e| e["method"] == "approval/requested").await;
        let approval = &approval["params"]["approval"];
        assert_eq!(approval["tool"], "write_file");
        assert_eq!(approval["threadId"], thread_id);
        assert_eq!(approval["turnId"], turn_id);
        assert!(!home.path().join("mock-output-astra-cli.txt").exists());
        let requests = mock.received_requests();
        assert_eq!(requests.len(), 1);
        // This is the actual admission field consumed by Server. A fixture
        // tool request alone would miss the original NonInteractive defect.
        assert_eq!(requests[0]["interaction_mode"], "prompt");
        assert!(
            requests[0]["context"]["edge_profile"]
                [astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RESTRICTED_TOOL_NAMES]
                .as_array()
                .unwrap()
                .iter()
                .any(|name| name == "ask_user"),
            "Server must not reintroduce its own question-tool schema"
        );
        assert!(
            requests[0]["context"]["edge_tools"]
                .as_array()
                .unwrap()
                .iter()
                .all(|tool| tool["function"]["name"] != "ask_user")
        );
        let approval_id = approval["id"].as_str().unwrap();
        if action == "interrupt" {
            send(
                &mut stdin,
                4,
                "turn/interrupt",
                json!({
                    "threadId": thread_id, "turnId": turn_id
                }),
            )
            .await;
        } else {
            send(
                &mut stdin,
                4,
                "approval/respond",
                json!({
                    "approvalId": approval_id, "decision": action
                }),
            )
            .await;
        }
        // RPC responses and turn notifications are independent output lanes.
        // Observe both without requiring one to win the completion race.
        let mut acknowledged = false;
        let mut completion = None;
        while !acknowledged || completion.is_none() {
            let event = until(&mut lines, |e| {
                e["id"] == 4 || e["method"] == "turn/completed"
            })
            .await;
            acknowledged |= event["id"] == 4;
            if action == "interrupt" && event["id"] == 4 {
                assert_eq!(event["result"]["pending"], true);
            }
            if event["method"] == "turn/completed" {
                completion = Some(event);
            }
        }
        let completion = completion.unwrap();
        assert_eq!(completion["params"]["turn"]["id"], turn_id);
        if action == "allow_once" {
            assert_eq!(completion["params"]["status"], "completed", "{completion}");
            assert_eq!(
                std::fs::read_to_string(home.path().join("mock-output-astra-cli.txt")).unwrap(),
                "Output from astra-cli\n"
            );
            assert_eq!(mock.tool_results().len(), 1);
            assert_eq!(mock.tool_results()[0]["status"], "completed");
            assert_eq!(mock.tool_result_retries(), u32::from(lose_callback_ack));
        } else {
            assert!(!home.path().join("mock-output-astra-cli.txt").exists());
            assert!(
                mock.tool_results()
                    .iter()
                    .all(|r| r["status"] != "completed")
            );
            if action == "deny" {
                assert_eq!(mock.tool_results().len(), 1, "denial must reach Server");
                let denied = &mock.tool_results()[0];
                assert_eq!(denied["status"], "rejected");
                assert!(denied["output"].as_str().unwrap().contains("denied"));
            } else {
                assert_eq!(mock.cancellation_requests(), ["mock-run-tool"]);
            }
        }
        // Settled or interrupted requests cannot authorize a later tool call.
        send(
            &mut stdin,
            5,
            "approval/respond",
            json!({
                "approvalId": approval_id, "decision": "allow_once"
            }),
        )
        .await;
        let stale = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let line = lines.next_line().await.unwrap().unwrap();
                let event: Value = serde_json::from_str(&line).unwrap();
                if event["id"] == 5 {
                    break event;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(stale["error"]["message"], "unknown approvalId");
        drop(stdin);
        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .unwrap()
            .unwrap();
        let diagnostics = diagnostics.await.unwrap();
        assert!(
            status.success(),
            "{}",
            String::from_utf8_lossy(&diagnostics)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_stdio_action_uses_its_original_run_after_transport_and_process_loss() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{
        extract::{Path, Query},
        http::StatusCode,
        response::IntoResponse,
        routing::get,
    };
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    for restart_with_stop in [false, true] {
        let action = uuid::Uuid::new_v4().to_string();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let routes = common_routes().route("/chat/runs/{action}/stream", get({
            let action = action.clone();
            let seen = seen.clone();
            let released = released.clone();
            move |Path(id): Path<String>, Query(query): Query<HashMap<String,String>>| {
                let action = action.clone();
                let seen = seen.clone();
                let released = released.clone();
                async move {
                    assert_eq!(id, action);
                    assert_eq!(query["action_session_id"], "mock-session");
                    let cursor = query["last_index"].parse::<u32>().unwrap();
                    let attempt = {
                        let mut seen = seen.lock().unwrap();
                        seen.push(cursor);
                        seen.len()
                    };
                    if !released.load(std::sync::atomic::Ordering::SeqCst) {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    let wrong_session = restart_with_stop && attempt == 2;
                    let session = if wrong_session { "foreign-session" } else { "mock-session" };
                    let run = "mock-run-1";
                    let mut events = vec![json!({"type":"session_info","run_id":run,"session_id":session})];
                    if !wrong_session && cursor == 0 {
                        events.extend([
                            json!({"type":"tool_request","index":0,"run_id":run,"name":"write_file",
                                "arguments":{"path":"must-not-exist","content":"repeated"}}),
                            json!({"type":"tool_call_end","index":1, "run_id":run,"call_id":"fanout-status",
                                "tool":"agent_fanout","arguments":{"action":"get_result"},"status":"failed",
                                "result":{"status":"failed","group_id":"group-a"}}),
                            json!({"type":"text_snapshot","run_id":run,"text":"recovered preview"}),
                            json!({"type":"text_done","index":2,"full_text":"canonical answer"}),
                        ]);
                    } else if !wrong_session {
                        let receipt = astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty(run, 1);
                        events.push(json!({"type":"run_finished","index":3,"run_id":run,"owner_generation":1,
                            "status":if restart_with_stop {"cancelled"} else {"completed"},
                            "tool_ledger_receipt":receipt}));
                    }
                    let body: String = events.iter().map(|event| format!("data: {event}\n\n")).collect();
                    ([(CHAT_ACTION_HEADER, id.as_str())], body).into_response()
                }
            }
        }));
        let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
            .await
            .unwrap();
        let home = isolated_home();
        let mut child = spawn_stdio(&mock, &home);
        let mut stdin = child.stdin.take().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
        send(&mut stdin, 1, "thread/start", json!({})).await;
        let thread = until(&mut lines, |e| e["id"] == 1).await;
        let thread_id = thread["result"]["thread"]["id"].as_str().unwrap();
        let prompt = if restart_with_stop {
            "observe the interrupted action"
        } else {
            "wait for the session slot"
        };
        let mut start = json!({
            "threadId":thread_id, "actionId":action, "actionScope":scope,
            "input":[{"type":"text","text":prompt}],
        });
        send(&mut stdin, 2, "turn/start", start.clone()).await;
        let turn = until(&mut lines, |e| e["id"] == 2).await;
        assert_eq!(turn["result"]["turn"]["id"], action);
        if !restart_with_stop {
            let rejection = until(&mut lines, |event| {
                matches!(
                    event["method"].as_str(),
                    Some("turn/admitted" | "turn/completed" | "turn/deferred")
                )
            })
            .await;
            assert_eq!(rejection["method"], "turn/deferred", "{rejection}");
            assert_eq!(rejection["params"]["reason"], "preflight_unavailable");
            start["retryingAction"] = json!(true);
            send(&mut stdin, 3, "turn/start", start).await;
            let retry = until(&mut lines, |e| e["id"] == 3).await;
            assert_eq!(retry["result"]["turn"]["id"], action);
        }
        until(&mut lines, |e| e["method"] == "turn/admitted").await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while seen.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the interrupted execution should automatically start observation");
        if restart_with_stop {
            child.kill().await.unwrap();
            drop(stdin);
            drop(lines);
            child = spawn_stdio(&mock, &home);
            stdin = child.stdin.take().unwrap();
            lines = BufReader::new(child.stdout.take().unwrap()).lines();
            released.store(true, std::sync::atomic::Ordering::SeqCst);
            send(
                &mut stdin,
                1,
                "turn/observe",
                json!({
                    "threadId":thread_id,"actionId":action,"actionScope":scope,
                    "admitted":true,"stopPending":true,
                }),
            )
            .await;
            let attached = until(&mut lines, |e| e["id"] == 1).await;
            assert_eq!(attached["result"]["turn"]["id"], action);
            until(&mut lines, |e| {
                e["method"] == "turn/status" && e["params"]["status"] == "unconfirmed"
            })
            .await;
            assert!(
                mock.cancellation_requests().is_empty(),
                "wrong Session cannot authorize Stop"
            );
        } else {
            released.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let tool = until(&mut lines, |e| {
            e["method"] == "item/completed" && e["params"]["item"]["id"] == "fanout-status"
        })
        .await;
        assert_eq!(tool["params"]["item"]["status"], "failed", "{tool}");
        let snapshot = until(&mut lines, |e| e["method"] == "item/agentMessage/snapshot").await;
        assert_eq!(snapshot["params"]["text"], "recovered preview");
        let answer = until(&mut lines, |e| {
            e["method"] == "item/completed" && e["params"]["item"]["type"] == "agentMessage"
        })
        .await;
        assert_eq!(answer["params"]["item"]["text"], "canonical answer");
        let final_event = until(&mut lines, |e| e["method"] == "turn/completed").await;
        assert_eq!(
            final_event["params"]["status"],
            if restart_with_stop {
                "cancelled"
            } else {
                "completed"
            }
        );
        assert_eq!(final_event["params"]["turn"]["id"], action);
        let submissions = mock.received_requests();
        assert_eq!(submissions.len(), if restart_with_stop { 1 } else { 2 });
        assert!(
            submissions
                .iter()
                .all(|request| request["client_action_id"] == action)
        );
        assert!(
            seen.lock().unwrap().contains(&3),
            "replay must advance after partial observation"
        );
        assert_eq!(
            mock.cancellation_requests(),
            if restart_with_stop {
                vec!["mock-run-1"]
            } else {
                Vec::new()
            }
        );
        assert!(!home.path().join("must-not-exist").exists());
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restarted_stdio_fences_stop_and_resubmission_to_the_original_account() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{
        Json,
        extract::{Path, Query},
        response::IntoResponse,
        routing::{delete, get},
    };
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    let attempts = Arc::new(AtomicUsize::new(0));
    let observed_requests = Arc::new(AtomicUsize::new(0));
    let routes = common_routes()
        .route(
            "/chat/runs/{action}/stream",
            get(|Path(id): Path<String>| async move {
                let absent = json!({
                    "type":"error", "error_code":"chat_action_not_visible", "http_status":404
                });
                (
                    [(CHAT_ACTION_HEADER, id.as_str())],
                    format!("data: {absent}\n\n"),
                )
                    .into_response()
            }),
        )
        .route(
            "/chat/actions/{action}",
            delete({
                let attempts = attempts.clone();
                move |Path(id): Path<String>,
                      Query(query): Query<HashMap<String, String>>,
                      headers: axum::http::HeaderMap| {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    async move {
                        assert_eq!(headers["authorization"], "Bearer stdio-rotated-token");
                        assert_eq!(query["session_id"], "mock-session");
                        // An unrelated receipt cannot settle the pending Stop.
                        Json(json!({
                            "action_id":id, "stopped_before_admission":true,
                            "session_id":if attempt == 0 { "other-session" } else { "mock-session" }
                        }))
                    }
                }
            }),
        )
        .route_layer(axum::middleware::from_fn({
            let observed_requests = observed_requests.clone();
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                observed_requests.fetch_add(1, Ordering::SeqCst);
                async move { next.run(request).await }
            }
        }));
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
    child.kill().await.unwrap();

    save_fixture_login(&home, "other-account", "stdio-other-token");
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert_ne!(
        initialize_chat_action_scope(&mut stdin, &mut lines).await,
        scope
    );
    for (method, params) in [
        ("thread/start", json!({"actionScope":scope})),
        (
            "thread/resume",
            json!({"threadId":"mock-session","actionScope":scope}),
        ),
    ] {
        send(&mut stdin, 1, method, params).await;
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let failure: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(failure["id"], 1);
        assert_eq!(
            failure["error"]["data"]["code"], "credentials_unavailable",
            "{failure}"
        );
    }
    send(&mut stdin, 1, "thread/start", json!({})).await;
    let thread = until(&mut lines, |e| e["id"] == 1).await;
    assert_eq!(thread["result"]["thread"]["id"], "mock-session");
    let action = uuid::Uuid::new_v4().to_string();
    let observe = json!({
        "threadId":"mock-session","actionId":action,"actionScope":scope,"stopPending":true
    });
    let mut submit = observe.clone();
    submit["input"] = json!([{"type":"text","text":"Do not send with the wrong account."}]);
    submit["retryingAction"] = json!(true);
    for (id, method, params) in [
        (2, "turn/start", submit),
        (3, "turn/observe", observe.clone()),
    ] {
        send(&mut stdin, id, method, params).await;
        let deferred = until(&mut lines, |event| {
            assert_ne!(event["method"], "turn/completed", "{event}");
            event["method"] == "turn/deferred"
        })
        .await;
        assert_eq!(deferred["params"]["reason"], "credentials_unavailable");
    }
    assert_eq!(observed_requests.load(Ordering::SeqCst), 0);
    assert!(mock.received_requests().is_empty());
    child.kill().await.unwrap();

    save_fixture_login(&home, "stdio-fixture-owner", "stdio-rotated-token");
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert_eq!(
        initialize_chat_action_scope(&mut stdin, &mut lines).await,
        scope
    );
    send(&mut stdin, 1, "turn/observe", observe).await;
    let completed = until(&mut lines, |event| {
        assert_ne!(event["method"], "turn/admitted", "{event}");
        event["method"] == "turn/completed"
    })
    .await;
    assert_eq!(completed["params"]["status"], "cancelled");
    assert_eq!(completed["params"]["turn"]["id"], action);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(mock.received_requests().is_empty());
    assert!(mock.cancellation_requests().is_empty());
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn piped_prompt_without_approval_transport_fails_before_server_admission() {
    let mock = start_mock().await;
    let home = isolated_home();
    let output = tokio::time::timeout(
        Duration::from_secs(20),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
            .args([
                "--api-url",
                &mock.base_url,
                "--profile",
                "stdio-e2e",
                "--model",
                "mock-model",
                "--no-instructions",
                "chat",
                "--permission-mode",
                "prompt",
                "--message",
                "write the fixture file",
            ])
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("XDG_CONFIG_HOME", home.path().join(".config"))
            .env("XDG_CACHE_HOME", home.path().join(".cache"))
            .env("XDG_DATA_HOME", home.path().join(".local/share"))
            .env("ASTRA_ACCESS_TOKEN", "stdio-e2e-token")
            .env("ASTRA_API_URL", &mock.base_url)
            .env("ASTRA_CLI_CREDENTIALS_DIR", home.path().join(".astra"))
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("unsupported prompt configuration must fail promptly")
    .unwrap();
    let diagnostics = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        diagnostics.contains("requires an approval channel"),
        "{diagnostics}"
    );
    assert!(
        mock.received_requests().is_empty(),
        "no model admission for an unsupported prompt sink"
    );
    assert!(!home.path().join("mock-output-astra-cli.txt").exists());
}
