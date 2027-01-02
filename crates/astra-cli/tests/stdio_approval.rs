//! Public stdio approval transport, using a loopback protocol fixture only.
use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
use serde_json::{Value, json};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines};

// Synthetic payload with an expiry in 2100 for ordinary approvals.
const FIXTURE_TOKEN: &str = "header.eyJleHAiOjQxMDI0NDQ4MDB9.signature";
const FIXTURE_PROFILE: &str = "stdio-e2e";
const FIXTURE_ACCOUNT_ID: &str = "stdio-fixture-owner";

const RAW_ROOT_ANSWER: &str = "Based on the saved result.\n\n## Answer\nThe session is ready.<think>private draft</think>\n\nThe literal <invoke name=\"example\"> remains.";
const DISPLAY_ROOT_ANSWER: &str = "Based on the saved result.\n\n## Answer\nThe session is ready.\nThe literal <invoke name=\"example\"> remains.";

fn isolated_home() -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    save_fixture_login(&home, FIXTURE_ACCOUNT_ID, FIXTURE_TOKEN);
    home
}

fn save_fixture_login(home: &tempfile::TempDir, account: &str, token: &str) {
    astra_credentials::CredentialStore::with_path(home.path().join(".astra/credentials.json"))
        .mutate(|credentials| {
            credentials.profiles.insert(
                FIXTURE_PROFILE.into(),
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

async fn start_mock(outcome: &'static str) -> MockLlmServer {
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
    let routes = routes.route("/chat/runs/{action}/stream", axum::routing::get(move |axum::extract::Path(action):axum::extract::Path<String>| async move {
        let run = "mock-run-tool";
        let receipt=astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty(run,1);
        let events = [
            json!({"type":"session_info","session_id":"mock-session","run_id":run}),
            json!({"type":"run_finished","index":0,"run_id":run,"owner_generation":1,"status":outcome,"tool_ledger_receipt":receipt}),
        ];
        let body:String=events.iter().map(|e|format!("data: {e}\n\n")).collect();
        ([(astra_server_types::CHAT_ACTION_HEADER,action)],body)
    }));
    let routes = routes.route("/auth/refresh", axum::routing::post(|| async {
        axum::Json(json!({"user_id":FIXTURE_ACCOUNT_ID, "access_token":"renewed-access","refresh_token":"renewed-refresh"}))
    }));
    MockLlmServer::start_with_routes(MockScenario::ToolThenComplete, routes)
        .await
        .unwrap()
}

struct Pipe {
    input: tokio::process::ChildStdin,
    scope: String,
    key: Value,
}
impl Pipe {
    fn new(input: tokio::process::ChildStdin, mock: &MockLlmServer) -> Self {
        use sha2::{Digest, Sha256};
        let api = astra_thin_client::ThinClient::new(&mock.base_url, None).unwrap();
        let scope = Sha256::new()
            .chain_update(b"astra.stdio-chat-action-scope.v1\0")
            .chain_update(api.base_url().join("./").unwrap().as_str())
            .chain_update([0])
            .chain_update(FIXTURE_ACCOUNT_ID)
            .finalize();
        Self {
            input,
            scope: format!("{scope:x}"),
            key: Value::Null,
        }
    }
}
async fn send(stdin: &mut Pipe, id: u64, method: &str, mut params: Value) {
    if method == "initialize" {
        params = json!({"protocolVersion":"1","approvals":true});
    } else {
        if params.get("actionScope").is_none() {
            params["actionScope"] = json!(stdin.scope);
        }
        if method == "turn/start" && params.get("actionId").is_none() {
            params["actionId"] = json!(uuid::Uuid::new_v4());
        }
        if matches!(method, "turn/start" | "turn/observe" | "turn/interrupt") {
            stdin.key = params.clone();
        }
        if method == "approval/respond" {
            for key in ["threadId", "actionId"] {
                params[key] = stdin.key[key].clone();
            }
        }
    }
    let mut request = serde_json::to_vec(
        &json!({"jsonrpc":"2.0","id":id.to_string(),"method":method,"params":params}),
    )
    .unwrap();
    request.push(b'\n');
    stdin.input.write_all(&request).await.unwrap();
    stdin.input.flush().await.unwrap();
}

async fn until(
    lines: &mut Lines<BufReader<tokio::process::ChildStdout>>,
    mut predicate: impl FnMut(&Value) -> bool,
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
            assert!(
                !matches!(
                    event["method"].as_str(),
                    Some("turn/completed" | "turn/deferred")
                ),
                "unexpected closing frame {event}"
            );
        }
    })
    .await
    .expect("stdio protocol transition must finish")
}

fn fixture_command(mock: &MockLlmServer, home: &tempfile::TempDir) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
    command
        .args([
            "--api-url",
            &mock.base_url,
            "--profile",
            FIXTURE_PROFILE,
            "--model",
            "mock-model",
            "--no-instructions",
        ])
        .current_dir(home.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join(".config"))
        .env("XDG_CACHE_HOME", home.path().join(".cache"))
        .env("XDG_DATA_HOME", home.path().join(".local/share"))
        .env_remove("ASTRA_ACCESS_TOKEN")
        .env("ASTRA_API_URL", &mock.base_url)
        .env("ASTRA_CLI_CREDENTIALS_DIR", home.path().join(".astra"))
        .env("ASTRA_LOCAL_STATE_ROOT", home.path().join(".astra"))
        .env("NO_COLOR", "1")
        .kill_on_drop(true);
    command
}

fn spawn_stdio(mock: &MockLlmServer, home: &tempfile::TempDir) -> tokio::process::Child {
    spawn_profile(mock, home, false)
}
fn spawn_pinned(mock: &MockLlmServer, home: &tempfile::TempDir) -> tokio::process::Child {
    spawn_profile(mock, home, true)
}
fn spawn_profile(
    mock: &MockLlmServer,
    home: &tempfile::TempDir,
    pinned: bool,
) -> tokio::process::Child {
    let dir = home.path().join(".astra/callers");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("test.json"),json!({"apiUrl":mock.base_url,"login":FIXTURE_PROFILE,"accountId":FIXTURE_ACCOUNT_ID,"revision":"test","offeringId":"offer-mock-model","workspace":home.path().canonicalize().unwrap(),"tools":["write_file","read_file"],"approvals":true,"interrupt":true,"guide":true,"timeoutSeconds":900,"hardTurnLimit":16}).to_string()).unwrap();
    spawn_configured(home, pinned)
}

fn save_scoped_grant(
    mock: &MockLlmServer,
    home: &tempfile::TempDir,
    workspace: &std::path::Path,
    tools: &[&str],
) {
    let dir = home.path().join(".astra/callers");
    std::fs::create_dir_all(&dir).unwrap();
    let grant = json!({
        "apiUrl": mock.base_url, "login": FIXTURE_PROFILE,
        "accountId": FIXTURE_ACCOUNT_ID, "revision": "test",
        "offeringId": "offer-mock-model", "workspace": workspace.canonicalize().unwrap(),
        "tools": tools, "approvals": true, "interrupt": true, "guide": true,
        "timeoutSeconds": 60, "hardTurnLimit": 8
    });
    std::fs::write(dir.join("test.json"), grant.to_string()).unwrap();
}

fn spawn_configured(home: &tempfile::TempDir, pinned: bool) -> tokio::process::Child {
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
    child
        .current_dir(home.path())
        .env("HOME", home.path())
        .env_remove("ASTRA_ACCESS_TOKEN")
        .env("ASTRA_CLI_CREDENTIALS_DIR", home.path().join(".astra"))
        .env("ASTRA_LOCAL_STATE_ROOT", home.path().join(".astra"))
        .kill_on_drop(true);
    if pinned {
        child.args([
            "serve",
            "stdio",
            "--caller-profile",
            "test",
            "--bound-thread",
            "mock-session",
        ]);
    } else {
        child.args(["serve", "stdio", "--caller-profile", "test"]);
    }
    child
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permissions_reports_user_mode_and_bad_settings_can_be_repaired() {
    let mock = start_mock("completed").await;
    let home = isolated_home();
    let settings = home.path().join(".astra/settings.json");
    let run = |args: &[&str]| {
        let mut cmd = fixture_command(&mock, &home);
        cmd.args(args).stdin(Stdio::null());
        async move {
            tokio::time::timeout(Duration::from_secs(20), cmd.output())
                .await
                .unwrap()
                .unwrap()
        }
    };
    for (mode, label) in [
        ("danger_full_access", "Danger"),
        ("deny", "Deny"),
        ("plan", "Read-only"),
    ] {
        assert!(
            run(&["config", "set", "permission_mode", mode])
                .await
                .status
                .success()
        );
        let output = run(&["permissions"]).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stderr.contains(&format!("Permission mode: {label}")),
            "{stderr}"
        );
    }

    let previous = std::fs::read(&settings).unwrap();
    let rejected = run(&["config", "set", "permission_mode", "typo"]).await;
    assert!(!rejected.status.success());
    assert_eq!(std::fs::read(&settings).unwrap(), previous);
    for invalid in [json!("typo"), json!(true), Value::Null] {
        std::fs::write(&settings, json!({"permission_mode":invalid}).to_string()).unwrap();
        let output = run(&["chat", "-m", "hello"]).await;
        assert_eq!(output.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&output.stderr).contains("permission_mode"));
    }
    assert!(
        run(&["config", "set", "permission_mode", "auto"])
            .await
            .status
            .success()
    );
    assert!(mock.received_requests().is_empty());
}

/// `config` used to offer keys that nothing reads and to report them as set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settings_without_effect_are_refused_and_never_grant_approval() {
    let mock = start_mock("completed").await;
    let home = isolated_home();
    let settings = home.path().join(".astra/settings.json");
    let run = |args: &[&str]| {
        let mut cmd = fixture_command(&mock, &home);
        cmd.args(args).stdin(Stdio::null());
        async move {
            let output = tokio::time::timeout(Duration::from_secs(20), cmd.output())
                .await
                .unwrap()
                .unwrap();
            (
                output.status.success(),
                String::from_utf8(output.stdout).unwrap(),
                String::from_utf8(output.stderr).unwrap(),
            )
        }
    };

    for (key, value) in [
        ("auto_approve", "true"),
        ("theme", "dark"),
        ("verbose", "true"),
    ] {
        let (accepted, _, stderr) = run(&["config", "set", key, value]).await;
        assert!(!accepted, "`config set {key} {value}` reported success");
        assert!(stderr.contains("has no effect"), "{stderr}");
        assert!(!settings.exists(), "{key} was saved");
        let (_, offered, _) = run(&["config", "list"]).await;
        assert!(
            offered.contains("permission_mode") && !offered.contains(key),
            "{offered}"
        );
    }

    // A value saved by an earlier version stays readable and is flagged, but it
    // must not start approving tools.
    std::fs::write(&settings, r#"{"auto_approve":true}"#).unwrap();
    let (_, _, stderr) = run(&["permissions"]).await;
    assert!(stderr.contains("Permission mode: Ask"), "{stderr}");
    let (found, stdout, stderr) = run(&["config", "get", "auto_approve"]).await;
    assert!(found && stdout.trim() == "true", "{stdout}");
    assert!(stderr.contains("has no effect"), "{stderr}");
    let (_, stdout, _) = run(&["config", "list"]).await;
    assert!(stdout.contains("'auto_approve' has no effect"), "{stdout}");

    // The replacement named in the error does change the mode, as printed.
    let (_, _, stderr) = run(&["config", "set", "auto_approve", "true"]).await;
    let suggested = stderr.split('`').nth(1).expect(&stderr);
    let words = shell_words::split(suggested).unwrap();
    let args = words[1..].iter().map(String::as_str).collect::<Vec<_>>();
    assert!(run(&args).await.0, "{suggested}");
    let (_, _, stderr) = run(&["permissions"]).await;
    assert!(stderr.contains("Permission mode: Auto"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relative_root_cannot_read_or_write_user_permission_mode() {
    let mock = start_mock("completed").await;
    let home = isolated_home();
    let dir = home.path().join("state");
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("settings.json");
    let initial = r#"{"permission_mode":"deny"}"#;
    std::fs::write(&path, initial).unwrap();
    for args in [
        &["config", "set", "permission_mode", "auto"][..],
        &["config", "get", "permission_mode"],
        &["config", "list"],
        &["permissions"],
    ] {
        let output = fixture_command(&mock, &home)
            .env("ASTRA_LOCAL_STATE_ROOT", "state")
            .args(args)
            .stdin(Stdio::null())
            .output()
            .await
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{args:?}");
        assert!(
            stderr.contains("absolute") && stderr.contains("ASTRA_LOCAL_STATE_ROOT"),
            "{args:?}: {stderr}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), initial);
    }
    assert!(mock.received_requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn print_needs_no_approval_channel_and_never_sends_executor_authority() {
    for mode in ["prompt", "accept_edits", "danger_full_access", "flag"] {
        let mock = MockLlmServer::start_with_held_slow_answer(common_routes(), RAW_ROOT_ANSWER)
            .await
            .unwrap();
        mock.release_held_response();
        let home = isolated_home();
        let mut cmd = fixture_command(&mock, &home);
        if mode == "flag" {
            cmd.arg("--dangerously-bypass-approvals-and-sandbox");
        } else {
            std::fs::write(
                home.path().join(".astra/settings.json"),
                json!({"permission_mode":mode}).to_string(),
            )
            .unwrap();
        }
        let output = tokio::time::timeout(
            Duration::from_secs(20),
            cmd.args(["--print", "Report the saved result."])
                .stdin(Stdio::null())
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains(DISPLAY_ROOT_ANSWER));
        let requests = mock.received_requests();
        assert_eq!(requests.len(), 1, "{mode}");
        let tools = &requests[0]["context"]["edge_tools"];
        assert!(
            tools.is_null() || tools.as_array().is_some_and(Vec::is_empty),
            "{mode}: unexpected tools {tools}"
        );
        assert!(
            requests[0]["context"]
                .get(astra_turn_types::EXECUTOR_PERMISSION_MODE_CONTEXT_KEY)
                .is_none(),
            "{mode}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chat_danger_setting_yields_to_explicit_cli_mode() {
    use astra_turn_types::EXECUTOR_PERMISSION_MODE_CONTEXT_KEY as MODE;

    for explicit_auto in [false, true] {
        let mock = MockLlmServer::start_with_held_slow_answer(common_routes(), RAW_ROOT_ANSWER)
            .await
            .unwrap();
        mock.release_held_response();
        let home = isolated_home();
        std::fs::write(
            home.path().join(".astra/settings.json"),
            r#"{"permission_mode":"danger_full_access"}"#,
        )
        .unwrap();
        let mut command = fixture_command(&mock, &home);
        command.args([
            "chat",
            "--no-resume",
            "--message",
            "Report the saved result.",
        ]);
        if explicit_auto {
            command.args(["--permission-mode", "auto"]);
        }
        let output = tokio::time::timeout(
            Duration::from_secs(20),
            command.stdin(Stdio::null()).output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let requests = mock.received_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0]["context"].get(MODE).and_then(Value::as_str),
            (!explicit_auto).then_some("danger_full_access")
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_stdio_never_inherits_or_accepts_danger() {
    use astra_cli::cli::mock_llm::ActionStreamEnd;
    use astra_turn_types::EXECUTOR_PERMISSION_MODE_CONTEXT_KEY as MODE;

    for user_setting in [false, true] {
        let mock = MockLlmServer::start_with_routes(
            MockScenario::CompletedAction {
                acknowledge: true,
                end: ActionStreamEnd::Complete,
            },
            common_routes(),
        )
        .await
        .unwrap();
        let home = isolated_home();
        let project = home.path().join("workspace");
        std::fs::create_dir_all(project.join(".astra")).unwrap();
        let settings = r#"{"permission_mode":"danger_full_access"}"#;
        std::fs::write(project.join(".astra/settings.json"), settings).unwrap();
        if user_setting {
            std::fs::write(home.path().join(".astra/settings.json"), settings).unwrap();
        }
        save_scoped_grant(&mock, &home, &project, &["write_file"]);
        let mut child = spawn_configured(&home, false);
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        send(&mut stdin, 1, "initialize", json!({})).await;
        until(&mut lines, |event| event["id"] == "1").await;
        send(&mut stdin, 2, "thread/start", json!({})).await;
        let thread =
            until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
        for (id, mode) in [(3, "danger_full_access"), (4, "bypass"), (5, "auto")] {
            send(
                &mut stdin,
                id,
                "turn/start",
                json!({
                    "threadId": thread, "input": [{"type":"text","text":"fixture"}],
                    "permissionMode": mode
                }),
            )
            .await;
            let expected_id = id.to_string();
            let reply = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let line = lines.next_line().await.unwrap().unwrap();
                    let frame: Value = serde_json::from_str(&line).unwrap();
                    if frame["id"].as_str() == Some(expected_id.as_str()) {
                        break frame;
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(reply["error"]["data"]["code"], "scope_denied");
        }
        assert!(mock.received_requests().is_empty());
        send(
            &mut stdin,
            6,
            "turn/start",
            json!({
                "threadId": thread, "input": [{"type":"text","text":"fixture"}]
            }),
        )
        .await;
        until(&mut lines, |event| event["method"] == "turn/completed").await;
        let requests = mock.received_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["interaction_mode"], "deny");
        assert!(requests[0]["context"].get(MODE).is_none());
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approval_response_waits_for_server_without_blocking_guidance() {
    use axum::{Json, http::StatusCode, routing::post};
    use std::sync::Arc;
    use tokio::sync::Notify;

    for case in ["confirmed", "superseded", "unconfirmed"] {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let routes = common_routes()
            .route(
                "/approval/respond",
                post({
                    let entered = entered.clone();
                    let release = release.clone();
                    move || {
                        let entered = entered.clone();
                        let release = release.clone();
                        async move {
                            entered.notify_one();
                            release.notified().await;
                            match case {
                                "confirmed" => (StatusCode::OK, Json(json!({"ok":true}))),
                                "superseded" => (
                                    StatusCode::CONFLICT,
                                    Json(json!({"error_code":"run_interaction_superseded"})),
                                ),
                                _ => (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    Json(json!({"error":"unavailable"})),
                                ),
                            }
                        }
                    }
                }),
            )
            .route(
                "/chat/runs/mock-run-agent-root/intents",
                post(|Json(body): Json<Value>| async move {
                    Json(
                        json!({"run_id":"mock-run-agent-root", "intent_id":body["intent_id"],
                    "status":"accepted_remote", "duplicate":false, "event_index":7}),
                    )
                }),
            );
        let mock = MockLlmServer::start_with_held_orchestration_and_routes(
            MockScenario::AgentThenComplete,
            false,
            routes,
        )
        .await
        .unwrap();
        let home = isolated_home();
        let mut child = spawn_stdio(&mock, &home);
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        send(&mut stdin, 1, "initialize", json!({})).await;
        until(&mut lines, |event| event["id"] == "1").await;
        send(&mut stdin, 2, "thread/start", json!({})).await;
        let thread =
            until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
        send(
            &mut stdin,
            3,
            "turn/start",
            json!({"threadId":thread, "permissionMode":"prompt",
            "input":[{"type":"text","text":"Do the work."}]}),
        )
        .await;
        let turn =
            until(&mut lines, |event| event["id"] == "3").await["result"]["actionId"].clone();
        until(&mut lines, |event| event["method"] == "turn/runBound").await;
        mock.send_held_stream_event(json!({"type":"approval_required", "session_id":"mock-session",
            "run_id":"mock-run-agent-root", "request_id":"approval-test", "tool":"write_file", "detail":"src/file.rs"}));
        let approval = until(&mut lines, |event| event["method"] == "approval/requested").await;
        let approval_id = approval["params"]["approval"]["id"].clone();
        send(
            &mut stdin,
            4,
            "approval/respond",
            json!({"approvalId":approval_id,"decision":"allow_once"}),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(3), entered.notified())
            .await
            .unwrap();

        // An in-flight Server callback must not prevent another RPC from progressing,
        // and it must not have produced a success response yet.
        send(
            &mut stdin,
            5,
            "turn/guide",
            json!({"threadId":thread,"actionId":turn,
            "intentId":uuid::Uuid::new_v4().to_string(),"text":"Continue carefully."}),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let event: Value =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                assert_ne!(
                    event["id"], "4",
                    "approval was acknowledged before the Server: {event}"
                );
                if event["id"] == "5" {
                    assert_eq!(event["result"]["status"], "accepted_remote");
                    break;
                }
            }
        })
        .await
        .unwrap();
        release.notify_one();
        let (response, closed) = tokio::time::timeout(Duration::from_secs(10), async {
            let mut closed = false;
            loop {
                let event: Value =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                closed |= event["method"] == "approval/closed"
                    && event["params"]["approvalId"] == approval_id;
                if event["id"] == "4" {
                    break (event, closed);
                }
            }
        })
        .await
        .unwrap();
        match case {
            "confirmed" => {
                assert_eq!(response["result"]["ok"], true);
                assert!(!closed);
            }
            "superseded" => {
                assert_eq!(response["error"]["data"]["code"], "approval_closed");
                assert!(closed);
            }
            _ => {
                assert_eq!(response["error"]["data"]["code"], "approval_unconfirmed");
                assert_eq!(response["error"]["data"]["commitUnknown"], true);
                assert!(closed);
            }
        }
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guidance_disposition_is_drained_before_turn_completion_under_backpressure() {
    use axum::{Json, routing::post};

    for block_stdout in [false, true] {
        let routes = common_routes().route(
            "/chat/runs/mock-run-agent-root/intents",
            post(|Json(body): Json<Value>| async move {
                Json(
                    json!({"run_id":"mock-run-agent-root", "intent_id":body["intent_id"],
                "status":"accepted_remote", "duplicate":false, "event_index":7}),
                )
            }),
        );
        let mock = MockLlmServer::start_with_held_orchestration_and_routes(
            MockScenario::AgentThenComplete,
            false,
            routes,
        )
        .await
        .unwrap();
        let home = isolated_home();
        let mut child = spawn_stdio(&mock, &home);
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        send(&mut stdin, 1, "initialize", json!({})).await;
        until(&mut lines, |event| event["id"] == "1").await;
        send(&mut stdin, 2, "thread/start", json!({})).await;
        let thread =
            until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
        send(
            &mut stdin,
            3,
            "turn/start",
            json!({"threadId":thread,
            "input":[{"type":"text","text":"Do the work."}]}),
        )
        .await;
        let turn =
            until(&mut lines, |event| event["id"] == "3").await["result"]["actionId"].clone();
        until(&mut lines, |event| event["method"] == "turn/runBound").await;
        let intent = uuid::Uuid::new_v4().to_string();
        send(
            &mut stdin,
            4,
            "turn/guide",
            json!({"threadId":thread,"actionId":turn,"intentId":intent,"text":"first"}),
        )
        .await;
        until(&mut lines, |event| event["id"] == "4").await;
        if block_stdout {
            mock.send_held_stream_event(json!({"type":"text_delta","run_id":"mock-run-agent-root","content":"x".repeat(512*1024)}));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        mock.send_held_stream_event(json!({"type":"user_intent_returned","run_id":"mock-run-agent-root",
            "intent_id":intent,"delivery":"guide_current_run","status":"returned","event_index":7,"content":"first"}));
        let mut saw_disposition = false;
        if !block_stdout {
            let event = until(&mut lines, |event| {
                event["method"] == "turn/userIntentReturned"
            })
            .await;
            saw_disposition = event["params"]["intentId"] == intent;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        mock.release_held_response();
        if block_stdout {
            tokio::time::sleep(Duration::from_millis(900)).await;
        }
        let mut saw_large_output = false;
        let completed = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let line = lines.next_line().await.unwrap().unwrap();
                saw_large_output |= line.len() > 65_536;
                let event: Value = serde_json::from_str(&line).unwrap();
                saw_disposition |= event["method"] == "turn/userIntentReturned"
                    && event["params"]["intentId"] == intent;
                if event["method"] == "turn/completed" {
                    break event;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(completed["params"]["status"], "completed");
        assert!(
            saw_disposition,
            "guidance result must precede turn completion"
        );
        assert!(
            !block_stdout || saw_large_output,
            "fixture must exercise blocked stdout"
        );
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_guidance_is_admitted_to_the_exact_run_without_interrupting_approval() {
    use axum::{
        Json,
        extract::State,
        http::{HeaderMap, StatusCode},
        response::IntoResponse,
        routing::post,
    };
    use std::sync::Arc;
    use tokio::sync::Mutex;

    let received = Arc::new(Mutex::new(Vec::new()));
    let routes = common_routes().merge(
        axum::Router::new()
            .route(
                "/chat/runs/mock-run-tool/intents",
                post(
                    |State(received): State<Arc<Mutex<Vec<Value>>>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        assert_eq!(headers["authorization"], format!("Bearer {FIXTURE_TOKEN}"));
                        let mut received = received.lock().await;
                        let duplicate = body["input"]["content"] == "Original after conflict."
                            || received.iter().any(|previous: &Value| {
                                previous["intent_id"] == body["intent_id"]
                                    && previous["input"] == body["input"]
                            });
                        received.push(body.clone());
                        if body["input"]["content"] == "Changed text." {
                            let attempts = received
                                .iter()
                                .filter(|request| request["input"]["content"] == "Changed text.")
                                .count();
                            if attempts == 2 {
                                return StatusCode::REQUEST_TIMEOUT.into_response();
                            }
                            return (
                                StatusCode::CONFLICT,
                                Json(json!({
                                    "error_code":"run_intent_identity_conflict"
                                })),
                            )
                                .into_response();
                        }
                        Json(json!({
                            "run_id":"mock-run-tool", "intent_id":body["intent_id"],
                            "status":"accepted_remote", "duplicate":duplicate, "event_index":8,
                        }))
                        .into_response()
                    },
                ),
            )
            .with_state(received.clone()),
    );
    let mock = MockLlmServer::start_with_routes(MockScenario::ToolThenComplete, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut stderr = child.stderr.take().unwrap();
    let drain = tokio::spawn(async move {
        let mut diagnostics = Vec::new();
        let _ = stderr.read_to_end(&mut diagnostics).await;
    });

    send(&mut stdin, 1, "initialize", json!({})).await;
    let initialized = until(&mut lines, |event| event["id"] == "1").await;
    assert!(
        initialized["result"]["capabilities"]["methods"]
            .as_array()
            .unwrap()
            .contains(&json!("turn/guide"))
    );
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let bound = until(&mut lines, |event| event["id"] == "2").await;
    let thread = &bound["result"]["threadId"];
    send(
        &mut stdin,
        3,
        "turn/start",
        json!({
            "threadId": thread, "input": [{"type":"text","text":"Run the tool."}],
            "permissionMode":"prompt"
        }),
    )
    .await;
    let started = until(&mut lines, |event| event["id"] == "3").await;
    let turn = &started["result"]["actionId"];
    let intent = uuid::Uuid::new_v4().to_string();
    send(
        &mut stdin,
        4,
        "turn/guide",
        json!({
            "threadId":thread, "actionId": turn, "intentId":intent,
            "text":"Also explain the expected result."
        }),
    )
    .await;
    let mut approval = None;
    let mut receipt = None;
    let mut run_bound = None;
    until(&mut lines, |event| {
        assert_ne!(
            event["method"], "turn/completed",
            "guidance interrupted the turn"
        );
        if event["method"] == "approval/requested" {
            approval = Some(event["params"]["approval"]["id"].clone());
        } else if event["method"] == "turn/runBound" {
            run_bound = Some(event["params"].clone());
        } else if event["id"] == "4" {
            receipt = Some(event["result"].clone());
        }
        approval.is_some() && receipt.is_some() && run_bound.is_some()
    })
    .await;
    let receipt = receipt.unwrap();
    assert_eq!(receipt["intentId"], intent);
    assert_eq!(receipt["runId"], "mock-run-tool");
    assert_eq!(receipt["status"], "accepted_remote");
    let run_bound = run_bound.unwrap();
    assert_eq!(run_bound["threadId"], *thread);
    assert_eq!(run_bound["actionId"], *turn);
    assert_eq!(run_bound["runId"], "mock-run-tool");

    send(
        &mut stdin,
        5,
        "turn/guide",
        json!({
            "threadId":thread, "actionId": uuid::Uuid::new_v4(), "intentId":intent, "text":"Wrong turn."
        }),
    )
    .await;
    let rejected = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame["id"] == "5" {
                break frame;
            }
            assert_ne!(frame["method"], "turn/completed");
        }
    })
    .await
    .unwrap();
    assert_eq!(rejected["error"]["data"]["code"], "guidance_unconfirmed");
    assert_eq!(rejected["error"]["data"]["attemptNotAdmitted"], true);
    assert_eq!(
        received.lock().await.as_slice(),
        &[json!({
            "intent_id":intent, "delivery":"guide_current_run",
            "input":{"content":"Also explain the expected result."}
        })]
    );

    // This identity was admitted by another client, so this process has no
    // cached binding until the conflicting retry reaches the Server.
    let conflict_intent = uuid::Uuid::new_v4().to_string();
    send(
        &mut stdin,
        9,
        "turn/guide",
        json!({
            "threadId":thread, "actionId":turn, "intentId":conflict_intent,
            "text":"Changed text."
        }),
    )
    .await;
    let conflict = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let event: Value = serde_json::from_str(&line).unwrap();
            if event["id"] == "9" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(conflict["error"]["data"]["code"], "guidance_unconfirmed");
    assert!(
        conflict["error"]["message"]
            .as_str()
            .unwrap()
            .contains("different guidance")
    );
    // Lose one conflict response, then receive it on the exact retry. The
    // retained speculative binding must not become the input authority.
    for id in [12, 13] {
        send(
            &mut stdin,
            id,
            "turn/guide",
            json!({
                "threadId":thread, "actionId":turn, "intentId":conflict_intent,
                "text":"Changed text."
            }),
        )
        .await;
        let rejected = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let line = lines.next_line().await.unwrap().unwrap();
                let event: Value = serde_json::from_str(&line).unwrap();
                if event["id"].as_str().and_then(|s| s.parse::<u64>().ok()) == Some(id) {
                    break event;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(rejected["error"]["data"]["code"], "guidance_unconfirmed");
    }
    send(
        &mut stdin,
        10,
        "turn/guide",
        json!({
            "threadId":thread, "actionId":turn, "intentId":conflict_intent,
            "text":"Original after conflict."
        }),
    )
    .await;
    let retried = until(&mut lines, |event| event["id"] == "10").await;
    assert_eq!(retried["result"]["duplicate"], true);
    let next_intent = uuid::Uuid::new_v4().to_string();
    send(
        &mut stdin,
        11,
        "turn/guide",
        json!({
            "threadId":thread, "actionId":turn, "intentId":next_intent,
            "text":"Next instruction."
        }),
    )
    .await;
    let next = until(&mut lines, |event| event["id"] == "11").await;
    assert_eq!(next["result"]["intentId"], next_intent);

    send(
        &mut stdin,
        6,
        "approval/respond",
        json!({
            "approvalId":approval.unwrap(), "decision":"allow_once"
        }),
    )
    .await;
    let terminal = until(&mut lines, |event| event["method"] == "turn/completed").await;
    assert_eq!(terminal["params"]["actionId"], *turn);
    assert_eq!(terminal["params"]["status"], "completed");

    // The client may have discarded the first RPC receipt even though stdout
    // delivered it. A later retry must not misclassify that original intent.
    send(
        &mut stdin,
        7,
        "turn/guide",
        json!({
            "threadId":thread, "actionId":turn, "runId":"mock-run-tool", "intentId":intent,
            "text":"Also explain the expected result."
        }),
    )
    .await;
    let retry = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let event: Value = serde_json::from_str(&line).unwrap();
            if event["id"] == "7" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(retry["error"]["data"]["code"], "guidance_unconfirmed");
    assert_eq!(retry["error"]["data"]["commitUnknown"], true);
    assert_eq!(retry["error"]["data"]["runId"], "mock-run-tool");
    send(
        &mut stdin,
        8,
        "turn/guide",
        json!({
            "threadId":thread, "actionId":turn, "intentId":intent,
            "text":"Also explain the expected result."
        }),
    )
    .await;
    let retry_without_run = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let event: Value = serde_json::from_str(&line).unwrap();
            if event["id"] == "8" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        retry_without_run["error"]["data"]["code"],
        "guidance_unconfirmed"
    );
    assert_eq!(retry_without_run["error"]["data"]["intentId"], intent);
    assert_eq!(retry_without_run["error"]["data"]["commitUnknown"], true);
    assert_eq!(
        retry_without_run["error"]["data"]["attemptNotAdmitted"],
        true
    );
    let fresh = uuid::Uuid::new_v4().to_string();
    send(
        &mut stdin,
        14,
        "turn/guide",
        json!({
            "threadId":thread, "actionId":turn, "intentId":fresh, "text":"A new instruction."
        }),
    )
    .await;
    let first = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            if event["id"] == "14" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(first["error"]["data"]["attemptNotAdmitted"], true);
    assert_eq!(first["error"]["data"]["intentId"], fresh);
    assert_eq!(received.lock().await.len(), 6);
    drop(stdin);
    let _ = child.wait().await.unwrap();
    let _ = drain.await;
}

fn spawn_with_artifacts(mock: &MockLlmServer, home: &tempfile::TempDir) -> tokio::process::Child {
    save_scoped_grant(mock, home, home.path(), &[]);
    let path = home.path().join(".astra/callers/test.json");
    let mut grant: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    grant["artifactRefs"] = json!(true);
    std::fs::write(path, grant.to_string()).unwrap();
    spawn_configured(home, false)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupt_cancels_first_artifact_fetch_before_chat_admission() {
    use axum::{
        Json,
        extract::Path,
        routing::{delete, get},
    };
    let fetching = std::sync::Arc::new(tokio::sync::Notify::new());
    let signal = fetching.clone();
    let routes = common_routes()
        .route("/sessions/{session}/artifacts/{artifact}", get(move || async move {
            signal.notify_one();
            std::future::pending::<String>().await
        }))
        .route("/chat/runs/{action}/stream", get(|Path(action): Path<String>| async move {
            let absent = json!({"type":"error","error_code":"chat_action_not_visible","http_status":404});
            ([(astra_server_types::CHAT_ACTION_HEADER, action)], format!("data: {absent}\n\n"))
        }))
        .route("/chat/actions/{action}", delete(|Path(action): Path<String>| async move {
            Json(json!({"action_id":action,"session_id":"mock-session","stopped_before_admission":true}))
        }));
    let mock = MockLlmServer::start_with_routes(MockScenario::UnboundStream, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_with_artifacts(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut stdin, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
    let action = uuid::Uuid::new_v4();
    send(&mut stdin, 3, "turn/start", json!({"threadId":thread,"actionId":action,
        "input":[{"type":"artifactRef","handle":format!("artifact://session/explain-analyze/{}", "a".repeat(64))}]})).await;
    tokio::time::timeout(Duration::from_secs(5), fetching.notified())
        .await
        .expect("artifact fetch started");
    send(
        &mut stdin,
        4,
        "turn/interrupt",
        json!({"threadId":thread,"actionId":action}),
    )
    .await;
    let mut ack = false;
    let terminal = tokio::time::timeout(
        Duration::from_secs(3),
        until(&mut lines, |event| {
            if event["id"] == "4" {
                assert_eq!(event["result"]["requestId"], "3");
                ack = true;
            }
            assert_ne!(event["method"], "turn/admitted");
            event["method"] == "turn/completed"
        }),
    )
    .await
    .expect("interrupt must not wait for artifact retrieval");
    assert!(ack);
    assert_eq!(terminal["params"]["basis"], "stopped_before_admission");
    assert!(mock.received_requests().is_empty());
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupt_bypasses_conflicting_start_with_stalled_artifact() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let routes = common_routes()
        .route(
            "/sessions/{session}/artifacts/{artifact}",
            axum::routing::get(std::future::pending::<String>),
        )
        .route(
            "/chat/runs/{action}/stream",
            axum::routing::get({
                let attempts = attempts.clone();
                move || {
                    attempts.fetch_add(1, Ordering::Relaxed);
                    async { axum::http::StatusCode::NOT_FOUND }
                }
            }),
        );
    let mock = MockLlmServer::start_with_routes(MockScenario::UnboundStream, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_with_artifacts(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut stdin, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
    send(
        &mut stdin,
        3,
        "turn/start",
        json!({
            "threadId":thread,"input":[{"type":"text","text":"Do the work."}]
        }),
    )
    .await;
    let turn = until(&mut lines, |event| event["id"] == "3").await["result"]["actionId"].clone();
    // The preview proves the SSE reader is active while no Run is bound.
    until(&mut lines, |event| {
        event["method"] == "item/agentMessage/delta"
    })
    .await;
    send(
        &mut stdin,
        5,
        "turn/start",
        json!({"threadId":thread,"input":[{"type":"artifactRef",
            "handle":format!("artifact://session/explain-analyze/{}", "a".repeat(64))}]}),
    )
    .await;
    send(
        &mut stdin,
        4,
        "turn/interrupt",
        json!({"threadId":thread,"actionId":turn}),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), async {
        let (mut conflict, mut ack, mut deferred) = (false, false, false);
        while !(conflict && ack && deferred) {
            let line = lines.next_line().await.unwrap().unwrap();
            let event: Value = serde_json::from_str(&line).unwrap();
            match event["id"].as_str() {
                Some("5") => {
                    assert_eq!(event["error"]["data"]["code"], "turn_conflict", "{event}");
                    conflict = true;
                }
                Some("4") => {
                    assert_eq!(event["result"]["requestId"], "3", "{event}");
                    ack = true;
                }
                _ if event["method"] == "turn/deferred" => {
                    assert_eq!(event["params"]["reason"], "observation_unavailable");
                    deferred = true;
                }
                _ => assert!(event.get("error").is_none(), "{event}"),
            }
        }
    })
    .await
    .expect("interrupt must not wait for artifact retrieval or Run binding");
    assert_eq!(
        attempts.load(Ordering::Relaxed),
        3,
        "exhaust stop observations before deferring"
    );
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_turn_recovers_guidance_binding_and_dispositions() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{
        Json,
        extract::Path,
        http::HeaderMap,
        response::IntoResponse,
        routing::{get, post},
    };
    use std::sync::Arc;
    use tokio::sync::Mutex;

    let action = uuid::Uuid::new_v4().to_string();
    let applied_intent = uuid::Uuid::new_v4().to_string();
    let returned_intent = uuid::Uuid::new_v4().to_string();
    let received = Arc::new(Mutex::new(Vec::new()));
    let stream_action = action.clone();
    let stream_applied = applied_intent.clone();
    let stream_returned = returned_intent.clone();
    let routes = common_routes()
        .route(
            "/chat/runs/{action}/stream",
            get(move |Path(id): Path<String>| {
                let expected_action = stream_action.clone();
                let applied_intent = stream_applied.clone();
                let returned_intent = stream_returned.clone();
                async move {
                    assert_eq!(id, expected_action);
                    let events = [
                        json!({"type":"session_info","run_id":"recovered-run","session_id":"mock-session"}),
                        json!({"type":"user_intent_applied","index":0,"run_id":"another-run",
                            "intent_id":"foreign-intent","delivery":"guide_current_run","status":"applied",
                            "event_index":6,"content":"Must not be projected"}),
                        json!({"type":"user_intent_applied","index":0,"run_id":"recovered-run",
                            "intent_id":applied_intent,"delivery":"guide_current_run","status":"applied",
                            "event_index":7,"content":"Recovered applied guidance"}),
                        json!({"type":"user_intent_returned","index":1,"run_id":"recovered-run",
                            "intent_id":returned_intent,"delivery":"guide_current_run","status":"returned",
                            "event_index":8,"content":"Recovered returned guidance"}),
                    ];
                    let body: String = events
                        .iter()
                        .map(|event| format!("data: {event}\n\n"))
                        .collect();
                    ([(CHAT_ACTION_HEADER, id.as_str())], body).into_response()
                }
            }),
        )
        .route(
            "/chat/runs/recovered-run/intents",
            post({
                let received = received.clone();
                move |headers: HeaderMap, Json(body): Json<Value>| {
                    let received = received.clone();
                    async move {
                        assert_eq!(headers["authorization"], format!("Bearer {FIXTURE_TOKEN}"));
                        received.lock().await.push(body.clone());
                        Json(json!({
                            "run_id":"recovered-run", "intent_id":body["intent_id"],
                            "status":"accepted_remote", "duplicate":false, "event_index":9,
                        }))
                    }
                }
            }),
        );
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_pinned(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;

    send(
        &mut stdin,
        1,
        "turn/observe",
        json!({
            "threadId":"mock-session", "actionId":action, "actionScope":scope,

        }),
    )
    .await;
    until(&mut lines, |event| event["id"] == "1").await;
    let run_bound = until(&mut lines, |event| event["method"] == "turn/runBound").await;
    assert_eq!(run_bound["params"]["runId"], "recovered-run");
    assert_eq!(run_bound["params"]["actionId"], action);
    let applied = until(&mut lines, |event| {
        event["method"] == "turn/userIntentApplied"
    })
    .await;
    assert_eq!(applied["params"]["intentId"], applied_intent);
    assert_eq!(applied["params"]["eventIndex"], 7);
    let returned = until(&mut lines, |event| {
        event["method"] == "turn/userIntentReturned"
    })
    .await;
    assert_eq!(returned["params"]["intentId"], returned_intent);
    assert_eq!(returned["params"]["eventIndex"], 8);

    let intent = uuid::Uuid::new_v4().to_string();
    send(
        &mut stdin,
        2,
        "turn/guide",
        json!({
            "threadId":"mock-session", "actionId":action, "intentId":intent,
            "text":"Guide the recovered Run."
        }),
    )
    .await;
    let receipt = until(&mut lines, |event| event["id"] == "2").await;
    assert_eq!(receipt["result"]["runId"], "recovered-run");
    assert_eq!(receipt["result"]["intentId"], intent);
    assert_eq!(receipt["result"]["status"], "accepted_remote");
    assert_eq!(received.lock().await.len(), 1);

    child.kill().await.unwrap();
    drop(stdin);
    let _ = child.wait().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guidance_requests_preserve_stdio_order_when_first_post_is_delayed() {
    use axum::{Json, http::HeaderMap, routing::post};
    use std::sync::Arc;
    use tokio::sync::{Mutex, Notify};

    let first_intent = uuid::Uuid::new_v4().to_string();
    let second_intent = uuid::Uuid::new_v4().to_string();
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let first_started = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let routes = common_routes().route(
        "/chat/runs/mock-run-tool/intents",
        post({
            let first_intent = first_intent.clone();
            let attempts = attempts.clone();
            let first_started = first_started.clone();
            let release_first = release_first.clone();
            move |headers: HeaderMap, Json(body): Json<Value>| {
                let first_intent = first_intent.clone();
                let attempts = attempts.clone();
                let first_started = first_started.clone();
                let release_first = release_first.clone();
                async move {
                    assert_eq!(headers["authorization"], format!("Bearer {FIXTURE_TOKEN}"));
                    let intent_id = body["intent_id"].as_str().unwrap().to_owned();
                    attempts.lock().await.push(intent_id.clone());
                    if intent_id == first_intent {
                        first_started.notify_one();
                        release_first.notified().await;
                    }
                    Json(json!({
                        "run_id":"mock-run-tool", "intent_id":intent_id,
                        "status":"accepted_remote", "duplicate":false, "event_index":8,
                    }))
                }
            }
        }),
    );
    let mock = MockLlmServer::start_with_routes(MockScenario::ToolThenComplete, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();

    send(&mut stdin, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let bound = until(&mut lines, |event| event["id"] == "2").await;
    let thread = bound["result"]["threadId"].clone();
    send(
        &mut stdin,
        3,
        "turn/start",
        json!({
            "threadId":thread, "input":[{"type":"text","text":"Run the tool."}],
            "permissionMode":"prompt"
        }),
    )
    .await;
    let started = until(&mut lines, |event| event["id"] == "3").await;
    let turn = started["result"]["actionId"].clone();
    let approval = until(&mut lines, |event| event["method"] == "approval/requested").await;

    send(
        &mut stdin,
        4,
        "turn/guide",
        json!({
            "threadId":thread, "actionId":turn, "intentId":first_intent,
            "text":"First correction."
        }),
    )
    .await;
    send(
        &mut stdin,
        5,
        "turn/guide",
        json!({
            "threadId":thread, "actionId":turn, "intentId":second_intent,
            "text":"Latest correction."
        }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), first_started.notified())
        .await
        .expect("the first guidance POST should reach the fixture");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        attempts.lock().await.as_slice(),
        std::slice::from_ref(&first_intent)
    );

    release_first.notify_one();
    let first = until(&mut lines, |event| event["id"] == "4").await;
    assert_eq!(first["result"]["intentId"], first_intent);
    let second = until(&mut lines, |event| event["id"] == "5").await;
    assert_eq!(second["result"]["intentId"], second_intent);
    assert_eq!(
        attempts.lock().await.as_slice(),
        &[first_intent.clone(), second_intent.clone()]
    );

    send(
        &mut stdin,
        6,
        "approval/respond",
        json!({
            "approvalId":approval["params"]["approval"]["id"], "decision":"allow_once"
        }),
    )
    .await;
    until(&mut lines, |event| event["method"] == "turn/completed").await;
    drop(stdin);
    let _ = child.wait().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settled_turn_guidance_does_not_block_a_new_run() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{
        Json,
        body::Body,
        extract::Path,
        http::Response,
        routing::{get, post},
    };
    use futures_util::StreamExt;
    use std::{
        convert::Infallible,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use tokio::sync::Notify;

    let old_posts = Arc::new(AtomicUsize::new(0));
    let old_started = Arc::new(Notify::new());
    let new_started = Arc::new(Notify::new());
    let routes = common_routes()
        .route("/chat/runs/mock-run-tool/intents", post({
            let old_posts = old_posts.clone();
            let old_started = old_started.clone();
            move |Json(_): Json<Value>| {
                let old_posts = old_posts.clone();
                let old_started = old_started.clone();
                async move {
                    old_posts.fetch_add(1, Ordering::SeqCst);
                    old_started.notify_one();
                    std::future::pending::<Json<Value>>().await
                }
            }
        }))
        .route("/chat/runs/recovered-run/intents", post({
            let new_started = new_started.clone();
            move |Json(body): Json<Value>| {
                let new_started = new_started.clone();
                async move {
                    new_started.notify_one();
                    Json(json!({"run_id":"recovered-run", "intent_id":body["intent_id"],
                        "status":"accepted_remote", "duplicate":false, "event_index":2}))
                }
            }
        }))
        .route("/chat/runs/{action}/stream", get(|Path(id): Path<String>| async move {
            let data = format!("data: {}\n\n", json!({"type":"session_info", "run_id":"recovered-run", "session_id":"mock-session"}));
            let stream = futures_util::stream::once(async move { Ok::<_, Infallible>(data) })
                .chain(futures_util::stream::pending());
            Response::builder().status(200).header("content-type", "text/event-stream")
                .header(CHAT_ACTION_HEADER, id).body(Body::from_stream(stream)).unwrap()
        }));
    let mock = MockLlmServer::start_with_routes(MockScenario::ToolThenComplete, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
    send(&mut stdin, 1, "thread/start", json!({})).await;
    let thread = until(&mut lines, |v| v["id"] == "1").await["result"]["threadId"].clone();
    send(
        &mut stdin,
        2,
        "turn/start",
        json!({"threadId":thread,
        "input":[{"type":"text", "text":"Run the tool."}], "permissionMode":"prompt"}),
    )
    .await;
    let turn = until(&mut lines, |v| v["id"] == "2").await["result"]["actionId"].clone();
    let approval = until(&mut lines, |v| v["method"] == "approval/requested").await;
    let old = json!({"threadId":thread, "actionId":turn, "intentId":uuid::Uuid::new_v4().to_string(), "text":"old"});
    send(&mut stdin, 3, "turn/guide", old.clone()).await;
    tokio::time::timeout(Duration::from_secs(3), old_started.notified())
        .await
        .unwrap();
    send(
        &mut stdin,
        4,
        "approval/respond",
        json!({"approvalId":approval["params"]["approval"]["id"], "decision":"allow_once"}),
    )
    .await;
    let mut old_reply = None;
    let mut completed = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while old_reply.is_none() || !completed {
            let event: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            if event["id"] == "3" {
                old_reply = Some(event);
            } else if event["method"] == "turn/completed" {
                completed = true;
            }
        }
    })
    .await
    .unwrap();
    let old_reply = old_reply.unwrap();
    assert_eq!(old_reply["error"]["data"]["code"], "guidance_unconfirmed");
    assert_eq!(old_reply["error"]["data"]["commitUnknown"], true);
    assert_eq!(old_reply["error"]["data"]["runId"], "mock-run-tool");
    // Retrying while idle is still allowed, but may not hold the next Run.
    send(&mut stdin, 5, "turn/guide", old.clone()).await;
    tokio::time::timeout(Duration::from_secs(3), old_started.notified())
        .await
        .unwrap();
    let action = uuid::Uuid::new_v4().to_string();
    send(
        &mut stdin,
        6,
        "turn/observe",
        json!({"threadId":thread, "actionId":action, "actionScope":scope}),
    )
    .await;
    let mut retry = None;
    let mut connected = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while retry.is_none() || !connected {
            let event: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            if event["id"] == "5" {
                retry = Some(event);
            } else if event["method"] == "turn/status" && event["params"]["status"] == "connected" {
                connected = true;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        retry.unwrap()["error"]["data"]["code"],
        "guidance_unconfirmed"
    );
    send(
        &mut stdin,
        7,
        "turn/guide",
        json!({"threadId":thread, "actionId":action,
        "intentId":uuid::Uuid::new_v4().to_string(), "text":"new"}),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), new_started.notified())
        .await
        .unwrap();
    let reply = until(&mut lines, |v| v["id"] == "7").await;
    assert_eq!(reply["result"]["status"], "accepted_remote");
    // An old exact retry during another active turn is rejected locally.
    send(&mut stdin, 8, "turn/guide", old).await;
    let reply = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let event: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            if event["id"] == "8" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(reply["error"]["data"]["code"], "guidance_unconfirmed");
    assert_eq!(reply["error"]["data"]["attemptNotAdmitted"], true);
    assert_eq!(old_posts.load(Ordering::SeqCst), 2);
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unconfirmed_guidance_exact_retry_survives_turn_settlement() {
    use axum::{
        Json,
        http::{HeaderMap, StatusCode},
        response::IntoResponse,
        routing::post,
    };
    use std::sync::Arc;
    use tokio::sync::Mutex;

    let calls = Arc::new(Mutex::new(Vec::new()));
    let routes = common_routes().route(
        "/chat/runs/mock-run-tool/intents",
        post({
            let calls = calls.clone();
            move |headers: HeaderMap, Json(body): Json<Value>| {
                let calls = calls.clone();
                async move {
                    assert_eq!(headers["authorization"], format!("Bearer {FIXTURE_TOKEN}"));
                    let mut calls = calls.lock().await;
                    calls.push(body.clone());
                    if calls.len() == 1 {
                        // The fixture committed the request but its acknowledgement
                        // was lost. The exact retry below returns the same cursor.
                        StatusCode::REQUEST_TIMEOUT.into_response()
                    } else {
                        Json(json!({
                            "run_id":"mock-run-tool", "intent_id":body["intent_id"],
                            "status":"accepted_remote", "duplicate":true, "event_index":8,
                        }))
                        .into_response()
                    }
                }
            }
        }),
    );
    let mock = MockLlmServer::start_with_routes(MockScenario::ToolThenComplete, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();

    send(&mut stdin, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let bound = until(&mut lines, |event| event["id"] == "2").await;
    let thread = bound["result"]["threadId"].clone();
    send(
        &mut stdin,
        3,
        "turn/start",
        json!({
            "threadId":thread, "input":[{"type":"text","text":"Run the tool."}],
            "permissionMode":"prompt"
        }),
    )
    .await;
    let started = until(&mut lines, |event| event["id"] == "3").await;
    let turn = started["result"]["actionId"].clone();
    let approval = until(&mut lines, |event| event["method"] == "approval/requested").await;
    let intent = uuid::Uuid::new_v4().to_string();
    let guidance = json!({
        "threadId":thread, "actionId":turn, "intentId":intent,
        "text":"Preserve this exact guidance."
    });
    send(&mut stdin, 4, "turn/guide", guidance.clone()).await;
    let failure = loop {
        let line = lines.next_line().await.unwrap().unwrap();
        let frame: Value = serde_json::from_str(&line).unwrap();
        if frame["id"] == "4" {
            break frame;
        }
    };
    assert_eq!(failure["error"]["data"]["code"], "guidance_unconfirmed");
    assert_eq!(failure["error"]["data"]["commitUnknown"], true);
    assert_eq!(failure["error"]["data"]["runId"], "mock-run-tool");
    assert_eq!(failure["error"]["data"]["intentId"], intent);

    // A later instruction cannot be allowed to overtake the uncertain POST.
    send(
        &mut stdin,
        7,
        "turn/guide",
        json!({
            "threadId":thread, "actionId":turn, "intentId":uuid::Uuid::new_v4().to_string(),
            "text":"A later instruction."
        }),
    )
    .await;
    let rejected = loop {
        let line = lines.next_line().await.unwrap().unwrap();
        let frame: Value = serde_json::from_str(&line).unwrap();
        if frame["id"] == "7" {
            break frame;
        }
    };
    assert_eq!(rejected["error"]["data"]["code"], "guidance_unconfirmed");
    assert_eq!(calls.lock().await.len(), 1);

    send(
        &mut stdin,
        5,
        "approval/respond",
        json!({
            "approvalId":approval["params"]["approval"]["id"], "decision":"allow_once"
        }),
    )
    .await;
    until(&mut lines, |event| event["method"] == "turn/completed").await;

    let mut retry = guidance;
    retry["runId"] = failure["error"]["data"]["runId"].clone();
    send(&mut stdin, 6, "turn/guide", retry).await;
    let receipt = until(&mut lines, |event| event["id"] == "6").await;
    assert_eq!(receipt["result"]["runId"], "mock-run-tool");
    assert_eq!(receipt["result"]["intentId"], intent);
    assert_eq!(receipt["result"]["duplicate"], true);
    assert_eq!(receipt["result"]["eventIndex"], 8);
    let calls = calls.lock().await;
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], calls[1]);
    drop(calls);

    drop(stdin);
    let _ = child.wait().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_guidance_queue_rejects_without_blocking_interrupt() {
    use axum::{Json, routing::post};
    use std::sync::Arc;
    use tokio::sync::Notify;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let routes = common_routes().route(
        "/chat/runs/mock-run-tool/intents",
        post({
            let entered = entered.clone();
            let release = release.clone();
            move |Json(body): Json<Value>| {
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    Json(json!({
                        "run_id":"mock-run-tool", "intent_id":body["intent_id"],
                        "status":"accepted_remote", "duplicate":false, "event_index":1,
                    }))
                }
            }
        }),
    );
    let mock = MockLlmServer::start_with_routes(MockScenario::ToolThenComplete, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut stdin, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
    send(
        &mut stdin,
        3,
        "turn/start",
        json!({
            "threadId":thread, "input":[{"type":"text","text":"Run the tool."}],
            "permissionMode":"prompt"
        }),
    )
    .await;
    let turn = until(&mut lines, |event| event["id"] == "3").await["result"]["actionId"].clone();
    until(&mut lines, |event| event["method"] == "approval/requested").await;
    let guidance = || {
        json!({
            "threadId":thread, "actionId":turn, "intentId":uuid::Uuid::new_v4().to_string(),
            "text":"Continue."
        })
    };
    let first_guidance = guidance();
    send(&mut stdin, 4, "turn/guide", first_guidance.clone()).await;
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();

    let mut oversized_id = serde_json::to_vec(&json!({
        "jsonrpc":"2.0", "id":"x".repeat(2 * 1024 * 1024),
        "method":"turn/guide", "params":guidance(),
    }))
    .unwrap();
    oversized_id.push(b'\n');
    stdin.input.write_all(&oversized_id).await.unwrap();
    stdin.input.flush().await.unwrap();
    let rejected_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame["id"].is_null() && frame["error"].is_object() {
                assert!(line.len() < 1024, "must not echo the oversized id");
                break frame;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(rejected_id["error"]["message"], "invalid_request");
    let limit_id = "x".repeat(512);
    let mut valid_id = serde_json::to_vec(&json!({
        "jsonrpc":"2.0", "id":limit_id, "method":"unknown"
    }))
    .unwrap();
    valid_id.push(b'\n');
    stdin.input.write_all(&valid_id).await.unwrap();
    stdin.input.flush().await.unwrap();
    let valid_id_reply = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame["id"] == limit_id {
                break frame;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(valid_id_reply["error"]["message"], "method_not_found");
    let queued_guidance = guidance();
    send(&mut stdin, 10, "turn/guide", queued_guidance.clone()).await;
    for id in 11..42 {
        send(&mut stdin, id, "turn/guide", guidance()).await;
    }
    send(&mut stdin, 42, "turn/guide", queued_guidance.clone()).await;
    let rejected = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame["id"] == "42" {
                break frame;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(rejected["error"]["data"]["code"], "guidance_unconfirmed");
    assert_eq!(rejected["error"]["data"]["commitUnknown"], true);
    assert_eq!(rejected["error"]["data"]["runId"], "mock-run-tool");
    assert_eq!(
        rejected["error"]["data"]["intentId"],
        queued_guidance["intentId"]
    );
    send(&mut stdin, 44, "turn/guide", first_guidance).await;
    let retry = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame["id"] == "44" {
                break frame;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(retry["error"]["data"]["code"], "guidance_unconfirmed");
    assert_eq!(retry["error"]["data"]["commitUnknown"], true);
    send(
        &mut stdin,
        43,
        "turn/interrupt",
        json!({"threadId":thread,"actionId":turn}),
    )
    .await;
    let interrupt = until(&mut lines, |event| event["id"] == "43").await;
    assert_eq!(interrupt["result"]["requestId"], "3");
    child.kill().await.unwrap();
}

async fn initialize_chat_action_scope(
    stdin: &mut Pipe,
    lines: &mut Lines<BufReader<tokio::process::ChildStdout>>,
) -> String {
    send(stdin, 0, "initialize", json!({})).await;
    let initialized = until(lines, |event| event["id"] == "0").await;
    assert_eq!(initialized["result"]["protocolVersion"], "1");
    initialized["result"]["actionScope"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_cli_cleans_display_and_stdio_preserves_recorded_answers() {
    for completed in [true, false] {
        for (args, displays_partial) in [
            (
                [
                    "chat",
                    "--no-resume",
                    "--permission-mode",
                    "auto",
                    "--message",
                    "Report the saved result.",
                ]
                .as_slice(),
                true,
            ),
            (
                [
                    "--print",
                    "--output-format",
                    "text",
                    "Report the saved result.",
                ]
                .as_slice(),
                true,
            ),
            (["--yes", "Report the saved result."].as_slice(), false),
        ] {
            let mock = if completed {
                let mock =
                    MockLlmServer::start_with_held_slow_answer(common_routes(), RAW_ROOT_ANSWER)
                        .await
                        .unwrap();
                mock.release_held_response();
                mock
            } else {
                MockLlmServer::start_with_routes(
                    MockScenario::FailedAction {
                        acknowledge: false,
                        report_output_usage: true,
                        answer: RAW_ROOT_ANSWER,
                    },
                    common_routes(),
                )
                .await
                .unwrap()
            };
            let home = isolated_home();
            let output = tokio::time::timeout(
                Duration::from_secs(20),
                fixture_command(&mock, &home)
                    .args(args)
                    .stdin(Stdio::null())
                    .output(),
            )
            .await
            .expect("ordinary CLI must finish")
            .unwrap();
            let stdout = String::from_utf8(output.stdout).unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(
                output.status.success(),
                completed,
                "{args:?}: {stdout} {stderr}"
            );
            // The positional entrypoint reports a failed Run without rendering
            // its partial answer. The other entrypoints expose that answer.
            if completed || displays_partial {
                // Interactive chat renders markdown headings; --print retains
                // markdown. Both must preserve the same cleaned answer.
                let rendered_answer = DISPLAY_ROOT_ANSWER.replace("## Answer", "Answer");
                assert!(
                    stdout.contains(DISPLAY_ROOT_ANSWER) || stdout.contains(&rendered_answer),
                    "{args:?}: {stdout} {stderr}"
                );
            }
            assert!(!stdout.contains("private draft"), "{args:?}: {stdout}");
            let requests = mock.received_requests();
            assert_eq!(requests.len(), 1);
            assert!(requests[0]["client_action_id"].is_null());
        }
    }

    let mock = MockLlmServer::start_with_held_slow_answer(common_routes(), RAW_ROOT_ANSWER)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut stdin, 0, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "0").await;
    send(&mut stdin, 1, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "1").await;
    send(
        &mut stdin,
        2,
        "turn/start",
        json!({
            "threadId":thread["result"]["threadId"],
            "input":[{"type":"text","text":"Report the saved result."}],
        }),
    )
    .await;
    mock.release_held_response();
    let answer = until(&mut lines, |event| {
        event["method"] == "item/completed" && event["params"]["item"]["type"] == "agentMessage"
    })
    .await;
    assert_eq!(answer["params"]["item"]["text"], RAW_ROOT_ANSWER);
    let terminal = until(&mut lines, |event| event["method"] == "turn/completed").await;
    assert_eq!(terminal["params"]["status"], "completed", "{terminal}");
    let requests = mock.received_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0]["client_action_id"],
        terminal["params"]["actionId"]
    );
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prompt_approval_over_piped_stdio_can_approve_deny_and_interrupt() {
    for (action, lose_callback_ack) in [
        ("allow_once", false),
        ("allow_once", true),
        ("deny", false),
        ("relogin", false),
        ("expired", false),
        ("opaque", false),
        ("rotating", false),
        ("unconfirmed", false),
        ("rotate", false),
        ("interrupt", false),
    ] {
        let mock = start_mock(if action == "interrupt" {
            "cancelled"
        } else {
            "failed"
        })
        .await;
        if lose_callback_ack {
            mock.lose_next_tool_result_ack();
        }
        let home = isolated_home();
        let store = astra_credentials::CredentialStore::with_path(
            home.path().join(".astra/credentials.json"),
        );
        if matches!(
            action,
            "expired" | "opaque" | "rotate" | "rotating" | "unconfirmed"
        ) {
            store
                .mutate(|file| {
                    file.profiles
                        .get_mut(FIXTURE_PROFILE)
                        .unwrap()
                        .auth_generation = Some("same-login".into());
                })
                .unwrap();
        }
        let config = home.path().join(".astra/config");
        std::fs::create_dir_all(&config).unwrap();
        std::fs::write(config.join("runtime.toml"), "[memory]\nenabled = false\n").unwrap();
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
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        send(&mut stdin, 1, "initialize", json!({})).await;
        until(&mut lines, |e| e["id"] == "1").await;
        send(&mut stdin, 2, "thread/start", json!({})).await;
        let thread = until(&mut lines, |e| e["id"] == "2").await;
        let thread_id = thread["result"]["threadId"].as_str().unwrap();
        if action == "allow_once" && !lose_callback_ack {
            // A rejected mixed input must leave the same thread ready for the valid turn below.
            let before = mock.received_requests().len();
            send(&mut stdin, 20, "turn/start", json!({
                "threadId": thread_id,
                "input":[{"type":"text","text":"private-caption"},{"type":"image","dataBase64":"private-data"}]
            })).await;
            let rejected = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let line = lines.next_line().await.unwrap().unwrap();
                    let frame: Value = serde_json::from_str(&line).unwrap();
                    if frame["id"] == "20" {
                        break frame;
                    }
                    assert_eq!(
                        frame["method"], "thread/started",
                        "unexpected event: {frame}"
                    );
                }
            })
            .await
            .unwrap();
            assert_eq!(rejected["error"]["data"]["code"], "unsupported_input");
            assert_eq!(rejected["error"]["data"]["partIndex"], 1);
            assert!(!rejected.to_string().contains("private-"));
            assert_eq!(mock.received_requests().len(), before);
        }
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
        let turn = until(&mut lines, |e| e["id"] == "3").await;
        let turn_id = turn["result"]["actionId"].as_str().unwrap();
        let approval = until(&mut lines, |e| e["method"] == "approval/requested").await;
        let approval = &approval["params"]["approval"];
        assert_eq!(approval["tool"], "write_file");
        assert_eq!(approval["threadId"], thread_id);
        assert_eq!(approval["actionId"], turn_id);
        assert!(!home.path().join("mock-output-mock-agent.txt").exists());
        let requests = mock.received_requests();
        assert_eq!(requests.len(), 1);
        // This is the actual admission field consumed by Server. A fixture
        // tool request alone would miss the original NonInteractive defect.
        assert_eq!(requests[0]["interaction_mode"], "prompt");
        assert!(
            requests[0]["context"]["edge_profile"]["restricted_tool_names"]
                .as_array()
                .unwrap()
                .iter()
                .any(|name| name == "memory")
        );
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
        if matches!(action, "expired" | "opaque" | "rotate") {
            // Change only the bearer, keeping the original login generation.
            store
                .mutate(|file| {
                    let profile = file.profiles.get_mut(FIXTURE_PROFILE).unwrap();
                    profile.access_token = Some(
                        if action == "opaque" {
                            "opaque"
                        } else {
                            "header.eyJleHAiOjF9.signature"
                        }
                        .into(),
                    );
                    profile.refresh_token = (action == "rotate").then(|| "fixture-refresh".into());
                })
                .unwrap();
        }
        if matches!(
            action,
            "relogin" | "expired" | "opaque" | "rotating" | "unconfirmed"
        ) || (action == "allow_once" && !lose_callback_ack)
        {
            let dir = home.path().join(".astra");
            let lock = std::fs::File::open(dir.join("credentials.json.lock")).unwrap();
            let busy = matches!(action, "allow_once" | "rotating");
            let _rotation = (action == "rotating")
                .then(|| store.try_lock_refresh(FIXTURE_PROFILE).unwrap().unwrap());
            if matches!(action, "rotating" | "unconfirmed") {
                store
                    .mutate(|file| {
                        file.profiles
                            .get_mut(FIXTURE_PROFILE)
                            .unwrap()
                            .refresh_pending = true
                    })
                    .unwrap();
            } else if busy {
                lock.lock().unwrap();
            } else if action == "relogin" {
                store
                    .mutate(|file| {
                        file.profiles
                            .get_mut(FIXTURE_PROFILE)
                            .unwrap()
                            .auth_generation = Some("new-login".into());
                    })
                    .unwrap();
            }
            send(
                &mut stdin,
                21,
                "approval/respond",
                json!({"approvalId":approval_id, "decision":"allow_once"}),
            )
            .await;
            let response = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let line = lines.next_line().await.unwrap().unwrap();
                    let frame: Value = serde_json::from_str(&line).unwrap();
                    assert_ne!(frame["method"], "approval/closed");
                    if frame["id"] == "21" {
                        break frame;
                    }
                }
            })
            .await
            .unwrap();
            let error = &response["error"]["data"];
            assert_eq!(
                error["code"],
                if !busy {
                    "credentials_unavailable"
                } else {
                    "credentials_busy"
                }
            );
            assert_eq!(error["retryable"], busy);
            assert!(!home.path().join("mock-output-mock-agent.txt").exists());
            if !busy {
                child.kill().await.unwrap();
                continue;
            }
            if action == "rotating" {
                store
                    .mutate(|file| {
                        file.profiles
                            .get_mut(FIXTURE_PROFILE)
                            .unwrap()
                            .refresh_pending = false
                    })
                    .unwrap();
            }
            // Release contention and answer the very same outstanding prompt.
        }
        let rotated = action == "rotate";
        let action = if rotated || action == "rotating" {
            "allow_once"
        } else {
            action
        };
        if action == "interrupt" {
            send(
                &mut stdin,
                4,
                "turn/interrupt",
                json!({
                    "threadId": thread_id, "actionId": turn_id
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
                e["id"] == "4" || e["method"] == "turn/completed"
            })
            .await;
            acknowledged |= event["id"] == "4";
            if action == "interrupt" && event["id"] == "4" {
                assert_eq!(event["result"]["requestId"], "3");
            }
            if event["method"] == "turn/completed" {
                completion = Some(event);
            }
        }
        let completion = completion.unwrap();
        assert_eq!(completion["params"]["actionId"], turn_id);
        if rotated {
            let credentials = store.load().unwrap();
            assert_eq!(
                credentials.profiles[FIXTURE_PROFILE]
                    .access_token
                    .as_deref(),
                Some("renewed-access")
            );
        }
        if action == "allow_once" {
            assert_eq!(completion["params"]["status"], "completed", "{completion}");
            assert_eq!(
                std::fs::read_to_string(home.path().join("mock-output-mock-agent.txt")).unwrap(),
                "Output from mock-agent\n"
            );
            assert_eq!(mock.tool_results().len(), 1);
            assert_eq!(mock.tool_results()[0]["status"], "completed");
            assert_eq!(mock.tool_result_retries(), u32::from(lose_callback_ack));
        } else {
            assert!(!home.path().join("mock-output-mock-agent.txt").exists());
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
                if event["id"] == "5" {
                    break event;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(stale["error"]["data"]["code"], "approval_closed");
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
    const RAW_ANSWER: &str = "Based on the supplied query, here is the context.\n\n## Answer\ncanonical answer<think>private reasoning</think>\n<invoke name=\"bash\">\n<parameter name=\"command\">pwd</parameter>";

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
                            json!({"type":"text_snapshot","run_id":run,"model_item_id":"model-a","text":"recovered"}),
                            json!({"type":"text_delta","run_id":run,"model_item_id":"model-a","content":" preview <thi"}),
                            json!({"type":"text_delta","run_id":run,"model_item_id":"model-a","content":"nk>private reasoning</think>"}),
                            json!({"type":"text_done","index":2,"full_text":RAW_ANSWER}),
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
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
        send(&mut stdin, 1, "thread/start", json!({})).await;
        let thread = until(&mut lines, |e| e["id"] == "1").await;
        let thread_id = thread["result"]["threadId"].as_str().unwrap();
        let prompt = "observe the interrupted action";
        let start = json!({
            "threadId":thread_id, "actionId":action, "actionScope":scope,
            "input":[{"type":"text","text":prompt}],
        });
        send(&mut stdin, 2, "turn/start", start.clone()).await;
        let turn = until(&mut lines, |e| e["id"] == "2").await;
        assert_eq!(turn["result"]["actionId"], action);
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
            child = spawn_pinned(&mock, &home);
            stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
            lines = BufReader::new(child.stdout.take().unwrap()).lines();
            released.store(true, std::sync::atomic::Ordering::SeqCst);
            initialize_chat_action_scope(&mut stdin, &mut lines).await;
            send(
                &mut stdin,
                1,
                "turn/interrupt",
                json!({
                    "threadId":thread_id,"actionId":action,"actionScope":scope,
                }),
            )
            .await;
            let attached = until(&mut lines, |e| e["id"] == "1").await;
            assert_eq!(attached["result"]["actionId"], action);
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
        assert_eq!(snapshot["params"]["text"], "recovered");
        assert_eq!(snapshot["params"]["model_item_id"], "model-a");
        let delta = until(&mut lines, |e| e["method"] == "item/agentMessage/delta").await;
        assert_eq!(delta["params"]["delta"], " preview ");
        assert_eq!(delta["params"]["model_item_id"], "model-a");
        let answer = until(&mut lines, |e| {
            e["method"] == "item/completed" && e["params"]["item"]["type"] == "agentMessage"
        })
        .await;
        assert_eq!(answer["params"]["item"]["text"], RAW_ANSWER);
        let final_event = until(&mut lines, |e| e["method"] == "turn/completed").await;
        assert_eq!(
            final_event["params"]["status"],
            if restart_with_stop {
                "cancelled"
            } else {
                "completed"
            }
        );
        assert_eq!(final_event["params"]["actionId"], action);
        let submissions = mock.received_requests();
        assert_eq!(submissions.len(), 1);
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
async fn observation_keeps_the_live_run_binding_for_guidance() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{
        Json,
        body::Body,
        extract::Path,
        http::{Response, StatusCode},
        response::IntoResponse,
        routing::{get, post},
    };
    use futures_util::StreamExt;
    use std::{
        convert::Infallible,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use tokio::sync::Notify;

    for mismatched_run in [false, true] {
        let observed = Arc::new(Notify::new());
        let posts = Arc::new(AtomicUsize::new(0));
        let routes = common_routes()
            .route("/chat/runs/{action}/stream", get({
                let observed = observed.clone();
                move |Path(action): Path<String>| {
                    let observed = observed.clone();
                    async move {
                        observed.notify_one();
                        if !mismatched_run {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        let event = format!("data: {}\n\n", json!({
                            "type":"session_info", "run_id":"different-run", "session_id":"mock-session"
                        }));
                        let stream = futures_util::stream::once(async move { Ok::<_, Infallible>(event) })
                            .chain(futures_util::stream::pending());
                        Response::builder().status(200).header("content-type", "text/event-stream")
                            .header(CHAT_ACTION_HEADER, action).body(Body::from_stream(stream)).unwrap()
                    }
                }
            }))
            .route("/chat/runs/mock-run-1/intents", post({
                let posts = posts.clone();
                move |Json(body): Json<Value>| {
                    let posts = posts.clone();
                    async move {
                        posts.fetch_add(1, Ordering::SeqCst);
                        Json(json!({"run_id":"mock-run-1", "intent_id":body["intent_id"],
                            "status":"accepted_remote", "duplicate":false, "event_index":1}))
                    }
                }
            }));
        let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
            .await
            .unwrap();
        let home = isolated_home();
        let mut child = spawn_stdio(&mock, &home);
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
        send(&mut stdin, 1, "thread/start", json!({})).await;
        let thread = until(&mut lines, |e| e["id"] == "1").await["result"]["threadId"].clone();
        let action = uuid::Uuid::new_v4().to_string();
        send(
            &mut stdin,
            2,
            "turn/start",
            json!({"threadId":thread, "actionId":action,
            "actionScope":scope, "input":[{"type":"text","text":"Do the work."}]}),
        )
        .await;
        until(&mut lines, |e| e["id"] == "2").await;
        let bound = until(&mut lines, |e| e["method"] == "turn/runBound").await;
        assert_eq!(bound["params"]["runId"], "mock-run-1");
        tokio::time::timeout(Duration::from_secs(5), observed.notified())
            .await
            .unwrap();
        if mismatched_run {
            until(&mut lines, |event| {
                assert!(
                    event["method"] != "turn/runBound"
                        || event["params"]["runId"] != "different-run"
                );
                event["method"] == "turn/status" && event["params"]["status"] == "unconfirmed"
            })
            .await;
        }
        let intent = uuid::Uuid::new_v4().to_string();
        send(
            &mut stdin,
            3,
            "turn/guide",
            json!({"threadId":thread, "actionId":action,
            "intentId":intent, "text":"Narrow the scope."}),
        )
        .await;
        let receipt = until(&mut lines, |e| e["id"] == "3").await;
        assert_eq!(receipt["result"]["runId"], "mock-run-1");
        assert_eq!(posts.load(Ordering::SeqCst), 1);
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_pause_and_resume_preserve_run_event_order() {
    use axum::{extract::Path, routing::get};
    let routes = common_routes().route(
        "/chat/runs/{action}/stream",
        get(|Path(action): Path<String>| async move {
            let events = [
                json!({"type":"session_info","run_id":"run","session_id":"mock-session"}),
                json!({"type":"run_paused","run_id":"run","index":0}),
                json!({"type":"run_resumed","run_id":"run","index":1}),
                json!({"type":"run_paused","run_id":"run","index":2}),
            ];
            let mut body: String = events
                .iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect();
            body.push_str("id: 3\ndata: [DONE]\n\n");
            ([(astra_server_types::CHAT_ACTION_HEADER, action)], body)
        }),
    );
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_pinned(&mock, &home);
    let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    initialize_chat_action_scope(&mut pipe, &mut lines).await;
    send(
        &mut pipe,
        1,
        "turn/observe",
        json!({"threadId":"mock-session","actionId":uuid::Uuid::new_v4()}),
    )
    .await;
    let resumed = until(&mut lines, |e| {
        e["method"] == "turn/status" && e["params"]["status"] == "resumed"
    })
    .await;
    assert_eq!(resumed["params"]["eventIndex"], 1);
    assert_eq!(resumed["params"]["runId"], "run");
    let paused = until(&mut lines, |e| e["method"] == "turn/completed").await;
    assert_eq!(paused["params"]["status"], "paused");
    assert_eq!(paused["params"]["eventIndex"], 2);
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observation_reports_repeated_access_failure_and_preserves_literal_tool_markup() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{extract::Path, http::StatusCode, response::IntoResponse, routing::get};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    const RAW_ANSWER: &str =
        "Literal <invoke name=\"bash\"> is a tag.<think>unfinished private reasoning";

    let attempts = Arc::new(AtomicUsize::new(0));
    let routes = common_routes().route("/chat/runs/{action}/stream", get({
        let attempts = attempts.clone();
        move |Path(action): Path<String>| {
            let attempts = attempts.clone();
            async move {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                if matches!(attempt, 0 | 2) {
                    return StatusCode::FORBIDDEN.into_response();
                }
                let run = "mock-run-1";
                let mut events = vec![json!({"type":"session_info", "run_id":run, "session_id":"mock-session"})];
                if attempt >= 3 {
                    let receipt = astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty(run, 1);
                    events.extend([
                        json!({"type":"text_snapshot", "run_id":run, "model_item_id":"explanation", "text":"Literal <in"}),
                        json!({"type":"text_delta", "run_id":run, "model_item_id":"explanation", "content":"voke name=\"bash\"> is a tag."}),
                        json!({"type":"text_done", "index":0, "run_id":run, "full_text":RAW_ANSWER}),
                        json!({"type":"run_finished", "index":1, "run_id":run, "owner_generation":1,
                            "status":"completed", "tool_ledger_receipt":receipt}),
                    ]);
                }
                let body: String = events.iter().map(|event| format!("data: {event}\n\n")).collect();
                ([(CHAT_ACTION_HEADER, action.as_str())], body).into_response()
            }
        }
    }));
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
    send(&mut stdin, 1, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "1").await;
    let action = uuid::Uuid::new_v4().to_string();
    send(
        &mut stdin,
        2,
        "turn/observe",
        json!({
            "threadId":thread["result"]["threadId"], "actionId":action,
            "actionScope":scope,
        }),
    )
    .await;
    let mut events = Vec::new();
    until(&mut lines, |event| {
        events.push(event.clone());
        event["id"] == "2"
    })
    .await;
    until(&mut lines, |event| {
        events.push(event.clone());
        event["method"] == "turn/completed"
    })
    .await;

    let statuses: Vec<_> = events
        .iter()
        .filter(|event| event["method"] == "turn/status")
        .filter_map(|event| event["params"]["status"].as_str())
        .collect();
    let first_denial = statuses
        .iter()
        .position(|status| *status == "unconfirmed")
        .unwrap();
    assert!(
        statuses[first_denial + 1..]
            .windows(2)
            .any(|pair| pair == ["connected", "reconnecting"])
    );
    assert_eq!(
        statuses
            .iter()
            .filter(|status| **status == "unconfirmed")
            .count(),
        2,
        "{statuses:?}"
    );
    let snapshot = events
        .iter()
        .find(|event| event["method"] == "item/agentMessage/snapshot")
        .unwrap();
    assert_eq!(snapshot["params"]["text"], "Literal ");
    assert!(
        !events
            .iter()
            .any(|event| event["method"] == "item/agentMessage/delta")
    );
    let answer = events
        .iter()
        .find(|event| {
            event["method"] == "item/completed" && event["params"]["item"]["type"] == "agentMessage"
        })
        .unwrap();
    assert_eq!(answer["params"]["item"]["text"], RAW_ANSWER);
    assert_eq!(attempts.load(Ordering::SeqCst), 4);
    child.kill().await.unwrap();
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
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
    child.kill().await.unwrap();

    save_fixture_login(&home, "other-account", "stdio-other-token");
    let mut child = spawn_pinned(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut stdin, 0, "initialize", json!({})).await;
    let failure: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(failure["error"]["data"]["code"], "credentials_unavailable");
    let action = uuid::Uuid::new_v4().to_string();
    let observe = json!({"threadId":"mock-session","actionId":action,"actionScope":scope});
    assert_eq!(observed_requests.load(Ordering::SeqCst), 0);
    assert!(mock.received_requests().is_empty());
    child.kill().await.unwrap();

    save_fixture_login(&home, FIXTURE_ACCOUNT_ID, "stdio-rotated-token");
    let mut child = spawn_pinned(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert_eq!(
        initialize_chat_action_scope(&mut stdin, &mut lines).await,
        scope
    );
    send(&mut stdin, 1, "turn/interrupt", observe).await;
    let completed = until(&mut lines, |event| {
        assert_ne!(event["method"], "turn/admitted", "{event}");
        event["method"] == "turn/completed"
    })
    .await;
    assert_eq!(completed["params"]["status"], "cancelled");
    assert_eq!(completed["params"]["actionId"], action);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(mock.received_requests().is_empty());
    assert!(mock.cancellation_requests().is_empty());
    child.kill().await.unwrap();
}

async fn wait_for_submission(
    mock: &MockLlmServer,
    child: &mut tokio::process::Child,
    lines: &mut Lines<BufReader<tokio::process::ChildStdout>>,
    action: &str,
    count: usize,
) {
    let submission = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let submitted = mock.received_requests();
            if submitted.len() >= count {
                assert_eq!(submitted.len(), count);
                assert_eq!(submitted[count - 1]["client_action_id"], action);
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if submission.is_ok() {
        return;
    }
    let submitted = mock.received_requests();
    let received: Vec<_> = submitted
        .iter()
        .map(|request| (&request["client_action_id"], &request["session_id"]))
        .collect();
    let _ = child.start_kill();
    let stderr = child.stderr.as_mut().expect("piped fixture stderr");
    let mut stderr_bytes = Vec::new();
    let mut stdout = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        let _ = tokio::join!(
            async {
                while let Ok(Some(line)) = lines.next_line().await {
                    stdout.push(line);
                }
            },
            stderr.read_to_end(&mut stderr_bytes)
        );
    })
    .await;
    panic!(
        "CLI acknowledged action {action}, but HTTP submission #{count} timed out.\nReceived (action, session): {received:?}\nstdio stdout:\n{}\nstdio stderr:\n{}",
        stdout.join("\n"),
        String::from_utf8_lossy(&stderr_bytes)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_stdio_restores_first_message_and_reports_local_projection_failure_separately() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{Json, extract::Path, http::HeaderMap, response::IntoResponse, routing::get};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    const FIRST_ANSWER: &str = "Based on the saved action, the first message was recovered.\n\n## Result\nThe session is ready for another turn. Literal `<think>example</think>` and `<invoke name=\"demo\">` remain in this explanation.";

    for fail_local_projection in [false, true] {
        let action = uuid::Uuid::new_v4().to_string();
        let action_completed = Arc::new(AtomicBool::new(false));
        let routes = common_routes()
            .route("/sessions/{id}", get(|Path(id): Path<String>, headers: HeaderMap| async move {
                assert_eq!(headers["authorization"], format!("Bearer {FIXTURE_TOKEN}"));
                assert_eq!(id, "mock-session");
                Json(json!({"session_id": id, "status": "active", "event_count": 0}))
            }))
            .route("/chat/runs/{id}/stream", get({
                let action_completed = action_completed.clone();
                let action = action.clone();
                move |Path(requested): Path<String>| {
                    assert_eq!(requested, action);
                    let action_completed = action_completed.load(Ordering::Acquire);
                    async move {
                        let events = if action_completed {
                            let run = "mock-run-1";
                            let receipt = astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty(run, 1);
                            vec![
                                json!({"type":"session_info","session_id":"mock-session","run_id":run}),
                                json!({"type":"text_done","index":0,"run_id":run,"full_text":FIRST_ANSWER}),
                                json!({"type":"run_finished","index":1,"run_id":run,"owner_generation":1,
                                    "status":"completed","tool_ledger_receipt":receipt}),
                            ]
                        } else {
                            vec![json!({"type":"error","error_code":"chat_action_not_visible","http_status":404})]
                        };
                        let body: String = events.iter().map(|event| format!("data: {event}\n\n")).collect();
                        ([(CHAT_ACTION_HEADER, requested.as_str())], body).into_response()
                    }
                }
            }));
        let mock = MockLlmServer::start_with_held_slow_answer(routes, FIRST_ANSWER)
            .await
            .unwrap();
        let home = isolated_home();
        let mut child = spawn_stdio(&mock, &home);
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
        send(&mut stdin, 1, "thread/start", json!({"actionScope":scope})).await;
        let thread = until(&mut lines, |event| event["id"] == "1").await;
        let thread_id = thread["result"]["threadId"].as_str().unwrap();
        let observe = json!({"threadId":thread_id,"actionId":action,"actionScope":scope});
        child.kill().await.unwrap();

        child = spawn_pinned(&mock, &home);
        stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        lines = BufReader::new(child.stdout.take().unwrap()).lines();
        assert_eq!(
            initialize_chat_action_scope(&mut stdin, &mut lines).await,
            scope
        );
        send(&mut stdin, 2, "turn/observe", observe.clone()).await;
        let missing = until(&mut lines, |event| event["method"] == "turn/deferred").await;
        assert_eq!(missing["params"]["reason"], "action_not_visible");
        send(
            &mut stdin,
            3,
            "thread/resume",
            json!({"threadId":thread_id,"actionScope":scope}),
        )
        .await;
        let rebound = until(&mut lines, |event| event["id"] == "3").await;
        assert_eq!(rebound["result"]["threadId"], thread_id);
        send(
            &mut stdin,
            4,
            "turn/start",
            json!({
                "threadId":thread_id,"actionId":action,"actionScope":scope,
                "input":[{"type":"text","text":"Finish the original first message."}]
            }),
        )
        .await;
        let started = until(&mut lines, |event| event["id"] == "4").await;
        assert_eq!(started["result"]["actionId"], action, "{started}");
        wait_for_submission(&mock, &mut child, &mut lines, &action, 1).await;

        if fail_local_projection {
            // At this point the CLI owns the execution lease and has already
            // read continuation. Turn its journal path into a directory so the
            // post-execution write fails even when tests run as root.
            let _sessions = astra_services::session_journal::JournalDirGuard::new(
                home.path().join(".astra/sessions"),
            );
            let storage_owner_id = astra_credentials::local_profile_owner_id(
                FIXTURE_PROFILE,
                Some(FIXTURE_ACCOUNT_ID),
            )
            .unwrap();
            let journal = astra_services::session_journal::journal_file_path_for_user(
                &storage_owner_id,
                thread_id,
            )
            .unwrap();
            std::fs::create_dir(&journal).unwrap();
        }
        mock.release_held_response();
        let is_final_answer = |event: &Value| {
            event["method"] == "item/completed" && event["params"]["item"]["type"] == "agentMessage"
        };
        let first = until(&mut lines, |event| {
            event["method"] == "error" || is_final_answer(event)
        })
        .await;
        let (answer, persistence_error) = if first["method"] == "error" {
            (until(&mut lines, is_final_answer).await, Some(first))
        } else {
            (first, None)
        };
        assert_eq!(answer["params"]["item"]["text"], FIRST_ANSWER);
        let terminal = until(&mut lines, |event| event["method"] == "turn/completed").await;
        assert_eq!(terminal["params"]["status"], "completed", "{terminal}");
        assert_eq!(terminal["params"]["actionId"], action);
        assert_eq!(
            terminal["params"]["refreshThread"] == true,
            fail_local_projection
        );
        if fail_local_projection {
            let error = persistence_error.expect("session persistence error on its own channel");
            assert_eq!(
                error["params"]["code"], "session_persistence_failed",
                "{error}"
            );
            assert_eq!(error["params"]["actionId"], action);
        } else {
            assert!(persistence_error.is_none());
            let _journal = astra_services::session_journal::JournalDirGuard::new(
                home.path().join(".astra/sessions"),
            );
            let owner = astra_credentials::local_profile_owner_id(
                FIXTURE_PROFILE,
                Some(FIXTURE_ACCOUNT_ID),
            )
            .unwrap();
            let events =
                astra_services::session_journal::read_journal_for_user(&owner, thread_id).unwrap();
            let restored = astra_turn_core::active_conversation::ActiveConversation::replay(
                FIXTURE_ACCOUNT_ID,
                thread_id,
                events
                    .into_iter()
                    .filter_map(|event| event.conversation_commit),
            )
            .unwrap()
            .expect("the completed action is in the local journal");
            assert!(restored.messages().iter().any(|message| {
                message["role"] == "assistant" && message["content"] == FIRST_ANSWER
            }));
        }

        action_completed.store(true, Ordering::Release);
        child.kill().await.unwrap();
        child = spawn_pinned(&mock, &home);
        stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        lines = BufReader::new(child.stdout.take().unwrap()).lines();
        initialize_chat_action_scope(&mut stdin, &mut lines).await;
        if fail_local_projection {
            // Refresh and submit a different action while the local journal
            // is still unreadable. Server history remains the authority.
            send(
                &mut stdin,
                5,
                "thread/resume",
                json!({"threadId":thread_id,"actionScope":scope}),
            )
            .await;
            let rebound = until(&mut lines, |event| event["id"] == "5").await;
            assert_eq!(rebound["result"]["threadId"], thread_id);
            let next_action = uuid::Uuid::new_v4().to_string();
            send(
                &mut stdin,
                6,
                "turn/start",
                json!({
                    "threadId":thread_id,"actionId":next_action,"actionScope":scope,
                    "input":[{"type":"text","text":"Continue in the same Server session."}]
                }),
            )
            .await;
            let started = until(&mut lines, |event| event["id"] == "6").await;
            assert_eq!(started["result"]["actionId"], next_action, "{started}");
            wait_for_submission(&mock, &mut child, &mut lines, &next_action, 2).await;
            mock.release_held_response();
            let error = until(&mut lines, |event| event["method"] == "error").await;
            assert_eq!(
                error["params"]["code"], "session_persistence_failed",
                "{error}"
            );
            assert_eq!(error["params"]["actionId"], next_action);
            let next_answer = until(&mut lines, is_final_answer).await;
            assert_ne!(next_answer["params"]["item"]["text"], FIRST_ANSWER);
            let completed = until(&mut lines, |event| event["method"] == "turn/completed").await;
            assert_eq!(completed["params"]["actionId"], next_action);
            assert_eq!(completed["params"]["status"], "completed");
            assert_eq!(mock.received_requests()[1]["session_id"], thread_id);
        }
        send(&mut stdin, 7, "turn/observe", observe).await;
        let original = until(&mut lines, is_final_answer).await;
        assert_eq!(original["params"]["item"]["text"], FIRST_ANSWER);
        let recovered = until(&mut lines, |event| event["method"] == "turn/completed").await;
        assert_eq!(recovered["params"]["actionId"], action);
        assert_eq!(recovered["params"]["status"], terminal["params"]["status"]);
        assert_eq!(
            mock.received_requests().len(),
            if fail_local_projection { 2 } else { 1 }
        );
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_projects_confirmed_action_output_after_failure_or_stream_loss() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{extract::Path, response::IntoResponse, routing::get};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use astra_cli::cli::mock_llm::ActionStreamEnd::*;

    let failed = [(true, true), (true, false), (false, true)].map(|(acknowledge, has_usage)| {
        (
            MockScenario::FailedAction {
                acknowledge,
                report_output_usage: has_usage,
                answer: RAW_ROOT_ANSWER,
            },
            "failed",
            !acknowledge,
            true,
            has_usage,
        )
    });
    let completed = [
        (Complete, true),
        (BeforeRunFinished, true),
        (AfterRunFinished, true),
        (AfterRunFinishedEof, true),
        (AfterRunFinishedServerClose, true),
        (AfterTurnComplete, true),
        (AfterRunFinishedWithOnlyPreview, true),
        (AfterRunFinished, false),
    ]
    .map(|(end, acknowledge)| {
        (
            MockScenario::CompletedAction { acknowledge, end },
            "completed",
            !acknowledge || end == BeforeRunFinished,
            end != AfterRunFinishedWithOnlyPreview,
            true,
        )
    });
    for (scenario, status, replay, has_answer, has_usage) in failed.into_iter().chain(completed) {
        let answer = match (status, replay) {
            ("failed", _) => RAW_ROOT_ANSWER,
            (_, true) => "The replayed answer.",
            _ => "The recorded answer.",
        };
        let usage = if replay { (29, 11) } else { (23, 7) };
        let observations = Arc::new(AtomicUsize::new(0));
        let routes = common_routes().route("/chat/runs/{action}/stream", get({
            let observations = observations.clone();
            move |Path(action): Path<String>| {
                observations.fetch_add(1, Ordering::Relaxed);
                async move {
                    if !replay {
                        return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    let run = "mock-run-1";
                    let receipt = astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty(run, 1);
                    let mut terminal = json!({"type":"run_finished","run_id":run,
                        "owner_generation":1,"index":2,"status":status,"tool_ledger_receipt":receipt});
                    if status == "failed" {
                        terminal["error_kind"] = json!("server_error");
                        terminal["error"] = json!("provider fixture declined");
                    }
                    let events = [
                        json!({"type":"session_info","session_id":"mock-session","run_id":run}),
                        json!({"type":"text_done","run_id":run,"index":0,"full_text":answer}),
                        json!({"type":"usage","run_id":run,"usage_scope":"run_total",
                            "input_tokens":usage.0,"output_tokens":usage.1}),
                        terminal,
                    ];
                    let body: String = events.iter().map(|event| format!("data: {event}\n\n")).collect();
                    ([(CHAT_ACTION_HEADER, action.as_str())], body).into_response()
                }
            }
        }));
        let mock = MockLlmServer::start_with_routes(scenario, routes)
            .await
            .unwrap();
        let home = isolated_home();
        let mut child = spawn_stdio(&mock, &home);
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
        send(&mut stdin, 1, "thread/start", json!({"actionScope":scope})).await;
        until(&mut lines, |event| event["id"] == "1").await;
        let action = uuid::Uuid::new_v4().to_string();
        send(
            &mut stdin,
            2,
            "turn/start",
            json!({
                "threadId":"mock-session","actionId":action,"actionScope":scope,
                "input":[{"type":"text","text":"Return the result of the original action."}]
            }),
        )
        .await;
        let mut projection = Vec::new();
        let mut warned_about_transport = false;
        let terminal = until(&mut lines, |event| {
            if !replay {
                assert_ne!(event["method"], "turn/status", "{event}");
            }
            match event["method"].as_str() {
                Some("item/agentMessage/delta") => {
                    assert_eq!(event["params"]["delta"], "Provisional answer.", "{event}");
                    projection.push("preview");
                }
                Some("item/completed") if event["params"]["item"]["type"] == "agentMessage" => {
                    assert_eq!(event["params"]["item"]["text"], answer, "{event}");
                    projection.push("answer");
                }
                Some("thread/tokenUsage/updated") => {
                    assert_eq!(
                        event["params"]["tokenUsage"]["last"],
                        json!({
                            "inputTokens": usage.0, "outputTokens": usage.1,
                        })
                    );
                    projection.push("usage");
                }
                Some("warning")
                    if matches!(
                        event["params"]["code"].as_str(),
                        Some(
                            "stream_transport" | astra_server_types::RUN_EXECUTION_SUMMARY_MISSING
                        )
                    ) =>
                {
                    warned_about_transport = true;
                }
                _ => {}
            }
            event["method"] == "turn/completed"
        })
        .await;
        let mut expected = vec!["preview"];
        if has_answer {
            expected.push("answer");
        }
        if has_usage {
            expected.push("usage");
        }
        assert_eq!(projection, expected, "{scenario:?}");
        assert_eq!(terminal["params"]["actionId"], action);
        assert_eq!(terminal["params"]["status"], status, "{terminal}");
        if status == "failed" {
            assert_eq!(
                terminal["params"]["error"]["message"], "provider fixture declined",
                "{terminal}"
            );
        }
        assert_eq!(
            warned_about_transport,
            !replay
                && matches!(scenario, MockScenario::CompletedAction { end, .. } if end != Complete),
            "{scenario:?}",
        );
        assert_eq!(
            terminal["params"]["refreshThread"]
                .as_bool()
                .unwrap_or_default(),
            !matches!(
                scenario,
                MockScenario::CompletedAction { end: Complete, .. }
            ),
            "{scenario:?}",
        );
        assert_eq!(observations.load(Ordering::Relaxed), usize::from(replay));
        assert_eq!(mock.received_requests().len(), 1);
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_keeps_child_completion_out_of_root_output_and_local_history() {
    use astra_services::session_journal::{
        JournalDirGuard, journal_file_path_for_user, read_journal_for_user,
    };
    use astra_turn_core::{
        active_conversation::ActiveConversation, conversation_log::file_store::FileCslStore,
    };

    let session_id = "mock-session";
    let prompt = "Finish the root turn.";
    for root_answers in [true, false] {
        let expected = root_answers.then_some("The recorded answer.");
        let mock = MockLlmServer::start_with_routes(
            MockScenario::ChildCompletionBeforeRoot { root_answers },
            common_routes(),
        )
        .await
        .unwrap();
        let home = isolated_home();
        let mut child = spawn_stdio(&mock, &home);
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
        send(&mut stdin, 1, "thread/start", json!({"actionScope":scope})).await;
        let thread = until(&mut lines, |event| event["id"] == "1").await;
        assert_eq!(thread["result"]["threadId"], session_id);
        let action = uuid::Uuid::new_v4().to_string();
        send(
            &mut stdin,
            2,
            "turn/start",
            json!({
                "threadId":session_id, "actionId":action, "actionScope":scope,
                "input":[{"type":"text","text":prompt}]
            }),
        )
        .await;

        let mut assistant_events = Vec::new();
        let terminal = until(&mut lines, |event| {
            match event["method"].as_str() {
                Some("item/agentMessage/delta") => assistant_events.push((
                    "delta",
                    event["params"]["delta"].as_str().unwrap().to_owned(),
                )),
                Some("item/completed") if event["params"]["item"]["type"] == "agentMessage" => {
                    assistant_events.push((
                        "final",
                        event["params"]["item"]["text"].as_str().unwrap().to_owned(),
                    ));
                }
                _ => {}
            }
            event["method"] == "turn/completed"
        })
        .await;
        assert_eq!(terminal["params"]["actionId"], action);
        assert_eq!(terminal["params"]["status"], "completed", "{terminal}");
        assert_eq!(terminal["params"]["refreshThread"], false, "{terminal}");
        let expected_events: Vec<_> = expected
            .into_iter()
            .flat_map(|text| [("delta", text.to_owned()), ("final", text.to_owned())])
            .collect();
        assert_eq!(assistant_events, expected_events);
        assert_eq!(mock.received_requests().len(), 1);
        child.kill().await.unwrap();

        let _journal_root = JournalDirGuard::new(home.path().join(".astra/sessions"));
        let storage_owner_id =
            astra_credentials::local_profile_owner_id(FIXTURE_PROFILE, Some(FIXTURE_ACCOUNT_ID))
                .unwrap();
        assert_ne!(storage_owner_id.as_str(), FIXTURE_ACCOUNT_ID);
        let events = read_journal_for_user(&storage_owner_id, session_id).unwrap();
        let commits = events
            .into_iter()
            .filter_map(|event| event.conversation_commit);
        let restored = ActiveConversation::replay(FIXTURE_ACCOUNT_ID, session_id, commits)
            .unwrap()
            .expect("the root turn must commit to the local journal");
        assert_eq!(restored.cursor().owner_id.as_str(), FIXTURE_ACCOUNT_ID);
        assert_eq!(restored.cursor().completed_turn, 1);
        let journal_path = journal_file_path_for_user(&storage_owner_id, session_id).unwrap();
        let stored = FileCslStore::new(journal_path.parent().unwrap())
            .load_materialized_blocking(session_id)
            .unwrap()
            .expect("the root turn must publish a continuation snapshot");
        assert_eq!(
            stored.session_state.source_cursor.as_ref(),
            Some(restored.cursor())
        );
        for messages in [restored.messages(), stored.messages.as_slice()] {
            assert!(
                messages
                    .iter()
                    .any(|message| { message["role"] == "user" && message["content"] == prompt })
            );
            let assistant: Vec<_> = messages
                .iter()
                .filter(|message| message["role"] == "assistant")
                .map(|message| message["content"].as_str().unwrap())
                .collect();
            assert_eq!(assistant.as_slice(), expected.as_slice(), "{messages:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_observation_and_pending_stop_do_not_wait_on_the_executing_process() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{
        Json,
        extract::{Path, Query},
        response::IntoResponse,
        routing::{delete, get},
    };

    let routes = common_routes()
        .route("/chat/runs/{action}/stream", get(|Path(action): Path<String>| async move {
            let absent = json!({
                "type":"error","error_code":"chat_action_not_visible","http_status":404
            });
            ([(CHAT_ACTION_HEADER, action.as_str())], format!("data: {absent}\n\n")).into_response()
        }))
        .route("/chat/actions/{action}", delete(
            |Path(action): Path<String>, Query(query): Query<std::collections::HashMap<String, String>>| async move {
                assert_eq!(query["session_id"], "mock-session");
                Json(json!({"action_id":action,"session_id":"mock-session","stopped_before_admission":true}))
            },
        ));
    let mock = MockLlmServer::start_with_held_slow_response(routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut executing = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(executing.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(executing.stdout.take().unwrap()).lines();
    let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
    let action = uuid::Uuid::new_v4().to_string();
    send(&mut stdin, 1, "thread/start", json!({"actionScope":scope})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(
        &mut stdin,
        2,
        "turn/start",
        json!({
            "threadId":"mock-session","actionId":action,"actionScope":scope,
            "input":[{"type":"text","text":"Wait before confirming admission."}]
        }),
    )
    .await;
    let started = until(&mut lines, |event| event["id"] == "2").await;
    assert_eq!(started["result"]["actionId"], action, "{started}");
    wait_for_submission(&mock, &mut executing, &mut lines, &action, 1).await;

    let mut observer = spawn_pinned(&mock, &home);
    let mut observer_stdin = Pipe::new(observer.stdin.take().unwrap(), &mock);
    let mut observer_lines = BufReader::new(observer.stdout.take().unwrap()).lines();
    initialize_chat_action_scope(&mut observer_stdin, &mut observer_lines).await;
    send(
        &mut observer_stdin,
        1,
        "turn/interrupt",
        json!({
            "threadId":"mock-session","actionId":action,"actionScope":scope,
        }),
    )
    .await;
    let terminal = until(&mut observer_lines, |event| {
        assert_ne!(event["method"], "turn/deferred", "{event}");
        event["method"] == "turn/completed"
    })
    .await;
    assert_eq!(terminal["params"]["status"], "cancelled");
    assert_eq!(terminal["params"]["actionId"], action);
    assert_eq!(terminal["params"]["refreshThread"], true);
    assert!(executing.try_wait().unwrap().is_none());
    assert_eq!(mock.received_requests().len(), 1);
    assert!(
        mock.cancellation_requests().is_empty(),
        "the action was not admitted"
    );
    observer.kill().await.unwrap();
    executing.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn piped_prompt_without_approval_transport_fails_before_server_admission() {
    let mock = start_mock("failed").await;
    let home = isolated_home();
    let output = tokio::time::timeout(
        Duration::from_secs(20),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
            .args([
                "--api-url",
                &mock.base_url,
                "--profile",
                FIXTURE_PROFILE,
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
            .env("ASTRA_ACCESS_TOKEN", FIXTURE_TOKEN)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guidance_disposition_reconciles_an_uncertain_receipt() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{
        Json,
        body::Body,
        extract::Path,
        http::{Response, StatusCode},
        response::IntoResponse,
        routing::{get, post},
    };
    use futures_util::stream;
    use std::{convert::Infallible, sync::Arc};
    use tokio::sync::{Mutex, Notify};

    // Cover both event-before-response and event-after-response orderings.
    for before_response in [true, false] {
        let action = uuid::Uuid::new_v4().to_string();
        let intent = uuid::Uuid::new_v4().to_string();
        let event_ready = Arc::new(Notify::new());
        let response_ready = Arc::new(Notify::new());
        let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let stream_intent = intent.clone();
        let stream_event_ready = event_ready.clone();
        let routes = common_routes()
            .route("/chat/runs/{action}/stream", get(move |Path(id): Path<String>| {
                let intent = stream_intent.clone();
                let event_ready = stream_event_ready.clone();
                async move {
                    let output = stream::unfold((0u8, event_ready, intent), move |(state, event_ready, intent)| async move {
                        match state {
                            0 => Some((Ok::<_, Infallible>(format!("data: {}\n\n", json!({"type":"session_info","run_id":"recovered-run","session_id":"mock-session"}))), (1, event_ready, intent))),
                            1 => {
                                event_ready.notified().await;
                                let (kind, status) = if before_response { ("user_intent_applied", "applied") } else { ("user_intent_returned", "returned") };
                                let event = json!({"type":kind,"index":0,"run_id":"recovered-run","intent_id":intent,"delivery":"guide_current_run","status":status,"event_index":7,"content":"first"});
                                Some((Ok(format!("data: {event}\n\n")), (2, event_ready, intent)))
                            }
                            _ => std::future::pending().await,
                        }
                    });
                    Response::builder().status(200).header("content-type", "text/event-stream")
                        .header(CHAT_ACTION_HEADER, id).body(Body::from_stream(output)).unwrap()
                }
            }))
            .route("/chat/runs/recovered-run/intents", post({
                let event_ready = event_ready.clone();
                let response_ready = response_ready.clone();
                let requests = requests.clone();
                move |Json(body): Json<Value>| {
                    let event_ready = event_ready.clone();
                    let response_ready = response_ready.clone();
                    let requests = requests.clone();
                    async move {
                        let count = { let mut requests = requests.lock().await; requests.push(body.clone()); requests.len() };
                        if count == 1 {
                            if before_response {
                                event_ready.notify_one();
                                response_ready.notified().await;
                            }
                            StatusCode::REQUEST_TIMEOUT.into_response()
                        } else {
                            Json(json!({"run_id":"recovered-run","intent_id":body["intent_id"],"status":"accepted_remote","duplicate":false,"event_index":9})).into_response()
                        }
                    }
                }
            }));
        let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
            .await
            .unwrap();
        let home = isolated_home();
        let mut child = spawn_pinned(&mock, &home);
        let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
        send(
            &mut stdin,
            2,
            "turn/observe",
            json!({"threadId":"mock-session","actionId":action,"actionScope":scope}),
        )
        .await;
        until(&mut lines, |event| event["id"] == "2").await;
        until(&mut lines, |event| {
            event["method"] == "turn/status" && event["params"]["status"] == "connected"
        })
        .await;
        send(
            &mut stdin,
            3,
            "turn/guide",
            json!({"threadId":"mock-session","actionId":action,"intentId":intent,"text":"  first  "}),
        )
        .await;

        if before_response {
            let applied = until(&mut lines, |event| {
                event["method"] == "turn/userIntentApplied"
            })
            .await;
            assert_eq!(applied["params"]["intentId"], intent);
            response_ready.notify_one();
            let receipt = until(&mut lines, |event| event["id"] == "3").await;
            assert_eq!(receipt["result"]["status"], "accepted_remote");
            assert_eq!(receipt["result"]["eventIndex"], 7);
            assert!(receipt["result"]["duplicate"].is_null());
        } else {
            let response = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let line = lines.next_line().await.unwrap().unwrap();
                    let event: Value = serde_json::from_str(&line).unwrap();
                    if event["id"] == "3" {
                        break event;
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(response["error"]["data"]["code"], "guidance_unconfirmed");
            event_ready.notify_one();
            let returned = until(&mut lines, |event| {
                event["method"] == "turn/userIntentReturned"
            })
            .await;
            assert_eq!(returned["params"]["intentId"], intent);
        }
        let next_intent = uuid::Uuid::new_v4().to_string();
        send(&mut stdin, 4, "turn/guide", json!({"threadId":"mock-session","actionId":action,"intentId":next_intent,"text":"second"})).await;
        let receipt = until(&mut lines, |event| event["id"] == "4").await;
        assert_eq!(receipt["result"]["intentId"], next_intent);
        assert_eq!(requests.lock().await.len(), 2);
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observer_reports_invalid_disposition_and_continues() {
    use astra_server_types::CHAT_ACTION_HEADER;
    use axum::{extract::Path, response::IntoResponse, routing::get};
    let action = uuid::Uuid::new_v4().to_string();
    let intent = uuid::Uuid::new_v4().to_string();
    let stream_intent = intent.clone();
    let routes = common_routes().route("/chat/runs/{action}/stream", get(move |Path(id): Path<String>| {
        let intent = stream_intent.clone();
        async move {
            let events = [
                json!({"type":"session_info","run_id":"recovered-run","session_id":"mock-session"}),
                json!({"type":"user_intent_applied","index":0,"run_id":"recovered-run",
                    "intent_id":intent,"delivery":"guide_current_run","status":"returned",
                    "event_index":-5,"content":null}),
                json!({"type":"user_intent_applied","index":1,
                    "intent_id":intent,"delivery":"guide_current_run","status":"applied",
                    "event_index":6,"content":"missing run"}),
                json!({"type":"user_intent_applied","index":2,"run_id":"recovered-run",
                    "intent_id":intent,"delivery":"guide_current_run","status":"applied",
                    "event_index":7,"content":"first"}),
            ];
            let body: String = events.iter().map(|event| format!("data: {event}\n\n")).collect();
            ([(CHAT_ACTION_HEADER, id.as_str())], body).into_response()
        }
    }));
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_pinned(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let scope = initialize_chat_action_scope(&mut stdin, &mut lines).await;
    send(
        &mut stdin,
        2,
        "turn/observe",
        json!({"threadId":"mock-session","actionId":action,"actionScope":scope}),
    )
    .await;
    until(&mut lines, |event| event["id"] == "2").await;
    let problem = until(&mut lines, |event| {
        assert_ne!(
            event["method"], "turn/userIntentApplied",
            "malformed fact must not be forwarded"
        );
        event["method"] == "turn/status" && event["params"]["status"] == "unconfirmed"
    })
    .await;
    assert!(
        problem["params"]["message"]
            .as_str()
            .unwrap()
            .contains("invalid guidance")
    );
    let applied = until(&mut lines, |event| {
        event["method"] == "turn/userIntentApplied"
    })
    .await;
    assert_eq!(applied["params"]["intentId"], intent);
    assert_eq!(applied["params"]["status"], "applied");
    assert_eq!(applied["params"]["eventIndex"], 7);
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_disposition_reconciles_unconfirmed_guidance() {
    use axum::{Json, http::StatusCode, response::IntoResponse, routing::post};
    use std::sync::Arc;
    use tokio::sync::Mutex;

    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let routes = common_routes().route("/chat/runs/mock-run-agent-root/intents", post({
        let requests = requests.clone();
        move |Json(body): Json<Value>| {
            let requests = requests.clone();
            async move {
                let count = { let mut requests = requests.lock().await; requests.push(body.clone()); requests.len() };
                if count == 1 || body["input"]["content"] == "first" {
                    StatusCode::REQUEST_TIMEOUT.into_response()
                } else {
                    Json(json!({"run_id":"mock-run-agent-root","intent_id":body["intent_id"],"status":"accepted_remote","duplicate":false,"event_index":9})).into_response()
                }
            }
        }
    }));
    let mock = MockLlmServer::start_with_held_orchestration_and_routes(
        MockScenario::AgentThenComplete,
        false,
        routes,
    )
    .await
    .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut stdin, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
    send(
        &mut stdin,
        3,
        "turn/start",
        json!({"threadId":thread,"input":[{"type":"text","text":"Do the work."}]}),
    )
    .await;
    let turn = until(&mut lines, |event| event["id"] == "3").await["result"]["actionId"].clone();
    until(&mut lines, |event| event["method"] == "turn/runBound").await;
    let intent = uuid::Uuid::new_v4().to_string();
    send(
        &mut stdin,
        4,
        "turn/guide",
        json!({"threadId":thread,"actionId":turn,"intentId":intent,"text":"first"}),
    )
    .await;
    let failure = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let event: Value = serde_json::from_str(&line).unwrap();
            if event["id"] == "4" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(failure["error"]["data"]["code"], "guidance_unconfirmed");
    mock.send_held_stream_event(json!({"type":"user_intent_applied","run_id":"mock-run-agent-root",
        "intent_id":intent,"delivery":"guide_current_run","status":"applied","event_index":7,"content":"first"}));
    let applied = until(&mut lines, |event| {
        event["method"] == "turn/userIntentApplied"
    })
    .await;
    assert_eq!(applied["params"]["intentId"], intent);
    // The original receipt may have been lost. A retry after the applied
    // event must use that fact instead of creating a new uncertain binding.
    send(
        &mut stdin,
        6,
        "turn/guide",
        json!({"threadId":thread,"actionId":turn,"intentId":intent,"text":"first"}),
    )
    .await;
    let retry = until(&mut lines, |event| event["id"] == "6").await;
    assert_eq!(retry["result"]["eventIndex"], 7);
    assert!(retry["result"]["duplicate"].is_null());
    assert_eq!(requests.lock().await.len(), 1);
    let next = uuid::Uuid::new_v4().to_string();
    send(
        &mut stdin,
        5,
        "turn/guide",
        json!({"threadId":thread,"actionId":turn,"intentId":next,"text":"second"}),
    )
    .await;
    let receipt = until(&mut lines, |event| event["id"] == "5").await;
    assert_eq!(receipt["result"]["intentId"], next);
    assert_eq!(requests.lock().await.len(), 2);
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guidance_closes_only_the_superseded_approval() {
    use axum::{Json, routing::post};

    let routes = common_routes()
        .route("/approval/respond", post(|| async { Json(json!({})) }))
        .route(
            "/chat/runs/mock-run-agent-root/intents",
            post(|Json(body): Json<Value>| async move {
                Json(
                    json!({"run_id":"mock-run-agent-root", "intent_id":body["intent_id"],
                "status":"accepted_remote", "duplicate":false, "event_index":7}),
                )
            }),
        );
    let mock = MockLlmServer::start_with_held_orchestration_and_routes(
        MockScenario::AgentThenComplete,
        false,
        routes,
    )
    .await
    .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut stdin, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
    send(
        &mut stdin,
        3,
        "turn/start",
        json!({"threadId":thread, "permissionMode":"prompt",
        "input":[{"type":"text","text":"Do the work."}]}),
    )
    .await;
    let turn = until(&mut lines, |event| event["id"] == "3").await["result"]["actionId"].clone();
    until(&mut lines, |event| event["method"] == "turn/runBound").await;

    let approval = |request_id| {
        json!({"type":"approval_required", "session_id":"mock-session",
        "run_id":"mock-run-agent-root", "request_id":request_id, "tool":"write_file", "detail":"src/file.rs"})
    };
    mock.send_held_stream_event(approval("old"));
    let old = until(&mut lines, |event| event["method"] == "approval/requested").await;
    let old_id = old["params"]["approval"]["id"].clone();
    send(
        &mut stdin,
        4,
        "turn/guide",
        json!({"threadId":thread, "actionId":turn,
        "intentId":uuid::Uuid::new_v4().to_string(), "text":"Do not write the file."}),
    )
    .await;
    until(&mut lines, |event| event["id"] == "4").await;
    mock.send_held_stream_event(
        json!({"type":"approval_resolved", "run_id":"mock-run-agent-root",
        "request_id":"old", "decision":"deny", "disposition":"superseded"}),
    );
    let closed = until(&mut lines, |event| event["method"] == "approval/closed").await;
    assert_eq!(closed["params"]["approvalId"], old_id);
    assert_eq!(closed["params"]["threadId"], thread);
    assert_eq!(closed["params"]["actionId"], turn);

    mock.send_held_stream_event(approval("new"));
    let next = until(&mut lines, |event| event["method"] == "approval/requested").await;
    let next_id = &next["params"]["approval"]["id"];
    assert_ne!(next_id, &old_id);
    send(
        &mut stdin,
        5,
        "approval/respond",
        json!({"approvalId":next_id, "decision":"allow_once"}),
    )
    .await;
    let reply = until(&mut lines, |event| event["id"] == "5").await;
    assert_eq!(reply["result"]["ok"], true);
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unbound_guidance_reports_attempt_not_sent_when_turn_stops() {
    let mock = MockLlmServer::start_with_routes(MockScenario::UnboundStream, common_routes())
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut stdin, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
    send(
        &mut stdin,
        3,
        "turn/start",
        json!({"threadId":thread,"input":[{"type":"text","text":"Do the work."}]}),
    )
    .await;
    let turn = until(&mut lines, |event| event["id"] == "3").await["result"]["actionId"].clone();
    until(&mut lines, |event| {
        event["method"] == "item/agentMessage/delta"
    })
    .await;
    send(&mut stdin, 4, "turn/guide", json!({"threadId":thread,"actionId":turn,"intentId":uuid::Uuid::new_v4().to_string(),"text":"Never sent."})).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    send(
        &mut stdin,
        5,
        "turn/interrupt",
        json!({"threadId":thread,"actionId":turn}),
    )
    .await;
    let reply = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let event: Value = serde_json::from_str(&line).unwrap();
            if event["id"] == "4" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(reply["error"]["data"]["code"], "guidance_unconfirmed");
    assert_eq!(reply["error"]["data"]["attemptNotAdmitted"], true);
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_stdio_makes_granted_deferred_tool_callable_without_extra_grants() {
    let mock =
        MockLlmServer::start_with_routes(MockScenario::WebFetchThenComplete, common_routes())
            .await
            .unwrap();
    let home = isolated_home();
    let project = home.path().join("workspace");
    std::fs::create_dir_all(&project).unwrap();
    save_scoped_grant(&mock, &home, &project, &["write_file", "web_fetch"]);
    let mut child = spawn_configured(&home, false);
    let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut pipe, 1, "initialize", json!({})).await;
    let hello = until(&mut lines, |event| event["id"] == "1").await;
    assert_eq!(
        hello["result"]["capabilities"]["allowTools"],
        json!(["write_file", "web_fetch"])
    );
    send(&mut pipe, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
    send(
        &mut pipe,
        3,
        "turn/start",
        json!({
            "threadId": thread, "input": [{"type":"text","text":"fixture"}],
            "allowTools": ["write_file", "web_fetch", "bash"]
        }),
    )
    .await;
    let rejected = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let frame: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            if frame["id"] == "3" {
                break frame;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(rejected["error"]["data"]["code"], "scope_denied");
    assert!(mock.received_requests().is_empty());

    send(
        &mut pipe,
        4,
        "turn/start",
        json!({
            "threadId": thread, "input": [{"type":"text","text":"fixture"}],
            "permissionMode": "prompt"
        }),
    )
    .await;
    let receipt = until(&mut lines, |event| event["id"] == "4").await;
    let action = receipt["result"]["actionId"].as_str().unwrap().to_owned();
    wait_for_submission(&mock, &mut child, &mut lines, &action, 1).await;
    let requests = mock.received_requests();
    let body = &requests[0];
    assert_eq!(body["allow_tools"], json!(["write_file", "web_fetch"]));
    assert_eq!(body["enabled_tools"], json!(["web_fetch"]));
    let schemas = body["context"]["edge_tools"].as_array().unwrap();
    let names: Vec<_> = schemas
        .iter()
        .filter_map(|s| s["function"]["name"].as_str())
        .collect();
    assert!(
        names.contains(&"write_file") && names.contains(&"web_fetch"),
        "{names:?}"
    );
    assert!(
        names
            .iter()
            .all(|n| ["write_file", "web_fetch"].contains(n)),
        "{names:?}"
    );

    // The fixture streams a schema-admitted request and waits for its exact
    // callback before its terminal. An invalid URL reaches web_fetch's own
    // validation without DNS or external network access.
    let mut frames = Vec::new();
    let mut approval_seen = false;
    let callback = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(result) = mock
                .tool_results()
                .into_iter()
                .find(|r| r["request_id"] == "fixture-fetch")
            {
                break result;
            }
            tokio::select! {
                line = lines.next_line() => {
                    let frame: Value = serde_json::from_str(
                        &line.unwrap().expect("stdio server output while awaiting web_fetch"),
                    ).unwrap();
                    assert!(frame.get("error").is_none(), "RPC failed: {frame}");
                    match frame["method"].as_str() {
                        Some("approval/requested") => {
                            assert!(!approval_seen, "duplicate approval: {frame}");
                            assert_eq!(frame["params"]["approval"]["tool"], "web_fetch");
                            approval_seen = true;
                            send(
                                &mut pipe,
                                5,
                                "approval/respond",
                                json!({"approvalId": frame["params"]["approval"]["id"],
                                    "decision": "allow_once"}),
                            ).await;
                        }
                        Some("turn/completed" | "turn/deferred") => {
                            if let Some(result) = mock.tool_results().into_iter()
                                .find(|r| r["request_id"] == "fixture-fetch")
                            {
                                break result;
                            }
                            panic!("turn closed before web_fetch callback: {frame}");
                        }
                        _ => {}
                    }
                    frames.push(frame);
                }
                _ = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("web_fetch callback timed out; stdio frames: {frames:?}"));
    assert_eq!(callback["session_id"], "mock-session");
    assert_eq!(callback["run_id"], "mock-run-tool");
    assert_eq!(callback["turn_chain_id"], "mock-turn-chain-tool");
    assert_eq!(callback["status"], "failed");
    assert_eq!(
        callback["tool_result_fields"]["error_kind"],
        "tool_invalid_args"
    );
    let output: Value = serde_json::from_str(callback["output"].as_str().unwrap()).unwrap();
    assert_eq!(output["error_kind"], "tool_invalid_args");
    assert!(
        output["error"].as_str().unwrap().contains("Invalid URL"),
        "{callback}"
    );
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_stdio_fails_closed_when_user_permissions_cannot_be_loaded() {
    for invalid in [
        r#"{"allow":["write_file("],"deny":["write_file()"]}"#,
        r#"{"deny":["write_file()"]"#,
    ] {
        let mock = start_mock("completed").await;
        let home = isolated_home();
        let project = home.path().join("workspace");
        std::fs::create_dir(&project).unwrap();
        let permissions = home.path().join(".astra/permissions.json");
        std::fs::write(&permissions, invalid).unwrap();
        save_scoped_grant(&mock, &home, &project, &["write_file"]);
        let mut child = spawn_configured(&home, false);
        let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        send(&mut pipe, 1, "initialize", json!({})).await;
        until(&mut lines, |event| event["id"] == "1").await;
        send(&mut pipe, 2, "thread/start", json!({})).await;
        let thread =
            until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
        send(
            &mut pipe,
            3,
            "turn/start",
            json!({"threadId": thread, "input": [{"type":"text","text":"write a fixture"}],
                "permissionMode":"prompt"}),
        )
        .await;
        until(&mut lines, |event| event["id"] == "3").await;
        let failed = until(&mut lines, |event| event["method"] == "turn/completed").await;
        assert_eq!(failed["params"]["status"], "failed");
        assert_eq!(
            failed["params"]["error"]["code"],
            "permission_policy_unavailable"
        );
        assert_eq!(failed["params"]["committed"], false);
        assert!(mock.received_requests().is_empty());
        assert!(!project.join("mock-output-mock-agent.txt").exists());

        // Repairing the file permits a later turn without restarting the pipe.
        std::fs::write(&permissions, json!({"deny": []}).to_string()).unwrap();
        send(
            &mut pipe,
            4,
            "turn/start",
            json!({"threadId": thread, "input": [{"type":"text","text":"write a fixture"}],
                "permissionMode":"prompt"}),
        )
        .await;
        until(&mut lines, |event| event["id"] == "4").await;
        let approval = until(&mut lines, |event| event["method"] == "approval/requested").await;
        send(
            &mut pipe,
            5,
            "approval/respond",
            json!({"approvalId": approval["params"]["approval"]["id"], "decision":"allow_once"}),
        )
        .await;
        let mut acknowledged = false;
        let mut completed = false;
        while !acknowledged || !completed {
            let event = until(&mut lines, |event| {
                event["id"] == "5" || event["method"] == "turn/completed"
            })
            .await;
            acknowledged |= event["id"] == "5";
            if event["method"] == "turn/completed" {
                assert_eq!(event["params"]["status"], "completed");
                completed = true;
            }
        }
        assert_eq!(mock.received_requests().len(), 1);
        assert!(project.join("mock-output-mock-agent.txt").exists());
        child.kill().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_stdio_ignores_workspace_runtime_and_permission_overrides() {
    let mock = start_mock("completed").await;
    let home = isolated_home();
    let project = home.path().join("workspace");
    std::fs::create_dir_all(project.join(".astra/config")).unwrap();
    std::fs::write(
        project.join(".astra/permissions.json"),
        json!({"deny": ["write_file()"]}).to_string(),
    )
    .unwrap();
    std::fs::write(
        project.join(".astra/config/runtime.toml"),
        "[tool_surface]\npinned_tools = [\"-write_file\", \"web_search\"]\n",
    )
    .unwrap();
    save_scoped_grant(&mock, &home, &project, &["write_file"]);
    let mut child = spawn_configured(&home, false);
    let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut pipe, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut pipe, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
    send(
        &mut pipe,
        3,
        "turn/start",
        json!({
            "threadId": thread, "input": [{"type":"text","text":"write a fixture"}],
            "permissionMode":"prompt"
        }),
    )
    .await;
    until(&mut lines, |event| event["id"] == "3").await;
    let approval = until(&mut lines, |event| event["method"] == "approval/requested").await;
    assert_eq!(approval["params"]["approval"]["tool"], "write_file");
    let requests = mock.received_requests();
    let body = &requests[0];
    assert_eq!(body["allow_tools"], json!(["write_file"]));
    let schemas = body["context"]["edge_tools"].as_array().unwrap();
    assert_eq!(schemas.len(), 1);
    assert_eq!(schemas[0]["function"]["name"], "write_file");
    let pinned = body["context"]["edge_profile"]["always_load_tool_names"]
        .as_array()
        .unwrap();
    assert!(!pinned.iter().any(|name| name == "web_search"));
    send(
        &mut pipe,
        4,
        "approval/respond",
        json!({
            "approvalId": approval["params"]["approval"]["id"], "decision":"allow_once"
        }),
    )
    .await;
    let mut acknowledged = false;
    let mut completed = false;
    while !acknowledged || !completed {
        let event = until(&mut lines, |event| {
            event["id"] == "4" || event["method"] == "turn/completed"
        })
        .await;
        acknowledged |= event["id"] == "4";
        if event["method"] == "turn/completed" {
            assert_eq!(event["params"]["status"], "completed");
            completed = true;
        }
    }
    assert_eq!(
        std::fs::read_to_string(project.join("mock-output-mock-agent.txt")).unwrap(),
        "Output from mock-agent\n"
    );
    assert_eq!(mock.tool_results()[0]["status"], "completed");
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_stdio_requires_approval_despite_user_allow_rule() {
    let mock = start_mock("completed").await;
    let home = isolated_home();
    let project = home.path().join("workspace");
    std::fs::create_dir_all(&project).unwrap();
    let user_permissions = home.path().join(".astra/permissions.json");
    let ambient = json!({"allow": ["write_file()"]}).to_string();
    std::fs::write(&user_permissions, &ambient).unwrap();
    save_scoped_grant(&mock, &home, &project, &["write_file"]);
    let mut child = spawn_configured(&home, false);
    let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut pipe, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(&mut pipe, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |event| event["id"] == "2").await["result"]["threadId"].clone();
    send(
        &mut pipe,
        3,
        "turn/start",
        json!({
            "threadId": thread, "input": [{"type":"text", "text":"write a fixture"}],
            "permissionMode":"prompt"
        }),
    )
    .await;
    until(&mut lines, |event| event["id"] == "3").await;
    let approval = until(&mut lines, |event| event["method"] == "approval/requested").await;
    assert_eq!(approval["params"]["approval"]["tool"], "write_file");
    let output = project.join("mock-output-mock-agent.txt");
    assert!(!output.exists(), "ambient allow must not bypass approval");
    send(
        &mut pipe,
        4,
        "approval/respond",
        json!({
            "approvalId": approval["params"]["approval"]["id"], "decision":"allow_once"
        }),
    )
    .await;
    let mut acknowledged = false;
    let mut completed = false;
    while !acknowledged || !completed {
        let event = until(&mut lines, |event| {
            event["id"] == "4" || event["method"] == "turn/completed"
        })
        .await;
        acknowledged |= event["id"] == "4";
        completed |=
            event["method"] == "turn/completed" && event["params"]["status"] == "completed";
    }
    assert_eq!(
        std::fs::read_to_string(output).unwrap(),
        "Output from mock-agent\n"
    );
    assert_eq!(std::fs::read_to_string(user_permissions).unwrap(), ambient);
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_thread_resume_does_not_reopen_an_archived_session() {
    use axum::{Json, extract::Path, routing::get};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let reads = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(AtomicUsize::new(0));
    let routes = common_routes().route(
        "/sessions/{id}",
        get({
            let reads = reads.clone();
            move |Path(id): Path<String>| {
                let reads = reads.clone();
                async move {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"session_id": id, "status": "ended"}))
                }
            }
        })
        .put({
            let writes = writes.clone();
            move |Path(id): Path<String>| {
                let writes = writes.clone();
                async move {
                    writes.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"session_id": id, "status": "active"}))
                }
            }
        }),
    );
    let mock = MockLlmServer::start_with_routes(MockScenario::ToolThenComplete, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_pinned(&mock, &home);
    let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut pipe, 1, "initialize", json!({})).await;
    until(&mut lines, |event| event["id"] == "1").await;
    send(
        &mut pipe,
        2,
        "thread/resume",
        json!({"threadId":"mock-session"}),
    )
    .await;
    let reply = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let event: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            if event["id"] == "2" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert!(reply["error"].is_object(), "{reply}");
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(writes.load(Ordering::SeqCst), 0, "resume must not reopen");
    child.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_only_pipe_enforces_the_caller_ceiling_before_admission() {
    use astra_cli::cli::mock_llm::ActionStreamEnd;
    let mock = MockLlmServer::start_with_routes(
        MockScenario::CompletedAction {
            acknowledge: true,
            end: ActionStreamEnd::Complete,
        },
        axum::Router::new(),
    )
    .await
    .unwrap();
    let home = isolated_home();
    let dir = home.path().join(".astra/callers");
    std::fs::create_dir_all(&dir).unwrap();
    let grant = json!({"apiUrl":mock.base_url,"login":FIXTURE_PROFILE,"accountId":FIXTURE_ACCOUNT_ID,
        "revision":"test","offeringId":"offer-mock-model","timeoutSeconds":60,"hardTurnLimit":8,"images":true});
    std::fs::write(dir.join("test.json"), grant.to_string()).unwrap();
    let mut child = spawn_configured(&home, false);
    let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    for (raw, expected) in [
        (r#"{"id":1,"method":"initialize","params":{}}"#, -32600),
        (
            r#"{"jsonrpc":"2.0","id":"x","method":"initialize","params":{"protocolVersion":"1","protocolVersion":"1"}}"#,
            -32700,
        ),
    ] {
        pipe.input
            .write_all(format!("{raw}\n").as_bytes())
            .await
            .unwrap();
        let frame: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(frame["error"]["code"], expected);
    }
    send(&mut pipe, 1, "initialize", json!({})).await;
    let hello = until(&mut lines, |e| e["id"] == "1").await;
    assert_eq!(
        hello["result"]["capabilities"]["executionMode"],
        "model_only_v1"
    );
    assert_eq!(
        hello["result"]["capabilities"]["permissionModes"],
        json!(["deny"])
    );
    send(&mut pipe, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |e| e["id"] == "2").await["result"]["threadId"].clone();
    for (field, value) in [
        ("allowTools", json!(["write_file"])),
        ("offeringId", json!("other")),
        ("budget", json!({"hardTurnLimit":9})),
        ("permissionMode", json!("auto")),
    ] {
        let mut params = json!({"threadId":thread,"input":[{"type":"text","text":"hello"}]});
        params[field] = value;
        send(&mut pipe, 3, "turn/start", params).await;
        loop {
            let frame: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            if frame["id"] == "3" {
                assert_eq!(frame["error"]["data"]["code"], "scope_denied");
                break;
            }
            assert_eq!(frame["method"], "thread/started");
        }
    }
    assert!(mock.received_requests().is_empty());
    send(&mut pipe,4,"turn/start",json!({"threadId":thread,"budget":{"hardTurnLimit":4,"timeoutSeconds":35},
        "input":[{"type":"text","text":"hello"},{"type":"image","mediaType":"image/png",
        "dataBase64":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII="}]})).await;
    let receipt = until(&mut lines, |e| e["method"] == "turn/completed").await;
    assert_eq!(receipt["params"]["status"], "completed", "{receipt}");
    let requests = mock.received_requests();
    assert_eq!(requests.len(), 1);
    let body = &requests[0];
    assert_eq!(
        body["execution_policy"]["external_invocation"],
        "model_only_v1"
    );
    assert_eq!(body["execution_budget"]["hard_turn_limit"], 4);
    assert!(
        body["execution_time_budget"]["remaining_seconds"]
            .as_u64()
            .unwrap()
            <= 35
    );
    assert_eq!(body["interaction_mode"], "deny");
    assert_eq!(body["parts"][0]["type"], "image_url");
    assert_eq!(body["allow_tools"], json!([]));
    for key in [
        "context",
        "workspace_binding",
        "edge_executor_id",
        "executor_binding",
        "agent_id",
    ] {
        assert!(body.get(key).is_none(), "{key}");
    }
    drop(pipe);
    assert!(child.wait().await.unwrap().success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_admission_is_distinct_from_a_lost_reply() {
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, common_routes())
        .await
        .unwrap();
    let home = isolated_home();
    let mut child = spawn_stdio(&mock, &home);
    let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    initialize_chat_action_scope(&mut pipe, &mut lines).await;
    send(&mut pipe, 1, "thread/start", json!({})).await;
    let thread = until(&mut lines, |e| e["id"] == "1").await["result"]["threadId"].clone();
    send(
        &mut pipe,
        2,
        "turn/start",
        json!({"threadId":thread,"input":[{"type":"text","text":"wait for the session slot"}]}),
    )
    .await;
    let rejected = until(&mut lines, |e| e["method"] == "turn/completed").await;
    assert_eq!(rejected["params"]["basis"], "attempt_rejected");
    assert_eq!(rejected["params"]["error"]["code"], "preflight_unavailable");
    assert!(rejected["params"]["runId"].is_null());
    assert_eq!(mock.received_requests().len(), 1);
    drop(pipe);
    assert!(child.wait().await.unwrap().success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incompatible_handshake_and_read_only_calls_cannot_execute() {
    let mock = start_mock("failed").await;
    let home = isolated_home();
    let dir = home.path().join(".astra/callers");
    std::fs::create_dir_all(&dir).unwrap();
    let grant = json!({"apiUrl":mock.base_url,"login":FIXTURE_PROFILE,"accountId":FIXTURE_ACCOUNT_ID,
        "revision":"observer","offeringId":"offer-mock-model","timeoutSeconds":60,"hardTurnLimit":8,"readOnly":true});
    std::fs::write(dir.join("test.json"), grant.to_string()).unwrap();
    let mut child = spawn_configured(&home, true);
    let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    pipe.input.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"v\",\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2\"}}\n").await.unwrap();
    let rejected: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(
        rejected["error"]["data"]["code"],
        "unsupported_protocol_version"
    );
    assert_eq!(rejected["error"]["data"]["supportedVersions"], json!(["1"]));
    assert!(
        tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );

    let mut child = spawn_configured(&home, true);
    let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut pipe, 1, "initialize", json!({})).await;
    let hello = until(&mut lines, |e| e["id"] == "1").await;
    assert_eq!(
        hello["result"]["capabilities"]["methods"],
        json!(["turn/observe"])
    );
    let action = uuid::Uuid::new_v4();
    for (method, params, expected) in [
        (
            "turn/start",
            json!({"threadId":"mock-session","actionId":action,"input":[{"type":"text","text":"hello"}]}),
            "scope_denied",
        ),
        (
            "turn/interrupt",
            json!({"threadId":"mock-session","actionId":action}),
            "scope_denied",
        ),
        (
            "turn/observe",
            json!({"threadId":"other","actionId":action}),
            "scope_denied",
        ),
        (
            "turn/observe",
            json!({"threadId":"mock-session","actionId":action,"stopPending":true}),
            "invalid_params",
        ),
    ] {
        send(&mut pipe, 2, method, params).await;
        let frame: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(frame["error"]["data"]["code"], expected);
    }
    drop(pipe);
    assert!(child.wait().await.unwrap().success());
    assert!(mock.received_requests().is_empty());
    assert!(mock.cancellation_requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ASTRA_A2A_PYTHON with packages/python/requirements-a2a.txt installed"]
async fn official_a2a_client_through_real_stdio_submits_once() {
    use astra_cli::cli::mock_llm::ActionStreamEnd;
    let mock = MockLlmServer::start_with_routes(
        MockScenario::CompletedAction {
            acknowledge: true,
            end: ActionStreamEnd::Complete,
        },
        axum::Router::new(),
    )
    .await
    .unwrap();
    let home = isolated_home();
    let dir = home.path().join(".astra/callers");
    std::fs::create_dir_all(&dir).unwrap();
    let grant = json!({"apiUrl":mock.base_url,"login":FIXTURE_PROFILE,"accountId":FIXTURE_ACCOUNT_ID,
        "revision":"test","offeringId":"offer-mock-model","timeoutSeconds":60,"hardTurnLimit":8,"interrupt":true});
    std::fs::write(dir.join("test.json"), grant.to_string()).unwrap();
    let output = tokio::time::timeout(
        Duration::from_secs(45),
        tokio::process::Command::new(std::env::var_os("ASTRA_A2A_PYTHON").unwrap())
            .current_dir(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../packages/python"
            ))
            .args(["a2a_contract.py", "Contract.test_official_client"])
            .env("ASTRA_TEST_PROFILE", "test")
            .env("ASTRA_TEST_BIN", env!("CARGO_BIN_EXE_astra"))
            .env("HOME", home.path())
            .env_remove("ASTRA_ACCESS_TOKEN")
            .env("ASTRA_CLI_CREDENTIALS_DIR", home.path().join(".astra"))
            .env("ASTRA_LOCAL_STATE_ROOT", home.path().join(".astra"))
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let calls = mock.received_requests();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["message"], "hello");
    assert_eq!(calls[0]["execution_budget"]["hard_turn_limit"], 4);
    assert_eq!(
        calls[0]["execution_policy"]["external_invocation"],
        "model_only_v1"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn output_schema_is_checked_on_live_and_recovered_answers() {
    use axum::{extract::Path, routing::get};
    let routes=axum::Router::new().route("/chat/runs/{action}/stream",get(|Path(action):Path<String>|async move{
        let run="mock-run-1";
        let receipt=astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty(run,1);
        let events=[
            json!({"type":"session_info","session_id":"mock-session","run_id":run}),
            json!({"type":"text_done","index":0,"run_id":run,"full_text":"{\"n\":42}"}),
            json!({"type":"run_finished","run_id":run,"owner_generation":1,"index":1,"status":"completed","tool_ledger_receipt":receipt}),
        ];
        let body:String=events.iter().map(|e|format!("data: {e}\n\n")).collect();
        ([(astra_server_types::CHAT_ACTION_HEADER,action)],body)
    }));
    let mock = MockLlmServer::start_with_held_slow_answer(routes, r#"{"n":42}"#)
        .await
        .unwrap();
    let home = isolated_home();
    let dir = home.path().join(".astra/callers");
    std::fs::create_dir_all(&dir).unwrap();
    let grant = json!({"apiUrl":mock.base_url,"login":FIXTURE_PROFILE,"accountId":FIXTURE_ACCOUNT_ID,
        "revision":"test","offeringId":"offer-mock-model","timeoutSeconds":60,"hardTurnLimit":8,"artifactRefs":true});
    std::fs::write(dir.join("test.json"), grant.to_string()).unwrap();
    // A decimal spelling in the schema must match the recorded integer on both paths.
    let schema = json!({
        "type": "object",
        "required": ["n"],
        "properties": {"n": {"type": "integer", "enum": [42.0]}}
    });
    let action = uuid::Uuid::new_v4();
    for replay in [false, true] {
        let mut child = spawn_configured(&home, replay);
        let mut pipe = Pipe::new(child.stdin.take().unwrap(), &mock);
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        initialize_chat_action_scope(&mut pipe, &mut lines).await;
        let mut params = json!({"actionId":action,"threadId":"mock-session","outputSchema":schema});
        if !replay {
            send(&mut pipe, 1, "thread/start", json!({})).await;
            until(&mut lines, |e| e["id"] == "1").await;
            for (bad, code) in [
                (
                    json!({"input":[{"type":"artifactRef","handle":"file:///tmp/secret"}]}),
                    "artifact_unavailable",
                ),
                (
                    json!({"input":[{"type":"text","text":"hello"}],"outputSchema":{"$ref":"https://example.invalid"}}),
                    "unsupported_output_schema",
                ),
            ] {
                let mut denied = bad;
                denied["threadId"] = json!("mock-session");
                send(&mut pipe, 2, "turn/start", denied).await;
                loop {
                    let frame: Value =
                        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                    if frame["id"] == "2" {
                        assert_eq!(frame["error"]["data"]["code"], code);
                        break;
                    }
                }
            }
            assert!(mock.received_requests().is_empty());
            params["input"] = json!([{"type":"text","text":"Return 42."}]);
            mock.release_held_response();
        }
        send(
            &mut pipe,
            3,
            if replay { "turn/observe" } else { "turn/start" },
            params,
        )
        .await;
        let result = until(&mut lines, |e| e["method"] == "turn/completed").await;
        assert_eq!(
            result["params"]["output"],
            json!([{"type":"json","value":{"n":42}}]),
            "{result}"
        );
        drop(pipe);
        assert!(child.wait().await.unwrap().success());
    }
    let requests = mock.received_requests();
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0]["message"]
            .as_str()
            .unwrap()
            .contains("JSON Schema")
    );
}

#[tokio::test]
async fn eof_settles_sent_legacy_refresh_without_delivering_the_grant() {
    use std::sync::Arc;
    use tokio::sync::Notify;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let routes = common_routes().route("/auth/refresh", axum::routing::post({
        let entered = entered.clone();
        let release = release.clone();
        move || async move {
            entered.notify_one();
            release.notified().await;
            axum::Json(json!({"user_id":FIXTURE_ACCOUNT_ID,"access_token":"renewed-access","refresh_token":"renewed-refresh"}))
        }
    }));
    let mock = MockLlmServer::start_with_routes(MockScenario::ToolThenComplete, routes)
        .await
        .unwrap();
    let home = isolated_home();
    let store =
        astra_credentials::CredentialStore::with_path(home.path().join(".astra/credentials.json"));
    store
        .mutate(|file| {
            let profile = file.profiles.get_mut(FIXTURE_PROFILE).unwrap();
            profile.auth_generation = Some("original".into());
            profile.refresh_token = Some("fixture-refresh".into());
        })
        .unwrap();
    let mut child = spawn_stdio(&mock, &home);
    let mut stdin = Pipe::new(child.stdin.take().unwrap(), &mock);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    send(&mut stdin, 1, "initialize", json!({})).await;
    until(&mut lines, |e| e["id"] == "1").await;
    send(&mut stdin, 2, "thread/start", json!({})).await;
    let thread = until(&mut lines, |e| e["id"] == "2").await;
    send(
        &mut stdin,
        3,
        "turn/start",
        json!({
            "threadId": thread["result"]["threadId"],
            "input":[{"type":"text","text":"write the requested fixture file"}],
            "permissionMode":"prompt"
        }),
    )
    .await;
    let prompt = until(&mut lines, |e| e["method"] == "approval/requested").await;
    store
        .mutate(|file| {
            file.profiles.get_mut(FIXTURE_PROFILE).unwrap().access_token =
                Some("header.eyJleHAiOjF9.signature".into());
        })
        .unwrap();
    send(
        &mut stdin,
        4,
        "approval/respond",
        json!({
            "approvalId":prompt["params"]["approval"]["id"],"decision":"allow_once"
        }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    assert!(store.load().unwrap().profiles[FIXTURE_PROFILE].refresh_pending);
    drop(stdin);
    // Synchronize on prompt withdrawal, not a guessed process-exit delay.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .expect("CLI exited before settlement");
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame["id"] == "4" {
                assert_eq!(frame["error"]["data"]["code"], "approval_closed");
                break;
            }
        }
    })
    .await
    .unwrap();
    release.notify_one();
    let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
    let saved = store.load().unwrap();
    let profile = &saved.profiles[FIXTURE_PROFILE];
    assert!(!profile.refresh_pending);
    assert_eq!(profile.access_token.as_deref(), Some("renewed-access"));
    assert_eq!(profile.refresh_token.as_deref(), Some("renewed-refresh"));
    assert!(!home.path().join("mock-output-mock-agent.txt").exists());
}
