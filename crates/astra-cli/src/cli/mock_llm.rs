//! Scripted HTTP/SSE fixtures for client protocol and UI tests without real LLM calls.
//!
//! Mock Server protocol facts for client tests; no Server execution or settlement is exercised.
//! Edge-tool fixtures validate exact callbacks on one stream. Scenarios are
//! kept only where an actual client journey consumes them.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::Response;
use axum::routing::{delete, get, post};
use serde_json::Value;
use tokio::net::TcpListener;

// ─── Scenario ────────────────────────────────────────────────────────────────

/// A named scenario that determines what SSE stream the mock server returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MockScenario {
    /// Agent calls one edge tool (write_file), then completes.
    ToolThenComplete,
    /// Agent calls web_fetch with an invalid URL, then observes its callback.
    WebFetchThenComplete,
    /// Launch a gated background shell and ask the user for a decision.
    BackgroundThenQuestion,
    /// Hold a foreground shell until the test releases its workspace gate.
    ForegroundThenQuestion,
    /// Agent delays 3s before responding (tests timeout/progress display).
    Slow,
    /// Slow response with an explicit first answer for the stdio recovery fixture.
    SlowWithFirstAnswer(&'static str),
    /// A Server-owned Run loses its execution stream after the first output.
    InterruptedStream,
    /// The first stream disconnects, then a busy Session accepts a follow-up.
    DisconnectThenBusyThenComplete,
    /// Server rejects the first admission's bearer, then accepts its refresh.
    AuthRejectedOnceThenComplete,
    /// Admission is busy while the Run tree cannot show the blocker.
    DisconnectThenHiddenBusy { writer: bool },
    /// Emit a preview, then hold the stream before a Run identity arrives.
    UnboundStream,
    /// A failed root terminal, with the current action receipt optionally omitted.
    FailedAction {
        acknowledge: bool,
        report_output_usage: bool,
        answer: &'static str,
    },
    /// A completed action observed through different parts of terminal delivery.
    CompletedAction {
        acknowledge: bool,
        end: ActionStreamEnd,
    },
    /// Child text arrives before the root has emitted any assistant output.
    ChildCompletionBeforeRoot { root_answers: bool },
    /// Root activates and launches one asynchronous child, then acknowledges its launch receipt.
    AgentThenComplete,
    /// Server launches three slots; tests release the same stream after observing the active run.
    FanoutThenComplete,
    /// The same Server fanout fixture, with a failed second slot.
    FanoutPartialThenComplete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionStreamEnd {
    Complete,
    BeforeRunFinished,
    AfterRunFinished,
    AfterRunFinishedEof,
    AfterRunFinishedServerClose,
    AfterTurnComplete,
    AfterRunFinishedWithOnlyPreview,
}

impl ActionStreamEnd {
    fn disconnects(self) -> bool {
        !matches!(
            self,
            Self::Complete | Self::AfterRunFinishedEof | Self::AfterRunFinishedServerClose
        )
    }
}

impl MockScenario {
    fn description(self) -> &'static str {
        match self {
            Self::ToolThenComplete => "one write_file tool call, then completion",
            Self::WebFetchThenComplete => "one invalid web_fetch call, then completion",
            Self::BackgroundThenQuestion => "background shell, then a user decision",
            Self::ForegroundThenQuestion => "foreground shell, then a user decision",
            Self::Slow => "3s delay before response (tests progress display)",
            Self::SlowWithFirstAnswer(_) => "slow response with an explicit first answer",
            Self::InterruptedStream => "stream interrupted after partial output",
            Self::DisconnectThenBusyThenComplete => "disconnect, busy Session, then completion",
            Self::AuthRejectedOnceThenComplete => "rejected admission bearer, then completion",
            Self::DisconnectThenHiddenBusy { .. } => {
                "disconnect, hidden Session blocker, then completion"
            }
            Self::UnboundStream => "stream waiting for Run identity",
            Self::FailedAction { .. } => "confirmed failed root for a stdio action",
            Self::CompletedAction { .. } => "confirmed completed root for a stdio action",
            Self::ChildCompletionBeforeRoot { .. } => "child text before the root completion",
            Self::AgentThenComplete => "one asynchronous child agent, then launch acknowledgement",
            Self::FanoutThenComplete => "Server-owned three-slot fanout with streamed completion",
            Self::FanoutPartialThenComplete => {
                "Server-owned three-slot fanout with one failed child"
            }
        }
    }

    fn disconnected_busy(self) -> bool {
        matches!(
            self,
            Self::DisconnectThenBusyThenComplete | Self::DisconnectThenHiddenBusy { .. }
        )
    }
}

// ─── SSE helpers ─────────────────────────────────────────────────────────────

fn sse_line(event: &Value) -> String {
    format!("data: {}\n\n", event)
}

fn session_info(run_id: &str) -> String {
    sse_line(&serde_json::json!({
        "type": "session_info",
        "session_id": "mock-session",
        "run_id": run_id,
    }))
}

fn text_delta(content: &str) -> String {
    sse_line(&serde_json::json!({
        "type": "text_delta",
        "content": content,
    }))
}

fn text_done(run_id: &str, full: &str) -> String {
    sse_line(&serde_json::json!({
        "type": "text_done",
        "run_id": run_id,
        "full_text": full,
    }))
}

fn tool_call_start(call_id: &str, tool: &str, args: Value) -> String {
    // Canonical tool_call_start shape: flat `tool` (name string) + top-level
    // `arguments` (JSON-stringified). See
    // `chat_turn_sse_dispatch::normalize_tool_call_for_accum` — a nested
    // `tool: {name, arguments}` is rejected as a producer contract violation.
    // The regression anchor is
    // `phase_r2_mock_dispatch_contract::mock_llm_tool_call_start_shape_is_captured_by_dispatch`.
    sse_line(&serde_json::json!({
        "type": "tool_call_start",
        "call_id": call_id,
        "tool": tool,
        "arguments": args.to_string(),
    }))
}

fn tool_request(call_id: &str, tool: &str, args: Value) -> String {
    tool_request_for_run(call_id, tool, args, "mock-run-tool", "mock-turn-chain-tool")
}

fn tool_request_for_run(
    call_id: &str,
    tool: &str,
    args: Value,
    run_id: &str,
    turn_chain_id: &str,
) -> String {
    sse_line(&serde_json::json!({
        "type": "tool_request",
        "session_id": "mock-session",
        "run_id": run_id,
        "turn_chain_id": turn_chain_id,
        "request_id": call_id,
        "schema_admitted_by_server": true,
        "execution_timeout_ms": 300_000, "command_timeout_cap_ms": 30_000,
        "execution_deadline_unix_ms": 4_102_444_800_000_u64,
        "tool": tool,
        "args": args,
    }))
}

fn done_event(tokens: u64) -> String {
    // Emit a FLAT `usage` event first (matching the real server at
    // server_loop_host.rs line 822 and ws_handler.rs line 2505), THEN
    // the terminal `done` event. Dispatch has no handler for `done` —
    // tokens ride on the `usage` event only.
    //
    // Regression anchor: phase_r2_mock_dispatch_contract::
    //   mock_llm_terminal_sequence_populates_usage_tokens
    //   mock_done_event_alone_leaves_usage_unset_regression_anchor
    let usage = sse_line(&serde_json::json!({
        "type": "usage",
        "input_tokens": tokens,
        "cached_input_tokens": 0u64,
        "cache_creation_tokens": 0u64,
        "output_tokens": 50u64,
        "total_tokens": tokens + 50,
    }));
    let done = sse_line(&serde_json::json!({
        "type": "done",
        "tokens_used": tokens,
        "usage": {
            "input_tokens": tokens,
            "cached_input_tokens": 0u64,
            "cache_creation_tokens": 0u64,
            "output_tokens": 50u64,
            "total_tokens": tokens + 50,
        },
    }));
    format!("{usage}{done}")
}

fn completed_run_event(run_id: &str, request: Option<(Value, u64)>) -> String {
    let mut event = serde_json::json!({
        "type": "run_finished",
        "run_id": run_id,
        "status": "completed",
        "owner_generation": 1
    });
    if let Some((identity, tokens)) = request {
        event["last_request_context"] = serde_json::json!({
            "window":{"used_tokens":tokens,"limit_tokens":8192,"source":"provider_reported"},
            "request_identity":identity
        });
    }
    sse_line(&event)
}

fn turn_complete_event(run_id: &str, assistant_text: &str) -> String {
    let receipt = astra_turn_core::tool_ledger_receipt::ToolLedgerReceipt::empty(run_id, 1);
    let mut event = serde_json::json!({
        "type": "turn_complete",
        "has_tool_calls": false,
        "continuation_owner": "server",
        "tool_calls_count": 0,
        "observation_tool_calls_count": 0,
        "tools_used": [],
        "llm_rounds": 1,
        "tool_ledger_receipt": receipt,
        "token_usage_coverage": {
            "scope": "logical_provider_calls",
            "attempts": 1,
            "provider_reported": 1,
            "unavailable": 0,
            "status": "complete"
        }
    });
    if !assistant_text.is_empty() {
        event["assistant_text"] = assistant_text.into();
    }
    sse_line(&event)
}

/// Emit completion and usage for the fixture's Server-owned run.
fn server_terminal_event(
    run_id: &str,
    assistant_text: &str,
    tokens: u64,
    identity: Option<Value>,
) -> String {
    completed_run_event(run_id, identity.map(|id| (id, tokens)))
        + &turn_complete_event(run_id, assistant_text)
        + &done_event(tokens)
}

const RECORDED_ACTION_TEXT: &str = "The recorded answer.";

fn action_output(answer_run: &str, answer: &str, report_output_usage: bool) -> String {
    text_delta("Provisional answer.")
        + &text_done(answer_run, answer)
        + &sse_line(&serde_json::json!({
            "type":"usage","usage_scope":"run_total","input_tokens":23,
            "output_tokens":report_output_usage.then_some(7),
        }))
}

fn completed_action(run_id: &str, end: ActionStreamEnd) -> String {
    // The attached Server stream publishes answer and usage before the owner
    // receipt, then sends the separate execution summary.
    let answer_run = if end == ActionStreamEnd::AfterRunFinishedWithOnlyPreview {
        "mock-child-run"
    } else {
        run_id
    };
    let mut body = action_output(answer_run, RECORDED_ACTION_TEXT, true);
    if end != ActionStreamEnd::BeforeRunFinished {
        body.push_str(&completed_run_event(run_id, None));
    }
    if matches!(
        end,
        ActionStreamEnd::Complete | ActionStreamEnd::AfterTurnComplete
    ) {
        body.push_str(&turn_complete_event(run_id, RECORDED_ACTION_TEXT));
    }
    if end == ActionStreamEnd::AfterRunFinishedServerClose {
        body.push_str(&sse_line(&serde_json::json!({
            "type": "error",
            "run_id": run_id,
            "message": "durable run terminal omitted authoritative turn_complete",
            "error_code": astra_server_types::RUN_EXECUTION_SUMMARY_MISSING,
            "error_kind": "contract_violation",
            "retryable": false,
        })));
    }
    if matches!(
        end,
        ActionStreamEnd::Complete | ActionStreamEnd::AfterRunFinishedServerClose
    ) {
        body.push_str("data: [DONE]\n\n");
    }
    body
}

fn error_event(msg: &str) -> String {
    sse_line(&serde_json::json!({
        "type": "error",
        "message": msg,
        "code": "mock_error",
        "retryable": false,
    }))
}

// ─── Scenario bodies ─────────────────────────────────────────────────────────

fn body_complete(
    run_id: &str,
    text: &str,
    explain: bool,
    events: impl IntoIterator<Item = Value>,
) -> String {
    let mut s = session_info(run_id);
    let mut identity = None;
    for event in events {
        if event["type"] == "context_meta" && event["run_id"] == run_id {
            identity = event
                .pointer("/context_manifest_trace/request_identity")
                .cloned();
        }
        s.push_str(&sse_line(&event));
    }
    s.push_str(&text_delta(text));
    s.push_str(&text_done(run_id, text));
    if explain {
        s.push_str(&mock_explain_facts(run_id));
    }
    s.push_str(&server_terminal_event(run_id, text, 200, identity));
    s
}

fn mock_explain_facts(run_id: &str) -> String {
    let turn_id = format!("{run_id}-turn");
    let fact = |node: &str, kind: &str, label: &str, start| {
        serde_json::json!({
            "type": astra_turn_types::EXPLAIN_ANALYZE_EVENT_TYPE,
            "schema_version": astra_turn_types::EXPLAIN_ANALYZE_SCHEMA_VERSION,
            "event_id": format!("{node}-started"),
            "run_id": run_id, "turn_id": turn_id, "node_id": node,
            "producer_id": "mock-server", "clock_domain_id": "mock-clock",
            "kind": kind, "label": label, "transition": "started", "elapsed_ms": start
        })
    };
    let mut turn = fact("turn", "turn", "Conversation turn", 0);
    let mut attempt = fact("answer", "provider_attempt", "Provider answer", 120);
    attempt["parent_node_id"] = "turn".into();
    attempt["round_index"] = 0.into();
    attempt["attempt_index"] = 0.into();
    let mut body = sse_line(&turn);
    body.push_str(&sse_line(&attempt));
    for (event, node, start) in [(&mut attempt, "answer", 120), (&mut turn, "turn", 0)] {
        event["event_id"] = format!("{node}-finished").into();
        event["transition"] = "finished".into();
        event["start_elapsed_ms"] = start.into();
        event["elapsed_ms"] = 1_200.into();
        event["duration_ms"] = (1_200 - start).into();
        event["outcome"] = "completed".into();
        if node == "answer" {
            event["usage"] = serde_json::json!({
                "basis": "provider_exact", "fresh_input_tokens": 120, "output_tokens": 8
            });
        }
        debug_assert!(astra_turn_types::decode_explain_analyze_wire(event).is_ok());
        body.push_str(&sse_line(event));
    }
    body
}

fn body_tool_then_complete(agent_id: &str, turn: u32) -> String {
    // These are consecutive Server-owned provider rounds in one HTTP stream.
    if turn == 1 {
        let path = format!("mock-output-{agent_id}.txt");
        let content = format!("Output from {agent_id}");
        let args = serde_json::json!({ "path": path, "content": content });
        let mut s = session_info("mock-run-tool");
        s.push_str(&tool_call_start("call-1", "write_file", args.clone()));
        s.push_str(&tool_request("call-1", "write_file", args));
        s.push_str(&done_event(150));
        return s;
    }

    let msg = format!("{agent_id}: wrote the requested file and completed task.");
    let mut s = session_info("mock-run-tool");
    s.push_str(&text_delta(&msg));
    s.push_str(&text_done("mock-run-tool", &msg));
    s.push_str(&server_terminal_event("mock-run-tool", &msg, 200, None));
    s
}

fn body_web_fetch_then_complete(round: u32) -> String {
    let mut body = session_info("mock-run-tool");
    if round == 1 {
        // URL parsing fails inside the real tool before DNS or network I/O.
        let args = serde_json::json!({"url": "not-a-url"});
        body.push_str(&tool_call_start("fixture-fetch", "web_fetch", args.clone()));
        body.push_str(&tool_request("fixture-fetch", "web_fetch", args));
        body.push_str(&done_event(150));
    } else {
        let message = "The fetch returned a validation error.";
        body.push_str(&text_delta(message));
        body.push_str(&text_done("mock-run-tool", message));
        body.push_str(&server_terminal_event("mock-run-tool", message, 200, None));
    }
    body
}

fn body_background_then_question(round: u32, foreground: bool) -> String {
    let mut body = session_info("mock-run-tool");
    if round == 1 {
        let args = serde_json::json!({
            "command": "while [ ! -f release-background ]; do sleep 0.05; done; printf background-task-finished",
            "description": "gated background task",
            "yield_time_ms": if foreground { 20_000 } else { 0 },
        });
        body.push_str(&tool_call_start("call-1", "bash", args.clone()));
        body.push_str(&tool_request("call-1", "bash", args));
        body.push_str(&done_event(150));
    } else {
        let message = "Which option should I choose?";
        body.push_str(&text_delta(message));
        body.push_str(&text_done("mock-run-tool", message));
        body.push_str(&server_terminal_event("mock-run-tool", message, 200, None));
    }
    body
}

async fn body_slow(agent_id: &str, turn: u32, state: &ServerState, explain: bool) -> String {
    match &state.held_response_release {
        Some(release) => release.notified().await,
        None => tokio::time::sleep(std::time::Duration::from_secs(3)).await,
    }
    let text = match (state.scenario, turn) {
        (MockScenario::SlowWithFirstAnswer(text), 1) => text.to_owned(),
        _ => format!(
            "Task completed by {agent_id} (turn {turn}). \
             I have finished the assigned work successfully."
        ),
    };
    // The held response starts streaming only after release. Include any
    // queued events between session binding and the final answer.
    let mut events = state.live_events.lock().await;
    body_complete(
        &format!("mock-run-{turn}"),
        &text,
        explain,
        std::iter::from_fn(|| events.try_recv().ok()),
    )
}

fn server_message(body: &Value) -> Option<&str> {
    body.get("message").and_then(Value::as_str)
}

// ─── Server state ─────────────────────────────────────────────────────────────

#[derive(Clone, Debug, PartialEq, Eq)]
struct IssuedToolRequestIdentity {
    session_id: String,
    run_id: String,
    turn_chain_id: String,
    request_id: String,
    tool: String,
    args: Value,
}

impl IssuedToolRequestIdentity {
    fn from_sse_event(event: &Value) -> Option<Self> {
        if event.get("type").and_then(Value::as_str) != Some("tool_request")
            || event
                .get("schema_admitted_by_server")
                .and_then(Value::as_bool)
                != Some(true)
        {
            return None;
        }

        let identity = Self {
            session_id: event.get("session_id")?.as_str()?.to_string(),
            run_id: event.get("run_id")?.as_str()?.to_string(),
            turn_chain_id: event.get("turn_chain_id")?.as_str()?.to_string(),
            request_id: event.get("request_id")?.as_str()?.to_string(),
            tool: event.get("tool")?.as_str()?.to_owned(),
            args: event.get("args")?.clone(),
        };
        (!identity.session_id.trim().is_empty()
            && !identity.run_id.trim().is_empty()
            && !identity.turn_chain_id.trim().is_empty()
            && !identity.request_id.trim().is_empty())
        .then_some(identity)
    }

    fn matches_result(&self, result: &astra_thin_client::ToolResultRequest) -> bool {
        self.session_id == result.session_id
            && self.run_id == result.run_id
            && self.turn_chain_id == result.turn_chain_id
            && self.request_id == result.request_id
    }
}

fn issued_tool_requests_from_sse(body: &str) -> Vec<IssuedToolRequestIdentity> {
    body.split("\n\n")
        .filter_map(|event_block| {
            let data = event_block
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .collect::<Vec<_>>()
                .join("\n");
            (!data.is_empty())
                .then(|| serde_json::from_str::<Value>(&data).ok())
                .flatten()
        })
        .filter_map(|event| IssuedToolRequestIdentity::from_sse_event(&event))
        .collect()
}

fn record_issued_tool_requests(ledger: &Arc<Mutex<Vec<IssuedToolRequestIdentity>>>, body: &str) {
    let issued = issued_tool_requests_from_sse(body);
    if issued.is_empty() {
        return;
    }
    if let Ok(mut ledger) = ledger.lock() {
        const MAX_ISSUED_TOOL_REQUESTS: usize = 64;
        for identity in issued {
            if !ledger.contains(&identity) {
                if ledger.len() == MAX_ISSUED_TOOL_REQUESTS {
                    ledger.remove(0);
                }
                ledger.push(identity);
            }
        }
    }
}

#[derive(Clone)]
struct ServerState {
    scenario: MockScenario,
    call_count: Arc<AtomicU32>,
    received_requests: Arc<Mutex<Vec<Value>>>,
    issued_tool_requests: Arc<Mutex<Vec<IssuedToolRequestIdentity>>>,
    tool_results: Arc<Mutex<Vec<Value>>>,
    lose_next_tool_ack: Arc<AtomicBool>,
    tool_result_retries: Arc<AtomicU32>,
    completed_fanout_children: Arc<AtomicU8>,
    disconnected_run_finished: Arc<AtomicBool>,
    busy_rejections: Arc<AtomicU32>,
    omit_disconnected_run_once: Arc<AtomicBool>,
    run_tree_reads: Arc<AtomicU32>,
    cancellation_requests: Arc<Mutex<Vec<String>>>,
    completed_slow_runs: Arc<Mutex<Vec<String>>>,
    callback_ready: Arc<tokio::sync::Notify>,
    emitted_text: Arc<Mutex<Vec<(String, String)>>>,
    held_response_release: Option<Arc<tokio::sync::Notify>>,
    held_binding_release: Option<Arc<tokio::sync::Notify>>,
    live_events: Arc<tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<Value>>>,
    fail_model_catalog: Arc<AtomicBool>,
}

/// Keep tool dispatch and continuation under one Server-owned response. Dropping
/// the HTTP body drops callback waiting too; there is no detached continuation.
fn orchestration_response(state: ServerState, request: Value) -> Response<axum::body::Body> {
    let stream = futures_util::stream::unfold(
        (
            state,
            request,
            Vec::<IssuedToolRequestIdentity>::new(),
            false,
            0u32,
            Vec::<IssuedToolRequestIdentity>::new(),
            0u64,
            0u64,
        ),
        |(
            state,
            request,
            pending,
            finished,
            round,
            mut all_issued,
            mut input_total,
            mut output_total,
        )| async move {
            if finished {
                return None;
            }
            for identity in &pending {
                let wait = async {
                    loop {
                        let notified = state.callback_ready.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        let status = state.tool_results.lock().ok().and_then(|records| {
                            records
                                .iter()
                                .find(|record| {
                                    record.get("request_id").and_then(Value::as_str)
                                        == Some(identity.request_id.as_str())
                                        && record.get("run_id").and_then(Value::as_str)
                                            == Some(identity.run_id.as_str())
                                        && record.get("session_id").and_then(Value::as_str)
                                            == Some(identity.session_id.as_str())
                                        && record.get("turn_chain_id").and_then(Value::as_str)
                                            == Some(identity.turn_chain_id.as_str())
                                })
                                .and_then(|record| record.get("status").and_then(Value::as_str))
                                .map(str::to_owned)
                        });
                        if let Some(status) = status {
                            // This fixture expects web_fetch's own validation error;
                            // a failed tool result is still an accepted callback.
                            return status == "completed"
                                || (state.scenario == MockScenario::WebFetchThenComplete
                                    && status == "failed");
                        }
                        notified.await;
                    }
                };
                if tokio::time::timeout(std::time::Duration::from_secs(30), wait).await != Ok(true)
                {
                    let chunk = error_event("tool callback failed or timed out");
                    return Some((
                        Ok::<_, std::io::Error>(chunk),
                        (
                            state,
                            request,
                            pending,
                            true,
                            round,
                            all_issued,
                            input_total,
                            output_total,
                        ),
                    ));
                }
            }
            if !pending.is_empty()
                && let Some(release) = &state.held_response_release
            {
                release.notified().await;
            }
            let body = match state.scenario {
                MockScenario::ToolThenComplete => body_tool_then_complete(
                    request
                        .get("agent_id")
                        .and_then(Value::as_str)
                        .unwrap_or("mock-agent"),
                    round + 1,
                ),
                MockScenario::WebFetchThenComplete => body_web_fetch_then_complete(round + 1),
                MockScenario::BackgroundThenQuestion | MockScenario::ForegroundThenQuestion => {
                    body_background_then_question(
                        round + 1,
                        state.scenario == MockScenario::ForegroundThenQuestion,
                    )
                }
                _ => unreachable!("only Edge-tool scenarios wait for callbacks"),
            };
            let run_id = body
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .find(|event| event["type"] == "session_info")
                .and_then(|event| event["run_id"].as_str().map(str::to_owned));
            let issued = issued_tool_requests_from_sse(&body);
            record_issued_tool_requests(&state.issued_tool_requests, &body);
            let finished = issued.is_empty();
            all_issued.extend(issued.iter().cloned());
            let mut chunk = String::new();
            for line in body.lines().filter_map(|line| line.strip_prefix("data: ")) {
                let Ok(mut event) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if event["type"] == "usage" {
                    input_total += event["input_tokens"].as_u64().expect("fixture usage");
                    output_total += event["output_tokens"].as_u64().expect("fixture usage");
                }
                match event.get("type").and_then(Value::as_str) {
                    Some("done") if !finished => continue,
                    Some("session_info") if round > 0 => continue,
                    Some("turn_complete") if round > 0 => {
                        use astra_turn_core::tool_ledger_receipt::{
                            EMPTY_TOOL_LEDGER_ROOT, ToolLedgerReceipt, ToolLedgerResultClassCounts,
                            roll_tool_ledger_root,
                        };
                        let run_id = event["tool_ledger_receipt"]["run_id"]
                            .as_str()
                            .expect("fixture terminal run");
                        let records = state.tool_results.lock().expect("fixture callback ledger");
                        let records: Vec<_> = records
                            .iter()
                            .filter(|record| {
                                all_issued.iter().any(|identity| {
                                    record["run_id"].as_str() == Some(identity.run_id.as_str())
                                        && record["session_id"].as_str()
                                            == Some(identity.session_id.as_str())
                                        && record["turn_chain_id"].as_str()
                                            == Some(identity.turn_chain_id.as_str())
                                        && record["request_id"].as_str()
                                            == Some(identity.request_id.as_str())
                                })
                            })
                            .collect();
                        let mut root = EMPTY_TOOL_LEDGER_ROOT.to_owned();
                        let mut result_classes = ToolLedgerResultClassCounts::default();
                        for (index, record) in records.iter().enumerate() {
                            let result_class = match record["status"].as_str() {
                                Some("completed") => {
                                    result_classes.succeeded += 1;
                                    "succeeded"
                                }
                                Some("failed") => {
                                    result_classes.failed += 1;
                                    "failed"
                                }
                                status => {
                                    unreachable!("unexpected fixture callback status: {status:?}")
                                }
                            };
                            root = roll_tool_ledger_root(
                                &root,
                                index as u64 + 1,
                                record["request_id"]
                                    .as_str()
                                    .expect("validated callback id"),
                                result_class,
                            );
                        }
                        let count = records.len() as u32;
                        event["tool_ledger_receipt"] =
                            serde_json::to_value(ToolLedgerReceipt::new(
                                run_id,
                                1,
                                count,
                                count,
                                0,
                                result_classes,
                                u64::from(count),
                                root,
                                true,
                            ))
                            .expect("receipt serializes");
                        event["tool_calls_count"] = count.into();
                        event["observation_tool_calls_count"] = 0.into();
                        event["tools_used"] = serde_json::json!([
                            if state.scenario == MockScenario::WebFetchThenComplete {
                                "web_fetch"
                            } else if matches!(
                                state.scenario,
                                MockScenario::BackgroundThenQuestion
                                    | MockScenario::ForegroundThenQuestion
                            ) {
                                "bash"
                            } else {
                                "write_file"
                            }
                        ]);
                        event["llm_rounds"] = (round + 1).into();
                        event["token_usage_coverage"]["attempts"] = (round + 1).into();
                        event["token_usage_coverage"]["provider_reported"] = (round + 1).into();
                    }
                    Some("usage") => {
                        let last_input =
                            event["input_tokens"].as_u64().expect("fixture input usage");
                        let input = input_total;
                        let output = output_total;
                        event["input_tokens"] = input.into();
                        event["output_tokens"] = output.into();
                        event["total_tokens"] = (input + output).into();
                        event["usage_scope"] = "run_total".into();
                        event["qualified_usage"] = serde_json::to_value(
                            astra_turn_types::CanonicalTokenUsage::new(
                                Some(input),
                                Some(0),
                                Some(0),
                                Some(output),
                            )
                            .expect("fixture usage"),
                        )
                        .expect("usage serializes");
                        event["last_request_usage"] = serde_json::json!({"prompt_tokens": last_input, "cache_read_tokens": 0, "cache_creation_tokens": 0, "completion_tokens": 50, "input_total_tokens": last_input});
                    }
                    _ => {}
                }
                if event["type"] == "text_done"
                    && let Some(run_id) = &run_id
                    && let Some(text) = event["full_text"].as_str()
                {
                    let mut emitted = state.emitted_text.lock().expect("fixture emitted text");
                    if emitted.len() == 32 {
                        emitted.remove(0);
                    }
                    emitted.push((run_id.clone(), text.to_owned()));
                }
                chunk.push_str(&sse_line(&event));
            }
            Some((
                Ok::<_, std::io::Error>(chunk),
                (
                    state,
                    request,
                    issued,
                    finished,
                    round + 1,
                    all_issued,
                    input_total,
                    output_total,
                ),
            ))
        },
    );
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header(
            astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
            astra_server_types::AGENT_INTERACTION_API_MAJOR,
        )
        .header("cache-control", "no-cache")
        .body(axum::body::Body::from_stream(stream))
        .expect("valid HTTP response")
}

/// Preset Server-owned control-plane execution. No agent tool is dispatched to
/// the client, and no child admission or client reconciliation is needed.
fn server_orchestration_response(state: ServerState) -> Response<axum::body::Body> {
    let stream = futures_util::stream::unfold((state, 0u8), |(state, phase)| async move {
        if phase == 2 {
            return None;
        }
        let snapshot = orchestration_snapshot(&state).expect("orchestration scenario");
        let single = state.scenario == MockScenario::AgentThenComplete;
        let root = if single {
            "mock-run-agent-root"
        } else {
            "mock-run-fanout-root"
        };
        let tool = if single { "agent" } else { "agent_fanout" };
        let call = "mock-control-call";
        let mut body = String::new();
        if phase == 0 {
            if let Some(release) = &state.held_binding_release {
                release.notified().await;
            }
            body.push_str(&session_info(root));
            body.push_str(&sse_line(&serde_json::json!({
                "type": "runtime_feedback",
                "runtime_feedback": {
                    "schema_version": astra_turn_core::context_feedback::RuntimeFeedbackFrame::SCHEMA_VERSION,
                    "identity": {"session_id": "mock-session", "run_id": root,
                        "agent_id": "root", "model_id": "mock-model", "topology": "server_only"},
                    "progress": {"session_turn": 1, "agentic_round_index": 0, "llm_rounds_completed": 1,
                        "slice_round_limit": 4, "slice_rounds_remaining": 3},
                    "context": {"compaction_tier": "normal"},
                    "run_usage": {"prompt": 20, "cache_read": 100, "cache_creation": 0, "completion": 8},
                    "was_truncated": false, "policy_feedback": {"state": "not_evaluated"}
                }
            })));
            let agents = snapshot.runs.iter().enumerate().map(|(index, run)| serde_json::json!({
                "slot_index": index, "id": format!("review-{}", index+1),
                "requested_description": run.agent_name, "agent_id": run.agent_id,
                "run_id": run.run_id, "status": "launched", "transcript_location": "durable_server"
            })).collect::<Vec<_>>();
            let receipt = if single {
                serde_json::json!({
                    "status": "launched", "agent_id": snapshot.runs[0].agent_id,
                    "run_id": snapshot.runs[0].run_id, "description": "Mock child review",
                    "parent_run_id": root, "transcript_location": "durable_server"
                })
            } else {
                serde_json::json!({
                    "status": "started", "group_id": "mock-review-group", "title": "Three mock reviews",
                    "target_count": 3, "transcript_location": "durable_server",
                    "fanout": {"parent_run_id": root}, "agents": agents
                })
            };
            let arguments = if single {
                serde_json::json!({"action":"spawn", "description":"Mock child review", "prompt":"Review the assigned work and report findings."})
            } else {
                serde_json::json!({"action":"start", "group_id":"mock-review-group", "title":"Three mock reviews", "target_count":snapshot.runs.len(),
                    "slots": snapshot.runs.iter().enumerate().map(|(index, run)| serde_json::json!({
                        "id":format!("review-{}",index+1), "description":run.agent_name, "prompt":"Review the assigned work and report findings."
                    })).collect::<Vec<_>>()})
            };
            body.push_str(&sse_line(&serde_json::json!({
                "type": "tool_call_start", "call_id": call, "tool": tool,
                "arguments": arguments.to_string(),
                "transport": "server_local", "run_id": root
            })));
            body.push_str(&sse_line(&serde_json::json!({
                "type": "tool_call_end", "call_id": call, "tool": tool,
                "status": "ok", "duration_ms": 1, "result": receipt,
                "transport": "server_local", "run_id": root
            })));
            for run in &snapshot.runs {
                body.push_str(&sse_line(&serde_json::json!({
                    "type": "agent_live_event", "run_id": run.run_id, "agent_id": run.agent_id,
                    "event_kind": "signal", "signal": {"signal": "run_started",
                        "parent_run_id": root, "depth": 1, "spawn_tool_call_id": null,
                        "transcript_location": "durable_server"}
                })));
            }
            body.push_str(&text_delta(if single {
                "Parent acknowledged the child launch."
            } else {
                "Three mock reviews are running."
            }));
        } else {
            match &state.held_response_release {
                Some(release) => {
                    tokio::select! {
                        _ = release.notified() => {},
                        event = async { state.live_events.lock().await.recv().await } => {
                            if let Some(event) = event {
                                return Some((Ok::<_, std::io::Error>(sse_line(&event)), (state, phase)));
                            }
                        }
                    }
                }
                None => tokio::time::sleep(std::time::Duration::from_secs(3)).await,
            }
            state
                .completed_fanout_children
                .store(if single { 1 } else { 7 }, Ordering::Release);
            let snapshot = orchestration_snapshot(&state).expect("orchestration scenario");
            for run in &snapshot.runs {
                body.push_str(&sse_line(&serde_json::json!({
                    "type": "agent_live_event", "run_id": run.run_id, "agent_id": run.agent_id,
                    "event_kind": "agent_terminated", "termination": run.status,
                    "duration_ms": 1, "reason": run.error_message
                })));
            }
            let message =
                if snapshot.runs.iter().any(|run| {
                    run.status == astra_thin_client::SessionRunLifecycleStatus::Cancelled
                }) {
                    "Parent collected the settled child results, including cancellation."
                } else if single {
                    "Parent acknowledged the child launch."
                } else if state.scenario == MockScenario::FanoutPartialThenComplete {
                    "Parent reconciled 2 completed and 1 failed slot."
                } else {
                    "Parent reconciled one terminal fanout group."
                };
            body.push_str(&text_delta(message));
            body.push_str(&text_done(root, message));
            // This receipt describes the single Server control call emitted
            // above. It does not claim that the fixture tested Run settlement.
            use astra_turn_core::tool_ledger_receipt::{
                EMPTY_TOOL_LEDGER_ROOT, ToolLedgerReceipt, ToolLedgerResultClassCounts,
                roll_tool_ledger_root,
            };
            let receipt = ToolLedgerReceipt::new(
                root,
                1,
                1,
                1,
                0,
                ToolLedgerResultClassCounts {
                    succeeded: 1,
                    ..Default::default()
                },
                1,
                roll_tool_ledger_root(EMPTY_TOOL_LEDGER_ROOT, 1, call, "succeeded"),
                true,
            );
            let identity =
                serde_json::json!({"request_id":root,"request_hash":"mock","round":1,"attempt":0});
            for line in server_terminal_event(root, message, 140, Some(identity))
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
            {
                let mut event: Value = serde_json::from_str(line).expect("fixture event");
                if event["type"] == "turn_complete" {
                    event["tool_calls_count"] = 1.into();
                    event["tools_used"] = serde_json::json!([tool]);
                    event["tool_ledger_receipt"] = serde_json::to_value(&receipt).unwrap();
                }
                body.push_str(&sse_line(&event));
            }
        }
        for event in body
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        {
            let text = match event["type"].as_str() {
                Some("text_delta") => event["delta"]
                    .as_str()
                    .or_else(|| event["content"].as_str()),
                Some("text_done") => event["full_text"].as_str(),
                _ => None,
            };
            if let Some(text) = text {
                let mut recorded = state.emitted_text.lock().expect("fixture transcript");
                if recorded.last().is_none_or(|(_, previous)| previous != text) {
                    recorded.push((root.to_owned(), text.to_owned()));
                }
            }
        }
        Some((Ok::<_, std::io::Error>(body), (state, phase + 1)))
    });
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header(
            astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
            astra_server_types::AGENT_INTERACTION_API_MAJOR,
        )
        .body(axum::body::Body::from_stream(stream))
        .expect("fixture stream")
}

async fn handle_chat_turn(
    State(state): State<ServerState>,
    body: axum::body::Bytes,
) -> Response<axum::body::Body> {
    let turn = state.call_count.fetch_add(1, Ordering::Relaxed) + 1;
    let request_body = serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null);
    if let Ok(mut requests) = state.received_requests.lock() {
        const MAX_RECORDED_REQUESTS: usize = 32;
        if requests.len() == MAX_RECORDED_REQUESTS {
            requests.remove(0);
        }
        requests.push(request_body.clone());
    }

    // Extract agent_id from the Server admission request.
    let agent_id = request_body
        .get("agent_id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| format!("agent-{turn}"));

    if state.scenario == MockScenario::UnboundStream {
        use futures_util::StreamExt;
        let stream = futures_util::stream::once(async {
            Ok::<_, std::io::Error>(text_delta("waiting for identity"))
        })
        .chain(futures_util::stream::pending());
        return Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/event-stream")
            .header(
                astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                astra_server_types::AGENT_INTERACTION_API_MAJOR,
            )
            .body(axum::body::Body::from_stream(stream))
            .expect("fixture stream");
    }

    let action_header = request_body["client_action_id"]
        .as_str()
        .and_then(|id| id.parse().ok());
    let acknowledge = |mut response: Response<axum::body::Body>| {
        if let Some(value) = action_header {
            response
                .headers_mut()
                .insert(astra_server_types::CHAT_ACTION_HEADER, value);
        }
        response
    };
    if matches!(
        state.scenario,
        MockScenario::AgentThenComplete
            | MockScenario::FanoutThenComplete
            | MockScenario::FanoutPartialThenComplete
    ) {
        return acknowledge(server_orchestration_response(state));
    }

    if matches!(
        state.scenario,
        MockScenario::ToolThenComplete
            | MockScenario::WebFetchThenComplete
            | MockScenario::BackgroundThenQuestion
            | MockScenario::ForegroundThenQuestion
    ) {
        return acknowledge(orchestration_response(state, request_body));
    }

    let action_receipt = request_body["client_action_id"].as_str().filter(|_| {
        !matches!(
            state.scenario,
            MockScenario::FailedAction {
                acknowledge: false,
                ..
            } | MockScenario::CompletedAction {
                acknowledge: false,
                ..
            }
        )
    });
    let interrupted_action = match state.scenario {
        MockScenario::CompletedAction { end, .. } if end.disconnects() => Some(end),
        _ => None,
    };
    if state.scenario == MockScenario::AuthRejectedOnceThenComplete && turn == 1 {
        let body = sse_line(&serde_json::json!({
            "type": "error", "message": "bearer rejected", "error_kind": "auth",
            "http_status": 401, "metadata": {"attempt_admission_state":"rejected", "http_status":401}
        }));
        return Response::builder()
            .header("content-type", "text/event-stream")
            .header(
                astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                astra_server_types::AGENT_INTERACTION_API_MAJOR,
            )
            .body(axum::body::Body::from(body))
            .expect("valid HTTP response");
    }
    if state.scenario.disconnected_busy()
        && turn > 1
        && !state.disconnected_run_finished.load(Ordering::Acquire)
    {
        state.busy_rejections.fetch_add(1, Ordering::Release);
        return busy_session_response(matches!(
            state.scenario,
            MockScenario::DisconnectThenHiddenBusy { writer: true }
        ));
    }
    if state.scenario == MockScenario::InterruptedStream
        || (state.scenario.disconnected_busy() && turn == 1)
        || interrupted_action.is_some()
    {
        use futures_util::StreamExt;
        // Exercise a genuine rejected admission with no Run or session_info.
        if state.scenario == MockScenario::InterruptedStream
            && turn == 1
            && request_body["message"] == "wait for the session slot"
        {
            return busy_session_response(false);
        }
        let run = "mock-run-1";
        let body = interrupted_action
            .map_or_else(|| text_delta("partial"), |end| completed_action(run, end));
        let mut prefix = session_info(run);
        if state.scenario == MockScenario::InterruptedStream
            && request_body["message"] == "recover this same run"
        {
            prefix += &sse_line(&serde_json::json!({
                "type":"compaction", "data":{
                    "compaction_id":"00000000-0000-4000-8000-000000000001",
                    "kind":"pre_turn_summary", "tokens_before":8000, "tokens_freed":5000,
                    "max_tokens":10000, "pressure":0.8, "messages_removed":6, "messages_after":4
                }
            }));
        }
        prefix += &body;
        let stream = futures_util::stream::once(async move { Ok::<_, std::io::Error>(prefix) })
            .chain(futures_util::stream::once(async {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                Err::<String, _>(std::io::Error::other("fixture disconnected"))
            }));
        let mut response = Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/event-stream")
            .header(
                astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                astra_server_types::AGENT_INTERACTION_API_MAJOR,
            );
        if let Some(action_id) = action_receipt {
            response = response.header(astra_server_types::CHAT_ACTION_HEADER, action_id);
        }
        return response
            .body(axum::body::Body::from_stream(stream))
            .expect("fixture stream");
    }

    let sse_body = match state.scenario {
        MockScenario::AgentThenComplete
        | MockScenario::FanoutThenComplete
        | MockScenario::FanoutPartialThenComplete => {
            unreachable!("Server agent scenarios own their stream")
        }
        MockScenario::ToolThenComplete
        | MockScenario::WebFetchThenComplete
        | MockScenario::BackgroundThenQuestion
        | MockScenario::ForegroundThenQuestion => {
            unreachable!("tool scenarios use one orchestration stream")
        }
        MockScenario::Slow | MockScenario::SlowWithFirstAnswer(_) => {
            let explain = request_body["explain"].as_bool() == Some(true);
            let body = body_slow(&agent_id, turn, &state, explain).await;
            state
                .completed_slow_runs
                .lock()
                .expect("mock completed runs")
                .push(format!("mock-run-{turn}"));
            body
        }
        MockScenario::InterruptedStream | MockScenario::UnboundStream => {
            unreachable!("stream fixture returned above")
        }
        MockScenario::DisconnectThenBusyThenComplete
        | MockScenario::AuthRejectedOnceThenComplete
        | MockScenario::DisconnectThenHiddenBusy { .. } => body_complete(
            &format!("mock-run-{turn}"),
            "Message received after the session became available.",
            false,
            [],
        ),
        MockScenario::CompletedAction { end, .. } => {
            let run = format!("mock-run-{turn}");
            session_info(&run) + &completed_action(&run, end)
        }
        MockScenario::ChildCompletionBeforeRoot { root_answers } => {
            let run = format!("mock-run-{turn}");
            let mut body = session_info(&run)
                + &sse_line(&serde_json::json!({
                    "type":"text_done", "run_id":"mock-child-run", "model_item_id":"child-answer",
                    "full_text":"The child answer belongs to the child.",
                }));
            let answer = if root_answers {
                RECORDED_ACTION_TEXT
            } else {
                ""
            };
            if root_answers {
                body.push_str(&text_done(&run, answer));
            }
            body + &completed_run_event(&run, None)
                + &turn_complete_event(&run, answer)
                + "data: [DONE]\n\n"
        }
        MockScenario::FailedAction {
            report_output_usage,
            answer,
            ..
        } => {
            let run = format!("mock-run-{turn}");
            session_info(&run)
                + &action_output(&run, answer, report_output_usage)
                + &sse_line(&serde_json::json!({
                    "type":"run_finished","run_id":run,"status":"failed","owner_generation":1,
                    "error_kind":"server_error","error":"provider fixture declined",
                }))
        }
    };
    // Callback authority is the exact request identity this mock emitted,
    // rather than a second scenario-name allowlist that can drift from the
    // scripted SSE protocol. Record it before returning the response so a
    // fast client cannot race the mock's ledger projection.
    record_issued_tool_requests(&state.issued_tool_requests, &sse_body);

    let mut response = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header(
            astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
            astra_server_types::AGENT_INTERACTION_API_MAJOR,
        )
        .header("cache-control", "no-cache");
    if let Some(action_id) = action_receipt {
        response = response.header(astra_server_types::CHAT_ACTION_HEADER, action_id);
    }
    response
        .body(axum::body::Body::from(sse_body))
        .expect("valid HTTP response")
}

fn busy_session_response(writer: bool) -> Response<axum::body::Body> {
    let body = sse_line(&serde_json::json!({
        "type": "error",
        "message": "session already has an active run",
        "http_status": 409,
        "error_code": if writer { "session_execution_busy" } else { "session_execution_slot_occupied" },
        "metadata": if writer { serde_json::json!({"admission_state":"rejected", "execution_blocker":"writer_or_reservation"}) }
                    else { serde_json::json!({"admission_state":"rejected"}) }
    }));
    Response::builder()
        .header("content-type", "text/event-stream")
        .header(
            astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
            astra_server_types::AGENT_INTERACTION_API_MAJOR,
        )
        .body(axum::body::Body::from(body))
        .unwrap()
}

async fn handle_unimplemented_mock_route(method: Method, uri: Uri) -> StatusCode {
    eprintln!("  mock LLM server has no route for {method} {uri}");
    StatusCode::NOT_FOUND
}

fn mock_model_catalog_entry(name: &str) -> Value {
    serde_json::json!({
        "offering_id": format!("offer-{name}"),
        "access_id": "self-hosted",
        "access_kind": "self_hosted",
        "access_label": "Self-hosted",
        "execution_placement": "server",
        "name": name,
        "supports_image_input": name == "mock-model",
        "provider": "mock",
        "description": null,
        "is_active": true,
        "context_window": 200_000,
        "max_completion_tokens": null,
        "architecture": null,
        "thinking_capability": null
    })
}

async fn handle_models(State(state): State<ServerState>) -> Result<axum::Json<Value>, StatusCode> {
    if state.fail_model_catalog.load(Ordering::Acquire) {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let items = mock_model_catalog();
    Ok(axum::Json(serde_json::json!({
        "items": items,
        "next_cursor": null,
        "limit": 50,
        "total": 3,
        "catalog_revision": "sha256:mock-catalog"
    })))
}

fn mock_model_catalog() -> Vec<Value> {
    ["gpt-5", "test-model", "mock-model"]
        .into_iter()
        .map(mock_model_catalog_entry)
        .collect()
}

async fn handle_model_access() -> axum::Json<Value> {
    let offerings = mock_model_catalog();
    axum::Json(serde_json::json!({
        "accesses": [{
            "id": "self-hosted",
            "kind": "self_hosted",
            "label": "Self-hosted",
            "execution_placement": "server",
            "status": "ready",
            "reason": null,
            "usable": true,
            "retry_after_seconds": null,
            "available_model_count": offerings.len(),
            "actions": []
        }],
        "default_offering_id": "offer-gpt-5",
        "next_cursor": null,
        "limit": 50,
        "total": 3,
        "catalog_revision": "sha256:mock-catalog",
        "observed_at": "2026-07-20T00:00:00Z",
        "offerings": offerings
    }))
}

async fn handle_model_admission(
    axum::Json(request): axum::Json<astra_server_types::ModelAdmissionRequestV1>,
) -> Result<axum::Json<Value>, (StatusCode, String)> {
    let catalog = mock_model_catalog();
    let mut slots = Vec::with_capacity(request.slots.len());
    for requested in request.slots {
        let model = catalog
            .iter()
            .find(|model| match &requested.selector {
                astra_turn_types::ModelSelector::OfferingId { offering_id } => {
                    model["offering_id"].as_str() == Some(offering_id.as_str())
                }
                astra_turn_types::ModelSelector::ConfiguredName { model_name, .. } => model["name"]
                    .as_str()
                    .is_some_and(|name| name.eq_ignore_ascii_case(model_name)),
            })
            .ok_or_else(|| (StatusCode::BAD_REQUEST, "mock Offering unavailable".into()))?;
        slots.push(serde_json::json!({
            "offering_id": model["offering_id"],
            "model_name": model["name"],
            "context_window": model["context_window"],
            "max_output_tokens": requested.max_output_tokens,
            "reasoning": requested.inherited_reasoning.as_ref()
                .filter(|inherited| model["offering_id"].as_str() == Some(inherited.offering_id.as_str()))
                .map(|inherited| &inherited.reasoning).unwrap_or(&requested.reasoning),
        }));
    }
    Ok(axum::Json(serde_json::json!({"slots": slots})))
}

async fn handle_create_session() -> axum::Json<Value> {
    axum::Json(serde_json::json!({ "session_id": "mock-session" }))
}

async fn handle_tool_result(
    State(state): State<ServerState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<axum::Json<Value>, (StatusCode, axum::Json<Value>)> {
    let record =
        serde_json::from_slice::<astra_thin_client::ToolResultRequest>(&body).map_err(|error| {
            (
                StatusCode::BAD_REQUEST,
                axum::Json(serde_json::json!({
                    "accepted": false,
                    "error": format!("invalid tool result envelope: {error}"),
                })),
            )
        })?;

    let has_valid_identity = state
        .issued_tool_requests
        .lock()
        .map(|issued| {
            issued
                .iter()
                .any(|identity| identity.matches_result(&record))
        })
        .unwrap_or(false)
        && !record.edge_agent_id.trim().is_empty()
        && astra_thin_client::tool_result_status_is_error(&record.status).is_some()
        && record.result_hash
            == astra_thin_client::ToolResultRequest::compute_result_hash(
                astra_thin_client::ToolResultHashParts {
                    session_id: &record.session_id,
                    run_id: &record.run_id,
                    turn_chain_id: &record.turn_chain_id,
                    request_id: &record.request_id,
                    edge_agent_id: &record.edge_agent_id,
                    status: &record.status,
                    output: &record.output,
                    duration_ms: record.duration_ms,
                    tool_result_fields: record.tool_result_fields.as_ref(),
                },
            );
    let header_edge_id = headers
        .get(astra_thin_client::ASTRA_EDGE_ID_HEADER)
        .and_then(|value| value.to_str().ok());
    if !has_valid_identity || header_edge_id != Some(record.edge_agent_id.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({
                "accepted": false,
                "error": "tool result identity, status, hash, or edge header is invalid",
            })),
        ));
    }

    if let Ok(mut records) = state.tool_results.lock() {
        const MAX_RECORDED_TOOL_RESULTS: usize = 64;
        let value = serde_json::to_value(&record).expect("tool result request serializes");
        if let Some(previous) = records.iter().find(|previous| {
            previous["request_id"] == value["request_id"] && previous["run_id"] == value["run_id"]
        }) {
            if previous != &value {
                return Err((
                    StatusCode::CONFLICT,
                    axum::Json(
                        serde_json::json!({"accepted": false, "error": "conflicting callback retry"}),
                    ),
                ));
            }
            state.tool_result_retries.fetch_add(1, Ordering::Relaxed);
        } else {
            if records.len() == MAX_RECORDED_TOOL_RESULTS {
                records.remove(0);
            }
            records.push(value);
            if state.lose_next_tool_ack.swap(false, Ordering::AcqRel) {
                return Err((
                    StatusCode::BAD_GATEWAY,
                    axum::Json(serde_json::json!({
                        "error": "callback response lost after the receipt was recorded"
                    })),
                ));
            }
        }
    }
    state.callback_ready.notify_waiters();
    Ok(axum::Json(serde_json::json!({"accepted": true})))
}

// Fixed Server facts for the orchestration journeys. These are protocol
// fixtures, not a second child executor or an implementation of Run settlement.
fn orchestration_snapshot(
    state: &ServerState,
) -> Result<astra_thin_client::SessionRunTreeSnapshot, StatusCode> {
    use astra_thin_client::{
        SESSION_RUN_TREE_SCHEMA_VERSION, SessionRunAction, SessionRunLifecycleStatus as Status,
        SessionRunNode, SessionRunRuntimeFacts, SessionRunTreeSnapshot,
    };
    if state.scenario.disconnected_busy() {
        let finished = state.disconnected_run_finished.load(Ordering::Acquire);
        let omit = !finished
            && state
                .omit_disconnected_run_once
                .swap(false, Ordering::AcqRel);
        let mut snapshot = SessionRunTreeSnapshot {
            schema_version: SESSION_RUN_TREE_SCHEMA_VERSION,
            session_id: "mock-session".into(),
            snapshot_revision: format!("disconnected:{finished}"),
            observed_at: "2026-10-04T00:00:01Z".into(),
            node_limit: 200,
            truncated: false,
            run_execution_active: Some(!finished),
            runs: vec![SessionRunNode {
                run_id: "mock-run-1".into(),
                parent_run_id: None,
                root_run_id: Some("mock-run-1".into()),
                depth: 0,
                agent_id: Some("root".into()),
                agent_name: None,
                status: if finished {
                    Status::Completed
                } else {
                    Status::Running
                },
                waiting_for: None,
                error_code: None,
                error_message: None,
                run_event_high_watermark: 1,
                total_tool_calls: 0,
                runtime: SessionRunRuntimeFacts::default(),
                available_actions: if finished {
                    vec![]
                } else {
                    vec![SessionRunAction::Cancel]
                },
                created_at: "2026-10-04T00:00:00Z".into(),
                updated_at: "2026-10-04T00:00:01Z".into(),
            }],
        };
        if omit {
            snapshot.snapshot_revision = "disconnected:partial".into();
            snapshot.truncated = true;
            snapshot.run_execution_active = None;
            snapshot.runs.clear();
        }
        if let MockScenario::DisconnectThenHiddenBusy { writer } = state.scenario {
            snapshot.truncated = !writer;
            snapshot.run_execution_active = if writer { Some(false) } else { None };
            snapshot.runs.clear();
        }
        return Ok(snapshot);
    }
    let (root, count) = match state.scenario {
        MockScenario::AgentThenComplete => ("mock-run-agent-root", 1),
        MockScenario::FanoutThenComplete | MockScenario::FanoutPartialThenComplete => {
            ("mock-run-fanout-root", 3)
        }
        _ => return Err(StatusCode::NOT_FOUND),
    };
    let admitted = !state
        .received_requests
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .is_empty();
    let completed = state.completed_fanout_children.load(Ordering::Acquire);
    let cancelled = state
        .cancellation_requests
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut runs = Vec::new();
    if admitted {
        for index in 0..count {
            let run_id = if count == 1 {
                "mock-run-agent-child".to_owned()
            } else {
                format!("mock-run-fanout-child-{index}")
            };
            let status = if cancelled.contains(&run_id) {
                Status::Cancelled
            } else if completed & (1 << index) == 0 {
                Status::Running
            } else if state.scenario == MockScenario::FanoutPartialThenComplete && index == 1 {
                Status::Failed
            } else {
                Status::Completed
            };
            runs.push(SessionRunNode {
                run_id,
                parent_run_id: Some(root.into()),
                root_run_id: Some(root.into()),
                depth: 1,
                agent_id: Some(format!("mock-review-{}", index + 1)),
                agent_name: Some(if count == 1 {
                    "Mock child review".into()
                } else {
                    format!("Mock review {}", index + 1)
                }),
                status,
                waiting_for: None,
                error_code: (status == Status::Failed).then(|| "mock_review_failed".into()),
                error_message: (status == Status::Failed)
                    .then(|| "fanout_child_2_failed_with_distinct_cause".into()),
                run_event_high_watermark: if status.is_terminal() { 2 } else { 1 },
                total_tool_calls: 0,
                runtime: SessionRunRuntimeFacts {
                    background: Some(true),
                    ..Default::default()
                },
                available_actions: if status.is_terminal() {
                    vec![]
                } else {
                    vec![SessionRunAction::Cancel]
                },
                created_at: "2026-10-04T00:00:00Z".into(),
                updated_at: "2026-10-04T00:00:01Z".into(),
            });
        }
    }
    Ok(SessionRunTreeSnapshot {
        schema_version: SESSION_RUN_TREE_SCHEMA_VERSION,
        session_id: "mock-session".into(),
        snapshot_revision: format!("mock:{admitted}:{completed}:{}", cancelled.join(",")),
        observed_at: "2026-10-04T00:00:01Z".into(),
        node_limit: 200,
        truncated: false,
        run_execution_active: Some(runs.iter().any(|run| !run.status.is_terminal())),
        runs,
    })
}

async fn handle_run_tree(
    State(state): State<ServerState>,
    axum::extract::Path(session_id): axum::extract::Path<String>,
) -> Result<axum::Json<astra_thin_client::SessionRunTreeSnapshot>, StatusCode> {
    if session_id != "mock-session" {
        return Err(StatusCode::NOT_FOUND);
    }
    state.run_tree_reads.fetch_add(1, Ordering::AcqRel);
    orchestration_snapshot(&state).map(axum::Json)
}

async fn handle_cancel_run(
    State(state): State<ServerState>,
    axum::extract::Path(run_id): axum::extract::Path<String>,
) -> Result<axum::Json<Value>, StatusCode> {
    if matches!(
        state.scenario,
        MockScenario::Slow | MockScenario::SlowWithFirstAnswer(_)
    ) && state
        .completed_slow_runs
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .contains(&run_id)
    {
        // Slow holds the HTTP response until the completed turn is released;
        // a later cancellation observes that already-settled exact run.
        state
            .cancellation_requests
            .lock()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .push(run_id.clone());
        return Ok(axum::Json(serde_json::json!({
            "run_id": run_id, "status": "completed", "execution_settled": true
        })));
    }
    // A pending local tool approval can interrupt the fixture's root stream.
    if matches!(
        state.scenario,
        MockScenario::ToolThenComplete
            | MockScenario::WebFetchThenComplete
            | MockScenario::BackgroundThenQuestion
            | MockScenario::ForegroundThenQuestion
    ) && run_id == "mock-run-tool"
        || (state.scenario == MockScenario::InterruptedStream && run_id == "mock-run-1")
    {
        state
            .cancellation_requests
            .lock()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .push(run_id.clone());
        return Ok(axum::Json(serde_json::json!({
            "run_id": run_id, "status": "cancelled", "execution_settled": true
        })));
    }
    let snapshot = orchestration_snapshot(&state)?;
    let run = snapshot
        .runs
        .iter()
        .find(|run| run.run_id == run_id)
        .ok_or(StatusCode::NOT_FOUND)?;
    if run.status != astra_thin_client::SessionRunLifecycleStatus::Cancelled {
        if !run
            .available_actions
            .contains(&astra_thin_client::SessionRunAction::Cancel)
        {
            return Err(StatusCode::CONFLICT);
        }
        state
            .cancellation_requests
            .lock()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .push(run_id.clone());
    }
    Ok(axum::Json(
        serde_json::json!({"run_id": run_id, "status": "cancelled", "execution_settled": true}),
    ))
}

/// Project the fixture's issued request and accepted callback through the
/// actual transcript API. This is wire-fixture evidence, not a persistence test.
async fn handle_transcript(
    State(state): State<ServerState>,
    axum::extract::Path(session_id): axum::extract::Path<String>,
    axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::Json<Value>, StatusCode> {
    if session_id == "mock-session" && query.contains_key("run_id") && !query.contains_key("scope")
    {
        let snapshot = orchestration_snapshot(&state)?;
        let run = snapshot
            .runs
            .iter()
            .find(|run| query.get("run_id") == Some(&run.run_id))
            .ok_or(StatusCode::NOT_FOUND)?;
        let content = if state.scenario == MockScenario::AgentThenComplete {
            "child_evidence_visible: delegated review evidence recorded.".into()
        } else {
            format!(
                "fanout_child_{}_evidence_visible",
                snapshot
                    .runs
                    .iter()
                    .position(|node| node.run_id == run.run_id)
                    .unwrap()
                    + 1
            )
        };
        return Ok(axum::Json(
            serde_json::json!({"session_id": session_id, "items": [{
            "session_id": session_id, "item_seq": 1, "run_id": run.run_id,
            "role": "assistant", "content": content, "tool_calls": [], "tool_result": null,
            "created_at": "2026-10-04T00:00:01Z"
        }], "has_more": false, "next_before_seq": null}),
        ));
    }
    if session_id != "mock-session"
        || query.get("scope").map(String::as_str) != Some("root_conversation")
    {
        return Err(StatusCode::NOT_FOUND);
    }
    let root_run = match state.scenario {
        MockScenario::ToolThenComplete
        | MockScenario::WebFetchThenComplete
        | MockScenario::BackgroundThenQuestion
        | MockScenario::ForegroundThenQuestion => "mock-run-tool",
        MockScenario::AgentThenComplete => "mock-run-agent-root",
        MockScenario::FanoutThenComplete | MockScenario::FanoutPartialThenComplete => {
            "mock-run-fanout-root"
        }
        _ => return Err(StatusCode::NOT_FOUND),
    };
    let requests = state
        .received_requests
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let issued = state
        .issued_tool_requests
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let callbacks = state
        .tool_results
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut items = Vec::new();
    let mut push = |role: &str, content: String, calls: Value, result: Value| {
        items.push(serde_json::json!({
            "session_id": session_id, "item_seq": items.len() + 1, "run_id": root_run,
            "role": role, "content": content, "tool_calls": calls, "tool_result": result,
            "created_at": "2026-10-03T00:00:00Z"
        }));
    };
    if let Some(request) = requests.first() {
        push(
            "user",
            request
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            serde_json::json!([]),
            Value::Null,
        );
    }
    for request in issued.iter().filter(|request| request.run_id == root_run) {
        let Some(callback) = callbacks.iter().find(|callback| {
            callback["request_id"].as_str() == Some(request.request_id.as_str())
                && callback["run_id"].as_str() == Some(request.run_id.as_str())
        }) else {
            continue;
        };
        push(
            "assistant",
            String::new(),
            serde_json::json!([{
                "tool_use_id": request.request_id, "name": request.tool, "arguments": request.args.to_string()
            }]),
            Value::Null,
        );
        push(
            "tool",
            callback["output"].as_str().unwrap_or_default().to_owned(),
            serde_json::json!([]),
            serde_json::json!({
                "tool_use_id": request.request_id, "name": request.tool,
                "status": callback["status"], "duration_ms": callback["duration_ms"]
            }),
        );
    }
    for (run_id, text) in state
        .emitted_text
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .iter()
    {
        if run_id == root_run {
            push(
                "assistant",
                text.clone(),
                serde_json::json!([]),
                Value::Null,
            );
        }
    }
    Ok(axum::Json(
        serde_json::json!({"session_id": session_id, "items": items, "has_more": false, "next_before_seq": null}),
    ))
}

// ─── Public API ───────────────────────────────────────────────────────────────

/// A running mock LLM server. Drop to shut down.
pub struct MockLlmServer {
    pub base_url: String,
    received_requests: Arc<Mutex<Vec<Value>>>,
    tool_results: Arc<Mutex<Vec<Value>>>,
    lose_next_tool_ack: Arc<AtomicBool>,
    tool_result_retries: Arc<AtomicU32>,
    completed_fanout_children: Arc<AtomicU8>,
    disconnected_run_finished: Arc<AtomicBool>,
    busy_rejections: Arc<AtomicU32>,
    omit_disconnected_run_once: Arc<AtomicBool>,
    run_tree_reads: Arc<AtomicU32>,
    cancellation_requests: Arc<Mutex<Vec<String>>>,
    held_response_release: Option<Arc<tokio::sync::Notify>>,
    held_binding_release: Option<Arc<tokio::sync::Notify>>,
    live_events: tokio::sync::mpsc::UnboundedSender<Value>,
    fail_model_catalog: Arc<AtomicBool>,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

impl MockLlmServer {
    /// Start the mock server on a random free port. Returns immediately.
    pub async fn start(scenario: MockScenario) -> Result<Self, String> {
        Self::start_inner(scenario, false, false, Router::new()).await
    }

    /// Add boundary-specific protocol fixtures alongside the scripted chat.
    pub async fn start_with_routes(scenario: MockScenario, routes: Router) -> Result<Self, String> {
        Self::start_inner(scenario, false, false, routes).await
    }

    /// Hold a Server orchestration stream until the test releases its terminal
    /// facts. Partial fanout results are published explicitly by the test.
    pub async fn start_with_held_orchestration(scenario: MockScenario) -> Result<Self, String> {
        Self::start_with_held_orchestration_and_routes(scenario, false, Router::new()).await
    }

    /// Add protocol routes while retaining deterministic orchestration timing.
    pub async fn start_with_held_orchestration_and_routes(
        scenario: MockScenario,
        hold_binding: bool,
        routes: Router,
    ) -> Result<Self, String> {
        if !matches!(
            scenario,
            MockScenario::AgentThenComplete
                | MockScenario::FanoutThenComplete
                | MockScenario::FanoutPartialThenComplete
                | MockScenario::BackgroundThenQuestion
        ) {
            return Err(
                "held orchestration requires an agent, fanout or background task scenario"
                    .to_string(),
            );
        }
        Self::start_inner(scenario, true, hold_binding, routes).await
    }

    /// Start the slow-response fixture at an explicit provider boundary.
    /// The test releases the response only after it has observed the UI state
    /// under test, so cancellation coverage cannot race a fixed sleep.
    pub async fn start_with_held_slow_response(read_routes: Router) -> Result<Self, String> {
        Self::start_inner(MockScenario::Slow, true, false, read_routes).await
    }

    /// Hold responses and use the given text for the first answer.
    pub async fn start_with_held_slow_answer(
        read_routes: Router,
        first_answer: &'static str,
    ) -> Result<Self, String> {
        Self::start_inner(
            MockScenario::SlowWithFirstAnswer(first_answer),
            true,
            false,
            read_routes,
        )
        .await
    }

    async fn start_inner(
        scenario: MockScenario,
        hold_response: bool,
        hold_binding: bool,
        read_routes: Router,
    ) -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| format!("mock server bind failed: {e}"))?;
        let addr: SocketAddr = listener.local_addr().expect("listener has local_addr");
        let base_url = format!("http://127.0.0.1:{}", addr.port());

        let received_requests = Arc::new(Mutex::new(Vec::new()));
        let issued_tool_requests = Arc::new(Mutex::new(Vec::new()));
        let tool_results = Arc::new(Mutex::new(Vec::new()));
        let lose_next_tool_ack = Arc::new(AtomicBool::new(false));
        let tool_result_retries = Arc::new(AtomicU32::new(0));
        let completed_fanout_children = Arc::new(AtomicU8::new(0));
        let disconnected_run_finished = Arc::new(AtomicBool::new(false));
        let busy_rejections = Arc::new(AtomicU32::new(0));
        let omit_disconnected_run_once = Arc::new(AtomicBool::new(false));
        let run_tree_reads = Arc::new(AtomicU32::new(0));
        let cancellation_requests = Arc::new(Mutex::new(Vec::new()));
        let held_response_release = hold_response.then(|| Arc::new(tokio::sync::Notify::new()));
        let held_binding_release = hold_binding.then(|| Arc::new(tokio::sync::Notify::new()));
        let fail_model_catalog = Arc::new(AtomicBool::new(false));
        let (live_events_tx, live_events_rx) = tokio::sync::mpsc::unbounded_channel();
        let state = ServerState {
            scenario,
            call_count: Arc::new(AtomicU32::new(0)),
            received_requests: received_requests.clone(),
            issued_tool_requests,
            tool_results: tool_results.clone(),
            lose_next_tool_ack: lose_next_tool_ack.clone(),
            tool_result_retries: tool_result_retries.clone(),
            completed_fanout_children: completed_fanout_children.clone(),
            disconnected_run_finished: disconnected_run_finished.clone(),
            busy_rejections: busy_rejections.clone(),
            omit_disconnected_run_once: omit_disconnected_run_once.clone(),
            run_tree_reads: run_tree_reads.clone(),
            cancellation_requests: cancellation_requests.clone(),
            completed_slow_runs: Arc::new(Mutex::new(Vec::new())),
            callback_ready: Arc::new(tokio::sync::Notify::new()),
            emitted_text: Arc::new(Mutex::new(Vec::new())),
            held_response_release: held_response_release.clone(),
            held_binding_release: held_binding_release.clone(),
            live_events: Arc::new(tokio::sync::Mutex::new(live_events_rx)),
            fail_model_catalog: fail_model_catalog.clone(),
        };

        let app = Router::new()
            .route("/chat/stream", post(handle_chat_turn))
            .route("/tools/result", post(handle_tool_result))
            .route("/sessions", post(handle_create_session))
            .route("/sessions/{session_id}/transcript", get(handle_transcript))
            .route("/sessions/{session_id}/runs", get(handle_run_tree))
            .route("/chat/runs/{run_id}", delete(handle_cancel_run))
            .route("/runtime/capabilities",get(||async{axum::Json(serde_json::json!({"external_invocation":["model_only_v1","scoped_tools_v1"]}))}))
            .route("/models", get(handle_models))
            .route("/model-access", get(handle_model_access))
            .route("/model-access/admit", post(handle_model_admission))
            .fallback(handle_unimplemented_mock_route)
            .with_state(state)
            .merge(read_routes);

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();

        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = rx.await;
                })
                .await
                .ok();
        });

        // Yield to let the server task start accepting connections
        tokio::task::yield_now().await;

        eprintln!(
            "  🧪 Mock LLM server: {} (scenario: {})",
            base_url,
            scenario.description()
        );

        Ok(Self {
            base_url,
            received_requests,
            tool_results,
            lose_next_tool_ack,
            tool_result_retries,
            completed_fanout_children,
            disconnected_run_finished,
            busy_rejections,
            omit_disconnected_run_once,
            run_tree_reads,
            cancellation_requests,
            held_response_release,
            held_binding_release,
            live_events: live_events_tx,
            fail_model_catalog,
            _shutdown: tx,
        })
    }

    /// Return the bounded request history observed by this mock server.
    pub fn received_requests(&self) -> Vec<Value> {
        self.received_requests
            .lock()
            .map(|requests| requests.clone())
            .unwrap_or_default()
    }

    /// Settle the detached Run observed by the busy-follow-up fixture.
    pub fn finish_disconnected_run(&self) {
        self.disconnected_run_finished
            .store(true, Ordering::Release);
    }

    /// Confirmed pre-admission busy responses from this fixture.
    pub fn busy_rejection_count(&self) -> u32 {
        self.busy_rejections.load(Ordering::Acquire)
    }

    /// Return a partial Run tree once, without changing Server admission.
    pub fn omit_disconnected_run_from_next_snapshot(&self) {
        self.omit_disconnected_run_once
            .store(true, Ordering::Release);
    }

    /// Number of Run-tree requests observed by the mock Server.
    pub fn run_tree_read_count(&self) -> u32 {
        self.run_tree_reads.load(Ordering::Acquire)
    }

    /// Publish the fixture's first two slot results at an explicit test boundary.
    pub fn publish_partial_fanout_results(&self) {
        self.completed_fanout_children
            .store(0b011, Ordering::Release);
    }

    /// Return the bounded callback bodies accepted by the mock server.
    /// Server-owned turns deliver tool outcomes through `/tools/result`, not
    /// through client-supplied conversation history.
    pub fn lose_next_tool_result_ack(&self) {
        self.lose_next_tool_ack.store(true, Ordering::Release);
    }

    pub fn tool_result_retries(&self) -> u32 {
        self.tool_result_retries.load(Ordering::Acquire)
    }

    pub fn tool_results(&self) -> Vec<Value> {
        self.tool_results
            .lock()
            .map(|records| records.clone())
            .unwrap_or_default()
    }

    pub fn cancellation_requests(&self) -> Vec<String> {
        self.cancellation_requests
            .lock()
            .expect("fixture cancellation records")
            .clone()
    }

    /// Inject a live control event without releasing the held response.
    pub fn send_held_stream_event(&self, event: Value) {
        self.live_events
            .send(event)
            .expect("mock stream remains active");
    }

    pub fn release_held_response(&self) {
        self.held_response_release
            .as_ref()
            .expect("mock server was not started with a held response")
            .notify_one();
    }

    pub fn fail_model_catalog(&self) {
        self.fail_model_catalog.store(true, Ordering::Release);
    }

    pub fn release_held_binding(&self) {
        self.held_binding_release
            .as_ref()
            .expect("mock server was not started with a held binding")
            .notify_one();
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::{
        IssuedToolRequestIdentity, MockScenario, issued_tool_requests_from_sse,
        tool_request_for_run,
    };
    use serde_json::Value;

    fn wire_events(body: &str) -> Vec<Value> {
        let mut framer = astra_turn_core::chat_turn_sse_dispatch::ChatTurnSseFramer::new();
        let blocks = framer.push_bytes(body.as_bytes()).unwrap();
        assert!(framer.take_trailing_dispatch_blob().unwrap().is_empty());
        blocks
            .into_iter()
            .map(|block| {
                serde_json::from_str(block.strip_prefix("data: ").unwrap().trim()).unwrap()
            })
            .collect()
    }

    #[tokio::test]
    async fn server_agent_queries_preserve_identity_and_cancel_only_selected_run() {
        use astra_thin_client::{
            SessionRunLifecycleStatus, SessionTranscriptReadScope, ThinClient,
        };
        let server = super::MockLlmServer::start_with_held_orchestration(
            MockScenario::FanoutPartialThenComplete,
        )
        .await
        .unwrap();
        let client = ThinClient::new(&server.base_url, None).unwrap();
        assert!(
            client
                .get_session_run_tree(Some("fixture"), "another-session", 200)
                .await
                .is_err()
        );
        assert!(
            client
                .get_session_run_tree(Some("fixture"), "mock-session", 200)
                .await
                .unwrap()
                .runs
                .is_empty()
        );
        assert!(
            client
                .cancel_run(Some("fixture"), "mock-run-fanout-child-2")
                .await
                .is_err()
        );
        let stream = astra_core::net::client_builder_for_target(&server.base_url)
            .build()
            .unwrap()
            .post(format!("{}/chat/stream", server.base_url))
            .json(&serde_json::json!({"agent_id": "astra-cli", "message": "launch the review"}))
            .send()
            .await
            .unwrap();
        let before = client
            .get_session_run_tree(Some("fixture"), "mock-session", 200)
            .await
            .unwrap();
        assert_eq!(before.runs.len(), 3);
        let selected = &before.runs[2].run_id;
        let page = client
            .get_session_transcript(
                Some("fixture"),
                "mock-session",
                SessionTranscriptReadScope::Run(selected),
                None,
                200,
            )
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].run_id.as_deref(), Some(selected.as_str()));
        assert!(
            page.items[0]
                .content
                .contains("fanout_child_3_evidence_visible")
        );
        for (session, run) in [
            ("wrong-session", selected.as_str()),
            ("mock-session", "wrong-run"),
        ] {
            assert!(
                client
                    .get_session_transcript(
                        Some("fixture"),
                        session,
                        SessionTranscriptReadScope::Run(run),
                        None,
                        200
                    )
                    .await
                    .is_err()
            );
        }
        assert!(
            client
                .cancel_run(Some("fixture"), "wrong-run")
                .await
                .is_err()
        );
        let receipt = client.cancel_run(Some("fixture"), selected).await.unwrap();
        assert_eq!(receipt["execution_settled"], true);
        client.cancel_run(Some("fixture"), selected).await.unwrap();
        let after = client
            .get_session_run_tree(Some("fixture"), "mock-session", 200)
            .await
            .unwrap();
        assert_ne!(before.snapshot_revision, after.snapshot_revision);
        assert_eq!(&before.runs[..2], &after.runs[..2]);
        assert_eq!(after.runs[2].status, SessionRunLifecycleStatus::Cancelled);
        assert!(after.runs[2].available_actions.is_empty());
        assert!(after.runs[2].run_event_high_watermark > before.runs[2].run_event_high_watermark);
        assert_eq!(
            server.cancellation_requests(),
            std::slice::from_ref(selected)
        );
        let retained = client
            .get_session_transcript(
                Some("fixture"),
                "mock-session",
                SessionTranscriptReadScope::Run(selected),
                None,
                200,
            )
            .await
            .unwrap();
        assert_eq!(retained.items[0].content, page.items[0].content);
        let failed_run = &before.runs[1].run_id;
        let read_failed = || {
            client.get_session_transcript(
                Some("fixture"),
                "mock-session",
                SessionTranscriptReadScope::Run(failed_run),
                None,
                200,
            )
        };
        let before_failure = read_failed().await.unwrap();
        server
            .completed_fanout_children
            .store(1 << 1, std::sync::atomic::Ordering::Release);
        let after_failure = read_failed().await.unwrap();
        assert_eq!(
            serde_json::to_value(before_failure).unwrap(),
            serde_json::to_value(after_failure).unwrap()
        );
        let failed = client
            .get_session_run_tree(Some("fixture"), "mock-session", 200)
            .await
            .unwrap();
        assert_eq!(failed.runs[1].status, SessionRunLifecycleStatus::Failed);
        assert_eq!(
            failed.runs[1].error_message.as_deref(),
            Some("fanout_child_2_failed_with_distinct_cause")
        );
        assert!(
            client
                .cancel_run(Some("fixture"), failed_run)
                .await
                .is_err()
        );
        drop(stream);
    }

    #[tokio::test]
    async fn server_orchestration_uses_one_stream_without_edge_callbacks() {
        for scenario in [
            MockScenario::AgentThenComplete,
            MockScenario::FanoutThenComplete,
            MockScenario::FanoutPartialThenComplete,
        ] {
            let server =
                super::MockLlmServer::start_inner(scenario, true, false, axum::Router::new())
                    .await
                    .unwrap();
            let mut response = astra_core::net::client_builder_for_target(&server.base_url)
                .build()
                .unwrap()
                .post(format!("{}/chat/stream", server.base_url))
                .json(&serde_json::json!({"agent_id":"astra-cli", "message":"review"}))
                .send()
                .await
                .unwrap();
            let mut wire = String::new();
            while !wire.contains("tool_call_end") {
                wire.push_str(
                    std::str::from_utf8(&response.chunk().await.unwrap().expect("launch receipt"))
                        .unwrap(),
                );
            }
            assert!(!wire.contains("tool_request"));
            assert!(!wire.contains("turn_complete"));
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(30), response.chunk())
                    .await
                    .is_err()
            );
            let api = astra_thin_client::ThinClient::new(&server.base_url, None).unwrap();
            let root = api
                .get_session_transcript(
                    Some("fixture"),
                    "mock-session",
                    astra_thin_client::SessionTranscriptReadScope::RootConversation,
                    None,
                    200,
                )
                .await
                .unwrap();
            let root_id = if scenario == MockScenario::AgentThenComplete {
                "mock-run-agent-root"
            } else {
                "mock-run-fanout-root"
            };
            assert_eq!(
                root.items.len(),
                2,
                "the active root has committed user input and launch acknowledgement"
            );
            assert!(
                root.items
                    .iter()
                    .all(|item| item.run_id.as_deref() == Some(root_id))
            );
            assert!(root.items[1].content.contains(
                if scenario == MockScenario::AgentThenComplete {
                    "Parent acknowledged"
                } else {
                    "Three mock reviews"
                }
            ));
            let before = api
                .get_session_run_tree(Some("fixture"), "mock-session", 200)
                .await
                .unwrap();
            let selected = before.runs.last().unwrap().run_id.clone();
            api.cancel_run(Some("fixture"), &selected).await.unwrap();
            server.release_held_response();
            while let Some(chunk) = response.chunk().await.unwrap() {
                wire.push_str(std::str::from_utf8(&chunk).unwrap());
            }
            let events = wire_events(&wire);
            let terminal: Vec<_> = events
                .iter()
                .filter(|event| event["type"] == "turn_complete")
                .collect();
            assert_eq!(terminal.len(), 1);
            assert_eq!(terminal[0]["tool_calls_count"], 1);
            assert!(
                events
                    .iter()
                    .any(|event| event["type"] == "agent_live_event"
                        && event["run_id"] == selected
                        && event["termination"] == "cancelled")
            );
            assert!(!events.iter().any(|event| event["run_id"] == selected && event["termination"] == "completed"));
            assert_eq!(server.received_requests().len(), 1);
            assert!(server.tool_results().is_empty());
            assert!(super::issued_tool_requests_from_sse(&wire).is_empty());
        }
    }

    #[tokio::test]
    async fn orchestration_stream_waits_for_exact_callbacks_and_closes_real_counts() {
        for scenario in [
            MockScenario::ToolThenComplete,
            MockScenario::WebFetchThenComplete,
        ] {
            let server = super::MockLlmServer::start(scenario).await.unwrap();
            let client = astra_core::net::client_builder_for_target(&server.base_url)
                .build()
                .unwrap();
            let mut response = client
                .post(format!("{}/chat/stream", server.base_url))
                .json(&serde_json::json!({"agent_id": "astra-cli", "message": "launch the review"}))
                .send()
                .await
                .unwrap();
            let expected = 1;
            let mut full = String::new();
            for _ in 0..expected {
                let mut stage = String::new();
                while super::issued_tool_requests_from_sse(&stage).is_empty() {
                    let chunk = response
                        .chunk()
                        .await
                        .unwrap()
                        .expect("tool request before EOF");
                    stage.push_str(std::str::from_utf8(&chunk).unwrap());
                }
                let identity = super::issued_tool_requests_from_sse(&stage).remove(0);
                if scenario == MockScenario::WebFetchThenComplete {
                    assert_eq!(identity.tool, "web_fetch");
                    assert_eq!(identity.args, serde_json::json!({"url": "not-a-url"}));
                }
                assert!(!stage.contains("turn_complete"));
                assert!(
                    tokio::time::timeout(std::time::Duration::from_millis(30), response.chunk())
                        .await
                        .is_err()
                );
                let make_result = |request_id: String| {
                    astra_thin_client::ToolResultRequest::new_with_hash(
                        astra_thin_client::ToolResultRequestParts {
                            session_id: identity.session_id.clone(),
                            run_id: identity.run_id.clone(),
                            turn_chain_id: identity.turn_chain_id.clone(),
                            request_id,
                            edge_agent_id: "edge-fixture".to_owned(),
                            status: if scenario == MockScenario::WebFetchThenComplete {
                                "failed"
                            } else {
                                "completed"
                            }
                            .to_owned(),
                            output: "accepted launch receipt".to_owned(),
                            duration_ms: 1,
                            tool_result_fields: None,
                        },
                    )
                };
                let rejected = client
                    .post(format!("{}/tools/result", server.base_url))
                    .header(astra_thin_client::ASTRA_EDGE_ID_HEADER, "edge-fixture")
                    .json(&make_result("unissued".to_owned()))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(rejected.status(), reqwest::StatusCode::BAD_REQUEST);
                assert!(
                    tokio::time::timeout(std::time::Duration::from_millis(30), response.chunk())
                        .await
                        .is_err()
                );
                for _ in 0..2 {
                    let accepted = client
                        .post(format!("{}/tools/result", server.base_url))
                        .header(astra_thin_client::ASTRA_EDGE_ID_HEADER, "edge-fixture")
                        .json(&make_result(identity.request_id.clone()))
                        .send()
                        .await
                        .unwrap();
                    assert!(accepted.status().is_success());
                }
                full.push_str(&stage);
            }
            while let Some(chunk) = response.chunk().await.unwrap() {
                full.push_str(std::str::from_utf8(&chunk).unwrap());
            }
            let events = wire_events(&full);
            let mut accum = astra_turn_core::chat_turn_sse_dispatch::ChatTurnSseAccum::default();
            for event in &events {
                astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
                    &super::sse_line(event),
                    &mut accum,
                    &mut Vec::new(),
                );
            }
            assert!(accum.usage_is_run_total);
            assert_eq!(accum.qualified_usage.unwrap().input_tokens(), Some(350));
            assert_eq!(accum.current_request_input_tokens, Some(200));
            assert_eq!(accum.current_request_usage.unwrap().output_tokens, 50);
            let terminals: Vec<_> = events
                .iter()
                .filter(|event| event["type"] == "turn_complete")
                .collect();
            assert_eq!(terminals.len(), 1);
            let terminal = terminals[0];
            assert_eq!(terminal["tool_calls_count"], expected);
            assert_eq!(terminal["llm_rounds"], expected + 1);
            let receipt: astra_turn_core::tool_ledger_receipt::ToolLedgerReceipt =
                serde_json::from_value(terminal["tool_ledger_receipt"].clone()).unwrap();
            assert!(receipt.is_complete());
            assert_eq!(receipt.attempted, expected);
            if scenario == MockScenario::WebFetchThenComplete {
                assert_eq!(receipt.result_classes.failed, expected);
                assert_eq!(receipt.result_classes.succeeded, 0);
                assert_eq!(terminal["tools_used"], serde_json::json!(["web_fetch"]));
            } else {
                assert_eq!(receipt.result_classes.succeeded, expected);
                assert_eq!(receipt.result_classes.failed, 0);
            }
            assert_eq!(server.received_requests().len(), 1);
            if scenario == MockScenario::ToolThenComplete {
                let page: astra_thin_client::SessionTranscriptPage = client
                    .get(format!(
                        "{}/sessions/mock-session/transcript?scope=root_conversation&limit=200",
                        server.base_url
                    ))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                assert_eq!(page.items.len(), 4);
                let call = &page.items[1].tool_calls[0];
                let result = page.items[2].tool_result.as_ref().unwrap();
                assert_eq!(call.tool_use_id, result.tool_use_id);
                assert_eq!(call.name, "write_file");
                assert_eq!(result.status.as_deref(), Some("completed"));
                assert_eq!(page.items[2].content, "accepted launch receipt");
                assert!(page.items[3].content.contains("wrote the requested file"));
            }
        }
    }

    #[tokio::test]
    async fn failed_callback_keeps_usage_and_tool_evidence_without_success_text() {
        let server = super::MockLlmServer::start(MockScenario::ToolThenComplete)
            .await
            .unwrap();
        let client = astra_core::net::client_builder_for_target(&server.base_url)
            .build()
            .unwrap();
        let mut response = client
            .post(format!("{}/chat/stream", server.base_url))
            .json(&serde_json::json!({"agent_id": "astra-cli", "message": "write the file"}))
            .send()
            .await
            .unwrap();
        let mut observed = String::new();
        while super::issued_tool_requests_from_sse(&observed).is_empty() {
            observed
                .push_str(std::str::from_utf8(&response.chunk().await.unwrap().unwrap()).unwrap());
        }
        let request = super::issued_tool_requests_from_sse(&observed).remove(0);
        let result = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: request.session_id,
                run_id: request.run_id,
                turn_chain_id: request.turn_chain_id,
                request_id: request.request_id,
                edge_agent_id: "edge-fixture".into(),
                status: "failed".into(),
                output: "publication rejected".into(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        assert!(
            client
                .post(format!("{}/tools/result", server.base_url))
                .header(astra_thin_client::ASTRA_EDGE_ID_HEADER, "edge-fixture")
                .json(&result)
                .send()
                .await
                .unwrap()
                .status()
                .is_success()
        );
        while let Some(chunk) = response.chunk().await.unwrap() {
            observed.push_str(std::str::from_utf8(&chunk).unwrap());
        }
        assert!(observed.contains("tool callback failed or timed out"));
        assert!(!observed.contains("turn_complete"));
        let mut accum = astra_turn_core::chat_turn_sse_dispatch::ChatTurnSseAccum::default();
        for event in wire_events(&observed) {
            astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
                &format!("data: {event}\n\n"),
                &mut accum,
                &mut Vec::new(),
            );
        }
        assert_eq!(accum.qualified_usage.unwrap().input_tokens(), Some(150));
        let page: astra_thin_client::SessionTranscriptPage = client
            .get(format!(
                "{}/sessions/mock-session/transcript?scope=root_conversation&limit=200",
                server.base_url
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(page.items.len(), 3);
        assert_eq!(
            page.items[2]
                .tool_result
                .as_ref()
                .unwrap()
                .status
                .as_deref(),
            Some("failed")
        );
        assert_eq!(page.items[2].content, "publication rejected");
        assert!(
            !page
                .items
                .iter()
                .any(|item| item.content.contains("wrote the requested file"))
        );
    }

    #[test]
    fn callback_identity_is_derived_from_the_exact_issued_tool_request() {
        let body = tool_request_for_run(
            "request-dynamic",
            "write_file",
            serde_json::json!({"path": "out.txt", "content": "ok"}),
            "run-dynamic",
            "turn-chain-dynamic",
        );
        let issued = issued_tool_requests_from_sse(&body);
        assert_eq!(
            issued,
            vec![IssuedToolRequestIdentity {
                session_id: "mock-session".to_string(),
                run_id: "run-dynamic".to_string(),
                turn_chain_id: "turn-chain-dynamic".to_string(),
                request_id: "request-dynamic".to_string(),
                tool: "write_file".to_owned(),
                args: serde_json::json!({"path": "out.txt", "content": "ok"}),
            }]
        );

        let result = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "mock-session".to_string(),
                run_id: "run-dynamic".to_string(),
                turn_chain_id: "turn-chain-dynamic".to_string(),
                request_id: "request-dynamic".to_string(),
                edge_agent_id: "edge-1".to_string(),
                status: "completed".to_string(),
                output: "done".to_string(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        assert!(issued[0].matches_result(&result));

        let foreign_result = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "mock-session".to_string(),
                run_id: "run-dynamic".to_string(),
                turn_chain_id: "turn-chain-dynamic".to_string(),
                request_id: "request-never-issued".to_string(),
                edge_agent_id: "edge-1".to_string(),
                status: "completed".to_string(),
                output: "done".to_string(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        assert!(!issued[0].matches_result(&foreign_result));
    }
}
