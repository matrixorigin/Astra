use super::*;
use crate::cli::turn::turn_entry::TurnContext;
use serde_json::json;
use std::time::Instant;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

#[test]
fn replayed_memory_completion_shows_only_the_receipt() {
    let events = recovered_tool_completion_events(
        &json!({
            "type":"tool_call_end","call_id":"save","tool":"memory",
            "arguments":{"action":"remember","content":"private"},
            "result":json!({"status":"completed","memory_id":"p1","content":"private"}).to_string(),
            "success":true
        }),
        Some("bound"),
    );
    assert!(matches!(events.as_slice(),
        [StreamEvent::ToolCompleted { run_id: Some(run), description, output: None, output_summary: None, .. }]
        if run == "bound" && description == "Saved memory · /memory"
    ));
}

#[test]
fn replayed_agent_completion_reconciles_the_task_cell() {
    let event = json!({
        "type":"tool_call_end",
        "call_id":"agent-call",
        "tool":"agent",
        "arguments":{"action":"spawn","name":"worker"},
        "result":"{\"agent_id\":\"child\"}",
        "success":true,
        "duration_ms":12
    });
    let events = super::recovered_tool_completion_events(&event, None);

    assert!(matches!(
        events.first(),
        Some(StreamEvent::AgentControlCompleted {
            action,
            tool_use_id,
            agent_id: Some(agent_id),
            ..
        }) if action == "spawn" && tool_use_id == "agent-call" && agent_id == "child"
    ));
    assert!(matches!(
        events.get(1),
        Some(StreamEvent::ToolCompleted { tool_use_id, .. }) if tool_use_id == "agent-call"
    ));
}

#[test]
fn each_distinct_rejected_bearer_can_be_refreshed_once() {
    let mut rejected = None;
    check_http_status(401, "first", &mut rejected).unwrap();
    assert_eq!(rejected.as_deref(), Some("first"));
    check_http_status(401, "rotated", &mut rejected).unwrap();
    assert_eq!(rejected.as_deref(), Some("rotated"));
    assert!(check_http_status(401, "rotated", &mut rejected).is_err());
}

async fn observe(
    api: &ThinClient,
    session_id: &str,
    run_id: &str,
    auth: &AdmittedAuth,
) -> Result<RecoveredRun, String> {
    let mut projection = ReconnectProjection {
        stop_hint: stop_interaction_hint(api, None, session_id),
        ..Default::default()
    };
    super::observe(api, session_id, run_id, auth, &mut projection).await
}

#[tokio::test]
async fn coalesced_interaction_checks_only_follow_up_on_uncovered_hints() {
    use std::sync::Arc;
    // Same snapshots, with either a durable cursor or a live child request ID.
    let a = json!({"type":"approval_required","request_id":"a"});
    let b = json!({"type":"approval_required","request_id":"b"});
    let batch = json!({"type":"approval_batch_required","requests":[a, b]});
    let waiting = json!({"type":"run_waiting","waiting_for":"tool_approval"});
    for (run, first, next, initial, later, follow_up) in [
        ("root", Some(0), Some(2), &a, &b, true),
        ("root", Some(0), Some(1), &a, &b, false),
        ("child", None, None, &a, &b, true),
        ("child", None, None, &a, &a, false),
        ("child", None, None, &a, &batch, true),
        ("child", None, None, &batch, &batch, false),
        ("child", None, None, &batch, &b, false),
        ("child", None, None, &waiting, &waiting, false),
        ("child", None, None, &waiting, &b, true),
    ] {
        let server = MockServer::start().await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let signal = entered.clone();
        Mock::given(method("GET"))
            .and(path(format!("/chat/runs/{run}")))
            .respond_with(move |_: &wiremock::Request| {
                signal.notify_one();
                ResponseTemplate::new(200).set_body_json(json!({
                    "session_id":"session","run_id":run,"status":"waiting",
                    "waiting_for":"tool_approval","events_count":2
                }))
            })
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/chat/runs/{run}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "session_id":"session","run_id":run,"status":"waiting",
                "waiting_for":"user_input","events_count":3
            })))
            .expect(u64::from(follow_up))
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let auth = AdmittedAuth::new("test", None);
        let mut checks = InteractionChecks::new(&api, &auth, "session", "root");
        checks.token = "test".into();
        checks.observe_interaction(run, Some("session"), first, initial);
        tokio::time::timeout(
            Duration::from_secs(5),
            checks.during(entered.notified(), "stop"),
        )
        .await
        .unwrap()
        .unwrap();
        checks.observe_interaction(run, Some("session"), next, later);
        if run == "child" {
            checks.observe_interaction(run, Some("session"), next, initial);
            checks.observe_interaction(run, Some("session"), next, later);
        }
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            checks.during(std::future::pending::<()>(), "stop"),
        )
        .await
        .expect("the newest prompt should be checked");
        let expected = if follow_up {
            "your answer"
        } else {
            "your approval"
        };
        let task = if run == "root" {
            "The original task"
        } else {
            "A child task"
        };
        assert_eq!(
            result.unwrap_err(),
            format!("{task} is waiting for {expected}. stop")
        );
    }
}

fn interaction_tree() -> SessionRunTreeSnapshot {
    let node = |id: &str, parent: Option<&str>, depth: u32| {
        json!({
            "run_id":id, "root_run_id":"root", "parent_run_id":parent, "depth":depth,
            "status":"running", "run_event_high_watermark":8, "total_tool_calls":0,
            "available_actions":[], "created_at":"", "updated_at":""
        })
    };
    serde_json::from_value(json!({
        "schema_version":astra_thin_client::SESSION_RUN_TREE_SCHEMA_VERSION,
        "session_id":"session","snapshot_revision":"rev","observed_at":"2026-12-12T00:00:00Z",
        "node_limit":200,"truncated":false,
        "runs":[node("root",None,0),node("parent",Some("root"),1),node("child",Some("parent"),2)]
    }))
    .unwrap()
}

fn check_child<'a>(api: &'a ThinClient, auth: &'a AdmittedAuth) -> InteractionChecks<'a> {
    let mut checks = InteractionChecks::new(api, auth, "session", "root");
    checks.observe_interaction(
        "child",
        Some("session"),
        None,
        &json!({"type":"approval_required","request_id":"a"}),
    );
    checks
}

#[test]
fn child_waits_follow_journal_order_when_a_disconnect_hides_the_resume() {
    use SessionRunLifecycleStatus::{Paused, Running, Waiting};

    let api = ThinClient::new("http://127.0.0.1:1", None).unwrap();
    let auth = AdmittedAuth::new("test", None);
    let mut tree = interaction_tree();
    let started = Instant::now();
    for (status, reason, index, expected) in [
        (Running, None, 4, None),
        (Running, None, 8, None),
        (Paused, Some("user_resume"), 4, None),
        (Waiting, Some("edge_executor"), 4, None),
        (
            Running,
            None,
            9,
            Some("A child task is waiting for your approval."),
        ),
    ] {
        // The root journal cannot replay the child's resume. Either read
        // can supply the progress fact at index 8.
        let mut checks = check_child(&api, &auth);
        let progress = json!({"status":status,"waiting_for":reason,"events_count":9});
        assert_eq!(checks.apply_read(0, Ok(Some(progress))).unwrap(), None);
        tree.runs[2].status = Waiting;
        tree.runs[2].waiting_for = Some("tool_approval".into());
        tree.runs[2].run_event_high_watermark = index;
        assert_eq!(
            checks.waits.waiting_task(&tree, "root", started).as_deref(),
            expected
        );

        let mut checks = check_child(&api, &auth);
        tree.runs[2].status = status;
        tree.runs[2].waiting_for = reason.map(str::to_owned);
        tree.runs[2].run_event_high_watermark = 8;
        assert_eq!(checks.waits.waiting_task(&tree, "root", started), None);
        // Evict stale siblings while this child's GET is in flight.
        for i in 0..super::super::SESSION_RUN_NODE_LIMIT {
            checks.observe_interaction(
                &format!("sibling-{i}"),
                None,
                None,
                &json!({"type":"run_resumed"}),
            );
        }
        let wait = json!({"status":"waiting","waiting_for":"tool_approval","events_count":index+1});
        assert_eq!(
            checks.apply_read(0, Ok(Some(wait))).unwrap().as_deref(),
            expected
        );
    }
}

#[tokio::test]
async fn terminal_root_keeps_the_reply_ahead_of_a_delayed_child_wait() {
    let api = ThinClient::new("http://127.0.0.1:1", None).unwrap();
    let auth = AdmittedAuth::new("test", None);
    for from_tree in [true, false] {
        let mut checks = check_child(&api, &auth);
        let wait = json!({"status":"waiting","waiting_for":"tool_approval","events_count":5});
        checks.pending[0].read = futures_util::future::ready(Ok(Some(wait))).boxed().fuse();
        if from_tree {
            // Even a tree that omitted the child settles the root's status.
            let mut tree = interaction_tree();
            tree.truncated = true;
            tree.runs.truncate(1);
            tree.runs[0].status = SessionRunLifecycleStatus::Completed;
            assert_eq!(
                checks.waits.waiting_task(&tree, "root", Instant::now()),
                None
            );
        } else {
            checks.observe_interaction(
                "root",
                Some("session"),
                Some(0),
                &json!({"type":"approval_required"}),
            );
            let done = json!({"status":"completed","events_count":3});
            assert_eq!(checks.apply_read(1, Ok(Some(done))).unwrap(), None);
        }
        let reply = checks
            .during(
                async {
                    tokio::task::yield_now().await;
                    "root reply"
                },
                "stop",
            )
            .await;
        assert_eq!(reply, Ok("root reply"));
    }
}

#[test]
fn parent_pause_does_not_resolve_a_child_approval() {
    let api = ThinClient::new("http://127.0.0.1:1", None).unwrap();
    let auth = AdmittedAuth::new("test", None);
    let mut checks = check_child(&api, &auth);
    let mut tree = interaction_tree();
    tree.runs[1].status = SessionRunLifecycleStatus::Paused;
    tree.runs[1].waiting_for = Some("user_resume".into());
    tree.runs[2].status = SessionRunLifecycleStatus::Paused;
    tree.runs[2].waiting_for = Some("ancestor_paused".into());
    assert_eq!(
        checks.waits.waiting_task(&tree, "root", Instant::now()),
        None
    );

    // Resuming the parent leaves the child's own journal unchanged.
    tree.runs[1].status = SessionRunLifecycleStatus::Running;
    tree.runs[1].waiting_for = None;
    tree.runs[1].run_event_high_watermark += 1;
    tree.runs[2].status = SessionRunLifecycleStatus::Waiting;
    tree.runs[2].waiting_for = Some("tool_approval".into());
    let expected = Some("A child task is waiting for your approval.");
    assert_eq!(
        checks
            .waits
            .waiting_task(&tree, "root", Instant::now())
            .as_deref(),
        expected
    );
    let wait = json!({"status":"waiting","waiting_for":"tool_approval","events_count":9});
    assert_eq!(
        checks.apply_read(0, Ok(Some(wait))).unwrap().as_deref(),
        expected
    );
}

#[tokio::test]
async fn transient_status_failure_keeps_the_prompt_across_a_cursor_advance() {
    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"session","run_id":"root"});
    let request = json!({"type":"approval_required","run_id":"root","index":0});
    for (cursor, body, attachments) in [
        ("0", format!("data: {binding}\n\ndata: {request}\n\n"), 1),
        ("1", format!("data: {binding}\n\n"), 2),
    ] {
        Mock::given(method("GET"))
            .and(path("/chat/runs/root/stream"))
            .and(wiremock::matchers::query_param("last_index", cursor))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
            .expect(attachments)
            .mount(&server)
            .await;
    }
    for response in [
        ResponseTemplate::new(503),
        ResponseTemplate::new(200).set_body_raw(r#"{"status":"wait"#, "application/json"),
        ResponseTemplate::new(200).set_body_json(json!({
            "session_id":"session","run_id":"root","status":"waiting","waiting_for":"tool_approval","events_count":1
        })),
    ] {
        Mock::given(method("GET"))
            .and(path("/chat/runs/root"))
            .respond_with(response)
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
    }
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        observe(&api, "session", "root", &AdmittedAuth::new("test", None)),
    )
    .await
    .expect("the cursor already passed the approval");
    assert!(matches!(result, Err(reason) if reason.contains("your approval")));
}

#[tokio::test]
async fn rejects_observation_bound_to_a_different_session() {
    let server = MockServer::start().await;
    let unrelated = json!({"type":"session_info","session_id":"other","run_id":"one"});
    Mock::given(method("GET"))
        .and(path("/chat/runs/one/stream"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(format!("data: {unrelated}\n\n"), "text/event-stream"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let result = observe(&api, "original", "one", &AdmittedAuth::new("test", None)).await;
    assert!(matches!(result, Err(reason) if reason.contains("different task")));
}

#[tokio::test]
async fn authorization_rejection_stops_observation_without_resubmission() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/chat/runs/one/stream"))
        .respond_with(ResponseTemplate::new(403))
        .expect(1)
        .mount(&server)
        .await;
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let result = observe(&api, "original", "one", &AdmittedAuth::new("test", None)).await;
    assert!(matches!(result, Err(reason) if reason.contains("403")));
}

#[tokio::test]
async fn reattach_checks_the_live_interaction_before_returning_control() {
    let cases: &[(&[&str], &str, &str)] = &[
        (&["approval_required"], "tool_approval", "your approval"),
        (&["run_waiting"], "tool_approval", "your approval"),
        // One resolution need not release the Run's current wait.
        (
            &["approval_batch_required", "approval_resolved"],
            "tool_approval",
            "your approval",
        ),
        (&["user_prompt_required"], "user_input", "your answer"),
        (
            &["provider_interaction_required"],
            "provider_interaction",
            "your response",
        ),
        // One status read covers both the old approval and the new prompt.
        (
            &[
                "approval_required",
                "approval_resolved",
                "user_prompt_required",
            ],
            "user_input",
            "your answer",
        ),
    ];
    for &(events, waiting, message) in cases {
        let server = MockServer::start().await;
        let binding = json!({"type":"session_info","session_id":"session","run_id":"one"});
        let mut body = format!("data: {binding}\n\n");
        for (index, &kind) in events.iter().enumerate() {
            let mut frame = json!({"type":kind,"run_id":"one","index":index});
            if kind == "run_waiting" {
                frame["waiting_for"] = json!(waiting);
            }
            body.push_str(&format!("data: {frame}\n\n"));
        }
        Mock::given(method("GET"))
            .and(path("/chat/runs/one/stream"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET")).and(path("/chat/runs/one"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "session_id":"session","run_id":"one","status":"waiting","waiting_for":waiting,"events_count":events.len()
            }))).expect(1).mount(&server).await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            observe(&api, "session", "one", &AdmittedAuth::new("test", None)),
        )
        .await
        .expect("the current wait must not be skipped by replay");
        assert!(
            matches!(result, Err(reason) if reason.contains(message) && reason.contains("session cancel session") && reason.contains("--resume session"))
        );
        assert!(
            server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .all(|r| r.method.as_str() == "GET")
        );
    }
}

#[tokio::test]
async fn resume_rechecks_a_newer_prompt_or_a_different_batch_member() {
    for (run, pending_index, resumed_index) in [("child", None, None), ("root", Some(4), Some(2))] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/chat/runs/{run}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "run_id":run, "session_id":"session", "status":"waiting",
                "waiting_for":"user_input", "events_count":5,
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let auth = AdmittedAuth::new("test", None);
        let mut checks = InteractionChecks::new(&api, &auth, "session", "root");
        checks.token = "test".into();
        let hint = if run == "root" {
            json!({"type":"user_prompt_required","request_id":"b"})
        } else {
            json!({"type":"approval_batch_required","requests":[{"request_id":"a"},{"request_id":"b"}]})
        };
        checks.observe_interaction(run, Some("session"), pending_index, &hint);
        checks.pending[0].read = futures_util::future::ready(Ok(Some(json!({
            "run_id":run, "session_id":"session", "status":"waiting",
            "waiting_for":"tool_approval", "events_count":2,
        }))))
        .boxed()
        .fuse();
        checks.observe_interaction(
            run,
            Some("session"),
            resumed_index,
            &json!({"type":"run_resumed","request_id":"a"}),
        );
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            checks.during(std::future::pending::<()>(), "stop"),
        )
        .await
        .expect("the remaining request should be checked");
        assert!(
            result
                .unwrap_err()
                .ends_with("waiting for your answer. stop")
        );
    }
}

#[tokio::test]
async fn a_resumed_wait_cannot_interrupt_the_next_attachment() {
    let binding = json!({"type":"session_info","session_id":"session","run_id":"root"});
    for id in ["root", "child"] {
        let server = MockServer::start().await;
        let mut first = format!("data: {binding}\n\n");
        for (i, kind) in ["approval_required", "approval_resolved", "run_resumed"]
            .iter()
            .enumerate()
        {
            let mut event = json!({"type":kind,"run_id":id,"request_id":"old"});
            if id == "root" {
                event["index"] = json!(i);
            }
            first.push_str(&format!("data: {event}\n\n"));
        }
        // EOF puts a gap between the resume and the answer. A stale check
        // left alive here can win during backoff even with biased selection.
        let next = if id == "root" { 3 } else { 0 };
        let text = json!({"type":"text_done","run_id":"root","index":next,"full_text":"Finished"});
        let terminal = json!({"type":"run_finished","run_id":"root","index":next+1,
            "status":"completed","owner_generation":1});
        for body in [
            first,
            format!("data: {binding}\n\ndata: {text}\n\ndata: {terminal}\n\n"),
        ] {
            Mock::given(method("GET"))
                .and(path("/chat/runs/root/stream"))
                .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("GET"))
            .and(path(format!("/chat/runs/{id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "session_id":"session","run_id":id,"status":"waiting",
                "waiting_for":"tool_approval","events_count":1
            })))
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let run = tokio::time::timeout(
            Duration::from_secs(5),
            observe(&api, "session", "root", &AdmittedAuth::new("test", None)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(run.answer.as_deref(), Some("Finished"));
    }
}

#[tokio::test]
async fn overlapping_child_hints_can_each_be_confirmed_without_a_tree() {
    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"session","run_id":"root"});
    let first =
        json!({"type":"approval_required","session_id":"child-a-session","run_id":"child-a"});
    let second =
        json!({"type":"approval_required","session_id":"child-b-session","run_id":"child-b"});
    Mock::given(method("GET"))
        .and(path("/chat/runs/root/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {binding}\n\ndata: {first}\n\ndata: {second}\n\n"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/chat/runs/child-a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "session_id":"child-a-session","run_id":"child-a","status":"completed"
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/chat/runs/child-b"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "session_id":"child-b-session","run_id":"child-b","status":"waiting","waiting_for":"tool_approval"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let auth = AdmittedAuth::new("test", None);
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        observe(&api, "session", "root", &auth),
    )
    .await
    .expect("the second child must still be checked");
    assert!(
        matches!(result, Err(reason) if reason.contains("child task is waiting for your approval")
        && reason.contains("session cancel session"))
    );
}

#[tokio::test]
async fn failed_or_pending_status_read_cannot_block_root_recovery() {
    let binding = json!({"type":"session_info","session_id":"session","run_id":"root"});
    let done = json!({"type":"run_finished","index":0,"run_id":"root","status":"completed","owner_generation":1});
    for (id, delay) in [
        ("root", Duration::ZERO),
        ("root", Duration::from_secs(30)),
        ("child", Duration::ZERO),
        ("child", Duration::from_secs(30)),
    ] {
        let request = json!({"type":"approval_required","run_id":id});
        let server = MockServer::start().await;
        // Closing the first attachment gives the lookup a chance to start
        // during backoff. The next attachment must not wait for that lookup.
        for event in [&request, &done] {
            Mock::given(method("GET"))
                .and(path("/chat/runs/root/stream"))
                .respond_with(ResponseTemplate::new(200).set_body_raw(
                    format!("data: {binding}\n\ndata: {event}\n\n"),
                    "text/event-stream",
                ))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("GET"))
            .and(path(format!("/chat/runs/{id}")))
            .respond_with(ResponseTemplate::new(503).set_delay(delay))
            .expect(1)
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let run = tokio::time::timeout(
            Duration::from_secs(5),
            observe(&api, "session", "root", &AdmittedAuth::new("test", None)),
        )
        .await
        .expect("status read blocked the root")
        .unwrap();
        assert_eq!(run.terminal.status, DurableRunTerminalStatus::Completed);
    }
}

#[tokio::test]
async fn reattach_waits_for_pending_tool_result_without_running_it() {
    use wiremock::matchers::query_param;

    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"session","run_id":"root"});
    let request = json!({"type":"tool_request","run_id":"root","index":0,
        "request_id":"read","tool":"read_file"});
    let result = json!({"type":"tool_call_end","index":1,"call_id":"read",
        "tool":"read_file","arguments":"{}","result":"done","success":true,"duration_ms":17});
    let terminal = json!({"type":"run_finished","run_id":"root","index":2,
        "status":"completed","owner_generation":1});
    for (cursor, body) in [
        (
            "0",
            format!("data: {binding}\n\ndata: {request}\n\ndata: [DONE]\n\n"),
        ),
        (
            "1",
            format!("data: {binding}\n\ndata: {result}\n\ndata: {terminal}\n\ndata: [DONE]\n\n"),
        ),
    ] {
        Mock::given(method("GET"))
            .and(path("/chat/runs/root/stream"))
            .and(query_param("last_index", cursor))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
            .expect(2)
            .mount(&server)
            .await;
    }

    let api = ThinClient::new(&server.uri(), None).unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let mut projection = ReconnectProjection {
        stop_hint: super::stop_interaction_hint(&api, None, "session"),
        tx: Some(&tx),
        ..Default::default()
    };
    // When completion wins a Stop race, recovery may reopen from zero.
    for _ in 0..2 {
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            super::observe(
                &api,
                "session",
                "root",
                &AdmittedAuth::new("test", None),
                &mut projection,
            ),
        )
        .await
        .expect("the observer should reattach after EOF")
        .expect("the existing run should settle after its tool result is replayed");
        assert_eq!(outcome.terminal.status, DurableRunTerminalStatus::Completed);
    }
    assert!(matches!(
        rx.try_recv(),
        Ok(StreamEvent::ToolCompleted { tool_use_id, status, output, .. })
            if tool_use_id == "read" && status == "completed" && output.as_deref() == Some("done")
    ));
    assert!(
        rx.try_recv().is_err(),
        "reopening duplicated a tool card or notice"
    );

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests.iter().all(|request| {
        request.method.as_str() == "GET" && request.url.path() == "/chat/runs/root/stream"
    }));
}

#[tokio::test]
async fn quiet_replay_without_a_tool_card_keeps_following_and_restores_the_work_board() {
    use crate::cli::mock_llm::{MockLlmServer, MockScenario};
    use crate::tui::{TuiAppEvent, create_channels, create_controlled_per_turn_bridge};
    use axum::response::sse::{Event, Sse};
    use std::convert::Infallible;

    let routes = axum::Router::new().route(
        "/chat/runs/root/stream",
        axum::routing::get(|uri: axum::http::Uri| async move {
            let mut frames = vec![json!({"type":"session_info","session_id":"session","run_id":"root"})];
            match uri.query() {
                Some("last_index=0") => frames.extend([
                    json!({"type":"tool_request","index":0,"run_id":"root","request_id":"old","tool":"read_file"}),
                    json!({"type":"warning","run_id":"root","code":"hook_configuration","message":"Earlier warning."}),
                ]),
                Some("last_index=1") => {
                    // Work updates on the root stream need not carry run_id.
                    frames.push(json!({"type":"work_task_board_update","session_id":"session","index":1,
                        "task_board_update":{"schema_version":1,"work_id":"work-1","branch_id":"branch",
                            "kind":"snapshot","graph_revision":2,"tasks":[]}}));
                    frames.push(json!({"type":"run_finished","index":2,"run_id":"root","status":"completed","owner_generation":1}));
                }
                other => panic!("unexpected cursor: {other:?}"),
            }
            Sse::new(futures_util::stream::iter(frames.into_iter().map(|frame| {
                Ok::<_, Infallible>(Event::default().data(frame.to_string()))
            })).chain(futures_util::stream::pending()))
        }),
    );
    let server = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let api = ThinClient::new(&server.base_url, None).unwrap();
    let (ui, mut events) = create_channels();
    let (tx, _bridge) = create_controlled_per_turn_bridge(ui);
    let mut projection = ReconnectProjection {
        tx: Some(&tx),
        ..Default::default()
    };
    let auth = AdmittedAuth::new("test", None);
    let mut observation = std::pin::pin!(super::observe(
        &api,
        "session",
        "root",
        &auth,
        &mut projection
    ));
    tokio::select! {
        _ = &mut observation => panic!("a historical request is not a terminal"),
        event = tokio::time::timeout(Duration::from_secs(5), events.recv()) => {
            assert!(matches!(event, Ok(Some(TuiAppEvent::SystemWarning(text))) if text == "Earlier warning."));
        }
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(46)).await;
    tokio::time::resume();
    let run = tokio::time::timeout(Duration::from_secs(5), observation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.terminal.status, DurableRunTerminalStatus::Completed);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), events.recv()).await,
        Ok(Some(TuiAppEvent::WorkTaskBoardUpdate(update))) if update["work_id"] == "work-1" && update["graph_revision"] == 2
    ));
}

#[tokio::test]
async fn a_live_child_approval_uses_the_root_session_stop_action() {
    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"parent-session","run_id":"parent"});
    let gate = json!({"type":"approval_required","run_id":"child","session_id":"child-session","request_id":"ap-1"});
    let old_child_terminal =
        json!({"type":"run_finished","run_id":"other-child","index":500,"status":"failed"});
    Mock::given(method("GET"))
        .and(path("/chat/runs/parent/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {binding}\n\ndata: {old_child_terminal}\n\ndata: {gate}\n\n"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/chat/runs/child"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "session_id":"child-session","run_id":"child","status":"waiting","waiting_for":"tool_approval"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let result = observe(
        &api,
        "parent-session",
        "parent",
        &AdmittedAuth::new("test", None),
    )
    .await;
    assert!(
        matches!(result, Err(reason) if reason.contains("child task is waiting for your approval")
        && reason.contains("session cancel parent-session") && reason.contains("--resume parent-session"))
    );
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.method.as_str() == "GET")
    );
}

fn explain_publication(run_id: &str) -> ArtifactPublicationV1 {
    ArtifactPublicationV1 {
        schema_version: 1,
        run_id: run_id.into(),
        turn_id: "turn-1".into(),
        execution_owner_generation: 1,
        artifact_type: "explain_analyze_snapshot".into(),
        recorded: true,
        result: ArtifactPublicationResult::Published {
            handle: format!("artifact://session/explain-analyze/{}", "a".repeat(64)),
        },
    }
}

#[tokio::test(start_paused = true)]
async fn replayed_compaction_does_not_abort_recovery_when_the_tui_is_full() {
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    tx.try_send(StreamEvent::StatusLine("occupied".into()))
        .unwrap();
    let mut projection = ReconnectProjection {
        tx: Some(&tx),
        ..Default::default()
    };
    projection.accum.run_id = Some("root".into());
    let notice = json!({
        "type":"compaction", "index":0, "kind":"pre_turn_summary",
        "tokens_before":8000, "tokens_freed":5000, "max_tokens":10000,
        "pressure":0.8, "messages_removed":6, "messages_after":4
    });
    projection.apply_read_only(&notice, true).await.unwrap();
    assert!(matches!(rx.try_recv(), Ok(StreamEvent::StatusLine(_))));
    projection
        .send(StreamEvent::StatusLine("recovered".into()))
        .await
        .unwrap();
    assert!(matches!(rx.try_recv(), Ok(StreamEvent::StatusLine(s)) if s == "recovered"));
}

#[test]
fn replayed_savings_never_rewrite_an_unrelated_request_or_create_a_trace() {
    let mut state = SessionState::default();
    state.set_session_id("session");
    let mut observations =
        astra_runtime::observability::ObservabilitySession::new_simple("session");
    let mut trace = astra_turn_core::context_assembly_trace::ContextAssemblyTrace {
        session_id: "session".into(),
        turn_id: "turn-1".into(),
        ..Default::default()
    };
    observations.record_context_trace(trace.clone());
    let observations = std::sync::Arc::new(std::sync::RwLock::new(observations));
    state.observability_session = Some(observations.clone());

    record_replayed_compression(&state, None);
    trace.timestamp += Duration::from_secs(1);
    let mut pending = (1, trace.to_json_value());
    record_replayed_compression(&state, Some(&mut pending));
    assert_eq!(pending.1["token_budget"]["compression_triggered"], true);
    let observations = observations.read().unwrap();
    assert_eq!(observations.compressed_turns, [1]);
    assert_eq!(observations.context_traces.len(), 1);
    assert!(
        !observations.context_traces[0]
            .token_budget
            .compression_triggered
    );
}

fn replayed_summary(run_id: &str, index: u32) -> serde_json::Value {
    json!({
        "type":"compaction", "index":index, "run_id":run_id, "kind":"pre_turn_summary",
        "tokens_before":8000, "tokens_freed":5000, "tokens_after":3000,
        "max_tokens":10000, "pressure":0.8, "messages_removed":6, "messages_after":4
    })
}

#[tokio::test]
async fn server_compaction_replay_delivers_only_the_indexed_root_notice_once() {
    let server = MockServer::start().await;
    let notice = replayed_summary("root", 0);
    let mut child = notice.clone();
    child["run_id"] = json!("child");
    child["index"] = json!(42);
    let mut late = notice.clone();
    late["index"] = json!(2);
    let wire: String = [
        json!({"type":"session_info", "session_id":"session", "run_id":"root"}),
        child,
        notice.clone(),
        notice,
        json!({"type":"run_finished", "run_id":"root", "index":1, "status":"completed", "owner_generation":1}),
        late,
        explain_publication("root").to_wire(),
    ].iter().map(|event| format!("data: {event}\n\n")).collect();
    Mock::given(method("GET"))
        .and(path("/chat/runs/root/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(wire, "text/event-stream"))
        .expect(1)
        .mount(&server)
        .await;
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let (tx, mut rx) = crate::cli::chat_stream::stream_event_channel();
    let mut projection = ReconnectProjection {
        tx: Some(&tx),
        explain_requested: true,
        ..Default::default()
    };
    let recovered = super::observe(
        &api,
        "session",
        "root",
        &AdmittedAuth::new("test", None),
        &mut projection,
    )
    .await
    .unwrap();
    assert_eq!(
        recovered.terminal.status,
        DurableRunTerminalStatus::Completed
    );
    let StreamEvent::Compaction(event) = rx.try_recv().expect("missing replayed root notice")
    else {
        panic!("expected a compaction notice");
    };
    assert_eq!(
        event.kind,
        astra_turn_core::compaction_types::CompactionKind::PreTurnSummary
    );
    assert_eq!(event.tokens_after, 3000);
    assert_eq!(
        projection.accum.projected_compactions.take_tokens_freed(),
        5000
    );
    assert!(
        rx.try_recv().is_err(),
        "duplicate, child or post-terminal notice"
    );
}

#[tokio::test]
async fn readonly_events_and_explain_publication_survive_root_settlement() {
    use wiremock::matchers::query_param;
    let server = MockServer::start().await;
    let bind = json!({"type":"session_info","session_id":"session","run_id":"root"});
    let warning = json!({"type":"warning","code":"hook_configuration","index":0,"message":"The configured hook is unavailable."});
    let applied = json!({"type":"user_intent_applied","index":1,"run_id":"root","intent_id":"first","delivery":"guide_current_run","status":"applied","event_index":1,"content":"Use the first approach"});
    let interrupted = json!({"type":"error","code":"stream_observation_interrupted","error_kind":"stream_transport","run_id":"root"});
    let child = json!({"type":"user_intent_applied","index":300,"run_id":"child","intent_id":"wrong","delivery":"guide_current_run","status":"applied","event_index":300,"content":"Wrong run"});
    let returned = json!({"type":"user_intent_returned","index":2,"run_id":"root","intent_id":"second","delivery":"guide_current_run","status":"returned","event_index":2,"content":"Consider the second approach"});
    let work_update = json!({"schema_version":1,"task_board_id":"board","revision":2});
    let work = json!({"type":"work_task_board_update","run_id":"root","index":3,"task_board_update":work_update});
    let fact = json!({
        "type":"explain_analyze","schema_version":1,"index":4,"event_id":"clock-1:1","run_id":"root",
        "turn_id":"turn-1","node_id":"turn-1/admission","producer_id":"server-loop","clock_domain_id":"clock-1",
        "kind":"admission","label":"Semantic admission","transition":"started","elapsed_ms":12
    });
    let done = json!({"type":"run_finished","index":5,"run_id":"root","status":"completed","owner_generation":1});
    let published = explain_publication("root");
    let marker = published.to_wire();
    for (cursor, frames) in [
        ("0", vec![&bind, &warning, &applied, &interrupted]),
        (
            "2",
            vec![
                &bind, &warning, &applied, &child, &returned, &work, &fact, &done, &marker,
            ],
        ),
    ] {
        let wire: String = frames
            .iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect();
        Mock::given(method("GET"))
            .and(path("/chat/runs/root/stream"))
            .and(query_param("last_index", cursor))
            .respond_with(ResponseTemplate::new(200).set_body_raw(wire, "text/event-stream"))
            .expect(1)
            .mount(&server)
            .await;
    }
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let (tx, mut rx) = crate::cli::chat_stream::stream_event_channel();
    let mut projection = ReconnectProjection {
        tx: Some(&tx),
        explain_requested: true,
        ..Default::default()
    };
    let recovered = super::observe(
        &api,
        "session",
        "root",
        &AdmittedAuth::new("test", None),
        &mut projection,
    )
    .await
    .unwrap();
    assert_eq!(
        recovered.terminal.status,
        DurableRunTerminalStatus::Completed
    );
    projection
        .finish_explain(Some(&recovered.terminal), &mut UsageAttribution::default())
        .await
        .unwrap();
    assert!(
        matches!(rx.try_recv(), Ok(StreamEvent::SystemWarning(message)) if message == "The configured hook is unavailable.")
    );
    assert!(
        matches!(rx.try_recv(), Ok(StreamEvent::UserIntentApplied { intent_id, .. }) if intent_id == "first")
    );
    assert!(
        matches!(rx.try_recv(), Ok(StreamEvent::UserIntentReturned { intent_id, .. }) if intent_id == "second")
    );
    assert!(matches!(
        rx.try_recv(), Ok(StreamEvent::WorkTaskBoardUpdate(update)) if update == work_update
    ));
    assert!(
        matches!(rx.try_recv(), Ok(StreamEvent::ExplainAnalyzeRecovery { events, complete: true, .. }) if events.iter().map(|fact| fact.event_id.as_str()).eq(["clock-1:1"]))
    );
    assert!(
        matches!(rx.try_recv(), Ok(StreamEvent::ArtifactPublication(fact)) if fact == published)
    );
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn reconnects_after_post_terminal_disconnect_for_explain_publication() {
    use wiremock::matchers::query_param;

    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"session","run_id":"root"});
    let analysis = json!({
        "type":"explain_analyze","schema_version":1,"index":0,"event_id":"clock-1:1","run_id":"root",
        "turn_id":"turn-1","node_id":"turn-1/admission","producer_id":"server-loop","clock_domain_id":"clock-1",
        "kind":"admission","label":"Semantic admission","transition":"started","elapsed_ms":12
    });
    let done = json!({"type":"run_finished","index":1,"run_id":"root","status":"completed","owner_generation":1});
    let published = explain_publication("root");
    let marker = published.to_wire();
    for (cursor, body) in [
        (
            "0",
            format!("data: {binding}\n\ndata: {analysis}\n\ndata: {done}\n\n"),
        ),
        ("2", format!("data: {binding}\n\ndata: {marker}\n\n")),
    ] {
        Mock::given(method("GET"))
            .and(path("/chat/runs/root/stream"))
            .and(query_param("last_index", cursor))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
            .expect(1)
            .mount(&server)
            .await;
    }

    let api = ThinClient::new(&server.uri(), None).unwrap();
    let auth = AdmittedAuth::new("test", None);
    let (tx, mut rx) = crate::cli::chat_stream::stream_event_channel();
    let mut projection = ReconnectProjection {
        tx: Some(&tx),
        explain_requested: true,
        ..Default::default()
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        super::observe(&api, "session", "root", &auth, &mut projection),
    )
    .await
    .expect("report publication should be observed within the grace period")
    .unwrap();
    projection
        .finish_explain(Some(&result.terminal), &mut UsageAttribution::default())
        .await
        .unwrap();

    assert!(matches!(
        rx.try_recv(),
        Ok(StreamEvent::ExplainAnalyzeRecovery { events, complete: true, .. })
            if events.iter().map(|fact| fact.event_id.as_str()).eq(["clock-1:1"])
    ));
    assert!(matches!(
        rx.try_recv(),
        Ok(StreamEvent::ArtifactPublication(fact)) if fact == published
    ));
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
#[serial_test::serial]
async fn post_terminal_401_refreshes_the_admitted_owner_for_explain_publication() {
    use crate::cli::cli_config::cli_utils::{
        CredentialsFile, Profile, install_cli_profile_identity_for_test, save_credentials,
    };
    use crate::cli::session::session_runtime::capture_admitted_auth_owner;
    use wiremock::matchers::{header, query_param};

    let _store = crate::tests::isolate_credentials();
    let _identity = install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
    let mut credentials = CredentialsFile::default();
    credentials.profiles.insert(
        "default".into(),
        Profile {
            account_id: Some("owner".into()),
            access_token: Some("old".into()),
            refresh_token: Some("refresh".into()),
            ..Default::default()
        },
    );
    save_credentials(&credentials).unwrap();

    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"session","run_id":"root"});
    let terminal = json!({"type":"run_finished","run_id":"root","index":0,
        "status":"completed","owner_generation":1});
    let published = explain_publication("root");
    let marker = published.to_wire();
    Mock::given(method("GET"))
        .and(path("/chat/runs/root/stream"))
        .and(query_param("last_index", "0"))
        .and(header("authorization", "Bearer old"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {binding}\n\ndata: {terminal}\n\nid: 1\ndata: [DONE]\n\n"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/chat/runs/root/stream"))
        .and(query_param("last_index", "1"))
        .and(header("authorization", "Bearer old"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!(
                "data: {}\n\ndata: [DONE]\n\n",
                json!({
                    "type": "error",
                    "run_id": "root",
                    "code": "unauthorized",
                    "http_status": 401
                })
            ),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/auth/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "user_id":"owner",
            "access_token":"new",
            "refresh_token":"rotated"
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/chat/runs/root/stream"))
        .and(query_param("last_index", "1"))
        .and(header("authorization", "Bearer new"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {binding}\n\ndata: {marker}\n\n"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&server)
        .await;

    let api = ThinClient::new(&server.uri(), None).unwrap();
    let auth = AdmittedAuth::Owner(
        capture_admitted_auth_owner(&api, Some("default"), "old")
            .await
            .unwrap(),
    );
    let mut projection = ReconnectProjection {
        explain_requested: true,
        ..Default::default()
    };
    let recovered = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        super::observe(&api, "session", "root", &auth, &mut projection),
    )
    .await
    .expect("a post-terminal 401 should refresh within the Explain grace")
    .unwrap();
    assert_eq!(
        recovered.terminal.status,
        DurableRunTerminalStatus::Completed
    );
    assert_eq!(
        projection.publication_for(&recovered.terminal),
        Some(&published)
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.url.path() == "/chat/runs/root/stream")
            .count(),
        3
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.url.path() == "/auth/refresh")
            .count(),
        1
    );
}

#[tokio::test]
#[serial_test::serial]
async fn transient_owner_refresh_failure_cannot_outlive_explain_grace() {
    use crate::cli::cli_config::cli_utils::{
        CredentialsFile, Profile, install_cli_profile_identity_for_test, save_credentials,
    };
    use crate::cli::session::session_runtime::capture_admitted_auth_owner;
    use wiremock::matchers::{header, query_param};

    let _store = crate::tests::isolate_credentials();
    let _identity = install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
    let mut credentials = CredentialsFile::default();
    credentials.profiles.insert(
        "default".into(),
        Profile {
            account_id: Some("owner".into()),
            access_token: Some("old".into()),
            refresh_token: Some("refresh".into()),
            ..Default::default()
        },
    );
    save_credentials(&credentials).unwrap();

    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"session","run_id":"root"});
    let terminal = json!({"type":"run_finished","run_id":"root","index":0,
        "status":"completed","owner_generation":1});
    Mock::given(method("GET"))
        .and(path("/chat/runs/root/stream"))
        .and(query_param("last_index", "0"))
        .and(header("authorization", "Bearer old"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {binding}\n\ndata: {terminal}\n\nid: 1\ndata: [DONE]\n\n"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/chat/runs/root/stream"))
        .and(query_param("last_index", "1"))
        .and(header("authorization", "Bearer old"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    let refresh = Mock::given(method("POST"))
        .and(path("/auth/refresh"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1..)
        .mount_as_scoped(&server)
        .await;

    let api = ThinClient::new(&server.uri(), None).unwrap();
    let auth = AdmittedAuth::Owner(
        capture_admitted_auth_owner(&api, Some("default"), "old")
            .await
            .unwrap(),
    );
    let observe = tokio::spawn(async move {
        let mut projection = ReconnectProjection {
            explain_requested: true,
            ..Default::default()
        };
        let result = super::observe(&api, "session", "root", &auth, &mut projection).await;
        (result, projection.publication.is_some())
    });
    // Socket I/O and credential storage use real time. Start the simulated
    // outage only once the owner has actually attempted the refresh.
    tokio::time::timeout(Duration::from_secs(5), refresh.wait_until_satisfied())
        .await
        .expect("the rejected owner token should attempt refresh");
    tokio::time::pause();
    tokio::time::advance(EXPLAIN_RECONNECT_GRACE).await;
    let (result, has_publication) = tokio::time::timeout(Duration::from_secs(1), observe)
        .await
        .expect("auth retries must not outlive the confirmed terminal's publication grace")
        .unwrap();
    tokio::time::resume();
    assert_eq!(
        result.unwrap().terminal.status,
        DurableRunTerminalStatus::Completed
    );
    assert!(!has_publication);
}

#[tokio::test]
async fn missing_explain_publication_retries_through_the_grace_and_preserves_result() {
    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"session","run_id":"root"});
    let done = json!({"type":"run_finished","index":0,"run_id":"root","status":"completed","owner_generation":1});
    Mock::given(method("GET"))
        .and(path("/chat/runs/root/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {binding}\n\ndata: {done}\n\nid: 1\ndata: [DONE]\n\n"),
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let (tx, mut rx) = crate::cli::chat_stream::stream_event_channel();
    let mut projection = ReconnectProjection {
        tx: Some(&tx),
        explain_requested: true,
        ..Default::default()
    };
    let result = super::observe(
        &api,
        "session",
        "root",
        &AdmittedAuth::new("test", None),
        &mut projection,
    )
    .await
    .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .filter(|request| request.url.path() == "/chat/runs/root/stream")
            .count()
            > 1,
        "the observer should reattach while the publication grace remains",
    );
    assert_eq!(result.terminal.status, DurableRunTerminalStatus::Completed);
    let mut attribution = UsageAttribution {
        primary_attempts: 1,
        capture_degraded: true,
        ..Default::default()
    };
    projection
        .finish_explain(Some(&result.terminal), &mut attribution)
        .await
        .unwrap();
    assert!(attribution.capture_degraded);
    assert_eq!(attribution.primary_attempts, 1);
    assert!(matches!(
        rx.try_recv(),
        Ok(StreamEvent::ExplainAnalyzeSnapshot {
            delivery_degraded: true,
            ..
        })
    ));
    assert!(
        matches!(rx.try_recv(), Ok(StreamEvent::SystemWarning(warning)) if warning.contains("could not confirm the Explain Analyze report"))
    );
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn ending_observation_during_report_wait_retains_the_confirmed_terminal() {
    use crate::cli::mock_llm::{MockLlmServer, MockScenario};
    use axum::response::sse::{Event, Sse};
    use std::convert::Infallible;

    let routes = axum::Router::new().route(
        "/chat/runs/root/stream",
        axum::routing::get(|| async {
            let frames = [
                json!({"type":"session_info","session_id":"session","run_id":"root"}),
                json!({"type":"run_finished","index":0,"run_id":"root","status":"completed","owner_generation":1}),
                json!({"type":"warning","index":1,"message":"Publication is pending."}),
            ];
            Sse::new(
                futures_util::stream::iter(frames.map(|frame| {
                    Ok::<_, Infallible>(Event::default().data(frame.to_string()))
                }))
                .chain(futures_util::stream::pending()),
            )
        }),
    );
    let server = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let api = ThinClient::new(&server.base_url, None).unwrap();
    let auth = AdmittedAuth::new("test", None);
    let (tx, mut rx) = crate::cli::chat_stream::stream_event_channel();
    let mut projection = ReconnectProjection {
        tx: Some(&tx),
        explain_requested: true,
        ..Default::default()
    };
    {
        let mut observation = std::pin::pin!(super::observe(
            &api,
            "session",
            "root",
            &auth,
            &mut projection,
        ));
        tokio::select! {
            _ = &mut observation => panic!("the report stream is still open"),
            warning = tokio::time::timeout(Duration::from_secs(5), rx.recv()) => {
                assert!(matches!(
                    warning,
                    Ok(Some(StreamEvent::SystemWarning(message))) if message == "Publication is pending."
                ));
            }
        }
    }
    let run = projection
        .take_pending_run()
        .expect("terminal survives ending observation");
    assert_eq!(run.terminal.status, DurableRunTerminalStatus::Completed);
    projection
        .finish_explain(Some(&run.terminal), &mut UsageAttribution::default())
        .await
        .unwrap();
    assert!(matches!(
        rx.try_recv(),
        Ok(StreamEvent::ExplainAnalyzeSnapshot {
            delivery_degraded: true,
            ..
        })
    ));
    assert!(
        matches!(rx.try_recv(), Ok(StreamEvent::SystemWarning(message)) if message.contains("could not confirm the Explain Analyze report"))
    );
}

#[tokio::test]
async fn concurrent_observers_reconnect_at_their_own_durable_cursors() {
    use wiremock::matchers::query_param;
    let server = MockServer::start().await;
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let auth = AdmittedAuth::new("test", None);
    let observers = (1..=16).map(|cursor| {
        let api = &api;
        let auth = &auth;
        let server = &server;
        async move {
            let run = format!("run-{cursor}");
            let session = format!("session-{cursor}");
            let binding = json!({"type":"session_info","session_id":session,"run_id":run});
            let progress = json!({"type":"text_done","index":cursor-1,"run_id":run,"full_text":run});
            let lost = json!({"type":"error","code":"stream_observation_interrupted","error_kind":"stream_transport","run_id":run});
            let done = json!({"type":"run_finished","index":cursor,"run_id":run,"status":"completed","owner_generation":1});
            for (index, frames) in [(0, vec![&binding, &progress, &lost]), (cursor, vec![&binding, &done])] {
                let body: String = frames.iter().map(|event| format!("data: {event}\n\n")).collect();
                Mock::given(method("GET"))
                    .and(path(format!("/chat/runs/{run}/stream")))
                    .and(query_param("last_index", index.to_string()))
                    .respond_with(ResponseTemplate::new(200).set_body_raw(body,"text/event-stream"))
                    .expect(1)
                    .mount(server).await;
            }
            let recovered = observe(api, &session, &run, auth).await.unwrap();
            assert_eq!(recovered.answer.as_deref(), Some(run.as_str()));
            assert_eq!(recovered.terminal.run_id, run);
        }
    });
    futures_util::future::join_all(observers).await;
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.url.path().ends_with("/runs"))
            .count(),
        0,
        "stream recovery must not issue its own session tree reads",
    );
}

#[tokio::test]
async fn explicit_stop_during_reconnect_targets_only_the_original_run() {
    let server = MockServer::start().await;
    let bind = json!({"type":"session_info","session_id":"session","run_id":"original"});
    let applied = json!({"type":"user_intent_applied","index":0,"run_id":"original","intent_id":"first","delivery":"guide_current_run","status":"applied","event_index":0,"content":"Check the result"});
    Mock::given(method("GET"))
        .and(path("/chat/runs/original/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {bind}\n\ndata: {applied}\n\n"),
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let online = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server_online = online.clone();
    let (stop_attempted, attempted) = tokio::sync::oneshot::channel();
    let stop_attempted = std::sync::Mutex::new(Some(stop_attempted));
    Mock::given(method("DELETE"))
        .and(path("/chat/runs/original"))
        .respond_with(move |_: &wiremock::Request| {
            if server_online.load(std::sync::atomic::Ordering::Acquire) {
                ResponseTemplate::new(200).set_body_json(json!({
                    "run_id":"original", "status":"cancelled", "execution_settled":true,"context_not_saved":false
                }))
            } else {
                if let Some(stop_attempted) = stop_attempted.lock().unwrap().take() {
                    let _ = stop_attempted.send(());
                }
                ResponseTemplate::new(503)
            }
        })
        .mount(&server)
        .await;
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let mut state = SessionState::default();
    state.set_session_id("session");
    let stop = state.reset_tui_turn_cancel_token();
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    state.tui_stream_event_tx = Some(tx);
    let ctx = TurnContext {
        api: &api,
        profile: None,
        admission: None,
        run_observer: None,
        post_commit_tx: None,
        explain_analyze_terminal_degraded: None,
    };
    let mut ui = crate::tests::TestUi::default();
    let mut dispatch = TurnDispatch {
        ctx: &ctx,
        line: "task",
        effective_line: "task",
        restore_line: None,
        user_intent: "task",
        input_runtime_required_texts: &[],
        input_runtime_volatile_texts: &[],
        token: "test",
        session_id: "session",
        admitted_server_turn: None,
        semantic_query_override: None,
        turn_start: std::time::Instant::now(),
        ui: &mut ui,
        turn_usage_sink: None,
        auth_owner: None,
    };
    let attempt = TurnAttempt::Completed(Box::new(Err(crate::TurnFailure {
        error: "lost stream".into(),
        partial: crate::PartialTurnData {
            session_id: Some("session".into()),
            run_id: Some("original".into()),
            remote_cancel_required: true,
            failure_kind: Some(astra_core::ErrorKind::StreamTransport),
            interruption: Some(json!({"kind":"stream_transport"})),
            ..Default::default()
        },
    })));
    let recovery = recover_interactive_attempt(&mut state, &mut dispatch, attempt);
    tokio::pin!(recovery);
    tokio::select! {
        event = tokio::time::timeout(Duration::from_secs(3), rx.recv()) => {
            assert!(matches!(event.unwrap(), Some(StreamEvent::UserIntentApplied { .. })));
            stop.cancel();
        }
        _ = &mut recovery => panic!("recovery ended before Stop"),
    }
    tokio::select! {
        observed = tokio::time::timeout(Duration::from_secs(3), attempted) => {
            observed.expect("Stop must reach the unavailable Server").unwrap();
        }
        _ = &mut recovery => panic!("Stop was abandoned before its first request"),
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(12)).await;
    tokio::time::resume();
    online.store(true, std::sync::atomic::Ordering::Release);
    let TurnAttempt::Interrupted(result) =
        tokio::time::timeout(Duration::from_secs(3), &mut recovery)
            .await
            .expect("retained Stop should settle after the connection returns")
    else {
        panic!("stop did not settle")
    };
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .all(|request| match request.method.as_str() {
                "GET" => request.url.path() == "/chat/runs/original/stream",
                "DELETE" => request.url.path() == "/chat/runs/original",
                _ => false,
            }),
        "unexpected request during exact-run recovery"
    );
    assert!(
        requests
            .iter()
            .filter(|r| r.method.as_str() == "DELETE")
            .count()
            >= 2
    );
    let failure = result.unwrap_err();
    assert_eq!(failure.partial.applied_user_intents.len(), 1);
    assert_eq!(failure.partial.applied_user_intents[0].intent_id, "first");
    assert!(failure.is_clean_local_cancel());
    assert_eq!(failure.partial.cancel_context_not_saved, Some(Some(false)));
}

#[tokio::test]
#[serial_test::serial]
async fn interactive_detach_recovers_same_run_and_commits_the_reply_once() {
    check_recovered_turn(
        RecoveryCase::Completed,
        astra_core::ErrorKind::StreamTransport,
    )
    .await;
}

#[tokio::test]
#[serial_test::serial]
async fn reconnect_preserves_image_only_opening_before_late_guidance() {
    check_recovered_turn(
        RecoveryCase::ImageOnly,
        astra_core::ErrorKind::StreamTransport,
    )
    .await;
}

#[tokio::test]
#[serial_test::serial]
async fn idle_stream_recovers_same_run_and_commits_the_reply_once() {
    check_recovered_turn(RecoveryCase::Completed, astra_core::ErrorKind::StreamIdle).await;
}

#[tokio::test]
#[serial_test::serial]
async fn stop_after_server_completion_recovers_the_answer() {
    check_recovered_turn(
        RecoveryCase::StoppedAfterCompletion,
        astra_core::ErrorKind::StreamTransport,
    )
    .await;
}

#[tokio::test]
#[serial_test::serial]
async fn failed_recovery_keeps_the_partial_reply_and_the_unknown_tool_outcome() {
    check_recovered_turn(RecoveryCase::Failed, astra_core::ErrorKind::StreamTransport).await;
}

#[tokio::test]
#[serial_test::serial]
async fn completed_reply_survives_unavailable_or_stale_continuation() {
    for case in [RecoveryCase::Unavailable, RecoveryCase::StaleRevision] {
        check_recovered_turn(case, astra_core::ErrorKind::StreamTransport).await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecoveryCase {
    Completed,
    ImageOnly,
    StoppedAfterCompletion,
    Failed,
    Unavailable,
    StaleRevision,
}

fn model_attempts(run_id: &str) -> Vec<serde_json::Value> {
    let mut attempts = vec![];
    for (round, input, cached, output) in [(0, 4, 0, 1), (1, 13, 3, 6)] {
        let start = json!({
            "type":"explain_analyze","schema_version":1,"run_id":run_id,"turn_id":"turn-1",
            "producer_id":"server-loop","clock_domain_id":"clock-1","kind":"provider_attempt",
            "index":6+2*round,"round_index":round,"attempt_index":0,"node_id":format!("model-{round}"),
            "label":"Model request","event_id":format!("start-{round}"),"transition":"started","elapsed_ms":0
        });
        let mut end = start.clone();
        end["index"] = json!(7 + 2 * round);
        end["event_id"] = json!(format!("end-{round}"));
        end["transition"] = json!("finished");
        end["elapsed_ms"] = json!(10);
        end["start_elapsed_ms"] = json!(0);
        end["duration_ms"] = json!(10);
        end["outcome"] = json!("succeeded");
        end["usage"] = json!({"basis":"provider_exact","fresh_input_tokens":input,
                "cache_read_tokens":cached,"cache_creation_tokens":0,"output_tokens":output});
        attempts.extend([start, end]);
    }
    attempts
}

async fn check_recovered_turn(case: RecoveryCase, failure_kind: astra_core::ErrorKind) {
    let image_only = case == RecoveryCase::ImageOnly;
    let line = if image_only { "" } else { "check status" };
    let failed = case == RecoveryCase::Failed;
    let stop_after_completion = case == RecoveryCase::StoppedAfterCompletion;
    let has_ledger = case != RecoveryCase::Completed;
    let expected_error = match case {
        RecoveryCase::Failed => Some("Execution failed"),
        RecoveryCase::Unavailable => Some("could not be restored"),
        RecoveryCase::StaleRevision => Some("different conversation revision"),
        RecoveryCase::Completed
        | RecoveryCase::ImageOnly
        | RecoveryCase::StoppedAfterCompletion => None,
    };
    use astra_turn_core::active_conversation::ActiveConversation;
    use wiremock::matchers::query_param;

    let (_dir, _sessions) = crate::tests::isolated_sessions_dir();
    let owner = crate::cli::cli_config::cli_utils::cli_user_id();
    let session_id = "sleep-reconnect";
    let run_id = "admitted-run";
    let opening = if image_only {
        json!([{"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgo="}}])
    } else {
        json!(line)
    };
    let conversation = ActiveConversation::empty(&owner, session_id)
        .unwrap()
        .prepare_commit(
            1,
            None,
            vec![
                json!({"role":"user","content":opening}),
                json!({"role":"assistant","content":"Checks finished"}),
            ],
        )
        .unwrap()
        .next;
    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":session_id,"run_id":run_id});
    let first = [
        binding.clone(),
        json!({"type":"approval_required","run_id":run_id,"index":0}),
        json!({"type":"text_done","run_id":run_id,"index":1,"full_text":"Checks finished"}),
        json!({"type":"error","run_id":run_id,"code":"stream_observation_interrupted","error_kind":"stream_transport","message":"fixture reader interrupted"}),
    ];
    let usage =
        astra_turn_types::CanonicalTokenUsage::new(Some(17), Some(3), Some(0), Some(7)).unwrap();
    let mut usage_frame = usage.to_json();
    usage_frame["type"] = json!("usage");
    usage_frame["usage_scope"] = json!("run_total");
    usage_frame["qualified_usage"] = usage.to_json();
    usage_frame["last_request_usage"] = json!({
        "prompt_tokens": 13,
        "cache_read_tokens": 3,
        "cache_creation_tokens": 0,
        "completion_tokens": 6,
        "input_total_tokens": if failed { 15 } else { 16 },
    });
    let ledger = astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::new(
        run_id,
        1,
        2,
        2,
        0,
        astra_turn_types::tool_ledger_receipt::ToolLedgerResultClassCounts {
            suppressed: 1,
            started_unknown: 1,
            ..Default::default()
        },
        2,
        "a".repeat(64),
        true,
    );
    assert!(ledger.validate().is_ok());
    let mut rest = vec![
        binding,
        json!({"type":"run_finished","index":20,"run_id":"child","status":"failed","owner_generation":1}),
        json!({"type":"run_finished","index":2,"run_id":run_id,"status":"paused","owner_generation":1}),
        json!({"type":"run_resumed","index":3,"run_id":run_id}),
        json!({"type":"user_intent_applied","index":4,"run_id":run_id,
            "intent_id":"intent-1","delivery":"guide_current_run","status":"applied",
            "event_index":4,"content":"include details"}),
        json!({"type":"text_done","index":5,"run_id":run_id,"full_text":"Checks finished","partial":failed,"model_item_id":"item-1"}),
    ];
    // Only the first model request reached the CLI before detach.
    let explain =
        case == RecoveryCase::Completed && failure_kind == astra_core::ErrorKind::StreamTransport;
    let mut attribution = UsageAttribution::default();
    if explain {
        let attempts = model_attempts(run_id);
        let prefix = attempts[..2]
            .iter()
            .map(|fact| astra_turn_types::decode_explain_analyze_wire(fact).unwrap())
            .collect::<Vec<_>>();
        attribution = UsageAttribution::from_explain_analyze_events(&prefix, None, true);
        rest.extend(attempts);
    }
    // Cover both terminal outcomes with replay-only savings. Other fixtures
    // retain a live wire reduction or have no savings on either attachment.
    let replay_summary = explain || failed;
    let live_compression = failure_kind == astra_core::ErrorKind::StreamIdle;
    let mut terminal_index = if explain { 10 } else { 6 };
    if replay_summary {
        rest.push(replayed_summary(run_id, terminal_index));
        terminal_index += 1;
    }
    rest.extend([
        usage_frame,
        json!({"type":"run_finished","index":terminal_index,"run_id":run_id,
                "status":if failed {"failed"} else {"completed"},"owner_generation":1,
                "error":if failed {Some("Execution failed")} else {None},
                "canonical_context_cursor":conversation.cursor(),
                "last_request_context":(explain || failed).then(|| json!({
                    "window":{"used_tokens":16,"limit_tokens":160000,"source":"provider_reported"},
                    "request_identity":null
                })),
                "tool_ledger_receipt":if has_ledger {Some(&ledger)} else {None}}),
    ]);
    if failed {
        let terminal = rest.last_mut().unwrap();
        terminal["llm_rounds"] = json!(7);
        terminal["error_kind"] = json!("provider_failure");
        terminal["source"] = json!("provider_response");
        terminal["provider_http_status"] = json!(200);
        terminal["stream_failure_reason"] = json!("provider_error_event");
        terminal["stream_delivery"] = json!("assistant_text");
        terminal["provider_diagnostic"] =
            json!({"code":"unrecognized","error_type":"missing","fingerprint":12345});
        terminal["recovery_block"] = json!("missing_recovery_evidence");
        terminal["upstream_message"] = json!("private provider payload");
    }
    if explain {
        rest.push(explain_publication(run_id).to_wire());
    }
    Mock::given(method("GET"))
        .and(path(format!("/chat/runs/{run_id}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "session_id":session_id, "run_id":run_id, "status":if failed {"failed"} else {"completed"}, "events_count":terminal_index+1
        })))
        .expect(1)
        .mount(&server)
        .await;
    for (cursor, events) in [("0", &first[..]), ("2", &rest[..])] {
        let body: String = events
            .iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect();
        Mock::given(method("GET"))
            .and(path(format!("/chat/runs/{run_id}/stream")))
            .and(query_param("last_index", cursor))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
            .expect(1)
            .mount(&server)
            .await;
    }
    if !failed {
        let response = if case == RecoveryCase::Unavailable {
            ResponseTemplate::new(503)
        } else {
            ResponseTemplate::new(200).set_body_json(json!({
                "session_id": session_id,
                "resume_bundle": astra_turn_types::ResumeBundleV1 {
                    schema_version: astra_turn_types::RESUME_BUNDLE_SCHEMA_VERSION,
                    source: astra_turn_types::ResumeSourceV1::CanonicalJournal,
                    cursor: conversation.cursor().clone(),
                    conversation_messages: conversation.materialize(),
                    materialized_conversation_root_hash: None,
                    degraded_reasons: Vec::new(),
                    repair_actions: Vec::new(),
                    projections: Default::default(),
                }
            }))
        };
        Mock::given(method("POST"))
            .and(path(format!("/sessions/{session_id}/resume")))
            .and(query_param("continuation_only", "true"))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
    }
    let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
    let mut state = SessionState::default();
    if explain {
        state.explain = crate::ExplainMode::On;
    }
    let sink = std::sync::Arc::new(std::sync::Mutex::new(None));
    state.set_session_id(session_id);
    if case == RecoveryCase::StaleRevision {
        state.server_resume_attachment = Some((
            conversation.cursor().clone(),
            state.session_attachment_epoch,
        ));
    }
    let original_attachment = state.server_resume_attachment.clone();
    state.journal = Some(astra_services::session_journal::JournalWriter::new(session_id).unwrap());
    let (events, mut rendered) = crate::cli::chat_stream::stream_event_channel();
    state.tui_stream_event_tx = Some(events);
    let stop = state.reset_tui_turn_cancel_token();
    if stop_after_completion {
        Mock::given(method("DELETE"))
            .and(path(format!("/chat/runs/{run_id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"run_id":run_id,"status":"completed","execution_settled":true}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        stop.cancel();
    }
    let ctx = TurnContext {
        api: &api,
        profile: None,
        admission: None,
        run_observer: None,
        post_commit_tx: None,
        explain_analyze_terminal_degraded: None,
    };
    let mut ui = crate::tests::TestUi::default();
    let mut dispatch = TurnDispatch {
        ctx: &ctx,
        line,
        effective_line: line,
        restore_line: None,
        user_intent: line,
        input_runtime_required_texts: &[],
        input_runtime_volatile_texts: &[],
        token: "test-token",
        session_id,
        admitted_server_turn: None,
        semantic_query_override: None,
        turn_start: Instant::now(),
        ui: &mut ui,
        turn_usage_sink: Some(&sink),
        auth_owner: None,
    };
    let mut trace = astra_turn_core::context_assembly_trace::ContextAssemblyTrace {
        session_id: session_id.to_owned(),
        turn_id: "turn-1".to_owned(),
        request_identity: Some(astra_turn_types::ModelRequestTraceIdentity {
            request_id: "observed-before-detach".into(),
            request_hash: "a".repeat(64),
            round: 1,
            attempt: 0,
            provider_response_id: None,
        }),
        ..Default::default()
    };
    trace.token_budget.compression_triggered = live_compression;
    trace.token_budget.total_used = 1234;
    let mut observations =
        astra_runtime::observability::ObservabilitySession::new_simple(session_id);
    observations.record_context_trace(trace.clone());
    if live_compression {
        observations.record_compression(1);
    }
    let observations = std::sync::Arc::new(std::sync::RwLock::new(observations));
    state.observability_session = Some(observations.clone());
    let detached = TurnAttempt::Completed(Box::new(Err(crate::TurnFailure {
        error: "stream observation interrupted".into(),
        partial: crate::PartialTurnData {
            pending_context_assembly_trace: Some((1, trace.to_json_value())),
            partial_text: "Checks ".into(),
            run_transcript_messages: if image_only {
                vec![json!({"role":"user","content":"","image_count":1})]
            } else {
                Vec::new()
            },
            usage_attribution: attribution,
            // The terminal total supersedes these provisional counters.
            prompt_tokens: 4,
            completion_tokens: 1,
            cache_creation_tokens: 2,
            tool_calls_count: u32::from(failed),
            session_id: Some(session_id.into()),
            run_id: Some(run_id.into()),
            remote_cancel_required: true,
            failure_kind: Some(failure_kind),
            error_metadata: Some(
                json!({"source":"provider_response","stream_failure_reason":"connection_reset"}),
            ),
            interruption: Some(json!({"kind":failure_kind.as_str()})),
            ..Default::default()
        },
    })));
    use crate::cli::turn::turn_retry::TurnSettlementOutcome;
    let outcome = crate::cli::turn::turn_retry::settle_turn_attempt(
        &mut state,
        &mut dispatch,
        detached,
        |_| panic!("must not submit another turn"),
    )
    .await
    .unwrap();
    let expected = if expected_error.is_some() {
        TurnSettlementOutcome::Failed
    } else {
        TurnSettlementOutcome::Succeeded
    };
    assert_eq!(outcome, expected, "{:?}", ui.errors);
    let report = sink.lock().unwrap().take().unwrap();
    assert_eq!(report.confirmed_tool_count, has_ledger.then_some(1));
    assert_eq!(
        report.terminal_context.map(|context| context.used_tokens),
        (explain || failed).then_some(16)
    );
    assert!(matches!(
        rendered.try_recv(),
        Ok(StreamEvent::UserIntentApplied { intent_id, .. }) if intent_id == "intent-1"
    ));
    if replay_summary {
        assert!(
            matches!(rendered.try_recv(), Ok(StreamEvent::Compaction(event)) if event.tokens_freed == 5000)
        );
    }
    if explain {
        assert!(
            matches!(rendered.try_recv(), Ok(StreamEvent::ExplainAnalyzeRecovery { complete:true, events, .. }) if events.len()==4)
        );
        assert!(matches!(
            rendered.try_recv(),
            Ok(StreamEvent::ArtifactPublication(_))
        ));
        let footer = crate::cli::turn::turn_reporting::project_turn_usage(
            &report.usage_attribution,
            report.usage_observed,
            report.qualified_usage,
        );
        assert_eq!(footer.fresh_input_tokens, Some(17));
        assert_eq!(footer.cache_read_tokens, Some(3));
        assert_eq!(footer.output_tokens, Some(7));
        assert_eq!(report.usage_attribution.primary_attempts, 2);
    }
    assert!(matches!(
        rendered.try_recv(),
        Ok(StreamEvent::RecoveredRequestContext { window, usage })
            if window.map(|window| window.used_tokens) == (explain || failed).then_some(16)
                && usage.map(|usage| usage.output_tokens) == explain.then_some(6)
    ));
    assert!(matches!(
        rendered.try_recv(),
        Ok(StreamEvent::RecoveredAnswer { model_item_id: Some(id), text })
            if id == "item-1" && text == "Checks finished"
    ));
    if has_ledger {
        assert!(
            matches!(rendered.try_recv(), Ok(StreamEvent::SystemWarning(msg))
            if msg.contains("outcome of a tool call is unknown"))
        );
    } else {
        assert!(
            rendered.try_recv().is_err(),
            "missing receipt alone must not imply unknown execution"
        );
    }
    assert_eq!(state.total_prompt_tokens, usage.input_tokens().unwrap());
    assert_eq!(
        state.total_completion_tokens,
        usage.output_tokens().unwrap()
    );
    assert_eq!(
        state.total_cache_read_tokens,
        usage.cached_input_tokens().unwrap()
    );
    assert_eq!(
        state.total_cache_creation_tokens,
        usage.cache_creation_tokens().unwrap()
    );
    let journal =
        astra_services::session_journal::read_complete_journal_append_order(session_id).unwrap();
    let contexts: Vec<_> = journal
        .iter()
        .filter(|event| event.context_assembly_trace.is_some())
        .collect();
    assert_eq!(
        contexts.len(),
        1,
        "recovered context must be committed once"
    );
    assert_eq!(contexts[0].metadata.as_ref().unwrap()["run_id"], run_id);
    trace.token_budget.compression_triggered |= replay_summary;
    let expected_trace = trace.to_json_value();
    assert_eq!(
        contexts[0].context_assembly_trace.as_ref(),
        Some(&expected_trace)
    );
    let cached = &state.latest_context_assembly_trace.as_ref().unwrap().trace;
    assert_eq!(cached.to_json_value(), expected_trace);
    {
        let observations = observations.read().unwrap();
        assert_eq!(observations.context_traces.len(), 1);
        assert_eq!(
            observations.context_traces[0].to_json_value(),
            expected_trace
        );
        let turns: &[u32] = if trace.token_budget.compression_triggered {
            &[1]
        } else {
            &[]
        };
        assert_eq!(observations.compressed_turns, turns);
    }
    let transcript: Vec<_> = journal
        .iter()
        .filter_map(|event| event.transcript_item.as_ref())
        .filter(|item| item.run_id == run_id)
        .map(|item| item.message["content"].as_str().unwrap())
        .collect();
    if failed {
        assert_eq!(transcript, ["include details"]);
    } else if image_only {
        assert_eq!(transcript, ["", "include details", "Checks finished"]);
        let opening = journal
            .iter()
            .filter_map(|event| event.transcript_item.as_ref())
            .find(|item| item.run_id == run_id)
            .unwrap();
        assert_eq!(opening.message["image_count"], 1);
    } else {
        assert_eq!(transcript, ["include details", "Checks finished"]);
    }
    if let Some(expected_error) = expected_error {
        assert_eq!(state.last_response.as_deref(), Some("Checks finished"));
        assert_eq!(state.server_resume_attachment, original_attachment);
        assert!(state.active_conversation.is_none());
        let error = journal
            .iter()
            .find(|event| {
                event.event_type == astra_services::session_journal::JournalEventType::TurnError
            })
            .expect("the failed run was journaled");
        assert!(error.error.as_deref().unwrap().contains(expected_error));
        if failed {
            assert_eq!(error.llm_rounds, Some(7));
            let metadata = error.metadata.as_ref().unwrap();
            assert_eq!(
                metadata["provider"]["stream_failure_reason"],
                "provider_error_event"
            );
            assert_eq!(metadata["provider"]["provider_http_status"], 200);
            assert!(!metadata.to_string().contains("private provider payload"));
            let details =
                crate::cli::turn::turn_failure_reporting::last_provider_details(&state).unwrap();
            assert!(
                details.contains("provider_error_event · HTTP 200"),
                "{details}"
            );
            assert!(details.contains("code unrecognized · type missing · reference 12345"));
            assert!(details.contains("Answer text had already started"));
            assert!(details.contains("missing_recovery_evidence"));
            assert!(!details.contains("private provider payload"));
            assert!(
                ui.errors
                    .iter()
                    .any(|msg| msg.contains("provider_error_event"))
            );
        }
        assert_eq!(error.tool_outcomes.as_ref().unwrap().started_unknown, 1);
        assert_eq!(error.tokens_in, usage.input_tokens());
        assert_eq!(error.tokens_out, usage.output_tokens());
        assert_eq!(error.cache_read_tokens, usage.cached_input_tokens());
        assert_eq!(error.cache_creation_tokens, usage.cache_creation_tokens());
    } else {
        assert_eq!(
            state.history,
            [
                (line.into(), String::new()),
                ("include details".into(), "Checks finished".into())
            ]
        );
        assert_eq!(
            state.active_conversation.unwrap().messages(),
            conversation.messages()
        );
    }
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.url.path() == "/chat/runs/admitted-run/stream"
                || r.url.path() == "/sessions/sleep-reconnect/resume"
                || ((r.method.as_str() == "GET"
                    || (stop_after_completion && r.method.as_str() == "DELETE"))
                    && r.url.path() == "/chat/runs/admitted-run"))
    );
}

#[tokio::test]
#[serial_test::serial]
async fn reconnect_refreshes_only_after_recoverable_observation_errors() {
    check_reconnect_refresh(false).await;
}

#[tokio::test]
#[serial_test::serial]
async fn reconnect_does_not_repeat_an_unconfirmed_token_rotation() {
    check_reconnect_refresh(true).await;
}

async fn check_reconnect_refresh(uncertain_rotation: bool) {
    use crate::cli::cli_config::cli_utils::{
        CredentialsFile, Profile, install_cli_profile_identity_for_test, save_credentials,
    };
    use crate::cli::session::session_runtime::capture_admitted_auth_owner;
    use wiremock::matchers::header;
    let _store = crate::tests::isolate_credentials();
    let _identity = install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
    let mut credentials = CredentialsFile::default();
    credentials.profiles.insert(
        "default".into(),
        Profile {
            account_id: Some("owner".into()),
            access_token: Some("old".into()),
            refresh_token: Some("refresh".into()),
            ..Default::default()
        },
    );
    save_credentials(&credentials).unwrap();
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/chat/runs/r/stream"))
        .and(header("authorization", "Bearer old"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/chat/runs/r/stream"))
        .and(header("authorization", "Bearer old"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .with_priority(1)
        .expect(1)
        .mount(&server)
        .await;
    let refresh_response = if uncertain_rotation {
        ResponseTemplate::new(503)
    } else {
        ResponseTemplate::new(200).set_body_json(
            json!({"user_id":"owner","access_token":"new","refresh_token":"new-refresh"}),
        )
    };
    Mock::given(method("POST"))
        .and(path("/auth/refresh"))
        .respond_with(refresh_response)
        .expect(1)
        .mount(&server)
        .await;
    let binding = json!({"type":"session_info","session_id":"s","run_id":"r"});
    let terminal = json!({"type":"run_finished","run_id":"r","status":"completed","index":0,"owner_generation":1});
    Mock::given(method("GET"))
        .and(path("/chat/runs/r/stream"))
        .and(header("authorization", "Bearer new"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {binding}\n\ndata: {terminal}\n\n"),
            "text/event-stream",
        ))
        .expect(if uncertain_rotation { 0 } else { 1 })
        .mount(&server)
        .await;
    let api = ThinClient::new(&server.uri(), None).unwrap();
    let owner = capture_admitted_auth_owner(&api, Some("default"), "old")
        .await
        .unwrap();
    let res = observe(&api, "s", "r", &AdmittedAuth::Owner(owner)).await;
    if uncertain_rotation {
        assert!(matches!(res, Err(reason) if reason.contains("/login")));
    } else {
        assert_eq!(
            res.unwrap().terminal.status,
            DurableRunTerminalStatus::Completed
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn reconnects_again_after_a_second_owner_bearer_rejection() {
    use crate::cli::cli_config::cli_utils::{
        CredentialsFile, Profile, install_cli_profile_identity_for_test, save_credentials,
    };
    use crate::cli::session::session_runtime::capture_admitted_auth_owner;
    use wiremock::matchers::{body_json, header};

    let _store = crate::tests::isolate_credentials();
    let _identity = install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
    let mut credentials = CredentialsFile::default();
    credentials.profiles.insert(
        "default".into(),
        Profile {
            account_id: Some("owner".into()),
            access_token: Some("old".into()),
            refresh_token: Some("refresh-1".into()),
            ..Default::default()
        },
    );
    save_credentials(&credentials).unwrap();

    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"s","run_id":"r"});
    let terminal = json!({"type":"run_finished","run_id":"r","status":"completed",
        "index":0,"owner_generation":1});
    for (token, status) in [("old", 401), ("new", 401), ("newer", 200)] {
        let response = if status == 200 {
            ResponseTemplate::new(status).set_body_raw(
                format!("data: {binding}\n\ndata: {terminal}\n\n"),
                "text/event-stream",
            )
        } else {
            ResponseTemplate::new(status)
        };
        Mock::given(method("GET"))
            .and(path("/chat/runs/r/stream"))
            .and(header("authorization", format!("Bearer {token}")))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
    }
    for (refresh_token, access_token, next_refresh_token) in [
        ("refresh-1", "new", "refresh-2"),
        ("refresh-2", "newer", "refresh-3"),
    ] {
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .and(body_json(json!({"refresh_token":refresh_token})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user_id":"owner",
                "access_token":access_token,
                "refresh_token":next_refresh_token
            })))
            .expect(1)
            .mount(&server)
            .await;
    }

    let api = ThinClient::new(&server.uri(), None).unwrap();
    let owner = capture_admitted_auth_owner(&api, Some("default"), "old")
        .await
        .unwrap();
    let recovered = observe(&api, "s", "r", &AdmittedAuth::Owner(owner))
        .await
        .unwrap();
    assert_eq!(
        recovered.terminal.status,
        DurableRunTerminalStatus::Completed
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.url.path() == "/chat/runs/r/stream")
            .count(),
        3
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.url.path() == "/auth/refresh")
            .count(),
        2
    );
}

#[tokio::test]
async fn confirmed_replay_end_with_no_resume_reports_waiting() {
    let server = MockServer::start().await;
    let binding = json!({"type":"session_info","session_id":"s","run_id":"r"});
    let paused = json!({"type":"run_finished","run_id":"r","status":"paused","index":0});
    Mock::given(method("GET"))
        .and(path("/chat/runs/r/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {binding}\n\ndata: {paused}\n\nid: 1\ndata: [DONE]\n\n"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&server)
        .await;
    let result = observe(
        &ThinClient::new(&server.uri(), None).unwrap(),
        "s",
        "r",
        &AdmittedAuth::new("test", None),
    )
    .await;
    assert!(matches!(result, Err(reason) if reason.contains("waiting")));
}
