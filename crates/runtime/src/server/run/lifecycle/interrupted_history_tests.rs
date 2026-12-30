use super::*;

#[derive(Clone, Default)]
struct RecoverySql(Arc<std::sync::Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RecoverySql {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Statement(String);
        impl tracing::field::Visit for Statement {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                if field.name() == "db.statement" {
                    self.0 = value.to_owned();
                }
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        if event.metadata().target() == "sqlx::query" {
            let mut statement = Statement(String::new());
            event.record(&mut statement);
            if !statement.0.is_empty() {
                self.0.lock().unwrap().push(statement.0);
            }
        }
    }
}

async fn recovery_scan_rows(
    pool: &astra_core::SharedPool,
    sql: &str,
    arguments: &[&str],
) -> (u64, u64, u64) {
    let mut explain = format!("EXPLAIN ANALYZE {sql}");
    for argument in arguments {
        if !explain.contains('?') {
            break;
        }
        explain = explain.replacen('?', &format!("'{}'", argument.replace('\'', "''")), 1);
    }
    // Inspect the emitted production statement and its real base-table reads,
    // rather than returned rows, wall-clock thresholds or an assumed index.
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(explain))
        .fetch_all(pool.get())
        .await
        .unwrap();
    let plan: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    let table = format!("Table Scan on {}.agent_runs", pool.settings().database);
    let scan_rows = |scan: &str| {
        assert!(
            plan.iter().any(|line| line.contains(scan)),
            "missing {scan} counters: {plan:?}"
        );
        plan.windows(2)
            .filter(|lines| lines[0].contains(scan))
            .map(|lines| {
                lines[1]
                    .split("inputRows=")
                    .nth(1)
                    .expect("scan reports its input rows")
                    .split_ascii_whitespace()
                    .next()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            })
            .sum::<u64>()
    };
    eprintln!("recovery scan plan:\n{}", plan.join("\n"));
    (
        scan_rows(&table),
        scan_rows("Index Table Scan on agent_runs.idx_agent_runs_context_recovery"),
        scan_rows("Index Table Scan on agent_runs.uq_agent_runs_owner_run"),
    )
}

async fn capturing_history_provider() -> (TerminalTestLlm, Arc<TokioMutex<Vec<Value>>>) {
    history_provider_with(|_, _| "The requested report is still pending.".to_owned()).await
}

async fn history_provider_with(
    reply: fn(&Value, &[Value]) -> String,
) -> (TerminalTestLlm, Arc<TokioMutex<Vec<Value>>>) {
    use axum::{Router, extract::State, routing::post};
    type ProviderState = (Arc<TokioMutex<Vec<Value>>>, fn(&Value, &[Value]) -> String);
    async fn respond(
        State((requests, reply)): State<ProviderState>,
        Json(request): Json<Value>,
    ) -> axum::response::Response {
        let text = {
            let mut requests = requests.lock().await;
            let text = reply(&request, &requests);
            requests.push(request.clone());
            text
        };
        native_work_provider_response(&request, 100, json!({"role":"assistant","content":text}))
    }

    let requests = Arc::new(TokioMutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server_requests = requests.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new()
                .route("/v1/chat/completions", post(respond))
                .with_state((server_requests, reply)),
        )
        .await
        .unwrap();
    });
    let provider = TerminalTestLlm {
        base_url: base_url.clone(),
        requests: Arc::new(AtomicUsize::new(0)),
        server,
    };

    (provider, requests)
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne and ASTRA_TEST_DB_IT=1"]
async fn db_manual_compaction_replays_the_committed_cursor_without_chat_or_extra_inference() {
    use crate::server::chat_handlers::chat_stream_lifecycle_tests::{
        authenticated_app, post_compact,
    };
    let pool = setup_lifecycle_run_db_it().await;
    let owner = "u1";
    let session = Uuid::new_v4().to_string();
    crate::server::run::insert_active_run_session_fixture(&pool, owner, &session).await;
    let (provider, requests) = history_provider_with(|request, previous| {
        let compact = |r: &Value| {
            r["messages"].as_array().unwrap().last().unwrap()["content"]
                == astra_turn_core::cloud_summary::INLINE_COMPACT_INSTRUCTION
        };
        let messages = request["messages"].as_array().unwrap();
        if compact(request) {
            if !previous.iter().any(compact) {
                return "Incomplete handoff".into();
            }
            "### Primary Request
Check the report
### Pending Tasks
Publish it
### Current Work
COMPACTED_EVIDENCE
### Current State
Reviewed"
                .into()
        } else if previous.is_empty()
            && messages.iter().any(|message| {
                message["role"] == "user" && message["content"] == "Initial findings"
            })
        {
            // Runtime frames can follow the opening message, which later turns replay.
            "ORIGINAL_OBSERVATION ".repeat(800)
        } else {
            "Verified.".into()
        }
    })
    .await;
    let service = Arc::new(
        db_backed_test_service(&pool, "manual-compaction-pod").with_model_service(Arc::new(
            ActiveTestModelService::new(provider.base_url.clone()),
        )),
    );
    let app = authenticated_app(service.clone());
    let action = || json!({"client_action_id":Uuid::new_v4(),"model_selection":{"offering_id":"model-test-model"}});
    let (status, result) = post_compact(&app, &session, &action()).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["status"], "unchanged");
    assert!(requests.lock().await.is_empty());
    for message in [
        "Initial findings",
        "Prepare the report",
        "Check scope",
        "Confirm status",
    ] {
        run_and_settle(&service, owner, &session, message, true).await;
    }
    let before_failure = requests.lock().await.len();
    let failed = action();
    let (status, failure) = post_compact(&app, &session, &failed).await;
    assert_eq!(status, StatusCode::CONFLICT, "{failure}");
    assert_eq!(failure["error_code"], "context_compaction_failed");
    // A failed control operation has no user input to replay. A new action
    // must be able to retry against the unchanged canonical history.
    let before = requests.lock().await.len();
    assert_eq!(before, before_failure + 1);
    let request = action();
    let (status, result) = post_compact(&app, &session, &request).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["status"], "applied", "{result}");
    assert_eq!(
        result["canonical_context_cursor"]["compaction_generation"],
        1
    );
    assert!(result["tokens_after"].as_u64().unwrap() < result["tokens_before"].as_u64().unwrap());
    assert_eq!(
        post_compact(&app, &session, &request).await,
        (status, result.clone())
    );
    {
        let calls = requests.lock().await;
        assert_eq!(calls.len(), before + 1);
        assert_eq!(calls[before]["tool_choice"], "none");
    }
    let mut repeated = action();
    repeated["attached_session_cursor"] = result["canonical_context_cursor"].clone();
    let (status, unchanged) = post_compact(&app, &session, &repeated).await;
    assert_eq!(status, StatusCode::OK, "{unchanged}");
    assert_eq!(unchanged["status"], "unchanged");
    assert_eq!(
        requests.lock().await.len(),
        before + 1,
        "do not summarize a summary"
    );

    let mut next = test_request("What remains?");
    next.session_id = Some(session.clone());
    next.attached_session_cursor =
        Some(serde_json::from_value(result["canonical_context_cursor"].clone()).unwrap());
    let mut stream = ok(service.stream_chat(owner.into(), next).await);
    while let Some(event) = stream.event_rx.as_mut().unwrap().recv().await {
        assert_ne!(event["type"], "run_error", "{event}");
    }
    let calls = requests.lock().await;
    let messages = calls[before + 1]["messages"].to_string();
    assert!(messages.contains("What remains?"));
    assert!(messages.contains("Initial findings"));
    assert_eq!(messages.matches("COMPACTED_EVIDENCE").count(), 1);
    assert!(!messages.contains("ORIGINAL_OBSERVATION"));
    assert!(!messages.contains("/compact"));
    drop(calls);
    repeated["client_action_id"] = json!(Uuid::new_v4());
    let (status, stale) = post_compact(&app, &session, &repeated).await;
    assert_eq!(status, StatusCode::CONFLICT, "{stale}");
    assert_eq!(stale["error_code"], "session_continuation_stale");
    assert_eq!(requests.lock().await.len(), before + 2);
}

/// Exercise the real database admission and provider request boundary. The
/// interrupted executor never gets to publish a terminal Context delta.
#[tokio::test]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn db_interrupted_input_reaches_next_provider_and_is_committed_once() {
    let pool = setup_lifecycle_run_db_it().await;
    let (_provider, requests) = capturing_history_provider().await;
    let base_url = _provider.base_url.clone();

    for warm_history in [false, true] {
        let owner = "u1".to_string();
        let session = Uuid::new_v4().to_string();
        crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
        let service = db_backed_test_service(&pool, "interrupted-history-pod")
            .with_model_service(Arc::new(ActiveTestModelService::new(base_url.clone())));
        if warm_history {
            run_and_settle(
                &service,
                &owner,
                &session,
                "Remember the report audience: directors.",
                false,
            )
            .await;
        }

        let old_run = Uuid::new_v4().to_string();
        let original = "根据附件生成金盘科技 2025 年报 PPT，比较 2022–2024 年和 2026Q1。附件：file:annual-report-2025。";
        let request = prepared_test_request(original);
        let mut participant = RootTurnStartParticipant {
            service: &service,
            user_id: &owner,
            session_id: &session,
            run_id: &old_run,
            request: &request,
            admission: None,
            prepared: None,
            rejection: None,
            full_llm_capture: None,
            trace_model_input: false,
        };
        assert!(matches!(
            service
                .run_engine
                .admit_run_with_context(
                    &old_run,
                    &owner,
                    &session,
                    Some(&session),
                    RunStartContext {
                        original_input: Some(original.into()),
                        ..Default::default()
                    },
                    true,
                    &mut participant,
                )
                .await
                .unwrap(),
            DurableRunStartClaim::Started { .. }
        ));
        let generation = participant.admission.as_ref().unwrap().authority.generation;
        // Same durable state as fencing an executor before its terminal Context
        // commit: accepted opening remains, conversation head has not advanced.
        assert!(
            AgenticRunLifecycleService::fail_started_run_before_spawn_with_handles(
                &service.run_engine,
                &service.runs,
                &owner,
                &session,
                &old_run,
                generation,
                "execution owner lost before Context settlement",
                PreSpawnFailureCode::RunAdmissionTimeout,
                empty_pre_admission_terminal(),
            )
            .await
            .is_some()
        );
        drop(participant);
        assert!(
            service
                .run_engine
                .store()
                .release_owner_lease(&owner, &session, &old_run, generation)
                .await
                .unwrap()
        );

        use crate::server::chat_handlers::chat_stream_lifecycle_tests::{
            authenticated_app, post_compact,
        };
        let service = Arc::new(service);
        let app = authenticated_app(service.clone());
        let action = json!({"client_action_id":Uuid::new_v4(),"model_selection":{"offering_id":"model-test-model"}});
        let (status, failure) = post_compact(&app, &session, &action).await;
        assert_eq!(status, StatusCode::CONFLICT, "{failure}");
        assert_eq!(failure["error_code"], "context_compaction_pending_input");

        for (streaming, followup) in [(true, "怎么样？"), (false, "请具体复述我的原始要求。")]
        {
            let boundary = requests.lock().await.len();
            run_and_settle(&service, &owner, &session, followup, streaming).await;
            let captured = requests.lock().await;
            let actual = &captured[boundary]["messages"];
            let historical_users = actual
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| message["role"] == "user")
                .filter_map(|message| message["content"].as_str())
                .filter(|content| *content == original)
                .collect::<Vec<_>>();
            assert_eq!(
                historical_users,
                vec![original],
                "the provider must receive the exact interrupted task, once; warm={warm_history}, followup={followup}"
            );
            if warm_history {
                assert!(
                    actual
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|message| message["role"] == "user"
                            && message["content"] == "Remember the report audience: directors.")
                );
            }
        }
        crate::server::run::cleanup_run_session_fixture(&pool, &owner, &session).await;
    }
}

async fn run_and_settle(
    service: &AgenticRunLifecycleService,
    owner: &str,
    session: &str,
    message: &str,
    streaming: bool,
) {
    let mut request = test_request(message);
    request.session_id = Some(session.into());
    let run_id = if streaming {
        let mut stream = ok(service.stream_chat(owner.into(), request).await);
        let mut events = stream.event_rx.take().expect("accepted SSE receiver");
        tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(event) = events.recv().await {
                assert_ne!(event["type"], "run_error", "{event}");
            }
        })
        .await
        .expect("SSE terminal closes the accepted stream");
        stream.run_id
    } else {
        ok(service.create_run(owner.into(), request).await).run_id
    };
    tokio::time::timeout(Duration::from_secs(60), async {
        while service.background_task_count() > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("test Run settles");
    let durable = service
        .run_engine
        .load_run(owner, &run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        durable.status, STATUS_COMPLETED,
        "{:?}: {:?}",
        durable.error_code, durable.error_message
    );
}

#[tokio::test]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn db_lost_executor_after_tool_rounds_retains_original_request() {
    use axum::{Router, extract::State, routing::post};
    struct Probe {
        crash_mode: std::sync::atomic::AtomicBool,
        requests: TokioMutex<Vec<Value>>,
        tools_finished: tokio::sync::Notify,
    }
    async fn respond(
        State(probe): State<Arc<Probe>>,
        Json(request): Json<Value>,
    ) -> axum::response::Response {
        probe.requests.lock().await.push(request.clone());
        if probe.crash_mode.load(Ordering::Acquire) {
            let messages = request["messages"].as_array().unwrap();
            let completed = |id: &str| {
                messages
                    .iter()
                    .any(|message| message["role"] == "tool" && message["tool_call_id"] == id)
            };
            let (call, name, arguments) = if !completed("inspect-before-interruption") {
                (
                    "inspect-before-interruption",
                    "tool_search",
                    json!({"names":["introspect"]}),
                )
            } else if !completed("inspect-after-first-result") {
                (
                    "inspect-after-first-result",
                    "invoke_tool",
                    json!({
                        "name":"introspect", "arguments":{
                            "facet":"overview", "depth":"summary", "format":"json"
                        }
                    }),
                )
            } else {
                probe.tools_finished.notify_one();
                return std::future::pending().await;
            };
            return native_work_provider_response(
                &request,
                100,
                json!({
                    "role":"assistant","content":"Inspecting the available runtime context.",
                    "tool_calls":[{"id":call,"type":"function","function":{
                        "name":name,"arguments":arguments.to_string()
                    }}]
                }),
            );
        }
        native_work_provider_response(
            &request,
            100,
            json!({"role":"assistant","content":"The report remains unfinished."}),
        )
    }
    let pool = setup_lifecycle_run_db_it().await;
    let probe = Arc::new(Probe {
        crash_mode: true.into(),
        requests: TokioMutex::new(Vec::new()),
        tools_finished: tokio::sync::Notify::new(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let state = probe.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new()
                .route("/v1/chat/completions", post(respond))
                .with_state(state),
        )
        .await
        .unwrap();
    });
    let _provider = TerminalTestLlm {
        base_url: base_url.clone(),
        requests: Arc::new(AtomicUsize::new(0)),
        server,
    };
    let owner = Uuid::new_v4().to_string();
    let session = Uuid::new_v4().to_string();
    crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
    let service = db_backed_test_service(&pool, "executor-before-crash")
        .with_model_service(Arc::new(ActiveTestModelService::new(base_url.clone())));
    let original = "Use the annual-report attachment to produce the board presentation; compare revenue, margins and operating cash flow.";
    let mut request = test_request(original);
    request.session_id = Some(session.clone());
    let old_run = ok(service.stream_chat(owner.clone(), request).await);
    tokio::time::timeout(Duration::from_secs(60), probe.tools_finished.notified())
        .await
        .expect("both tool results reached the next model request");
    {
        let requests = probe.requests.lock().await;
        let messages = requests.last().unwrap()["messages"].as_array().unwrap();
        for id in ["inspect-before-interruption", "inspect-after-first-result"] {
            let result = messages
                .iter()
                .find(|message| message["role"] == "tool" && message["tool_call_id"] == id)
                .expect("the next provider request carries the completed tool result");
            // Native tool content carries its structured result followed by
            // runtime advisories. Verify the result, not the advisory suffix.
            let result = serde_json::Deserializer::from_str(result["content"].as_str().unwrap())
                .into_iter::<Value>()
                .next()
                .unwrap()
                .unwrap();
            assert!(result.get("error_kind").is_none(), "{result}");
            if id == "inspect-after-first-result" {
                assert_eq!(
                    result["schema"], "astra-introspect-model-projection-v1",
                    "{result}"
                );
            }
        }
    }

    // Kill the executor, then let the real recovery owner fence its expired
    // lease. Do not give the dead executor permission to publish Context.
    for handle in service
        .background_run_abort_handles
        .lock()
        .unwrap()
        .drain(..)
    {
        handle.abort();
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while service.background_task_count() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    sqlx::query("UPDATE agent_runs SET owner_lease_expires_at = DATE_SUB(NOW(6), INTERVAL 1 SECOND) WHERE user_id = ? AND run_id = ?")
        .bind(&owner).bind(&old_run.run_id).execute(pool.get()).await.unwrap();
    let recovered_service = db_backed_test_service(&pool, "executor-after-crash")
        .with_model_service(Arc::new(ActiveTestModelService::new(base_url)));
    let recovered = recovered_service
        .run_engine
        .recover_active_runs()
        .await
        .unwrap();
    assert!(recovered.iter().any(|run| run.run_id == old_run.run_id
        && run.status == STATUS_FAILED
        && run.error_code.as_deref() == Some("crash_recovery")));
    probe.crash_mode.store(false, Ordering::Release);
    let boundary = probe.requests.lock().await.len();
    run_and_settle(
        &recovered_service,
        &owner,
        &session,
        "What was I asking you to produce?",
        true,
    )
    .await;
    let requests = probe.requests.lock().await;
    let messages = requests[boundary]["messages"].as_array().unwrap();
    assert!(
        messages
            .iter()
            .any(|message| message["role"] == "user" && message["content"] == original),
        "a new executor must retain the task after durable crash recovery"
    );
    assert!(
        messages
            .iter()
            .all(|message| message.get("tool_calls").is_none()),
        "remembering accepted input does not reconstruct uncommitted tool dispatch"
    );
    let recovery_context = messages
        .iter()
        .filter_map(|message| message["content"].as_str())
        .find(|content| content.contains("interrupted_run_input_recovery.v1"))
        .expect("provider receives explicit uncertainty about the interrupted execution");
    assert!(recovery_context.contains("not_restored") && recovery_context.contains("unknown"));
    crate::server::run::cleanup_run_session_fixture(&pool, &owner, &session).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn db_interrupted_history_count_limit_keeps_same_session_usable() {
    let pool = setup_lifecycle_run_db_it().await;
    let (llm, requests) = capturing_history_provider().await;
    let owner = Uuid::new_v4().to_string();
    let session = Uuid::new_v4().to_string();
    crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
    let service = db_backed_test_service(&pool, "history-limit-pod")
        .with_model_service(Arc::new(ActiveTestModelService::new(llm.base_url.clone())));
    for i in 0..201 {
        abandon_input(&service, &owner, &session, &format!("accepted request {i}")).await;
    }
    run_and_settle(
        &service,
        &owner,
        &session,
        "Continue with the report",
        false,
    )
    .await;
    {
        let captured = requests.lock().await;
        let messages = captured.last().unwrap()["messages"].as_array().unwrap();
        assert!(
            messages
                .iter()
                .any(|m| m["content"] == "accepted request 200")
        );
        assert!(
            !messages
                .iter()
                .any(|m| m["content"] == "accepted request 0")
        );
        assert_recovery_is_explicit_and_non_executable(messages);
    }
    run_and_settle(
        &service,
        &owner,
        &session,
        "Is the same session usable?",
        true,
    )
    .await;
    crate::server::run::cleanup_run_session_fixture(&pool, &owner, &session).await;
}

async fn abandon_input(
    service: &AgenticRunLifecycleService,
    owner: &str,
    session: &str,
    original: &str,
) -> (
    String,
    astra_services::session_context_coordinator::RunContextAuthority,
) {
    let old_run = Uuid::new_v4().to_string();
    let request = prepared_test_request(original);
    let mut participant = RootTurnStartParticipant {
        service,
        user_id: owner,
        session_id: session,
        run_id: &old_run,
        request: &request,
        admission: None,
        prepared: None,
        rejection: None,
        full_llm_capture: None,
        trace_model_input: false,
    };
    assert!(matches!(
        service
            .run_engine
            .admit_run_with_context(
                &old_run,
                owner,
                session,
                Some(session),
                RunStartContext {
                    original_input: Some(original.into()),
                    ..Default::default()
                },
                true,
                &mut participant,
            )
            .await
            .unwrap(),
        DurableRunStartClaim::Started { .. }
    ));
    let authority = participant.admission.as_ref().unwrap().authority.clone();
    let generation = authority.generation;
    // Same durable state as fencing an executor before its terminal Context
    // commit: accepted opening remains, conversation head has not advanced.
    assert!(
        AgenticRunLifecycleService::fail_started_run_before_spawn_with_handles(
            &service.run_engine,
            &service.runs,
            owner,
            session,
            &old_run,
            generation,
            "execution owner lost before Context settlement",
            PreSpawnFailureCode::RunAdmissionTimeout,
            empty_pre_admission_terminal(),
        )
        .await
        .is_some()
    );
    drop(participant);
    assert!(
        service
            .run_engine
            .store()
            .release_owner_lease(owner, session, &old_run, generation)
            .await
            .unwrap()
    );
    (old_run, authority)
}

fn assert_recovery_is_explicit_and_non_executable(messages: &[Value]) {
    assert!(
        messages
            .iter()
            .all(|message| message.get("tool_calls").is_none())
    );
    let context = messages
        .iter()
        .filter_map(|m| m["content"].as_str())
        .find(|content| content.contains("interrupted_run_input_recovery.v1"))
        .expect("an incomplete recovery must reach the provider as an observation");
    assert!(context.contains("partially_restored"));
    assert!(context.contains("unknown"));
    assert!(context.contains("omitted_accepted_requests"));
}

#[tokio::test]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn db_interrupted_history_byte_limit_keeps_same_session_usable() {
    let pool = setup_lifecycle_run_db_it().await;
    let (llm, requests) = capturing_history_provider().await;
    let owner = Uuid::new_v4().to_string();
    let session = Uuid::new_v4().to_string();
    crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
    let service = db_backed_test_service(&pool, "history-byte-pod")
        .with_model_service(Arc::new(ActiveTestModelService::new(llm.base_url.clone())));
    let huge = "x".repeat(2 * 1024 * 1024);
    for _ in 0..9 {
        abandon_input(&service, &owner, &session, &huge).await;
    }
    run_and_settle(&service, &owner, &session, "Please continue", false).await;
    {
        let captured = requests.lock().await;
        let messages = captured.last().unwrap()["messages"].as_array().unwrap();
        assert!(!messages.iter().any(|m| m["content"] == huge));
        assert_recovery_is_explicit_and_non_executable(messages);
    }
    run_and_settle(
        &service,
        &owner,
        &session,
        "Continue in this session",
        false,
    )
    .await;
    crate::server::run::cleanup_run_session_fixture(&pool, &owner, &session).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn db_interrupted_history_obsolete_epochs_do_not_consume_recovery_budget() {
    let pool = setup_lifecycle_run_db_it().await;
    let (llm, requests) = capturing_history_provider().await;
    let owner = Uuid::new_v4().to_string();
    let session = Uuid::new_v4().to_string();
    crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
    let service = db_backed_test_service(&pool, "history-epoch-pod")
        .with_model_service(Arc::new(ActiveTestModelService::new(llm.base_url.clone())));
    run_and_settle(
        &service,
        &owner,
        &session,
        "A committed earlier conversation",
        false,
    )
    .await;
    for _ in 0..201 {
        abandon_input(&service, &owner, &session, "obsolete input").await;
    }
    sqlx::query("UPDATE session_context_heads SET permission_epoch = permission_epoch + 1 WHERE owner_user_id = ? AND session_id = ?")
        .bind(&owner).bind(&session).execute(pool.get()).await.unwrap();
    abandon_input(&service, &owner, &session, "current authorized input").await;
    run_and_settle(&service, &owner, &session, "Continue", false).await;
    let captured = requests.lock().await;
    let messages = captured.last().unwrap()["messages"].as_array().unwrap();
    assert!(
        messages
            .iter()
            .any(|m| m["content"] == "current authorized input")
    );
    assert!(!messages.iter().any(|m| m["content"] == "obsolete input"));
    assert!(
        !messages
            .iter()
            .filter_map(|m| m["content"].as_str())
            .any(|content| content.contains("partially_restored"))
    );
    crate::server::run::cleanup_run_session_fixture(&pool, &owner, &session).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn db_healthy_long_session_does_not_admit_old_opening_recovery() {
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::layer::SubscriberExt;
    let pool = setup_lifecycle_run_db_it().await;
    let (llm, requests) = capturing_history_provider().await;
    for history in [0, 5_000] {
        let owner = Uuid::new_v4().to_string();
        let session = Uuid::new_v4().to_string();
        crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
        let service = db_backed_test_service(&pool, "healthy-history-pod")
            .with_model_service(Arc::new(ActiveTestModelService::new(llm.base_url.clone())));
        let (seed, _) = abandon_input(&service, &owner, &session, "original accepted input").await;
        run_and_settle(&service, &owner, &session, "Complete the first turn", false).await;
        let row = sqlx::query("SELECT context_recovery_scope, opening_hash, context_admission_hash FROM agent_runs WHERE user_id = ? AND run_id = ?")
        .bind(&owner).bind(&seed).fetch_one(pool.get()).await.unwrap();
        let scope: String = row.get("context_recovery_scope");
        let opening_hash: String = row.get("opening_hash");
        let admission_hash: String = row.get("context_admission_hash");
        // The opening bodies remain cold, including stale historical identities.
        // Retired turns cannot become recovery work for a healthy current turn.
        let ids: Vec<_> = (0..history).map(|i| format!("old-root-{i}")).collect();
        if !ids.is_empty() {
            let mut insert = sqlx::QueryBuilder::<sqlx::MySql>::new(
                "INSERT INTO agent_runs (user_id, session_id, run_id, root_run_id, ancestor_path, status, retry_scope, context_recovery_scope, opening_hash, context_admission_hash) ",
            );
            insert.push_values(&ids, |mut row, id| {
                row.push_bind(&owner)
                    .push_bind(&session)
                    .push_bind(id)
                    .push_bind(id)
                    .push_bind(id)
                    .push_bind("failed")
                    .push_bind("node")
                    .push_bind(&scope)
                    .push_bind(&opening_hash)
                    .push_bind(&admission_hash);
            });
            insert.build().execute(pool.get()).await.unwrap();
        }
        sqlx::query("INSERT INTO agent_run_openings (user_id, run_id, session_id, opening_events_json, opening_context_json) SELECT r.user_id, r.run_id, r.session_id, o.opening_events_json, o.opening_context_json FROM agent_runs r JOIN agent_run_openings o ON o.user_id = r.user_id AND o.run_id = ? WHERE r.user_id = ? AND r.session_id = ? AND r.run_id LIKE 'old-root-%'")
        .bind(&seed).bind(&owner).bind(&session).execute(pool.get()).await.unwrap();
        let start = std::time::Instant::now();
        run_and_settle(&service, &owner, &session, "A healthy next request", false).await;
        eprintln!(
            "healthy admission and settlement with {history} retired openings: {:?}",
            start.elapsed()
        );
        let (probe, authority) =
            abandon_input(&service, &owner, &session, "next admission probe").await;
        let scope: String = sqlx::query_scalar(
            "SELECT context_recovery_scope FROM agent_runs WHERE user_id = ? AND run_id = ?",
        )
        .bind(&owner)
        .bind(&probe)
        .fetch_one(pool.get())
        .await
        .unwrap();
        let coordinator = astra_services::DatabaseSessionContextCoordinator::new(pool.clone());
        let queries = RecoverySql::default();
        let subscriber =
            tracing::Dispatch::new(tracing_subscriber::registry().with(queries.clone()));
        let plan = coordinator
            .plan_uncommitted_run_inputs(&authority)
            .with_subscriber(subscriber)
            .await
            .unwrap();
        assert!(
            plan.is_empty(),
            "retired history must not become input recovery"
        );
        let sql = queries
            .0
            .lock()
            .unwrap()
            .iter()
            .find(|sql| sql.contains("AS stored_bytes"))
            .expect("capture the actual recovery metadata read")
            .clone();
        let (base_rows, recovery_rows, current_rows) = recovery_scan_rows(
            &pool,
            &sql,
            &[&owner, &probe, &session, &owner, &session, &scope],
        )
        .await;
        // 恢复范围和当前 Run 的唯一键各允许一次定位。两侧均不应扫描已完成的历史。
        assert!(
            base_rows <= 2 && recovery_rows <= 1 && current_rows <= 1,
            "history={history}: base={base_rows}, recovery={recovery_rows}, current={current_rows}"
        );
        eprintln!(
            "retired={history} recovery_base_rows={base_rows} recovery_index_rows={recovery_rows} current_index_rows={current_rows}"
        );
        let captured = requests.lock().await;
        let messages = captured.last().unwrap()["messages"].as_array().unwrap();
        assert!(
            messages
                .iter()
                .any(|m| m["content"] == "A healthy next request")
        );
        assert!(
            !messages
                .iter()
                .filter_map(|m| m["content"].as_str())
                .any(|content| content.contains("interrupted_run_input_recovery.v1"))
        );
        crate::server::run::cleanup_run_session_fixture(&pool, &owner, &session).await;
    }
}

#[tokio::test]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn db_input_recovery_reserves_capacity_before_decoding_openings() {
    let pool = setup_lifecycle_run_db_it().await;
    let owner = Uuid::new_v4().to_string();
    let session = Uuid::new_v4().to_string();
    crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
    let service = db_backed_test_service(&pool, "capacity-history-pod");
    let (source, _) = abandon_input(&service, &owner, &session, &"x".repeat(32 * 1024)).await;
    // Invalid JSON is a body-decode failure; admission must reject capacity first.
    sqlx::query("UPDATE agent_run_openings SET opening_events_json = CONCAT(opening_events_json, '!') WHERE user_id = ? AND run_id = ?")
        .bind(&owner).bind(&source).execute(pool.get()).await.unwrap();
    let capacity = astra_services::AdmissionWork {
        resident_bytes: 550_000,
        context_tokens: u64::MAX,
        provider_slots: 1,
        cpu_units: u64::MAX,
        io_bytes: u64::MAX,
    };
    let service = service.with_admission_limits(astra_services::WeightedAdmissionLimits {
        global: capacity,
        per_owner: capacity,
    });
    let mut request = test_request("Continue");
    request.session_id = Some(session.clone());
    let admitted = ok(service.create_run(owner.clone(), request).await);
    assert_eq!(admitted.session_id, session);
    assert_eq!(admitted.status, STATUS_FAILED);
    let events = ok(service
        .stream_run_live(
            admitted.run_id.clone(),
            owner.clone(),
            0,
            RunAttachmentMode::Follow,
        )
        .await);
    let events = crate::server::run::handlers::transform_stream_run_events_for_client(
        &admitted.run_id,
        events.events,
    );
    let terminal = events
        .iter()
        .find(|event| event["type"] == "run_finished")
        .expect("the admitted run must record its capacity failure");
    assert_eq!(terminal["run_id"], admitted.run_id);
    assert_eq!(terminal["status"], STATUS_FAILED);
    assert_eq!(
        terminal["error_code"],
        "weighted_session_admission_rejected"
    );
    crate::server::run::cleanup_run_session_fixture(&pool, &owner, &session).await;
}
