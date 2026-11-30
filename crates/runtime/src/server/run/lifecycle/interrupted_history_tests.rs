use super::*;

/// Exercise the real database admission and provider request boundary. The
/// interrupted executor never gets to publish a terminal Context delta.
#[tokio::test]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn db_interrupted_input_reaches_next_provider_and_is_committed_once() {
    use axum::{Router, extract::State, routing::post};

    async fn respond(
        State(requests): State<Arc<TokioMutex<Vec<Value>>>>,
        Json(request): Json<Value>,
    ) -> axum::response::Response {
        requests.lock().await.push(request.clone());
        native_work_provider_response(
            &request,
            100,
            json!({"role":"assistant","content":"The requested report is still pending."}),
        )
    }

    let pool = setup_lifecycle_run_db_it().await;
    let requests = Arc::new(TokioMutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server_requests = requests.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new()
                .route("/v1/chat/completions", post(respond))
                .with_state(server_requests),
        )
        .await
        .unwrap();
    });
    let _provider = TerminalTestLlm {
        base_url: base_url.clone(),
        requests: Arc::new(AtomicUsize::new(0)),
        server,
    };

    for warm_history in [false, true] {
        let owner = Uuid::new_v4().to_string();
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
                    json!({"query":"select:introspect"}),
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
