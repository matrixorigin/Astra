use super::*;
use astra_services::event_ingestion::{EventIngestionWorker, IngestionConfig, IngestionSender};
use astra_services::session_journal::{JournalEvent, JournalEventType, TurnEventBuffer};
use astra_turn_types::*;

fn trace(session: &str, run: &str, id: &str) -> JournalEvent {
    let observation = SemanticJudgmentObservationV1 {
        schema_version: 1,
        correlation: SemanticJudgmentCorrelationV1 {
            run_id: run.into(),
            turn: 1,
            round: 1,
            owner_generation: Some(7),
            evaluation_span_id: id.into(),
            invocation: SemanticJudgmentInvocationV1::Unavailable,
        },
        fact: SemanticJudgmentFactV1 {
            stage: RequestJudgmentStageV1::Initial,
            result: RequestJudgmentResultV1::Invalid {
                reason: SemanticJudgmentInvalidV1::MalformedJson,
            },
        },
    };
    astra_services::semantic_judgment_observation::semantic_judgment_trace(id, &observation, 100)
        .unwrap()
        .session_id(Some(session))
        .turn(Some(1))
        .build()
}

fn state_for(owner: &str, session: &str, run: &str, events: &[JournalEvent]) -> AgenticLoopState {
    let mut state = test_service().build_initial_state(
        owner,
        &test_request("trace fixture"),
        session,
        run,
        None,
        None,
        None,
    );
    let mut buffer = TurnEventBuffer::begin_turn(Some(session), 1);
    for event in events {
        buffer.record(event.clone());
    }
    state.turn_event_buffer = Some(buffer);
    state.current_run_owner_generation = Some(7);
    state.owner_user_id = Some(owner.into());
    // These fixtures model an explain run, the only kind that uploads spans.
    state.telemetry.trace_span_ingestion = true;
    state
}

#[tokio::test]
#[serial_test::serial(session_journal_dir)]
async fn locked_journal_does_not_block_trace_delivery_or_other_sessions() {
    use astra_services::session_journal::{JournalDirGuard, JournalWriter};
    let dir = tempfile::tempdir().unwrap();
    let _guard = JournalDirGuard::new(dir.path());
    let writer = JournalWriter::for_user("owner", "busy").unwrap();
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(writer.path())
        .unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    // Bound a regression that blocks this test's sole Tokio thread.
    let (unlock, wait) = std::sync::mpsc::channel();
    let watchdog = std::thread::spawn(move || {
        let _ = wait.recv_timeout(std::time::Duration::from_secs(5));
        drop(lock);
    });
    let (sender, mut received) = IngestionSender::for_tests(8);
    let mut state = state_for("owner", "busy", "run", &[trace("busy", "run", "first")]);
    let flush =
        flush_turn_observability(&mut state, "owner", "busy", false, Some(&sender), Some(7));
    tokio::pin!(flush);
    tokio::select! {
        biased;
        _ = &mut flush => panic!("the locked journal must still be pending"),
        event = received.recv() => assert_eq!(event.unwrap().session_id, "busy"),
    }
    let other = trace("other", "peer", "second");
    persist_turn_diagnostics_journal("peer", "other", other).await;
    assert!(
        JournalWriter::for_user("peer", "other")
            .unwrap()
            .path()
            .is_file()
    );
    unlock.send(()).unwrap();
    watchdog.join().unwrap();
    flush.await;
    assert!(writer.path().metadata().unwrap().len() > 0);
    assert!(received.try_recv().is_err());
}

#[tokio::test]
#[serial_test::serial(session_journal_dir)]
async fn trace_flush_owner_session_scope_replay_and_local_independence() {
    let dir = tempfile::tempdir().unwrap();
    let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
    let (sender, mut receiver) = IngestionSender::for_tests(64);
    let mut ids = std::collections::HashSet::new();
    for owner in ["owner-a", "owner-b"] {
        for suffix in ["one", "two"] {
            let session = format!("{owner}-{suffix}");
            let event = trace(&session, "run", "same-span");
            let forged_session = trace("foreign-session", "run", "forged-session");
            let mut nontrace = event.clone();
            nontrace.event_type = JournalEventType::LlmRound;
            let mut state = state_for(
                owner,
                &session,
                "run",
                &[event.clone(), forged_session, nontrace],
            );
            flush_turn_observability(&mut state, owner, &session, true, Some(&sender), Some(7))
                .await;
            let actual = receiver.try_recv().unwrap();
            assert_eq!(actual.user_id, owner);
            assert_eq!(actual.session_id, session);
            assert_eq!(actual.metadata.as_ref().unwrap()["partial"], true);
            assert!(receiver.try_recv().is_err());
            assert!(
                ids.insert(actual.event_id.clone()),
                "same span across sessions must not share storage identity"
            );
            let mut replay = state_for(owner, &session, "run", &[event]);
            flush_turn_observability(&mut replay, owner, &session, true, Some(&sender), Some(7))
                .await;
            assert_eq!(receiver.try_recv().unwrap().event_id, actual.event_id);
            let mut stale = state_for(owner, &session, "run", &[trace(&session, "run", "stale")]);
            flush_turn_observability(&mut stale, owner, &session, false, Some(&sender), Some(8))
                .await;
            assert!(receiver.try_recv().is_err());
            assert!(
                stale.turn_event_buffer.as_ref().unwrap().is_empty(),
                "unfenced telemetry still writes locally"
            );
        }
    }
    let mut wrong_owner = state_for(
        "owner-a",
        "private",
        "run",
        &[trace("private", "run", "private")],
    );
    flush_turn_observability(
        &mut wrong_owner,
        "owner-b",
        "private",
        false,
        Some(&sender),
        Some(7),
    )
    .await;
    assert!(receiver.try_recv().is_err());
    assert!(!wrong_owner.turn_event_buffer.as_ref().unwrap().is_empty());
    for sender in [None, Some(IngestionSender::disconnected())] {
        let mut state = state_for("owner-a", "local", "run", &[trace("local", "run", "local")]);
        flush_turn_observability(
            &mut state,
            "owner-a",
            "local",
            false,
            sender.as_ref(),
            Some(7),
        )
        .await;
        assert!(state.turn_event_buffer.as_ref().unwrap().is_empty());
    }
    let (full, mut retained_receiver) = IngestionSender::for_tests(1);
    let filler = astra_services::event_ingestion::IngestionEvent::from_journal_event(
        &trace("full", "run", "filler"),
        "owner-a",
    )
    .unwrap();
    full.enqueue(filler);
    let mut state = state_for(
        "owner-a",
        "full",
        "run",
        &[trace("full", "run", "overflow")],
    );
    flush_turn_observability(&mut state, "owner-a", "full", false, Some(&full), Some(7)).await;
    assert!(state.turn_event_buffer.as_ref().unwrap().is_empty());
    assert!(retained_receiver.try_recv().is_ok());
    assert!(retained_receiver.try_recv().is_err());
}

#[tokio::test]
#[serial_test::serial(session_journal_dir)]
async fn non_explain_flush_persists_tool_terminals_but_keeps_spans_local() {
    use astra_services::event_ingestion::TraceBodyStatus;
    use astra_services::session_journal::{LlmRoundRecord, ToolCallDisposition, ToolCallRecord};

    let dir = tempfile::tempdir().unwrap();
    let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
    let (sender, mut receiver) = IngestionSender::for_tests(16);
    let mut state = state_for("owner", "tools", "run", &[trace("tools", "run", "span")]);
    state.telemetry.trace_span_ingestion = false;
    let mut round = LlmRoundRecord::new(InferencePurpose::PrimaryAgent);
    round.run_id = Some("run".into());
    round.tool_calls = Some(vec![ToolCallRecord {
        tool_call_id: Some("canonical-1".into()),
        provider_tool_call_id: Some("call_1".into()),
        name: "search".into(),
        ok: true,
        disposition: Some(ToolCallDisposition::Executed),
        args_full: Some("{}".into()),
        result_full: Some("[]".into()),
        ..Default::default()
    }]);
    state
        .turn_event_buffer
        .as_mut()
        .unwrap()
        .record_llm_round(round);

    flush_turn_observability(&mut state, "owner", "tools", false, Some(&sender), Some(7)).await;

    let terminal = receiver.try_recv().unwrap();
    assert_eq!(terminal.event_type, "tool_call_completed");
    assert_eq!(terminal.run_id.as_deref(), Some("run"));
    let detail = terminal.tool_call_detail.unwrap();
    assert_eq!(detail.provider_tool_call_id.as_deref(), Some("call_1"));
    assert_eq!(detail.result.status, TraceBodyStatus::Disabled);
    assert!(
        receiver.try_recv().is_err(),
        "trace spans stay local outside explain runs"
    );
    assert!(state.turn_event_buffer.as_ref().unwrap().is_empty());
}

#[tokio::test]
#[serial_test::serial(session_journal_dir)]
async fn trace_flush_failed_local_write_keeps_batch_and_annotation_retry_is_not_exact_replay() {
    let blocked = tempfile::NamedTempFile::new().unwrap();
    let _guard = astra_services::session_journal::JournalDirGuard::new(blocked.path());
    let (sender, mut receiver) = IngestionSender::for_tests(32);
    let mut state = state_for(
        "owner",
        "session",
        "run",
        &[trace("session", "run", "span")],
    );
    flush_turn_observability(
        &mut state,
        "owner",
        "session",
        false,
        Some(&sender),
        Some(7),
    )
    .await;
    let first = receiver.try_recv().unwrap();
    assert!(!state.turn_event_buffer.as_ref().unwrap().is_empty());
    flush_turn_observability(
        &mut state,
        "owner",
        "session",
        false,
        Some(&sender),
        Some(7),
    )
    .await;
    assert_eq!(first.event_id, receiver.try_recv().unwrap().event_id);
    flush_turn_observability(&mut state, "owner", "session", true, Some(&sender), Some(7)).await;
    let partial = receiver.try_recv().unwrap();
    assert_ne!(
        first.event_id, partial.event_id,
        "changed annotations change content-addressed storage identity"
    );
    let first_fact = astra_services::semantic_judgment_observation::decode_semantic_judgment_trace(
        &first.metadata.unwrap().to_string(),
    )
    .unwrap()
    .unwrap();
    let partial_fact =
        astra_services::semantic_judgment_observation::decode_semantic_judgment_trace(
            &partial.metadata.unwrap().to_string(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        first_fact, partial_fact,
        "logical semantic identity is unchanged"
    );
}

#[tokio::test]
#[serial_test::serial(session_journal_dir)]
async fn trace_flush_early_canonical_sink_preserves_historical_generation_and_generic_ids() {
    let dir = tempfile::tempdir().unwrap();
    let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
    let (sender, mut receiver) = IngestionSender::for_tests(32);
    let mut buffer = TurnEventBuffer::begin_turn(Some("session"), 1);
    buffer
        .bind_trace_ingestion("owner", "session", 7, sender.clone(), true)
        .unwrap();
    assert!(
        buffer
            .bind_trace_ingestion("other", "session", 7, sender.clone(), true)
            .is_err()
    );
    assert!(
        buffer
            .bind_trace_ingestion("owner", "session", 8, sender, true)
            .is_err()
    );
    let historical = trace("session", "old-run", "historical");
    buffer.record(historical);
    let mut generic = trace("session", "not-a-run-id", "generic");
    generic
        .metadata
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove("trace_id");
    buffer.record(generic);
    // Same canonical entry used by early error/interruption finalization,
    // without calling the later lifecycle cleanup or requiring terminal CAS.
    buffer
        .flush_for_owner(Some("owner"), "session", true)
        .await
        .unwrap();
    let first = receiver.try_recv().unwrap();
    let fact = astra_services::semantic_judgment_observation::decode_semantic_judgment_trace(
        &first.metadata.unwrap().to_string(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(fact.observation.correlation.owner_generation, Some(7));
    assert_eq!(fact.observation.correlation.run_id, "old-run");
    assert!(
        receiver.try_recv().is_ok(),
        "generic trace IDs are not execution run IDs"
    );
    assert!(receiver.try_recv().is_err());
    buffer
        .flush_for_owner(Some("owner"), "session", false)
        .await
        .unwrap();
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
#[ignore = "requires disposable MatrixOne: ASTRA_TEST_DB_IT=1; writes isolated fixtures"]
#[serial_test::serial(session_journal_dir)]
async fn trace_flush_worker_public_reflect_multi_owner_db() {
    use astra_services::ReflectService;
    assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
    let dir = tempfile::tempdir().unwrap();
    let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
    let settings = MatrixOneSettings::from_env();
    let pool = SharedPool::new(&settings).await.unwrap();
    let (sender, shutdown, _, worker) =
        EventIngestionWorker::spawn(pool.get().clone(), IngestionConfig::default());
    let nonce = uuid::Uuid::new_v4();
    let mut scopes = Vec::new();
    for owner_index in 0..2 {
        for session_index in 0..2 {
            let owner = format!("trace-{nonce}-{owner_index}");
            let session = format!("trace-{nonce}-{owner_index}-{session_index}");
            crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
            scopes.push((owner, session));
        }
    }
    scopes.swap(1, 2);
    // Interleave all owners/sessions; replay an identical interrupted batch.
    for (owner, session) in &scopes {
        let events = (0..3)
            .map(|i| trace(session, session, &format!("evaluation-{i}")))
            .collect::<Vec<_>>();
        // Journal timestamps are part of storage identity; use the exact
        // same batch for the replay, not newly produced facts.
        let replay = events;
        let mut state = state_for(owner, session, session, &replay);
        flush_turn_observability(&mut state, owner, session, true, Some(&sender), Some(7)).await;
        let mut state = state_for(owner, session, session, &replay);
        flush_turn_observability(&mut state, owner, session, true, Some(&sender), Some(7)).await;
    }
    shutdown.signal();
    tokio::time::timeout(std::time::Duration::from_secs(30), worker)
        .await
        .unwrap()
        .unwrap();
    let service = astra_services::DatabaseReflectService::new(settings).with_pool(pool.clone());
    let request = astra_services::reflect::ReflectRequest::from_observation_params(
        Some("execution"),
        Some("trace"),
        Some("forensic"),
        Some("session"),
        20,
        "",
    );
    for (owner, session) in &scopes {
        let report = service
            .build_evidence(owner, session, request.clone())
            .await
            .unwrap();
        let capture = report.semantic_judgments.unwrap();
        assert!(capture.capture_incomplete);
        assert_eq!(capture.counts.unwrap().evaluated, 3);
        assert_eq!(capture.observations.len(), 3);
        assert!(
            capture
                .observations
                .iter()
                .all(|o| o.observation.correlation.run_id == *session),
            "same-owner sibling sessions must not bleed into this capture"
        );
        assert!(
            capture
                .observations
                .iter()
                .all(|o| o.observation.correlation.owner_generation == Some(7))
        );
        let wrong_owner = &scopes
            .iter()
            .find(|(candidate, _)| candidate != owner)
            .unwrap()
            .0;
        assert!(
            service
                .build_evidence(wrong_owner, session, request.clone())
                .await
                .is_err()
        );
        let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM agent_events WHERE user_id=? AND session_id=? AND event_type='trace_span'")
            .bind(owner).bind(session).fetch_one(pool.get()).await.unwrap();
        assert_eq!(count.0, 3, "exact prepared replay is storage-idempotent");
        sqlx::query("DELETE FROM agent_events WHERE user_id=? AND session_id=?")
            .bind(owner)
            .bind(session)
            .execute(pool.get())
            .await
            .unwrap();
        crate::server::run::cleanup_run_session_fixture(&pool, owner, session).await;
    }
}

async fn spawn_traced_child(
    engine: &RunEngine,
    mut runtime: ServerSpawnRuntimeContext,
    writer: Arc<dyn TraceEventWriter>,
) -> (Arc<DynamicAgentSpawner>, String, String) {
    use crate::orchestration::{SpawnAgentInput, SpawnAgentOutput};
    let executor = Arc::new(
        ServerSpawnAgentExecutor::new(
            test_settings(),
            test_encryptor(),
            Arc::new(TokioMutex::new(HashMap::new())),
        )
        .with_run_engine(engine.clone()),
    );
    let spawner = Arc::new(
        Arc::try_unwrap(test_dynamic_agent_spawner())
            .ok()
            .unwrap()
            .with_executor(executor.clone())
            .with_trace_writer(writer),
    );
    runtime.execution_contract = Some((
        ExecutionBindingSnapshot::inferred(
            WorkspaceBinding::none(),
            ExecutorBinding::server_control_plane(),
        ),
        astra_turn_types::StopHookObligations::default(),
    ));
    runtime.spawner = Arc::downgrade(&spawner);
    let mut context = test_spawn_context(&runtime.parent_run_id);
    context.trace_context = Some(runtime.trace_context.clone());
    assert!(executor.set_runtime_context(runtime).await);
    let SpawnAgentOutput::Launched {
        agent_id, run_id, ..
    } = spawner
        .spawn(
            SpawnAgentInput {
                agent_type: "explore".into(),
                prompt: "review".into(),
                description: "review".into(),
                ..Default::default()
            },
            &context,
        )
        .await
        .unwrap();
    (spawner, agent_id, run_id)
}

#[tokio::test(start_paused = true)]
async fn spawned_trace_waits_for_child_admission_and_keeps_model_configuration() {
    struct Capture(tokio::sync::mpsc::UnboundedSender<(tokio::time::Instant, TraceEvent)>);
    #[async_trait]
    impl TraceEventWriter for Capture {
        async fn write(
            &self,
            event: TraceEvent,
        ) -> Result<(), astra_turn_core::trace_event::TraceWriteError> {
            if event.event_type == "agent_spawned" {
                self.0.send((tokio::time::Instant::now(), event)).unwrap();
                // 模拟慢写入，子 Run 不需要等到 Trace 写入超时才能完成。
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }
    let delay = Duration::from_secs(3);
    let engine = RunEngine::new(Arc::new(
        FaultInjectedRunStateStore::new(&[], &[]).with_run_start_ack_delay(delay),
    ));
    let model = test_admitted_model_execution();
    start_model_bound_test_parent(&engine, "root", "user-a", "session-1", &model).await;
    // 两个运行时上下文都能完成准备，只有第一个父 Run 在持久层存在。
    for parent in ["root", "missing-parent"] {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let start = tokio::time::Instant::now();
        let (spawner, agent, run) = spawn_traced_child(
            &engine,
            test_spawn_runtime_context(parent, "user-a"),
            Arc::new(Capture(tx)),
        )
        .await;
        let status = spawner
            .wait_for_agent(&agent, delay + Duration::from_secs(2))
            .await;
        assert!(status.is_some(), "{parent}");
        tokio::task::yield_now().await;
        let child = engine.load_run("user-a", &run).await.unwrap();
        if parent == "root" {
            assert!(child.is_some(), "{status:?}");
            let (submitted, event) = rx.try_recv().expect("admitted child spawn");
            assert!(
                submitted >= start + delay,
                "trace was submitted before admission"
            );
            assert_eq!(event.run_id.as_deref(), Some(run.as_str()));
            assert_eq!(event.parent_run_id.as_deref(), Some(parent));
            assert_eq!(
                event.metadata["model_configuration"]["prepared_selection"]["offering_id"],
                model.offering_id
            );
        } else {
            assert!(child.is_none());
        }
        assert!(rx.try_recv().is_err(), "duplicate or unadmitted spawn");
    }
}

#[tokio::test]
#[ignore = "需要独立 MatrixOne 和 ASTRA_TEST_DB_IT=1"]
async fn db_spawned_trace_inherits_the_admitted_child_tenant() {
    let pool = setup_lifecycle_run_db_it().await;
    let key = test_encryptor();
    let user = format!("provider_authorized:moi:{}", Uuid::new_v4());
    let session = Uuid::new_v4().to_string();
    let parent = Uuid::new_v4().to_string();
    let tenant = Uuid::new_v4().to_string();
    let owner = astra_services::runs::ProviderRunOwner {
        provider_id: "moi".into(),
        provider_scope_id: tenant.clone(),
    };
    let proof = key.sign_provider_session_scope(&user, &session, "moi", &tenant);
    sqlx::query(
        "INSERT INTO agent_sessions (user_id, session_id, tenant_id, metadata) VALUES (?, ?, ?, ?)",
    )
    .bind(&user)
    .bind(&session)
    .bind(&tenant)
    .bind(json!({(astra_services::auth::session::PROVIDER_SCOPE_PROOF_KEY):proof}).to_string())
    .execute(pool.get())
    .await
    .unwrap();
    let engine = RunEngine::new(Arc::new(
        DatabaseRunStateStore::new(pool.clone())
            .with_owner_pod_id("spawn-trace-test")
            .with_scope_encryptor(key),
    ));
    let model = test_admitted_model_execution();
    engine
        .start_run_with_context(
            &parent,
            &user,
            &session,
            crate::server::run::engine::RunStartContext {
                provider_run_owner: Some(owner.clone()),
                model_identity_admitted: true,
                model_selection: Some(ModelSelection {
                    offering_id: model.offering_id.clone(),
                }),
                resolved_model_selection: Some(ResolvedModelSelection {
                    offering_id: model.offering_id.clone(),
                    model_name: model.model_name.clone(),
                    source_identity: None,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut runtime = test_spawn_runtime_context(&parent, &user);
    runtime.session_id = session.clone();
    runtime.trace_context = server_trace_context(&user, &session, &parent, 1);
    runtime.provider_run_owner = Some(owner);
    let writer = DatabaseTraceEventWriter::new(pool.settings().clone()).with_pool(pool.clone());
    let (spawner, agent, run) = spawn_traced_child(&engine, runtime, Arc::new(writer)).await;
    assert!(
        spawner
            .wait_for_agent(&agent, Duration::from_secs(20))
            .await
            .is_some()
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row: Option<(String, String)> = sqlx::query_as(
                "SELECT e.tenant_id, CAST(e.metadata AS CHAR) FROM agent_events e
                 JOIN agent_runs r ON r.run_id=e.run_id AND r.tenant_id=e.tenant_id
                   AND r.session_id=e.session_id AND r.user_id=e.user_id
                 WHERE e.user_id=? AND e.session_id=? AND e.run_id=? AND e.parent_run_id=?
                   AND e.event_type='agent_spawned'",
            )
            .bind(&user)
            .bind(&session)
            .bind(&run)
            .bind(&parent)
            .fetch_optional(pool.get())
            .await
            .unwrap();
            if let Some((actual, metadata)) = row {
                assert_eq!(actual, tenant);
                let metadata: Value = serde_json::from_str(&metadata).unwrap();
                assert_eq!(
                    metadata["model_configuration"]["prepared_selection"]["offering_id"],
                    model.offering_id
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("scoped spawn trace");
    cleanup_lifecycle_run_fixture(&pool, &user, &run).await;
    cleanup_lifecycle_run_fixture(&pool, &user, &parent).await;
    sqlx::query("DELETE FROM agent_events WHERE user_id=? AND session_id=?")
        .bind(&user)
        .bind(&session)
        .execute(pool.get())
        .await
        .unwrap();
    crate::server::run::cleanup_run_session_fixture(&pool, &user, &session).await;
}

#[tokio::test]
#[ignore = "requires disposable MatrixOne and ASTRA_TEST_DB_IT=1"]
#[serial_test::serial(session_journal_dir)]
async fn db_trace_multi_turn_reconciles_stream_provider_and_storage() {
    use axum::{Json, Router, extract::State, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    const MALFORMED: &str = r#"{"names":["incomplete"#;
    async fn respond(
        State(calls): State<Arc<AtomicUsize>>,
        Json(request): Json<Value>,
    ) -> axum::response::Response {
        let message = match calls.fetch_add(1, Ordering::SeqCst) {
            0 => json!({"role":"assistant","content":"Checking tools.","tool_calls":[
                {"id":"lookup-a","type":"function","function":{"name":"tool_search","arguments":r#"{"names":["introspect"]}"#}},
                {"id":"lookup-b","type":"function","function":{"name":"tool_search","arguments":r#"{"names":["reflect"]}"#}},
                {"id":"lookup-c","type":"function","function":{"name":"tool_search","arguments":MALFORMED}},
                {"id":"lookup-d","type":"function","function":{"name":"tool_search","arguments":"{}"}}
            ]}),
            1 => json!({"role":"assistant","content":"Both lookups returned."}),
            _ => json!({"role":"assistant","content":"Follow-up complete."}),
        };
        native_work_provider_response(&request, 100, message)
    }
    let dir = tempfile::tempdir().unwrap();
    let _journal = astra_services::session_journal::JournalDirGuard::new(dir.path());
    let pool = setup_lifecycle_run_db_it().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route("/v1/chat/completions", post(respond))
        .with_state(calls.clone());
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let _provider = TerminalTestLlm {
        base_url: base_url.clone(),
        requests: calls.clone(),
        server: tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        }),
    };
    let owner = format!("provider_authorized:moi:{}", Uuid::new_v4());
    let session = Uuid::new_v4().to_string();
    let tenant = Uuid::new_v4().to_string();
    let key = test_encryptor();
    let proof = key.sign_provider_session_scope(&owner, &session, "moi", &tenant);
    sqlx::query(
        "INSERT INTO agent_sessions (user_id,session_id,tenant_id,metadata) VALUES (?,?,?,?)",
    )
    .bind(&owner)
    .bind(&session)
    .bind(&tenant)
    .bind(
        json!({
            (astra_services::auth::session::PROVIDER_SCOPE_PROOF_KEY):proof,
            "trace_model_input": true,
        })
        .to_string(),
    )
    .execute(pool.get())
    .await
    .unwrap();
    let (sender, shutdown, _, worker) = EventIngestionWorker::spawn(
        pool.get().clone(),
        IngestionConfig {
            trace_bodies: true,
            ..Default::default()
        },
    );
    let store = DatabaseRunStateStore::new(pool.clone())
        .with_owner_pod_id("trace-journey")
        .with_scope_encryptor(key.clone());
    let service = AgenticRunLifecycleService::new(
        pool.settings().clone(),
        key,
        Arc::new(TokioMutex::new(HashMap::new())),
        RunEngine::new(Arc::new(store)),
    )
    .with_pool(pool.clone())
    .with_model_service(Arc::new(ActiveTestModelService::new(base_url)))
    .with_trace_ingestion(Some(sender.clone()));
    let mut runs = Vec::new();
    let mut kinds = std::collections::BTreeSet::new();
    for prompt in [
        "Look up introspect and reflect.",
        "Confirm the preceding results.",
    ] {
        if !runs.is_empty() {
            // Revoke projection for the follow-up without changing the workspace binding.
            sqlx::query("UPDATE agent_sessions SET metadata=? WHERE user_id=? AND session_id=?")
                .bind(
                    json!({
                        (astra_services::auth::session::PROVIDER_SCOPE_PROOF_KEY):proof,
                        "trace_model_input": false,
                    })
                    .to_string(),
                )
                .bind(&owner)
                .bind(&session)
                .execute(pool.get())
                .await
                .unwrap();
        }
        let mut request = prepared_test_request(prompt);
        request.session_id = Some(session.clone());
        request.provider_runtime_authorized = true;
        request.admitted_model_execution = None;
        request.runtime_auth = Some(RuntimeAuthRequest {
            authorization: format!("Bearer {}", Uuid::new_v4()),
        });
        request.capability_descriptors =
            Some(astra_services::runs::RuntimeCapabilityDescriptorsRequest {
                model_gateway: Some(test_runtime_descriptor(
                    "trace-test-gateway",
                    "model_gateway",
                    &format!("{}/chat/completions", _provider.base_url),
                )),
                ..Default::default()
            });
        request.provider_run_owner = Some(astra_services::runs::ProviderRunOwner {
            provider_id: "moi".into(),
            provider_scope_id: tenant.clone(),
        });
        let mut stream = ok(service.stream_chat(owner.clone(), request).await);
        let mut events = stream.event_rx.take().unwrap();
        tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(event) = events.recv().await {
                let kind = event["type"].as_str().unwrap_or_default();
                assert_ne!(kind, "run_error");
                kinds.insert(kind.to_owned());
            }
        })
        .await
        .expect("stream closes");
        assert!(
            service
                .drain_background_tasks_with_checkpoint(Duration::from_secs(60), false)
                .await
        );
        runs.push(stream.run_id);
    }
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();
    assert!(
        kinds.contains("turn_complete"),
        "stream event types: {kinds:?}"
    );
    let scoped:Vec<String>=sqlx::query_scalar("SELECT DISTINCT e.run_id FROM agent_events e JOIN agent_runs r ON r.user_id=e.user_id AND r.session_id=e.session_id AND r.run_id=e.run_id AND r.tenant_id=e.tenant_id WHERE e.user_id=? AND e.session_id=? AND e.tenant_id=? AND e.event_type='model_invocation'")
        .bind(&owner).bind(&session).bind(&tenant).fetch_all(pool.get()).await.unwrap();
    assert!(
        runs.iter().all(|id| scoped.contains(id)),
        "model events inherit the admitted workspace"
    );
    let inputs: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT e.run_id,m.input_status,m.input_delta
         FROM agent_model_call_details m JOIN agent_events e
           ON e.user_id=m.user_id AND e.session_id=m.session_id AND e.event_id=m.event_id
         WHERE e.user_id=? AND e.session_id=?",
    )
    .bind(&owner)
    .bind(&session)
    .fetch_all(pool.get())
    .await
    .unwrap();
    assert!(
        runs.iter()
            .all(|id| inputs.iter().any(|(run, _, _)| run == id))
    );
    for (run, status, delta) in inputs {
        if run == runs[0] {
            assert_eq!(status, "available");
            assert!(delta.is_some());
        } else {
            assert_eq!(run, runs[1]);
            assert_eq!(status, "disabled");
            assert!(delta.is_none());
        }
    }
    let coverage:Vec<(String,String,i64,i64)>=sqlx::query_as("SELECT run_id,delivery_status,expected_models,expected_tools FROM agent_run_trace_coverage WHERE user_id=? AND session_id=? ORDER BY expected_tools DESC")
        .bind(&owner).bind(&session).fetch_all(pool.get()).await.unwrap();
    assert_eq!(
        coverage,
        vec![
            (runs[0].clone(), "complete".into(), 2, 4),
            (runs[1].clone(), "complete".into(), 1, 0)
        ],
        "stream event types: {kinds:?}"
    );
    let requests:Vec<(String,i32,i32)>=sqlx::query_as("SELECT e.run_id,a.attempt_index,a.http_status FROM agent_events e JOIN agent_model_attempts a ON e.user_id=a.user_id AND e.session_id=a.session_id AND e.event_id=a.invocation_event_id WHERE e.user_id=? AND e.session_id=? ORDER BY e.created_at")
        .bind(&owner).bind(&session).fetch_all(pool.get()).await.unwrap();
    assert_eq!(requests.len(), calls.load(Ordering::SeqCst));
    assert_eq!(
        requests,
        vec![
            (runs[0].clone(), 0, 200),
            (runs[0].clone(), 0, 200),
            (runs[1].clone(), 0, 200)
        ]
    );
    use sqlx::Row;
    let tools = sqlx::query(
        "SELECT t.provider_tool_call_id, t.arguments, t.arguments_status, t.arguments_bytes,
                t.failure_stage, t.result_status, m.finish_reason
         FROM agent_tool_call_details t JOIN agent_events e
           ON e.user_id=t.user_id AND e.session_id=t.session_id AND e.event_id=t.event_id
         JOIN agent_model_call_details m
           ON m.user_id=e.user_id AND m.session_id=e.session_id AND m.event_id=e.parent_event_id
         WHERE e.user_id=? AND e.session_id=? ORDER BY t.provider_tool_call_id",
    )
    .bind(&owner)
    .bind(&session)
    .fetch_all(pool.get())
    .await
    .unwrap();
    assert_eq!(tools.len(), 4);
    for (row, id) in tools
        .iter()
        .zip(["lookup-a", "lookup-b", "lookup-c", "lookup-d"])
    {
        assert_eq!(row.get::<String, _>("provider_tool_call_id"), id);
        assert_eq!(row.get::<String, _>("result_status"), "available");
        assert_eq!(row.get::<String, _>("finish_reason"), "tool_calls");
    }
    for (row, name) in tools.iter().zip(["introspect", "reflect"]) {
        let args = row.get::<String, _>("arguments");
        assert_eq!(
            serde_json::from_str::<Value>(&args).unwrap()["names"],
            json!([name])
        );
    }
    let malformed = &tools[2];
    assert_eq!(
        malformed.get::<String, _>("failure_stage"),
        "argument_validation"
    );
    assert_eq!(malformed.get::<Option<String>, _>("arguments"), None);
    assert_eq!(
        malformed.get::<String, _>("arguments_status"),
        "not_captured"
    );
    assert_eq!(
        malformed.get::<i64, _>("arguments_bytes"),
        MALFORMED.len() as i64
    );
    let empty = &tools[3];
    assert_eq!(empty.get::<String, _>("arguments"), "{}");
    assert_eq!(empty.get::<String, _>("arguments_status"), "available");
    assert_eq!(empty.get::<i64, _>("arguments_bytes"), 2);
    let projected: Vec<String> = sqlx::query_scalar(
        "SELECT t.provider_tool_call_id FROM agent_tool_call_details t
         WHERE t.user_id=? AND t.session_id=? AND
         (t.model_result_status='same_as_result' OR (t.model_result_status='available' AND t.model_result IS NOT NULL))
         ORDER BY t.provider_tool_call_id")
        .bind(&owner).bind(&session).fetch_all(pool.get()).await.unwrap();
    assert_eq!(projected, ["lookup-a", "lookup-b", "lookup-c", "lookup-d"]);
}

// Opt-in capacity probe. Use the same synthetic streaming endpoint, session
// store and run lifecycle in every tier. Only aggregate times leave the test.
fn trace_bench_config() -> Option<(String, usize)> {
    let tier = std::env::var("ASTRA_TRACE_BENCH").ok()?;
    assert!(matches!(
        tier.as_str(),
        "off" | "facts" | "input" | "full" | "mixed"
    ));
    let samples = std::env::var("ASTRA_TRACE_SAMPLES").map_or(100, |v| v.parse().unwrap());
    assert!(samples > 0);
    Some((tier, samples))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit ASTRA_TRACE_BENCH tier plus a disposable MatrixOne"]
#[serial_test::serial(session_journal_dir)]
async fn db_call_capture_capacity() {
    if let Some((tier, samples)) = trace_bench_config() {
        exercise_call_capture(
            &tier,
            samples,
            &[("short", 0, 1, 1), ("long", 0, 1, 2048), ("tools", 6, 1, 1)],
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "explicit ASTRA_TRACE_BENCH tier plus a disposable MatrixOne"]
#[serial_test::serial(session_journal_dir)]
async fn db_call_capture_capacity_multi_user() {
    let Some((tier, samples)) = trace_bench_config() else {
        return;
    };
    let parallel = std::env::var("ASTRA_TRACE_CONCURRENCY").map_or(32, |v| v.parse().unwrap());
    assert!(parallel > 0);
    exercise_call_capture(
        &tier,
        samples,
        &[
            ("concurrent-tools", 6, parallel, 1),
            ("concurrent", 0, parallel, 1),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires disposable MatrixOne and ASTRA_TEST_DB_IT=1"]
#[serial_test::serial(session_journal_dir)]
async fn db_repeated_tool_terminals_keep_the_issuing_model() {
    exercise_call_capture("facts", 1, &[("tools", 6, 1, 1)]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires disposable MatrixOne and ASTRA_TEST_DB_IT=1"]
#[serial_test::serial(session_journal_dir)]
async fn db_trace_model_input_is_independent_of_diagnostic_capture() {
    for tier in [
        "input",
        "diagnostic",
        "full",
        "bodies",
        "malformed",
        "blocked",
    ] {
        exercise_call_capture(tier, 1, &[("short", 0, 1, 1)]).await;
    }
}

fn search_request(id: &str, name: &str) -> Value {
    json!({"id": id, "type": "function", "function": {
        "name": name, "arguments": r#"{"names":["introspect"]}"#
    }})
}

async fn trace_tool_provider(calls: Vec<Value>) -> TerminalTestLlm {
    use axum::{Json, Router, extract::State, routing::post};
    async fn respond(
        State(calls): State<Arc<Vec<Value>>>,
        Json(request): Json<Value>,
    ) -> axum::response::Response {
        let has_result = request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "tool");
        let message = if !calls.is_empty() && !has_result {
            json!({"role":"assistant","content":"Looking up tools.","tool_calls":calls.as_ref()})
        } else {
            json!({"role":"assistant","content":"Complete."})
        };
        native_work_provider_response(&request, 100, message)
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router = Router::new()
        .route("/v1/chat/completions", post(respond))
        .with_state(Arc::new(calls));
    TerminalTestLlm {
        base_url: format!("http://{}/v1", listener.local_addr().unwrap()),
        requests: Default::default(),
        server: tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        }),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires disposable MatrixOne and ASTRA_TEST_DB_IT=1"]
#[serial_test::serial(session_journal_dir)]
async fn db_trace_reconciles_original_provider_batch_even_without_a_tool_round() {
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let _journal = astra_services::session_journal::JournalDirGuard::new(dir.path());
    let pool = setup_lifecycle_run_db_it().await;
    let offered = |id: &str| search_request(id, "tool_search");
    let unlisted = |id: &str| search_request(id, "not_offered");
    // Valid, distinct IDs can also fail before a single terminal is produced.
    let oversized = (0..5)
        .map(|i| {
            let mut call = offered(&format!("large-{i}"));
            let size = astra_core::runtime_limits::MAX_CANONICAL_CONTEXT_SEGMENT_BYTES as usize / 5;
            call["function"]["arguments"] = json!(json!({"names":["x".repeat(size)]}).to_string());
            call
        })
        .collect();
    for (calls, missing, failed) in [
        (
            vec![unlisted("a"), offered("b"), unlisted("c"), offered("d")],
            0,
            false,
        ),
        (vec![unlisted("a"), unlisted("b")], 0, false),
        (vec![search_request("a", ""), offered("b")], 1, false),
        (vec![offered("a"), offered("a")], 2, true),
        (vec![offered("a"), offered("")], 2, true),
        (vec![offered("a"), offered(&"x".repeat(513))], 2, true),
        (oversized, 5, true),
    ] {
        let expected = calls
            .iter()
            .map(|call| {
                let id = call["id"]
                    .as_str()
                    .filter(|id| !id.is_empty() && id.len() <= 512);
                json!({"provider_tool_call_id":id, "name":call["function"]["name"]})
            })
            .collect::<Vec<_>>();
        let provider = trace_tool_provider(calls).await;
        let (sender, shutdown, _, worker) = EventIngestionWorker::spawn(
            pool.get().clone(),
            IngestionConfig {
                trace_all_runs: true,
                ..Default::default()
            },
        );
        let service = db_backed_test_service(&pool, "trace-requests")
            .with_model_service(Arc::new(ActiveTestModelService::new(
                provider.base_url.clone(),
            )))
            .with_trace_ingestion(Some(sender.clone()));
        let owner = Uuid::new_v4().to_string();
        let session = Uuid::new_v4().to_string();
        crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
        let mut request = test_request("Look up tools.");
        request.session_id = Some(session.clone());
        let mut stream = ok(service.stream_chat(owner.clone(), request).await);
        let mut events = stream.event_rx.take().unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while events.recv().await.is_some() {}
        })
        .await
        .unwrap();
        assert!(
            service
                .drain_background_tasks_with_checkpoint(Duration::from_secs(30), false)
                .await
        );
        shutdown.signal();
        sender.shutdown();
        worker.await.unwrap();

        let (run, delivery, count, rejected): (String, String, i64, i64) = sqlx::query_as(
            "SELECT r.status, c.delivery_status, c.expected_tools, c.rejected
             FROM agent_run_trace_coverage c JOIN agent_runs r
             ON r.user_id=c.user_id AND r.session_id=c.session_id AND r.run_id=c.run_id
             WHERE c.user_id=? AND c.session_id=? AND c.run_id=?",
        )
        .bind(&owner)
        .bind(&session)
        .bind(&stream.run_id)
        .fetch_one(pool.get())
        .await
        .unwrap();
        assert_eq!(run, if failed { "failed" } else { "completed" });
        assert_eq!(
            delivery,
            if missing == 0 {
                "complete"
            } else {
                "incomplete"
            }
        );
        assert_eq!((count, rejected), (expected.len() as i64, missing));
        let (id, recorded): (String, String) = sqlx::query_as(
            "SELECT event_id,tool_calls FROM agent_model_call_details
             WHERE user_id=? AND session_id=? AND tool_call_count>0",
        )
        .bind(&owner)
        .bind(&session)
        .fetch_one(pool.get())
        .await
        .unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<Value>>(&recorded).unwrap(),
            expected
        );
        let parents: Vec<Option<String>> = sqlx::query_scalar(
            "SELECT e.parent_event_id FROM agent_events e JOIN agent_tool_call_details t
             ON e.user_id=t.user_id AND e.session_id=t.session_id AND e.event_id=t.event_id
             WHERE e.user_id=? AND e.session_id=?",
        )
        .bind(&owner)
        .bind(&session)
        .fetch_all(pool.get())
        .await
        .unwrap();
        assert_eq!(parents, vec![Some(id); (count - missing) as usize]);
    }
}

async fn exercise_call_capture(
    tier: &str,
    samples: usize,
    scenarios: &[(&str, usize, usize, usize)],
) {
    use std::time::{Duration, Instant};
    fn quantiles(mut times: Vec<u128>) -> [u128; 3] {
        times.sort_unstable();
        [50, 95, 99].map(|p| times[(times.len() * p).div_ceil(100) - 1])
    }

    let dir = tempfile::tempdir().unwrap();
    let _journal = astra_services::session_journal::JournalDirGuard::new(dir.path());
    // Use the configured pool. The ordinary DB fixture caps it at eight.
    let pool = SharedPool::new(lifecycle_run_db_settings().await)
        .await
        .unwrap();
    let metadata = match tier {
        "off" | "mixed" | "facts" | "bodies" => None,
        "input" | "blocked" => Some(json!({"trace_model_input":true,"full_llm_capture":false})),
        "diagnostic" => Some(json!({"full_llm_capture":true})),
        "full" => Some(json!({"trace_model_input":true,"full_llm_capture":true})),
        "malformed" => Some(json!({"trace_model_input":"true"})),
        _ => panic!("unknown capture tier"),
    };
    let bodies = !matches!(tier, "off" | "mixed" | "facts" | "blocked");
    for &(scenario, tools, parallel, repeats) in scenarios {
        let calls = (0..tools)
            .map(|i| search_request(&format!("probe-{i}"), "tool_search"))
            .collect();
        let provider = trace_tool_provider(calls).await;
        let (sender, shutdown, stats, worker) = EventIngestionWorker::spawn(
            pool.get().clone(),
            IngestionConfig {
                trace_all_runs: !matches!(tier, "off" | "mixed"),
                trace_bodies: bodies,
                ..Default::default()
            },
        );
        let service = Arc::new(
            db_backed_test_service(&pool, "trace-capacity")
                .with_model_service(Arc::new(ActiveTestModelService::new(
                    provider.base_url.clone(),
                )))
                .with_trace_ingestion(Some(sender.clone())),
        );
        let prefix = uuid::Uuid::new_v4().simple().to_string();
        let owners = format!("{prefix}-%");
        let mut cases = Vec::with_capacity(samples);
        for i in 0..samples {
            let owner = format!("{prefix}-{i}");
            let session = uuid::Uuid::new_v4().to_string();
            crate::server::run::insert_active_run_session_fixture(&pool, &owner, &session).await;
            if let Some(metadata) = &metadata {
                sqlx::query(
                    "UPDATE agent_sessions SET metadata=? WHERE user_id=? AND session_id=?",
                )
                .bind(metadata.to_string())
                .bind(&owner)
                .bind(&session)
                .execute(pool.get())
                .await
                .unwrap();
            }
            let mut request = test_request(&"Read this synthetic text. ".repeat(repeats));
            request.session_id = Some(session);
            request.explain = tier == "mixed" && i % 4 == 0;
            cases.push((owner, request));
        }
        let mut tasks = tokio::task::JoinSet::new();
        let mut first = Vec::new();
        let mut elapsed = Vec::new();
        let start = Instant::now();
        for (user, request) in cases {
            let svc = service.clone();
            tasks.spawn(async move {
                let clock = Instant::now();
                let mut stream = ok(svc.stream_chat(user, request).await);
                let mut events = stream.event_rx.take().unwrap();
                let mut delta = None;
                let mut complete = None;
                while let Some(event) = events.recv().await {
                    match event["type"].as_str() {
                        Some("text_delta") => {
                            delta.get_or_insert(clock.elapsed().as_micros());
                        }
                        Some("turn_complete") => {
                            complete = Some(clock.elapsed().as_micros());
                        }
                        Some("run_error") => panic!("probe Run failed"),
                        _ => {}
                    }
                }
                (
                    delta.expect("first token"),
                    complete.expect("turn completion"),
                )
            });
            if tasks.len() == parallel {
                let (a, b) = tasks.join_next().await.unwrap().unwrap();
                first.push(a);
                elapsed.push(b);
            }
        }
        while let Some(task) = tasks.join_next().await {
            let (a, b) = task.unwrap();
            first.push(a);
            elapsed.push(b);
        }
        let foreground_us = start.elapsed().as_micros();
        assert!(
            service
                .drain_background_tasks_with_checkpoint(Duration::from_secs(60), false)
                .await
        );
        shutdown.signal();
        sender.shutdown();
        worker.await.unwrap();
        let wall_us = start.elapsed().as_micros();
        let (models, bytes, inputs): (i64, i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), CAST(COALESCE(SUM(COALESCE(LENGTH(input_delta),0)
             + COALESCE(LENGTH(output_text),0)),0) AS SIGNED), COUNT(input_delta)
             FROM agent_model_call_details WHERE user_id LIKE ?",
        )
        .bind(&owners)
        .fetch_one(pool.get())
        .await
        .unwrap();
        let (calls, tool_bytes): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), CAST(COALESCE(SUM(COALESCE(LENGTH(t.arguments),0)
                + COALESCE(LENGTH(t.result),0) + COALESCE(LENGTH(t.model_result),0)),0) AS SIGNED)
             FROM agent_tool_call_details t WHERE t.user_id LIKE ?",
        )
        .bind(&owners)
        .fetch_one(pool.get())
        .await
        .unwrap();
        let (attempts, wire): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), CAST(COALESCE(SUM(wire_bytes),0) AS SIGNED)
             FROM agent_model_attempts WHERE user_id LIKE ?",
        )
        .bind(&owners)
        .fetch_one(pool.get())
        .await
        .unwrap();
        let (receipts, complete): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), COUNT(CASE WHEN delivery_status='complete' THEN 1 END)
             FROM agent_run_trace_coverage WHERE user_id LIKE ?",
        )
        .bind(&owners)
        .fetch_one(pool.get())
        .await
        .unwrap();
        let stats = stats.lock().unwrap().clone();
        println!(
            "TRACE_PROBE tier={tier} scenario={scenario} n={samples} parallel={parallel} ttft_us={:?} end_us={:?} foreground_us={foreground_us} wall_us={wall_us} receipts={receipts} complete={complete} models={models} tools={calls} attempts={attempts} inputs={inputs} body_bytes={} wire_bytes={wire} delivery_p99_ms={:?} max_dispatch_age_us={} max_attempt_us={} max_settle_us={} max_write_us={} peak_db={} flushes={} batched_receipts={} errors={}",
            quantiles(first),
            quantiles(elapsed),
            bytes + tool_bytes,
            stats.enqueue_to_terminal_percentile_ms(0.99),
            stats.max_dispatch_age.as_micros(),
            stats.max_batch_attempt.as_micros(),
            stats.max_coverage_settlement.as_micros(),
            stats.max_coverage_write.as_micros(),
            stats.db_attempts_peak,
            stats.flush_count,
            stats.coverage_in_batch,
            stats.errors,
        );
        let expected = match tier {
            "off" => 0,
            "mixed" => samples.div_ceil(4),
            _ => samples,
        } as i64;
        assert_eq!(stats.errors, 0, "ingestion error: {:?}", stats.last_error);
        assert_eq!(receipts, expected);
        assert_eq!(complete, expected);
        assert_eq!(models, expected * if tools == 0 { 1 } else { 2 });
        assert_eq!(attempts, models);
        assert_eq!(calls, expected * tools as i64);
        if !bodies {
            assert_eq!(bytes + tool_bytes, 0, "{tier}");
        }
        if tools != 0 && tier != "off" {
            // Delivery counts alone cannot detect a detached suppression.
            // Each Run reuses the same provider ids, so match within Run and session.
            let links: Vec<(String, String, String, String)> = sqlx::query_as(
                "SELECT e.run_id, t.provider_tool_call_id, t.disposition, m.tool_calls
                 FROM agent_tool_call_details t JOIN agent_events e
                   ON e.user_id=t.user_id AND e.session_id=t.session_id AND e.event_id=t.event_id
                 JOIN agent_events p ON p.user_id=e.user_id AND p.session_id=e.session_id
                   AND p.run_id=e.run_id AND p.event_id=e.parent_event_id
                 JOIN agent_model_call_details m
                   ON m.user_id=p.user_id AND m.session_id=p.session_id AND m.event_id=p.event_id
                 WHERE t.user_id LIKE ? ORDER BY e.run_id,t.provider_tool_call_id",
            )
            .bind(&owners)
            .fetch_all(pool.get())
            .await
            .unwrap();
            assert_eq!(
                links.len() as i64,
                calls,
                "every terminal must resolve to its issuer"
            );
            for group in links.chunk_by(|a, b| a.0 == b.0) {
                assert_eq!(group.len(), tools);
                for (i, (_, provider_id, disposition, requested)) in group.iter().enumerate() {
                    let requested: Value = serde_json::from_str(requested).unwrap();
                    assert_eq!(provider_id, &format!("probe-{i}"));
                    assert_eq!(requested[i]["provider_tool_call_id"], *provider_id);
                    assert_eq!(disposition, if i < 3 { "executed" } else { "suppressed" });
                }
            }
        }
        let project_input = matches!(tier, "input" | "full");
        assert_eq!(inputs, if project_input { models } else { 0 }, "{tier}");
        if scenario == "short" && tier != "off" {
            let (input, output): (Option<String>, Option<String>) = sqlx::query_as(
                "SELECT input_delta, output_text FROM agent_model_call_details WHERE user_id LIKE ?",
            )
            .bind(&owners)
            .fetch_one(pool.get())
            .await
            .unwrap();
            assert_eq!(output.as_deref(), bodies.then_some("Complete."), "{tier}");
            if let Some(input) = input {
                let delta: Value = serde_json::from_str(&input).unwrap();
                assert_eq!(delta["projection"], "pre_client_v1");
                assert!(delta["request"]["messages"].is_array());
            }
            let diagnostic: Option<String> = sqlx::query_scalar(
                "SELECT artifact_kind FROM session_artifacts
                 WHERE user_id LIKE ? AND artifact_kind='llm_capture' LIMIT 1",
            )
            .bind(&owners)
            .fetch_optional(pool.get())
            .await
            .unwrap();
            assert_eq!(
                diagnostic.as_deref(),
                matches!(tier, "diagnostic" | "full").then_some("llm_capture"),
                "{tier}"
            );
        }
    }
}

#[test]
fn executed_empty_result_survives_the_real_journal_projection() {
    use astra_services::event_ingestion::{ToolCallDetail, TraceBodyStatus};
    let record = astra_turn_core::headless_tool_journal::journal_record_executed_tool_call(
        "empty".into(),
        None,
        1,
        2,
        "",
        None,
        None,
        Some("{}".into()),
    );
    let detail = ToolCallDetail::from_record(&record, true);
    assert_eq!(detail.result.status, TraceBodyStatus::Available);
    assert_eq!(detail.result.bytes, Some(0));
    assert_eq!(detail.result.text.as_deref(), Some(""));
    assert_eq!(
        ToolCallDetail::from_record(&record, false).result.status,
        TraceBodyStatus::Disabled
    );
}
