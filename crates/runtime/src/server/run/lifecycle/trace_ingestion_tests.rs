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

#[test]
#[serial_test::serial(session_journal_dir)]
fn trace_flush_owner_session_scope_replay_and_local_independence() {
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
            flush_turn_observability(&mut state, owner, &session, true, Some(&sender), Some(7));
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
            flush_turn_observability(&mut replay, owner, &session, true, Some(&sender), Some(7));
            assert_eq!(receiver.try_recv().unwrap().event_id, actual.event_id);
            let mut stale = state_for(owner, &session, "run", &[trace(&session, "run", "stale")]);
            flush_turn_observability(&mut stale, owner, &session, false, Some(&sender), Some(8));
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
    );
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
        );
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
    flush_turn_observability(&mut state, "owner-a", "full", false, Some(&full), Some(7));
    assert!(state.turn_event_buffer.as_ref().unwrap().is_empty());
    assert!(retained_receiver.try_recv().is_ok());
    assert!(retained_receiver.try_recv().is_err());
}

#[test]
#[serial_test::serial(session_journal_dir)]
fn non_explain_flush_persists_tool_terminals_but_keeps_spans_local() {
    use astra_services::event_ingestion::ToolCallBodyStatus;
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

    flush_turn_observability(&mut state, "owner", "tools", false, Some(&sender), Some(7));

    let terminal = receiver.try_recv().unwrap();
    assert_eq!(terminal.event_type, "tool_call_completed");
    assert_eq!(terminal.run_id.as_deref(), Some("run"));
    let detail = terminal.tool_call_detail.unwrap();
    assert_eq!(detail.provider_tool_call_id.as_deref(), Some("call_1"));
    assert_eq!(detail.result.status, ToolCallBodyStatus::Disabled);
    assert!(
        receiver.try_recv().is_err(),
        "trace spans stay local outside explain runs"
    );
    assert!(state.turn_event_buffer.as_ref().unwrap().is_empty());
}

#[test]
#[serial_test::serial(session_journal_dir)]
fn trace_flush_failed_local_write_keeps_batch_and_annotation_retry_is_not_exact_replay() {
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
    );
    let first = receiver.try_recv().unwrap();
    assert!(!state.turn_event_buffer.as_ref().unwrap().is_empty());
    flush_turn_observability(
        &mut state,
        "owner",
        "session",
        false,
        Some(&sender),
        Some(7),
    );
    assert_eq!(first.event_id, receiver.try_recv().unwrap().event_id);
    flush_turn_observability(&mut state, "owner", "session", true, Some(&sender), Some(7));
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

#[test]
#[serial_test::serial(session_journal_dir)]
fn trace_flush_early_canonical_sink_preserves_historical_generation_and_generic_ids() {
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
        flush_turn_observability(&mut state, owner, session, true, Some(&sender), Some(7));
        let mut state = state_for(owner, session, session, &replay);
        flush_turn_observability(&mut state, owner, session, true, Some(&sender), Some(7));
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
