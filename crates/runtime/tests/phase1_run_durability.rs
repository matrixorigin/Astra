#[allow(dead_code)]
#[path = "../../services/tests/common/mysql_response_proxy.rs"]
mod mysql_response_proxy;
mod test_support;

use std::sync::Arc;
use std::time::Duration;

use astra_runtime::{
    AppState, AuthLoginRequestData, AuthRefreshRequestData, AuthRegisterRequestData, AuthService,
    AuthTokenRecord, AuthUserRecord, ErrorResponse, HealthChecker, ServiceInfo,
    SessionActivityRecord, SessionCreateRequestData, SessionListFilter, SessionListRecord,
    SessionRecord, SessionService, SessionUpdateRequestData, build_app,
    server::run::engine::RunEngine,
};
use astra_services::runs::{
    DatabaseRunStateStore, DurableRunRecord, RunStateStore, SSE_HEARTBEAT_INTERVAL_SECS,
};
use async_trait::async_trait;
use axum::{
    Json, Router,
    body::{self, Body},
    http::{HeaderMap, Request, StatusCode},
};
use serde_json::{Value, json};
use sqlx::Row;
use test_support::{parse_sse_events, require_db_it_env};
use tower::util::ServiceExt;
use uuid::Uuid;

const HTTP_TOKEN: &str = "Bearer phase1-http-token";

fn unsupported_phase1_http_method<T>(method: &str) -> Result<T, (StatusCode, Json<ErrorResponse>)> {
    Err((
        StatusCode::NOT_IMPLEMENTED,
        Json(ErrorResponse::new(format!(
            "phase1_run_durability test mock does not implement {method}"
        ))),
    ))
}

static SHARED_BOOTSTRAP: tokio::sync::OnceCell<astra_core::SharedPool> =
    tokio::sync::OnceCell::const_new();

async fn setup_pool() -> astra_core::SharedPool {
    SHARED_BOOTSTRAP
        .get_or_init(|| async {
            let settings = require_db_it_env();
            let catalog = std::env::var("ASTRA_DATABASE_BOOTSTRAP_CATALOG")
                .unwrap_or_else(|_| "mysql".into());
            astra_services::ensure_core_schema(&settings, &catalog)
                .await
                .expect("ensure_core_schema; is MatrixOne up?");
            astra_core::SharedPool::new(&settings)
                .await
                .expect("SharedPool::new")
        })
        .await
        .clone()
}

async fn insert_session(pool: &astra_core::SharedPool, user_id: &str, session_id: &str) {
    let result = sqlx::query(
        "INSERT INTO agent_sessions
         (session_id, user_id, agent_id, title, status, metadata, created_at, updated_at)
         VALUES (?, ?, 'phase1-agent', 'phase1 durability session', 'active', '{}', NOW(6), NOW(6))",
    )
    .bind(session_id)
    .bind(user_id)
    .execute(pool.get())
    .await;
    if let Err(error) = result {
        panic!(
            "insert_session must establish the durable run admission scope: {error}; pool={:?}",
            pool.stats()
        );
    }
}

fn test_ids() -> (String, String, String) {
    let suffix = Uuid::new_v4();
    (
        format!("run-{suffix}"),
        format!("session-{suffix}"),
        format!("user-{suffix}"),
    )
}

fn durable_record(run_id: &str, session_id: &str, user_id: &str) -> DurableRunRecord {
    DurableRunRecord {
        opening: Default::default(),
        opening_hash: None,
        context_admission_hash: None,
        terminal_receipt_json: None,
        terminal_at: None,
        run_id: run_id.to_string(),
        user_id: user_id.to_string(),
        session_id: session_id.to_string(),
        parent_run_id: None,
        root_run_id: Some(run_id.to_string()),
        ancestor_path: Some(run_id.to_string()),
        depth: 0,
        delegation_id: None,
        agent_id: Some("phase1-agent".to_string()),
        retry_of: None,
        retry_scope: Some("node".to_string()),
        status: "running".to_string(),
        waiting_for: None,
        owner_pod_id: None,
        owner_lease_expires_at: None,
        run_generation: 0,
        last_event_idx: -1,
        last_guidance_event_idx: -1,
        current_checkpoint: None,
        error_code: None,
        error_message: None,

        total_prompt_tokens: 0,
        total_completion_tokens: 0,
        total_tool_calls: 0,
        agent_binding_id: None,
        agent_binding_name: None,
        agent_binding_schema_version: None,
        model_offering_id: None,
        resolved_model_name: None,
        runtime_profile: None,
        start_request_fingerprint: None,
        work_binding: None,
        events: vec![json!({"event_type": "run_started", "data": {}})],
        created_at: chrono::Utc::now().to_rfc3339(),
        updated_at: chrono::Utc::now().to_rfc3339(),
    }
}

#[derive(Clone)]
struct Phase1HttpHealth;

#[async_trait]
impl HealthChecker for Phase1HttpHealth {
    async fn database_healthy(&self) -> bool {
        true
    }
}

#[derive(Clone)]
struct Phase1HttpAuth {
    user_id: String,
}

#[async_trait]
impl AuthService for Phase1HttpAuth {
    async fn current_user(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
        if headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            != Some(HTTP_TOKEN)
        {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(ErrorResponse::new("unauthorized")),
            ));
        }
        Ok(AuthUserRecord {
            user_id: self.user_id.clone(),
            username: "phase1-http".to_string(),
            email: "phase1-http@example.test".to_string(),
            display_name: None,
        })
    }

    async fn register(
        &self,
        _request: AuthRegisterRequestData,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
        unsupported_phase1_http_method("auth.register")
    }

    async fn login(
        &self,
        _request: AuthLoginRequestData,
    ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
        unsupported_phase1_http_method("auth.login")
    }

    async fn refresh(
        &self,
        _request: AuthRefreshRequestData,
    ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
        unsupported_phase1_http_method("auth.refresh")
    }

    async fn logout(
        &self,
        _request: AuthRefreshRequestData,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        unsupported_phase1_http_method("auth.logout")
    }
}

#[derive(Clone)]
struct Phase1HttpSession {
    user_id: String,
}

#[async_trait]
impl SessionService for Phase1HttpSession {
    async fn create_session(
        &self,
        _user_id: String,
        _request: SessionCreateRequestData,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        unsupported_phase1_http_method("sessions.create_session")
    }

    async fn get_session(
        &self,
        session_id: String,
        _user_id: String,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        Ok(SessionRecord {
            session_id,
            user_id: self.user_id.clone(),
            agent_id: Some("phase1-http-agent".to_string()),
            title: Some("phase1 http".to_string()),
            status: "active".to_string(),
            metadata: Default::default(),
            event_count: 0,
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: Some(chrono::Utc::now().to_rfc3339()),
            ended_at: None,
        })
    }

    async fn update_session(
        &self,
        _session_id: String,
        _user_id: String,
        _request: SessionUpdateRequestData,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        unsupported_phase1_http_method("sessions.update_session")
    }

    async fn list_sessions(
        &self,
        _filter: SessionListFilter,
    ) -> Result<SessionListRecord, (StatusCode, Json<ErrorResponse>)> {
        unsupported_phase1_http_method("sessions.list_sessions")
    }

    async fn delete_session(
        &self,
        _session_id: String,
        _user_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        unsupported_phase1_http_method("sessions.delete_session")
    }

    async fn get_session_activity(
        &self,
        _session_id: String,
        _user_id: String,
        _limit: u32,
        _cursor: Option<astra_services::auth::SessionActivityCursor>,
    ) -> Result<SessionActivityRecord, (StatusCode, Json<ErrorResponse>)> {
        unsupported_phase1_http_method("sessions.get_session_activity")
    }
}

fn build_phase1_http_app(
    pool: astra_core::SharedPool,
    user_id: String,
    store: Arc<DatabaseRunStateStore>,
) -> Router {
    let lifecycle = astra_runtime::AgenticRunLifecycleService::new(
        pool.settings().clone(),
        test_support::test_fernet_encryptor("phase1-run-durability-fixture"),
        Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        RunEngine::new(store),
    )
    .with_pool(pool.clone());
    let state = AppState::new(ServiceInfo::default(), Arc::new(Phase1HttpHealth))
        .with_shared_pool(pool)
        .with_auth_service(Arc::new(Phase1HttpAuth {
            user_id: user_id.clone(),
        }))
        .with_session_service(Arc::new(Phase1HttpSession { user_id }))
        .with_run_lifecycle_service(Arc::new(lifecycle));
    build_app(state)
}

async fn http_get_run_stream(app: &Router, run_id: &str, last_index: u32) -> Vec<Value> {
    let request = Request::builder()
        .method("GET")
        .uri(format!(
            "/chat/runs/{run_id}/stream?last_index={last_index}&replay_only=true"
        ))
        .header("authorization", HTTP_TOKEN)
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = body::to_bytes(response.into_body(), 16 * 1024 * 1024)
        .await
        .unwrap();
    parse_sse_events(&String::from_utf8_lossy(&bytes))
}

async fn http_post_user_intent(
    app: &Router,
    run_id: &str,
    key: &str,
    input: Value,
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri(format!("/chat/runs/{run_id}/intents"))
        .header("authorization", HTTP_TOKEN)
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "intent_id": key,
                "delivery": "guide_current_run",
                "input": input
            })
            .to_string(),
        ))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l2_lease_race_has_single_owner() {
    let pool = setup_pool().await;
    let (run_id, session_id, user_id) = test_ids();
    insert_session(&pool, &user_id, &session_id).await;
    let store = DatabaseRunStateStore::new(pool.clone()).with_owner_pod_id("owner-a");
    store
        .insert_run(durable_record(&run_id, &session_id, &user_id))
        .await
        .unwrap();

    let a = DatabaseRunStateStore::new(pool.clone()).with_owner_pod_id("owner-a");
    let b = DatabaseRunStateStore::new(pool).with_owner_pod_id("owner-b");
    let (won_a, won_b) = tokio::join!(
        a.acquire_owner_lease(&user_id, &run_id, "owner-a", Duration::from_secs(30)),
        b.acquire_owner_lease(&user_id, &run_id, "owner-b", Duration::from_secs(30))
    );
    let wins = [won_a.unwrap(), won_b.unwrap()]
        .into_iter()
        .filter(|won| *won)
        .count();
    assert_eq!(wins, 1, "exactly one pod may own a live lease");
}

}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l2_recovery_ignores_live_runs_owned_by_other_pods() {
    let pool = setup_pool().await;
    let (run_id, session_id, user_id) = test_ids();
    insert_session(&pool, &user_id, &session_id).await;
    let owner_a = DatabaseRunStateStore::new(pool.clone()).with_owner_pod_id("owner-a");
    owner_a
        .insert_run(durable_record(&run_id, &session_id, &user_id))
        .await
        .unwrap();

    let owner_b = DatabaseRunStateStore::new(pool.clone()).with_owner_pod_id("owner-b");
    assert!(
        owner_b
            .claim_recoverable_active_runs(16)
            .await
            .unwrap()
            .iter()
            .all(|claim| claim.run.run_id != run_id),
        "startup recovery must not mark another live owner as crashed"
    );

    assert!(
        owner_a
            .claim_recoverable_active_runs(16)
            .await
            .unwrap()
            .iter()
            .any(|claim| claim.run.run_id == run_id),
        "the current owner may recover its own running run"
    );
}

}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l2_event_idx_and_idempotency_use_agent_runs() {
    let pool = setup_pool().await;
    let (run_id, session_id, user_id) = test_ids();
    insert_session(&pool, &user_id, &session_id).await;
    let store = DatabaseRunStateStore::new(pool.clone());
    store
        .insert_run(durable_record(&run_id, &session_id, &user_id))
        .await
        .unwrap();
    store
        .append_event(
            &user_id,
            &session_id,
            &run_id,
            json!({"event_type": "user_input", "idempotency_key": "same-key", "data": {"text": "one"}}),
        )
        .await
        .unwrap();
    store
        .append_event(
            &user_id,
            &session_id,
            &run_id,
            json!({"event_type": "user_input", "idempotency_key": "same-key", "data": {"text": "one"}}),
        )
        .await
        .unwrap();
    store
        .append_event(
            &user_id,
            &session_id,
            &run_id,
            json!({"event_type": "tool_result", "data": {}}),
        )
        .await
        .unwrap();

    let rows = sqlx::query(
        "SELECT event_idx FROM agent_run_events WHERE run_id = ? ORDER BY event_idx ASC",
    )
    .bind(&run_id)
    .fetch_all(pool.get())
    .await
    .unwrap();
    let idx = rows
        .into_iter()
        .map(|row| row.try_get::<i64, _>("event_idx").unwrap())
        .collect::<Vec<_>>();
    assert_eq!(idx, [1, 2]);
    let logical = store.load_run(&user_id, &run_id).await.unwrap().unwrap();
    assert_eq!(logical.events.iter().map(|event| event["index"].as_i64().unwrap()).collect::<Vec<_>>(), [0,1,2]);

    let counter = sqlx::query("SELECT last_event_idx FROM agent_runs WHERE run_id = ?")
        .bind(&run_id)
        .fetch_one(pool.get())
        .await
        .unwrap()
        .try_get::<i64, _>("last_event_idx")
        .unwrap();
    assert_eq!(counter, 2);
}

}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l2_graceful_checkpoint_recovers_as_waiting() {
    let pool = setup_pool().await;
    let (run_id, session_id, user_id) = test_ids();
    insert_session(&pool, &user_id, &session_id).await;
    let store = Arc::new(DatabaseRunStateStore::new(pool));
    store
        .insert_run(durable_record(&run_id, &session_id, &user_id))
        .await
        .unwrap();

    assert!(
        store
            .save_checkpoint(astra_services::runs::RunCheckpointWriteRequest {
                user_id: &user_id,
                expected_session_id: &session_id,
                run_id: &run_id,
                authority: astra_services::runs::CheckpointWriteAuthority::ControlPlane,
                checkpoint_json: &json!({
                    "version": "checkpoint_v1",
                    "graceful": true,
                    "last_batch_id": "batch-1",
                    "extra": {
                        "partial_progress": {
                            "step_index": 1,
                            "total_steps": 3,
                            "resumable_marker": "after-step-1"
                        }
                    }
                })
                .to_string(),
            })
            .await
            .unwrap().is_some()
    );
    assert!(
        store
            .save_checkpoint(astra_services::runs::RunCheckpointWriteRequest { user_id: &user_id, expected_session_id: &session_id, run_id: &run_id, checkpoint_json: r#"{"version":"bad"}"#, authority: astra_services::runs::CheckpointWriteAuthority::ControlPlane })
            .await
            .is_err()
    );

    let engine = RunEngine::new(store);
    let recovered = engine.recover_active_runs().await.unwrap();
    assert!(recovered.iter().any(|run| run.run_id == run_id));
    let loaded = engine.load_run(&user_id, &run_id).await.unwrap().unwrap();
    assert_eq!(loaded.status, "paused");
    assert!(loaded.waiting_for.is_none());
    assert!(loaded.owner_pod_id.is_none());
    assert!(loaded.owner_lease_expires_at.is_none());
    engine
        .start_run(&format!("{run_id}-next"), &user_id, &session_id)
        .await
        .expect("graceful recovery releases admission without waiting for its lease TTL");
    assert!(loaded.events.iter().any(|event| {
        event.get("event_type").and_then(serde_json::Value::as_str)
            == Some("run_interrupted_after_restart")
    }));
}

}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l2_crash_recovery_marks_running_failed() {
    let pool = setup_pool().await;
    let (run_id, session_id, user_id) = test_ids();
    insert_session(&pool, &user_id, &session_id).await;
    let store = Arc::new(DatabaseRunStateStore::new(pool));
    store
        .insert_run(durable_record(&run_id, &session_id, &user_id))
        .await
        .unwrap();

    let engine = RunEngine::new(store);
    let recovered = engine.recover_active_runs().await.unwrap();
    assert!(recovered.iter().any(|run| run.run_id == run_id));
    let loaded = engine.load_run(&user_id, &run_id).await.unwrap().unwrap();
    assert_eq!(loaded.status, "failed");
    assert_eq!(loaded.error_code.as_deref(), Some("crash_recovery"));
    let message = loaded.error_message.as_deref().expect("recovery message");
    assert!(message.contains("interrupted"), "{message}");
    assert!(message.contains("Send a new message"), "{message}");
    let terminal = loaded
        .events
        .iter()
        .find(|event| event["event_type"] == "run_finished")
        .expect("recovery terminal event");
    assert_eq!(terminal["data"]["error_code"], "crash_recovery");
    assert_eq!(terminal["data"]["error_kind"], "unknown");
    assert_eq!(
        terminal["data"]["owner_generation"].as_u64(),
        Some(loaded.run_generation)
    );
    assert_eq!(terminal["data"]["error"], message);
    assert!(loaded.owner_pod_id.is_none());
    assert!(loaded.owner_lease_expires_at.is_none());
    engine
        .start_run(&format!("{run_id}-next"), &user_id, &session_id)
        .await
        .expect("crash recovery releases admission without waiting for its lease TTL");
}

}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l2_recovered_child_releases_admission_after_parent_finishes() {
    let pool = setup_pool().await;
    let (root, session, user) = test_ids();
    insert_session(&pool, &user, &session).await;
    let owner = Arc::new(DatabaseRunStateStore::new(pool.clone()).with_owner_pod_id("live-parent"));
    let engine = RunEngine::new(owner.clone());
    let authority = engine.start_run(&root, &user, &session).await.unwrap();
    let child = format!("{root}-child");
    engine
        .start_run_ext(
            &child,
            &user,
            &session,
            Some(&root),
            Some("child-recovery"),
            Some("worker"),
            None,
        )
        .await
        .unwrap();
    sqlx::query("UPDATE agent_runs SET owner_lease_expires_at = DATE_SUB(NOW(6), INTERVAL 1 SECOND) WHERE user_id = ? AND run_id = ?")
        .bind(&user).bind(&child).execute(pool.get()).await.unwrap();
    let recovery = RunEngine::new(Arc::new(
        DatabaseRunStateStore::new(pool.clone()).with_owner_pod_id("child-recovery"),
    ));
    let recovered = recovery.recover_active_runs().await.unwrap();
    let child_run = recovered.iter().find(|run| run.run_id == child).unwrap();
    assert_eq!(child_run.status, "failed");
    assert!(child_run.owner_pod_id.is_none());
    assert!(child_run.owner_lease_expires_at.is_none());
    let next = format!("{root}-next");
    assert!(
        engine.start_run(&next, &user, &session).await.is_err(),
        "recovery must not release a still-executing parent"
    );
    assert!(
        owner
            .update_run_status_with_events_if_current(
                &user,
                &session,
                &root,
                &["running"],
                Some(authority.owner_generation),
                "completed",
                None,
                None,
                &[]
            )
            .await
            .unwrap()
    );
    assert!(
        engine.start_run(&next, &user, &session).await.is_err(),
        "terminal publication must retain a real executor's lease until it exits"
    );
    assert!(
        owner
            .release_owner_lease(&user, &session, &root, authority.owner_generation)
            .await
            .unwrap()
    );
    engine
        .start_run(&next, &user, &session)
        .await
        .expect("a recovered child's lease must not block the next message");
}
}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l2_retry_scope_contract_holds() {
    let pool = setup_pool().await;
    let (run_id, session_id, user_id) = test_ids();
    insert_session(&pool, &user_id, &session_id).await;
    let store = DatabaseRunStateStore::new(pool.clone());
    let mut record = durable_record(&run_id, &session_id, &user_id);
    record.retry_scope = Some("siblings".to_string());
    store.insert_run(record).await.unwrap();
    let loaded = store.load_run(&user_id, &run_id).await.unwrap().unwrap();
    assert_eq!(loaded.retry_scope.as_deref(), Some("siblings"));

    let mut invalid = durable_record(&format!("{run_id}-invalid"), &session_id, &user_id);
    invalid.retry_scope = Some("branch".to_string());
    assert!(store.insert_run(invalid).await.is_err());


}

}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l2_sse_heartbeat_contract_is_15_seconds() {
    assert_eq!(SSE_HEARTBEAT_INTERVAL_SECS, 15);
}

}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l3_s04_reconnect_replays_monotonic_events() {
    let pool = setup_pool().await;
    let (run_id, session_id, user_id) = test_ids();
    insert_session(&pool, &user_id, &session_id).await;
    let store = DatabaseRunStateStore::new(pool);
    store
        .insert_run(durable_record(&run_id, &session_id, &user_id))
        .await
        .unwrap();
    for idx in 0..17 {
        store
            .append_event(
                &user_id,
                &session_id,
                &run_id,
                json!({"event_type": "text_delta", "data": {"idx": idx}}),
            )
            .await
            .unwrap();
    }
    for idx in 0..2 {
        store
            .append_event(
                &user_id,
                &session_id,
                &run_id,
                json!({"event_type": "approval_decision", "data": {"idx": idx}}),
            )
            .await
            .unwrap();
    }
    let loaded = store.load_run(&user_id, &run_id).await.unwrap().unwrap();
    let indexes = loaded
        .events
        .iter()
        .map(|event| {
            event
                .get("index")
                .and_then(serde_json::Value::as_i64)
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(indexes, (0..20).collect::<Vec<_>>());
}

}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn reconnect_replays_recovery_and_guidance_uses_a_new_run() {
    let pool = setup_pool().await;
    let (run_id, session_id, user_id) = test_ids();
    insert_session(&pool, &user_id, &session_id).await;
    let store_a =
        Arc::new(DatabaseRunStateStore::new(pool.clone()).with_owner_pod_id("phase1-pod-a"));
    store_a
        .insert_run(durable_record(&run_id, &session_id, &user_id))
        .await
        .unwrap();
    assert!(
        store_a
            .acquire_owner_lease(&user_id, &run_id, "phase1-pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    let app = build_phase1_http_app(pool.clone(), user_id.clone(), store_a.clone());

    let mut next_index = 0_u32;
    let mut client_indexes = Vec::new();
    for disconnect in 0..17 {
        store_a
            .append_event(
                &user_id,
                &session_id,
                &run_id,
                json!({"event_type": "text_delta", "data": {"disconnect": disconnect}}),
            )
            .await
            .unwrap();
        let events = http_get_run_stream(&app, &run_id, next_index).await;
        let new_events = events
            .iter()
            .filter_map(|event| event.get("index").and_then(Value::as_u64))
            .collect::<Vec<_>>();
        assert_eq!(
            new_events.len(),
            if disconnect == 0 { 2 } else { 1 },
            "each HTTP reconnect should replay only the missing SSE gap"
        );
        client_indexes.extend(new_events.iter().map(|idx| *idx as i64));
        next_index = new_events.last().copied().unwrap() as u32 + 1;
    }

    store_a
        .save_checkpoint(astra_services::runs::RunCheckpointWriteRequest {
            user_id: &user_id,
            expected_session_id: &session_id,
            run_id: &run_id,
            authority: astra_services::runs::CheckpointWriteAuthority::ControlPlane,
            checkpoint_json: &json!({
                "version": "checkpoint_v1",
                "graceful": true,
                "last_batch_id": "batch-17",
                "extra": {
                    "partial_progress": {
                        "step_index": 17,
                        "total_steps": 17,
                        "resumable_marker": "after-reconnect-17"
                    }
                }
            })
            .to_string(),
        })
        .await
        .unwrap()
        .expect("checkpoint was persisted");
    let engine = RunEngine::new(store_a.clone());
    let recovered = engine.recover_active_runs().await.unwrap();
    assert!(recovered.iter().any(|run| run.run_id == run_id));

    let recovered_run = recovered.iter().find(|run| run.run_id == run_id).unwrap();
    assert_eq!(recovered_run.status, "paused");
    assert!(recovered_run.waiting_for.is_none());
    let events = http_get_run_stream(&app, &run_id, next_index).await;
    assert!(
        events.is_empty(),
        "internal recovery facts are not SSE events"
    );
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/chat/runs/{run_id}"))
                .header("authorization", HTTP_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let public_status: Value = serde_json::from_slice(
        &body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(public_status["status"], "paused");
    let (status, _) = http_post_user_intent(
        &app,
        &run_id,
        "rejected-old-run",
        json!({"content": "continue"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let loaded = store_a.load_run(&user_id, &run_id).await.unwrap().unwrap();
    assert_eq!(loaded.status, "paused");
    assert!(loaded.waiting_for.is_none());
    assert_eq!(loaded.events.len(), 19);
    assert_eq!(client_indexes, (0..18).collect::<Vec<_>>());
    assert_eq!(
        loaded.events.last().unwrap()["event_type"],
        "run_interrupted_after_restart"
    );
    assert_eq!(loaded.events.last().unwrap()["index"], 18);
    assert!(
        loaded
            .events
            .iter()
            .all(|event| event["data"]["intent_id"] != "rejected-old-run")
    );

    assert!(loaded.owner_pod_id.is_none());
    assert!(loaded.owner_lease_expires_at.is_none());
    let continuation_id = format!("{run_id}-continuation");
    engine
        .start_run(&continuation_id, &user_id, &session_id)
        .await
        .unwrap();
    for (index, guidance) in ["read before editing", "run focused tests first"]
        .into_iter()
        .enumerate()
    {
        let intent_id = format!("intent-{index}");
        let input = json!({"content": guidance});
        let (status, first) =
            http_post_user_intent(&app, &continuation_id, &intent_id, input.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(first["duplicate"], false);
        assert_eq!(first["event_index"], index + 1);
        let (status, duplicate) =
            http_post_user_intent(&app, &continuation_id, &intent_id, input).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(duplicate["duplicate"], true);
        assert_eq!(duplicate["event_index"], first["event_index"]);
        let events = http_get_run_stream(&app, &continuation_id, index as u32 + 1).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["type"], "user_intent_accepted");
        assert_eq!(events[0]["intent_id"], intent_id);
        assert_eq!(events[0]["index"], index + 1);
    }
    let continuation = store_a
        .load_run(&user_id, &continuation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(continuation.status, "running");
    assert!(continuation.waiting_for.is_none());
    assert_eq!(continuation.events.len(), 3);
}

}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn l3_s10_retry_scope_is_persisted_for_retry_runs() {
    let pool = setup_pool().await;
    let (run_id, session_id, user_id) = test_ids();
    insert_session(&pool, &user_id, &session_id).await;
    let original = format!("{run_id}-original");
    let store = DatabaseRunStateStore::new(pool);
    store
        .insert_run(durable_record(&original, &session_id, &user_id))
        .await
        .unwrap();
    let mut retry = durable_record(&run_id, &session_id, &user_id);
    retry.retry_of = Some(original);
    retry.retry_scope = Some("subtree".to_string());
    retry.depth = 1;
    retry.ancestor_path = Some(format!("{run_id}/child"));
    store.insert_run(retry).await.unwrap();
    let loaded = store.load_run(&user_id, &run_id).await.unwrap().unwrap();
    assert_eq!(loaded.retry_scope.as_deref(), Some("subtree"));
    assert!(loaded.retry_of.is_some());
}
}

shared_db_test! {
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn durable_reads_hide_corrupt_storage() {
    let pool = setup_pool().await;
    for damage in ["healthy", "checkpoint", "opening"] {
        let (run, session, user) = test_ids();
        insert_session(&pool, &user, &session).await;
        let store = Arc::new(DatabaseRunStateStore::new(pool.clone()));
        store.insert_run(durable_record(&run, &session, &user)).await.unwrap();
        if damage == "checkpoint" {
            store.save_checkpoint(astra_services::runs::RunCheckpointWriteRequest {
                user_id: &user, expected_session_id: &session, run_id: &run,
                checkpoint_json: r#"{"version":"checkpoint_v1","graceful":true,"last_batch_id":"preflight"}"#,
                authority: astra_services::runs::CheckpointWriteAuthority::ControlPlane,
            }).await.unwrap().unwrap();
            sqlx::query("UPDATE agent_runs SET current_checkpoint_hash = ? WHERE user_id = ? AND run_id = ?")
                .bind("z".repeat(64)).bind(&user).bind(&run).execute(pool.get()).await.unwrap();
        } else if damage == "opening" {
            sqlx::query("DELETE FROM agent_run_openings WHERE user_id = ? AND run_id = ?")
                .bind(&user).bind(&run).execute(pool.get()).await.unwrap();
        }
        let snapshot = || async {
            sqlx::query_as::<_, (String, i64, i64, Option<String>, i64, i64)>(
                "SELECT status, run_generation, last_event_idx, current_checkpoint_hash,
                    (SELECT COUNT(*) FROM agent_run_events e WHERE e.user_id = r.user_id AND e.run_id = r.run_id),
                    (SELECT COUNT(*) FROM run_checkpoints c WHERE c.user_id = r.user_id AND c.run_id = r.run_id)
                 FROM agent_runs r WHERE user_id = ? AND run_id = ?"
            ).bind(&user).bind(&run).fetch_one(pool.get()).await.unwrap()
        };
        let before = snapshot().await;
        // The Session stub permits the foreign tree request so this also
        // exercises store-level Run filtering; production rejects that Session
        // at its ownership lookup before reaching the Run reader.
        for foreign in [false, true] {
            let app = build_phase1_http_app(pool.clone(), if foreign { format!("foreign-{user}") } else { user.clone() }, store.clone());
            // Both metadata routes share the presentation boundary; concurrent
            // reads must retain ownership filtering without mutating state.
            let request = |path: String| Request::builder().uri(path)
                .header("authorization", HTTP_TOKEN).body(Body::empty()).unwrap();
            let (list, tree) = tokio::join!(
                app.clone().oneshot(request("/runs".into())),
                app.clone().oneshot(request(format!("/sessions/{session}/runs"))),
            );
            for response in [list.unwrap(), tree.unwrap()] {
                let failed = !foreign && damage == "checkpoint";
                assert_eq!(response.status(), if failed { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK });
                let bytes = body::to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                if failed {
                    assert_eq!(body["detail"], "Unable to load this run right now. Please try again later.");
                    assert!(body["error_code"].is_null());
                } else {
                    let runs = body["runs"].as_array().unwrap();
                    assert_eq!(runs.len(), if foreign { 0 } else { 1 });
                    if !foreign { assert_eq!(runs[0]["run_id"], run); }
                }
            }
            let response = app.oneshot(Request::builder().method("POST")
                .uri(format!("/chat/runs/{run}/resume"))
                .header("authorization", HTTP_TOKEN).body(Body::empty()).unwrap()).await.unwrap();
            let expected = if foreign { StatusCode::NOT_FOUND } else if damage == "healthy" { StatusCode::CONFLICT } else { StatusCode::SERVICE_UNAVAILABLE };
            assert_eq!(response.status(), expected, "{damage}, foreign={foreign}");
            let bytes = body::to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
            let wire = String::from_utf8(bytes.to_vec()).unwrap();
            let body: Value = serde_json::from_str(&wire).unwrap();
            for internal in ["agent_runs", "agent_run_openings", "checkpoint_hash", "decode_run_row", "opening_events_json", "projection"] {
                assert!(!wire.contains(internal), "internal detail leaked: {wire}");
            }
            if !foreign && damage != "healthy" {
                assert_eq!(body["detail"], "Unable to load this run right now. Please try again later.");
                assert!(body["error_code"].is_null());
            }
            assert_eq!(snapshot().await, before, "failed resume must not mutate durable state");
        }
        // Restore the deliberately damaged pair before normal Session cleanup.
        if damage == "opening" {
            sqlx::query("INSERT INTO agent_run_openings (user_id,run_id,session_id) VALUES (?,?,?)")
                .bind(&user).bind(&run).bind(&session).execute(pool.get()).await.unwrap();
        }
        use astra_services::auth::session::SessionService;
        astra_services::auth::session::DatabaseSessionService::new(pool.settings().clone()).with_pool(pool.clone())
            .delete_session(session, user).await.unwrap();
    }
}
}

async fn hinted_statuses(
    engine: &RunEngine,
    user: &str,
    run: &str,
    hint: &str,
) -> Vec<Result<Option<astra_runtime::turn::run_control::RunControlStatus>, String>> {
    use astra_runtime::turn::run_control::RunStatusProvider;
    futures_util::future::join_all((0..4).map(|_| async {
        engine
            .control_observation_with_parent_hint(user, run, hint)
            .await
            .map(|observation| observation.status)
    }))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "isolated MatrixOne control semantics"]
async fn control_observation_sees_fresh_cross_engine_parent_changes() {
    use astra_runtime::turn::run_control::RunControlStatus;
    use astra_services::runs::RunStatusCasRequest;

    let observer_pool = setup_pool().await;
    let writer_pool = astra_core::SharedPool::new(observer_pool.settings())
        .await
        .unwrap();
    let observer = RunEngine::new(Arc::new(DatabaseRunStateStore::new(observer_pool.clone())));
    let writer = RunEngine::new(Arc::new(DatabaseRunStateStore::new(writer_pool.clone())));
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let user = format!("obs-qa-u-{nonce}");
    let session = format!("obs-qa-s-{nonce}");
    let root = format!("obs-qa-r-{nonce}");
    let child = format!("obs-qa-c-{nonce}");
    let grandchild = format!("obs-qa-g-{nonce}");
    insert_session(&writer_pool, &user, &session).await;
    let _root_owner = writer.start_run(&root, &user, &session).await.unwrap();
    let _child_owner = writer
        .start_run_ext(
            &child,
            &user,
            &session,
            Some(&root),
            Some("qa-child"),
            Some("qa-agent"),
            None,
        )
        .await
        .unwrap();
    let _grandchild_owner = writer
        .start_run_ext(
            &grandchild,
            &user,
            &session,
            Some(&child),
            Some("qa-grandchild"),
            Some("qa-agent"),
            None,
        )
        .await
        .unwrap();
    for (run, hint) in [(&child, &root), (&grandchild, &child)] {
        for result in hinted_statuses(&observer, &user, run, hint).await {
            assert_eq!(result.unwrap(), None);
        }
    }
    assert_eq!(
        observer
            .check_control_status("different-owner", &child)
            .await
            .unwrap(),
        None
    );
    assert!(
        !writer
            .request_run_cancellation("different-owner", &root)
            .await
            .unwrap()
    );

    assert!(
        writer
            .persist_status_if_current(RunStatusCasRequest {
                user_id: &user,
                expected_session_id: &session,
                run_id: &root,
                status: "paused",
                waiting_for: Some("user_resume"),
                error_message: None,
                expected_statuses: &["running"],
            })
            .await
            .unwrap()
    );
    for (run, hint) in [(&child, &root), (&grandchild, &child)] {
        for result in hinted_statuses(&observer, &user, run, hint).await {
            assert_eq!(result.unwrap(), Some(RunControlStatus::Paused));
        }
    }
    for result in hinted_statuses(&observer, &user, &child, "stale-parent").await {
        assert_eq!(result.unwrap(), Some(RunControlStatus::Paused));
    }
    for result in hinted_statuses(&observer, &user, &child, &"x".repeat(513)).await {
        assert_eq!(result.unwrap(), Some(RunControlStatus::Paused));
    }
    assert!(
        writer
            .persist_status_if_current(RunStatusCasRequest {
                user_id: &user,
                expected_session_id: &session,
                run_id: &root,
                status: "running",
                waiting_for: None,
                error_message: None,
                expected_statuses: &["paused"],
            })
            .await
            .unwrap()
    );
    for (run, hint) in [(&child, &root), (&grandchild, &child)] {
        for result in hinted_statuses(&observer, &user, run, hint).await {
            assert_eq!(result.unwrap(), None);
        }
    }
    assert!(writer.request_run_cancellation(&user, &root).await.unwrap());
    for (run, hint) in [(&child, &root), (&grandchild, &child)] {
        for result in hinted_statuses(&observer, &user, run, hint).await {
            assert_eq!(result.unwrap(), Some(RunControlStatus::Cancelled));
        }
    }
    // Withhold joined responses. An unhinted cancellation must remain
    // observable even behind other owners and same-owner hinted requests.
    use astra_runtime::turn::run_control::RunStatusProvider;
    use mysql_response_proxy::{Boundary, ResponseProxy, proxy_pool_with_limit};
    let other_user = format!("obs-qa-other-u-{nonce}");
    let other_session = format!("obs-qa-other-s-{nonce}");
    let other_root = format!("obs-qa-other-r-{nonce}");
    insert_session(&writer_pool, &other_user, &other_session).await;
    writer
        .start_run(&other_root, &other_user, &other_session)
        .await
        .unwrap();
    assert!(
        writer
            .request_run_cancellation(&other_user, &other_root)
            .await
            .unwrap()
    );
    let guidance_session = format!("obs-qa-guidance-s-{nonce}");
    let guidance_root = format!("obs-qa-guidance-r-{nonce}");
    insert_session(&writer_pool, &other_user, &guidance_session).await;
    writer
        .start_run(&guidance_root, &other_user, &guidance_session)
        .await
        .unwrap();
    writer
        .append_event(
            &other_user,
            &guidance_session,
            &guidance_root,
            json!({"event_type": "user_intent", "id": format!("intent-{nonce}")}),
        )
        .await
        .unwrap();
    let guidance_index = writer
        .check_control_observation(&other_user, &guidance_root)
        .await
        .unwrap()
        .last_guidance_event_idx
        .unwrap();
    assert!(guidance_index >= 0);

    let settings = observer_pool.settings();
    let proxy = ResponseProxy::start(
        settings.host.clone(),
        settings.port,
        Boundary::Rows(b"SELECT requested.ordinal, own.run_id AS run_id"),
    )
    .await;
    let fault_pool = proxy_pool_with_limit(settings, proxy.port, 4).await;
    let fault_engine = RunEngine::new(Arc::new(DatabaseRunStateStore::new(fault_pool.clone())));
    // Repeated timeouts must release connections for subsequent reads.
    for _ in 0..2 {
        let mut children = Vec::new();
        // Hold three joined reads on distinct connections. Rearm before the
        // backlog as well, so a fourth joined read would block the root.
        for _ in 0..3 {
            proxy
                .gate
                .armed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let mut batch = Box::pin(hinted_statuses(&fault_engine, &user, &child, &root));
            assert!(futures_util::poll!(batch.as_mut()).is_pending());
            tokio::time::timeout(Duration::from_secs(5), proxy.gate.received.notified())
                .await
                .expect("joined response was not gated");
            children.push(batch);
        }
        proxy
            .gate
            .armed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // Reach both admission limits with live hinted observations while the
        // joined responses are held. Root control must remain observable.
        let same_owner = (0..=4096)
            .map(|i| (other_user.clone(), format!("same-owner-child-{i}")))
            .collect::<Vec<_>>();
        let other_owners = (0..=8192)
            .map(|i| (format!("obs-backlog-{nonce}-{i}"), format!("child-{i}")))
            .collect::<Vec<_>>();
        let mut pending = Vec::new();
        for backlog in [&same_owner, &other_owners] {
            let mut at_capacity = false;
            for (owner, run) in backlog {
                let mut request = Box::pin(fault_engine.control_observation_with_parent_hint(
                    owner,
                    run,
                    "unused-parent",
                ));
                match futures_util::poll!(request.as_mut()) {
                    std::task::Poll::Pending => pending.push(request),
                    std::task::Poll::Ready(Err(error)) if error.contains("capacity") => {
                        at_capacity = true;
                        break;
                    }
                    other => panic!("unexpected control admission: {other:?}"),
                }
            }
            assert!(at_capacity, "hinted admission must stay bounded");
        }
        let mut other_observation =
            Box::pin(fault_engine.control_observation(&other_user, &other_root));
        let mut guidance_observation =
            Box::pin(fault_engine.control_observation(&other_user, &guidance_root));
        assert!(futures_util::poll!(other_observation.as_mut()).is_pending());
        assert!(futures_util::poll!(guidance_observation.as_mut()).is_pending());
        let (observed, guidance) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(other_observation, guidance_observation)
        })
        .await
        .expect("unhinted roots must not wait for stalled joined workers");
        assert_eq!(observed.unwrap().status, Some(RunControlStatus::Cancelled));
        let guidance = guidance.unwrap();
        assert_eq!(guidance.status, None);
        assert_eq!(guidance.last_guidance_event_idx, Some(guidance_index));
        assert_eq!(guidance.last_event_idx, Some(guidance_index));
        for batch in &mut children {
            assert!(
                futures_util::poll!(batch.as_mut()).is_pending(),
                "root observations must complete before joined queries time out"
            );
        }
        drop(pending);
        for batch in children {
            let observations = tokio::time::timeout(Duration::from_secs(5), batch)
                .await
                .unwrap();
            assert!(
                observations
                    .into_iter()
                    .all(|result| { result.unwrap() == Some(RunControlStatus::Cancelled) })
            );
        }
        proxy
            .gate
            .armed
            .store(false, std::sync::atomic::Ordering::SeqCst);
        proxy.gate.release.notify_waiters();
        for result in hinted_statuses(&fault_engine, &user, &child, &root).await {
            assert_eq!(result.unwrap(), Some(RunControlStatus::Cancelled));
        }
    }
    // A stale hint or deeper child must still use the authoritative
    // ancestor path after recovery, even while joined reads remain unhealthy.
    for (run, hint) in [(&child, "stale-parent"), (&grandchild, child.as_str())] {
        proxy
            .gate
            .armed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut batch = Box::pin(hinted_statuses(&fault_engine, &user, run, hint));
        assert!(futures_util::poll!(batch.as_mut()).is_pending());
        tokio::time::timeout(Duration::from_secs(5), proxy.gate.received.notified())
            .await
            .expect("joined response was not gated");
        let observations = tokio::time::timeout(Duration::from_secs(5), batch)
            .await
            .expect("stale and deep controls must use the existing ancestor path");
        assert!(
            observations
                .into_iter()
                .all(|result| { result.unwrap() == Some(RunControlStatus::Cancelled) })
        );
        proxy
            .gate
            .armed
            .store(false, std::sync::atomic::Ordering::SeqCst);
        proxy.gate.release.notify_waiters();
    }
    fault_pool.close().await;

    // A joined attempt and its recovery must not extend a caller's deadline
    // while an unrelated checkout exhausts the actual database pool.
    let mut saturated_settings = observer_pool.settings().clone();
    saturated_settings.db_pool_max_connections = 1;
    saturated_settings.db_pool_min_connections = 0;
    let saturated_pool = astra_core::SharedPool::new(&saturated_settings)
        .await
        .unwrap();
    let held_connection = saturated_pool.get().acquire().await.unwrap();
    let saturated_engine =
        RunEngine::new(Arc::new(DatabaseRunStateStore::new(saturated_pool.clone())));
    let blocked = tokio::time::timeout(
        Duration::from_secs(5),
        hinted_statuses(&saturated_engine, &user, &child, &root),
    )
    .await
    .expect("pool exhaustion must respect the original request budget");
    assert!(
        blocked
            .into_iter()
            .all(|result| result.unwrap_err().contains("timed out"))
    );
    drop(held_connection);
    assert_eq!(
        saturated_engine
            .check_control_status(&user, &child)
            .await
            .unwrap(),
        Some(RunControlStatus::Cancelled),
    );
    saturated_pool.close().await;

    sqlx::query("DELETE FROM agent_runs WHERE user_id=? AND run_id=?")
        .bind(&user)
        .bind(&root)
        .execute(writer_pool.get())
        .await
        .unwrap();
    for (run, hint) in [(&child, &root), (&grandchild, &child)] {
        for result in hinted_statuses(&observer, &user, run, hint).await {
            assert!(result.is_err(), "missing ancestor must fail closed");
        }
    }
    for table in [
        "agent_run_events",
        "agent_run_openings",
        "agent_runs",
        "agent_session_lifecycle_fences",
        "agent_sessions",
    ] {
        let sql = format!("DELETE FROM {table} WHERE user_id=?");
        for owner in [&user, &other_user] {
            sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
                .bind(owner)
                .execute(writer_pool.get())
                .await
                .unwrap();
        }
    }
    writer_pool.close().await;
}
