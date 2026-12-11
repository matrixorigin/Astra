//! Session lifecycle must not create memory work; explicit tools keep their authority.
use astra_core::{JwtSettings, MatrixOneSettings, MemoriaSettings, SharedPool};
use astra_memoria::MemoriaPort;
use astra_runtime::turn::cloud::memoria_compact::UserScopedMemoriaPort;
use astra_runtime::{AppState, HealthChecker, ServiceInfo, build_app};
use astra_services::{
    AuthService, DatabaseAuthService, DatabaseSessionService, FernetTokenEncryptor,
    auth::{AuthLoginRequestData, AuthRegisterRequestData},
};
use async_trait::async_trait;
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::Query,
    http::{HeaderMap, Request, StatusCode},
    routing::post,
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tower::ServiceExt;

#[path = "../../services/tests/common/isolated_database.rs"]
mod isolated_database;

struct Healthy;
#[async_trait]
impl HealthChecker for Healthy {
    async fn database_healthy(&self) -> bool {
        true
    }
}

async fn request(
    app: Router,
    token: &str,
    method: &str,
    path: &str,
    body: Value,
) -> (StatusCode, Value) {
    let response = app
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1_000_000).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
#[ignore = "requires isolated ASTRA_TEST_DATABASE and ASTRA_TEST_DB_IT=1"]
async fn session_lifecycle_never_enqueues_memory_but_explicit_tool_can_remember() {
    let settings = MatrixOneSettings::from_env();
    isolated_database::require_isolated_database(&settings.database);
    astra_services::storage::ensure_core_schema(&settings, "mysql")
        .await
        .unwrap();
    let pool = SharedPool::new(&settings).await.unwrap();
    astra_services::resource_governor::DatabaseResourceGovernor::new(pool.clone())
        .ensure_tables()
        .await
        .unwrap();
    let calls: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let captured = calls.clone();
    let listed: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let listed_rows = listed.clone();
    let list_calls = Arc::new(AtomicUsize::new(0));
    let observed_lists = list_calls.clone();
    let list_queries = Arc::new(Mutex::new(Vec::new()));
    let observed_queries = list_queries.clone();
    let recall_queries = Arc::new(Mutex::new(Vec::new()));
    let observed_recalls = recall_queries.clone();
    let backend = Router::new().route(
        "/v1/memories",
        post(move |headers: HeaderMap, Json(body): Json<Value>| {
            let captured = captured.clone();
            async move {
                assert_eq!(headers["authorization"], "Memoria-Owner fixture-memory-key");
                let owner = headers["x-user-id"].to_str().unwrap().to_owned();
                captured.lock().unwrap().push((owner, body));
                Json(json!({"memory_id":"explicit-memory"}))
            }
        })
        .get(
            move |headers: HeaderMap,
                  Query(query): Query<std::collections::HashMap<String, String>>| {
                let rows = listed_rows.clone();
                let count = observed_lists.clone();
                let queries = observed_queries.clone();
                async move {
                    assert_eq!(headers["authorization"], "Memoria-Owner fixture-memory-key");
                    assert_eq!(
                        query.get("memory_type").map(String::as_str),
                        Some("working")
                    );
                    count.fetch_add(1, Ordering::SeqCst);
                    let subject = query.get("subject_id").cloned();
                    queries.lock().unwrap().push(query);
                    let rows = rows.lock().unwrap();
                    let items = rows.iter().filter(|row| subject.as_ref().is_none_or(|subject|
                        row.get("subject_id").and_then(Value::as_str) == Some(subject)
                    )).cloned().collect::<Vec<_>>();
                    Json(json!({"items":items, "next_cursor":null}))
                }
            },
        ),
    ).route("/v1/memories/retrieve", post(move |Json(body): Json<Value>| {
        let recalls = observed_recalls.clone();
        async move {
            let explained = body["explain"] == "basic";
            recalls.lock().unwrap().push(body);
            Json(if explained {
                json!({"results":[], "explain":{"reason":"ranked"}})
            } else {
                json!({"memories":[]})
            })
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_url = format!("http://{}", listener.local_addr().unwrap());
    let backend_task = tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    let auth = Arc::new(
        DatabaseAuthService::new(
            settings.clone(),
            JwtSettings {
                secret_key: "fixture-jwt-secret".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 15,
                refresh_token_expire_days: 7,
            },
        )
        .with_pool(pool.clone())
        .with_encryptor(FernetTokenEncryptor::new("fixture-token-encryption").unwrap())
        .with_memoria_settings(&MemoriaSettings {
            base_url: backend_url.clone(),
            master_key: Some("fixture-memory-key".into()),
            self_hosted_master_access: true,
            issuer: None,
            web_url: None,
        })
        .unwrap(),
    );
    let username = format!("memory_{}", uuid::Uuid::new_v4().simple());
    let user = auth
        .register(AuthRegisterRequestData {
            username: username.clone(),
            email: format!("{username}@example.test"),
            password: "fixture-passphrase".into(),
            display_name: None,
        })
        .await
        .unwrap();
    let tokens = auth
        .login(AuthLoginRequestData {
            username,
            password: "fixture-passphrase".into(),
        })
        .await
        .unwrap();
    let sessions = Arc::new(DatabaseSessionService::new(settings).with_pool(pool.clone()));
    let app = build_app(
        AppState::new(ServiceInfo::default(), Arc::new(Healthy))
            .with_shared_pool(pool.clone())
            .with_auth_service(auth.clone())
            .with_session_service(sessions)
            .with_memoria_config(backend_url.clone(), Some("fixture-memory-key".into()))
            .with_self_hosted_memoria_fallback(true),
    );
    let (status, first) = request(
        app.clone(),
        &tokens.access_token,
        "POST",
        "/sessions",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let first = first["session_id"].as_str().unwrap();
    let (status, second) = request(
        app.clone(),
        &tokens.access_token,
        "POST",
        "/sessions",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{second}");
    let second = second["session_id"].as_str().unwrap();
    let (status, closed) = request(
        app.clone(),
        &tokens.access_token,
        "POST",
        &format!("/sessions/{first}/close"),
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{closed}");
    assert_eq!(closed["status"], "closed");
    for (method, suffix) in [("GET", "status"), ("POST", "finalize")] {
        let (status, _) = request(
            app.clone(),
            &tokens.access_token,
            method,
            &format!("/sessions/{second}/memory/{suffix}"),
            json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_session_memory_work WHERE user_id = ?")
            .bind(&user.user_id)
            .fetch_one(pool.get())
            .await
            .unwrap();
    assert_eq!(count, 0);
    assert!(
        calls.lock().unwrap().is_empty(),
        "Session lifecycle contacted memory backend"
    );
    assert_eq!(list_calls.load(Ordering::SeqCst), 0);

    let provider = UserScopedMemoriaPort::template(auth.memoria_credentials().unwrap())
        .with_self_hosted_fallback(backend_url, "fixture-memory-key".into())
        .bind_session(&user.user_id, second)
        .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let tool = astra_runtime::server::runtime_tool_executor::RuntimeToolExecutor::new(
        workspace.path().to_path_buf(),
        user.user_id.clone(),
        second.to_owned(),
        None,
        None,
    )
    .with_memoria_port(provider);
    let result = tool.execute_with_metadata("memory", &json!({
        "action":"remember", "content":"Prefer concise review summaries", "memory_type":"working"
    })).await;
    assert!(!result.is_error, "{}", result.output);
    let receipt: Value = serde_json::from_str(&result.output).unwrap();
    assert_eq!(receipt["memory_id"], "explicit-memory", "{receipt}");
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, user.user_id);
        assert_eq!(calls[0].1["session_id"], second);
    }
    // The Session view uses the ordinary owner- and session-scoped list.
    let encode_snapshot = |turn, text: &str| {
        let snapshot = astra_runtime::session_memory::snapshot::SessionMemorySnapshot {
            schema_version: 2,
            session_id: second.to_owned(),
            updated_turn: turn,
            facts: Default::default(),
            narrative: astra_runtime::session_memory::snapshot::SessionNarrative {
                current_state: vec![text.to_owned()],
                ..Default::default()
            },
        };
        astra_prompts::memory_proto::MemoryEntry::new_layered(
            "session",
            "active",
            text,
            None,
            Some(&serde_json::to_string(&snapshot).unwrap()),
        )
        .encode()
    };
    let rows = vec![
        json!({"memory_id":"old-snapshot", "user_id":user.user_id, "session_id":second,
            "memory_type":"working", "content":encode_snapshot(1, "Old state")}),
        json!({"memory_id":"new-snapshot", "user_id":user.user_id, "session_id":second,
            "memory_type":"working", "content":encode_snapshot(9, "Current corrected state")}),
    ];
    *listed.lock().unwrap() = rows;
    let list_path =
        format!("/memory/list?limit=500&memory_type=working&session_id={second}&branch=main");
    let (status, page) = request(
        app.clone(),
        &tokens.access_token,
        "GET",
        &list_path,
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let memories = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .cloned()
        .map(serde_json::from_value)
        .collect::<Result<Vec<astra_memoria::MemoriaMemory>, _>>()
        .unwrap();
    let (memory, snapshot) =
        astra_runtime::session_memory::snapshot::select_latest_session_memory_snapshot(
            &memories, second,
        )
        .unwrap()
        .unwrap();
    assert_eq!(memory.memory_id, "new-snapshot");
    assert_eq!(snapshot.updated_turn, 9);
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        list_queries.lock().unwrap()[0]
            .get("branch")
            .map(String::as_str),
        Some("main")
    );

    // A generic recall whose query happens to be the old snapshot marker must
    // reach semantic retrieval and keep subject/branch on reconciliation.
    *listed.lock().unwrap() = vec![
        json!({"memory_id":"subject-a", "user_id":user.user_id, "session_id":second,
            "memory_type":"working", "subject_id":"a", "content":"selected"}),
        json!({"memory_id":"subject-b", "user_id":user.user_id, "session_id":second,
            "memory_type":"working", "subject_id":"b", "content":"other"}),
    ];
    let (status, result) = request(
        app.clone(),
        &tokens.access_token,
        "POST",
        "/memory/retrieve",
        json!({
            "query":"[@session/active]", "top_k":5, "session_id":second,
            "session_scope":"only", "memory_types":["working"], "subject_id":"a", "branch":"draft"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["memories"][0]["memory_id"], "subject-a");
    assert_eq!(result["memories"].as_array().unwrap().len(), 1);
    assert_eq!(recall_queries.lock().unwrap()[0]["branch"], "draft");
    {
        let queries = list_queries.lock().unwrap();
        assert_eq!(queries[1].get("subject_id").map(String::as_str), Some("a"));
        assert_eq!(queries[1].get("branch").map(String::as_str), Some("draft"));
    }

    let before = list_calls.load(Ordering::SeqCst);
    let (status, result) = request(app.clone(), &tokens.access_token, "POST", "/memory/retrieve", json!({
        "query":"ordinary", "session_id":second, "session_scope":"only", "memory_types":["semantic"]
    })).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(list_calls.load(Ordering::SeqCst), before);

    let (status, explained) = request(app.clone(), &tokens.access_token, "POST", "/memory/retrieve", json!({
        "query":"ordinary", "session_id":second, "session_scope":"only", "memory_types":["working"], "explain":"basic"
    })).await;
    assert_eq!(status, StatusCode::OK, "{explained}");
    assert_eq!(explained["explain"]["reason"], "ranked");
    assert_eq!(list_calls.load(Ordering::SeqCst), before);

    *listed.lock().unwrap() = vec![json!({
        "memory_id":"foreign-secret-id", "user_id":"another-owner", "session_id":second,
        "memory_type":"working", "content":"foreign-private-state"
    })];
    let (status, error) = request(
        app.clone(),
        &tokens.access_token,
        "GET",
        &list_path,
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{error}");
    assert!(!error.to_string().contains("foreign-"));
    let before = list_calls.load(Ordering::SeqCst);
    let (status, _) = request(
        app,
        &tokens.access_token,
        "GET",
        "/memory/list?limit=5&session_id=missing",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(list_calls.load(Ordering::SeqCst), before);
    backend_task.abort();
    pool.close().await;
}
