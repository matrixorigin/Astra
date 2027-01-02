use astra_core::{JwtSettings, MatrixOneSettings, MemoriaSettings, SharedPool};
use astra_memoria::MemoriaOperationError;
use astra_runtime::{AppState, HealthChecker, MemoriaPort, ServiceInfo, build_app};
use astra_services::{
    AuthService, DatabaseAuthService, FernetTokenEncryptor, auth::AuthRegisterRequestData,
};
use async_trait::async_trait;
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    routing::{get, post},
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

#[derive(Clone, Default)]
struct ReadFixture {
    requests: Arc<Mutex<Vec<(String, String)>>>,
    mode: Arc<Mutex<String>>,
}

impl ReadFixture {
    fn count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    async fn respond(&self, headers: axum::http::HeaderMap) -> (StatusCode, Json<Value>) {
        self.requests.lock().unwrap().push((
            headers["authorization"].to_str().unwrap().into(),
            headers["x-user-id"].to_str().unwrap().into(),
        ));
        let mode = self.mode.lock().unwrap().clone();
        match mode.as_str() {
            "index" => (
                StatusCode::OK,
                Json(json!({"items":[{
                    "user_id":headers["x-user-id"].to_str().unwrap(),
                    "memory_id":"pref", "memory_type":"profile", "content":"Use short answers"
                }],"next_cursor":null})),
            ),
            "unauthorized" => (StatusCode::UNAUTHORIZED, Json(json!({}))),
            "forbidden" => (StatusCode::FORBIDDEN, Json(json!({}))),
            "failed" => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({}))),
            "foreign" => (
                StatusCode::OK,
                Json(json!({"memories":[{
                    "memory_id":"foreign", "content":"private foreign memory",
                    "memory_type":"working", "session_id":"other-session"
                }]})),
            ),
            _ => (StatusCode::OK, Json(json!({"memories":[]}))),
        }
    }
}

struct NoSummary;
#[async_trait]
impl astra_turn_core::cloud_summary::SummaryLlmClient for NoSummary {
    async fn summarize(
        &self,
        _: astra_turn_types::InferencePurpose,
        _: &[Value],
    ) -> Result<astra_turn_core::cloud_summary::SummaryResponse, astra_core::ClassifiedError> {
        panic!("mechanical compaction already recovered enough space")
    }
}

async fn assert_no_summary(port: &dyn MemoriaPort) {
    use astra_runtime::prompts::{CompactConfig, CompactionTier};
    use astra_runtime::turn::cloud::memoria_compact::{
        MemoriaCompactConfig, MemoriaCompactParams, compact_with_memoria,
    };
    // Exercise a real reduction so the read reaches the current grant check.
    let mut history = vec![json!({"role":"user","content":"compare the reports"})];
    for id in ["first", "second"] {
        history.push(json!({"role":"assistant","tool_calls":[{
            "id":id,"type":"function","function":{"name":"read_file","arguments":"{}"}
        }]}));
        history
            .push(json!({"role":"tool","tool_call_id":id,"content":"same evidence ".repeat(500)}));
    }
    let result = compact_with_memoria(
        &history,
        Some("session"),
        &MemoriaCompactConfig {
            min_tokens_for_retrieval: 1,
            ..Default::default()
        },
        &MemoriaCompactParams {
            budget_tokens: 2500,
            tier: CompactionTier::AggressivePrune,
            keep_recent_turns: 4,
            fixed_tokens: 6000,
        },
        Some(port),
        Some(&CompactConfig {
            enable_summary: true,
            summary_min_tier: CompactionTier::AggressivePrune,
            ..Default::default()
        }),
        Some(&NoSummary),
    )
    .await;
    assert!(result.boundary.is_some());
    assert!(result.history_summary.is_none());
}
#[async_trait]
impl HealthChecker for Healthy {
    async fn database_healthy(&self) -> bool {
        true
    }
}

async fn request(
    app: Router,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json");
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    let response = app
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1_000_000).await.unwrap();
    (
        status,
        if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        },
    )
}

#[tokio::test]
#[ignore = "requires isolated ASTRA_TEST_DATABASE and ASTRA_TEST_DB_IT=1"]
async fn public_memoria_auth_uses_one_provider_and_enforces_disconnect() {
    assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
    let db = MatrixOneSettings::from_env();
    isolated_database::require_isolated_database(&db.database);
    astra_services::storage::ensure_core_schema(&db, "mysql")
        .await
        .unwrap();
    let pool = SharedPool::new(&db).await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let owner = format!("http-{}", uuid::Uuid::new_v4());
    let read_calls = calls.clone();
    let store_calls = calls.clone();
    let reads = ReadFixture::default();
    let prompt_reads = reads.clone();
    let typed_reads = reads.clone();
    let app = Router::new()
        .route("/auth/whoami", get(move |headers: axum::http::HeaderMap| {
            let owner = owner.clone();
            async move {
                let key = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("");
                let scopes = if key == "Bearer readonly-key" {
                    vec!["identity:read", "memory:read"]
                } else { vec!["identity:read"] };
                (if key == "Bearer invalid-key" { StatusCode::UNAUTHORIZED } else { StatusCode::OK },
                Json(json!({"user_id":owner, "key_id":key, "is_active":true, "is_master":false,
                    "scope":{"type":"personal","id":owner}, "api_version":"1",
                    "capabilities":["api_key_scopes","memory_filters_v1"], "granted_scopes":scopes})))
            }
        }))
        .route(
            "/v1/profiles/me",
            get(move |headers: axum::http::HeaderMap| {
                read_calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(headers["authorization"], "Bearer readonly-key");
                async { Json(json!({"profile":"from-provider-a"})) }
            }),
        )
        .route(
            "/v1/memories",
            post(move |headers: axum::http::HeaderMap| {
                store_calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(
                    headers["authorization"],
                    "Memoria-Owner self-hosted-fallback-key"
                );
                async { Json(json!({"memory_id":"local-memory"})) }
            }),
        )
        .route("/v1/memories/retrieve", post(move |headers: axum::http::HeaderMap| {
            let reads = prompt_reads.clone();
            async move { reads.respond(headers).await }
        }))
        .route("/v1/memories", get(move |headers: axum::http::HeaderMap| {
            let reads = typed_reads.clone();
            async move { reads.respond(headers).await }
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let provider = MemoriaSettings {
        mode: Default::default(),
        base_url: base.clone(),
        master_key: None,
        self_hosted_master_access: false,
        issuer: None,
        web_url: Some("http://localhost".into()),
    };
    let auth = Arc::new(
        DatabaseAuthService::new(
            db,
            JwtSettings {
                secret_key: "review-http-auth".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 30,
                refresh_token_expire_days: 7,
            },
        )
        .with_pool(pool.clone())
        .with_encryptor(FernetTokenEncryptor::new("review-http-encryption").unwrap())
        .with_memoria_settings(&provider)
        .unwrap(),
    );
    let unbound = astra_runtime::turn::cloud::memoria_compact::UserScopedMemoriaPort::template(
        auth.memoria_credentials().unwrap(),
    );
    assert!(matches!(
        unbound
            .retrieve_scoped_typed("query", "session", 1, &["working"])
            .await,
        Err(MemoriaOperationError::AuthorityUnavailable(_))
    ));
    assert_no_summary(&unbound).await;
    assert!(unbound.resolve_tool_transport(true).await.is_err());
    assert_eq!(reads.count(), 0, "unbound authority never reaches Memoria");
    let local = auth
        .register(AuthRegisterRequestData {
            username: format!("local-{}", uuid::Uuid::new_v4()),
            email: format!("local-{}@example.invalid", uuid::Uuid::new_v4()),
            password: "Local-password-1".into(),
            display_name: None,
        })
        .await
        .unwrap();
    let local_port = astra_runtime::turn::cloud::memoria_compact::UserScopedMemoriaPort::new(
        auth.memoria_credentials().unwrap(),
        local.user_id.clone(),
    )
    .with_self_hosted_fallback(base.clone(), "self-hosted-fallback-key".into());
    assert!(local_port.resolve_tool_transport(true).await.is_ok());
    let write_transport = local_port
        .resolve_tool_transport(true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(write_transport.owner_user_id, local.user_id);
    assert!(write_transport.owner_scoped_master);
    assert!(
        local_port
            .retrieve("local read", None, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reads.requests.lock().unwrap()[0],
        (
            "Memoria-Owner self-hosted-fallback-key".into(),
            local.user_id.clone()
        )
    );
    let local_transport = local_port
        .resolve_tool_transport(true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(local_transport.owner_user_id, local.user_id);
    assert!(local_transport.owner_scoped_master);
    let tool = astra_tools::memoria::MemoriaToolGateway::new(None, None)
        .require_composition_port()
        .with_memoria_port(Arc::new(local_port.clone()));
    let receipt = tool
        .call(
            "remember",
            &json!({"content":"local", "memory_type":"semantic"}),
        )
        .await;
    assert_eq!(
        serde_json::from_str::<Value>(&receipt).unwrap()["memory_id"],
        "local-memory"
    );
    // Even with self-hosted fallback enabled, the persisted scoped binding
    // remains authoritative for its owner and consent mode.
    let app = build_app(
        AppState::new(ServiceInfo::default(), Arc::new(Healthy))
            .with_shared_pool(pool.clone())
            .with_auth_service(auth.clone())
            .with_memoria_config(
                "http://127.0.0.1:1",
                Some("self-hosted-fallback-key".into()),
            )
            .with_self_hosted_memoria_fallback(true),
    );

    let (status, methods) = request(app.clone(), "GET", "/auth/methods", None, json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(methods["memoria"]["authorization_url"], "http://localhost");
    assert_eq!(methods["memoria"]["issuer"], provider.base_url);
    assert_eq!(
        request(
            app.clone(),
            "POST",
            "/auth/memoria",
            None,
            json!({"connection_key":""})
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        request(
            app.clone(),
            "POST",
            "/auth/memoria",
            None,
            json!({"connection_key":"invalid-key"})
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    let (status, login) = request(
        app.clone(),
        "POST",
        "/auth/memoria",
        None,
        json!({"connection_key":"identity-key"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{login}");
    assert_eq!(login["memory_access"], "none");
    assert!(!login.to_string().contains("identity-key"));
    let token = login["access_token"].as_str().unwrap();
    let (status, denied) = request(
        app.clone(),
        "GET",
        "/memory/profile",
        Some(token),
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(denied["error_code"], "memory_consent_denied");
    assert!(
        denied["request_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let cache = astra_memoria::memoria_runtime_state();
    let previous = cache
        .begin_context_lookup(login["user_id"].as_str().unwrap(), "previous")
        .unwrap()
        .bind([1; 32])
        .unwrap();
    let (status, relink) = request(
        app.clone(),
        "POST",
        "/auth/memoria",
        None,
        json!({"connection_key":"readonly-key"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(relink["user_id"], login["user_id"]);
    assert!(!previous.is_current(), "relink replaced the credential");
    let retained_scoped_port =
        astra_runtime::turn::cloud::memoria_compact::UserScopedMemoriaPort::new(
            auth.memoria_credentials().unwrap(),
            login["user_id"].as_str().unwrap().to_string(),
        )
        .with_self_hosted_fallback(base, "self-hosted-fallback-key".into());
    let retained_tool = astra_tools::memoria::MemoriaToolGateway::new(None, None)
        .require_composition_port()
        .with_memoria_port(Arc::new(retained_scoped_port.clone()));
    assert!(
        retained_scoped_port
            .resolve_tool_transport(false)
            .await
            .is_ok()
    );
    assert!(
        retained_scoped_port
            .resolve_tool_transport(true)
            .await
            .is_err()
    );
    assert!(
        retained_scoped_port
            .resolve_tool_transport(true)
            .await
            .is_err()
    );
    let scoped_transport = retained_scoped_port
        .resolve_tool_transport(false)
        .await
        .unwrap()
        .unwrap();
    assert!(!scoped_transport.owner_scoped_master);
    assert_ne!(scoped_transport.owner_user_id, login["user_id"]);
    let user_id = login["user_id"].as_str().unwrap();
    let before = reads.count();
    assert!(retained_scoped_port.bind_owner("other-owner").is_err());
    assert_eq!(reads.count(), before, "owner mismatch must precede HTTP");
    let empty = retained_scoped_port
        .retrieve("query", Some("session"), 1)
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(reads.count(), before + 1);
    assert_eq!(
        reads.requests.lock().unwrap().last().unwrap(),
        &(
            "Bearer readonly-key".into(),
            scoped_transport.owner_user_id.clone()
        )
    );
    for mode in ["unauthorized", "forbidden", "failed"] {
        *reads.mode.lock().unwrap() = mode.into();
        let before = reads.count();
        assert!(
            retained_scoped_port
                .retrieve("query", Some("session"), 1)
                .await
                .is_err()
        );
        assert_eq!(reads.count(), before + 1);
    }
    *reads.mode.lock().unwrap() = "foreign".into();
    let error = retained_scoped_port
        .retrieve_scoped_typed("query", "session", 1, &["working"])
        .await
        .unwrap_err();
    assert!(matches!(error, MemoriaOperationError::Failed(_)));
    assert!(!error.to_string().contains("private foreign memory"));
    *reads.mode.lock().unwrap() = String::new();
    // Change persisted consent while retaining the port. Neither fallback nor
    // an earlier successful write admission may override the current binding.
    let metadata: String = sqlx::query_scalar("SELECT CAST(metadata AS CHAR) FROM auth_tokens WHERE type = 'memoria_connection' AND provider = 'memoria' AND scope_user_id = ?")
        .bind(user_id).fetch_one(pool.get()).await.unwrap();
    let mut changed: Value = serde_json::from_str(&metadata).unwrap();
    changed["memory_access"] = json!("read_write");
    sqlx::query("UPDATE auth_tokens SET metadata = ? WHERE type = 'memoria_connection' AND provider = 'memoria' AND scope_user_id = ?")
        .bind(changed.to_string()).bind(user_id).execute(pool.get()).await.unwrap();
    assert!(
        retained_scoped_port
            .retrieve("read-write", None, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        retained_scoped_port
            .resolve_tool_transport(true)
            .await
            .is_ok()
    );
    changed["memory_access"] = json!("none");
    sqlx::query("UPDATE auth_tokens SET metadata = ? WHERE type = 'memoria_connection' AND provider = 'memoria' AND scope_user_id = ?")
        .bind(changed.to_string()).bind(user_id).execute(pool.get()).await.unwrap();
    let before = reads.count();
    let writes_before = calls.load(Ordering::SeqCst);
    assert!(
        retained_scoped_port
            .resolve_tool_transport(true)
            .await
            .is_err()
    );
    assert!(matches!(
        retained_scoped_port.retrieve("revoked", None, 1).await,
        Err(MemoriaOperationError::Disabled(_))
    ));
    assert_no_summary(&retained_scoped_port).await;
    let denial = retained_tool
        .call("remember", &json!({"content":"revoked after admission"}))
        .await;
    assert_eq!(
        serde_json::from_str::<Value>(&denial).unwrap()["error"],
        astra_services::auth::memoria::MemoryAccess::None
            .denial_message(true)
            .unwrap()
    );
    assert_eq!(reads.count(), before);
    assert_eq!(calls.load(Ordering::SeqCst), writes_before);
    sqlx::query("UPDATE auth_tokens SET metadata = ? WHERE type = 'memoria_connection' AND provider = 'memoria' AND scope_user_id = ?")
        .bind(metadata).bind(user_id).execute(pool.get()).await.unwrap();
    let (status, profile) = request(
        app.clone(),
        "GET",
        "/memory/profile",
        Some(token),
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{profile}");
    assert_eq!(profile["profile"], "from-provider-a");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let (status, denied) = request(
        app.clone(),
        "POST",
        "/memory/store",
        Some(token),
        json!({"content":"blocked","memory_type":"semantic"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(denied["error_code"], "memory_consent_denied");
    *reads.mode.lock().unwrap() = "index".into();
    let index_runtime = astra_tools::memoria::MemoryIndexRuntime::default();
    let opening = retained_tool
        .opening_index(
            user_id,
            "active",
            &index_runtime,
            std::time::Duration::from_secs(3),
        )
        .await
        .unwrap();
    assert_eq!(opening.notes.len(), 1);
    let pending = cache.begin_context_lookup(user_id, "starting").unwrap();
    assert_eq!(
        request(app.clone(), "DELETE", "/auth/memoria", None, json!({}))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert!(opening.index.is_current());
    assert_eq!(
        request(
            app.clone(),
            "DELETE",
            "/auth/memoria",
            Some(token),
            json!({})
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    assert!(
        !opening.index.is_current(),
        "retire the current tool loop's automatic hints"
    );
    assert!(
        pending.bind([0; 32]).is_none(),
        "a late grant cannot restore a disconnected scope"
    );
    assert_eq!(
        request(
            app.clone(),
            "POST",
            "/auth/refresh",
            None,
            json!({"refresh_token":login["refresh_token"]})
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        request(app, "GET", "/memory/profile", Some(token), json!({}))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert!(
        auth.memoria_credentials()
            .unwrap()
            .resolve(login["user_id"].as_str().unwrap())
            .await
            .unwrap()
            .is_none()
    );
    let calls_after_disconnect = calls.load(Ordering::SeqCst);
    let reads_after_disconnect = reads.count();
    assert!(matches!(
        retained_scoped_port.retrieve("query", None, 1).await,
        Err(MemoriaOperationError::Disabled(_))
    ));
    assert_no_summary(&retained_scoped_port).await;
    assert_eq!(reads.count(), reads_after_disconnect);
    assert!(
        retained_scoped_port
            .resolve_tool_transport(false)
            .await
            .is_err()
    );
    assert!(
        retained_scoped_port
            .resolve_tool_transport(false)
            .await
            .is_err()
    );
    let denied = retained_tool
        .call("remember", &json!({"content":"revoked"}))
        .await;
    assert!(
        serde_json::from_str::<Value>(&denied)
            .unwrap()
            .get("error")
            .is_some()
    );
    assert_eq!(calls.load(Ordering::SeqCst), calls_after_disconnect);

    sqlx::query("UPDATE auth_users SET is_active = 0 WHERE user_id = ?")
        .bind(&local.user_id)
        .execute(pool.get())
        .await
        .unwrap();
    assert!(local_port.resolve_tool_transport(true).await.is_err());
    assert!(local_port.resolve_tool_transport(true).await.is_err());
    assert!(matches!(
        local_port.retrieve("query", None, 1).await,
        Err(MemoriaOperationError::Disabled(_))
    ));
    assert_eq!(reads.count(), reads_after_disconnect);
    assert!(local_port.resolve_tool_transport(true).await.is_err());
    let denied = tool.call("remember", &json!({"content":"inactive"})).await;
    assert!(
        serde_json::from_str::<Value>(&denied)
            .unwrap()
            .get("error")
            .is_some()
    );
    assert_eq!(calls.load(Ordering::SeqCst), calls_after_disconnect);
    sqlx::query("DELETE FROM auth_users WHERE user_id = ?")
        .bind(&local.user_id)
        .execute(pool.get())
        .await
        .unwrap();
    assert!(local_port.resolve_tool_transport(false).await.is_err());
    assert!(matches!(
        local_port.retrieve("query", None, 1).await,
        Err(MemoriaOperationError::Disabled(_))
    ));
    assert_eq!(reads.count(), reads_after_disconnect);
    assert!(local_port.resolve_tool_transport(false).await.is_err());
    let denied = tool.call("remember", &json!({"content":"deleted"})).await;
    assert!(
        serde_json::from_str::<Value>(&denied)
            .unwrap()
            .get("error")
            .is_some()
    );
    assert_eq!(calls.load(Ordering::SeqCst), calls_after_disconnect);
    // Closing this isolated fixture's pool creates a real authority lookup
    // failure without changing schema or allowing the configured fallback.
    pool.get().close().await;
    assert!(matches!(
        retained_scoped_port.retrieve("query", None, 1).await,
        Err(MemoriaOperationError::AuthorityUnavailable(_))
    ));
    assert_no_summary(&retained_scoped_port).await;
    assert_eq!(reads.count(), reads_after_disconnect);
    server.abort();
}
