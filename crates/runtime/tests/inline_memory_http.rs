//! Inline memory through the production server composition. The configuration
//! names MatrixOne and local secrets only: no Memoria endpoint or credential.
use std::collections::HashMap;

use astra_core::{AppSettings, SharedPool};
use astra_runtime::turn::cloud::memoria_compact::UserScopedMemoriaPort;
use astra_runtime::{MemoriaHealth, MemoriaPort, build_app, build_server_state};
use astra_services::{AuthService, DatabaseAuthService, FernetTokenEncryptor};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use tower::ServiceExt;

#[path = "../../services/tests/common/isolated_database.rs"]
mod isolated_database;

async fn request(
    app: &Router,
    token: &str,
    method: &str,
    path: &str,
    body: Value,
) -> (StatusCode, Value) {
    let response = app
        .clone()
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
        serde_json::from_slice(&bytes).unwrap_or_else(|_| json!(String::from_utf8_lossy(&bytes))),
    )
}

struct Account {
    id: String,
    token: String,
}

async fn account(app: &Router) -> Account {
    let username = format!("inline_{}", uuid::Uuid::new_v4().simple());
    let (status, user) = request(
        app,
        "",
        "POST",
        "/auth/register",
        json!({"username":username, "email":format!("{username}@example.test"),
            "password":"Fixture-passphrase-1"}),
    )
    .await;
    assert!(status.is_success(), "{status} {user}");
    let (status, login) = request(
        app,
        "",
        "POST",
        "/auth/login",
        json!({"username":username, "password":"Fixture-passphrase-1"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{login}");
    Account {
        id: user["user_id"].as_str().unwrap().to_owned(),
        token: login["access_token"].as_str().unwrap().to_owned(),
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires isolated ASTRA_TEST_DATABASE and ASTRA_TEST_DB_IT=1"]
async fn a_server_without_memoria_serves_memory_to_its_accounts() {
    let env = |key: &str, default: &str| std::env::var(key).unwrap_or_else(|_| default.into());
    let database = env("ASTRA_DATABASE", "");
    isolated_database::require_isolated_database(&database);
    // Admin services read this key from the process environment.
    // SAFETY: this binary's only other test neither reads nor writes it.
    unsafe { std::env::set_var("ASTRA_TOKEN_ENCRYPTION_KEY", "b".repeat(32)) };
    let config: HashMap<String, String> = [
        ("MATRIXONE_HOST", env("MATRIXONE_HOST", "127.0.0.1")),
        ("MATRIXONE_PORT", env("MATRIXONE_PORT", "6001")),
        ("MATRIXONE_USER", env("MATRIXONE_USER", "root")),
        ("MATRIXONE_PASSWORD", env("MATRIXONE_PASSWORD", "111")),
        ("ASTRA_DATABASE", database),
        ("ASTRA_AUTO_CREATE_DATABASE", "1".into()),
        ("ASTRA_JWT_SECRET", "a".repeat(32)),
        ("ASTRA_TOKEN_ENCRYPTION_KEY", "b".repeat(32)),
        ("ASTRA_RUNTIME_ROOT_SECRET", "c".repeat(32)),
        ("ASTRA_MEMORY_MODE", "inline-memory".into()),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value))
    .collect();
    let settings = AppSettings::from_map(&config).unwrap();
    let state = build_server_state(settings.clone()).await.unwrap();
    assert!(state.memoria_master_key.is_none());
    state
        .refresh_memoria_health_if_stale(std::time::Duration::ZERO)
        .await;
    assert_eq!(state.cached_memoria_health(), MemoriaHealth::Connected);
    let app = build_app(state);
    let (me, other) = (account(&app).await, account(&app).await);

    let (status, session) = request(&app, &me.token, "POST", "/sessions", json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{session}");
    let session = session["session_id"].as_str().unwrap();

    // The model's tool and the HTTP API reach the same records.
    let resolver = DatabaseAuthService::new(settings.matrixone.clone(), settings.jwt.clone())
        .with_pool(SharedPool::new(&settings.matrixone).await.unwrap())
        .with_encryptor(FernetTokenEncryptor::new(&"b".repeat(32)).unwrap())
        .with_memoria_settings(&settings.memoria)
        .unwrap()
        .memoria_credentials()
        .unwrap();
    let port = UserScopedMemoriaPort::template(resolver)
        .bind_session(&me.id, session)
        .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let tool = astra_runtime::server::runtime_tool_executor::RuntimeToolExecutor::new(
        workspace.path().to_path_buf(),
        me.id.clone(),
        session.to_owned(),
        None,
        None,
    )
    .with_memoria_port(port);
    let call = async |arguments: Value| {
        let result = tool.execute_with_metadata("memory", &arguments).await;
        assert!(!result.is_error, "{arguments}: {}", result.output);
        result.output
    };
    call(
        json!({"action":"remember", "content":"Prefers concise reviews", "memory_type":"profile"}),
    )
    .await;
    call(json!({"action":"remember", "content":"Draft review plan", "memory_type":"working"}))
        .await;
    let recalled = call(json!({"action":"recall", "query":"concise reviews"})).await;
    assert!(recalled.contains("Prefers concise reviews"), "{recalled}");
    let profile = call(json!({"action":"profile"})).await;
    assert!(profile.contains("Prefers concise reviews"), "{profile}");

    let search = json!({"query":"review plan"});
    let (status, found) = request(&app, &me.token, "POST", "/memory/search", search.clone()).await;
    assert_eq!(status, StatusCode::OK, "{found}");
    assert!(found.to_string().contains("Draft review plan"), "{found}");
    let (status, strict) = request(
        &app,
        &me.token,
        "POST",
        "/memory/retrieve",
        json!({"query":"review", "session_id":session, "session_scope":"only",
            "memory_types":["working"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{strict}");
    assert_eq!(strict["memories"].as_array().unwrap().len(), 1, "{strict}");

    let (status, stored) = request(
        &app,
        &me.token,
        "POST",
        "/memory/store",
        json!({"content":"Ships on Fridays", "memory_type":"semantic"}),
    )
    .await;
    assert!(status.is_success(), "{stored}");
    let id = stored["memory_id"].as_str().unwrap();

    // Another account sees none of it and cannot use its identifiers.
    let (_, hidden) = request(&app, &other.token, "POST", "/memory/search", search).await;
    assert!(!hidden.to_string().contains("Draft"), "{hidden}");
    let correct = format!("/memory/correct/{id}");
    let change = json!({"new_content":"Ships on Mondays"});
    let (status, _) = request(&app, &other.token, "PUT", &correct, change.clone()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = request(&app, "", "POST", "/memory/search", json!({"query":"x"})).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let snapshot = json!({"name":"before"});
    for (method, path, body) in [
        ("POST", "/memory/snapshots", snapshot),
        ("PUT", correct.as_str(), change),
        ("GET", "/memory/snapshots/before/diff", json!({})),
        ("POST", "/memory/snapshots/before/rollback", json!({})),
        ("POST", "/memory/branches", json!({"name":"try"})),
        ("POST", "/memory/branches/try/checkout", json!({})),
        ("POST", "/memory/branches/main/checkout", json!({})),
        ("GET", "/memory/branches/try/diff", json!({})),
        (
            "POST",
            "/memory/branches/try/merge",
            json!({"strategy":"append"}),
        ),
        ("GET", "/memory/profile", json!({})),
        ("GET", "/memory/health", json!({})),
        ("POST", "/memory/governance", json!({"force":true})),
        ("POST", "/memory/consolidate", json!({"force":true})),
        ("POST", "/memory/reflect", json!({"mode":"candidates"})),
    ] {
        let (status, reply) = request(&app, &me.token, method, path, body).await;
        assert!(status.is_success(), "{method} {path}: {status} {reply}");
    }
    let (_, restored) = request(
        &app,
        &me.token,
        "POST",
        "/memory/search",
        json!({"query":"ships"}),
    )
    .await;
    assert!(restored.to_string().contains("Fridays"), "{restored}");
    assert!(!restored.to_string().contains("Mondays"), "{restored}");
}
