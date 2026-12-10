//! Background extraction must obey the same owner/model boundary as chat.
use astra_core::{JwtSettings, MatrixOneSettings, SharedPool};
use astra_runtime::{
    matrix_cloud_runtime::PoolMemoryInferenceResolver,
    memory_hooks::MemoryInferenceRequest,
    session_memory::MemoryInferenceResolver,
    turn::cloud::memoria_compact::{MemoriaPort, UserScopedMemoriaPort},
};
use astra_services::{AuthService, DatabaseAuthService, FernetTokenEncryptor, ModelService};
use astra_turn_types::{InferenceInvocationScope, InferencePurpose};
use axum::{
    Json, Router,
    routing::{get, post},
};
use futures_util::FutureExt;
use serde_json::json;
use sqlx::Connection;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[path = "../../services/tests/common/isolated_database.rs"]
mod isolated_database;

#[allow(dead_code)]
mod chatgpt_fixture {
    use astra_services as services;
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../services/tests/common/chatgpt_fixture.rs"
    ));
}

#[tokio::test]
#[ignore = "requires ASTRA_TEST_DB_IT=1 and explicitly isolated ASTRA_TEST_DATABASE"]
async fn readwrite_memoria_extraction_cannot_spend_deployment_credentials() {
    let settings = MatrixOneSettings::from_env();
    isolated_database::require_isolated_database(&settings.database);
    let mut admin_settings = settings.clone();
    admin_settings.database = "mysql".into();
    let mut admin = sqlx::MySqlConnection::connect(&admin_settings.database_url_with_password())
        .await
        .expect("isolated fixture admin connection");
    let database = format!("astra_test_memory_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE `{database}`")))
        .execute(&mut admin)
        .await
        .expect("create owned Memory catalog");
    let mut settings = settings;
    settings.database = database.clone();
    let mut owned_pool = None;
    let mut provider_task = None;
    let result = std::panic::AssertUnwindSafe(async {
        astra_services::storage::ensure_core_schema(&settings, "mysql")
            .await
            .unwrap();
        let pool = SharedPool::new(&settings).await.unwrap();
        owned_pool = Some(pool.clone());
        check_memory_owner(&settings, pool, &mut provider_task).await;
    })
    .catch_unwind()
    .await;
    if let Some(task) = provider_task {
        task.abort();
        let _ = task.await;
    }
    if let Some(pool) = owned_pool {
        pool.close().await;
    }
    let cleanup = sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE `{database}`")))
        .execute(&mut admin)
        .await;
    if let Err(panic) = result {
        if let Err(error) = cleanup {
            eprintln!("owned Memory catalog cleanup failed: {error}");
        }
        std::panic::resume_unwind(panic);
    }
    cleanup.expect("drop only owned Memory catalog");
}

async fn check_memory_owner(
    settings: &MatrixOneSettings,
    pool: SharedPool,
    provider_task: &mut Option<tokio::task::JoinHandle<()>>,
) {
    let encryptor = Arc::new(FernetTokenEncryptor::new("memory-owner-test-encryption").unwrap());
    let subject = uuid::Uuid::new_v4().to_string();
    let whoami = json!({"user_id":subject, "key_id":"fresh-rw-key", "is_active":true, "is_master":false,
        "scope":{"type":"personal","id":subject}, "api_version":"1",
        "capabilities":["api_key_scopes","memory_filters_v1"], "granted_scopes":["identity:read","memory:read","memory:write"]});
    let hits = Arc::new(AtomicUsize::new(0));
    let requests = hits.clone();
    let router = Router::new()
        .route("/auth/whoami", get(move || { let whoami = whoami.clone(); async { Json(whoami) } }))
        .route("/v1/chat/completions", post(move || {
            requests.fetch_add(1, Ordering::SeqCst);
            async { Json(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"NO_CHANGE"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}})) }
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    *provider_task = Some(tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    }));
    let auth = DatabaseAuthService::new(
        settings.clone(),
        JwtSettings {
            secret_key: "memory-owner-test-jwt".into(),
            algorithm: "HS256".into(),
            access_token_expire_minutes: 15,
            refresh_token_expire_days: 1,
        },
    )
    .with_pool(pool.clone())
    .with_encryptor((*encryptor).clone())
    .with_memoria_base_url(base.clone());
    let login = auth.login_memoria("rw-test-key").await.unwrap();
    let user = login.tokens.user_id;
    let memoria = Arc::new(UserScopedMemoriaPort::new(
        auth.memoria_credentials().unwrap(),
        user.clone(),
    ));
    assert!(
        memoria.admits_operation(true).await.unwrap(),
        "test must exercise read-write consent"
    );
    let model_id = uuid::Uuid::new_v4().to_string();
    let model_name = format!("selector-{model_id}");
    sqlx::query("INSERT INTO infra_llm_models (model_id,model_name,provider,base_url,is_active,context_window,api_key_encrypted,input_modalities,output_modalities,supported_parameters,pricing,tags,quirks) VALUES (?, ?, 'openai', ?, 1, 128000, ?, '[\"text\"]', '[\"text\"]', '[]', '{}', '[\"selector\"]', '{}')")
        .bind(&model_id).bind(&model_name).bind(format!("{base}/v1")).bind(encryptor.encrypt("deployment-only-key").unwrap())
        .execute(pool.get()).await.unwrap();
    let resolver = Arc::new(PoolMemoryInferenceResolver::new(
        pool.clone(),
        encryptor.clone(),
        Arc::new(
            astra_services::DatabaseModelService::new(settings.clone(), encryptor.clone())
                .with_pool(pool.clone()),
        ),
    ));
    assert!(resolver.resolve_candidates(&user).await.is_empty());
    let scope = |owner: &str| InferenceInvocationScope::Session {
        session_id: owner.into(),
        turn: 1,
        round: 0,
        operation_id: uuid::Uuid::new_v4().to_string(),
        logical_attempt: 0,
    };
    let messages = vec![
        json!({"role":"user","content":"Remember that this project requires regression tests before release."}),
        json!({"role":"assistant","content":"I will add tests and verify the implementation."}),
    ];
    let memory_session = uuid::Uuid::new_v4().to_string();
    sqlx::query("INSERT INTO agent_sessions (session_id,user_id) VALUES (?, ?)")
        .bind(&memory_session)
        .bind(&user)
        .execute(pool.get())
        .await
        .unwrap();
    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "memory consent must not authorize deployment inference"
    );

    let personal_id = uuid::Uuid::new_v4().to_string();
    sqlx::query("INSERT INTO user_llm_models (user_id,model_id,model_alias,model_name,provider,base_url,context_window,api_key_encrypted,is_default,is_active) VALUES (?,?,'personal-memory','personal-memory','openai',?,128000,?,1,1)")
        .bind(&user).bind(&personal_id).bind(format!("{base}/v1"))
        .bind(encryptor.encrypt("personal-only-key").unwrap())
        .execute(pool.get()).await.unwrap();
    let personal = resolver.resolve_candidates(&user).await;
    assert_eq!(personal.len(), 1);
    assert_eq!(personal[0].model_name(), "personal-memory");
    let personal_scope = scope(&memory_session);
    let request = MemoryInferenceRequest {
        purpose: InferencePurpose::MemoryExtraction,
        invocation_scope: &personal_scope,
        messages: &messages,
        max_output_tokens: 128,
        preferred_temperature: 0.0,
        deadline: Duration::from_secs(5),
    };
    personal[0].complete(request).await.unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    sqlx::query("UPDATE user_llm_models SET is_active=0 WHERE user_id=? AND model_id=?")
        .bind(&user)
        .bind(&personal_id)
        .execute(pool.get())
        .await
        .unwrap();
    assert!(personal[0].complete(request).await.is_err());
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "revoked personal model must not be called"
    );
    hits.store(0, Ordering::SeqCst);

    // The owner can use a subscription for ordinary chat; background memory
    // must use the same admitted connection instead of deployment credentials.
    let provider = chatgpt_fixture::ProviderFixture::start().await;
    let models = Arc::new(
        astra_services::DatabaseModelService::new(settings.clone(), encryptor.clone())
            .with_pool(pool.clone())
            .with_chatgpt_config(astra_services::chatgpt::ChatgptConfig::for_test(
                &provider.base,
            )),
    );
    let connection = provider.connect(models.as_ref(), &user).await;
    models
        .create_user_model(
            user.clone(),
            astra_services::UserModelCreateRequestData {
                inference_protocol: None,
                responses_reasoning_history: None,
                connection_id: Some(connection),
                name: "subscription-memory".into(),
                provider: "chatgpt".into(),
                model: "fixture-model".into(),
                base_url: None,
                api_key: String::new(),
                context_window: 128000,
                is_default: true,
            },
        )
        .await
        .unwrap();
    let subscription_resolver =
        PoolMemoryInferenceResolver::new(pool.clone(), encryptor.clone(), models);
    let subscription = subscription_resolver.resolve_candidates(&user).await;
    assert_eq!(subscription.len(), 1);
    let invocation = scope(&memory_session);
    let prior_requests = provider.state.requests.lock().unwrap().len();
    let result = subscription[0]
        .complete(MemoryInferenceRequest {
            purpose: InferencePurpose::MemoryExtraction,
            invocation_scope: &invocation,
            messages: &messages,
            max_output_tokens: 128,
            preferred_temperature: 0.0,
            deadline: Duration::from_secs(5),
        })
        .await
        .unwrap();
    assert_eq!(result.text, "OK");
    assert_eq!(
        provider.state.requests.lock().unwrap().len(),
        prior_requests + 1
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    let control = format!("local-{}", uuid::Uuid::new_v4());
    sqlx::query("INSERT INTO auth_users (user_id, username, email, password_hash, is_active) VALUES (?, ?, ?, '', 1)")
        .bind(&control).bind(&control).bind(format!("{control}@test.invalid")).execute(pool.get()).await.unwrap();
    let direct = astra_services::models::resolve_memory_offerings(
        settings,
        &encryptor,
        &control,
        Some(pool.get()),
    )
    .await
    .expect("self-hosted control catalog must decode before adapter eligibility");
    let candidates = resolver.resolve_candidates(&control).await;
    if std::env::var("ASTRA_DEPLOYMENT_MODE").as_deref() == Ok("cloud-byok") {
        assert!(candidates.is_empty());
        assert!(direct.is_empty());
    } else {
        let client = candidates
            .iter()
            .find(|c| c.model_name() == model_name)
            .expect("permitted self-hosted selector");
        sqlx::query("INSERT INTO agent_sessions (session_id,user_id) VALUES (?, ?)")
            .bind(&control)
            .bind(&control)
            .execute(pool.get())
            .await
            .unwrap();
        let control_scope = scope(&control);
        let request = MemoryInferenceRequest {
            purpose: InferencePurpose::MemoryExtraction,
            invocation_scope: &control_scope,
            messages: &messages,
            max_output_tokens: 128,
            preferred_temperature: 0.0,
            deadline: Duration::from_secs(5),
        };
        let response = client.complete(request).await.unwrap();
        assert_eq!(response.text, "NO_CHANGE");
        assert_eq!(response.model_used, model_name);
        assert_eq!(response.judgment_provenance, None);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        // An already constructed background client must revalidate before I/O.
        sqlx::query("INSERT INTO auth_external_identities (provider_id,external_subject,astra_user_id) VALUES ('memoria:test-background-owner', ?, ?)")
            .bind(&control).bind(&control).execute(pool.get()).await.unwrap();
        assert!(client.complete(request).await.is_err());
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "owner eligibility changed but cached client sent another request"
        );
        sqlx::query("DELETE FROM auth_external_identities WHERE astra_user_id=?")
            .bind(&control)
            .execute(pool.get())
            .await
            .unwrap();
        sqlx::query("UPDATE infra_llm_models SET is_active=0 WHERE model_id=?")
            .bind(&model_id)
            .execute(pool.get())
            .await
            .unwrap();
        assert!(client.complete(request).await.is_err());
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "revoked model received another request"
        );
        let control_personal_id = uuid::Uuid::new_v4().to_string();
        sqlx::query("INSERT INTO user_llm_models (user_id,model_id,model_alias,model_name,provider,base_url,context_window,api_key_encrypted,is_default,is_active) VALUES (?,?,'control-personal','control-personal','openai',?,128000,?,1,1)")
            .bind(&control).bind(&control_personal_id).bind(format!("{base}/v1"))
            .bind(encryptor.encrypt("control-personal-key").unwrap())
            .execute(pool.get()).await.unwrap();
        let fallback = resolver.resolve_candidates(&control).await;
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].model_name(), "control-personal");
        fallback[0].complete(request).await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }
    sqlx::query("DELETE FROM infra_llm_models WHERE model_id=?")
        .bind(&model_id)
        .execute(pool.get())
        .await
        .unwrap();
    auth.disconnect_memoria(&user).await.unwrap();
}
