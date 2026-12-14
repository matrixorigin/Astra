mod common;

use astra_services::{DatabaseSessionService, SessionCreateRequestData, SessionService};
use axum::http::StatusCode;
use serial_test::serial;
use std::sync::Arc;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires live DB: run with ASTRA_TEST_DB_IT=1"]
#[serial]
async fn provider_session_creation_is_idempotent_across_service_instances() {
    use astra_services::resource_governor::{LimitCheck, ResourceLimitKind};
    use astra_services::{
        AuthPrincipal, AuthPrincipalOrigin, AuthProviderAuthorizedRequestContext, AuthUserRecord,
        ProviderSessionCreationIdentity,
    };
    let (pool, settings) = common::setup_pool_and_settings().await;
    astra_services::resource_governor::DatabaseResourceGovernor::new(pool.clone())
        .ensure_tables()
        .await
        .unwrap();
    let scope_key = Arc::new(
        astra_services::FernetTokenEncryptor::new("provider-session-scope-test-key").unwrap(),
    );
    let first = DatabaseSessionService::new(settings.clone())
        .with_pool(pool.clone())
        .with_scope_encryptor(scope_key.clone());
    let second = DatabaseSessionService::new(settings)
        .with_pool(pool.clone())
        .with_scope_encryptor(scope_key.clone());
    let user_id = astra_services::auth::runner_terminal_owner_id(&format!(
        "moi-runner-terminal-v1.{}",
        Uuid::new_v4().simple()
    ));
    let principal = AuthPrincipal {
        user: AuthUserRecord {
            user_id: user_id.clone(),
            username: user_id.clone(),
            email: "creation@example.test".to_string(),
            display_name: None,
        },
        session_id: None,
        execution_continuation: None,
        origin: AuthPrincipalOrigin::ProviderAuthorizedRequest(
            AuthProviderAuthorizedRequestContext {
                provider_id: "provider-a".to_string(),
                external_subject: user_id.clone(),
                provider_scope_id: "scope-a".to_string(),
                request_authorization_id: "request".to_string(),
                edge_agent_id: None,
                runner_terminal: None,
            },
        ),
    };
    let identity =
        ProviderSessionCreationIdentity::from_principal(&principal, "lost-session-1").unwrap();
    let request = SessionCreateRequestData {
        agent_id: None,
        title: None,
        metadata: None,
    };
    let (a, b) = tokio::join!(
        first.create_provider_session(identity.clone(), request.clone(), LimitCheck::Allowed),
        second.create_provider_session(identity.clone(), request.clone(), LimitCheck::Allowed),
    );
    let a = a.expect("first replica");
    let b = b.expect("second replica");
    assert_eq!(a.session.session_id, b.session.session_id);
    assert_ne!(a.created, b.created, "exactly one call creates the session");
    assert_eq!(a.admission_facts.active_plan_id, None);
    assert_eq!(b.admission_facts.active_plan_id, None);
    let (_, facts) = first
        .get_session_for_provider_request_with_admission_facts(
            a.session.session_id.clone(),
            user_id.clone(),
        )
        .await
        .unwrap();
    let mut facts = facts.expect("provider lookup must return chat admission facts");
    facts
        .take_chat_scope_authorization(
            &user_id,
            &a.session.session_id,
            Some(&astra_services::runs::ProviderRunOwner {
                provider_id: "provider-a".into(),
                provider_scope_id: "scope-a".into(),
            }),
            &scope_key,
        )
        .expect("scope must be available without another session lookup")
        .expect("matching provider scope");
    let proof_key = "__astra_provider_scope_proof_v1";
    let proof = a
        .session
        .metadata
        .get(proof_key)
        .cloned()
        .expect("server scope proof");
    let replacement = first
        .update_session(
            a.session.session_id.clone(),
            user_id.clone(),
            astra_services::SessionUpdateRequestData {
                title: None,
                metadata: Some(serde_json::Map::from_iter([(
                    "user_key".into(),
                    serde_json::json!("value"),
                )])),
                metadata_patch: None,
                status: None,
            },
        )
        .await
        .expect("ordinary metadata replacement");
    assert_eq!(replacement.metadata.get(proof_key), Some(&proof));
    let forged = first
        .update_session(
            a.session.session_id.clone(),
            user_id.clone(),
            astra_services::SessionUpdateRequestData {
                title: None,
                metadata: None,
                metadata_patch: Some(serde_json::Map::from_iter([(
                    proof_key.into(),
                    serde_json::Value::Null,
                )])),
                status: None,
            },
        )
        .await
        .expect_err("client must not remove server scope proof");
    assert_eq!(forged.0, StatusCode::BAD_REQUEST);
    let active_plan_id = Uuid::new_v4().to_string();
    sqlx::query(
        "UPDATE agent_sessions SET active_plan_id = ? WHERE user_id = ? AND session_id = ?",
    )
    .bind(&active_plan_id)
    .bind(&user_id)
    .bind(&a.session.session_id)
    .execute(pool.get())
    .await
    .expect("record changed admission fact before response-loss replay");
    let denied = LimitCheck::Denied {
        limit: ResourceLimitKind::DailySessions,
        reason: "limit reached".to_string(),
    };
    let replay = second
        .create_provider_session(identity.clone(), request.clone(), denied.clone())
        .await
        .expect("response-loss retry must remain usable at quota");
    assert!(!replay.created);
    assert_eq!(replay.session.session_id, a.session.session_id);
    assert_eq!(replay.admission_facts.active_plan_id, Some(active_plan_id));
    let mut changed = request.clone();
    changed.title = Some("different payload".to_string());
    let conflict = second
        .create_provider_session(identity, changed, LimitCheck::Allowed)
        .await
        .expect_err("same ref cannot replace the original payload");
    assert_eq!(conflict.0, StatusCode::CONFLICT);
    let new_identity =
        ProviderSessionCreationIdentity::from_principal(&principal, "new-session").unwrap();
    assert_eq!(
        first
            .create_provider_session(new_identity, request, denied)
            .await
            .unwrap_err()
            .0,
        StatusCode::TOO_MANY_REQUESTS
    );
    first
        .delete_session(a.session.session_id, user_id.clone())
        .await
        .expect("delete test session");
    sqlx::query("DELETE FROM resource_usage WHERE user_id = ?")
        .bind(&user_id)
        .execute(pool.get())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires live DB: run with ASTRA_TEST_DB_IT=1"]
#[serial]
async fn provider_lookup_distinguishes_absence_without_exposing_foreign_sessions() {
    let (pool, settings) = common::setup_pool_and_settings().await;
    let sessions = DatabaseSessionService::new(settings).with_pool(pool);
    let owner = format!("provider-lookup-{}", Uuid::new_v4().simple());
    let foreign = format!("provider-other-{}", Uuid::new_v4().simple());
    let session = sessions
        .create_session(
            owner.clone(),
            SessionCreateRequestData {
                agent_id: None,
                title: Some("Provider lookup contract".to_string()),
                metadata: None,
            },
        )
        .await
        .expect("create owned session");

    let found = sessions
        .get_session_for_provider_request(session.session_id.clone(), owner.clone())
        .await
        .expect("owner can continue the existing session");
    assert_eq!(found.session_id, session.session_id);
    let hidden = sessions
        .get_session_for_provider_request(session.session_id.clone(), foreign)
        .await
        .expect_err("foreign owner must not read the session");
    assert_eq!(hidden.0, StatusCode::NOT_FOUND);
    assert_eq!(hidden.1.0.error_code, None);

    let absent_id = Uuid::new_v4().to_string();
    let absent = sessions
        .get_session_for_provider_request(absent_id.clone(), owner.clone())
        .await
        .expect_err("confirm physical absence");
    assert_eq!(absent.0, StatusCode::NOT_FOUND);
    assert_eq!(absent.1.0.error_code.as_deref(), Some("session_not_found"));
    let ordinary = sessions
        .get_session(absent_id, owner.clone())
        .await
        .expect_err("ordinary lookup retains hidden-not-found contract");
    assert_eq!(ordinary.0, StatusCode::NOT_FOUND);
    assert_eq!(ordinary.1.0.error_code, None);

    sessions
        .delete_session(session.session_id, owner)
        .await
        .expect("delete test session");
}
