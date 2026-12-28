use super::*;
use std::sync::atomic::Ordering;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn poll(
    client: &reqwest::Client,
    environment: &Environment,
    grant: &DeviceAuthorization,
    verifier: &str,
    interrupt: &mut super::super::LoginInterrupt,
    deadline: Instant,
) -> Result<TokenResponse, String> {
    let root = tempfile::tempdir().unwrap();
    let store = NativeStore::with_directory(root.path().join("auth"));
    let login = super::super::LoginAttempt::new(&store, client, environment, "test");
    poll_login(&login, grant, verifier, interrupt, deadline).await
}

fn environment(server: &MockServer) -> Environment {
    let issuer = format!("{}/realms/test", server.uri());
    Environment {
        issuer: issuer.clone(),
        astra_url: server.uri(),
        moi_url: server.uri(),
        authorization_endpoint: format!("{}/authorize", server.uri()),
        token_endpoint: format!("{issuer}/protocol/openid-connect/token"),
        revocation_endpoint: format!("{issuer}/protocol/openid-connect/revoke"),
        jwks_uri: format!("{issuer}/protocol/openid-connect/certs"),
    }
}

fn grant(issuer: &str) -> DeviceAuthorization {
    DeviceAuthorization {
        device_code: "memory-only-grant".into(),
        user_code: "ABCD-EFGH".into(),
        verification_uri: format!("{issuer}/device"),
        expires_in: 600,
        interval: 1,
    }
}

#[test]
fn device_endpoints_cannot_change_origin_or_escape_the_fixed_protocol() {
    let issuer = "https://uc.example.test/api/v1/uc/realms/moi";
    assert!(issuer_endpoint(&format!("{issuer}/device"), issuer, "/device").is_ok());
    for target in [
        "https://other.example.test/api/v1/uc/realms/moi/device",
        "http://uc.example.test/api/v1/uc/realms/moi/device",
        "https://uc.example.test/api/v1/uc/realms/other/device",
        "https://uc.example.test/api/v1/uc/realms/moi/device?user_code=automatic",
        "https://uc.example.test/api/v1/uc/realms/moi/device#fragment",
        "https://user:password@uc.example.test/api/v1/uc/realms/moi/device",
    ] {
        assert!(issuer_endpoint(target, issuer, "/device").is_err());
    }
}

#[test]
fn invalid_device_codes_and_zero_lifetimes_are_rejected() {
    let issuer = "https://uc.example.test/realms/moi";
    assert!(grant(issuer).validate(issuer).is_ok());
    let mut value = grant(issuer);
    value.expires_in = 0;
    assert!(value.validate(issuer).is_err());
    for code in [
        "",
        "short",
        "ABCD\nEFGH",
        "\u{1b}[31mABCD",
        "https://other.example",
    ] {
        let mut value = grant(issuer);
        value.user_code = code.into();
        assert!(value.validate(issuer).is_err());
    }
    let mut value = grant(issuer);
    value.device_code = "x".repeat(4097);
    assert!(value.validate(issuer).is_err());
    value = grant(issuer);
    value.interval = 0;
    assert!(value.validate(issuer).is_err());
}

#[test]
fn longer_server_lifetimes_limit_waiting_without_claiming_expiry() {
    let issuer = "https://uc.example.test/realms/moi";
    for lifetime in [1, 600, 601, u64::MAX] {
        let mut value = grant(issuer);
        value.expires_in = lifetime;
        assert!(value.validate(issuer).is_ok());
        assert_eq!(value.wait_duration().as_secs(), lifetime.min(600));
        assert!(value.deadline_error().contains("Stopped waiting"));
        assert!(!value.deadline_error().contains("expired"));
    }
}

#[tokio::test]
async fn authorization_failures_distinguish_throttling_availability_and_rejection() {
    for (status, expected) in [
        (429, "Too many device sign-in requests"),
        (500, "temporarily unavailable"),
        (503, "temporarily unavailable"),
        (400, "was rejected"),
        (403, "was rejected"),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status).set_body_string("DO_NOT_RENDER_THIS"))
            .expect(1)
            .mount(&server)
            .await;
        let response = native::http_client()
            .unwrap()
            .post(server.uri())
            .send()
            .await
            .unwrap();
        let error = authorization_response(response, &environment(&server).issuer)
            .await
            .err()
            .unwrap();
        assert!(error.contains(expected));
        assert!(error.contains("no local session was changed"));
        assert!(!error.contains("DO_NOT_RENDER"));
    }
}

#[tokio::test]
async fn longer_authorization_response_is_accepted_and_wait_is_bounded() {
    let server = MockServer::start().await;
    let issuer = environment(&server).issuer;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "device_code": "memory-only-grant", "user_code": "ABCD-EFGH",
            "verification_uri": format!("{issuer}/device"), "expires_in": 900
        })))
        .expect(1)
        .mount(&server)
        .await;
    let response = native::http_client()
        .unwrap()
        .post(server.uri())
        .send()
        .await
        .unwrap();
    let value = authorization_response(response, &issuer).await.unwrap();
    assert_eq!(value.expires_in, 900);
    assert_eq!(value.wait_duration(), Duration::from_secs(600));
}

#[test]
fn missing_poll_interval_uses_the_rfc_default() {
    let value: DeviceAuthorization = serde_json::from_value(serde_json::json!({
        "device_code": "not-persisted", "user_code": "ABCD-EFGH",
        "verification_uri": "https://uc.example.test/realms/moi/device", "expires_in": 600
    }))
    .unwrap();
    assert_eq!(value.interval, 5);
}

#[test]
fn slowdown_is_permanent_and_connection_backoff_is_bounded() {
    let mut policy = PollPolicy::new(5);
    policy.slow_down();
    assert_eq!(policy.interval, Duration::from_secs(10));
    policy.pending();
    assert_eq!(policy.delay, Duration::from_secs(10));
    policy.unavailable();
    assert_eq!(policy.delay, Duration::from_secs(20));
    policy.unavailable();
    assert_eq!(policy.delay, Duration::from_secs(40));
    policy.unavailable();
    assert_eq!(policy.delay, Duration::from_secs(60));
    policy.pending();
    assert_eq!(policy.delay, Duration::from_secs(10));
}

#[tokio::test]
async fn expiry_stops_before_another_poll_request() {
    let server = MockServer::start().await;
    let environment = environment(&server);
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    let result = poll(
        &native::http_client().unwrap(),
        &environment,
        &grant(&environment.issuer),
        "private-verifier",
        &mut super::super::LoginInterrupt::new().unwrap(),
        Instant::now() + Duration::from_millis(20),
    )
    .await;
    assert!(matches!(result, Err(error) if error.contains("Stopped waiting")));
}

#[tokio::test]
async fn local_wait_timeout_does_not_claim_the_server_grant_expired() {
    let server = MockServer::start().await;
    let environment = environment(&server);
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let mut value = grant(&environment.issuer);
    value.expires_in = u64::MAX;
    value.interval = u64::MAX;
    let error = poll(
        &native::http_client().unwrap(),
        &environment,
        &value,
        "private-verifier",
        &mut super::super::LoginInterrupt::new().unwrap(),
        Instant::now() + Duration::from_millis(20),
    )
    .await
    .err()
    .unwrap();
    assert!(error.contains("Stopped waiting"));
}

#[tokio::test]
async fn slowdown_is_not_shortened_for_a_final_poll() {
    let server = MockServer::start().await;
    let environment = environment(&server);
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": "slow_down"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let deadline = Instant::now() + Duration::from_secs(2);
    let result = poll(
        &native::http_client().unwrap(),
        &environment,
        &grant(&environment.issuer),
        "private-verifier",
        &mut super::super::LoginInterrupt::new().unwrap(),
        deadline,
    )
    .await;
    assert!(matches!(result, Err(error) if error.contains("Stopped waiting")));
    assert!(Instant::now() >= deadline);
}

#[tokio::test]
async fn ambiguous_server_failures_are_not_replayed() {
    for response in [
        ResponseTemplate::new(403).set_body_json(serde_json::json!({"error": "gateway_denied"})),
        ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": "server_error"})),
        ResponseTemplate::new(429),
        ResponseTemplate::new(503),
        ResponseTemplate::new(400)
            .set_body_json(serde_json::json!({"error": "temporarily_unavailable"})),
    ] {
        let server = MockServer::start().await;
        let environment = environment(&server);
        Mock::given(method("POST"))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
        let result = poll(
            &native::http_client().unwrap(),
            &environment,
            &grant(&environment.issuer),
            "private-verifier",
            &mut super::super::LoginInterrupt::new().unwrap(),
            Instant::now() + Duration::from_secs(10),
        )
        .await;
        assert!(matches!(result, Err(error) if error == TOKEN_UNCONFIRMED));
    }
}

#[tokio::test]
async fn server_expiry_is_terminal_even_when_local_wait_would_be_longer() {
    let server = MockServer::start().await;
    let environment = environment(&server);
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": "expired_token"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let mut value = grant(&environment.issuer);
    value.expires_in = 900;
    let result = poll(
        &native::http_client().unwrap(),
        &environment,
        &value,
        "private-verifier",
        &mut super::super::LoginInterrupt::new().unwrap(),
        Instant::now() + Duration::from_secs(10),
    )
    .await;
    assert!(matches!(result, Err(error) if error == EXPIRED));
}

#[tokio::test]
async fn denial_does_not_expose_upstream_text_or_retry() {
    let server = MockServer::start().await;
    let environment = environment(&server);
    Mock::given(method("POST"))
        .and(path("/realms/test/protocol/openid-connect/token"))
        .and(body_string_contains("device_code=memory-only-grant"))
        .and(body_string_contains("code_verifier=private-verifier"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": "access_denied", "error_description": "DO_NOT_RENDER_THIS"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let result = poll(
        &native::http_client().unwrap(),
        &environment,
        &grant(&environment.issuer),
        "private-verifier",
        &mut super::super::LoginInterrupt::new().unwrap(),
        Instant::now() + Duration::from_secs(10),
    )
    .await;
    assert!(
        matches!(result, Err(error) if error.contains("denied") && !error.contains("DO_NOT_RENDER"))
    );
}

#[tokio::test]
async fn a_successful_but_invalid_token_body_is_not_replayed() {
    let server = MockServer::start().await;
    let environment = environment(&server);
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not JSON"))
        .expect(1)
        .mount(&server)
        .await;
    let result = poll(
        &native::http_client().unwrap(),
        &environment,
        &grant(&environment.issuer),
        "private-verifier",
        &mut super::super::LoginInterrupt::new().unwrap(),
        Instant::now() + Duration::from_secs(10),
    )
    .await;
    assert!(matches!(result, Err(error) if error == TOKEN_UNCONFIRMED));
}

#[tokio::test]
async fn successful_headers_before_deadline_allow_body_to_settle_after_deadline() {
    use axum::{Router, body::Body, routing::post};
    use futures_util::StreamExt;
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().route("/token", post(move || {
        let observed = observed.clone();
        async move {
            observed.fetch_add(1, Ordering::SeqCst);
            let prefix = futures_util::stream::once(async { Ok::<_, Infallible>("{") });
            let suffix = futures_util::stream::once(async {
                tokio::time::sleep(Duration::from_millis(700)).await;
                Ok::<_, Infallible>(r#""access_token":"test-access","refresh_token":"test-refresh","expires_in":300,"token_type":"Bearer","id_token":"test-id"}"#)
            });
            Body::from_stream(prefix.chain(suffix))
        }
    }));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let environment = Environment {
        issuer: origin.clone(),
        astra_url: origin.clone(),
        moi_url: origin.clone(),
        authorization_endpoint: format!("{origin}/authorize"),
        token_endpoint: format!("{origin}/token"),
        revocation_endpoint: format!("{origin}/revoke"),
        jwks_uri: format!("{origin}/certs"),
    };
    let deadline = Instant::now() + Duration::from_millis(1500);
    let mut interrupt = super::super::LoginInterrupt::new().unwrap();
    let result = poll(
        &native::http_client().unwrap(),
        &environment,
        &grant(&environment.issuer),
        "private-verifier",
        &mut interrupt,
        deadline,
    )
    .await;
    server.abort();
    assert_eq!(result.unwrap().access_token, "test-access");
    assert!(Instant::now() > deadline);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn pending_then_success_submits_the_same_grant_and_verifier() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let server = MockServer::start().await;
    let environment = environment(&server);
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    Mock::given(method("POST"))
        .and(body_string_contains("device_code=memory-only-grant"))
        .and(body_string_contains("code_verifier=private-verifier"))
        .respond_with(move |_: &wiremock::Request| {
            if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                ResponseTemplate::new(400).set_body_json(serde_json::json!({
                    "error": "authorization_pending"
                }))
            } else {
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": "test-access", "refresh_token": "test-refresh",
                    "expires_in": 300, "token_type": "Bearer", "id_token": "test-id"
                }))
            }
        })
        .expect(2)
        .mount(&server)
        .await;
    let tokens = poll(
        &native::http_client().unwrap(),
        &environment,
        &grant(&environment.issuer),
        "private-verifier",
        &mut super::super::LoginInterrupt::new().unwrap(),
        Instant::now() + Duration::from_secs(15),
    )
    .await
    .unwrap();
    assert_eq!(tokens.access_token, "test-access");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn delayed_wakeup_does_not_start_an_exchange_after_the_deadline() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/realms/test/protocol/openid-connect/token"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    let environment = environment(&server);
    let deadline = Instant::now() + Duration::from_secs(2);
    let grant = grant(&environment.issuer);
    let client = native::http_client().unwrap();
    let mut interrupt = super::super::LoginInterrupt::new().unwrap();
    let request = poll(
        &client,
        &environment,
        &grant,
        "private-verifier",
        &mut interrupt,
        deadline,
    );
    tokio::pin!(request);
    // Poll once to ensure the interval timer is registered before time moves.
    assert!(matches!(
        futures_util::poll!(&mut request),
        std::task::Poll::Pending
    ));
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(matches!(request.await, Err(error) if error.contains("Stopped waiting")));
}

#[tokio::test]
async fn optional_device_metadata_does_not_break_existing_browser_discovery() {
    for extra in [
        None,
        Some(serde_json::json!(false)),
        Some(serde_json::json!("https://other.example.test/device")),
    ] {
        let server = MockServer::start().await;
        let environment = environment(&server);
        let discovery = UcDiscovery {
            issuer: environment.issuer.clone(),
            client_id: "astra-cli".into(),
            moi_api_url: server.uri(),
            scope: "openid profile email astra:user aistudio:user".into(),
            resource: "astra-api".into(),
        };
        let mut metadata = serde_json::json!({
            "issuer": environment.issuer,
            "authorization_endpoint": environment.authorization_endpoint,
            "token_endpoint": environment.token_endpoint,
            "revocation_endpoint": environment.revocation_endpoint,
            "jwks_uri": environment.jwks_uri,
        });
        if let Some(extra) = extra {
            metadata["device_authorization_endpoint"] = extra;
        }
        Mock::given(path("/realms/test/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(metadata))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let discovery = super::super::discover_environment(&api, &discovery)
            .await
            .unwrap();
        assert!(
            discovery
                .device_endpoint
                .is_none_or(|value| value.as_str().is_none_or(|value| {
                    issuer_endpoint(
                        value,
                        &discovery.environment.issuer,
                        "/protocol/openid-connect/auth/device",
                    )
                    .is_err()
                }))
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn browser_login_requests_offline_scope_only_when_uc_advertises_it() {
    use super::super::super::LoginProgress;
    let _home = crate::test_utils::HomeGuard::temp();
    let _native_directory = crate::test_utils::ProcessEnvGuard::set(
        "MOI_AUTH_DIR",
        _home.path().join(".moi"),
    );
    for offline in [false, true] {
        let server = MockServer::start().await;
        let env = environment(&server);
        let mut metadata = serde_json::json!({
            "issuer": env.issuer, "authorization_endpoint": env.authorization_endpoint,
            "token_endpoint": env.token_endpoint, "revocation_endpoint": env.revocation_endpoint,
            "jwks_uri": env.jwks_uri,
        });
        if offline {
            metadata["astra_cli_offline_access_supported"] = serde_json::json!(true);
        }
        Mock::given(path("/realms/test/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(metadata))
            .expect(1)
            .mount(&server)
            .await;
        let discovery = UcDiscovery {
            issuer: env.issuer,
            client_id: "astra-cli".into(),
            moi_api_url: server.uri(),
            scope: "openid profile email astra:user aistudio:user".into(),
            resource: "astra-api".into(),
        };
        let observer = std::sync::Arc::new(move |progress| {
            let LoginProgress::OpenBrowser(raw) = progress else {
                panic!("expected the browser authorization request")
            };
            let url = url::Url::parse(&raw).unwrap();
            let query: std::collections::BTreeMap<_, _> = url.query_pairs().collect();
            let expected = if offline {
                "openid profile email astra:user aistudio:user offline_access"
            } else {
                "openid profile email astra:user aistudio:user"
            };
            assert_eq!(query["scope"], expected);
            assert!(!query.contains_key("prompt"));
            assert_eq!(query["code_challenge_method"], "S256");
            Err("authorization URL observed".into())
        });
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let result =
            super::super::login_with_observer(&api, discovery, observer, false, async |_| Ok(()))
                .await;
        assert_eq!(result, Err("authorization URL observed".into()));
    }
}

// Drive the synthetic browser concurrently with login so a failed callback
// fails the test directly, even if login is still waiting for a connection.
async fn deliver_browser_code(authorization: tokio::sync::oneshot::Receiver<String>) {
    let raw = authorization.await.expect("login must launch the browser");
    deliver_browser_url(&raw).await;
}

async fn deliver_browser_url(raw: &str) {
    let url = url::Url::parse(raw).unwrap();
    let query: std::collections::BTreeMap<_, _> = url.query_pairs().collect();
    let mut callback = url::Url::parse(&query["redirect_uri"]).unwrap();
    callback
        .query_pairs_mut()
        .append_pair("state", &query["state"])
        .append_pair("code", "test-code");
    let response = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(callback)
        .send()
        .await
        .expect("loopback callback must reach Astra");
    assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
}

#[tokio::test]
#[serial_test::serial]
async fn first_workbench_login_distinguishes_refused_and_unconfirmed_exchanges() {
    use crate::cli::auth_flow::SessionAuthRetirement;
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    let _home = crate::test_utils::HomeGuard::temp();
    let _auth = crate::test_utils::ProcessEnvGuard::set(
        "MOI_AUTH_DIR",
        _home.path().join(".moi"),
    );
    for refused in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let issuer = format!("{origin}/realms/test");
        let metadata = serde_json::json!({
            "issuer": issuer, "authorization_endpoint": format!("{origin}/authorize"),
            "token_endpoint": format!("{issuer}/protocol/openid-connect/token"),
            "revocation_endpoint": format!("{issuer}/protocol/openid-connect/revoke"),
            "jwks_uri": format!("{issuer}/protocol/openid-connect/certs"),
            "astra_cli_offline_access_supported": true
        });
        let app = Router::new()
            .route(
                "/realms/test/.well-known/openid-configuration",
                get(move || async move { ([("connection", "close")], Json(metadata)) }),
            )
            .route(
                "/realms/test/protocol/openid-connect/token",
                post(|| async { "{" }),
            );
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
                .unwrap()
        });
        let api = astra_thin_client::ThinClient::new(&origin, None).unwrap();
        let previous = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
        let retirement = SessionAuthRetirement {
            runtime: None,
            finalization: None,
        };
        let discovery = UcDiscovery {
            issuer,
            client_id: "astra-cli".into(),
            moi_api_url: origin,
            scope: "openid profile email astra:user aistudio:user".into(),
            resource: "astra-api".into(),
        };
        let (browser, authorization) = tokio::sync::oneshot::channel();
        let login = super::super::login_with_observer(
            &api,
            discovery,
            std::sync::Arc::new(|_| Ok(())),
            false,
            async |raw| {
                browser.send(raw).unwrap();
                Ok(())
            },
        );
        let callback = async {
            let raw = authorization.await.unwrap();
            if refused {
                let _ = stop.send(());
                server.await.unwrap();
                deliver_browser_url(&raw).await;
            } else {
                deliver_browser_url(&raw).await;
                let _ = stop.send(());
                server.await.unwrap();
            }
        };
        // Only withdraw the issuer after discovery/authorization have succeeded.
        let (result, ()) = tokio::join!(login, callback);
        let error = retirement
            .settle_browser_login(&previous, true, &api, result)
            .await
            .err()
            .expect("first sign-in must fail");
        if refused {
            assert!(
                error.contains("Check your connection and sign in again"),
                "{error}"
            );
        } else {
            assert_eq!(error, super::super::TOKEN_UNCONFIRMED);
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn browser_deadline_after_exchange_revokes_unpublished_offline_grant() {
    use std::sync::Arc;
    use tokio::sync::Notify;
    let _home = crate::test_utils::HomeGuard::temp();
    let _auth = crate::test_utils::ProcessEnvGuard::set(
        "MOI_AUTH_DIR",
        _home.path().join(".moi"),
    );
    let server = MockServer::start().await;
    let env = environment(&server);
    Mock::given(path("/realms/test/.well-known/openid-configuration"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "issuer":env.issuer, "authorization_endpoint":env.authorization_endpoint,
            "token_endpoint":env.token_endpoint,"revocation_endpoint":env.revocation_endpoint,
            "jwks_uri":env.jwks_uri,"astra_cli_offline_access_supported":true
        })))
        .mount(&server)
        .await;
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","kid":"test"}"#);
    Mock::given(path(
        reqwest::Url::parse(&env.token_endpoint).unwrap().path(),
    ))
    .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "access_token":"test-access","refresh_token":"unpublished","token_type":"Bearer",
        "expires_in":300,"id_token":format!("{header}.e30.AA"),"scope":"offline_access"
    })))
    .expect(1)
    .mount(&server)
    .await;
    let verifying = Arc::new(Notify::new());
    let observed = verifying.clone();
    Mock::given(path(reqwest::Url::parse(&env.jwks_uri).unwrap().path()))
        .respond_with(move |_: &wiremock::Request| {
            observed.notify_one();
            ResponseTemplate::new(200).set_delay(Duration::from_secs(3600))
        })
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(
            reqwest::Url::parse(&env.revocation_endpoint)
                .unwrap()
                .path(),
        ))
        .and(body_string_contains("token=unpublished"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
    let discovery = UcDiscovery {
        issuer: env.issuer,
        client_id: "astra-cli".into(),
        moi_api_url: server.uri(),
        scope: "openid profile email astra:user aistudio:user".into(),
        resource: "astra-api".into(),
    };
    let (browser, authorization) = tokio::sync::oneshot::channel();
    let login = super::super::login_with_observer(
        &api,
        discovery,
        Arc::new(|_| Ok(())),
        false,
        async |raw| {
            browser.send(raw).unwrap();
            Ok(())
        },
    );
    let expire = async {
        tokio::time::timeout(Duration::from_secs(15), verifying.notified())
            .await
            .expect("login must reach verification after receiving the grant");
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(301)).await;
        tokio::time::resume();
    };
    let (result, (), ()) = tokio::join!(login, expire, deliver_browser_code(authorization));
    assert!(result.is_err());
    assert!(
        astra_credentials::native::NativeStore::new()
            .unwrap()
            .current()
            .is_err()
    );
}

#[tokio::test]
#[serial_test::serial]
async fn browser_exchange_deadline_settles_issued_grant_without_replacing_credentials() {
    use astra_credentials::native::NativeSession;
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    use serde_json::json;
    use std::sync::{Arc, atomic::AtomicUsize};
    use tokio::sync::Notify;

    let _home = crate::test_utils::HomeGuard::temp();
    let _auth = crate::test_utils::ProcessEnvGuard::set(
        "MOI_AUTH_DIR",
        _home.path().join(".moi"),
    );
    for recoverable in [true, false] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let issuer = format!("{origin}/realms/test");
        let env = Environment {
            issuer: issuer.clone(),
            astra_url: origin.clone(),
            moi_url: origin.clone(),
            authorization_endpoint: format!("{origin}/authorize"),
            token_endpoint: format!("{issuer}/protocol/openid-connect/token"),
            revocation_endpoint: format!("{issuer}/protocol/openid-connect/revoke"),
            jwks_uri: format!("{issuer}/protocol/openid-connect/certs"),
        };
        let store = NativeStore::new().unwrap();
        let (old, _) = store
            .publish(NativeSession {
                environment: env.clone(),
                generation: String::new(),
                subject: "existing-user".into(),
                session_id: "old-session".into(),
                astra_user_id: "existing-astra".into(),
                moi_principal_id: "existing-moi".into(),
                catalog_user_id: "existing-catalog".into(),
                access_token: "old-access".into(),
                refresh_token: "old-refresh".into(),
                expires_at: native::unix_now().unwrap() + 3600,
                workspace_id: None,
                role_id: None,
                refresh_pending: false,
            })
            .unwrap();
        let metadata = json!({
            "issuer":env.issuer, "authorization_endpoint":env.authorization_endpoint,
            "token_endpoint":env.token_endpoint,"revocation_endpoint":env.revocation_endpoint,
            "jwks_uri":env.jwks_uri,"astra_cli_offline_access_supported":true
        });
        let exchange_started = Arc::new(Notify::new());
        let release_exchange = Arc::new(Notify::new());
        let exchanges = Arc::new(AtomicUsize::new(0));
        let revoked = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/realms/test/.well-known/openid-configuration", get(move || async move { Json(metadata) }))
            .route("/realms/test/protocol/openid-connect/token", post({
                let (started, release, exchanges) = (exchange_started.clone(), release_exchange.clone(), exchanges.clone());
                move |body: String| {
                    let (started, release, exchanges) = (started.clone(), release.clone(), exchanges.clone());
                    async move {
                        assert!(body.contains("code=test-code"));
                        exchanges.fetch_add(1, Ordering::SeqCst);
                        started.notify_one();
                        release.notified().await;
                        if !recoverable {
                            std::future::pending::<()>().await;
                        }
                        Json(json!({
                            "access_token":"test-access","refresh_token":"unpublished","token_type":"Bearer",
                            "expires_in":300,"scope":"offline_access"
                        }))
                    }
                }
            }))
            .route("/realms/test/protocol/openid-connect/revoke", post({
                let revoked = revoked.clone();
                move |body: String| {
                    let revoked = revoked.clone();
                    async move {
                        assert!(body.contains("token=unpublished"));
                        revoked.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let api = astra_thin_client::ThinClient::new(&origin, None).unwrap();
        let discovery = UcDiscovery {
            issuer,
            client_id: "astra-cli".into(),
            moi_api_url: origin,
            scope: "openid profile email astra:user aistudio:user".into(),
            resource: "astra-api".into(),
        };
        let (browser, authorization) = tokio::sync::oneshot::channel();
        let login = super::super::login_with_observer(
            &api,
            discovery,
            Arc::new(|_| Ok(())),
            false,
            async |raw| {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(295)).await;
                tokio::time::resume();
                browser.send(raw).unwrap();
                Ok(())
            },
        );
        let expire = async {
            tokio::time::timeout(Duration::from_secs(310), exchange_started.notified())
                .await
                .expect("issuer must receive the authorization code");
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(6)).await;
            release_exchange.notify_one();
            if !recoverable {
                tokio::time::advance(Duration::from_secs(16)).await;
            }
            tokio::time::resume();
        };
        let (result, (), ()) = tokio::join!(login, expire, deliver_browser_code(authorization));
        server.abort();
        let error = result.unwrap_err();
        assert_eq!(store.current().unwrap().generation, old.generation);
        assert_eq!(exchanges.load(Ordering::SeqCst), 1);
        assert_eq!(revoked.load(Ordering::SeqCst), usize::from(recoverable));
        if recoverable {
            assert!(error.contains("sign-in timed out"), "{error}");
        } else {
            assert!(
                error.contains("remote sign-in outcome could not be confirmed"),
                "{error}"
            );
        }
    }
}
