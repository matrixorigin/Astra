#[cfg(unix)]
#[path = "support/device_login.rs"]
mod device_login;

#[tokio::test]
async fn memory_commands_report_full_details_and_search_failure_to_the_caller() {
    use wiremock::matchers::{body_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    let home = tempfile::tempdir().unwrap();
    let run = |args: &[&str], token: Option<&str>| {
        let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        let label = args.join(" ");
        cmd.env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("ASTRA_API_URL", server.uri())
            .env("TOKIO_WORKER_THREADS", "2")
            .kill_on_drop(true)
            .args([
                "--settings",
                r#"{"memory":{"retrieval_top_k":7}}"#,
                "memory",
            ])
            .args(args);
        if let Some(token) = token {
            cmd.env("ASTRA_ACCESS_TOKEN", token);
        }
        async move {
            tokio::time::timeout(std::time::Duration::from_secs(10), cmd.output())
                .await
                .unwrap_or_else(|_| panic!("memory {label} timed out"))
                .unwrap()
        }
    };
    let content = format!("{}last line", "first lines\n".repeat(20));
    Mock::given(method("GET"))
        .and(path("/memory/expand/fixture"))
        .and(header("authorization", "Bearer memory-command-test"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"memory_id":"fixture","content":content})),
        )
        .mount(&server)
        .await;
    let show = run(&["show", "fixture"], Some("memory-command-test")).await;
    assert!(show.status.success());
    assert!(String::from_utf8_lossy(&show.stderr).contains("last line"));

    Mock::given(method("POST"))
        .and(path("/memory/search"))
        .and(header("authorization", "Bearer memory-command-test"))
        .and(body_json(
            serde_json::json!({"query":"two words","top_k":7}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {"id":"full-memory-id","content":"a visible memory"}
        ])))
        .mount(&server)
        .await;
    let search = run(&["search", "two", "words"], Some("memory-command-test")).await;
    assert!(search.status.success());
    assert!(String::from_utf8_lossy(&search.stderr).contains("full-memory-id"));

    Mock::given(method("POST"))
        .and(path("/memory/search"))
        .and(header("authorization", "Bearer memory-command-test"))
        .and(body_json(serde_json::json!({"query":"fixture","top_k":7})))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let search = run(&["search", "fixture"], Some("memory-command-test")).await;
    assert!(!search.status.success());
    assert!(String::from_utf8_lossy(&search.stderr).contains("Memory search failed"));
    let unauthenticated = run(&["search", "fixture"], None).await;
    assert!(!unauthenticated.status.success());
    assert!(
        String::from_utf8_lossy(&unauthenticated.stderr)
            .contains("Unable to obtain a valid access token")
    );
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .all(|request| request.url.path() != "/skills"),
        "one-shot memory commands must not load the skill catalog"
    );
    let searches: Vec<serde_json::Value> = requests
        .iter()
        .filter(|request| {
            request.method.as_str() == "POST" && request.url.path() == "/memory/search"
        })
        .map(|request| serde_json::from_slice(&request.body).unwrap())
        .collect();
    assert_eq!(
        searches,
        [
            serde_json::json!({"query":"two words","top_k":7}),
            serde_json::json!({"query":"fixture","top_k":7}),
        ]
    );
}

#[tokio::test]
async fn memory_list_shows_records_and_can_continue() {
    use wiremock::matchers::{method, path, query_param, query_param_is_missing};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const FIRST: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const CURSOR: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let server = MockServer::start().await;
    let home = tempfile::tempdir().unwrap();
    for (cursor, items, next_cursor) in [
        (
            None,
            serde_json::json!([
                {"memory_id":FIRST,"memory_type":"working","content":"first note"},
                {"memory_id":CURSOR,"memory_type":"working","content":"second note"}
            ]),
            Some(CURSOR),
        ),
        (
            Some(CURSOR),
            serde_json::json!([{"memory_id":"99999999999999999999999999999999","memory_type":"working","content":"older user memory"}]),
            None,
        ),
    ] {
        let mut mock = Mock::given(method("GET"))
            .and(path("/memory/list"))
            .and(query_param("limit", "2"))
            .and(query_param("memory_type", "working"));
        mock = match cursor {
            Some(cursor) => mock.and(query_param("cursor", cursor)),
            None => mock.and(query_param_is_missing("cursor")),
        };
        mock.respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "items":items,"next_cursor":next_cursor
        })))
        .expect(1)
        .mount(&server)
        .await;
    }

    for cursor in [None, Some(CURSOR)] {
        let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        cmd.env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("ASTRA_API_URL", server.uri())
            .env("ASTRA_ACCESS_TOKEN", "fixture-token")
            .env("TOKIO_WORKER_THREADS", "2")
            .kill_on_drop(true)
            .args(["memory", "list", "--type", "working", "--limit", "2"]);
        if let Some(cursor) = cursor {
            cmd.args(["--cursor", cursor]);
        }
        let output = tokio::time::timeout(std::time::Duration::from_secs(10), cmd.output())
            .await
            .expect("memory list timed out")
            .unwrap();
        let text = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{text}");
        if cursor.is_none() {
            assert!(text.contains("[working] first note"), "{text}");
            assert!(text.contains(FIRST), "{text}");
            assert!(
                text.lines()
                    .any(|line| line.contains("second note") && line.ends_with(CURSOR)),
                "{text}"
            );
            assert!(text.contains(&format!("--cursor {CURSOR}")), "{text}");
        } else {
            assert!(text.contains("older user memory"), "{text}");
            assert!(!text.contains("More memories"), "{text}");
        }
    }
    for (limit, status, expected) in [("500", 200, "smaller --limit"), ("499", 401, "401")] {
        Mock::given(method("GET"))
            .and(path("/memory/list"))
            .and(query_param("limit", limit))
            .respond_with(ResponseTemplate::new(status).set_body_string(
                "x".repeat(astra_server_types::MEMORY_LIST_MAX_RESPONSE_BYTES + 1),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        cmd.env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("ASTRA_API_URL", server.uri())
            .env("ASTRA_ACCESS_TOKEN", "fixture-token")
            .env("TOKIO_WORKER_THREADS", "2")
            .args(["memory", "list", "--limit", limit])
            .kill_on_drop(true);
        let output = tokio::time::timeout(std::time::Duration::from_secs(10), cmd.output())
            .await
            .expect("oversized memory response timed out")
            .unwrap();
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(expected), "{error}");
        if status != 200 {
            assert!(!error.contains("smaller --limit"), "{error}");
        }
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 4);
}

#[cfg(unix)]
fn isolated_cli(root: &std::path::Path) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
    cmd.env_clear()
        .current_dir(root)
        .env("HOME", root)
        .env("MOI_AUTH_DIR", root.join(".moi"))
        .env("ASTRA_CLI_CREDENTIALS_DIR", root.join(".astra"))
        .env("ASTRA_LOCAL_STATE_ROOT", root.join("state"))
        .env("TOKIO_WORKER_THREADS", "2")
        .env("NO_COLOR", "1")
        .kill_on_drop(true);
    cmd
}

#[cfg(unix)]
async fn doctor_output(
    root: &std::path::Path,
    args: &[&str],
    environment_token: Option<&str>,
) -> String {
    let mut cmd = isolated_cli(root);
    cmd.args(args).arg("doctor");
    if let Some(token) = environment_token {
        cmd.env("ASTRA_ACCESS_TOKEN", token);
    }
    let output = tokio::time::timeout(std::time::Duration::from_secs(10), cmd.output())
        .await
        .expect("doctor timed out")
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[cfg(unix)]
async fn mock_refresh_keys(server: &wiremock::MockServer) {
    use wiremock::{
        Mock, ResponseTemplate,
        matchers::{method, path},
    };
    Mock::given(method("GET"))
        .and(path("/realms/moi/protocol/openid-connect/certs"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/native_refresh_jwks.json"),
            "application/json",
        ))
        .expect(1)
        .mount(server)
        .await;
}

#[cfg(unix)]
async fn mock_doctor_health(server: &wiremock::MockServer, calls: u64) {
    use wiremock::{
        Mock, ResponseTemplate,
        matchers::{method, path},
    };

    Mock::given(method("GET"))
        .and(path("/health"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"status":"healthy"})),
        )
        .expect(calls)
        .mount(server)
        .await;
}

#[cfg(unix)]
async fn run_recovery_action(
    root: &std::path::Path,
    output: &str,
    action: &str,
    extra: &[&str],
    environment: &[(&str, &str)],
) -> std::process::Output {
    let command = output
        .split('`')
        .find(|part| part.starts_with("astra ") && part.ends_with(&format!(" {action}")))
        .expect("doctor did not suggest the expected action");
    let mut args = shell_words::split(command).unwrap();
    assert_eq!(args.remove(0), "astra");
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        isolated_cli(root)
            .envs(environment.iter().copied())
            .args(args)
            .args(extra)
            .output(),
    )
    .await
    .expect("suggested action timed out")
    .unwrap()
}

#[cfg(unix)]
fn publish_doctor_session(
    root: &std::path::Path,
    astra_url: &str,
    issuer: &str,
    expires_at: i64,
) -> astra_credentials::native::NativeSession {
    use astra_credentials::native::{Environment, NativeSession, NativeStore};

    NativeStore::with_directory(root.join(".moi"))
        .publish(NativeSession {
            environment: Environment {
                issuer: issuer.into(),
                astra_url: astra_url.into(),
                moi_url: "https://moi.example.test".into(),
                authorization_endpoint: format!("{issuer}/protocol/openid-connect/auth"),
                token_endpoint: format!("{issuer}/protocol/openid-connect/token"),
                revocation_endpoint: format!("{issuer}/protocol/openid-connect/revoke"),
                jwks_uri: format!("{issuer}/protocol/openid-connect/certs"),
            },
            generation: String::new(),
            subject: "user".into(),
            session_id: "session".into(),
            astra_user_id: "astra-user".into(),
            moi_principal_id: "moi-user".into(),
            catalog_user_id: "catalog-user".into(),
            access_token: "synthetic-access".into(),
            refresh_token: "synthetic-refresh".into(),
            expires_at,
            workspace_id: None,
            role_id: None,
            refresh_pending: false,
        })
        .unwrap()
        .0
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_distinguishes_service_failures_from_rejected_credentials() {
    use fs2::FileExt;
    use serde_json::json;
    use std::os::unix::fs::OpenOptionsExt;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let session = publish_doctor_session(
        root.path(),
        &server.uri(),
        "https://uc.example.test/realms/moi",
        astra_credentials::native::unix_now().unwrap() + 3600,
    );
    let cases = [
        (
            200,
            json!({"status": "healthy", "database": "connected", "memoria": "disabled", "interaction_api_major": "3",
                "build_git_sha": "a".repeat(40), "build_git_dirty": false, "extra": "unexpected-private-content"}),
            503,
            "Healthy (database: connected, Memoria: disabled, interaction API: 3, build: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa)",
            "Could not verify sign-in (HTTP 503)",
        ),
        (
            200,
            json!({"status": "degraded", "database": "connected", "memoria": "unavailable",
                "memoria_probe_age_secs": 302}),
            503,
            "Degraded (database: connected, Memoria: unavailable when checked 5m 2s ago)",
            "Could not verify sign-in (HTTP 503)",
        ),
        (
            200,
            json!({"status": "unhealthy", "database": "unavailable", "memoria": "connected"}),
            401,
            "Unhealthy (database: unavailable, Memoria: connected)",
            "Server rejected your current sign-in",
        ),
        (
            200,
            json!({"status": ["unhealthy"], "database": "unexpected-private-content"}),
            503,
            "Server did not report a recognized health status.",
            "Could not verify sign-in (HTTP 503)",
        ),
        (
            503,
            json!({"status": "degraded"}),
            401,
            "Health check returned HTTP 503",
            "Server rejected your current sign-in",
        ),
    ];
    for (health_status, health, auth_status, health_hint, auth_hint) in cases {
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(health_status).set_body_json(health))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/auth/me"))
            .respond_with(ResponseTemplate::new(auth_status))
            .expect(1)
            .mount(&server)
            .await;
        let text = doctor_output(root.path(), &[], None).await;
        assert!(text.contains(health_hint), "{text}");
        assert!(text.contains(auth_hint), "{text}");
        assert!(!text.contains("unexpected-private-content"), "{text}");
        assert!(!text.contains("Run `astra login`"), "{text}");
        server.verify().await;
    }

    // An active rotation and an interrupted rotation need different guidance.
    let auth_path = root.path().join(".moi/auth.json");
    let mut state: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&auth_path).unwrap()).unwrap();
    state["sessions"][session.environment.key()]["refresh_pending"] = true.into();
    std::fs::write(&auth_path, serde_json::to_vec(&state).unwrap()).unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(
            root.path()
                .join(format!(".moi/refresh-{}.lock", session.environment.key())),
        )
        .unwrap();
    lock.lock_exclusive().unwrap();
    server.reset().await;
    mock_doctor_health(&server, 2).await;
    let text = doctor_output(root.path(), &[], None).await;
    assert!(text.contains("Sign-in refresh is in progress"), "{text}");
    assert!(!text.contains("Run `astra login`"), "{text}");
    drop(lock);
    let text = doctor_output(root.path(), &[], None).await;
    assert!(
        text.contains(&format!(
            "Sign-in needs to be renewed. Run `astra --api-url={} login`.",
            server.uri()
        )),
        "{text}"
    );
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_distinguishes_native_refresh_failure_outcomes() {
    use astra_credentials::native::{NativeStore, SignInStatus, unix_now};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    let server = MockServer::start().await;
    mock_doctor_health(&server, 4).await;
    Mock::given(path("/auth/me"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    let issuer = MockServer::start().await;
    mock_refresh_keys(&issuer).await;
    Mock::given(method("POST"))
        .and(path("/realms/moi/protocol/openid-connect/token"))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": "invalid_grant"})),
        )
        .expect(1)
        .mount(&issuer)
        .await;
    let gateway = MockServer::start().await;
    mock_refresh_keys(&gateway).await;
    Mock::given(method("POST"))
        .and(path("/realms/moi/protocol/openid-connect/token"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&gateway)
        .await;
    let unavailable_keys = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/realms/moi/protocol/openid-connect/certs"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&unavailable_keys)
        .await;
    Mock::given(method("POST"))
        .and(path("/realms/moi/protocol/openid-connect/token"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&unavailable_keys)
        .await;
    // Port zero cannot name a listening service and fails without a timeout.
    for (origin, hint, expected) in [
        (
            issuer.uri(),
            format!(
                "Sign-in needs to be renewed. Run `astra --api-url={} login`.",
                server.uri()
            ),
            SignInStatus::ReauthenticationRequired,
        ),
        (
            gateway.uri(),
            "Astra could not confirm the sign-in refresh.".to_string(),
            SignInStatus::RefreshOutcomeUnknown,
        ),
        (
            unavailable_keys.uri(),
            format!(
                "Could not reach the sign-in service. Retry `astra --api-url={} doctor`",
                server.uri()
            ),
            SignInStatus::SignedIn,
        ),
        (
            "http://127.0.0.1:0".to_string(),
            format!(
                "Could not reach the sign-in service. Retry `astra --api-url={} doctor`",
                server.uri()
            ),
            SignInStatus::SignedIn,
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        publish_doctor_session(
            root.path(),
            &server.uri(),
            &format!("{origin}/realms/moi"),
            unix_now().unwrap() - 1,
        );
        let text = doctor_output(root.path(), &[], None).await;
        assert!(text.contains(&hint), "{text}");
        let (_, status) = NativeStore::with_directory(root.path().join(".moi"))
            .status()
            .await
            .unwrap();
        assert_eq!(status, expected);
    }
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_checks_the_refreshed_native_credential_once() {
    doctor_refresh(false).await;
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_recovers_after_transient_issuer_failure_without_replaying_product_requests() {
    doctor_refresh(true).await;
}

#[cfg(unix)]
async fn doctor_refresh(transient: bool) {
    use astra_credentials::native::{NativeStore, unix_now};
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use rsa::{pkcs1::EncodeRsaPrivateKey, traits::PublicKeyParts};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let issuer = format!("{}/realms/moi", server.uri());
    publish_doctor_session(root.path(), &server.uri(), &issuer, unix_now().unwrap() - 1);

    let key = &*device_login::KEY;
    let der = key.to_pkcs1_der().unwrap();
    let mut jwt_header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    jwt_header.kid = Some("synthetic".into());
    let now = unix_now().unwrap();
    let access = jsonwebtoken::encode(
        &jwt_header,
        &serde_json::json!({"iss":issuer,"sub":"user","sid":"session","azp":"astra-cli",
            "aud":["astra-api","aistudio-api"],"iat":now,"exp":now+900}),
        &jsonwebtoken::EncodingKey::from_rsa_der(der.as_bytes()),
    )
    .unwrap();
    mock_doctor_health(&server, 1).await;
    if transient {
        Mock::given(method("POST"))
            .and(path("/realms/moi/protocol/openid-connect/token"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/realms/moi/.well-known/openid-configuration"))
            .and(wiremock::matchers::query_param(
                "astra_cli_refresh_policy",
                "1",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "issuer":issuer, "token_endpoint":format!("{issuer}/protocol/openid-connect/token"),
                "astra_cli_refresh_token_reusable":true
            })))
            .expect(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("POST"))
        .and(path("/realms/moi/protocol/openid-connect/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token":access, "refresh_token":"synthetic-rotated",
            "expires_in":900, "token_type":"Bearer"
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/realms/moi/protocol/openid-connect/certs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"keys":[{
            "kty":"RSA", "alg":"RS256", "use":"sig", "kid":"synthetic",
            "n":URL_SAFE_NO_PAD.encode(key.n().to_bytes_be()), "e":URL_SAFE_NO_PAD.encode(key.e().to_bytes_be())
        }]})))
        .expect(1).mount(&server).await;
    Mock::given(method("GET"))
        .and(path("/auth/me"))
        .and(header("authorization", format!("Bearer {access}")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"user_id":"astra-user","username":"user","email":"user@example.test","display_name":null})),
        )
        .expect(1)
        .mount(&server)
        .await;

    let text = doctor_output(root.path(), &[], None).await;
    assert!(text.contains("Logged in as user"), "{text}");
    assert!(!text.contains(&access), "{text}");
    assert_eq!(
        NativeStore::with_directory(root.path().join(".moi"))
            .current()
            .unwrap()
            .refresh_token,
        "synthetic-rotated"
    );
    let store = NativeStore::with_directory(root.path().join(".moi"));
    assert!(store.login_details(&store.current().unwrap()).1.is_some());
    server.verify().await;
}

#[tokio::test]
#[cfg(unix)]
async fn runner_terminal_uses_bound_credential_for_doctor_and_session_show() {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };
    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let startup = tempfile::NamedTempFile::new_in(root.path()).unwrap();
    serde_json::to_writer(
        startup.as_file(),
        &serde_json::json!({
            "type": "moi_runner_astra_v1", "api_url": server.uri(),
            "access_token": "moi-runner-terminal-v1.synthetic"
        }),
    )
    .unwrap();
    for (status, expected) in [
        (200, "Runner terminal authenticated"),
        (401, "Start a new terminal"),
        (503, "HTTP 503"),
    ] {
        server.reset().await;
        mock_doctor_health(&server, 1).await;
        Mock::given(method("GET"))
            .and(path("/model-access"))
            .and(header(
                "authorization",
                "Bearer moi-runner-terminal-v1.synthetic",
            ))
            .respond_with(
                ResponseTemplate::new(status).set_body_json(serde_json::json!({
                    "accesses": [], "offerings": [], "limit": 50, "total": 0,
                    "catalog_revision": "rev", "observed_at": "2026-01-01T00:00:00Z"
                })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let output = isolated_cli(root.path())
            .env("OPENSHELL_TERMINAL_STARTUP_FILE", startup.path())
            .env("ASTRA_ACCESS_TOKEN", "unrelated")
            .arg("doctor")
            .output()
            .await
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains(expected),
            "{stdout} {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            !stdout.contains("ASTRA_ACCESS_TOKEN") && !stdout.contains("synthetic"),
            "{stdout}"
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/sessions/terminal-session"))
        .and(header(
            "authorization",
            "Bearer moi-runner-terminal-v1.synthetic",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "session_id": "terminal-session"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let output = isolated_cli(root.path())
        .env("OPENSHELL_TERMINAL_STARTUP_FILE", startup.path())
        .env("ASTRA_ACCESS_TOKEN", "unrelated")
        .args(["session", "show", "terminal-session"])
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(body["session_id"], "terminal-session");
    server.verify().await;
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_uses_the_selected_environment_credential() {
    use astra_credentials::{CredentialStore, Profile, native::unix_now};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let url = server.uri();
    for (index, status, profile) in [
        (0, 200, None),
        (1, 200, Some("personal")),
        (2, 401, Some("missing")),
    ] {
        if index == 1 {
            CredentialStore::with_path(root.path().join(".astra/credentials.json"))
                .mutate(|file| {
                    file.profiles.insert(
                        "personal".into(),
                        Profile {
                            account_id: Some("legacy-account".into()),
                            access_token: Some("legacy-token".into()),
                            ..Default::default()
                        },
                    );
                })
                .unwrap();
            publish_doctor_session(
                root.path(),
                &url,
                "https://uc.example.test/realms/moi",
                unix_now().unwrap() + 3600,
            );
        }
        server.reset().await;
        mock_doctor_health(&server, 1).await;
        Mock::given(method("GET"))
            .and(path("/auth/me"))
            .and(header("authorization", "Bearer environment-token"))
            .respond_with(
                ResponseTemplate::new(status).set_body_json(
                    serde_json::json!({"user_id":"env-user-id","username":"env-user","email":"env@example.test","display_name":null}),
                ),
            )
            .expect(1)
            .mount(&server)
            .await;
        let mut args = vec!["--api-url", url.as_str()];
        if let Some(profile) = profile {
            args.extend(["--profile", profile]);
        }
        let text = doctor_output(root.path(), &args, Some("environment-token")).await;
        assert!(text.contains("ASTRA_ACCESS_TOKEN"), "{text}");
        assert!(!text.contains("environment-token"), "{text}");
        if status == 200 {
            assert!(text.contains("Logged in as env-user"), "{text}");
        } else {
            assert!(
                text.contains("Check or replace ASTRA_ACCESS_TOKEN"),
                "{text}"
            );
            assert!(!text.contains("astra auth status"), "{text}");
        }
        server.verify().await;
    }

    for (body, expected) in [
        (
            serde_json::json!({"error":"not authenticated"}),
            "invalid sign-in response",
        ),
        (
            serde_json::json!({"user_id":""}),
            "invalid sign-in response",
        ),
        (
            serde_json::json!({"user_id":"env-user-id"}),
            "Authenticated",
        ),
    ] {
        server.reset().await;
        mock_doctor_health(&server, 1).await;
        Mock::given(method("GET"))
            .and(path("/auth/me"))
            .and(header("authorization", "Bearer environment-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
        let text = doctor_output(
            root.path(),
            &["--api-url", &url, "--profile", "missing"],
            Some("environment-token"),
        )
        .await;
        assert!(text.contains(expected), "{text}");
        if expected != "Authenticated" {
            assert!(!text.contains("No issues found"), "{text}");
        }
        server.verify().await;
    }
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_does_not_use_legacy_credentials_replaced_during_health_check() {
    use astra_credentials::{CredentialStore, Profile};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::sync::Notify;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_json, method, path},
    };

    let root = tempfile::tempdir().unwrap();
    let login_server = MockServer::start().await;
    let login_url = login_server.uri();
    // Hold the health request until the concurrent login replaces the profile.
    let health_started = Arc::new(Notify::new());
    let release_health = Arc::new(Notify::new());
    let auth_checks = Arc::new(AtomicUsize::new(0));
    let observed_health = health_started.clone();
    let health_release = release_health.clone();
    let observed_auth_checks = auth_checks.clone();
    let app = axum::Router::new()
        .route(
            "/health",
            axum::routing::get(move || {
                let started = observed_health.clone();
                let release = health_release.clone();
                async move {
                    started.notify_one();
                    release.notified().await;
                    axum::Json(serde_json::json!({"status":"healthy"}))
                }
            }),
        )
        .route(
            "/auth/me",
            axum::routing::get(move || {
                let checks = observed_auth_checks.clone();
                async move {
                    checks.fetch_add(1, Ordering::SeqCst);
                    axum::Json(serde_json::json!({"user_id":"account-a"}))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let selected_url = format!("http://{}", listener.local_addr().unwrap());
    let selected_server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let store = CredentialStore::with_path(root.path().join(".astra/credentials.json"));
    store
        .mutate(|file| {
            file.profiles.insert(
                "personal".into(),
                Profile {
                    account_id: Some("account-a".into()),
                    access_token: Some("synthetic-account-a-token".into()),
                    refresh_token: Some("synthetic-account-a-refresh".into()),
                    ..Default::default()
                },
            );
        })
        .unwrap();

    Mock::given(method("POST"))
        .and(path("/auth/login"))
        .and(body_json(
            serde_json::json!({"username":"synthetic-user", "password":"synthetic-password"}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "user_id":"account-b",
            "access_token":"synthetic-account-b-token",
            "refresh_token":"synthetic-account-b-refresh"
        })))
        .expect(1)
        .mount(&login_server)
        .await;

    let mut doctor_command = isolated_cli(root.path());
    doctor_command.args([
        "--api-url",
        selected_url.as_str(),
        "--profile",
        "personal",
        "doctor",
    ]);
    let doctor = tokio::spawn(async move {
        tokio::time::timeout(std::time::Duration::from_secs(10), doctor_command.output())
            .await
            .expect("doctor timed out")
            .unwrap()
    });

    tokio::time::timeout(std::time::Duration::from_secs(5), health_started.notified())
        .await
        .expect("doctor did not begin its health check");

    let login = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        isolated_cli(root.path())
            .args([
                "--api-url",
                login_url.as_str(),
                "--profile",
                "personal",
                "login",
                "--username",
                "synthetic-user",
                "--password",
                "synthetic-password",
            ])
            .output(),
    )
    .await
    .expect("concurrent login timed out")
    .unwrap();
    assert!(
        login.status.success(),
        "{}",
        String::from_utf8_lossy(&login.stderr)
    );

    release_health.notify_one();
    let doctor = doctor.await.unwrap();
    assert!(doctor.status.success());
    let output = String::from_utf8(doctor.stdout).unwrap();
    assert!(output.contains("Sign-in changed"), "{output}");
    assert_eq!(
        auth_checks.load(Ordering::SeqCst),
        0,
        "doctor sent an auth check with credentials replaced during the health request"
    );
    selected_server.abort();
    login_server.verify().await;
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_distinguishes_in_flight_and_unconfirmed_legacy_refresh() {
    use astra_credentials::{CredentialStore, Profile};

    let root = tempfile::tempdir().unwrap();
    let server = wiremock::MockServer::start().await;
    let store = CredentialStore::with_path(root.path().join(".astra/credentials.json"));
    store
        .mutate(|file| {
            file.profiles.insert(
                "qa space".into(),
                Profile {
                    account_id: Some("legacy-account".into()),
                    access_token: Some("old-access".into()),
                    refresh_token: Some("old-refresh".into()),
                    refresh_pending: true,
                    ..Default::default()
                },
            );
        })
        .unwrap();
    mock_doctor_health(&server, 2).await;
    let url = server.uri();
    let args = ["--api-url", url.as_str(), "--profile", "qa space"];

    let rotation = store.try_lock_refresh("qa space").unwrap().unwrap();
    let text = doctor_output(root.path(), &args, None).await;
    assert!(text.contains("Sign-in refresh is in progress"), "{text}");
    assert!(!text.contains("sign in again"), "{text}");
    drop(rotation);

    let text = doctor_output(root.path(), &args, None).await;
    assert!(
        text.contains("The last sign-in refresh could not be confirmed"),
        "{text}"
    );
    assert!(text.contains("--profile='qa space' login"), "{text}");
    assert!(!text.contains("Try `astra"), "{text}");
    server.verify().await;
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert!(
        requests
            .iter()
            .all(|request| request.url.path() == "/health")
    );
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_guidance_recovers_legacy_credentials_on_the_selected_server() {
    use astra_credentials::{CredentialStore, Profile};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let configured_server = MockServer::start().await;
    let url = server.uri();
    std::fs::create_dir_all(root.path().join("state")).unwrap();
    std::fs::write(
        root.path().join("state/settings.json"),
        serde_json::to_vec(&serde_json::json!({"api_url": configured_server.uri()})).unwrap(),
    )
    .unwrap();
    let store = CredentialStore::with_path(root.path().join(".astra/credentials.json"));
    store
        .mutate(|file| {
            file.profiles.insert(
                "qa space".into(),
                Profile {
                    account_id: Some("legacy-account".into()),
                    access_token: Some("expired-access".into()),
                    refresh_token: Some("valid-refresh".into()),
                    ..Default::default()
                },
            );
        })
        .unwrap();
    mock_doctor_health(&server, 4).await;
    Mock::given(method("GET"))
        .and(path("/auth/me"))
        .and(header("authorization", "Bearer expired-access"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/auth/me"))
        .and(header("authorization", "Bearer renewed-access"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"user_id":"legacy-account","username":"alice","email":"alice@example.test","display_name":null})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST")).and(path("/auth/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "user_id":"legacy-account","access_token":"renewed-access","refresh_token":"renewed-refresh"
        }))).expect(2).mount(&server).await;
    Mock::given(method("POST"))
        .and(path("/auth/login"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;

    let args = ["--api-url", url.as_str(), "--profile", "qa space"];
    let text = doctor_output(root.path(), &args, None).await;
    assert!(
        text.contains("Server rejected your current sign-in"),
        "{text}"
    );
    let refresh = run_recovery_action(root.path(), &text, "refresh", &[], &[]).await;
    assert!(
        refresh.status.success(),
        "{}",
        String::from_utf8_lossy(&refresh.stderr)
    );
    let text = doctor_output(root.path(), &args, None).await;
    assert!(text.contains("Logged in as alice"), "{text}");

    store
        .mutate(|file| file.profiles.get_mut("qa space").unwrap().access_token = None)
        .unwrap();
    let text = doctor_output(root.path(), &args, None).await;
    assert!(text.contains("No usable saved sign-in"), "{text}");
    let refresh = run_recovery_action(root.path(), &text, "refresh", &[], &[]).await;
    assert!(
        refresh.status.success(),
        "{}",
        String::from_utf8_lossy(&refresh.stderr)
    );

    let text = doctor_output(
        root.path(),
        &["--api-url", &url, "--profile", "missing"],
        None,
    )
    .await;
    let login = run_recovery_action(
        root.path(),
        &text,
        "login",
        &[
            "--username",
            "synthetic-user",
            "--password",
            "synthetic-password",
        ],
        &[],
    )
    .await;
    assert!(!login.status.success());
    server.verify().await;
    assert!(
        configured_server
            .received_requests()
            .await
            .unwrap()
            .is_empty()
    );

    // A rejected refresh has an unconfirmed outcome and must not be replayed.
    server.reset().await;
    store
        .mutate(|file| {
            let profile = file.profiles.get_mut("qa space").unwrap();
            profile.access_token = Some("expired-access".into());
            profile.refresh_token = Some("revoked-refresh".into());
        })
        .unwrap();
    mock_doctor_health(&server, 2).await;
    Mock::given(method("GET"))
        .and(path("/auth/me"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/auth/refresh"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/auth/login"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    let text = doctor_output(root.path(), &args, None).await;
    assert!(text.contains("If refresh is rejected"), "{text}");
    let refresh = run_recovery_action(root.path(), &text, "refresh", &[], &[]).await;
    assert!(!refresh.status.success());
    let text = doctor_output(root.path(), &args, None).await;
    assert!(
        text.contains("The last sign-in refresh could not be confirmed"),
        "{text}"
    );
    assert!(!text.contains("If refresh is rejected"), "{text}");
    let retry = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        isolated_cli(root.path()).args(args).arg("refresh").output(),
    )
    .await
    .expect("refresh retry timed out")
    .unwrap();
    assert!(!retry.status.success());
    let login = run_recovery_action(
        root.path(),
        &text,
        "login",
        &[
            "--username",
            "synthetic-user",
            "--password",
            "synthetic-password",
        ],
        &[],
    )
    .await;
    assert!(!login.status.success());
    server.verify().await;
    assert!(
        configured_server
            .received_requests()
            .await
            .unwrap()
            .is_empty()
    );

    // A separate sign-in with an unavailable API does not establish rejection.
    server.reset().await;
    store
        .mutate(|file| {
            let profile = file.profiles.get_mut("qa space").unwrap();
            profile.access_token = Some("fresh-access".into());
            profile.refresh_token = Some("fresh-refresh".into());
            profile.refresh_pending = false;
        })
        .unwrap();
    mock_doctor_health(&server, 1).await;
    Mock::given(method("GET"))
        .and(path("/auth/me"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&server)
        .await;
    let text = doctor_output(root.path(), &args, None).await;
    assert!(
        text.contains("Could not verify sign-in (HTTP 503)"),
        "{text}"
    );
    assert!(!text.contains("If refresh is rejected"), "{text}");
    server.verify().await;
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_does_not_treat_session_metadata_as_a_legacy_login() {
    use astra_credentials::{CredentialStore, Profile};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let url = server.uri();
    CredentialStore::with_path(root.path().join(".astra/credentials.json"))
        .mutate(|file| {
            file.profiles.insert(
                "default".into(),
                Profile {
                    last_session_id: Some("session-1".into()),
                    ..Default::default()
                },
            );
        })
        .unwrap();
    mock_doctor_health(&server, 1).await;
    Mock::given(method("GET"))
        .and(path("/auth/methods"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "password": true, "memoria": null,
            "uc": {"issuer": format!("{url}/realms/moi"), "client_id": "astra-cli",
                "moi_api_url": url, "scope": "openid profile email astra:user aistudio:user", "resource": "astra-api"}
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/realms/moi/.well-known/openid-configuration"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&server)
        .await;

    let text = doctor_output(root.path(), &["--api-url", &url], None).await;
    assert!(
        text.contains(&format!("`astra --api-url={url} login`")),
        "{text}"
    );
    assert!(!text.contains("--profile=default"), "{text}");
    let login = run_recovery_action(root.path(), &text, "login", &[], &[]).await;
    assert!(!login.status.success());
    server.verify().await;
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_native_recovery_keeps_the_selected_server_when_environment_differs() {
    use astra_credentials::native::unix_now;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let other = MockServer::start().await;
    let url = server.uri();
    let other_url = other.uri();
    publish_doctor_session(
        root.path(),
        &url,
        &format!("{url}/realms/moi"),
        unix_now().unwrap() - 1,
    );
    mock_doctor_health(&server, 1).await;
    mock_refresh_keys(&server).await;
    Mock::given(method("POST"))
        .and(path("/realms/moi/protocol/openid-connect/token"))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": "invalid_grant"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/auth/methods"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"password": true, "uc": {}})),
        )
        .expect(1)
        .mount(&server)
        .await;

    let output = isolated_cli(root.path())
        .env("ASTRA_API_URL", &other_url)
        .args(["--api-url", &url, "doctor"])
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains(&format!("`astra --api-url={url} login`")),
        "{text}"
    );
    let login = run_recovery_action(
        root.path(),
        &text,
        "login",
        &[],
        &[("ASTRA_API_URL", &other_url)],
    )
    .await;
    assert!(!login.status.success());
    server.verify().await;
    assert!(other.received_requests().await.unwrap().is_empty());

    // Session recovery must retain the same native endpoint as well.
    server.reset().await;
    publish_doctor_session(
        root.path(),
        &url,
        &format!("{url}/realms/moi"),
        unix_now().unwrap() + 3600,
    );
    for (verb, status, body) in [
        (
            "GET",
            409,
            serde_json::json!({"error_code":"cancellation_recovery_required", "detail":"Recovery needed", "metadata":{"session_id":"s1"}}),
        ),
        (
            "POST",
            200,
            serde_json::json!({"session_id":"s1", "status":"cancelled", "execution_settled":true, "runs":[]}),
        ),
    ] {
        Mock::given(method(verb))
            .and(path("/sessions/s1/cancel"))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
    }
    let status = isolated_cli(root.path())
        .env("ASTRA_API_URL", &other_url)
        .args(["--api-url", &url, "session", "status", "s1"])
        .output()
        .await
        .unwrap();
    assert!(!status.status.success());
    let detail = String::from_utf8(status.stderr).unwrap();
    let cancel = run_recovery_action(
        root.path(),
        &detail,
        "session cancel s1",
        &[],
        &[("ASTRA_API_URL", &other_url)],
    )
    .await;
    assert!(
        cancel.status.success(),
        "{}",
        String::from_utf8_lossy(&cancel.stderr)
    );
    server.verify().await;
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_does_not_disclose_sensitive_server_url_in_output_or_recovery() {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let other = MockServer::start().await;
    let sensitive = format!(
        "{}?token=synthetic-query#synthetic-fragment",
        server
            .uri()
            .replacen("http://", "http://synthetic-user:synthetic-password@", 1)
    );
    mock_doctor_health(&server, 1).await;
    Mock::given(method("POST"))
        .and(path("/auth/login"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;

    let output = isolated_cli(root.path())
        .env("ASTRA_API_URL", other.uri())
        .args(["--api-url", &sensitive, "--profile", "qa", "doctor"])
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    for secret in [
        "synthetic-user",
        "synthetic-password",
        "synthetic-query",
        "synthetic-fragment",
    ] {
        assert!(
            !text.contains(secret) && !stderr.contains(secret),
            "secret leaked"
        );
    }
    assert!(text.contains("sensitive URL details omitted"), "{text}");
    assert!(
        text.contains("ASTRA_API_URL set to the current server URL"),
        "{text}"
    );
    assert!(text.contains("`astra --profile=qa login`"), "{text}");
    let login = run_recovery_action(
        root.path(),
        &text,
        "login",
        &["--username", "login-user", "--password", "login-password"],
        &[("ASTRA_API_URL", &sensitive)],
    )
    .await;
    assert!(!login.status.success());
    server.verify().await;
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_handles_unusable_environment_bearers_and_profile_fallback() {
    use astra_credentials::{CredentialStore, Profile, native::unix_now};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    const EXPIRED: &str = "e30.eyJleHAiOjF9.sig";
    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let url = server.uri();
    mock_doctor_health(&server, 3).await;
    Mock::given(method("GET"))
        .and(path("/auth/me"))
        .and(header("authorization", "Bearer legacy-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            serde_json::json!({"user_id":"legacy-account","username":"legacy-user","email":"legacy@example.test","display_name":null}),
        ))
        .expect(1)
        .mount(&server)
        .await;

    for token in [EXPIRED, ""] {
        let text = doctor_output(root.path(), &["--api-url", &url], Some(token)).await;
        assert!(
            text.contains("ASTRA_ACCESS_TOKEN is unusable. Replace it, or unset it and run"),
            "{text}"
        );
        assert!(
            text.contains(&format!("astra --api-url={url} login")),
            "{text}"
        );
        if !token.is_empty() {
            assert!(!text.contains(token), "{text}");
        }
    }
    CredentialStore::with_path(root.path().join(".astra/credentials.json"))
        .mutate(|file| {
            file.profiles.insert(
                "personal".into(),
                Profile {
                    account_id: Some("legacy-account".into()),
                    access_token: Some("legacy-token".into()),
                    ..Default::default()
                },
            );
        })
        .unwrap();
    let text = doctor_output(
        root.path(),
        &["--api-url", &url, "--profile", "personal"],
        Some(EXPIRED),
    )
    .await;
    assert!(text.contains("Logged in as legacy-user"), "{text}");
    assert!(!text.contains("ASTRA_ACCESS_TOKEN is unusable"), "{text}");
    server.verify().await;

    server.reset().await;
    mock_doctor_health(&server, 1).await;
    Mock::given(method("GET"))
        .and(path("/auth/me"))
        .and(header("authorization", "Bearer legacy-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "user_id":"other-account", "username":"other-user"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let text = doctor_output(
        root.path(),
        &["--api-url", &url, "--profile", "personal"],
        Some(EXPIRED),
    )
    .await;
    assert!(
        text.contains("different account for the selected sign-in"),
        "{text}"
    );
    assert!(!text.contains("Logged in as other-user"), "{text}");
    server.verify().await;

    publish_doctor_session(
        root.path(),
        &url,
        "https://uc.example.test/realms/moi",
        unix_now().unwrap() + 3600,
    );
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        isolated_cli(root.path())
            .env("ASTRA_ACCESS_TOKEN", EXPIRED)
            .arg("doctor")
            .output(),
    )
    .await
    .expect("doctor timed out")
    .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("unset it to use MOI"), "{error}");
    assert!(!error.contains(EXPIRED), "{error}");

    server.reset().await;
    mock_doctor_health(&server, 1).await;
    Mock::given(method("GET"))
        .and(path("/auth/me"))
        .and(header("authorization", "Bearer synthetic-access"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "user_id":"astra-user", "username":"native-user", "email":"native@example.test", "display_name":null
        })))
        .expect(1).mount(&server).await;
    let text = doctor_output(root.path(), &[], None).await;
    assert!(text.contains("Logged in as native-user"), "{text}");
    server.verify().await;
}

#[tokio::test]
#[cfg(unix)]
async fn doctor_keeps_legacy_profile_login_guidance_when_native_sign_in_exists() {
    use astra_credentials::{CredentialStore, Profile, native::unix_now};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, path},
    };

    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let url = server.uri();
    mock_doctor_health(&server, 4).await;
    Mock::given(path("/auth/me"))
        .and(header("authorization", "Bearer synthetic-legacy"))
        .respond_with(ResponseTemplate::new(401))
        .expect(2)
        .mount(&server)
        .await;
    let store = CredentialStore::with_path(root.path().join(".astra/credentials.json"));
    store
        .mutate(|file| {
            file.profiles.insert(
                "qa space".into(),
                Profile {
                    account_id: Some("legacy-account".into()),
                    access_token: Some("synthetic-legacy".into()),
                    ..Default::default()
                },
            );
        })
        .unwrap();
    store
        .mutate(|file| {
            file.current_profile = Some("qa space".into());
            file.profiles.get_mut("qa space").unwrap().access_token = None;
        })
        .unwrap();
    let text = doctor_output(root.path(), &["--api-url", &url], None).await;
    assert!(text.contains("No usable saved sign-in"), "{text}");
    assert!(
        text.contains(&format!("astra --api-url={url} --profile='qa space' login")),
        "{text}"
    );
    store
        .mutate(|file| {
            file.profiles.get_mut("qa space").unwrap().access_token =
                Some("synthetic-legacy".into());
        })
        .unwrap();
    let args = ["--api-url", &url, "--profile", "qa space"];
    for native in [false, true] {
        if native {
            publish_doctor_session(
                root.path(),
                &url,
                "https://uc.example.test/realms/moi",
                unix_now().unwrap() + 3600,
            );
        }
        let text = doctor_output(root.path(), &args, None).await;
        assert!(
            text.contains("Server rejected your current sign-in (HTTP 401)"),
            "{text}"
        );
        assert!(
            text.contains(&format!("astra --api-url={url} --profile='qa space' login")),
            "{text}"
        );
        assert!(!text.contains("astra auth status"), "{text}");
    }

    store
        .mutate(|file| {
            file.profiles.get_mut("qa space").unwrap().access_token = None;
        })
        .unwrap();
    let text = doctor_output(root.path(), &args, None).await;
    assert!(text.contains("No usable saved sign-in"), "{text}");
    assert!(
        text.contains(&format!("astra --api-url={url} --profile='qa space' login")),
        "{text}"
    );
    assert!(!text.contains("Run `astra login`"), "{text}");
}

#[tokio::test]
async fn session_status_uses_the_chat_bearer_and_reports_the_observed_state() {
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    let credentials = tempfile::tempdir().unwrap();
    let cli = || {
        let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        cmd.env_clear()
            .current_dir(credentials.path())
            .env("HOME", credentials.path())
            .env("ASTRA_API_URL", server.uri())
            .env("ASTRA_ACCESS_TOKEN", "session-status-test")
            .env("ASTRA_CLI_CREDENTIALS_DIR", credentials.path())
            .env("MOI_AUTH_DIR", credentials.path())
            .env("ASTRA_DISABLE_AUTO_UPGRADE", "1")
            .env("NO_COLOR", "1");
        cmd
    };
    for status in ["waiting", "paused"] {
        Mock::given(method("GET"))
            .and(path(format!("/chat/runs/{status}/cancel")))
            .and(header("authorization", "Bearer session-status-test"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                serde_json::json!({"run_id":status,"status":status,"execution_settled":false}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let output = cli()
            .args(["session", "status", "--run", status])
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            format!("Run {status} is {status}.")
        );
    }
    for (verb, code, body) in [
        (
            "GET",
            409,
            serde_json::json!({"error_code":"cancellation_recovery_required","detail":"An outstanding tool needs reconciliation.","metadata":{"session_id":"s1"}}),
        ),
        (
            "POST",
            200,
            serde_json::json!({"session_id":"s1","status":"cancelled","execution_settled":true,"runs":[]}),
        ),
    ] {
        Mock::given(method(verb))
            .and(path("/sessions/s1/cancel"))
            .and(header("authorization", "Bearer session-status-test"))
            .respond_with(ResponseTemplate::new(code).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
    }
    let status = cli()
        .env_remove("ASTRA_API_URL")
        .args([
            "--profile",
            "qa space",
            "--api-url",
            &server.uri(),
            "session",
            "status",
            "s1",
        ])
        .output()
        .await
        .unwrap();
    assert!(!status.status.success());
    let stderr = String::from_utf8(status.stderr).unwrap();
    let cancel = stderr
        .split('`')
        .find(|cmd| cmd.starts_with("astra ") && cmd.ends_with(" session cancel s1"))
        .unwrap_or_else(|| panic!("{stderr}"));
    let recovery = shell_words::split(cancel).unwrap();
    assert!(recovery.contains(&"--profile=qa space".into()));
    assert!(recovery.contains(&format!("--api-url={}", server.uri())));
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.method == "GET")
    );
    let settled = cli()
        .env_remove("ASTRA_API_URL")
        .args(&recovery[1..])
        .output()
        .await
        .unwrap();
    assert!(
        settled.status.success(),
        "{}",
        String::from_utf8_lossy(&settled.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&settled.stdout).unwrap();
    assert_eq!(receipt["execution_settled"], true);
    assert_eq!(server.received_requests().await.unwrap().len(), 4);
}

#[cfg(unix)]
#[test]
fn completion_stops_quietly_when_the_consumer_closes_stdout() {
    assert_public_stdout_closes_quietly(&["completion", "zsh"]);
}

#[cfg(unix)]
#[test]
fn help_stops_quietly_when_the_consumer_closes_stdout() {
    assert_public_stdout_closes_quietly(&["--help"]);
}

#[cfg(unix)]
#[test]
fn config_list_stops_quietly_when_the_consumer_closes_stdout() {
    assert_public_stdout_closes_quietly(&["config", "list"]);
}

#[cfg(unix)]
#[test]
fn closed_stdout_state_is_process_local() {
    use std::process::{Command, Stdio};

    let open_consumer = Command::new(env!("CARGO_BIN_EXE_astra"))
        .arg("--version")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn independent Astra process");
    assert_public_stdout_closes_quietly(&["completion", "zsh"]);
    let output = open_consumer
        .wait_with_output()
        .expect("wait for independent Astra process");

    assert!(
        output.status.success(),
        "sibling process must remain healthy"
    );
    assert!(
        !output.stdout.is_empty(),
        "version output must be preserved"
    );
    assert!(output.stderr.is_empty(), "version stderr must remain quiet");
}

#[test]
fn public_stdout_has_no_direct_writer_bypass() {
    fn visit(dir: &std::path::Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read Astra CLI source tree") {
            let path = entry.expect("read source entry").path();
            if path.is_dir() {
                visit(&path, files);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                files.push(path);
            }
        }
    }

    let source_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let sink_path = source_root.join("cli/stream/output_sink.rs");
    let mut files = Vec::new();
    visit(&source_root, &mut files);
    for path in files {
        if path == sink_path {
            continue;
        }
        let source = std::fs::read_to_string(&path).expect("read Astra CLI source");
        let compact = source
            .chars()
            .filter(|ch| !ch.is_whitespace())
            .collect::<String>();
        let without_terminal_queries = compact
            .replace("std::io::stdout().is_terminal()", "")
            .replace("io::stdout().is_terminal()", "")
            .replace("std::io::IsTerminal::is_terminal(&std::io::stdout())", "");
        assert!(
            !without_terminal_queries.contains("io::stdout()"),
            "public stdout write bypasses output_sink: {}",
            path.display()
        );
    }
}

#[cfg(unix)]
#[test]
fn short_output_without_newline_closes_quietly() {
    use std::io::{BufRead as _, Read as _, Write as _};
    use std::os::unix::process::ExitStatusExt;
    use std::process::{Command, Stdio};

    let mut child = Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "short_output_without_newline_probe",
            "--nocapture",
        ])
        .env("ASTRA_SHORT_STDOUT_PROBE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn short-output probe");

    // Keep stdout open while libtest lists and starts the selected test. The
    // probe announces that it owns execution before the parent closes the
    // consumer, making the EPIPE belong to Astra's output sink rather than to
    // libtest's own status rendering.
    let mut stderr = std::io::BufReader::new(child.stderr.take().expect("piped stderr"));
    let mut ready = String::new();
    stderr.read_line(&mut ready).expect("read probe readiness");
    assert_eq!(ready, "ASTRA_SHORT_STDOUT_PROBE_READY\n");
    drop(child.stdout.take().expect("piped stdout"));
    child
        .stdin
        .take()
        .expect("piped stdin")
        .write_all(b"go")
        .expect("release short-output probe");
    let status = child.wait().expect("wait for short-output probe");
    let mut remaining_stderr = String::new();
    stderr
        .read_to_string(&mut remaining_stderr)
        .expect("read remaining probe stderr");

    assert_eq!(status.signal(), None);
    assert_eq!(status.code(), Some(141));
    assert!(
        !remaining_stderr.contains("panicked") && !remaining_stderr.contains("Broken pipe"),
        "closed stdout must not produce a panic: {remaining_stderr}"
    );
}

#[cfg(unix)]
#[test]
fn short_output_without_newline_probe() {
    if std::env::var_os("ASTRA_SHORT_STDOUT_PROBE").is_none() {
        return;
    }
    astra_cli::cli::stream::output_sink::configure_process_output_signals()
        .expect("set production signal policy");
    eprintln!("ASTRA_SHORT_STDOUT_PROBE_READY");
    let mut release = [0_u8; 1];
    std::io::Read::read_exact(&mut std::io::stdin(), &mut release)
        .expect("wait for parent to close stdout");
    let _ = astra_cli::cli::stream::output_sink::write_stdout_fmt(format_args!("short"));
    let _ = astra_cli::cli::stream::output_sink::flush_stdout();
    std::process::exit(astra_cli::cli::stream::output_sink::resolved_exit_code(0));
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_stream_closed_after_run_binding_cancels_exact_server_run() {
    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::extract::Path;
    use axum::http::{Response, header};
    use axum::routing::{delete, get, post};
    use std::convert::Infallible;
    use std::os::unix::process::ExitStatusExt;
    use std::process::Stdio;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncBufReadExt as _;

    let (release_final_text, final_text_release) = tokio::sync::oneshot::channel::<()>();
    let final_text_release = Arc::new(tokio::sync::Mutex::new(Some(final_text_release)));
    let release_for_stream = final_text_release.clone();
    let cancel_count = Arc::new(AtomicUsize::new(0));
    let cancel_count_for_route = cancel_count.clone();
    let model_count = Arc::new(AtomicUsize::new(0));
    let model_count_for_route = model_count.clone();
    let chat_count = Arc::new(AtomicUsize::new(0));
    let chat_count_for_route = chat_count.clone();

    let app = Router::new()
        .route("/agents/edge", post(|| async { axum::Json(serde_json::json!({"ok": true})) }))
        // One-shot pipeline construction always discovers the authenticated
        // remote skill catalog before opening /chat/stream. An empty page is
        // the generic valid contract for a user with no published skills.
        .route(
            "/skills",
            get(|| async {
                axum::Json(serde_json::json!({
                    "skills": [],
                    "total": 0,
                    "limit": 100,
                    "next_cursor": null
                }))
            }),
        )
        .route(
            "/models",
            get(move || {
                let model_count_for_route = model_count_for_route.clone();
                async move {
                    model_count_for_route.fetch_add(1, Ordering::SeqCst);
                    pipe_model_catalog()
                }
            }),
        )
        .route(
            "/chat/stream",
            post(move || {
                let release_for_stream = release_for_stream.clone();
                let chat_count_for_route = chat_count_for_route.clone();
                async move {
                    chat_count_for_route.fetch_add(1, Ordering::SeqCst);
                    let release = release_for_stream
                        .lock()
                        .await
                        .take()
                        .expect("one chat stream");
                    let stream = futures_util::stream::unfold(
                        (0_u8, Some(release)),
                        |(phase, release)| async move {
                            match phase {
                                0 => Some((
                                    Ok::<Bytes, Infallible>(Bytes::from_static(
                                        b"data: {\"type\":\"session_info\",\"session_id\":\"pipe-session\",\"run_id\":\"pipe-run\"}\n\n",
                                    )),
                                    (1, release),
                                )),
                                1 => {
                                    release.expect("final text release").await.ok();
                                    Some((
                                        Ok(Bytes::from_static(
                                            b"data: {\"type\":\"text_delta\",\"content\":\"answer after binding\"}\n\ndata: {\"type\":\"text_done\",\"full_text\":\"answer after binding\"}\n\ndata: {\"type\":\"usage\",\"input_tokens\":1,\"output_tokens\":3}\n\ndata: {\"type\":\"turn_complete\",\"has_tool_calls\":false,\"continuation_owner\":\"server\",\"tool_calls_count\":0,\"observation_tool_calls_count\":0,\"tools_used\":[],\"llm_rounds\":1}\n\ndata: [DONE]\n\n",
                                        )),
                                        (2, None),
                                    ))
                                }
                                _ => None,
                            }
                        },
                    );
                    Response::builder()
                        .status(200)
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .header(
                            astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                            astra_server_types::AGENT_INTERACTION_API_MAJOR,
                        )
                        .body(Body::from_stream(stream))
                        .expect("SSE response")
                }
            }),
        )
        .route(
            "/chat/runs/{run_id}",
            delete(move |Path(run_id): Path<String>| {
                let cancel_count_for_route = cancel_count_for_route.clone();
                async move {
                    assert_eq!(run_id, "pipe-run");
                    cancel_count_for_route.fetch_add(1, Ordering::SeqCst);
                    axum::Json(serde_json::json!({
                        "run_id": run_id,
                        "status": "cancelled",
                        "execution_settled": true
                    }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock Astra server");
    let base_url = format!("http://{}", listener.local_addr().expect("mock address"));
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve mock Astra API");
    });

    let home = tempfile::tempdir().expect("isolated Astra home");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
    child
        .args([
            "--api-url",
            &base_url,
            "--profile",
            "pipe-e2e",
            "--model",
            "mock-model",
            "--no-instructions",
            "--print",
            "--output-format",
            "stream-json",
            "exercise active output lifecycle",
        ])
        .current_dir(home.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join(".config"))
        .env("XDG_CACHE_HOME", home.path().join(".cache"))
        .env("XDG_DATA_HOME", home.path().join(".local/share"))
        .env("ASTRA_ACCESS_TOKEN", "pipe-e2e-token")
        .env("ASTRA_API_URL", &base_url)
        .env("NO_COLOR", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = child.spawn().expect("spawn active-stream Astra");
    let mut stdout_lines =
        tokio::io::BufReader::new(child.stdout.take().expect("piped stdout")).lines();
    let mut stdout = String::new();
    loop {
        let line = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            stdout_lines.next_line(),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "Astra must bind the streamed run; models={}, chats={}, stdout so far: {stdout}",
                model_count.load(Ordering::SeqCst),
                chat_count.load(Ordering::SeqCst),
            )
        })
        .expect("read Astra stdout");
        let Some(line) = line else {
            use tokio::io::AsyncReadExt;
            let mut stderr = String::new();
            child
                .stderr
                .take()
                .expect("piped stderr")
                .read_to_string(&mut stderr)
                .await
                .expect("read early-exit stderr");
            panic!(
                "Astra exited before binding the streamed run; stdout: {stdout}; stderr: {stderr}"
            );
        };
        stdout.push_str(&line);
        stdout.push('\n');
        let bound = serde_json::from_str::<serde_json::Value>(&line)
            .ok()
            .is_some_and(|event| {
                event["type"] == "sse_event"
                    && event["event"]["type"] == "session_info"
                    && event["event"]["run_id"] == "pipe-run"
            });
        if bound {
            break;
        }
    }

    // The machine stream's accepted session_info record proves the exact
    // durable owner was captured before the consumer disappears.
    drop(stdout_lines);
    release_final_text
        .send(())
        .expect("release final text after stdout closure");
    let status = tokio::time::timeout(std::time::Duration::from_secs(15), child.wait())
        .await
        .expect("Astra must settle the closed output")
        .expect("wait for active-stream Astra");
    let mut stderr = String::new();
    tokio::io::AsyncReadExt::read_to_string(
        &mut child.stderr.take().expect("piped stderr"),
        &mut stderr,
    )
    .await
    .expect("read final stderr");
    server.abort();

    assert_eq!(status.signal(), None, "closed stdout is not a signal");
    assert_eq!(status.code(), Some(141), "closed stdout is explicit EPIPE");
    assert_eq!(
        cancel_count.load(Ordering::SeqCst),
        1,
        "the exact bound server run must be cancelled and settled once"
    );
    assert!(
        !stderr.contains("panicked") && !stderr.contains("Broken pipe"),
        "active stdout closure must remain panic-free: {stderr}"
    );
}

#[cfg(unix)]
fn assert_public_stdout_closes_quietly(args: &[&str]) {
    use std::os::unix::process::ExitStatusExt;
    use std::process::{Command, Stdio};

    let mut child = Command::new(env!("CARGO_BIN_EXE_astra"))
        .args(args)
        .env("NO_COLOR", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn astra command");

    // Close before the child can write. Unlike a real `head -1` process this
    // cannot race with a small producer completing into the kernel pipe
    // buffer, so the child-status assertion is deterministic.
    drop(child.stdout.take().expect("piped stdout"));

    let output = child.wait_with_output().expect("wait for astra completion");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.signal(),
        None,
        "closed stdout is not a signal"
    );
    assert_eq!(
        output.status.code(),
        Some(141),
        "closed stdout has explicit Unix pipeline status: {args:?}"
    );
    assert!(
        !stderr.contains("panicked") && !stderr.contains("Broken pipe"),
        "closed stdout must not produce a panic: {stderr}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn closed_child_stdin_is_an_io_error_not_a_process_signal() {
    use std::os::unix::process::ExitStatusExt;

    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", "closed_child_stdin_sigpipe_probe", "--nocapture"])
        .env("ASTRA_CLOSED_CHILD_STDIN_SIGPIPE_PROBE", "1")
        .output()
        .expect("spawn isolated child-stdin probe");
    assert_eq!(
        output.status.signal(),
        None,
        "a recoverable child-stdin EPIPE must not kill Astra: {:?}",
        output.status
    );
    assert!(output.status.success(), "probe must observe BrokenPipe");
}

#[cfg(target_os = "linux")]
#[test]
fn closed_child_stdin_sigpipe_probe() {
    if std::env::var_os("ASTRA_CLOSED_CHILD_STDIN_SIGPIPE_PROBE").is_none() {
        return;
    }
    use std::io::Write as _;
    use std::process::Stdio;

    astra_cli::cli::stream::output_sink::configure_process_output_signals()
        .expect("set production signal policy");
    let mut child = std::process::Command::new("sh")
        .args(["-c", "exit 0"])
        .stdin(Stdio::piped())
        .spawn()
        .expect("spawn early-exit child");
    let mut stdin = child.stdin.take().expect("child stdin");
    child.wait().expect("early-exit child");
    let error = stdin
        .write_all(b"glob candidate\n")
        .expect_err("closed child stdin must report EPIPE");
    assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
}

fn pipe_model_catalog() -> axum::Json<serde_json::Value> {
    axum::Json(serde_json::json!({
    "items": [{
        "offering_id": "pipe-offering",
        "access_id": "pipe-access",
        "access_kind": "self_hosted",
        "access_label": "Pipe E2E",
        "execution_placement": "server",
        "name": "mock-model",
        "provider": "mock",
        "description": null,
        "is_active": true,
        "context_window": 128000,
        "max_completion_tokens": null,
        "architecture": null,
        "thinking_capability": null
    }],
    "next_cursor": null,
    "limit": 50,
    "total": 1,
    "catalog_revision": "sha256:pipe-e2e"
    }))
}

#[cfg(unix)]
#[tokio::test]
async fn local_work_setup_failures_report_the_last_confirmed_side_effect() {
    use std::{process::Stdio, sync::Arc, time::Duration};
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
    const ID: &str = "395d819b-81a7-4cc0-9aa8-3666ec1ac194";
    let binding = format!("/v1/works/session-bindings/{ID}");
    for (paused, expected) in [
        (Some("/models"), "before creating the Work session"),
        (Some("/sessions"), "Session creation is unconfirmed"),
        (Some(binding.as_str()), "Binding is unconfirmed"),
        (Some("/skills"), "Work was bound"),
        (None, "native collaborator capacity"),
    ] {
        let server = MockServer::start().await;
        let started = Arc::new(tokio::sync::Notify::new());
        for (route, body) in [
            ("/models", pipe_model_catalog().0),
            ("/agents/edge", serde_json::json!({"ok":true})),
            ("/sessions", serde_json::json!({"session_id":ID})),
            (
                binding.as_str(),
                serde_json::json!({"overview":{
                    "work_id":"work-1","goal":{"goal":"goal"},
                    "delivery_branch":{"work_id":"work-1","branch_id":"branch-1"}
                }}),
            ),
            (
                "/skills",
                serde_json::json!({"skills":[],"total":0,"limit":100,"next_cursor":null}),
            ),
        ] {
            let received = started.clone();
            let delay = Some(route) == paused;
            Mock::given(path(route.to_owned()))
                .respond_with(move |_: &wiremock::Request| {
                    if delay {
                        received.notify_one();
                        ResponseTemplate::new(200).set_delay(Duration::from_secs(60))
                    } else {
                        ResponseTemplate::new(200).set_body_json(&body)
                    }
                })
                .mount(&server)
                .await;
        }
        Mock::given(path("/chat/stream"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let home = tempfile::tempdir().unwrap();
        let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        cmd.env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("ASTRA_LOCAL_STATE_ROOT", home.path().join("state"))
            .env("ASTRA_API_URL", "http://127.0.0.1:1")
            .arg("--api-url")
            .arg(server.uri());
        if paused.is_none() {
            // Authenticated, but no local collaborator executable is available.
            use astra_credentials::{CredentialStore, Profile};
            CredentialStore::with_path(home.path().join(".astra/credentials.json"))
                .mutate(|file| {
                    file.profiles.insert(
                        "personal".into(),
                        Profile {
                            account_id: Some("account-a".into()),
                            access_token: Some("offline-fixture-token".into()),
                            ..Default::default()
                        },
                    );
                })
                .unwrap();
            cmd.args(["--profile", "personal"])
                .env("PATH", home.path())
                .env("ASTRA_NATIVE_COLLABORATORS", "1");
        } else {
            cmd.env("ASTRA_ACCESS_TOKEN", "offline-fixture-token");
        }
        let child = cmd
            .args([
                "--model",
                "mock-model",
                "work",
                "start",
                "goal",
                "--workspace",
                ".",
                "--permission-mode",
                "deny",
            ])
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let timeout = Duration::from_secs(15);
        if let Some(route) = paused {
            tokio::time::timeout(timeout, started.notified())
                .await
                .expect(route);
            let pid = nix::unistd::Pid::from_raw(child.id().unwrap() as i32);
            nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).unwrap();
        }
        let output = tokio::time::timeout(timeout, child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(
            error.contains(expected) && error.contains("No Chat turn was sent"),
            "{error}"
        );
        if paused == Some(binding.as_str()) {
            assert!(
                error.contains(&format!("--api-url={} work binding {ID}", server.uri())),
                "{error}"
            );
        }
        if matches!(paused, Some("/skills") | None) {
            assert!(
                error.contains(" work show work-1 --branch branch-1"),
                "{error}"
            );
            assert!(
                error.contains(" work continue work-1 --branch branch-1 --use-goal"),
                "{error}"
            );
            assert!(
                error.contains("without local --workspace or --permission-mode"),
                "{error}"
            );
            assert!(!error.contains("Resume this session"), "{error}");
            let commands: Vec<_> = error
                .split('`')
                .filter(|part| part.starts_with("astra "))
                .collect();
            assert_eq!(commands.len(), 2, "{error}");
            for command in commands {
                let args = shell_words::split(command).unwrap();
                assert!(
                    args.contains(&format!("--api-url={}", server.uri())),
                    "{error}"
                );
                assert_eq!(
                    args.iter().any(|arg| arg == "--profile=personal"),
                    paused.is_none()
                );
            }
        }
        if !matches!(paused, Some("/models" | "/sessions")) {
            assert!(error.contains(ID), "{error}");
        } else {
            assert!(
                !server
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .any(|r| r.url.path() == binding)
            );
        }
        server.verify().await;
    }
}

#[tokio::test]
async fn local_work_continue_keeps_the_root_answer_when_cleanup_fails() {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
    let server = MockServer::start().await;
    let branch = "/v1/works/work-1/branches/branch-1";
    Mock::given(path("/v1/works/work-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "overview":{"work_id":"work-1","goal":{"goal":"goal"},
                "delivery_branch":{"work_id":"work-1","branch_id":"branch-1"}}
        })))
        .expect(1)
        .mount(&server)
        .await;
    for response in [
        ResponseTemplate::new(201).set_body_json(serde_json::json!({"attachment_id":"writer"})),
        ResponseTemplate::new(503),
    ] {
        Mock::given(path(format!("{branch}/attachments")))
            .respond_with(response)
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
    }
    let events = [
        serde_json::json!({"type":"work_turn_started","schema_version":2,"work_id":"work-1","branch_id":"branch-1","run_id":"root","requires_turn_complete":false}),
        serde_json::json!({"type":"run_error","run_id":"child","message":"child diagnostic"}),
        serde_json::json!({"type":"text_delta","content":"provisional"}),
        serde_json::json!({"type":"text_done","full_text":"settled answer"}),
        serde_json::json!({"type":"run_finished","run_id":"root","index":8,"owner_generation":1,"status":"completed"}),
    ];
    let stream: String = events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect();
    Mock::given(path(format!("{branch}/turns")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(stream + "data: [DONE]\n\n", "text/event-stream"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let home = tempfile::tempdir().unwrap();
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
        .env_clear()
        .current_dir(home.path())
        .env("HOME", home.path())
        .env("ASTRA_ACCESS_TOKEN", "offline-fixture-token")
        .arg(format!("--api-url={}", server.uri()))
        .args(["work", "continue", "work-1", "--use-goal"])
        .output()
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{output:?}");
    assert_eq!(stderr.matches("settled answer").count(), 1, "{stderr}");
    assert!(
        !stderr.contains("provisional") && !stderr.contains("child diagnostic"),
        "{stderr}"
    );
    assert!(
        stderr.contains("turn completed") && stderr.contains("Do not resubmit"),
        "{stderr}"
    );
    server.verify().await;
}

#[tokio::test]
async fn local_work_binding_lookup_is_read_only_even_without_history() {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };
    let home = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    for (status, expected) in [
        (200, "Work work-1 · branch branch-1"),
        (404, "No visible Work binding"),
        (503, "Unable to verify Work binding"),
    ] {
        Mock::given(method("GET"))
            .and(path("/v1/works/session-bindings/session-1"))
            .respond_with(
                ResponseTemplate::new(status).set_body_json(serde_json::json!({
                    "schema_version":1,"work_id":"work-1","branch_id":"branch-1","graph_revision":7
                })),
            )
            .expect(1)
            .up_to_n_times(1)
            .mount(&server)
            .await;
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
            .env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("ASTRA_ACCESS_TOKEN", "offline-fixture-token")
            .arg(format!("--api-url={}", server.uri()))
            .args(["work", "binding", "session-1"])
            .output()
            .await
            .unwrap();
        assert_eq!(output.status.success(), status == 200, "{output:?}");
        let stream = if status == 200 {
            &output.stdout
        } else {
            &output.stderr
        };
        assert!(
            String::from_utf8_lossy(stream).contains(expected),
            "{output:?}"
        );
    }
    server.verify().await;
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}

#[tokio::test]
async fn local_work_preflight_never_creates_an_unstartable_work() {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
    let server = MockServer::start().await;
    Mock::given(path("/agents/edge"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok":true})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/model-access"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "accesses":[], "offerings":[], "default_resolution":{"state":"missing"},
            "default_offering_id":null,"next_cursor":null,"limit":50,"total":0,
            "catalog_revision":"sha256:test","observed_at":"2026-09-21T00:00:00Z"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let home = tempfile::tempdir().unwrap();
    let workspace = home.path().join("project");
    std::fs::create_dir(&workspace).unwrap();
    for (root, credentials, expected) in [
        (
            std::path::PathBuf::from("state"),
            home.path(),
            "ASTRA_LOCAL_STATE_ROOT",
        ),
        (
            home.path().join("state"),
            std::path::Path::new("creds"),
            "ASTRA_CLI_CREDENTIALS_DIR",
        ),
        (
            home.path().join("state"),
            home.path(),
            "missing_model_selection",
        ),
    ] {
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
            .env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("ASTRA_ACCESS_TOKEN", "offline-fixture-token")
            .env("ASTRA_API_URL", server.uri())
            .env("ASTRA_CLI_CREDENTIALS_DIR", credentials)
            .env("ASTRA_LOCAL_STATE_ROOT", root)
            .args([
                "work",
                "start",
                "goal",
                "--workspace",
                "project",
                "--permission-mode",
                "deny",
            ])
            .output()
            .await
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(expected),
            "{error}"
        );
    }
    assert!(!workspace.join("state").exists());
    server.verify().await;
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn local_work_checks_capacity_before_creation_and_lease_before_binding() {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
    const SESSION: &str = "395d819b-81a7-4cc0-9aa8-3666ec1ac194";
    for (window, native, lease_failure, expected) in [
        (0, "0", false, "context_window"),
        (128000, "1", false, "authenticated Session owner"),
        (128000, "0", true, "Work was not bound"),
    ] {
        let server = MockServer::start().await;
        let mut catalog = pipe_model_catalog().0;
        catalog["items"][0]["context_window"] = serde_json::json!(window);
        for (route, body) in [
            ("/agents/edge", serde_json::json!({"ok":true})),
            ("/models", catalog),
        ] {
            Mock::given(path(route))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .mount(&server)
                .await;
        }
        let home = tempfile::tempdir().unwrap();
        Mock::given(path("/sessions"))
            .respond_with(
                ResponseTemplate::new(201).set_body_json(serde_json::json!({"session_id":SESSION})),
            )
            .expect(u64::from(lease_failure))
            .mount(&server)
            .await;
        if lease_failure {
            std::fs::create_dir(home.path().join("state")).unwrap();
            std::fs::write(home.path().join("state/sessions"), "not a directory").unwrap();
        }
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
            .env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("ASTRA_LOCAL_STATE_ROOT", home.path().join("state"))
            .env("ASTRA_ACCESS_TOKEN", "offline-fixture-token")
            .env("ASTRA_API_URL", server.uri())
            .env("ASTRA_NATIVE_COLLABORATORS", native)
            .args([
                "--model",
                "mock-model",
                "work",
                "start",
                "goal",
                "--workspace",
                ".",
                "--permission-mode",
                "deny",
            ])
            .output()
            .await
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(expected),
            "{error}"
        );
        if lease_failure {
            assert!(error.contains(SESSION), "{error}");
        }
        server.verify().await;
        assert!(
            server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .all(|r| matches!(r.url.path(), "/models" | "/agents/edge" | "/sessions"))
        );
    }
}

#[tokio::test]
async fn local_work_admits_one_fresh_turn_without_restoring_or_recreating_the_session() {
    use serde_json::json;
    use wiremock::matchers::{body_partial_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const SESSION: &str = "395d819b-81a7-4cc0-9aa8-3666ec1ac194";
    let server = MockServer::start().await;
    let home = tempfile::tempdir().unwrap();
    let workspace = home.path().join("selected");
    for (dir, rule) in [
        (home.path().join("launch"), "launch-only"),
        (workspace.clone(), "selected-only"),
    ] {
        std::fs::create_dir_all(dir.join(".astra")).unwrap();
        std::fs::write(dir.join(".astra/instructions.md"), rule).unwrap();
    }
    // A special file must not hold up the actual CLI or hide other rules.
    #[cfg(unix)]
    assert!(
        std::process::Command::new("mkfifo")
            .arg(workspace.join(".astra/knowledge.md"))
            .status()
            .unwrap()
            .success()
    );
    std::fs::create_dir_all(home.path().join("state")).unwrap();
    std::fs::write(
        home.path().join("state/settings.json"),
        r#"{"default_model":"mock-model"}"#,
    )
    .unwrap();
    // The explicit launch-relative prompt aliases the global instructions.
    // Project instructions must still come from the selected workspace.
    std::fs::create_dir_all(home.path().join(".astra")).unwrap();
    std::fs::write(home.path().join(".astra/instructions.md"), "explicit-rule").unwrap();
    std::fs::hard_link(
        home.path().join(".astra/instructions.md"),
        home.path().join("launch/rules.md"),
    )
    .unwrap();
    let run = |args: &[&str]| {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        command
            .env_clear()
            .current_dir(home.path().join("launch"))
            .env("HOME", home.path())
            .env("ASTRA_ACCESS_TOKEN", "offline-fixture-token")
            .env("ASTRA_API_URL", server.uri())
            .env("ASTRA_LOCAL_STATE_ROOT", home.path().join("state"))
            .args(["--system-prompt", "@rules.md", "--name", "Build report"])
            .args(args)
            .kill_on_drop(true);
        async move {
            tokio::time::timeout(std::time::Duration::from_secs(20), command.output())
                .await
                .unwrap()
                .unwrap()
        }
    };
    for args in [
        &[
            "--dangerously-bypass-approvals-and-sandbox",
            "work",
            "start",
            "--workspace",
            ".",
            "--permission-mode",
            "deny",
            "goal",
        ][..],
        &[
            "work",
            "start",
            "goal",
            "--workspace",
            ".",
            "--permission-mode",
            "prompt",
        ],
        &["work", "start", "goal", "--permission-mode", "deny"],
    ] {
        let output = run(args).await;
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("--permission-mode"));
        assert!(server.received_requests().await.unwrap().is_empty());
    }
    let start = [
        "work",
        "start",
        "--workspace",
        ".",
        "--permission-mode",
        "deny",
    ];
    for flags in [
        &["--print"][..],
        &["--continue"],
        &["--resume", SESSION],
        &["--session-id", SESSION],
    ] {
        for command in [
            [&start[..], &["goal"]].concat(),
            vec!["work", "continue", "work-1", "--use-goal"],
            vec!["work", "show", "work-1"],
        ] {
            let output = run(&[flags, &command].concat()).await;
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.code() == Some(2)
                    && error.contains("Work command")
                    && error.contains(flags[0]),
                "{error}"
            );
        }
    }
    for route in [&start[..], &start[..2]] {
        for (goal, criterion, field) in [("  ", "passes", "goal"), ("build", "  ", "--done-when")] {
            let output = run(&[
                route,
                &[goal, "--done-when", "first", "--done-when", criterion],
            ]
            .concat())
            .await;
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.code() == Some(2) && error.contains(field),
                "{error}"
            );
        }
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    let criterion = "x".repeat(16 * 1024);
    let output = run(&[
        "work",
        "start",
        "goal",
        "--workspace",
        ".",
        "--permission-mode",
        "deny",
        "--done-when",
        &criterion,
    ])
    .await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("16384"));
    assert!(server.received_requests().await.unwrap().is_empty());
    for (route, body) in [
        ("/models", pipe_model_catalog().0),
        (
            "/skills",
            json!({"skills":[],"total":0,"limit":100,"next_cursor":null}),
        ),
        ("/agents/edge", json!({"ok":true})),
    ] {
        Mock::given(path(route))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
    }
    Mock::given(method("POST"))
        .and(path("/sessions"))
        .and(body_partial_json(json!({"title":"Build report"})))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"session_id":SESSION})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST")).and(path(format!("/v1/works/session-bindings/{SESSION}"))).and(body_partial_json(json!({"goal":"goal"})))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"overview":{"work_id":"work-1","goal":{"goal":"goal"},"delivery_branch":{"work_id":"work-1","branch_id":"branch-1"},"delivery":{"status":"needs_verification"}}}))).expect(1).mount(&server).await;
    let stream = [
        json!({"type":"session_info","session_id":SESSION,"run_id":"work-run"}),
        json!({"type":"text_delta","content":"ok"}),
        json!({"type":"text_done","full_text":"ok"}),
        json!({"type":"run_finished","run_id":"work-run","owner_generation":1,"status":"completed"}),
        json!({"type":"turn_complete","continuation_owner":"server","has_tool_calls":false,"tool_calls_count":0,"observation_tool_calls_count":0,"tools_used":[],"llm_rounds":1,"tool_ledger_receipt":astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty("work-run",1)}),
    ].iter().map(|event| format!("data: {event}\n\n")).collect::<String>() + "data: [DONE]\n\n";
    Mock::given(method("POST"))
        .and(path("/chat/stream"))
        .and(body_partial_json(json!({"session_id":SESSION})))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(
                    astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                    astra_server_types::AGENT_INTERACTION_API_MAJOR,
                )
                .set_body_raw(stream, "text/event-stream"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let output = run(&[
        "work",
        "start",
        "goal",
        "--workspace",
        "../selected",
        "--permission-mode",
        "deny",
    ])
    .await;
    let requests = server.received_requests().await.unwrap();
    assert!(
        output.status.success(),
        "{} {:?}",
        String::from_utf8_lossy(&output.stderr),
        requests.iter().map(|r| r.url.path()).collect::<Vec<_>>()
    );
    assert!(
        !requests
            .iter()
            .any(|r| r.method.as_str() == "GET" && r.url.path().starts_with("/sessions"))
    );
    #[cfg(unix)]
    assert!(String::from_utf8_lossy(&output.stderr).contains("knowledge.md"));
    let chat = requests
        .iter()
        .find(|r| r.url.path() == "/chat/stream")
        .unwrap()
        .body_json::<serde_json::Value>()
        .unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.url.path() == "/models")
            .count(),
        1
    );
    assert_eq!(chat["requested_model_policy"]["mode"], "inherit");
    assert_eq!(chat["model_selection"]["offering_id"], "pipe-offering");
    assert_eq!(chat["message"], "goal");
    assert_eq!(
        chat["workspace_binding"]["root"],
        workspace.canonicalize().unwrap().to_str().unwrap()
    );
    let prompt = chat["runtime_system_prompt"].as_str().unwrap();
    assert_eq!(prompt.matches("selected-only").count(), 1);
    assert_eq!(prompt.matches("explicit-rule").count(), 1);
    assert!(!prompt.contains("launch-only"));
    server.verify().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_turn_reports_interruption_reason_and_observed_rounds() {
    use astra_turn_types::interruption::{
        InterruptionKind, InterruptionReason, InterruptionRecord, InterruptionStateSummary,
        ResumeAction,
    };
    use axum::{
        Router,
        routing::{get, post},
    };
    use serde_json::{Value, json};
    use std::process::Stdio;

    const SESSION: &str = "395d819b-81a7-4cc0-9aa8-3666ec1ac194";
    const RUN: &str = "interrupted-run";
    for include_summary in [false, true] {
        let app = Router::new()
            .route("/sessions", post(|| async { axum::Json(json!({"session_id": SESSION})) }))
            .route("/agents/edge", post(|| async { axum::Json(json!({"ok": true})) }))
            .route("/skills", get(|| async { axum::Json(json!({"skills": [], "total": 0, "limit": 100, "next_cursor": null})) }))
            .route("/models", get(|| async { pipe_model_catalog() }))
            .route("/chat/stream", post(move || async move {
                let mut events = vec![
                    json!({"type":"session_info", "session_id":SESSION, "run_id":RUN}),
                    json!({"type":"text_delta", "content":"partial answer"}),
                ];
                if include_summary {
                    events.push(json!({"type":"text_done", "full_text":"partial answer"}));
                    events.push(json!({"type":"run_finished", "run_id":RUN, "owner_generation":1, "status":"completed"}));
                    events.push(json!({
                        "type":"turn_complete", "continuation_owner":"server", "has_tool_calls":false,
                        "tool_calls_count":0, "observation_tool_calls_count":0,
                        "tools_used":[], "llm_rounds":3,
                        "tool_ledger_receipt":astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty(RUN, 1),
                    }));
                } else {
                    let interruption = InterruptionRecord::new(
                        InterruptionKind::ExecutionIncomplete,
                        ResumeAction::ContinueImmediately,
                        InterruptionStateSummary { turns_completed: Some(2), ..Default::default() },
                    ).with_reason(InterruptionReason::OutputLimit).public_projection();
                    events.push(json!({"type":"run_finished", "run_id":RUN, "owner_generation":1,
                        "status":"failed", "error_code":"execution_incomplete",
                        "error":interruption.user_message.clone(), "interruption":interruption.to_json()}));
                }
                let body = events.iter().map(|event| format!("data: {event}\n\n")).collect::<String>() + "data: [DONE]\n\n";
                ([
                    ("content-type", "text/event-stream"),
                    (astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER, astra_server_types::AGENT_INTERACTION_API_MAJOR),
                ], body)
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let home = tempfile::tempdir().unwrap();
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
            .args([
                "--api-url",
                &base,
                "--profile",
                "pipe-e2e",
                "--model",
                "mock-model",
                "--no-instructions",
                "chat",
                "--no-resume",
                "--permission-mode",
                "bypass",
                "--json",
                "-m",
                "continue",
            ])
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("XDG_CONFIG_HOME", home.path().join(".config"))
            .env("XDG_CACHE_HOME", home.path().join(".cache"))
            .env("XDG_DATA_HOME", home.path().join(".local/share"))
            .env("ASTRA_LOCAL_STATE_ROOT", home.path().join("state"))
            .env("ASTRA_ACCESS_TOKEN", "offline-fixture-token")
            .env("ASTRA_API_URL", &base)
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .output()
            .await
            .unwrap();
        server.abort();
        let result: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
            panic!(
                "invalid output: {error}; stderr={}",
                String::from_utf8_lossy(&output.stderr)
            )
        });
        assert_eq!(
            result["final_state"],
            if include_summary {
                "completed"
            } else {
                "interrupted"
            },
            "{result}"
        );
        assert_eq!(
            result["interruption_reason"],
            if include_summary {
                Value::Null
            } else {
                json!("output_limit")
            },
            "{result}"
        );
        assert_eq!(
            result["llm_rounds"],
            if include_summary {
                json!(3)
            } else {
                Value::Null
            },
            "{result}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn headless_hard_failure_preserves_only_the_admitted_root_identity() {
    use axum::{
        Router,
        routing::{get, post},
    };
    use serde_json::{Value, json};
    use std::process::Stdio;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    const SESSION: &str = "395d819b-81a7-4cc0-9aa8-3666ec1ac194";
    for (admitted, closed, rate_limited) in [
        (true, true, false),
        (true, false, false),
        (false, false, false),
        (true, true, true),
    ] {
        let kind = if rate_limited {
            "rate_limit"
        } else {
            "stream_transport"
        };
        let interruption_kind = if rate_limited {
            "rate_limited"
        } else {
            "stream_transport"
        };
        let message = if rate_limited {
            "[rate_limit] The model provider reported a token rate limit. Requests include conversation context and tools. Try again later, check the provider limit, or choose another model."
        } else {
            "provider stream stopped"
        };
        let requests = Arc::new(AtomicUsize::new(0));
        let observed_requests = requests.clone();
        let reads = Arc::new(AtomicUsize::new(0));
        let observed_reads = reads.clone();
        let deletes = Arc::new(AtomicUsize::new(0));
        let observed_deletes = deletes.clone();
        let app = Router::new()
            .route(
                "/sessions",
                post(|| async { axum::Json(json!({"session_id": SESSION})) }),
            )
            .route("/agents/edge", post(|| async { axum::Json(json!({"ok": true})) }))
            .route("/skills", get(|| async { axum::Json(json!({
                "skills": [], "total": 0, "limit": 100, "next_cursor": null
            })) }))
            .route("/models", get(|| async { pipe_model_catalog() }))
            .route("/chat/stream", post(move || { let calls = observed_requests.clone(); async move {
                calls.fetch_add(1, Ordering::SeqCst);
                let mut events = Vec::new();
                events.push(if admitted {
                    json!({"type": "session_info", "session_id": SESSION, "run_id": "failure-root"})
                } else {
                    json!({"type": "session_info", "session_id": SESSION})
                });
                // A descendant event is never authority to bind or replace the root.
                events.push(json!({"type": "run_started", "run_id": "failure-child", "parent_run_id": "failure-root"}));
                if admitted {
                    events.push(json!({"type": "text_delta", "content": "Observed partial output"}));
                    events.push(json!({"type": "text_done", "full_text": "Observed partial output", "model_item_id":"partial-model-item", "partial":true}));
                    events.push(json!({"type": "usage", "usage_scope":"run_total", "input_tokens": 10, "output_tokens": 5, "qualified_usage":{"input_tokens":10,"output_tokens":5}}));
                }
                if !rate_limited {
                    events.push(json!({"type": "error", "message": message, "error_code": kind, "error_kind": kind, "metadata":{"interruption":{"kind":interruption_kind,"resumable":true}}}));
                }
                if closed {
                    events.push(if rate_limited {
                        astra_services::runs::transform_run_event_for_client(json!({
                            "event_type":"run_error", "data":{"run_id":"failure-root", "error":message, "error_code":kind, "error_kind":kind}
                        }))
                    } else {
                        json!({"type":"run_error", "run_id":"failure-root", "error":message, "error_code":kind, "error_kind":kind})
                    });
                    events.push(json!({"type": "run_finished", "run_id": "failure-root", "status": "failed", "owner_generation": 1, "error_code": kind, "error_kind": kind, "error": message}));
                }
                let body = events.into_iter().map(|event| format!("data: {event}\n\n")).collect::<String>() + "data: [DONE]\n\n";
                ([
                    ("content-type", "text/event-stream"),
                    (astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER, astra_server_types::AGENT_INTERACTION_API_MAJOR),
                ], body)
            }}))
            .route("/chat/runs/{run_id}", get(move || { let reads=observed_reads.clone(); async move { reads.fetch_add(1, Ordering::SeqCst); axum::Json(json!({
                "status": "failed", "accounting": {
                    "prompt_tokens": 10, "completion_tokens": 5,
                    "cache_read_tokens": 0, "cache_creation_tokens": 0, "tool_call_count": 0
                }
            })) }}).delete(move || { let deletes=observed_deletes.clone(); async move { deletes.fetch_add(1, Ordering::SeqCst); axum::Json(json!({"status":"cancelled"})) }}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for mode in ["chat-json", "print-json", "stream-json", "chat-text"] {
            let before = requests.load(Ordering::SeqCst);
            let home = tempfile::tempdir().unwrap();
            let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
            command.args([
                "--api-url",
                &base_url,
                "--profile",
                "pipe-e2e",
                "--model",
                "mock-model",
                "--no-instructions",
            ]);
            if mode == "chat-json" || mode == "chat-text" {
                command.args([
                    "chat",
                    "--no-resume",
                    "--permission-mode",
                    "auto",
                    "-m",
                    "exercise hard failure",
                ]);
                if mode == "chat-json" {
                    command.arg("--json");
                }
            } else {
                command.args([
                    "--print",
                    "--output-format",
                    if mode == "print-json" {
                        "json"
                    } else {
                        "stream-json"
                    },
                    "exercise hard failure",
                ]);
            }
            command
                .current_dir(home.path())
                .env("HOME", home.path())
                .env("ASTRA_LOCAL_STATE_ROOT", home.path().join(".astra"))
                .env("XDG_CONFIG_HOME", home.path().join(".config"))
                .env("XDG_CACHE_HOME", home.path().join(".cache"))
                .env("XDG_DATA_HOME", home.path().join(".local/share"))
                .env("ASTRA_ACCESS_TOKEN", "pipe-e2e-token")
                .env("ASTRA_API_URL", &base_url)
                .env("NO_COLOR", "1")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            let output = tokio::time::timeout(std::time::Duration::from_secs(30), command.output())
                .await
                .unwrap()
                .unwrap();
            let stdout = String::from_utf8(output.stdout).unwrap();
            let diagnostic = if !admitted && mode == "stream-json" {
                "without a bridge run_id"
            } else if rate_limited {
                "token rate limit"
            } else {
                "stream stopped"
            };
            assert!(
                String::from_utf8_lossy(&output.stderr).contains(diagnostic),
                "{mode}, admitted={admitted}: stdout={stdout}; stderr={}",
                String::from_utf8_lossy(&output.stderr)
            );
            if rate_limited {
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(stderr.contains("Try again later"));
                assert!(stderr.contains("check the provider limit"));
                assert!(stderr.contains("choose another model"));
            }
            assert_eq!(
                output.status.code(),
                Some(3),
                "{mode}, admitted={admitted}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                requests.load(Ordering::SeqCst),
                before + 1,
                "no implicit retry"
            );
            assert_eq!(
                reads.load(Ordering::SeqCst),
                0,
                "no accounting reconciliation"
            );
            assert_eq!(
                deletes.load(Ordering::SeqCst),
                0,
                "a failed terminal is already closed"
            );
            if mode == "chat-text" {
                if admitted {
                    assert_eq!(
                        stdout.matches("Observed partial output").count(),
                        1,
                        "{mode}, admitted={admitted}, closed={closed}: stdout={stdout}; stderr={}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
                assert_no_completed_turn(home.path().join(".astra"), SESSION);
                continue;
            }
            assert_eq!(
                String::from_utf8_lossy(&output.stderr)
                    .matches(diagnostic)
                    .count(),
                1,
                "{mode}: product failure must be printed once"
            );
            let result: Value = if mode == "stream-json" {
                let records = stdout
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap())
                    .collect::<Vec<_>>();
                let results = records
                    .iter()
                    .filter(|record| record["type"] == "result")
                    .collect::<Vec<_>>();
                assert_eq!(results.len(), 1);
                assert!(
                    results[0]["result"].get("run_id").is_none(),
                    "Server identity belongs to the exchange, not the CLI execution envelope"
                );
                if admitted {
                    assert!(records.iter().any(|record| record["type"] == "sse_event"
                        && record["event"]["type"] == "session_info"
                        && record["event"]["run_id"] == "failure-root"));
                } else {
                    assert!(
                        records
                            .iter()
                            .all(|record| record["server_run_id"].is_null())
                    );
                }
                if rate_limited {
                    let event = &records
                        .iter()
                        .find(|record| {
                            record["type"] == "sse_event" && record["event"]["type"] == "run_error"
                        })
                        .expect("classified failure must reach stream-json")["event"];
                    assert_eq!(event["error_kind"], "rate_limit");
                    assert!(event.get("retry_after_ms").is_none());
                }
                results[0]["result"].clone()
            } else {
                let result: Value = serde_json::from_str(&stdout).unwrap();
                assert_eq!(
                    result["run_id"],
                    if admitted {
                        json!("failure-root")
                    } else {
                        Value::Null
                    },
                    "{mode}, admitted={admitted}: {stdout}"
                );
                result
            };
            assert_eq!(result["final_state"], "failed");
            assert_eq!(result["exit_code"], 3);
            assert_eq!(result["error_kind"], kind);
            assert_eq!(result["success"], false);
            assert_eq!(result["completion_disposition"], "failed");
            assert_eq!(result["server_terminal_unverified"], !closed);
            assert_eq!(result["server_terminal_authoritative"], closed);
            assert_eq!(result["tool_record_coverage"], "partial");
            assert_eq!(result["error_code"], kind);
            assert!(result["error"].as_str().unwrap().contains(diagnostic));
            if rate_limited {
                assert_eq!(
                    result["error"]
                        .as_str()
                        .unwrap()
                        .matches("[rate_limit]")
                        .count(),
                    1
                );
            }
            assert_eq!(
                result["text"],
                if admitted {
                    "Observed partial output"
                } else {
                    ""
                },
                "only actually observed output survives"
            );
            if admitted {
                assert_eq!(result["session_id"], SESSION);
                assert_eq!(result["model_item_id"], "partial-model-item");
                assert_eq!(
                    result["qualified_usage"],
                    if closed {
                        json!({"input_tokens":10,"output_tokens":5})
                    } else {
                        json!({})
                    }
                );
                assert_eq!(result["llm_rounds"], Value::Null);
                assert_eq!(result["fresh_prompt_tokens"], 10);
                assert_eq!(result["completion_tokens"], 5);
                assert_no_completed_turn(home.path().join(".astra"), SESSION);
                if !closed && mode == "chat-json" {
                    let events = session_journal_events(&home.path().join(".astra"), SESSION);
                    let interruption = events
                        .iter()
                        .find(|event| event["type"] == "interruption_recorded")
                        .expect("client-side interruption must be recorded");
                    assert!(interruption["metadata"]["interruption"]["turns_completed"].is_null());
                }
            }
        }
        server.abort();
    }
}

fn session_journal_events(directory: &std::path::Path, session_id: &str) -> Vec<serde_json::Value> {
    let mut events = Vec::new();
    if let Ok(entries) = std::fs::read_dir(directory) {
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                events.extend(session_journal_events(&path, session_id));
            } else if path.file_name().and_then(|name| name.to_str())
                == Some(&format!("{session_id}.jsonl"))
            {
                events.extend(
                    std::fs::read_to_string(path)
                        .unwrap()
                        .lines()
                        .map(|line| serde_json::from_str(line).expect("journal event")),
                );
            }
        }
    }
    events
}

fn assert_no_completed_turn(directory: std::path::PathBuf, session_id: &str) {
    for event in session_journal_events(&directory, session_id) {
        assert_ne!(
            event["type"], "turn",
            "a hard failure must not commit a completed turn"
        );
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigint_settles_exact_run_without_wall_deadline() {
    assert_one_shot_sigint(true, true, false, false, false, false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigint_preserves_wall_deadline_contract() {
    assert_one_shot_sigint(true, true, true, false, false, false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigint_unsettled_cancel_is_not_success() {
    assert_one_shot_sigint(false, true, false, false, false, false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigint_without_run_identity_never_cancels_session() {
    assert_one_shot_sigint(false, false, false, false, false, false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_second_sigint_returns_unverified_json() {
    assert_one_shot_sigint(false, true, false, true, false, false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigint_interrupts_setup_before_stream_admission() {
    assert_one_shot_sigint(false, false, false, false, true, false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigint_retains_inflight_callback_failure() {
    assert_one_shot_sigint(true, true, false, false, false, false, true).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_wall_deadline_retains_inflight_callback_failure() {
    assert_one_shot_sigint(true, true, true, false, false, false, true).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigterm_settles_exact_run() {
    let signal = nix::sys::signal::Signal::SIGTERM;
    assert_one_shot_interrupt(signal, true, true, false, false, false, false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigterm_interrupts_setup_before_stream_admission() {
    let signal = nix::sys::signal::Signal::SIGTERM;
    assert_one_shot_interrupt(signal, false, false, false, false, true, false, false).await;
}

/// `timeout` sends SIGTERM to its child and then to the whole process group, so
/// the CLI can see it twice. Only Ctrl+C may cut the settlement short.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigterm_stops_the_running_command_and_settles_its_run() {
    use axum::body::{Body, Bytes};
    use axum::http::{Response, header};
    use axum::routing::{delete, get, post};
    use futures_util::StreamExt as _;
    use nix::sys::signal::{Signal, kill};
    use nix::unistd::Pid;
    use std::os::unix::process::ExitStatusExt as _;
    use std::process::Stdio;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    let events = [
        serde_json::json!({
            "type":"session_info", "session_id":"sigterm-session", "run_id":"sigterm-run"
        }),
        serde_json::json!({
            "type":"tool_request", "session_id":"sigterm-session", "run_id":"sigterm-run",
            "turn_chain_id":"chain", "request_id":"sigterm-shell", "schema_admitted_by_server":true,
            "execution_timeout_ms":300000, "command_timeout_cap_ms":120000,
            "execution_deadline_unix_ms":4102444800000u64, "tool":"bash",
            "args":{"command":"echo $$ > shell.pid; sleep 60; echo done > finished"}
        }),
    ]
    .map(|event| format!("data: {event}\n\n"))
    .concat();
    let cancel_received = Arc::new(tokio::sync::Notify::new());
    let (release_cancel, cancel_released) = tokio::sync::watch::channel(false);
    let received = cancel_received.clone();
    let results = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let posted = results.clone();
    let app = axum::Router::new()
        .route(
            "/agents/edge",
            post(|| async { axum::Json(serde_json::json!({"ok": true})) }),
        )
        .route(
            "/sessions",
            post(|| async { axum::Json(serde_json::json!({"session_id": "sigterm-session"})) }),
        )
        .route(
            "/skills",
            get(|| async {
                axum::Json(serde_json::json!({
                    "skills": [], "total": 0, "limit": 100, "next_cursor": null
                }))
            }),
        )
        .route("/models", get(|| async { pipe_model_catalog() }))
        .route(
            "/chat/stream",
            post(move || {
                let stream =
                    futures_util::stream::once(std::future::ready(
                        Ok::<_, std::convert::Infallible>(Bytes::from(events.clone())),
                    ))
                    .chain(futures_util::stream::pending());
                async move {
                    Response::builder()
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .header(
                            astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                            astra_server_types::AGENT_INTERACTION_API_MAJOR,
                        )
                        .body(Body::from_stream(stream))
                        .unwrap()
                }
            }),
        )
        .route(
            "/tools/result",
            post(move |axum::Json(body): axum::Json<serde_json::Value>| {
                posted.lock().unwrap().push(body);
                async { axum::Json(serde_json::json!({"ok": true})) }
            }),
        )
        .route(
            "/chat/runs/sigterm-run",
            delete(move || {
                let (received, mut released) = (received.clone(), cancel_released.clone());
                async move {
                    received.notify_one();
                    released.wait_for(|released| *released).await.unwrap();
                    axum::Json(
                        serde_json::json!({"run_id": "sigterm-run", "execution_settled": true}),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let root = tempfile::tempdir().unwrap();
    let mut command = isolated_cli(root.path());
    let child = command
        .args([
            "--api-url",
            &base,
            "--model",
            "mock-model",
            "--no-instructions",
        ])
        .args([
            "chat",
            "--json",
            "--no-resume",
            "--permission-mode",
            "bypass",
        ])
        .args(["-m", "run a long command"])
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("ASTRA_ACCESS_TOKEN", "synthetic-offline-signal-test")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let cli = Pid::from_raw(child.id().unwrap() as i32);
    let shell = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let pid = std::fs::read_to_string(root.path().join("shell.pid")).unwrap_or_default();
            if let Ok(pid) = pid.trim().parse::<i32>() {
                break Pid::from_raw(pid);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the shell command must start");

    kill(cli, Signal::SIGTERM).unwrap();
    tokio::time::timeout(Duration::from_secs(5), cancel_received.notified())
        .await
        .expect("SIGTERM must cancel the server run");
    kill(cli, Signal::SIGTERM).unwrap();
    release_cancel.send(true).unwrap();
    let output = tokio::time::timeout(Duration::from_secs(15), child.wait_with_output())
        .await
        .expect("bounded graceful SIGTERM exit")
        .unwrap();
    server.abort();

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.signal(), None, "{stderr}");
    let json: serde_json::Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("terminal JSON: {error}; stderr={stderr}"));
    assert_eq!(json["run_id"], "sigterm-run");
    assert_eq!(json["final_state"], "interrupted", "{json:#}");
    assert_eq!(json["interruption_reason"], "user_interrupted", "{json:#}");
    assert_eq!(json["server_terminal_unverified"], false, "{json:#}");
    let results = results.lock().unwrap().clone();
    assert_eq!(results.len(), 1, "{results:#?}");
    assert_eq!(results[0]["request_id"], "sigterm-shell");
    assert_eq!(results[0]["status"], "failed");
    let facts = &results[0]["tool_result_fields"];
    assert_eq!(facts["cancelled"], true, "{facts:#}");
    assert_eq!(facts["execution_started"], true, "{facts:#}");
    tokio::time::timeout(Duration::from_secs(5), async {
        while kill(shell, None).is_ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the shell command must not outlive the CLI");
    assert!(!root.path().join("finished").exists());
}

#[cfg(unix)]
async fn assert_one_shot_sigint(
    settled: bool,
    identity: bool,
    wall: bool,
    second: bool,
    setup: bool,
    local_fenced: bool,
    callback: bool,
) {
    assert_one_shot_interrupt(
        nix::sys::signal::Signal::SIGINT,
        settled,
        identity,
        wall,
        second,
        setup,
        local_fenced,
        callback,
    )
    .await;
}

/// Exercise the real command router and process signal policy with a held
/// response stream. No provider, credential store or model request is involved.
#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
async fn assert_one_shot_interrupt(
    signal: nix::sys::signal::Signal,
    settled: bool,
    identity: bool,
    wall: bool,
    second: bool,
    setup: bool,
    local_fenced: bool,
    callback: bool,
) {
    use axum::body::{Body, Bytes};
    use axum::extract::Path;
    use axum::http::{Response, header};
    use axum::routing::{delete, get, post};
    use std::convert::Infallible;
    use std::os::unix::process::ExitStatusExt;
    use std::process::Stdio;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let chats = Arc::new(AtomicUsize::new(0));
    let cancels = Arc::new(AtomicUsize::new(0));
    let chat_counter = chats.clone();
    let cancel_counter = cancels.clone();
    let callbacks = Arc::new(AtomicUsize::new(0));
    let callback_counter = callbacks.clone();
    let callback_cancels = cancels.clone();
    let models = Arc::new(AtomicUsize::new(0));
    let model_counter = models.clone();
    let app = axum::Router::new()
        .route("/agents/edge", post(|| async { axum::Json(serde_json::json!({"ok": true})) }))
        // Hosts with native capacity create the same provisional session
        // before model admission; hosts without it bind from session_info.
        .route("/sessions", post(|| async { axum::Json(serde_json::json!({
            "session_id": "sigint-session"
        })) }))
        .route("/skills", get(|| async { axum::Json(serde_json::json!({
            "skills": [], "total": 0, "limit": 100, "next_cursor": null
        })) }))
        .route("/models", get(move || {
            let models = model_counter.clone();
            async move {
                models.fetch_add(1, Ordering::SeqCst);
                if setup { std::future::pending::<()>().await; }
                pipe_model_catalog()
            }
        }))
        .route("/chat/stream", post(move || {
            let chats = chat_counter.clone();
            async move {
                chats.fetch_add(1, Ordering::SeqCst);
                let stream = futures_util::stream::once(async move {
                    Ok::<Bytes, Infallible>(Bytes::from(if callback {
                        format!("data: {}\n\ndata: {}\n\n", serde_json::json!({
                            "type":"session_info", "session_id":"sigint-session", "run_id":"sigint-run"
                        }), serde_json::json!({
                            "type":"tool_request", "session_id":"sigint-session", "run_id":"sigint-run",
                            "turn_chain_id":"chain", "request_id":"sigint-callback", "schema_admitted_by_server":true,
                            "execution_timeout_ms":300000, "command_timeout_cap_ms":30000,
                            "execution_deadline_unix_ms":4102444800000u64,
                            "tool":"read_file", "args":{"path":"missing-input.txt"}
                        }))
                    } else if identity {
                        "data: {\"type\":\"session_info\",\"session_id\":\"sigint-session\",\"run_id\":\"sigint-run\"}\n\ndata: {\"type\":\"text_delta\",\"content\":\"observed partial\"}\n\ndata: {\"type\":\"usage\",\"input_tokens\":2,\"output_tokens\":1}\n\ndata: {\"type\":\"warning\",\"message\":\"sigint-partial-ready\"}\n\n".to_string()
                    } else {
                        ": held before authoritative admission identity\n\n".to_string()
                    }))
                }).chain(futures_util::stream::pending());
                Response::builder()
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .header(astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                        astra_server_types::AGENT_INTERACTION_API_MAJOR)
                    .body(Body::from_stream(stream)).unwrap()
            }
        }))
        .route("/tools/result", post(move || {
            let callbacks = callback_counter.clone();
            let cancels = callback_cancels.clone();
            async move {
                callbacks.fetch_add(1, Ordering::SeqCst);
                while cancels.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                (axum::http::StatusCode::FORBIDDEN, axum::Json(serde_json::json!({"error":"callback denied"})))
            }
        }))
        .route("/chat/runs/{run_id}", delete(move |Path(run): Path<String>| {
            let cancels = cancel_counter.clone();
            async move {
                assert_eq!(run, "sigint-run", "cancel only the observed exact run");
                cancels.fetch_add(1, Ordering::SeqCst);
                axum::Json(serde_json::json!({"run_id": run, "execution_settled": settled, "context_not_saved":true}))
            }
        }));
    use futures_util::StreamExt as _;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let home = tempfile::tempdir().unwrap();
    if local_fenced {
        // Synthetic pre-existing canonical fence; never clear any real workspace guard.
        assert!(
            astra_tools::workspace_observation::mark_workspace_observation_unsettled(home.path())
        );
    }
    let events = home.path().join("events.jsonl");
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
    command
        .args([
            "--api-url",
            &base,
            "--profile",
            "sigint-test",
            "--model",
            "mock-model",
            "--no-instructions",
            "chat",
            "--json",
            "--no-resume",
            "--permission-mode",
            "bypass",
            "--stream-events",
        ])
        .arg(&events)
        .args(["-m", "held offline signal test"])
        .current_dir(home.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join(".config"))
        .env("XDG_CACHE_HOME", home.path().join(".cache"))
        .env("XDG_DATA_HOME", home.path().join(".local/share"))
        .env("ASTRA_ACCESS_TOKEN", "synthetic-offline-signal-test")
        .env("ASTRA_API_URL", &base)
        .env("ASTRA_LOCAL_STATE_ROOT", home.path().join("state"))
        .env("NO_COLOR", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if wall {
        command.args([
            "--max-wall-time-seconds",
            if callback { "74" } else { "120" },
        ]);
    }
    let mut child = command.spawn().unwrap();
    let pid = nix::unistd::Pid::from_raw(child.id().unwrap() as i32);
    let readiness = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let ready = if setup {
                models.load(Ordering::SeqCst) > 0
            } else if callback {
                callbacks.load(Ordering::SeqCst) > 0
            } else if identity {
                // Quiet mode defers token projection. The ordered warning
                // receipt proves the preceding partial text was consumed.
                std::fs::read_to_string(&events)
                    .unwrap_or_default()
                    .contains("sigint-partial-ready")
            } else {
                chats.load(Ordering::SeqCst) > 0
            };
            if ready {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    if readiness.is_err() {
        let _ = child.kill().await;
        let output = child.wait_with_output().await.unwrap();
        let excerpt = |bytes: &[u8]| {
            String::from_utf8_lossy(bytes)
                .chars()
                .take(4096)
                .collect::<String>()
        };
        panic!(
            "CLI did not reach held stream; status={}; stdout={}; stderr={}",
            output.status,
            excerpt(&output.stdout),
            excerpt(&output.stderr)
        );
    }
    if !(wall && callback) {
        nix::sys::signal::kill(pid, signal).unwrap();
    }
    if second {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while cancels.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).unwrap();
    }
    let output = tokio::time::timeout(std::time::Duration::from_secs(15), child.wait_with_output())
        .await
        .expect("bounded graceful exit")
        .unwrap();
    server.abort();
    assert_eq!(
        output.status.signal(),
        None,
        "{signal} must produce a terminal JSON document"
    );
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "terminal JSON: {error}; stderr={}",
            String::from_utf8_lossy(&output.stderr)
        )
    });
    assert!(!output.status.success());
    assert_eq!(
        chats.load(Ordering::SeqCst),
        usize::from(!setup),
        "never replay admission"
    );
    if identity {
        assert_eq!(json["run_id"], "sigint-run");
        assert!(cancels.load(Ordering::SeqCst) > 0);
    } else {
        assert_eq!(cancels.load(Ordering::SeqCst), 0);
    }
    if callback {
        assert_eq!(output.status.code(), Some(3));
        assert_eq!(json["callback_error_kind"], "unknown");
        assert!(
            json["error"].as_str().unwrap().contains("sigint-callback"),
            "{json}"
        );
        if !wall {
            assert_eq!(json["interruption"]["kind"], "user_cancelled");
            assert!(
                json["interruption"]
                    .to_string()
                    .contains("requires_intervention")
            );
        }
    } else if settled && !local_fenced {
        assert_eq!(output.status.code(), Some(5));
        assert_eq!(json["final_state"], "interrupted");
        assert_eq!(json["interruption_kind"], "execution_incomplete");
        assert_eq!(json["interruption_reason"], "user_interrupted");
        assert_eq!(json["text"], "observed partial");
        assert_eq!(json["server_terminal_unverified"], false);
        assert_eq!(json["context_not_saved"], true);
        assert!(String::from_utf8_lossy(&output.stderr).contains("history could not be saved"));
        // Exercise canonical replay of what the real router committed before
        // publishing the interrupted JSON, not just its display envelope.
        let _journal_root = astra_services::session_journal::JournalDirGuard::new(
            home.path().join("state/sessions"),
        );
        let owner_id = astra_credentials::local_profile_owner_id("sigint-test", None).unwrap();
        let owner = astra_services::OwnerScope::user(&owner_id).unwrap();
        let events =
            astra_services::session_journal::read_journal_for_owner(&owner, "sigint-session")
                .unwrap();
        let commits = events
            .into_iter()
            .filter_map(|event| event.conversation_commit);
        let restored = astra_turn_core::active_conversation::ActiveConversation::replay(
            &owner_id,
            "sigint-session",
            commits,
        )
        .unwrap()
        .expect("interrupted partial must have a canonical commit");
        assert_eq!(restored.cursor().completed_turn, 1);
        assert_eq!(
            restored.messages().last().unwrap()["content"],
            "observed partial"
        );
    } else {
        assert_eq!(output.status.code(), Some(3));
        assert_eq!(json["final_state"], "failed");
        assert_eq!(json["server_terminal_unverified"], true);
        assert_eq!(json["success"], false);
        if local_fenced {
            assert_eq!(json["text"], "observed partial");
            assert_eq!(json["persistence_error"], serde_json::Value::Null);
            assert!(
                json["error"]
                    .as_str()
                    .unwrap()
                    .contains("workspace_ownership_unsettled")
            );
            assert!(
                json["error"]
                    .as_str()
                    .unwrap()
                    .contains("local execution settlement is unverified")
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigint_server_settled_cannot_hide_local_ownership_fence() {
    assert_one_shot_sigint(true, true, false, false, false, true, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigint_exits_while_stdin_writer_remains_open() {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt as _;

    let home = tempfile::tempdir().unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
        .args(["--no-instructions", "chat", "--json", "--stdin"])
        .current_dir(home.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join(".config"))
        .env("XDG_CACHE_HOME", home.path().join(".cache"))
        .env("XDG_DATA_HOME", home.path().join(".local/share"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut writer = child.stdin.take().unwrap();
    // More than a pipe buffer proves the child is reading, which follows
    // signal registration. Keep the writer open until after process exit.
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        writer.write_all(&vec![b'x'; 2 * 1024 * 1024]),
    )
    .await
    .expect("CLI must start reading stdin")
    .unwrap();
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(child.id().unwrap() as i32),
        nix::sys::signal::Signal::SIGINT,
    )
    .unwrap();
    let output = tokio::time::timeout(std::time::Duration::from_secs(5), child.wait_with_output())
        .await
        .expect("held stdin must not block SIGINT or runtime shutdown")
        .unwrap();
    drop(writer);
    assert_eq!(output.status.signal(), None);
    assert_eq!(output.status.code(), Some(3));
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(json["final_state"], "failed");
    assert_eq!(json["server_terminal_unverified"], true);
    assert!(json["run_id"].is_null());
}

/// Reproduce identity failure followed by event-file ENOSPC through the real
/// process entrypoint. Native shutdown timeouts have a separate production-
/// boundary test; this fixture does not claim to stall a real native owner.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_sigint_keeps_identity_failure_when_event_writer_also_fails() {
    use axum::body::{Body, Bytes};
    use axum::extract::Path;
    use axum::http::{Response, header};
    use axum::routing::{delete, get, post};
    use futures_util::StreamExt as _;
    use std::convert::Infallible;
    use std::os::unix::process::ExitStatusExt as _;
    use std::process::Stdio;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let fixture = tempfile::tempdir().unwrap();
    let fault = fixture.path().join("stream_event_enospc.so");
    let compiler = std::process::Command::new("cc")
        .args(["-shared", "-fPIC", "-O2", "-o"])
        .arg(&fault)
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/stream_event_enospc.c"
        ))
        .arg("-ldl")
        .output()
        .expect("compile the isolated event-file fault fixture");
    assert!(
        compiler.status.success(),
        "fault fixture: {}",
        String::from_utf8_lossy(&compiler.stderr)
    );
    for inject_enospc in [false, true] {
        let chats = Arc::new(AtomicUsize::new(0));
        let cancels = Arc::new(AtomicUsize::new(0));
        let first_cancel = Arc::new(tokio::sync::Notify::new());
        let release_cancel = Arc::new(tokio::sync::Notify::new());
        let chat_count = chats.clone();
        let cancel_count = cancels.clone();
        let observed_cancel = first_cancel.clone();
        let cancel_release = release_cancel.clone();
        let app = axum::Router::new()
            .route("/agents/edge", post(|| async { axum::Json(serde_json::json!({"ok": true})) }))
            .route("/sessions", post(|| async { axum::Json(serde_json::json!({"session_id": "sigint-session"})) }))
            .route("/skills", get(|| async { axum::Json(serde_json::json!({"skills": [], "total": 0, "limit": 100, "next_cursor": null})) }))
            .route("/models", get(|| async { pipe_model_catalog() }))
            .route("/chat/stream", post(move || {
                chat_count.fetch_add(1, Ordering::SeqCst);
                async move {
                    let stream = futures_util::stream::once(async {
                        Ok::<Bytes, Infallible>(Bytes::from_static(b"data: {\"type\":\"session_info\",\"session_id\":\"sigint-session\",\"run_id\":\"sigint-run\"}\n\ndata: {\"type\":\"text_delta\",\"content\":\"observed partial\"}\n\ndata: {\"type\":\"usage\",\"input_tokens\":2,\"output_tokens\":1}\n\ndata: {\"type\":\"warning\",\"message\":\"force-writer-enospc\"}\n\ndata: {\"type\":\"session_info\",\"session_id\":\"changed-session\",\"run_id\":\"sigint-run\"}\n\n"))
                    }).chain(futures_util::stream::pending());
                    Response::builder()
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .header(astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER, astra_server_types::AGENT_INTERACTION_API_MAJOR)
                        .body(Body::from_stream(stream)).unwrap()
                }
            }))
            .route("/chat/runs/{run_id}", delete(move |Path(run): Path<String>| {
                let cancels = cancel_count.clone();
                let started = observed_cancel.clone();
                let release = cancel_release.clone();
                async move {
                    assert_eq!(run, "sigint-run", "cleanup stays on the captured exact run");
                    if cancels.fetch_add(1, Ordering::SeqCst) == 0 {
                        started.notify_one();
                        release.notified().await;
                    }
                    axum::Json(serde_json::json!({"run_id": run, "execution_settled": true}))
                }
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let home = tempfile::tempdir().unwrap();
        let events = home.path().join("events.jsonl");
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        command
            .args([
                "--api-url",
                &base,
                "--profile",
                "synthetic-double-failure",
                "--model",
                "mock-model",
                "--no-instructions",
                "chat",
                "--json",
                "--no-resume",
                "--permission-mode",
                "bypass",
                "--stream-events",
            ])
            .arg(&events)
            .args(["-m", "synthetic double failure"])
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("XDG_CONFIG_HOME", home.path().join(".config"))
            .env("XDG_CACHE_HOME", home.path().join(".cache"))
            .env("XDG_DATA_HOME", home.path().join(".local/share"))
            .env("ASTRA_ACCESS_TOKEN", "synthetic-offline-signal-test")
            .env("ASTRA_API_URL", &base)
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if inject_enospc {
            let mut preload = fault.as_os_str().to_os_string();
            if let Some(inherited) = std::env::var_os("LD_PRELOAD") {
                preload.push(":");
                preload.push(inherited);
            }
            command.env("LD_PRELOAD", preload);
        }
        let child = command.spawn().unwrap();
        let pid = nix::unistd::Pid::from_raw(child.id().unwrap() as i32);
        let output = child.wait_with_output();
        tokio::pin!(output);
        tokio::select! {
            _ = first_cancel.notified() => {}
            result = &mut output => {
                let result = result.unwrap();
                panic!("CLI exited before exact-run cleanup (inject_enospc={inject_enospc}): {}",
                    String::from_utf8_lossy(&result.stderr));
            }
            _ = tokio::time::sleep(std::time::Duration::from_secs(15)) => {
                panic!("no exact-run cleanup before SIGINT (inject_enospc={inject_enospc}, chats={})",
                    chats.load(Ordering::SeqCst));
            }
        }
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        release_cancel.notify_one();
        let output = tokio::time::timeout(std::time::Duration::from_secs(15), output)
            .await
            .expect("bounded double-failure exit")
            .unwrap();
        server.abort();
        assert_eq!(output.status.signal(), None);
        assert_eq!(
            output.status.code(),
            Some(3),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let json: serde_json::Value =
            serde_json::from_slice(&output.stdout).expect("terminal failure JSON");
        let diagnostic = format!("inject_enospc={inject_enospc}; terminal={json}");
        assert_eq!(json["final_state"], "failed", "{diagnostic}");
        assert_eq!(json["server_terminal_unverified"], true, "{diagnostic}");
        assert_eq!(json["success"], false, "{diagnostic}");
        assert_eq!(json["run_id"], "sigint-run", "{diagnostic}");
        assert_eq!(json["text"], "observed partial", "{diagnostic}");
        let error = json["error"].as_str().unwrap();
        assert!(
            error.contains("server session identity changed within one request"),
            "{diagnostic}"
        );
        assert_eq!(
            error.contains("stream-event file write failed"),
            inject_enospc,
            "{diagnostic}"
        );
        if inject_enospc {
            assert!(
                error.contains(&std::io::Error::from_raw_os_error(libc::ENOSPC).to_string()),
                "{diagnostic}"
            );
        }
        assert_eq!(
            chats.load(Ordering::SeqCst),
            1,
            "never replay the submitted turn"
        );
        // SIGINT can arrive before or after the facade's in-flight cancel
        // completes. Both paths must cancel this exact Run; a second request
        // is idempotent, not a requirement on scheduler timing.
        let cancellations = cancels.load(Ordering::SeqCst);
        assert!(
            (1..=2).contains(&cancellations),
            "expected one or two exact-Run cancellations, got {cancellations}"
        );
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn superseded_approval_reaches_one_shot_diagnostics_and_stream_json() {
    use axum::{
        Router,
        body::Body,
        routing::{get, post},
    };
    use futures_util::StreamExt as _;
    use nix::fcntl::{FcntlArg, OFlag, fcntl};
    use serde_json::{Value, json};
    use std::io::{ErrorKind, Write as _};
    use std::process::Stdio;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    const SESSION: &str = "395d819b-81a7-4cc0-9aa8-3666ec1ac194";
    let approvals = Arc::new(AtomicUsize::new(0));
    let approval_posted = Arc::new(tokio::sync::Notify::new());
    let callback_count = approvals.clone();
    let callback_posted = approval_posted.clone();
    let app = Router::new()
        .route("/sessions", post(|| async { axum::Json(json!({"session_id": SESSION})) }))
        .route("/agents/edge", post(|| async { axum::Json(json!({"ok": true})) }))
        .route("/skills", get(|| async { axum::Json(json!({"skills": [], "total": 0, "limit": 100, "next_cursor": null})) }))
        .route("/models", get(|| async { pipe_model_catalog() }))
        .route("/approval/respond", post(move |axum::Json(body): axum::Json<Value>| {
            let callback_count = callback_count.clone();
            let callback_posted = callback_posted.clone();
            async move {
                assert_eq!(body["request_id"], "approval-id");
                callback_count.fetch_add(1, Ordering::SeqCst);
                callback_posted.notify_one();
                axum::Json(json!({"ok": true, "queued": true}))
            }
        }))
        .route(
            "/chat/stream",
            post(move || {
                let approval_posted = approval_posted.clone();
                async move {
                    let receipt = json!({
                        "type": "approval_resolved", "run_id": "approval-run",
                        "request_id": "approval-id", "decision": "deny", "disposition": "superseded"
                    });
                    let frames = |events: &[Value]| {
                        events.iter().map(|event| format!("data: {event}\n\n")).collect::<String>()
                    };
                    let opening = frames(&[
                        json!({"type": "session_info", "session_id": SESSION, "run_id": "approval-run"}),
                        json!({
                            "type": "approval_required", "session_id": SESSION, "run_id": "approval-run",
                            "request_id": "approval-id", "tool": "write_file", "approval_kind": "standard"
                        }),
                    ]);
                    let closing = frames(&[
                        receipt.clone(),
                        receipt,
                        json!({"type": "text_delta", "content": "continued answer"}),
                        json!({"type": "text_done", "full_text": "continued answer"}),
                        json!({"type": "usage", "input_tokens": 1, "output_tokens": 3}),
                        json!({"type": "run_finished", "run_id": "approval-run", "status": "completed", "owner_generation": 1}),
                        json!({
                            "type": "turn_complete", "has_tool_calls": false, "continuation_owner": "server",
                            "tool_calls_count": 0, "observation_tool_calls_count": 0, "tools_used": [], "llm_rounds": 1,
                            "tool_ledger_receipt": astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty("approval-run", 1)
                        }),
                    ]) + "data: [DONE]\n\n";
                    // The server can only reconcile a decision after the callback reaches it.
                    let stream = futures_util::stream::iter([Ok::<_, std::convert::Infallible>(opening)])
                        .chain(futures_util::stream::once(async move {
                            approval_posted.notified().await;
                            Ok(closing)
                        }));
                    (
                        [
                            ("content-type", "text/event-stream"),
                            (astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER, astra_server_types::AGENT_INTERACTION_API_MAJOR),
                        ],
                        Body::from_stream(stream),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    for (stream_json, block_stderr) in [(false, false), (true, false), (false, true)] {
        let workspace = tempfile::tempdir().unwrap();
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        command.args([
            "--api-url",
            &base_url,
            "--profile",
            "pipe-e2e",
            "--model",
            "mock-model",
            "--no-instructions",
        ]);
        if stream_json {
            command.args(["--print", "--output-format", "stream-json"]);
        } else {
            command.arg("--yes");
        }
        let blocked_stderr = if block_stderr {
            let (reader, mut writer) = std::io::pipe().unwrap();
            let flags = OFlag::from_bits_truncate(fcntl(&writer, FcntlArg::F_GETFL).unwrap());
            fcntl(&writer, FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK)).unwrap();
            for payload in [&[b'x'; 4096][..], b"x".as_slice()] {
                loop {
                    match writer.write(payload) {
                        Ok(n) => assert!(n > 0),
                        Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                        Err(error) => panic!("fill stderr pipe: {error}"),
                    }
                }
            }
            fcntl(&writer, FcntlArg::F_SETFL(flags)).unwrap();
            command.stderr(Stdio::from(writer));
            Some(reader)
        } else {
            command.stderr(Stdio::piped());
            None
        };
        let child = command
            .arg("exercise approval supersession")
            .current_dir(workspace.path())
            .env("HOME", workspace.path())
            .env("ASTRA_LOCAL_STATE_ROOT", workspace.path().join(".astra"))
            .env("XDG_CONFIG_HOME", workspace.path().join(".config"))
            .env("XDG_CACHE_HOME", workspace.path().join(".cache"))
            .env("XDG_DATA_HOME", workspace.path().join(".local/share"))
            .env("ASTRA_ACCESS_TOKEN", "pipe-e2e-token")
            .env("ASTRA_API_URL", &base_url)
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let output =
            tokio::time::timeout(std::time::Duration::from_secs(20), child.wait_with_output())
                .await
                .expect("CLI must finish even when stderr is full")
                .unwrap();
        drop(blocked_stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            output.status.success(),
            "stream_json={stream_json}: {stdout}\n{stderr}"
        );
        if stream_json {
            let events: Vec<Value> = stdout
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .filter(|record| record["type"] == "sse_event")
                .collect();
            let approval = events
                .iter()
                .position(|event| event["event"]["type"] == "approval_required")
                .unwrap();
            let sequence = &events[approval..approval + 4];
            assert_eq!(sequence[1]["event"]["type"], "approval_resolved");
            assert_eq!(sequence[1]["event"]["request_id"], "approval-id");
            assert_eq!(sequence[1]["event"]["disposition"], "superseded");
            assert_eq!(sequence[2]["event"], sequence[1]["event"]);
            assert_eq!(sequence[3]["event"]["type"], "text_delta");
        } else {
            assert_eq!(stdout.trim(), "continued answer");
            if !block_stderr {
                assert_eq!(
                    stderr
                        .matches("Newer guidance replaced this approval.")
                        .count(),
                    1,
                    "{stderr}"
                );
            }
        }
    }
    assert_eq!(approvals.load(Ordering::SeqCst), 3);
    server.abort();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_color_chat_preserves_plain_progress_and_answer() {
    use axum::{
        Router,
        routing::{get, post},
    };
    use nix::pty::{Winsize, openpty};
    use serde_json::json;
    use std::io::{Read, Write};
    use std::process::Stdio;

    let app = Router::new()
        .route("/agents/edge", post(|| async { axum::Json(json!({"ok": true})) }))
        .route("/sessions", post(|| async { axum::Json(json!({"id": "color-session"})) }))
        .route("/skills", get(|| async { axum::Json(json!({"skills": [], "total": 0, "limit": 100, "next_cursor": null})) }))
        .route("/models", get(|| async { pipe_model_catalog() }))
        .route("/chat/stream", post(|| async {
            let receipt = astra_turn_core::tool_ledger_receipt::ToolLedgerReceipt::new(
                "color-run", 1, 1, 1, 0,
                astra_turn_core::tool_ledger_receipt::ToolLedgerResultClassCounts { succeeded: 1, ..Default::default() },
                1, astra_turn_core::tool_ledger_receipt::EMPTY_TOOL_LEDGER_ROOT, true,
            );
            let events = [
                json!({"type": "session_info", "session_id": "color-session", "run_id": "color-run"}),
                json!({"type":"compaction", "run_id":"color-run", "index":0, "data":{
                    "kind":"pre_turn_summary", "tokens_before":8000, "tokens_freed":5000,
                    "max_tokens":10000, "pressure":0.8, "messages_removed":6, "messages_after":4
                }}),
                json!({"type": "tool_call_start", "call_id": "color-tool", "tool": "web_fetch", "arguments": {"url": "https://example.invalid/color-probe"}, "transport": "server_local", "executor": {"kind": "server_local"}}),
                json!({"type": "tool_call_end", "call_id": "color-tool", "tool": "web_fetch", "status": "completed", "output": "# Offline fixture\n\ncolor-probe", "duration_ms": 125, "transport": "server_local", "executor": {"kind": "server_local"}}),
                json!({"type": "text_delta", "content": "offline color answer"}),
                json!({"type": "text_done", "full_text": "offline color answer"}),
                json!({"type": "usage", "input_tokens": 1, "output_tokens": 3}),
                json!({"type": "run_finished", "run_id": "color-run", "status": "completed", "owner_generation": 1}),
                json!({"type": "turn_complete", "has_tool_calls": true, "continuation_owner": "server", "tool_calls_count": 1, "observation_tool_calls_count": 1, "tools_used": ["web_fetch"], "llm_rounds": 1, "tool_ledger_receipt": receipt}),
            ];
            let body = events.into_iter().map(|event| format!("data: {event}\n\n")).collect::<String>() + "data: [DONE]\n\n";
            ([("content-type", "text/event-stream"), (astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER, astra_server_types::AGENT_INTERACTION_API_MAJOR)], body)
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let sgr = regex::Regex::new("\x1b\\[[0-9;:]*m").unwrap();
    let command_for = |home: &std::path::Path, no_color_flag: bool| {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        command.args([
            "--api-url",
            &base_url,
            "--profile",
            "pipe-e2e",
            "--model",
            "mock-model",
            "--no-instructions",
            "chat",
        ]);
        if no_color_flag {
            command.arg("--no-color");
        }
        command
            .args([
                "--no-resume",
                "--permission-mode",
                "bypass",
                "-m",
                "exercise offline tool progress",
            ])
            .current_dir(home)
            .env("HOME", home)
            .env("ASTRA_LOCAL_STATE_ROOT", home.join(".astra"))
            .env("XDG_CONFIG_HOME", home.join(".config"))
            .env("XDG_CACHE_HOME", home.join(".cache"))
            .env("XDG_DATA_HOME", home.join(".local/share"))
            .env("ASTRA_ACCESS_TOKEN", "pipe-e2e-token")
            .env("ASTRA_API_URL", &base_url)
            .env("TERM", "xterm-256color")
            .env_remove("NO_COLOR")
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        command
    };
    for (case, no_color, flag) in [
        ("colored", None, false),
        ("flag", None, true),
        ("set", Some("1"), false),
        ("empty", Some(""), false),
    ] {
        let home = tempfile::tempdir().unwrap();
        let pty = openpty(
            Some(&Winsize {
                ws_row: 24,
                ws_col: 100,
                ws_xpixel: 0,
                ws_ypixel: 0,
            }),
            None,
        )
        .unwrap();
        let mut command = command_for(home.path(), flag);
        command
            .stdin(Stdio::from(pty.slave.try_clone().unwrap()))
            .stderr(Stdio::from(pty.slave));
        if let Some(value) = no_color {
            command.env("NO_COLOR", value);
        }
        // stderr is a real terminal, so the control cannot pass merely because
        // command_router automatically disables styles for redirected stderr.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let stderr = tokio::task::spawn_blocking(move || {
            let mut file = std::fs::File::from(pty.master);
            let mut bytes = Vec::new();
            let result = file.read_to_end(&mut bytes);
            if let Err(error) = result {
                assert_eq!(error.raw_os_error(), Some(libc::EIO));
            }
            String::from_utf8(bytes).unwrap()
        });
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            command.spawn().unwrap().wait_with_output(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(command);
        let stderr = tokio::time::timeout(std::time::Duration::from_secs(5), stderr)
            .await
            .unwrap()
            .unwrap();
        assert!(
            output.status.success(),
            "{case}: status={} stdout={:?} stderr={stderr:?}",
            output.status,
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(
            stderr.contains("8000→3000 of 10000"),
            "{case}: compaction notice missing: {stderr}"
        );
        assert!(
            stderr.contains("color-probe"),
            "{case}: tool progress missing: {stderr}"
        );
        assert_eq!(
            sgr.is_match(&stderr),
            case == "colored",
            "{case}: {stderr:?}"
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(
            stdout.trim(),
            "offline color answer",
            "{case}: stdout contract changed"
        );
    }

    // A closed or stalled diagnostic consumer cannot block the answer.
    for blocked in [false, true] {
        use nix::fcntl::{FcntlArg, OFlag, fcntl};

        let home = tempfile::tempdir().unwrap();
        let mut command = command_for(home.path(), false);
        let reader = if blocked {
            let (reader, mut writer) = std::io::pipe().unwrap();
            let flags = OFlag::from_bits_truncate(fcntl(&writer, FcntlArg::F_GETFL).unwrap());
            fcntl(&writer, FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK)).unwrap();
            for payload in [&[b'x'; 4096][..], b"x".as_slice()] {
                loop {
                    match writer.write(payload) {
                        Ok(n) => assert!(n > 0),
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                        Err(error) => panic!("fill stderr pipe: {error}"),
                    }
                }
            }
            fcntl(&writer, FcntlArg::F_SETFL(flags)).unwrap();
            command.stderr(Stdio::from(writer));
            Some(reader)
        } else {
            command.stderr(Stdio::piped());
            None
        };
        let mut child = command
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .spawn()
            .unwrap();
        if !blocked {
            drop(child.stderr.take());
        }
        let output =
            tokio::time::timeout(std::time::Duration::from_secs(20), child.wait_with_output())
                .await
                .expect("stderr must not block the turn")
                .unwrap();
        drop(reader);
        assert!(
            output.status.success(),
            "blocked={blocked}: {:?}",
            output.status
        );
        assert_eq!(
            String::from_utf8(output.stdout).unwrap().trim(),
            "offline color answer"
        );
    }
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn device_login_does_not_fall_back_on_an_older_server() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/auth/methods"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "password": true
        })))
        .expect(1)
        .mount(&server)
        .await;
    let home = tempfile::tempdir().unwrap();
    let auth = home.path().join("native-auth");
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
    command
        .current_dir(home.path())
        .env_clear()
        .env("HOME", home.path())
        .env("MOI_AUTH_DIR", &auth)
        .env("XDG_CONFIG_HOME", home.path().join(".config"))
        .env("XDG_CACHE_HOME", home.path().join(".cache"))
        .env("XDG_DATA_HOME", home.path().join(".local/share"))
        .args(["--api-url", &server.uri(), "login", "--device-code"])
        .kill_on_drop(true);
    let output = tokio::time::timeout(std::time::Duration::from_secs(15), command.output())
        .await
        .expect("unsupported device login must stop without a browser or password prompt")
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("does not support MOI device code"));
    assert!(!auth.join("auth.json").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_shot_commands_restore_once_after_selecting_the_session() {
    use axum::{
        Router,
        routing::{get, post},
    };
    use serde_json::{Value, json};
    use std::process::Stdio;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    const SESSION: &str = "395d819b-81a7-4cc0-9aa8-3666ec1ac194";
    const PROFILE: &str = "one-shot-route-test";

    let messages = vec![
        json!({"role": "user", "content": "prior question"}),
        json!({"role": "assistant", "content": "prior answer"}),
    ];
    let cursor = astra_turn_types::SessionCursorV1 {
        schema_version: astra_turn_types::SESSION_CURSOR_SCHEMA_VERSION,
        owner_id: astra_credentials::local_profile_owner_id(PROFILE, None).unwrap(),
        session_id: SESSION.to_string(),
        branch_id: astra_turn_types::DEFAULT_CONVERSATION_BRANCH_ID.to_string(),
        completed_turn: 2,
        journal_event_seq: 2,
        conversation_seq: 2,
        canonical_root_hash: astra_turn_types::canonical_conversation_root(&messages),
        projection_schema: astra_turn_types::CONVERSATION_PROJECTION_SCHEMA_VERSION,
        compaction_generation: 0,
        config_version_id: None,
    };
    let restored = astra_services::session_restore::RestoredSession {
        session_id: SESSION.to_string(),
        turn_count: 2,
        model: Some("mock-model".to_string()),
        permission_mode: Some("auto".to_string()),
        restored_from_cloud: true,
        resume_bundle: Some(astra_turn_types::ResumeBundleV1 {
            schema_version: astra_turn_types::RESUME_BUNDLE_SCHEMA_VERSION,
            cursor,
            source: astra_turn_types::ResumeSourceV1::CanonicalJournal,
            conversation_messages: messages,
            materialized_conversation_root_hash: None,
            degraded_reasons: Vec::new(),
            repair_actions: Vec::new(),
            projections: Default::default(),
        }),
        ..Default::default()
    };

    let session_reads = Arc::new(AtomicUsize::new(0));
    let resume_reads = Arc::new(AtomicUsize::new(0));
    let stream_requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let app = Router::new()
        .route(
            "/sessions/{session_id}",
            get({
                let session_reads = session_reads.clone();
                move || {
                    let session_reads = session_reads.clone();
                    async move {
                        session_reads.fetch_add(1, Ordering::SeqCst);
                        axum::Json(json!({"session_id": SESSION}))
                    }
                }
            }),
        )
        .route(
            "/sessions/{session_id}/resume",
            post({
                let resume_reads = resume_reads.clone();
                let restored = restored.clone();
                move || {
                    let resume_reads = resume_reads.clone();
                    let restored = restored.clone();
                    async move {
                        resume_reads.fetch_add(1, Ordering::SeqCst);
                        axum::Json(restored)
                    }
                }
            }),
        )
        .route("/agents/edge", post(|| async { axum::Json(json!({"ok": true})) }))
        .route(
            "/skills",
            get(|| async {
                axum::Json(json!({
                    "skills": [], "total": 0, "limit": 100, "next_cursor": null
                }))
            }),
        )
        .route("/models", get(|| async { pipe_model_catalog() }))
        .route(
            "/chat/stream",
            post({
                let stream_requests = stream_requests.clone();
                move |axum::Json(request): axum::Json<Value>| {
                    let stream_requests = stream_requests.clone();
                    async move {
                        stream_requests.lock().unwrap().push(request);
                        let events = [
                            json!({
                                "type": "session_info",
                                "session_id": SESSION,
                                "run_id": "one-shot-run"
                            }),
                            json!({"type": "text_delta", "content": "ok"}),
                            json!({"type": "text_done", "full_text": "ok"}),
                            json!({"type": "usage", "input_tokens": 1, "output_tokens": 1}),
                            json!({
                                "type": "run_finished",
                                "run_id": "one-shot-run",
                                "status": "completed",
                                "owner_generation": 1
                            }),
                            json!({
                                "type": "turn_complete",
                                "has_tool_calls": false,
                                "continuation_owner": "server",
                                "tool_calls_count": 0,
                                "observation_tool_calls_count": 0,
                                "tools_used": [],
                                "llm_rounds": 1,
                                "tool_ledger_receipt": astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty("one-shot-run", 1)
                            }),
                        ];
                        let body = events
                            .iter()
                            .map(|event| format!("data: {event}\n\n"))
                            .collect::<String>()
                            + "data: [DONE]\n\n";
                        (
                            [
                                ("content-type", "text/event-stream"),
                                (
                                    astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                                    astra_server_types::AGENT_INTERACTION_API_MAJOR,
                                ),
                            ],
                            body,
                        )
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    for (index, mode) in ["inline", "chat", "print"].into_iter().enumerate() {
        let home = tempfile::tempdir().unwrap();
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"));
        command.args([
            "--api-url",
            &base_url,
            "--profile",
            PROFILE,
            "--model",
            "mock-model",
            "--no-instructions",
        ]);
        std::fs::create_dir_all(home.path().join(".astra")).unwrap();
        std::fs::write(home.path().join(".astra/instructions.md"), "disabled-rule").unwrap();
        match mode {
            "inline" => command.args(["--session-id", SESSION, "resume one-shot route"]),
            "chat" => command.args([
                "--system-prompt",
                "explicit-rule",
                "chat",
                "--append-system-prompt",
                "extra-rule",
                "--session-id",
                SESSION,
                "--message",
                "resume one-shot route",
            ]),
            "print" => command.args(["--session-id", SESSION, "--print", "resume one-shot route"]),
            _ => unreachable!(),
        };
        command
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("ASTRA_LOCAL_STATE_ROOT", home.path().join(".astra"))
            .env("XDG_CONFIG_HOME", home.path().join(".config"))
            .env("XDG_CACHE_HOME", home.path().join(".cache"))
            .env("XDG_DATA_HOME", home.path().join(".local/share"))
            .env("ASTRA_ACCESS_TOKEN", "one-shot-route-token")
            .env("ASTRA_API_URL", &base_url)
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let output = tokio::time::timeout(std::time::Duration::from_secs(30), command.output())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session_reads.load(Ordering::SeqCst), index + 1, "{mode}");
        assert_eq!(resume_reads.load(Ordering::SeqCst), index + 1, "{mode}");
        assert!(
            output.status.success(),
            "{mode}: stdout={}; stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let requests = stream_requests.lock().unwrap();
        assert_eq!(requests.len(), index + 1, "{mode}");
        assert_eq!(requests[index]["session_id"], SESSION, "{mode}");
        if mode == "chat" {
            assert_eq!(
                requests[index]["runtime_system_prompt"],
                "explicit-rule\n\nextra-rule"
            );
            assert_eq!(requests[index]["message"], "resume one-shot route");
        }
    }

    server.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn doctor_missing_policy_does_not_diagnose_expired_login() {
    doctor_after_ambiguous_refresh(None).await;
}

#[cfg(unix)]
#[tokio::test]
async fn doctor_explicit_no_reuse_requires_login_on_first_and_later_calls() {
    doctor_after_ambiguous_refresh(Some(false)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn doctor_reports_shared_backoff_without_requesting_login() {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let issuer = format!("{}/realms/moi", server.uri());
    publish_doctor_session(
        root.path(),
        &server.uri(),
        &issuer,
        astra_credentials::native::unix_now().unwrap() - 1,
    );
    mock_doctor_health(&server, 2).await;
    mock_refresh_keys(&server).await;
    Mock::given(path("/realms/moi/protocol/openid-connect/token"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "600"))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/realms/moi/.well-known/openid-configuration"))
        .respond_with(ResponseTemplate::new(503))
        .expect(0)
        .mount(&server)
        .await;
    for _ in 0..2 {
        let text = doctor_output(root.path(), &[], None).await;
        assert!(
            text.contains("sign-in service asked Astra to wait"),
            "{text}"
        );
        assert!(!text.contains("login`"), "{text}");
    }
    server.verify().await;
}

#[cfg(unix)]
async fn doctor_after_ambiguous_refresh(policy: Option<bool>) {
    use astra_credentials::native::{NativeStore, SignInStatus, unix_now};
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
    let root = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let issuer = format!("{}/realms/moi", server.uri());
    publish_doctor_session(root.path(), &server.uri(), &issuer, unix_now().unwrap() - 1);
    mock_doctor_health(&server, 2).await;
    mock_refresh_keys(&server).await;
    Mock::given(path("/realms/moi/protocol/openid-connect/token"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&server)
        .await;
    let mut discovery = serde_json::json!({
        "issuer": issuer, "token_endpoint": format!("{issuer}/protocol/openid-connect/token")
    });
    if let Some(reusable) = policy {
        discovery["astra_cli_refresh_token_reusable"] = reusable.into();
    }
    Mock::given(path("/realms/moi/.well-known/openid-configuration"))
        .respond_with(ResponseTemplate::new(200).set_body_json(discovery))
        .expect(if policy.is_none() { 2_u64 } else { 1 })
        .mount(&server)
        .await;
    for _ in 0..2 {
        let text = doctor_output(root.path(), &[], None).await;
        let status = NativeStore::with_directory(root.path().join(".moi"))
            .status()
            .await
            .unwrap()
            .1;
        if policy.is_none() {
            assert!(
                text.contains("could not confirm the sign-in refresh"),
                "{text}"
            );
            assert!(!text.contains("login`"), "{text}");
            assert_eq!(status, SignInStatus::RefreshOutcomeUnknown);
        } else {
            assert!(text.contains("Sign-in needs to be renewed."), "{text}");
            assert!(text.contains("login`"), "{text}");
            assert_eq!(status, SignInStatus::ReauthenticationRequired);
        }
    }
    server.verify().await;
}
