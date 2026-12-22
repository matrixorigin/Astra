//! Public stdio startup uses only synthetic, isolated login credentials.
#![cfg(unix)]

use astra_credentials::native::{Environment, NativeSession, NativeStore};
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path},
};

const NATIVE_ACCOUNT: &str = "fixture-native-account";
const NATIVE_TOKEN: &str = "fixture-native-access";
const LEGACY_ACCOUNT: &str = "fixture-legacy-account";
const LEGACY_TOKEN: &str = "fixture-legacy-access";
const OTHER_TOKEN: &str = "fixture-other-access";

struct Fixture {
    home: tempfile::TempDir,
    store: NativeStore,
    session: NativeSession,
    native_login: String,
}

impl Fixture {
    fn new(origin: &str) -> Self {
        // Cargo creates this directory for integration tests. Do not use the
        // machine's default temporary directory or the user's actual HOME.
        let home = tempfile::Builder::new()
            .prefix("stdio-native-binding-")
            .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
            .unwrap();
        let store = NativeStore::with_directory(home.path().join(".moi"));
        let issuer = format!("{origin}/realms/moi");
        let session = store
            .publish(NativeSession {
                environment: Environment {
                    issuer: issuer.clone(),
                    astra_url: origin.to_owned(),
                    moi_url: format!("{origin}/moi"),
                    authorization_endpoint: format!("{issuer}/protocol/openid-connect/auth"),
                    token_endpoint: format!("{issuer}/protocol/openid-connect/token"),
                    revocation_endpoint: format!("{issuer}/protocol/openid-connect/revoke"),
                    jwks_uri: format!("{issuer}/protocol/openid-connect/certs"),
                },
                generation: String::new(),
                subject: "fixture-subject".into(),
                session_id: "fixture-session".into(),
                astra_user_id: NATIVE_ACCOUNT.into(),
                moi_principal_id: "fixture-moi-principal".into(),
                catalog_user_id: "fixture-catalog-account".into(),
                access_token: NATIVE_TOKEN.into(),
                refresh_token: "fixture-native-refresh".into(),
                expires_at: astra_credentials::native::unix_now().unwrap() + 3600,
                workspace_id: None,
                role_id: None,
                refresh_pending: false,
            })
            .unwrap()
            .0;
        let native_login = format!(
            "moi-{}-{}",
            session.environment.key(),
            session.astra_user_id
        );
        Self {
            home,
            store,
            session,
            native_login,
        }
    }

    fn caller(&self, origin: &str, login: &str, account: &str) {
        let directory = self.home.path().join(".astra/callers");
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("test.json"),
            json!({
                "apiUrl": origin,
                "login": login,
                "accountId": account,
                "revision": "fixture",
                "offeringId": "offer-fixture",
                "timeoutSeconds": 30,
                "hardTurnLimit": 2
            })
            .to_string(),
        )
        .unwrap();
    }

    fn legacy(&self, login: &str, account: &str, token: &str, current: bool) {
        astra_credentials::CredentialStore::with_path(
            self.home.path().join(".astra/credentials.json"),
        )
        .mutate(|credentials| {
            credentials.profiles.insert(
                login.into(),
                astra_credentials::Profile {
                    account_id: Some(account.into()),
                    access_token: Some(token.into()),
                    ..Default::default()
                },
            );
            if current {
                credentials.current_profile = Some(login.into());
            }
        })
        .unwrap();
    }

    fn command(&self) -> tokio::process::Command {
        let mut command = self.isolated_command(env!("CARGO_BIN_EXE_astra"));
        command.args(["serve", "stdio", "--caller-profile", "test"]);
        command
    }

    fn isolated_command(&self, executable: impl AsRef<std::ffi::OsStr>) -> tokio::process::Command {
        let root = self.home.path();
        let mut command = tokio::process::Command::new(executable);
        command
            .env_clear()
            .env("HOME", root)
            .env("TMPDIR", root)
            .env("MOI_AUTH_DIR", root.join(".moi"))
            .env("ASTRA_CLI_CREDENTIALS_DIR", root.join(".astra"))
            .env("ASTRA_LOCAL_STATE_ROOT", root.join(".astra"))
            .env("XDG_CONFIG_HOME", root.join(".config"))
            .env("XDG_CACHE_HOME", root.join(".cache"))
            .env("XDG_DATA_HOME", root.join(".local/share"))
            .current_dir(root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        command
    }

    async fn initialize(&self, environment_bearer: bool) -> std::process::Output {
        let mut command = self.command();
        if environment_bearer {
            command.env("ASTRA_ACCESS_TOKEN", OTHER_TOKEN);
        }
        let mut child = command.spawn().unwrap();
        let mut input = child.stdin.take().unwrap();
        // A rejected startup may exit before the parent finishes writing.
        let _ = input
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"init\",\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"1\",\"approvals\":false}}\n")
            .await;
        drop(input);
        tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
            .await
            .expect("stdio process must settle")
            .unwrap()
    }
}

async fn expect_initialized_requests(server: &MockServer, token: &str) {
    let authorization = format!("Bearer {token}");
    Mock::given(method("GET"))
        .and(path("/runtime/capabilities"))
        .and(header("authorization", authorization.clone()))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "external_invocation": ["model_only_v1"]
        })))
        .expect(1)
        .mount(server)
        .await;
    expect_models(server, authorization).await;
}

async fn expect_models(server: &MockServer, authorization: String) {
    Mock::given(method("GET"))
        .and(path("/models"))
        .and(header("authorization", authorization))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{
                "offering_id": "offer-fixture", "access_id": "fixture",
                "access_kind": "self_hosted", "access_label": "Fixture",
                "execution_placement": "server", "name": "fixture",
                "supports_image_input": false, "provider": "fixture",
                "description": null, "is_active": true, "context_window": 4096,
                "max_completion_tokens": null, "architecture": null,
                "thinking_capability": null
            }],
            "next_cursor": null, "limit": 50, "total": 1,
            "catalog_revision": "fixture-revision"
        })))
        .expect(1)
        .mount(server)
        .await;
}

fn assert_initialized(output: &std::process::Output, origin: &str, account: &str) {
    use sha2::{Digest, Sha256};

    assert!(
        output.status.success(),
        "startup failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let frame: Value = serde_json::from_slice(&output.stdout).expect("one JSON-RPC response");
    assert!(frame.get("error").is_none(), "initialize failed: {frame}");
    assert_eq!(frame["result"]["protocolVersion"], "1");
    assert_eq!(frame["result"]["callerRevision"], "fixture");
    let route = url::Url::parse(origin).unwrap().join("./").unwrap();
    let digest = Sha256::new()
        .chain_update(b"astra.stdio-chat-action-scope.v1\0")
        .chain_update(route.as_str())
        .chain_update([0])
        .chain_update(account)
        .finalize();
    let expected_scope = format!("{digest:x}");
    assert_eq!(
        frame["result"]["actionScope"].as_str(),
        Some(expected_scope.as_str())
    );
    let capabilities = &frame["result"]["capabilities"];
    assert_eq!(capabilities["executionMode"], "model_only_v1");
    assert_eq!(capabilities["allowTools"], json!([]));
    let methods = capabilities["methods"].as_array().unwrap();
    assert!(methods.contains(&json!("thread/start")));
    assert!(methods.contains(&json!("turn/start")));
    assert!(!methods.contains(&json!("approval/respond")));
    assert!(!methods.contains(&json!("turn/interrupt")));
    for token in [NATIVE_TOKEN, LEGACY_TOKEN, OTHER_TOKEN] {
        assert!(!String::from_utf8_lossy(&output.stdout).contains(token));
        assert!(!String::from_utf8_lossy(&output.stderr).contains(token));
    }
}

#[tokio::test]
async fn scoped_attachments_wait_for_rotation_after_binding() {
    exercise_rotation("turn/start", Rotation::Native).await;
    exercise_rotation("turn/observe", Rotation::Native).await;
    exercise_rotation("turn/start", Rotation::LockTimeout).await;
}

#[tokio::test]
#[ignore = "requires ASTRA_A2A_PYTHON for the Python SDK"]
async fn sdk_shutdown_preserves_a_sent_refresh_after_start_times_out() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use rsa::{pkcs1::EncodeRsaPrivateKey, traits::PublicKeyParts};

    let server = MockServer::start().await;
    let fixture = Fixture::new(&server.uri());
    fixture.caller(&server.uri(), &fixture.native_login, NATIVE_ACCOUNT);
    expect_initialized_requests(&server, NATIVE_TOKEN).await;
    let session = &fixture.session;
    let thread = uuid::Uuid::new_v4();
    let auth = fixture.home.path().join(".moi/auth.json");
    let environment = session.environment.key();
    // Expire only after initialization, before the SDK submits its start.
    Mock::given(method("GET"))
        .and(path(format!("/sessions/{thread}")))
        .respond_with(move |_: &wiremock::Request| {
            let mut state: Value = serde_json::from_slice(&std::fs::read(&auth).unwrap()).unwrap();
            state["sessions"][&environment]["expires_at"] = json!(1);
            std::fs::write(&auth, state.to_string()).unwrap();
            ResponseTemplate::new(200).set_body_json(json!({"session_id":thread,"status":"active"}))
        })
        .expect(1)
        .mount(&server)
        .await;

    let key = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048).unwrap();
    let now = astra_credentials::native::unix_now().unwrap();
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some("test".into());
    let token = jsonwebtoken::encode(
        &header,
        &json!({
            "iss":session.environment.issuer, "sub":session.subject, "sid":session.session_id,
            "azp":"astra-cli", "aud":["astra-api","aistudio-api"], "iat":now, "exp":now+900
        }),
        &jsonwebtoken::EncodingKey::from_rsa_der(key.to_pkcs1_der().unwrap().as_bytes()),
    )
    .unwrap();
    Mock::given(method("GET"))
        .and(path("/realms/moi/protocol/openid-connect/certs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"keys":[{
            "kty":"RSA","alg":"RS256","use":"sig","kid":"test",
            "n":URL_SAFE_NO_PAD.encode(key.n().to_bytes_be()),
            "e":URL_SAFE_NO_PAD.encode(key.e().to_bytes_be())
        }]})))
        .mount(&server)
        .await;
    // Outlast the admission window plus the SDK's former two-second grace.
    Mock::given(method("POST")).and(path("/realms/moi/protocol/openid-connect/token"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(4)).set_body_json(json!({
            "access_token":token,"refresh_token":"rotated","expires_in":900,"token_type":"Bearer"
        }))).expect(1).mount(&server).await;
    let mut sdk = fixture.isolated_command(std::env::var_os("ASTRA_A2A_PYTHON").unwrap());
    sdk.env(
        "PYTHONPATH",
        concat!(env!("CARGO_MANIFEST_DIR"), "/../../packages/python"),
    )
    .args([
        "-c",
        r#"
import asyncio, sys
from astra_stdio import Client
async def save(record): pass
client = Client("test", save, executable=sys.argv[1])
request = dict(input=[dict(type="text",text="hello")],budget=dict(timeoutSeconds=2))
result = asyncio.run(client.run(request, thread=sys.argv[2], retries=0))
assert result["basis"] == "attempt_rejected" and result["error"]["code"] == "credentials_busy"
"#,
        env!("CARGO_BIN_EXE_astra"),
        &thread.to_string(),
    ]);
    let output = tokio::time::timeout(Duration::from_secs(30), sdk.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let saved = fixture.store.current().unwrap();
    assert!(!saved.refresh_pending);
    assert_eq!(saved.refresh_token, "rotated");
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| !r.url.path().starts_with("/chat/"))
    );
}

#[tokio::test]
async fn attachment_deadline_includes_issuer_io() {
    exercise_rotation("turn/start", Rotation::SlowIssuer).await;
}

#[tokio::test]
async fn legacy_attachments_resume_only_under_the_original_login() {
    exercise_rotation("turn/start", Rotation::Legacy).await;
    exercise_rotation("turn/observe", Rotation::Legacy).await;
    exercise_rotation("turn/interrupt", Rotation::Replaced).await;
    exercise_rotation("turn/interrupt", Rotation::Legacy).await;
}

#[tokio::test]
async fn abandoned_legacy_refresh_requires_sign_in() {
    exercise_rotation("turn/start", Rotation::Abandoned).await;
    exercise_rotation("turn/interrupt", Rotation::Abandoned).await;
}

enum Rotation {
    Abandoned,
    Native,
    Legacy,
    Replaced,
    LockTimeout,
    SlowIssuer,
}

async fn exercise_rotation(operation: &str, rotation: Rotation) {
    let exhaust = matches!(rotation, Rotation::LockTimeout | Rotation::SlowIssuer);
    let server = MockServer::start().await;
    let fixture = Fixture::new(&server.uri());
    let legacy = astra_credentials::CredentialStore::with_path(
        fixture.home.path().join(".astra/credentials.json"),
    );
    if matches!(
        rotation,
        Rotation::Legacy | Rotation::Replaced | Rotation::Abandoned
    ) {
        fixture.legacy("selected", LEGACY_ACCOUNT, LEGACY_TOKEN, true);
        fixture.caller(&server.uri(), "selected", LEGACY_ACCOUNT);
        let caller = fixture.home.path().join(".astra/callers/test.json");
        let mut grant: Value = serde_json::from_slice(&std::fs::read(&caller).unwrap()).unwrap();
        grant["interrupt"] = json!(true);
        std::fs::write(caller, grant.to_string()).unwrap();
        legacy
            .mutate(|c| {
                c.profiles.get_mut("selected").unwrap().auth_generation = Some("original".into())
            })
            .unwrap();
        expect_initialized_requests(&server, LEGACY_TOKEN).await;
    } else {
        fixture.caller(&server.uri(), &fixture.native_login, NATIVE_ACCOUNT);
        expect_initialized_requests(&server, NATIVE_TOKEN).await;
    }
    let thread = uuid::Uuid::new_v4().to_string();
    let action = uuid::Uuid::new_v4();
    Mock::given(method("GET"))
        .and(path(format!("/sessions/{thread}")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"session_id":thread,"status":"active"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let mut params = json!({"threadId":thread,"actionId":action});
    let request = if operation == "turn/start" {
        if exhaust || matches!(rotation, Rotation::Abandoned) {
            params["budget"] = json!({"timeoutSeconds":2});
        } else {
            expect_models(&server, format!("Bearer {OTHER_TOKEN}")).await;
        }
        params["input"] = json!([{"type":"text","text":"hello"}]);
        Mock::given(method("POST")).and(path("/chat/stream"))
    } else {
        Mock::given(method("GET")).and(path(format!("/chat/runs/{action}/stream")))
    };
    let reached = request
        .and(header("authorization", format!("Bearer {OTHER_TOKEN}")))
        .respond_with(ResponseTemplate::new(503).set_delay(Duration::from_secs(10)))
        .expect(
            if exhaust || matches!(rotation, Rotation::Replaced | Rotation::Abandoned) {
                0
            } else {
                1
            },
        )
        .mount_as_scoped(&server)
        .await;
    let mut child = fixture
        .command()
        .args(["--bound-thread", &thread])
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut rpc = async |method: &str, params: Value| {
        let request = json!({"jsonrpc":"2.0","id":method,"method":method,"params":params});
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let frame: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(frame["id"], method);
        frame
    };
    let init = rpc("initialize", json!({"protocolVersion":"1"})).await;
    params["actionScope"] = init["result"]["actionScope"].clone();
    let resume = json!({"threadId":thread,"actionScope":params["actionScope"]});
    assert_eq!(
        rpc("thread/resume", resume.clone()).await["result"]["threadId"],
        thread
    );

    let directory = fixture.home.path().join(".moi");
    let key = fixture.session.environment.key();
    let auth = directory.join("auth.json");
    let mut state: Value = serde_json::from_slice(&std::fs::read(&auth).unwrap()).unwrap();
    let mut lock = None;
    match rotation {
        Rotation::SlowIssuer => {
            Mock::given(method("GET"))
                .and(path("/realms/moi/protocol/openid-connect/certs"))
                .respond_with(ResponseTemplate::new(503).set_delay(Duration::from_secs(15)))
                .expect(1)
                .mount(&server)
                .await;
            state["sessions"][&key]["expires_at"] = json!(1);
            std::fs::write(&auth, state.to_string()).unwrap();
        }
        Rotation::Legacy | Rotation::Replaced | Rotation::Abandoned => {
            if !matches!(rotation, Rotation::Abandoned) {
                lock = Some(legacy.try_lock_refresh("selected").unwrap().unwrap());
            }
            legacy
                .mutate(|c| c.profiles.get_mut("selected").unwrap().refresh_pending = true)
                .unwrap();
        }
        _ => {
            use std::os::unix::fs::OpenOptionsExt;
            let file = std::fs::File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(directory.join(format!("refresh-{key}.lock")))
                .unwrap();
            file.lock().unwrap();
            lock = Some(file);
            state["sessions"][&key]["refresh_pending"] = json!(true);
            std::fs::write(&auth, state.to_string()).unwrap();
        }
    }
    if matches!(rotation, Rotation::Abandoned) {
        let denied = rpc("thread/resume", resume).await;
        assert_eq!(
            denied["error"]["data"]["code"], "credentials_unavailable",
            "{denied}"
        );
    }
    let receipt = rpc(operation, params).await;
    assert!(receipt["result"].is_object(), "{receipt}");
    let mut settled = std::pin::pin!(async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let frame: Value = serde_json::from_str(&line).unwrap();
            if matches!(
                frame["method"].as_str(),
                Some("turn/deferred" | "turn/completed" | "turn/admitted")
            ) {
                return frame;
            }
        }
    });
    if matches!(rotation, Rotation::Abandoned) {
        let frame = tokio::time::timeout(Duration::from_secs(2), settled)
            .await
            .unwrap();
        if operation == "turn/start" {
            assert_eq!(frame["method"], "turn/completed", "{frame}");
            assert_eq!(frame["params"]["basis"], "attempt_rejected");
            assert_eq!(frame["params"]["error"]["code"], "credentials_unavailable");
            assert_eq!(frame["params"]["error"]["retryable"], false);
        } else {
            assert_eq!(frame["method"], "turn/deferred", "{frame}");
            assert_eq!(frame["params"]["reason"], "credentials_unavailable");
        }
        child.kill().await.unwrap();
        return;
    }
    if exhaust {
        let frame = tokio::time::timeout(Duration::from_secs(2), &mut settled)
            .await
            .unwrap();
        assert_eq!(frame["method"], "turn/completed", "{frame}");
        assert_eq!(frame["params"]["basis"], "attempt_rejected");
        assert_eq!(frame["params"]["error"]["code"], "credentials_busy");
        assert_eq!(frame["params"]["error"]["retryable"], true);
        child.kill().await.unwrap();
        return;
    }
    if let Ok(frame) = tokio::time::timeout(Duration::from_millis(150), &mut settled).await {
        panic!("{operation} settled during rotation: {frame}");
    }
    if matches!(
        rotation,
        Rotation::Legacy | Rotation::Replaced | Rotation::Abandoned
    ) {
        legacy
            .mutate(|c| {
                let profile = c.profiles.get_mut("selected").unwrap();
                profile.refresh_pending = false;
                profile.access_token = Some(OTHER_TOKEN.into());
                if matches!(rotation, Rotation::Replaced) {
                    profile.auth_generation = Some("replaced".into());
                }
            })
            .unwrap();
    } else {
        let transaction = std::fs::File::open(directory.join("auth.lock")).unwrap();
        transaction.lock().unwrap();
        state["sessions"][&key]["refresh_pending"] = json!(false);
        state["sessions"][&key]["access_token"] = json!(OTHER_TOKEN);
        std::fs::write(auth, state.to_string()).unwrap();
        drop(transaction);
    }
    drop(lock);
    if matches!(rotation, Rotation::Replaced) {
        let frame = tokio::time::timeout(Duration::from_secs(2), settled)
            .await
            .unwrap();
        assert_eq!(frame["method"], "turn/deferred");
        assert_eq!(frame["params"]["reason"], "credentials_unavailable");
        child.kill().await.unwrap();
        return;
    }
    tokio::time::timeout(Duration::from_secs(3), reached.wait_until_satisfied())
        .await
        .unwrap_or_else(|_| panic!("{operation} did not resume with the rotated bearer"));
    child.kill().await.unwrap();
}

#[tokio::test]
async fn native_refresh_does_not_delay_competing_bind_or_stop() {
    exercise_control_dispatch(true, true).await;
    exercise_control_dispatch(true, false).await;
}

#[tokio::test]
async fn legacy_relogin_does_not_inherit_the_attachment() {
    exercise_control_dispatch(false, false).await;
}

async fn exercise_control_dispatch(native: bool, lock_before_spawn: bool) {
    let server = MockServer::start().await;
    let fixture = Fixture::new(&server.uri());
    let root = fixture.home.path();
    if native {
        fixture.caller(&server.uri(), &fixture.native_login, NATIVE_ACCOUNT);
        expect_initialized_requests(&server, NATIVE_TOKEN).await;
    } else {
        fixture.legacy("selected", LEGACY_ACCOUNT, LEGACY_TOKEN, true);
        fixture.caller(&server.uri(), "selected", LEGACY_ACCOUNT);
        expect_initialized_requests(&server, LEGACY_TOKEN).await;
    }
    let caller = fixture.home.path().join(".astra/callers/test.json");
    let mut grant: Value = serde_json::from_slice(&std::fs::read(&caller).unwrap()).unwrap();
    grant["interrupt"] = json!(true);
    std::fs::write(caller, grant.to_string()).unwrap();
    let thread = uuid::Uuid::new_v4().to_string();
    let action = uuid::Uuid::new_v4();
    Mock::given(method("GET"))
        .and(path(format!("/sessions/{thread}")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"session_id":thread,"status":"active"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let stalled = if native {
        "/realms/moi/protocol/openid-connect/certs".to_owned()
    } else {
        format!("/chat/runs/{action}/stream")
    };
    let blocked = Mock::given(method("GET"))
        .and(path(stalled))
        .respond_with(ResponseTemplate::new(503).set_delay(Duration::from_secs(15)))
        .expect(1..)
        .mount_as_scoped(&server)
        .await;
    let lock_login = || {
        let lock = std::fs::File::open(root.join(".moi/auth.lock")).unwrap();
        lock.lock().unwrap();
        lock
    };
    let startup_lock = lock_before_spawn.then(lock_login);
    let mut child = fixture
        .command()
        .args(["--bound-thread", &thread])
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut send = async |id: &str, method: &str, params: Value| {
        let request = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
    };
    let mut reply = async |id: &str| {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let line = lines.next_line().await.unwrap().expect("stdio response");
                let frame: Value = serde_json::from_str(&line).unwrap();
                assert_ne!(frame["method"], "turn/admitted");
                if frame["id"] == id {
                    return frame;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing response for {id}"))
    };
    if native {
        let lock = if let Some(lock) = startup_lock {
            lock
        } else {
            send("probe", "thread/start", json!({})).await;
            assert_eq!(
                reply("probe").await["error"]["data"]["code"],
                "not_initialized"
            );
            lock_login()
        };
        send("locked", "initialize", json!({"protocolVersion":"1"})).await;
        assert_eq!(
            reply("locked").await["error"]["data"],
            json!({"code":"credentials_busy","retryable":true})
        );
        drop(lock);
    }
    send("init", "initialize", json!({"protocolVersion":"1"})).await;
    let scope = reply("init").await["result"]["actionScope"].clone();
    let resume = json!({"actionScope":scope, "threadId":thread});
    send("bind", "thread/resume", resume.clone()).await;
    assert_eq!(reply("bind").await["result"]["threadId"], thread);
    let key = json!({"threadId":thread, "actionScope":scope, "actionId":action});
    let mut start = key.clone();
    start["input"] = json!([{"type":"text","text":"wait"}]);
    if native {
        // Keep the original login, but force the worker into issuer I/O.
        let auth = root.join(".moi/auth.json");
        let mut state: Value = serde_json::from_slice(&std::fs::read(&auth).unwrap()).unwrap();
        state["sessions"][fixture.session.environment.key()]["expires_at"] = json!(1);
        std::fs::write(auth, state.to_string()).unwrap();
        send("start", "turn/start", start.clone()).await;
    } else {
        send("start", "turn/observe", key.clone()).await;
    }
    tokio::time::timeout(Duration::from_secs(5), blocked.wait_until_satisfied())
        .await
        .expect("worker reached the delayed endpoint");

    let lock = std::fs::File::open(root.join(if native {
        ".moi/auth.lock"
    } else {
        ".astra/credentials.json.lock"
    }))
    .unwrap();
    lock.lock().unwrap();
    send("busy", "turn/interrupt", key.clone()).await;
    let busy = reply("busy").await;
    assert_eq!(busy["error"]["data"]["code"], "credentials_busy", "{busy}");
    assert_eq!(busy["error"]["data"]["retryable"], true);
    drop(lock);

    start["actionId"] = json!(uuid::Uuid::new_v4());
    send("second", "turn/start", start).await;
    send("rebind", "thread/resume", resume).await;
    for id in ["second", "rebind"] {
        assert_eq!(reply(id).await["error"]["data"]["code"], "turn_conflict");
    }
    if native {
        send("stop", "turn/interrupt", key.clone()).await;
        assert_eq!(reply("stop").await["result"]["requestId"], "start");
        let mut replacement = fixture.session.clone();
        replacement.astra_user_id = "new-owner".into();
        fixture.store.publish(replacement).unwrap();
    } else {
        astra_credentials::CredentialStore::with_path(root.join(".astra/credentials.json"))
            .mutate(|file| file.profiles.get_mut("selected").unwrap().refresh_pending = true)
            .unwrap();
        send("stop", "turn/interrupt", key.clone()).await;
        assert_eq!(reply("stop").await["result"]["requestId"], "start");
        astra_credentials::CredentialStore::with_path(root.join(".astra/credentials.json"))
            .mutate(|file| {
                file.profiles.get_mut("selected").unwrap().auth_generation =
                    Some("new-login".into())
            })
            .unwrap();
    }
    send("stale", "turn/interrupt", key).await;
    assert_eq!(
        reply("stale").await["error"]["data"]["code"],
        "credentials_unavailable"
    );
    child.kill().await.unwrap();
}

#[tokio::test]
async fn native_login_is_bound_at_the_public_stdio_entrypoint() {
    let server = MockServer::start().await;
    expect_initialized_requests(&server, NATIVE_TOKEN).await;
    let fixture = Fixture::new(&server.uri());
    // Even a same-named legacy record is not native authentication authority.
    fixture.legacy(&fixture.native_login, NATIVE_ACCOUNT, OTHER_TOKEN, true);
    fixture.caller(&server.uri(), &fixture.native_login, NATIVE_ACCOUNT);
    let output = fixture.initialize(false).await;
    assert_initialized(&output, &server.uri(), NATIVE_ACCOUNT);
}

#[tokio::test]
async fn native_login_does_not_depend_on_legacy_metadata() {
    let server = MockServer::start().await;
    expect_initialized_requests(&server, NATIVE_TOKEN).await;
    let fixture = Fixture::new(&server.uri());
    fixture.caller(&server.uri(), &fixture.native_login, NATIVE_ACCOUNT);
    std::fs::write(
        fixture.home.path().join(".astra/credentials.json"),
        b"this is not a credentials file",
    )
    .unwrap();
    let output = fixture.initialize(false).await;
    assert_initialized(&output, &server.uri(), NATIVE_ACCOUNT);
}

#[tokio::test]
async fn explicit_legacy_profile_remains_selected_when_moi_is_active() {
    let server = MockServer::start().await;
    expect_initialized_requests(&server, LEGACY_TOKEN).await;
    let fixture = Fixture::new(&server.uri());
    fixture.legacy("selected", LEGACY_ACCOUNT, LEGACY_TOKEN, false);
    fixture.legacy("other", "fixture-other-account", OTHER_TOKEN, true);
    fixture.caller(&server.uri(), "selected", LEGACY_ACCOUNT);
    let output = fixture.initialize(false).await;
    assert_initialized(&output, &server.uri(), LEGACY_ACCOUNT);
}

#[tokio::test]
async fn mismatched_native_callers_never_fall_back_or_contact_a_server() {
    let server = MockServer::start().await;
    let other_server = MockServer::start().await;
    for scenario in [
        "account",
        "login",
        "endpoint",
        "environment",
        "logout",
        "replacement",
    ] {
        let fixture = Fixture::new(&server.uri());
        let login = if scenario == "login" {
            let mut other = fixture.native_login.clone();
            let digit = if other.as_bytes()[4] == b'0' {
                "1"
            } else {
                "0"
            };
            other.replace_range(4..5, digit);
            other
        } else {
            fixture.native_login.clone()
        };
        let account = if scenario == "account" {
            "different-account"
        } else {
            NATIVE_ACCOUNT
        };
        let endpoint = if scenario == "endpoint" {
            other_server.uri()
        } else {
            server.uri()
        };
        // An old or malicious legacy record must not provide a downgrade.
        fixture.legacy(&login, account, LEGACY_TOKEN, true);
        fixture.caller(&endpoint, &login, account);
        if scenario == "logout" {
            fixture.store.logout().unwrap();
        }
        if scenario == "replacement" {
            let mut replacement = fixture.session.clone();
            replacement.astra_user_id = "fixture-replacement-account".into();
            fixture.store.publish(replacement).unwrap();
        }
        let output = fixture.initialize(scenario == "environment").await;
        let response: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(response["id"], "init", "{scenario}");
        assert_eq!(
            response["error"]["data"],
            json!({"code":"credentials_unavailable","retryable":false}),
            "{scenario}"
        );
        for token in [NATIVE_TOKEN, LEGACY_TOKEN, OTHER_TOKEN] {
            assert!(!String::from_utf8_lossy(&output.stdout).contains(token));
            assert!(!String::from_utf8_lossy(&output.stderr).contains(token));
        }
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "{scenario}"
        );
        assert!(
            other_server.received_requests().await.unwrap().is_empty(),
            "{scenario}"
        );
    }
}

#[tokio::test]
async fn scoped_stdio_rejects_launch_authority_flags_before_loading_a_profile() {
    let home = tempfile::Builder::new()
        .prefix("stdio-launch-flags-")
        .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
        .unwrap();
    for flag in ["--print", "--dangerously-bypass-approvals-and-sandbox"] {
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
            .env_clear()
            .env("HOME", home.path())
            .env("TMPDIR", home.path())
            .current_dir(home.path())
            .args([flag, "serve", "stdio", "--caller-profile", "test"])
            .stdin(Stdio::null())
            .output()
            .await
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{flag}");
        assert!(output.stdout.is_empty(), "{flag}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("stdio accepts authority only from --caller-profile"),
            "{flag}"
        );
    }
}

#[tokio::test]
async fn scoped_stdio_rejects_relative_roots_before_changing_directory() {
    let home = tempfile::Builder::new()
        .prefix("stdio-relative-root-")
        .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
        .unwrap();
    let state = home.path().join("state");
    std::fs::create_dir(&state).unwrap();
    let settings = state.join("settings.json");
    std::fs::write(&settings, b"sentinel").unwrap();
    for name in [
        "ASTRA_LOCAL_STATE_ROOT",
        "ASTRA_CLI_CREDENTIALS_DIR",
        "HOME",
        "TMPDIR",
    ] {
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_astra"))
            .env_clear()
            .env("HOME", home.path())
            .env("TMPDIR", home.path())
            .env(name, "state")
            .args(["serve", "stdio", "--caller-profile", "test"])
            .current_dir(home.path())
            .stdin(Stdio::null())
            .output()
            .await
            .unwrap();
        assert!(!output.status.success(), "{name}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains(&format!("{name} must be an absolute path")),
            "{name}"
        );
        assert_eq!(std::fs::read(&settings).unwrap(), b"sentinel");
    }
}
