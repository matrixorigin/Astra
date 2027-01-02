use astra_credentials::native::{self, Environment, NativeSession, NativeStore, TokenResponse};
use astra_services::auth::uc::UcDiscovery;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::Instant;

mod device_code;
pub(crate) use device_code::login_device_code;

// Keep one registered receiver across login phase changes. Recreating
// ctrl_c() futures can lose SIGINT between dropping one and polling the next.
pub(crate) struct LoginInterrupt {
    #[cfg(unix)]
    signal: tokio::signal::unix::Signal,
    #[cfg(windows)]
    signal: tokio::signal::windows::CtrlC,
}

impl LoginInterrupt {
    pub(crate) fn new() -> Result<Self, String> {
        #[cfg(unix)]
        {
            Ok(Self {
                signal: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
                    .map_err(|_| "Could not observe sign-in cancellation")?,
            })
        }
        #[cfg(windows)]
        {
            Ok(Self {
                signal: tokio::signal::windows::ctrl_c()
                    .map_err(|_| "Could not observe sign-in cancellation")?,
            })
        }
        #[cfg(all(not(unix), not(windows)))]
        {
            Err("MOI native authentication currently supports macOS and Linux".into())
        }
    }

    async fn recv(&mut self) {
        #[cfg(unix)]
        {
            self.signal.recv().await;
        }
        #[cfg(windows)]
        {
            self.signal.recv().await;
        }
        #[cfg(all(not(unix), not(windows)))]
        std::future::pending::<()>().await;
    }
}

struct LoginDiscovery {
    client: reqwest::Client,
    environment: Environment,
    device_endpoint: Option<serde_json::Value>,
    offline_access: bool,
    scope: String,
}

async fn discover_environment(
    api: &astra_thin_client::ThinClient,
    discovery: &UcDiscovery,
) -> Result<LoginDiscovery, String> {
    native::secure_url(&api.api_origin())?;
    native::secure_url(&discovery.issuer)?;
    native::secure_url(&discovery.moi_api_url)?;
    if discovery.client_id != "astra-cli"
        || discovery.resource != "astra-api"
        || discovery.scope != "openid profile email astra:user aistudio:user"
    {
        return Err("unsupported UC native client contract".into());
    }
    let client = native::http_client()?;
    let response = client
        .get(format!(
            "{}/.well-known/openid-configuration",
            discovery.issuer
        ))
        .send()
        .await
        .map_err(|_| "UC discovery unavailable")?;
    if !response.status().is_success() {
        return Err("UC discovery rejected".into());
    }
    #[derive(Deserialize)]
    struct Metadata {
        issuer: String,
        authorization_endpoint: String,
        token_endpoint: String,
        revocation_endpoint: String,
        jwks_uri: String,
        #[serde(default)]
        device_authorization_endpoint: Option<serde_json::Value>,
        #[serde(default)]
        astra_cli_offline_access_supported: bool,
    }
    let metadata: Metadata = native::bounded_json(response).await?;
    if metadata.issuer != discovery.issuer {
        return Err("UC discovery issuer mismatch".into());
    }
    let device_endpoint = metadata.device_authorization_endpoint;
    let environment = Environment {
        issuer: metadata.issuer,
        astra_url: api.api_origin(),
        moi_url: discovery.moi_api_url.clone(),
        authorization_endpoint: metadata.authorization_endpoint,
        token_endpoint: metadata.token_endpoint,
        revocation_endpoint: metadata.revocation_endpoint,
        jwks_uri: metadata.jwks_uri,
    };
    environment.validate()?;
    let mut scope = discovery.scope.clone();
    if metadata.astra_cli_offline_access_supported {
        scope.push_str(" offline_access");
    }
    Ok(LoginDiscovery {
        scope,
        client,
        environment,
        device_endpoint,
        offline_access: metadata.astra_cli_offline_access_supported,
    })
}

pub(crate) async fn login_with_observer(
    api: &astra_thin_client::ThinClient,
    discovery: UcDiscovery,
    observer: super::LoginObserver,
    terminal_workspace_prompt: bool,
    launch: impl AsyncFnOnce(String) -> Result<(), String>,
) -> Result<Option<String>, String> {
    let store = NativeStore::new()?;
    store.prepare_for_login()?;
    let LoginDiscovery {
        client,
        environment,
        offline_access,
        scope,
        ..
    } = discover_environment(api, &discovery).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|_| "cannot start login callback")?;
    let redirect_uri = format!(
        "http://127.0.0.1:{}/callback",
        listener
            .local_addr()
            .map_err(|_| "cannot inspect callback")?
            .port()
    );
    let state = super::browser_code::verifier();
    let nonce = super::browser_code::verifier();
    let verifier = super::browser_code::verifier();
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use sha2::{Digest, Sha256};
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    let mut authorize = native::secure_url(&environment.authorization_endpoint)?;
    authorize.query_pairs_mut().extend_pairs([
        ("client_id", "astra-cli"),
        ("response_type", "code"),
        ("scope", &scope),
        ("resource", "astra-api"),
        ("redirect_uri", &redirect_uri),
        ("state", &state),
        ("nonce", &nonce),
        ("code_challenge", &challenge),
        ("code_challenge_method", "S256"),
    ]);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    super::present_login_url(authorize.to_string(), &observer, launch).await?;
    for _ in 0..32 {
        let (mut stream, _) = tokio::time::timeout_at(deadline, listener.accept())
            .await
            .map_err(|_| "UC login timed out")?
            .map_err(|_| "UC callback unavailable")?;
        let request = tokio::time::timeout_at(deadline, super::read_callback_request(&mut stream))
            .await
            .map_err(|_| "UC login timed out")?;
        let callback = request.ok().and_then(|request| {
            callback_code(
                &request.method,
                &request.path,
                &request.body,
                &state,
                &environment.issuer,
            )
            .ok()
        });
        let Some(callback) = callback else {
            super::browser_code::write_result(&mut stream, false, deadline).await;
            continue;
        };
        let Callback::Code(code) = callback else {
            super::browser_code::write_result(&mut stream, false, deadline).await;
            return Err(
                "UC authorization was denied or cancelled; no local session was changed".into(),
            );
        };
        // Do not display a success page until both product bootstraps and the
        // local atomic commit have succeeded.
        observer(super::LoginProgress::Completing)?;
        let mut interrupt = LoginInterrupt::new()?;
        let result = async {
            let login = LoginAttempt::new(&store, &client, &environment, &nonce);
            let tokens = exchange_browser_tokens(
                &login,
                &redirect_uri,
                &code,
                &verifier,
                deadline,
                &mut interrupt,
            )
            .await?;
            let (session, bootstrap) =
                prepare_received_tokens(&login, &tokens, offline_access, deadline, &mut interrupt)
                    .await?;
            publish_prepared_login(
                &login,
                session,
                bootstrap,
                tokens.grants_offline_access(),
                &mut interrupt,
            )
            .await
        }
        .await;
        super::browser_code::write_result(
            &mut stream,
            result.is_ok(),
            tokio::time::Instant::now() + Duration::from_secs(2),
        )
        .await;
        let PublishedLogin {
            session,
            bootstrap,
            warning,
        } = result?;
        // Login is already committed. Workspace selection is optional, and a
        // queue/list/prompt failure cannot undo authentication success.
        if terminal_workspace_prompt
            && let Err(error) =
                choose_workspace(&store, &session, bootstrap, None, &mut interrupt).await
        {
            eprintln!(
                "Workspace selection: {error}. Sign-in remains active; use `astra auth workspace` later."
            );
        }
        return Ok(warning);
    }
    Err("too many invalid UC callbacks".into())
}

#[derive(Debug, PartialEq, Eq)]
enum Callback {
    Code(String),
    Denied,
}

fn callback_code(
    method: &str,
    target: &str,
    body: &[u8],
    expected_state: &str,
    issuer: &str,
) -> Result<Callback, String> {
    if method != "GET" || !body.is_empty() || !target.starts_with("/callback?") {
        return Err("invalid callback method/path".into());
    }
    let url = url::Url::parse(&format!("http://127.0.0.1{target}"))
        .map_err(|_| "invalid callback URL")?;
    if url.path() != "/callback" || url.fragment().is_some() {
        return Err("invalid callback path".into());
    }
    let mut fields = BTreeMap::new();
    for (key, value) in url.query_pairs() {
        if !matches!(
            key.as_ref(),
            "code" | "state" | "iss" | "session_state" | "error" | "error_description"
        ) || fields
            .insert(key.into_owned(), value.into_owned())
            .is_some()
        {
            return Err("invalid callback parameters".into());
        }
    }
    if !fields
        .get("state")
        .is_some_and(|v| super::constant_time_eq(v.as_bytes(), expected_state.as_bytes()))
        || fields.get("iss").is_some_and(|v| v != issuer)
    {
        return Err("login callback rejected".into());
    }
    if let Some(error) = fields.get("error") {
        if error.is_empty() || fields.contains_key("code") {
            return Err("invalid OAuth error callback".into());
        }
        return Ok(Callback::Denied);
    }
    fields
        .remove("code")
        .filter(|v| !v.is_empty() && v.len() <= 4096)
        .map(Callback::Code)
        .ok_or_else(|| "missing authorization code".into())
}

const TOKEN_UNCONFIRMED: &str = "The remote sign-in outcome could not be confirmed. Your local credentials were kept. A remote authorization may still be active. Contact your administrator to check for an unused Astra CLI authorization before starting another sign-in.";

#[derive(Deserialize)]
struct OAuthError {
    error: String,
}

async fn exchange_browser_tokens(
    login: &LoginAttempt<'_>,
    redirect_uri: &str,
    code: &str,
    verifier: &str,
    deadline: Instant,
    interrupt: &mut LoginInterrupt,
) -> Result<TokenResponse, String> {
    const TIMED_OUT: &str = "UC sign-in timed out. No local session was changed.";
    const CANCELLED: &str =
        "Sign-in stopped before credential publication. No local session was changed.";
    let started = AtomicBool::new(false);
    let request = async {
        if Instant::now() >= deadline {
            return Err(TIMED_OUT.into());
        }
        started.store(true, Ordering::SeqCst);
        exchange_code(
            login.client,
            login.environment,
            redirect_uri,
            code,
            verifier,
        )
        .await
    };
    tokio::pin!(request);
    let stop_reason = tokio::select! {
        biased;
        _ = interrupt.recv() => CANCELLED,
        _ = tokio::time::sleep_until(deadline) => TIMED_OUT,
        response = &mut request => return response,
    };
    // Do not send a code after cancellation. If the exchange was already
    // polled, settle that same request to recover a potentially issued grant.
    if started.load(Ordering::SeqCst) {
        let (_, response) = settle_in_flight(request.as_mut(), interrupt, true).await;
        return Err(login.abandon(&response?, stop_reason.into()).await);
    }
    Err(stop_reason.into())
}

async fn settle_in_flight<F, T>(
    mut request: Pin<&mut F>,
    interrupt: &mut LoginInterrupt,
    mut stopped: bool,
) -> (bool, Result<T, String>)
where
    F: Future<Output = Result<T, String>>,
{
    let deadline = Instant::now() + Duration::from_secs(15);
    let result = if stopped {
        tokio::time::timeout_at(deadline, &mut request).await
    } else {
        tokio::select! {
            result = tokio::time::timeout_at(deadline, &mut request) => result,
            _ = interrupt.recv() => {
                stopped = true;
                tokio::time::timeout_at(deadline, &mut request).await
            }
        }
    };
    (
        stopped,
        result.unwrap_or_else(|_| Err(TOKEN_UNCONFIRMED.into())),
    )
}

async fn exchange_code(
    client: &reqwest::Client,
    environment: &Environment,
    redirect_uri: &str,
    code: &str,
    verifier: &str,
) -> Result<TokenResponse, String> {
    let response = client
        .post(&environment.token_endpoint)
        .form(&[
            ("client_id", "astra-cli"),
            ("grant_type", "authorization_code"),
            ("redirect_uri", redirect_uri),
            ("code", code),
            ("code_verifier", verifier),
        ])
        .send()
        .await
        .map_err(|error| {
            if error.is_connect() && !error.is_timeout() {
                "Could not connect to UC to exchange the authorization code. Check your connection and sign in again."
            } else {
                TOKEN_UNCONFIRMED
            }
        })?;
    if response.status().is_success() {
        return read_login_tokens(response).await;
    }
    // A status from a gateway alone does not establish that UC rejected the
    // code before issuing a grant. Require a recognized OAuth rejection.
    if matches!(
        response.status(),
        reqwest::StatusCode::BAD_REQUEST | reqwest::StatusCode::UNAUTHORIZED
    ) && let Ok(error) = native::bounded_json::<OAuthError>(response).await
        && matches!(
            error.error.as_str(),
            "invalid_request"
                | "invalid_client"
                | "invalid_grant"
                | "unauthorized_client"
                | "unsupported_grant_type"
                | "invalid_scope"
        )
    {
        return Err("UC rejected the authorization code. No local session was changed.".into());
    }
    Err(TOKEN_UNCONFIRMED.into())
}

// A successful status can precede a truncated body. Both grants are
// single-use and can leave a remote session even if its token was lost.
async fn read_login_tokens(response: reqwest::Response) -> Result<TokenResponse, String> {
    let tokens: TokenResponse = native::bounded_json(response)
        .await
        .map_err(|_| TOKEN_UNCONFIRMED)?;
    if tokens.refresh_token.trim().is_empty() {
        return Err(TOKEN_UNCONFIRMED.into());
    }
    Ok(tokens)
}

// A failed attempt may share the currently published Keycloak session.
// Only a verified identity can suppress revocation. Keep its proof across
// cancellation of product bootstrap, without trusting unverified JWT fields.
struct LoginAttempt<'a> {
    store: &'a NativeStore,
    client: &'a reqwest::Client,
    environment: &'a Environment,
    nonce: &'a str,
    previous: Option<(String, String)>,
    identity: tokio::sync::OnceCell<Result<LoginIdentity, String>>,
}

struct LoginIdentity {
    subject: String,
    sid: Option<String>,
}

impl<'a> LoginAttempt<'a> {
    fn new(
        store: &'a NativeStore,
        client: &'a reqwest::Client,
        environment: &'a Environment,
        nonce: &'a str,
    ) -> Self {
        let previous = store
            .try_current()
            .ok()
            .filter(|s| s.environment.issuer == environment.issuer)
            .map(|s| (s.subject, s.session_id));
        Self {
            store,
            client,
            environment,
            nonce,
            previous,
            identity: tokio::sync::OnceCell::new(),
        }
    }

    async fn verify(&self, tokens: &TokenResponse) -> Result<&LoginIdentity, String> {
        self.identity
            .get_or_init(|| async {
                verify_id_token(
                    self.client,
                    self.environment,
                    tokens.id_token.as_deref().ok_or("missing UC ID token")?,
                    self.nonce,
                )
                .await
            })
            .await
            .as_ref()
            .map_err(Clone::clone)
    }

    fn shares_saved_session(&self, subject: &str, sid: &str) -> bool {
        if sid.is_empty() {
            return false;
        }
        match self.store.try_current() {
            Ok(current) => {
                current.environment.issuer == self.environment.issuer
                    && current.subject == subject
                    && current.session_id == sid
            }
            // A contended credential lock can itself be the publication failure.
            Err(native::CredentialFailure::CredentialBusy) => self
                .previous
                .as_ref()
                .is_some_and(|(sub, id)| sub == subject && id == sid),
            Err(_) => false,
        }
    }

    async fn abandon(&self, tokens: &TokenResponse, reason: String) -> String {
        // When interrupted during exchange, verify the settled grant under a
        // separate bounded deadline. Normal preparation reuses its verified ID.
        if let Ok(Ok(identity)) =
            tokio::time::timeout(Duration::from_secs(2), self.verify(tokens)).await
            && let Some(sid) = &identity.sid
            && self.shares_saved_session(&identity.subject, sid)
        {
            return reason;
        }
        unpublished_login_error(self.environment, &tokens.refresh_token, reason).await
    }
}

async fn prepare_received_tokens(
    login: &LoginAttempt<'_>,
    tokens: &TokenResponse,
    offline_access: bool,
    deadline: tokio::time::Instant,
    interrupt: &mut LoginInterrupt,
) -> Result<(NativeSession, MoiBootstrap), String> {
    let preparation = tokio::time::timeout_at(deadline, prepare(login, tokens, offline_access));
    let result = tokio::select! {
        biased;
        _ = interrupt.recv() => Err("Sign-in stopped before credential publication. No local session was changed.".into()),
        outcome = preparation => outcome.map_err(|_| "UC product sign-in timed out".to_string()).and_then(|result| result),
    };
    match result {
        Err(reason) => Err(login.abandon(tokens, reason).await),
        ok => ok,
    }
}

async fn revoke_with_deadline(environment: &Environment, refresh_token: &str) -> bool {
    matches!(
        tokio::time::timeout(
            Duration::from_secs(2),
            native::revoke(environment, refresh_token)
        )
        .await,
        Ok(Ok(()))
    )
}

// Preserve the original failure and report whether UC confirmed cleanup.
async fn unpublished_login_error(
    environment: &Environment,
    refresh_token: &str,
    reason: String,
) -> String {
    if revoke_with_deadline(environment, refresh_token).await {
        reason
    } else {
        format!(
            "{reason} UC could not confirm revocation. Ask your administrator to check and revoke the unused Astra CLI authorization before signing in again."
        )
    }
}

async fn prepare(
    login: &LoginAttempt<'_>,
    tokens: &TokenResponse,
    offline_access: bool,
) -> Result<(NativeSession, MoiBootstrap), String> {
    if offline_access && !tokens.grants_offline_access() {
        return Err("UC did not grant offline access. Contact your administrator to check the Astra CLI login policy.".into());
    }
    if tokens.access_token.is_empty()
        || tokens.refresh_token.is_empty()
        || !tokens.token_type.eq_ignore_ascii_case("bearer")
        || tokens.expires_in <= 0
        || tokens.expires_in > 86400
    {
        return Err("invalid UC token response".into());
    }
    let subject = login.verify(tokens).await?.subject.clone();
    let environment = login.environment;
    let (astra, moi) =
        prepare_products(login.client, environment, &tokens.access_token, &subject).await?;
    let session = NativeSession {
        environment: environment.clone(),
        generation: String::new(),
        subject,
        session_id: astra.session_id,
        astra_user_id: astra.user_id,
        moi_principal_id: moi.principal_id.clone(),
        catalog_user_id: moi.catalog_user_id.clone(),
        access_token: tokens.access_token.clone(),
        refresh_token: tokens.refresh_token.clone(),
        expires_at: native::unix_now()? + tokens.expires_in,
        workspace_id: None,
        role_id: None,
        refresh_pending: false,
    };
    Ok((session, moi))
}

async fn controlled_write<T: Send + 'static>(
    interrupt: &mut LoginInterrupt,
    write: impl FnOnce(&native::PublicationControl) -> Result<T, String> + Send + 'static,
) -> Result<Result<T, String>, tokio::task::JoinError> {
    let control = native::PublicationControl::new(std::time::Duration::from_secs(10));
    let writer_control = control.clone();
    let mut writer = tokio::task::spawn_blocking(move || write(&writer_control));
    tokio::select! {
        biased;
        result = &mut writer => result,
        _ = interrupt.recv() => {
            if !control.cancel() {
                eprintln!("Credential commit has started. Waiting for it to settle.");
            }
            writer.await
        }
    }
}

struct PublishedLogin {
    session: NativeSession,
    bootstrap: MoiBootstrap,
    warning: Option<String>,
}

// Never render a partial identifier as if it named a revocation target.
fn revocation_identifier(value: &str) -> String {
    if value.len() > 2048 {
        return "[too long to display]".into();
    }
    value.escape_default().to_string()
}

async fn publish_prepared_login(
    login: &LoginAttempt<'_>,
    session: NativeSession,
    bootstrap: MoiBootstrap,
    offline_access: bool,
    interrupt: &mut LoginInterrupt,
) -> Result<PublishedLogin, String> {
    // The browser deadline has ended. Publication is the success boundary;
    // neither revocation nor result-page delivery may reverse it.
    let writer_store = login.store.clone();
    let candidate = session.clone();
    eprintln!(
        "Waiting to save sign-in credentials (up to 10 seconds); Ctrl+C cancels before commit."
    );
    let result = controlled_write(interrupt, move |control| {
        writer_store.publish_login(candidate, control, offline_access)
    })
    .await;
    let committed = match result {
        Ok(Ok(committed)) => committed,
        Ok(Err(error)) => {
            if login.shares_saved_session(&session.subject, &session.session_id) {
                return Err(error);
            }
            return Err(unpublished_login_error(
                &session.environment,
                &session.refresh_token,
                error,
            )
            .await);
        }
        Err(_) => {
            return Err("Credential publication could not be confirmed. Inspect `astra auth status` before signing in again.".into());
        }
    };
    if !committed.directory_synced {
        eprintln!(
            "Sign-in was saved, but its durability after a system crash could not be confirmed. Check `astra auth status` after restarting."
        );
    }
    let mut warning = None;
    // Keycloak revokes the client session, not just one refresh string.
    if let Some(old) = committed.previous
        && !old.shares_issuer_session(&committed.session)
        && !revoke_with_deadline(&old.environment, &old.refresh_token).await
    {
        tracing::warn!("previous UC authorization revocation unconfirmed");
        warning = Some(format!(
            "Your new sign-in was saved. Ask your administrator to check and revoke the previous Astra CLI authorization (issuer={}, subject={}, session={}). UC could not confirm its revocation.",
            revocation_identifier(&old.environment.issuer),
            revocation_identifier(&old.subject),
            revocation_identifier(&old.session_id),
        ));
    }
    Ok(PublishedLogin {
        session: committed.session,
        bootstrap,
        warning,
    })
}

#[derive(Deserialize)]
struct AstraBootstrap {
    issuer: String,
    subject: String,
    user_id: String,
    session_id: String,
}

async fn prepare_products(
    client: &reqwest::Client,
    environment: &Environment,
    token: &str,
    subject: &str,
) -> Result<(AstraBootstrap, MoiBootstrap), String> {
    // Establish the MOI account mapping before Astra reads the shared product
    // model policy with its server-owned runtime PAT. Workspace creation stays
    // asynchronous and is not a prerequisite for this account-level read.
    let moi = moi_bootstrap(client, environment, token).await?;
    if moi.issuer != environment.issuer || moi.subject != subject {
        return Err("product login identity mismatch".into());
    }
    let response = client
        .post(format!("{}/auth/uc/bootstrap", environment.astra_url))
        .timeout(std::time::Duration::from_secs(40))
        .bearer_auth(token)
        .send()
        .await
        .map_err(|_| "Astra login preparation unavailable")?;
    if !response.status().is_success() {
        return Err(product_error(response, "Astra").await);
    }
    let astra: AstraBootstrap = native::bounded_json(response).await?;
    if astra.issuer != environment.issuer
        || astra.subject != subject
        || astra.session_id != moi.session_id
    {
        return Err("product login identity mismatch".into());
    }
    Ok((astra, moi))
}

#[derive(Deserialize)]
pub(crate) struct MoiBootstrap {
    pub issuer: String,
    pub subject: String,
    pub session_id: String,
    principal_id: String,
    catalog_user_id: String,
    workspaces: Vec<Workspace>,
    workspace_initialization: WorkspaceInitialization,
}

#[derive(Deserialize)]
struct Workspace {
    id: String,
    name: String,
    status: String,
    access_status: String,
}

#[derive(Deserialize)]
struct WorkspaceInitialization {
    status: String,
    code: Option<String>,
    message: Option<String>,
}

pub(crate) async fn moi_bootstrap(
    client: &reqwest::Client,
    environment: &Environment,
    token: &str,
) -> Result<MoiBootstrap, String> {
    #[derive(Deserialize)]
    struct Envelope {
        code: String,
        data: MoiBootstrap,
    }
    let response = client
        .post(format!("{}/auth/cli/bootstrap", environment.moi_url))
        .bearer_auth(token)
        .send()
        .await
        .map_err(|_| "MOI login preparation unavailable")?;
    if !response.status().is_success() {
        return Err(product_error(response, "MOI").await);
    }
    let envelope: Envelope = native::bounded_json(response).await?;
    if envelope.code != "OK" {
        return Err("invalid MOI bootstrap response".into());
    }
    Ok(envelope.data)
}

async fn product_error(response: reqwest::Response, product: &str) -> String {
    let status = response.status();
    match native::bounded_json::<serde_json::Value>(response).await {
        Ok(value) => {
            let code = value
                .get("code")
                .or_else(|| value.get("error_code"))
                .and_then(|v| v.as_str())
                .unwrap_or("invalid_error_response");
            let message = value
                .get("msg")
                .or_else(|| value.get("detail"))
                .and_then(|v| v.as_str())
                .unwrap_or("Missing product error message");
            format!(
                "{product} ({status}, {}): {}",
                terminal_text(code),
                terminal_text(message)
            )
        }
        Err(_) => format!("{product} ({status}): invalid product error response"),
    }
}

fn terminal_text(value: &str) -> String {
    value
        .chars()
        .filter(|v| !v.is_control())
        .take(1024)
        .collect()
}

pub(crate) async fn choose_workspace(
    store: &NativeStore,
    session: &NativeSession,
    bootstrap: MoiBootstrap,
    selected: Option<&str>,
    interrupt: &mut LoginInterrupt,
) -> Result<(), String> {
    use std::io::IsTerminal;
    let choices: Vec<_> = bootstrap
        .workspaces
        .into_iter()
        .filter(|v| v.status == "ACTIVE" && v.access_status == "accepted")
        .collect();
    let initialization = bootstrap.workspace_initialization;
    let selected = if let Some(id) = selected {
        if !choices.iter().any(|v| v.id == id) {
            return Err("workspace is not an active membership of this MOI account".into());
        }
        Some(id.to_string())
    } else if choices.is_empty() {
        eprintln!(
            "Workspace initialization: {}. {} {}",
            terminal_text(&initialization.status),
            terminal_text(initialization.code.as_deref().unwrap_or("")),
            terminal_text(initialization.message.as_deref().unwrap_or(""))
        );
        eprintln!(
            "Authentication is complete; use `astra auth workspace` when a workspace is ready."
        );
        None
    } else if !std::io::stdin().is_terminal() {
        // Nobody declined the prompt, so this must not look like "Skip for now".
        eprintln!("Available MOI workspaces:");
        for choice in &choices {
            eprintln!(
                "  {} ({})",
                terminal_text(&choice.name),
                terminal_text(&choice.id)
            );
        }
        return Err(
            "choosing a workspace requires an interactive terminal; run `astra auth workspace <ID>`"
                .into(),
        );
    } else {
        let mut labels = vec!["Skip for now".to_string()];
        labels.extend(
            choices
                .iter()
                .map(|v| format!("{} ({})", terminal_text(&v.name), terminal_text(&v.id))),
        );
        match inquire::Select::new("Select a MOI workspace", labels.clone()).prompt() {
            Ok(label) => {
                let index = labels
                    .iter()
                    .position(|v| v == &label)
                    .ok_or("invalid workspace choice")?;
                (index > 0).then(|| choices[index - 1].id.clone())
            }
            Err(
                inquire::InquireError::OperationCanceled
                | inquire::InquireError::OperationInterrupted,
            ) => None,
            Err(_) => return Err("workspace selection prompt unavailable".into()),
        }
    };
    let Some(id) = selected else { return Ok(()) };
    let writer_store = store.clone();
    let expected = session.clone();
    let workspace = id.clone();
    eprintln!("Saving workspace selection; Ctrl+C can stop before the commit.");
    let result = controlled_write(interrupt, move |control| {
        writer_store.select_workspace_controlled(&expected, Some(&workspace), control)
    })
    .await;
    let committed = result.map_err(|_| {
        "Workspace selection could not be confirmed; sign-in remains active".to_string()
    })??;
    if !committed.directory_synced {
        eprintln!(
            "Workspace selection is visible, but its durability after a crash is unconfirmed."
        );
    }
    eprintln!("MOI workspace selected: {}", terminal_text(&id));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn same_issuer_session_login_does_not_revoke_the_new_grant() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
        let server = MockServer::start().await;
        Mock::given(path("/protocol/openid-connect/revoke"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let root = tempfile::tempdir().unwrap();
        let store = NativeStore::with_directory(root.path().join("auth"));
        let mut session = crate::cli::native_auth::test_session();
        let issuer = server.uri();
        session.environment.issuer = issuer.clone();
        session.environment.authorization_endpoint = format!("{issuer}/authorize");
        session.environment.token_endpoint = format!("{issuer}/protocol/openid-connect/token");
        session.environment.revocation_endpoint =
            format!("{issuer}/protocol/openid-connect/revoke");
        session.environment.jwks_uri = format!("{issuer}/protocol/openid-connect/certs");
        store.publish(session.clone()).unwrap();
        session.refresh_token = "replacement".into();
        let bootstrap=serde_json::from_value(serde_json::json!({
            "issuer":issuer,"subject":session.subject,"session_id":session.session_id,"principal_id":session.moi_principal_id,
            "catalog_user_id":session.catalog_user_id,"workspaces":[],"workspace_initialization":{"status":"pending"}
        })).unwrap();
        let mut interrupt = LoginInterrupt::new().unwrap();
        let client = native::http_client().unwrap();
        let env = session.environment.clone();
        let login = LoginAttempt::new(&store, &client, &env, "test");
        let published = publish_prepared_login(&login, session, bootstrap, true, &mut interrupt)
            .await
            .unwrap();
        assert_eq!(store.login_details(&published.session), (Some(true), None));
        assert_eq!(store.current().unwrap().refresh_token, "replacement");
        server.verify().await;
    }

    #[tokio::test]
    async fn committed_login_survives_slow_previous_revocation_after_browser_deadline() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
        let server = MockServer::start().await;
        let issuer = server.uri();
        let root = tempfile::tempdir().unwrap();
        let store = NativeStore::with_directory(root.path().join("auth"));
        let original = NativeSession {
            environment: Environment {
                issuer: issuer.clone(),
                astra_url: server.uri(),
                moi_url: format!("{issuer}/newmoi"),
                authorization_endpoint: format!("{issuer}/authorize"),
                token_endpoint: format!("{issuer}/protocol/openid-connect/token"),
                revocation_endpoint: format!("{issuer}/protocol/openid-connect/revoke"),
                jwks_uri: format!("{issuer}/protocol/openid-connect/certs"),
            },
            generation: String::new(),
            subject: "user".into(),
            session_id: "old-session".into(),
            astra_user_id: "astra-user".into(),
            moi_principal_id: "moi-user".into(),
            catalog_user_id: "catalog-user".into(),
            access_token: "old-access".into(),
            refresh_token: "old-refresh".into(),
            expires_at: native::unix_now().unwrap() + 3600,
            workspace_id: None,
            role_id: None,
            refresh_pending: false,
        };
        let (old, _) = store.publish(original.clone()).unwrap();
        Mock::given(path("/protocol/openid-connect/revoke"))
            .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(3)))
            .expect(1)
            .mount(&server)
            .await;
        let mut prepared = original;
        prepared.session_id = "new-session".into();
        prepared.access_token = "new-access".into();
        prepared.refresh_token = "new-refresh".into();
        let bootstrap = serde_json::from_value(serde_json::json!({
            "issuer":issuer, "subject":"user", "session_id":"new-session", "principal_id":"moi-user",
            "catalog_user_id":"catalog-user", "workspaces":[], "workspace_initialization":{"status":"pending"}
        })).unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(10);
        let mut interrupt = LoginInterrupt::new().unwrap();
        let client = native::http_client().unwrap();
        let env = prepared.environment.clone();
        let login = LoginAttempt::new(&store, &client, &env, "test");
        let published = publish_prepared_login(&login, prepared, bootstrap, true, &mut interrupt)
            .await
            .unwrap();
        assert!(tokio::time::Instant::now() > deadline);
        let warning = published.warning.expect("old session revocation timed out");
        assert!(warning.contains(&format!(
            "issuer={issuer}, subject=user, session=old-session"
        )));
        assert!(!warning.contains("new-session"));
        let published = published.session;
        assert_ne!(published.generation, old.generation);
        assert_eq!(store.current().unwrap().generation, published.generation);
        assert_eq!(
            store
                .credential("astra", Some(&published.generation))
                .await
                .unwrap()
                .access_token,
            "new-access"
        );
    }

    #[tokio::test]
    async fn native_bootstrap_prepares_moi_before_astra_without_waiting_for_workspace() {
        use serde_json::json;
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{header, method, path},
        };

        for failure in [
            None,
            Some("moi"),
            Some("identity"),
            Some("astra"),
            Some("session"),
        ] {
            let server = MockServer::start().await;
            let ready = Arc::new(AtomicBool::new(false));
            let environment = Environment {
                issuer: "https://uc.example.test/realms/moi".into(),
                astra_url: server.uri(),
                moi_url: format!("{}/newmoi", server.uri()),
                authorization_endpoint: String::new(),
                token_endpoint: String::new(),
                revocation_endpoint: String::new(),
                jwks_uri: String::new(),
            };
            let moi_ready = ready.clone();
            let issuer = environment.issuer.clone();
            Mock::given(method("POST")).and(path("/newmoi/auth/cli/bootstrap"))
                .and(header("Authorization", "Bearer synthetic-native-token"))
                .respond_with(move |_: &wiremock::Request| {
                    if failure == Some("moi") { return ResponseTemplate::new(503); }
                    moi_ready.store(true, Ordering::SeqCst);
                    ResponseTemplate::new(200).set_body_json(json!({"code":"OK", "data": {
                        "issuer": issuer, "subject": if failure == Some("identity") {"other"} else {"user"},
                        "session_id":"session", "principal_id":"principal", "catalog_user_id":"catalog-user",
                        "workspaces": [], "workspace_initialization": {"status":"pending"}
                    }}))
                }).expect(1).mount(&server).await;
            let issuer = environment.issuer.clone();
            Mock::given(method("POST")).and(path("/auth/uc/bootstrap"))
                .and(header("Authorization", "Bearer synthetic-native-token"))
                .respond_with(move |_: &wiremock::Request| {
                    assert!(ready.load(Ordering::SeqCst), "MOI account mapping must precede model policy lookup");
                    if failure == Some("astra") { return ResponseTemplate::new(503); }
                    ResponseTemplate::new(200).set_body_json(json!({"issuer":issuer, "subject":"user", "user_id":"astra-user",
                        "session_id": if failure == Some("session") {"different-session"} else {"session"}}))
                }).expect(if matches!(failure, Some("moi" | "identity")) {0} else {1}).mount(&server).await;
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let result =
                prepare_products(&client, &environment, "synthetic-native-token", "user").await;
            if failure.is_none() {
                let (_, moi) = result.unwrap();
                assert!(moi.workspaces.is_empty());
                assert_eq!(moi.workspace_initialization.status, "pending");
            } else {
                assert!(result.is_err(), "accepted {failure:?}");
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn explicit_profile_keeps_memoria_and_password_discovery() {
        let _credentials = crate::tests::isolate_credentials();
        crate::cli::cli_config::cli_utils::credential_store()
            .mutate(|file| {
                file.profiles.insert(
                    "personal".into(),
                    astra_credentials::Profile {
                        account_id: Some("synthetic-standalone-account".into()),
                        ..Default::default()
                    },
                );
            })
            .unwrap();
        use serde_json::json;
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
        for memoria in [None, Some("https://memoria.example.test")] {
            let server = MockServer::start().await;
            Mock::given(path("/auth/methods"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "password": true,
                    "memoria": memoria.map(|url| json!({"issuer": url, "authorization_url": url})),
                    // UC configuration cannot redirect or break legacy login.
                    "uc": {"issuer": "incomplete"}
                })))
                .expect(1)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let method = super::super::discover_login_method(&api, Some("personal"))
                .await
                .unwrap();
            match (method, memoria) {
                (super::super::LoginMethod::Memoria(actual), Some(expected)) => {
                    assert_eq!(actual, expected)
                }
                (super::super::LoginMethod::Password, None) => (),
                _ => panic!("explicit legacy profile selected the wrong provider"),
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn unprofiled_login_discovers_uc_and_preserves_legacy_servers() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _native_directory = crate::test_utils::ProcessEnvGuard::remove("MOI_AUTH_DIR");
        use serde_json::json;
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
        for (status, body, expected) in [
            (
                200,
                json!({"uc": {
                    "issuer": "https://uc.example.test/realms/moi", "client_id": "astra-cli",
                    "moi_api_url": "https://moi.example.test/newmoi",
                    "scope": "openid profile email astra:user aistudio:user", "resource": "astra-api"
                }}),
                Ok(true),
            ),
            (200, json!({"password": true}), Ok(false)),
            (404, json!({}), Ok(false)),
            (503, json!({}), Err(())),
            (200, json!({"uc": {"issuer": "incomplete"}}), Err(())),
        ] {
            let server = MockServer::start().await;
            Mock::given(path("/auth/methods"))
                .respond_with(ResponseTemplate::new(status).set_body_json(body))
                .expect(1)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            assert_eq!(
                super::super::discover_login_method(&api, None)
                    .await
                    .map(|v| matches!(v, super::super::LoginMethod::Uc(_)))
                    .map_err(|_| ()),
                expected
            );
        }
    }

    #[test]
    fn callback_rejects_mixed_duplicate_and_foreign_identity() {
        assert_eq!(
            callback_code("GET", "/callback?code=c&state=s", &[], "s", "issuer").unwrap(),
            Callback::Code("c".into())
        );
        assert_eq!(
            callback_code(
                "GET",
                "/callback?error=access_denied&state=s",
                &[],
                "s",
                "issuer"
            )
            .unwrap(),
            Callback::Denied
        );
        for target in [
            "/callback?code=c&state=other",
            "/callback?code=c&state=s&state=s",
            "/callback?code=c&state=s&iss=other",
            "/callback?code=c&state=s&code=d",
            "/callback?error=access_denied&state=other",
            "/callback?error=denied&code=c&state=s",
            "/callback?code=c&state=s#fragment",
            "/other?code=c&state=s",
            "/callback?code=c&state=s&token=secret",
        ] {
            assert!(
                callback_code("GET", target, &[], "s", "issuer").is_err(),
                "accepted {target}"
            );
        }
        assert!(callback_code("POST", "/callback?code=c&state=s", &[], "s", "issuer").is_err());
        assert!(callback_code("GET", "/callback?code=c&state=s", b"body", "s", "issuer").is_err());
    }

    #[test]
    fn terminal_projection_strips_escape_controls() {
        assert!(!terminal_text("name\u{1b}[2J\n").contains('\u{1b}'));
        assert_eq!(terminal_text(&"x".repeat(4096)).len(), 1024);
    }
}

async fn verify_id_token(
    client: &reqwest::Client,
    environment: &Environment,
    token: &str,
    nonce: &str,
) -> Result<LoginIdentity, String> {
    use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, jwk::JwkSet};
    let header = decode_header(token).map_err(|_| "invalid UC ID token header")?;
    if header.alg != Algorithm::RS256 {
        return Err("unsupported UC ID token algorithm".into());
    }
    let kid = header.kid.ok_or("missing UC signing key ID")?;
    let response = client
        .get(&environment.jwks_uri)
        .send()
        .await
        .map_err(|_| "UC signing keys unavailable")?;
    if !response.status().is_success() {
        return Err("UC signing key request failed".into());
    }
    let keys: JwkSet = native::bounded_json(response).await?;
    let key = DecodingKey::from_jwk(keys.find(&kid).ok_or("unknown UC signing key")?)
        .map_err(|_| "invalid UC signing key")?;
    #[derive(Clone, Deserialize)]
    struct Claims {
        sub: String,
        sid: Option<String>,
        nonce: String,
        iat: i64,
        azp: Option<String>,
        aud: serde_json::Value,
    }
    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_issuer(&[&environment.issuer]);
    validation.set_audience(&["astra-cli"]);
    validation.set_required_spec_claims(&["exp", "iss", "aud", "sub", "iat"]);
    validation.validate_nbf = true;
    validation.leeway = 10;
    let claims = decode::<Claims>(token, &key, &validation)
        .map_err(|_| "UC ID token verification failed")?
        .claims;
    let exact_audience = claims.aud == serde_json::json!("astra-cli")
        || claims.aud == serde_json::json!(["astra-cli"]);
    if claims.sub.is_empty()
        || claims.sub.len() > 128
        || claims.iat <= 0
        || claims.iat > native::unix_now()? + 10
        || !exact_audience
        || claims.azp.as_deref().is_some_and(|v| v != "astra-cli")
        || !super::constant_time_eq(claims.nonce.as_bytes(), nonce.as_bytes())
    {
        return Err("UC ID token identity/nonce mismatch".into());
    }
    Ok(LoginIdentity {
        subject: claims.sub,
        sid: claims.sid,
    })
}
