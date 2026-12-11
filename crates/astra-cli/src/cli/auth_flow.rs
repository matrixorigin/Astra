use crate::cli::cli_config::cli_utils::{
    CredentialStore, Profile, cli_profile_owner_scope, credential_store, load_credentials,
    map_thin_err, profile_name,
};
use crate::cli::session::session_cleanup::{SessionFinalizationError, SessionFinalizationOutcome};
use crate::cli::session::session_state::SessionState;
use serde::Deserialize;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod browser_code;
pub(crate) mod browser_launcher;
#[cfg(test)]
mod login_discovery_tests;
pub(crate) mod uc;

#[derive(Clone, Debug)]
pub(crate) enum LoginMethod {
    Uc(astra_services::auth::uc::UcDiscovery),
    Memoria(String),
    Password,
}

/// One discovery decision for both terminal and workbench entrypoints.
pub(crate) async fn discover_login_method(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> Result<LoginMethod, String> {
    let methods = match api.get_auth_methods().await {
        Ok(methods) => methods,
        Err(astra_thin_client::ThinClientError::Api { status, .. }) if status.as_u16() == 404 => {
            reject_native_login_downgrade(profile)?;
            return Ok(LoginMethod::Password);
        }
        Err(error) => return Err(map_thin_err(error)),
    };
    if profile.is_none()
        && let Some(uc) = methods.get("uc").filter(|value| !value.is_null())
    {
        crate::cli::native_auth::require_no_environment_bearer()?;
        return serde_json::from_value(uc.clone())
            .map(LoginMethod::Uc)
            .map_err(|_| "invalid UC login discovery".into());
    }
    reject_native_login_downgrade(profile)?;
    parse_legacy_login_method(methods)
}

fn reject_native_login_downgrade(profile: Option<&str>) -> Result<(), String> {
    // `astra login` deliberately has no in-memory bearer binding: it must
    // work after logout and expired/interrupted credentials. The persisted
    // environment selection still requires UC, just as the live TUI does.
    if profile.is_none()
        && (crate::cli::native_auth::active().is_some()
            || astra_credentials::native::NativeStore::new()?.configured()?)
    {
        return Err(
            "The selected MOI session requires UC login, but this server no longer advertises UC"
                .into(),
        );
    }
    Ok(())
}

pub(crate) enum LoginProgress {
    OpenBrowser(String),
    BrowserLaunchFailed(String),
    Completing,
}

pub(crate) type LoginObserver =
    std::sync::Arc<dyn Fn(LoginProgress) -> Result<(), String> + Send + Sync>;

pub(crate) fn terminal_login_observer() -> LoginObserver {
    std::sync::Arc::new(|progress| {
        match progress {
            LoginProgress::OpenBrowser(url) => eprintln!("Open this page to sign in:\n{url}"),
            LoginProgress::BrowserLaunchFailed(reason) => eprintln!("{reason}"),
            LoginProgress::Completing => {}
        }
        Ok(())
    })
}

pub(crate) async fn browser_login(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    method: LoginMethod,
    observer: LoginObserver,
    terminal_workspace_prompt: bool,
) -> Result<Option<String>, String> {
    browser_login_with_launcher(
        api,
        profile,
        method,
        observer,
        terminal_workspace_prompt,
        browser_launcher::launch_login_url,
    )
    .await
}

pub(crate) async fn browser_login_with_launcher(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    method: LoginMethod,
    observer: LoginObserver,
    terminal_workspace_prompt: bool,
    launch: impl AsyncFnOnce(String) -> Result<(), String>,
) -> Result<Option<String>, String> {
    match method {
        LoginMethod::Uc(discovery) => {
            crate::cli::native_auth::require_no_environment_bearer()?;
            uc::login_with_observer(api, discovery, observer, terminal_workspace_prompt, launch)
                .await
        }
        LoginMethod::Memoria(website) => {
            do_memoria_browser_login_impl(
                api,
                profile,
                &website,
                async |url| present_login_url(url, &observer, launch).await,
                || observer(LoginProgress::Completing),
            )
            .await?;
            Ok(None)
        }
        LoginMethod::Password => Err("Password authentication requires the account form".into()),
    }
}

async fn present_login_url(
    url: String,
    observer: &LoginObserver,
    launch: impl AsyncFnOnce(String) -> Result<(), String>,
) -> Result<(), String> {
    observer(LoginProgress::OpenBrowser(url.clone()))?;
    if let Err(reason) = launch(url).await {
        // Opening is advisory. The displayed manual URL and callback remain
        // valid even if automatic opening or warning delivery fails.
        let _ = observer(LoginProgress::BrowserLaunchFailed(format!(
            "Could not open a browser automatically: {reason}. Use the sign-in link shown above."
        )));
    }
    Ok(())
}

/// Session authentication failure that can be repaired by `/login`.
///
/// Excludes upstream model-provider credential failures. Those belong to the
/// provider config surface, not Astra session auth.
pub(crate) fn is_auth_error(error: &str) -> bool {
    if is_llm_provider_auth_error(error) {
        return false;
    }
    crate::cli::cli_config::cli_utils::is_astra_session_auth_error(error)
}

/// Detect upstream LLM provider authentication failures such as Bedrock or
/// Anthropic key problems. `/login` cannot repair these.
pub(crate) fn is_llm_provider_auth_error(error: &str) -> bool {
    let lower = error.to_lowercase();
    lower.contains("llm provider authentication failed") || lower.contains("[auth] llm provider")
}

pub(crate) fn clear_profile_auth(profile: Option<&str>) -> Result<(), String> {
    crate::cli::cli_config::cli_utils::replace_profile_auth(|| {
        credential_store()
            .mutate(|creds| {
                let name = profile_name(profile, creds);
                if let Some(entry) = creds.profiles.get_mut(&name) {
                    entry.access_token = None;
                    entry.refresh_token = None;
                    entry.auth_generation = None;
                    entry.refresh_pending = false;
                    entry.last_session_id = None;
                }
                name
            })
            .map_err(|e| e.to_string())
    })
    .map(|_| ())
}

#[derive(Deserialize)]
pub(crate) struct AuthTokenPayload {
    pub(crate) user_id: String,
    pub(crate) access_token: String,
    pub(crate) refresh_token: String,
}

pub(crate) fn parse_auth_tokens(body: &str) -> Result<AuthTokenPayload, String> {
    let tokens: AuthTokenPayload = serde_json::from_str(body).map_err(|e| e.to_string())?;
    if tokens.access_token.is_empty() {
        return Err("missing access_token".to_string());
    }
    if tokens.refresh_token.is_empty() {
        return Err("missing refresh_token".to_string());
    }
    if tokens.user_id.trim().is_empty() {
        return Err("missing user_id".to_string());
    }
    Ok(tokens)
}

pub(crate) fn save_profile_auth_tokens(
    profile: Option<&str>,
    username: &str,
    tokens: &AuthTokenPayload,
) -> Result<(), String> {
    let username = username.to_string();
    let access = tokens.access_token.clone();
    let refresh = tokens.refresh_token.clone();
    let name = crate::cli::cli_config::cli_utils::replace_profile_auth(|| {
        credential_store()
            .mutate(|creds| {
                let name = CredentialStore::resolve_profile_name(
                    profile,
                    creds.current_profile.as_deref(),
                );
                let existing = creds.profiles.get(&name).cloned().unwrap_or_default();
                let prev_session =
                    if existing.account_id.as_deref() == Some(tokens.user_id.as_str()) {
                        existing.last_session_id
                    } else {
                        None
                    };
                let updated = Profile {
                    username: Some(username.clone()),
                    account_id: Some(tokens.user_id.clone()),
                    access_token: Some(access.clone()),
                    refresh_token: Some(refresh.clone()),
                    auth_generation: Some(uuid::Uuid::new_v4().to_string()),
                    refresh_pending: false,
                    last_session_id: prev_session,
                    memoria_api_key: existing.memoria_api_key,
                };
                creds.current_profile = Some(name.clone());
                creds.profiles.insert(name.clone(), updated);
                name
            })
            .map_err(|e| e.to_string())
    })?;
    crate::cli::cli_config::cli_utils::install_cli_profile_identity(
        name,
        Some(tokens.user_id.clone()),
    )
}

pub(crate) fn save_refreshed_profile_tokens(
    profile: &str,
    expected: &Profile,
    tokens: &AuthTokenPayload,
    binding: &crate::cli::cli_config::cli_utils::LegacyAuthBinding,
    pair: &mut (Option<String>, Option<String>),
) -> Result<(), String> {
    if !binding.matches_profile(profile) {
        return Err("refresh login binding was replaced".into());
    }
    let user_id = tokens.user_id.clone();
    let access = tokens.access_token.clone();
    let refresh = tokens.refresh_token.clone();
    binding.commit_rotation(expected, pair, (Some(access.clone()), Some(refresh.clone())), || {
        let (saved, directory_synced) = credential_store().mutate_durable(|creds| {
            let name = profile;
            let entry = creds.profiles.get_mut(name)
                .ok_or_else(|| "refresh credential source was removed".to_string())?;
            match entry.account_id.as_deref() {
                Some(existing_account_id) if existing_account_id == user_id => {}
                Some(existing_account_id) => {
                    return Err(format!(
                    "refresh response account_id {user_id:?} does not match profile '{name}' account_id {existing_account_id:?}"
                ));
                }
                None => {
                    return Err(format!(
                        "profile '{name}' has no server-issued account_id; log in again instead of refreshing unbound credentials"
                    ));
                }
            }
            // Account labels alone cannot distinguish a replacement login from
            // the credential pair that authorized this refresh.
            if entry.account_id != expected.account_id
                || entry.access_token != expected.access_token
                || entry.refresh_token != expected.refresh_token
                || crate::cli::cli_config::cli_utils::legacy_auth_generation(entry)
                    != crate::cli::cli_config::cli_utils::legacy_auth_generation(expected)
                || !entry.refresh_pending
            {
                return Err("refresh credential source was replaced".to_string());
            }
            entry.access_token = Some(access.clone());
            entry.refresh_token = Some(refresh.clone());
            entry.auth_generation = Some(crate::cli::cli_config::cli_utils::legacy_auth_generation(expected));
            entry.refresh_pending = false;
            Ok(())
        })
        .map_err(|error| error.to_string())?;
        saved?;
        if !directory_synced {
            tracing::warn!("rotated credentials are visible but crash durability is unconfirmed");
        }
        Ok(())
    })
}

pub(crate) async fn do_login(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    username: &str,
    password: &str,
) -> Result<String, String> {
    let authentication = request_password_authentication(api, username, password, None).await?;
    save_profile_auth_tokens(profile, username, &authentication.tokens)?;
    Ok(authentication.execution_token)
}

pub(crate) async fn do_memoria_login_with_key(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    connection_key: &str,
) -> Result<String, String> {
    require_legacy_login()?;
    let tokens = request_memoria_tokens(api, connection_key).await?;
    let execution_token = execution_token_for_login(api, &tokens).await?;
    save_profile_auth_tokens(profile, "memoria", &tokens)?;
    credential_store()
        .mutate(|creds| {
            let name =
                CredentialStore::resolve_profile_name(profile, creds.current_profile.as_deref());
            if let Some(entry) = creds.profiles.get_mut(&name) {
                // The connection key belongs only on the Astra server. Older
                // CLI versions stored a Memoria key here, so clear it during
                // the migration login as well.
                entry.memoria_api_key = None;
            }
        })
        .map_err(|error| error.to_string())?;
    Ok(execution_token)
}

fn require_legacy_login() -> Result<(), String> {
    if crate::cli::native_auth::active().is_some() {
        return Err("Use browser sign-in for the current authenticated connection.".into());
    }
    Ok(())
}

/// Every legacy login must bind local identity to the bearer used by turns.
/// Validate an environment override before any credential/identity publication.
async fn execution_token_for_login(
    api: &astra_thin_client::ThinClient,
    tokens: &AuthTokenPayload,
) -> Result<String, String> {
    let Some(token) = crate::cli::session::session_runtime::active_env_access_token(
        chrono::Utc::now().timestamp(),
    ) else {
        return Ok(tokens.access_token.clone());
    };
    #[derive(Deserialize)]
    struct AuthMe {
        user_id: String,
    }
    // This is an explicit credential check, not a request under the old
    // generation's bearer provider. Bound headers and body together.
    let explicit_api = api.clone().without_bearer_provider();
    let me = tokio::time::timeout(
        Duration::from_secs(15),
        explicit_api.get_auth_me_text(&token),
    )
    .await
    .ok()
    .and_then(Result::ok)
    .and_then(|body| serde_json::from_str::<AuthMe>(&body).ok())
    .ok_or("Cannot verify ASTRA_ACCESS_TOKEN. Unset it and restart Astra before signing in.")?;
    if me.user_id != tokens.user_id {
        return Err("ASTRA_ACCESS_TOKEN selects a different account. Unset it and restart Astra before signing in.".into());
    }
    Ok(token)
}

async fn request_memoria_tokens(
    api: &astra_thin_client::ThinClient,
    connection_key: &str,
) -> Result<AuthTokenPayload, String> {
    // Bound the network exchange itself, before credential publication. Dropping
    // this wait never detaches a credential writer or replays a consumed key.
    let body = tokio::time::timeout(
        Duration::from_secs(15),
        api.post_auth_memoria_json(&serde_json::json!({ "connection_key": connection_key })),
    )
    .await
    .map_err(|_| "Sign-in response was not confirmed. Run astra login again; the connection key will not be replayed.".to_string())?
    .map_err(map_thin_err)?;
    parse_auth_tokens(&body)
}

#[derive(Deserialize)]
struct MemoriaConnectionCallback {
    state: String,
    memoria_connection_key: String,
}

#[cfg(test)]
async fn do_memoria_browser_login_with_opener(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    website_base: &str,
    open: impl FnOnce(&str),
) -> Result<String, String> {
    do_memoria_browser_login_impl(
        api,
        profile,
        website_base,
        async |url| {
            open(&url);
            Ok(())
        },
        || Ok(()),
    )
    .await
}

async fn do_memoria_browser_login_impl(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    website_base: &str,
    open: impl AsyncFnOnce(String) -> Result<(), String>,
    completing: impl Fn() -> Result<(), String>,
) -> Result<String, String> {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    let website = validate_login_website(website_base)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| format!("failed to start local login callback: {error}"))?;
    let port = listener
        .local_addr()
        .map_err(|error| format!("failed to inspect local login callback: {error}"))?
        .port();
    let mut state_bytes = [0_u8; 32];
    state_bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    state_bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let expected_state = URL_SAFE_NO_PAD.encode(state_bytes);
    let allowed_origin = website.origin().ascii_serialization();
    let verifier = browser_code::verifier();
    let connect_url = format!(
        "{}/connect/astra?port={port}&state={expected_state}&cli_version={}",
        website_base.trim_end_matches('/'),
        env!("CARGO_PKG_VERSION")
    );
    let connect_url = browser_code::append_capability(&connect_url, &verifier)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    open(connect_url).await?;
    let mut rejected = 0_u8;
    let mut requests = 0_u8;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err("browser login timed out; run `astra login` to try again".to_string());
        }
        let (mut stream, _) = tokio::time::timeout(remaining, listener.accept())
            .await
            .map_err(|_| "browser login timed out; run `astra login` to try again".to_string())?
            .map_err(|error| format!("local login callback failed: {error}"))?;
        // Bound even harmless-looking traffic (OPTIONS/favicon/unknown paths).
        // This is resource containment, not protection against a hostile local host.
        requests += 1;
        // Read the bounded request before replying, including at the request
        // limit: closing a socket with unread request bytes can reset the peer
        // and discard the error response on some platforms.
        let request = tokio::time::timeout_at(deadline, read_callback_request(&mut stream))
            .await
            .map_err(|_| "browser login timed out; run `astra login` to try again")?;
        if requests > 64 {
            write_callback_response(
                &mut stream,
                "429 Too Many Requests",
                None,
                "too many requests",
                deadline,
            )
            .await;
            return Err("too many browser login requests; run `astra login` again".into());
        }
        let request = match request {
            Ok(request) => request,
            Err(error) => {
                rejected = rejected.saturating_add(1);
                if error.is_navigation {
                    browser_code::write_result(&mut stream, false, deadline).await;
                } else {
                    write_callback_response(
                        &mut stream,
                        "400 Bad Request",
                        None,
                        "invalid request",
                        deadline,
                    )
                    .await;
                }
                if rejected >= 3 {
                    return Err("too many invalid browser login callbacks".to_string());
                }
                continue;
            }
        };
        if request.method == "GET" {
            let path = request.path.split('?').next().unwrap_or_default();
            if path != "/callback" {
                let (status, body) = if path == "/favicon.ico" {
                    ("204 No Content", "")
                } else {
                    ("404 Not Found", "not found")
                };
                write_callback_response(&mut stream, status, None, body, deadline).await;
                continue;
            }
            let code = match browser_code::callback_code(&request.path, &expected_state) {
                Ok(code) if request.body.is_empty() => code,
                _ => {
                    rejected = rejected.saturating_add(1);
                    browser_code::write_result(&mut stream, false, deadline).await;
                    if rejected >= 3 {
                        return Err("too many invalid browser login callbacks".into());
                    }
                    continue;
                }
            };
            completing()?;
            let result = tokio::time::timeout_at(deadline, async {
                let key =
                    browser_code::redeem(website_base, &code, &verifier, port, &expected_state)
                        .await?;
                do_memoria_login_with_key(api, profile, &key).await
            })
            .await
            .map_err(|_| "Browser login timed out; run astra login again".to_string())?;
            browser_code::write_result(&mut stream, result.is_ok(), deadline).await;
            return result;
        }
        if request.method == "OPTIONS" {
            let origin = (request.origin.as_deref() == Some(allowed_origin.as_str()))
                .then_some(allowed_origin.as_str());
            write_callback_response(&mut stream, "204 No Content", origin, "", deadline).await;
            continue;
        }
        if request.method != "POST"
            || request.path != "/callback"
            || request.origin.as_deref() != Some(allowed_origin.as_str())
            || request.content_type.as_deref() != Some("application/json")
        {
            rejected = rejected.saturating_add(1);
            write_callback_response(
                &mut stream,
                "403 Forbidden",
                None,
                "callback rejected",
                deadline,
            )
            .await;
            if rejected >= 3 {
                return Err("too many invalid browser login callbacks".to_string());
            }
            continue;
        }
        let callback: MemoriaConnectionCallback = match serde_json::from_slice(&request.body) {
            Ok(callback) => callback,
            Err(_) => {
                rejected = rejected.saturating_add(1);
                write_callback_response(
                    &mut stream,
                    "400 Bad Request",
                    Some(&allowed_origin),
                    "invalid callback",
                    deadline,
                )
                .await;
                if rejected >= 3 {
                    return Err("too many invalid browser login callbacks".to_string());
                }
                continue;
            }
        };
        if !constant_time_eq(callback.state.as_bytes(), expected_state.as_bytes())
            || callback.memoria_connection_key.is_empty()
            || callback.memoria_connection_key.len() > 4096
        {
            rejected = rejected.saturating_add(1);
            write_callback_response(
                &mut stream,
                "403 Forbidden",
                Some(&allowed_origin),
                "callback rejected",
                deadline,
            )
            .await;
            if rejected >= 3 {
                return Err("too many invalid browser login callbacks".to_string());
            }
            continue;
        }
        completing()?;
        match tokio::time::timeout_at(
            deadline,
            do_memoria_login_with_key(api, profile, &callback.memoria_connection_key),
        )
        .await
        .map_err(|_| "Browser login timed out; run astra login again".to_string())?
        {
            Ok(token) => {
                write_callback_response(
                    &mut stream,
                    "200 OK",
                    Some(&allowed_origin),
                    r#"{"status":"connected"}"#,
                    deadline,
                )
                .await;
                return Ok(token);
            }
            Err(error) => {
                write_callback_response(
                    &mut stream,
                    "502 Bad Gateway",
                    Some(&allowed_origin),
                    "Astra could not verify the connection key.",
                    deadline,
                )
                .await;
                return Err(error);
            }
        }
    }
}

#[derive(Debug)]
struct CallbackRequest {
    method: String,
    path: String,
    origin: Option<String>,
    content_type: Option<String>,
    body: Vec<u8>,
}

#[derive(Debug)]
struct CallbackReadError {
    // Presentation hint only, never used to accept or authorize a callback.
    is_navigation: bool,
}

async fn read_callback_request(
    stream: &mut tokio::net::TcpStream,
) -> Result<CallbackRequest, CallbackReadError> {
    let mut is_navigation = false;
    tokio::time::timeout(
        Duration::from_secs(5),
        read_callback_request_inner(stream, &mut is_navigation),
    )
    .await
    .unwrap_or_else(|_| Err("callback read timed out".into()))
    .map_err(|_| CallbackReadError { is_navigation })
}

async fn read_callback_request_inner(
    stream: &mut tokio::net::TcpStream,
    is_navigation: &mut bool,
) -> Result<CallbackRequest, String> {
    let mut data = Vec::with_capacity(2048);
    let mut chunk = [0_u8; 1024];
    loop {
        let read = stream.read(&mut chunk).await.map_err(|e| e.to_string())?;
        if read == 0 {
            return Err("callback request is incomplete".into());
        }
        data.extend_from_slice(&chunk[..read]);
        *is_navigation = data.starts_with(b"GET /callback?") || data.starts_with(b"GET /callback ");
        if data.len() > 8192 {
            return Err("callback request is too large".into());
        }
        let Some(end) = data
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .map(|i| i + 4)
        else {
            continue;
        };
        let (mut request, length) = parse_callback_headers(&data[..end])?;
        if data.len() < end + length {
            continue;
        }
        if data.len() != end + length {
            return Err("callback has trailing data".into());
        }
        request.body = data[end..].to_vec();
        return Ok(request);
    }
}

fn parse_callback_headers(data: &[u8]) -> Result<(CallbackRequest, usize), String> {
    let text = std::str::from_utf8(data).map_err(|_| "invalid callback headers")?;
    let mut lines = text.split("\r\n");
    let line = lines.next().ok_or("missing callback request line")?;
    let parts: Vec<_> = line.split_whitespace().collect();
    if parts.len() != 3 || !matches!(parts[2], "HTTP/1.1" | "HTTP/1.0") {
        return Err("invalid callback request line".into());
    }
    let mut origin = None;
    let mut content_type = None;
    let mut length = None;
    for line in lines.filter(|line| !line.is_empty()) {
        let (name, value) = line.split_once(':').ok_or("invalid callback header")?;
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "origin" => {
                if origin.replace(value.to_string()).is_some() {
                    return Err("duplicate callback origin".into());
                }
            }
            "content-type" => {
                if content_type
                    .replace(
                        value
                            .split(';')
                            .next()
                            .unwrap_or("")
                            .trim()
                            .to_ascii_lowercase(),
                    )
                    .is_some()
                {
                    return Err("duplicate callback content type".into());
                }
            }
            "content-length" => {
                let value = value
                    .parse::<usize>()
                    .map_err(|_| "invalid callback content length")?;
                if value > 4096 || length.replace(value).is_some() {
                    return Err("invalid or duplicate callback content length".into());
                }
            }
            "transfer-encoding" => return Err("callback transfer encoding is unsupported".into()),
            _ => {}
        }
    }
    if parts[0] == "POST" && length.is_none() {
        return Err("callback content length is required".into());
    }
    Ok((
        CallbackRequest {
            method: parts[0].into(),
            path: parts[1].into(),
            origin,
            content_type,
            body: vec![],
        },
        length.unwrap_or(0),
    ))
}

async fn write_callback_response(
    stream: &mut tokio::net::TcpStream,
    status: &str,
    origin: Option<&str>,
    body: &str,
    deadline: tokio::time::Instant,
) {
    let cors = origin
        .map(|origin| {
            format!(
                "Access-Control-Allow-Origin: {origin}\r\nAccess-Control-Allow-Methods: POST, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type\r\nAccess-Control-Allow-Private-Network: true\r\nVary: Origin\r\n"
            )
        })
        .unwrap_or_default();
    let body = if body.is_empty() {
        String::new()
    } else {
        serde_json::from_str::<serde_json::Value>(body)
            .unwrap_or_else(|_| serde_json::json!({"error": body}))
            .to_string()
    };
    let response = format!(
        "HTTP/1.1 {status}\r\n{cors}Content-Type: application/json; charset=utf-8\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nX-Content-Type-Options: nosniff\r\nContent-Security-Policy: default-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    if write_callback_bytes(stream, response.as_bytes(), deadline)
        .await
        .is_err()
    {
        tracing::warn!("could not deliver browser login callback response");
    }
}

async fn write_callback_bytes<W: tokio::io::AsyncWrite + Unpin>(
    stream: &mut W,
    response: &[u8],
    deadline: tokio::time::Instant,
) -> std::io::Result<()> {
    let write_deadline = deadline.min(tokio::time::Instant::now() + Duration::from_secs(2));
    tokio::time::timeout_at(write_deadline, async {
        stream.write_all(response).await?;
        stream.shutdown().await
    })
    .await
    .unwrap_or_else(|_| {
        Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "callback write timed out",
        ))
    })
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0_u8, |diff, (left, right)| diff | (left ^ right))
        == 0
}

fn parse_legacy_login_method(methods: serde_json::Value) -> Result<LoginMethod, String> {
    #[derive(Deserialize)]
    struct Methods {
        password: bool,
        memoria: Option<BrowserProvider>,
    }
    #[derive(Deserialize)]
    struct BrowserProvider {
        issuer: String,
        authorization_url: String,
    }
    let methods: Methods =
        serde_json::from_value(methods).map_err(|_| "Invalid Server login configuration")?;
    if let Some(provider) = methods.memoria {
        if provider.issuer.trim().is_empty() {
            return Err("Server login issuer is missing".into());
        }
        validate_login_website(&provider.authorization_url)?;
        return Ok(LoginMethod::Memoria(provider.authorization_url));
    }
    if methods.password {
        Ok(LoginMethod::Password)
    } else {
        Err("Server has no available login method".into())
    }
}

fn login_website_host_is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

fn validate_login_website(value: &str) -> Result<url::Url, String> {
    let url = url::Url::parse(value).map_err(|_| "Invalid Server login URL")?;
    let loopback = url.host_str().is_some_and(login_website_host_is_loopback);
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (url.scheme() == "http" && !loopback)
    {
        return Err("Server login URL requires HTTPS (HTTP is allowed only on loopback)".into());
    }
    Ok(url)
}

async fn request_login_tokens(
    api: &astra_thin_client::ThinClient,
    username: &str,
    password: &str,
) -> Result<AuthTokenPayload, String> {
    let body = api
        .post_auth_login_json(&serde_json::json!({ "username": username, "password": password }))
        .await
        .map_err(map_thin_err)?;
    parse_auth_tokens(&body)
}

pub(crate) async fn do_register(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    username: &str,
    email: &str,
    password: &str,
) -> Result<String, String> {
    let authentication =
        request_password_authentication(api, username, password, Some(email)).await?;
    save_profile_auth_tokens(profile, username, &authentication.tokens)?;
    Ok(authentication.execution_token)
}

const REGISTRATION_OUTCOME_UNKNOWN: &str = "Registration outcome is unknown: the account may have been created. Try /login with the chosen credentials before registering again.";

async fn request_register_tokens(
    api: &astra_thin_client::ThinClient,
    username: &str,
    email: &str,
    password: &str,
) -> Result<AuthTokenPayload, String> {
    let body = api
        .post_auth_register_json(&serde_json::json!({
            "username": username,
            "email": email,
            "password": password,
        }))
        .await
        .map_err(|error| {
            use astra_thin_client::ThinClientError;
            match &error {
                ThinClientError::Http(cause) if !cause.is_connect() && !cause.is_builder() => {
                    REGISTRATION_OUTCOME_UNKNOWN.to_string()
                }
                ThinClientError::Api { status, .. }
                    if !status.is_client_error()
                        || *status == reqwest::StatusCode::REQUEST_TIMEOUT =>
                {
                    REGISTRATION_OUTCOME_UNKNOWN.to_string()
                }
                _ => format!("Register failed: {}", map_thin_err(error)),
            }
        })?;
    parse_auth_tokens(&body).map_err(|_| REGISTRATION_OUTCOME_UNKNOWN.to_string())
}

const AUTH_RUNTIME_SHUTDOWN_WAIT: Duration = Duration::from_secs(2);
const AUTH_RUNTIME_REPLACED_REASON: &str = "authentication runtime was replaced";

pub(crate) fn ensure_authentication_can_rebind(state: &SessionState) -> Result<(), String> {
    if !state
        .active_work_registry
        .active_work_observations()
        .is_empty()
    {
        return Err("Local agent work is still active or awaiting settlement. Wait for it to finish or stop it before changing authentication.".into());
    }
    if state.background_tasks.running_count() > 0 {
        return Err("Local shell tasks are still running. Wait for them to finish or stop them before switching accounts.".into());
    }
    if state.session_id.is_none() && state.background_tasks.has_unsettled_shell_tasks() {
        return Err("A local shell task has unconfirmed execution or cleanup and no session to retain it. Record its details and restart the CLI before switching accounts; those facts will remain unresolved.".into());
    }
    Ok(())
}

pub(crate) struct SessionAuthRetirement {
    runtime: Option<std::sync::Arc<astra_runtime::orchestration::DynamicAgentSpawner>>,
    finalization: Option<crate::cli::session::session_cleanup::SessionFinalization>,
}

impl SessionAuthRetirement {
    pub(crate) async fn retire_runtime(&mut self) {
        if let Some(spawner) = self.runtime.take() {
            spawner
                .shutdown_and_wait_with_reason(
                    AUTH_RUNTIME_SHUTDOWN_WAIT,
                    AUTH_RUNTIME_REPLACED_REASON,
                )
                .await;
        }
    }

    pub(crate) async fn run(
        mut self,
    ) -> Result<Option<SessionFinalizationOutcome>, SessionFinalizationError> {
        let result = match self.finalization.take() {
            Some(finalization) => finalization.run(Duration::from_secs(5)).await.map(Some),
            None => Ok(None),
        };
        if !matches!(result, Err(SessionFinalizationError::BeforeEnd(_))) {
            self.retire_runtime().await;
        }
        result
    }

    pub(crate) async fn settle_browser_login(
        self,
        previous: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
        uc: bool,
        api: &astra_thin_client::ThinClient,
        login: Result<Option<String>, String>,
    ) -> Result<BrowserIdentity, String> {
        // Callback delivery can fail after credentials were committed. Always
        // settle the published identity before deciding which result to show.
        let identity = self.finish_browser(&previous.owner_scope, uc, api).await;
        let warning = match login {
            Ok(warning) => warning,
            Err(error) if previous.is_current() => return Err(error),
            Err(_) => {
                tracing::warn!(
                    reason = "published_login_completion_unconfirmed",
                    "browser login reported an error after identity publication"
                );
                Some("Sign-in was saved, but browser completion was not confirmed. Retry /login if the new connection is unavailable.".into())
            }
        };
        let mut identity = identity?;
        if let Some(warning) = warning {
            let notice = identity.retirement_notice.get_or_insert_with(String::new);
            if !notice.is_empty() {
                notice.push(' ');
            }
            notice.push_str(&warning);
        }
        Ok(identity)
    }

    /// Browser publication is the first point at which a changed owner is known.
    /// Merely opening or cancelling the browser must not end the live Session.
    pub(crate) async fn finish_browser(
        self,
        previous_owner: &astra_services::OwnerScope,
        uc: bool,
        api: &astra_thin_client::ThinClient,
    ) -> Result<BrowserIdentity, String> {
        let (owner, user_id) = if uc {
            crate::cli::native_auth::published_owner_identity().await?
        } else {
            (
                astra_services::local_owner_scope(),
                crate::cli::cli_config::cli_utils::cli_account_id()
                    .ok_or("Login completed without an authenticated account")?,
            )
        };
        let owner_changed = &owner != previous_owner;
        if uc && owner_changed {
            crate::cli::native_auth::bind_after_login(api)?;
        }
        let retirement_notice = if owner_changed && let Some(finalization) = self.finalization {
            session_retirement_notice(finalization.run(Duration::from_secs(5)).await)
        } else {
            None
        };
        Ok(BrowserIdentity {
            owner_changed,
            user_id,
            retirement_notice,
        })
    }
}

fn session_retirement_notice(
    result: Result<SessionFinalizationOutcome, SessionFinalizationError>,
) -> Option<String> {
    if result.is_ok_and(|outcome| outcome.memory_maintenance.is_ok()) {
        return None;
    }
    tracing::warn!(
        reason = "old_session_finalization_unconfirmed",
        "previous session finalization was not confirmed after sign-in"
    );
    Some("Signed in, but the previous session could not finish finalization. Sign in to the previous account and resume its saved history to retry finalization.".into())
}

pub(crate) struct BrowserIdentity {
    pub(crate) owner_changed: bool,
    pub(crate) user_id: String,
    pub(crate) retirement_notice: Option<String>,
}

#[derive(Debug)]
struct PreparedAuthTransition {
    owner_changed: bool,
    runtime_needs_initialization: bool,
    runtime_config: Option<(astra_config::RuntimeConfig, String)>,
}

pub(crate) const DRAFTS_BLOCK_AUTH_CHANGE: &str = "Wait for pending messages, or review and copy or discard the open draft (Alt+U opens returned messages).";

fn prepare_session_auth_transition(
    profile: Option<&str>,
    account_id: &str,
    state: &mut SessionState,
    allow_owner_change: bool,
) -> Result<(PreparedAuthTransition, SessionAuthRetirement), String> {
    let credentials = load_credentials();
    let profile_name = profile_name(profile, &credentials);
    let target_owner = cli_profile_owner_scope(&profile_name, Some(account_id))?;
    let owner_changed = target_owner != astra_services::local_owner_scope();
    if owner_changed && !allow_owner_change {
        return Err(DRAFTS_BLOCK_AUTH_CHANGE.into());
    }
    let runtime_needs_initialization = state.agent_spawner.is_none();

    let runtime_config = if owner_changed {
        ensure_authentication_can_rebind(state)?;
        let prepared =
            crate::cli::session::session_startup::prepare_session_runtime_config(state, None)?;
        // The old session must reach its durable boundary while the old owner
        // scope and credentials are still installed. Only then may local
        // ownerless APIs be rebound to the authenticated account.
        Some(prepared)
    } else {
        None
    };
    let retirement = SessionAuthRetirement {
        // Keep the original runtime usable if the old journal cannot be opened.
        runtime: if owner_changed {
            state.agent_spawner.clone()
        } else {
            None
        },
        finalization: owner_changed.then(|| {
            crate::cli::session::session_cleanup::SessionFinalization::capture_for_password_switch(
                state,
            )
        }),
    };
    Ok((
        PreparedAuthTransition {
            owner_changed,
            runtime_needs_initialization: owner_changed || runtime_needs_initialization,
            runtime_config,
        },
        retirement,
    ))
}

fn reset_session_for_login(state: &mut SessionState) {
    let initial_name = (state.ingestion_user_id.is_none()
        && state.session_id.is_none()
        && state.turn == 0
        && state.session_name == state.cli_context.session_name)
        .then(|| state.session_name.take())
        .flatten();
    state.reset_for_new_session();
    state.clear_session_id();
    state.session_name = initial_name;
}

fn commit_session_auth_transition(
    prepared: PreparedAuthTransition,
    account_id: &str,
    state: &mut SessionState,
) -> bool {
    if let Some((config, version)) = prepared.runtime_config {
        // Publish the new local conversation only after credentials changed.
        // Discard the old Offering and reload interactive preferences for the new owner.
        state.model = state.model.as_deref().map(|name| name.to_string().into());
        state.agent_spawner = None;
        reset_session_for_login(state);
        state.reset_account_model_preference();
        state.ingestion_user_id = Some(account_id.to_owned());
        crate::cli::session::session_startup::apply_session_runtime_config(state, config, version);
    }
    prepared.runtime_needs_initialization
}

/// End the old owner's runtime before browser login can publish new credentials.
/// Cancellation retains the active attachment, model and conversation context.
pub(crate) fn prepare_browser_session_retirement(
    state: &mut SessionState,
) -> Result<SessionAuthRetirement, String> {
    ensure_authentication_can_rebind(state)?;
    let retirement = SessionAuthRetirement {
        runtime: state.agent_spawner.take(),
        finalization: state
            .session_id
            .is_some()
            .then(|| crate::cli::session::session_cleanup::SessionFinalization::capture(state)),
    };
    state.session_memory_port = None;
    Ok(retirement)
}

#[cfg(test)]
pub(crate) async fn begin_browser_session_login(state: &mut SessionState) -> Result<(), String> {
    prepare_browser_session_retirement(state)?
        .retire_runtime()
        .await;
    Ok(())
}

pub(crate) struct PreparedBrowserLogin {
    api: astra_thin_client::ThinClient,
    token: String,
    services: IdentityServices,
    registration: Result<(), String>,
}

pub(crate) struct BrowserLoginCompletion {
    pub(crate) api: astra_thin_client::ThinClient,
    pub(crate) token: String,
    pub(crate) modules: crate::cli::session::session_runtime::PipelineModules,
    pub(crate) registration: Result<(), String>,
}

pub(crate) async fn prepare_browser_session_login(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    uc: bool,
) -> Result<PreparedBrowserLogin, String> {
    let api = if uc {
        crate::cli::native_auth::bind_after_login(api)?
    } else {
        api.clone().without_bearer_provider()
    };
    let token = crate::cli::session::session_runtime::fresh_access_token(&api, profile)
        .await
        .ok_or("Login completed but no usable session credential is available")?;
    let user_id = crate::cli::cli_config::cli_utils::cli_account_id()
        .ok_or("Login completed but no authenticated account identity is available")?;
    let registration = crate::cli::edge_lifecycle::register_after_login(&api, &token).await;
    let services = build_identity_services(&api, profile, &user_id).await;
    Ok(PreparedBrowserLogin {
        api,
        token,
        services,
        registration,
    })
}

pub(crate) fn commit_browser_session_login(
    prepared: PreparedBrowserLogin,
    state: &mut SessionState,
) -> BrowserLoginCompletion {
    let modules = prepared.services.apply(state);
    let registration = finish_authenticated_session_login(true, prepared.registration, state);
    BrowserLoginCompletion {
        api: prepared.api,
        token: prepared.token,
        modules,
        registration,
    }
}

/// Credentials have committed. Replace credential-owned services in every case,
/// but retire the conversation only when its account or environment changed.
pub(crate) fn commit_browser_session_identity(
    state: &mut SessionState,
    owner_changed: bool,
    user_id: &str,
) -> Result<(), String> {
    if owner_changed {
        reset_session_for_login(state);
        state.model = None;
        state.reset_account_model_preference();
    }
    state.ingestion_user_id = Some(user_id.to_owned());
    invalidate_identity_services(state);
    if !owner_changed {
        return Ok(());
    }
    let (config, version) =
        crate::cli::session::session_startup::prepare_session_runtime_config(state, None)?;
    crate::cli::session::session_startup::apply_session_runtime_config(state, config, version);
    Ok(())
}

#[cfg(test)]
async fn finish_browser_session_login(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    uc: bool,
    state: &mut SessionState,
    edge_heartbeat: &mut Option<tokio::task::JoinHandle<()>>,
) -> Result<
    (
        astra_thin_client::ThinClient,
        String,
        crate::cli::session::session_runtime::PipelineModules,
    ),
    String,
> {
    crate::cli::edge_lifecycle::stop_heartbeat(edge_heartbeat).await;
    commit_browser_session_identity(
        state,
        true,
        &crate::cli::cli_config::cli_utils::cli_user_id(),
    )?;
    let prepared = prepare_browser_session_login(api, profile, uc).await?;
    let BrowserLoginCompletion {
        api,
        token,
        modules,
        registration,
    } = commit_browser_session_login(prepared, state);
    registration?;
    crate::cli::edge_lifecycle::complete_login_rebind(&api, &token, profile, edge_heartbeat).await;
    Ok((api, token, modules))
}

/// Publishing credentials retires identity-owned caches even if completing
/// local execution later fails. No subsequent lazy runtime may inherit them.
pub(crate) fn invalidate_identity_services(state: &mut SessionState) {
    state.session_memory_port = None;
    state.unified_skill_registry =
        std::sync::Arc::new(astra_runtime::skills::UnifiedSkillRegistry::new());
    state.mcp_manager = std::sync::Arc::new(tokio::sync::RwLock::new(
        crate::mcp_client::McpClientManager::new(),
    ));
}

pub(crate) struct IdentityServices {
    modules: crate::cli::session::session_runtime::PipelineModules,
    memory: Option<std::sync::Arc<dyn astra_runtime::turn::cloud::memoria_compact::MemoriaPort>>,
}

impl IdentityServices {
    pub(crate) fn apply(
        self,
        state: &mut SessionState,
    ) -> crate::cli::session::session_runtime::PipelineModules {
        state.unified_skill_registry = self.modules.unified_skill_registry.clone();
        state.mcp_manager = self.modules.mcp_manager.clone();
        state.session_memory_port = self.memory;
        self.modules
    }
}

/// Reuse startup composition for every sign-in method. Build without borrowing
/// the workbench so authenticated HTTP I/O remains on its supervised task.
pub(crate) async fn build_identity_services(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    authenticated_user_id: &str,
) -> IdentityServices {
    let modules = crate::cli::session::session_runtime::create_tui_pipeline_modules(
        api,
        profile,
        crate::cli::session::session_runtime::resolved_session_project_root().as_deref(),
    )
    .await;
    let memory = Some(
        crate::cli::session::session_startup::session_memory_port_for_authenticated_user(
            api,
            profile,
            authenticated_user_id,
        )
        .await,
    );
    IdentityServices { modules, memory }
}

pub(crate) struct PasswordAuthentication {
    tokens: AuthTokenPayload,
    execution_token: String,
}

pub(crate) struct PreparedPasswordLogin {
    pub(crate) user_id: String,
    pub(crate) token: String,
    pub(crate) owner_changed: bool,
    pub(crate) retirement_notice: Option<String>,
    initialize_runtime: bool,
}

pub(crate) struct PreparedPasswordPublication {
    authentication: PasswordAuthentication,
    transition: PreparedAuthTransition,
    retirement: Result<Option<SessionFinalizationOutcome>, SessionFinalizationError>,
}

/// Network-only authentication phase, owned by the TUI's existing login task.
/// Do not publish credentials until the active environment identity is checked.
pub(crate) async fn request_password_authentication(
    api: &astra_thin_client::ThinClient,
    username: &str,
    password: &str,
    email: Option<&str>,
) -> Result<PasswordAuthentication, String> {
    tokio::time::timeout(Duration::from_secs(15), async {
        require_legacy_login()?;
        if email.is_some() && crate::cli::session::session_runtime::active_env_access_token(chrono::Utc::now().timestamp()).is_some() {
            return Err("Unset ASTRA_ACCESS_TOKEN and restart Astra before creating a new account. Use /login to sign in to an existing account.".into());
        }
        let tokens = if let Some(email) = email {
            request_register_tokens(api, username, email, password).await?
        } else {
            request_login_tokens(api, username, password).await.map_err(|error| format!("Login failed: {error}"))?
        };
        let execution_token = execution_token_for_login(api, &tokens).await?;
        Ok(PasswordAuthentication { tokens, execution_token })
    }).await.map_err(|_| if email.is_some() {
        REGISTRATION_OUTCOME_UNKNOWN.to_string()
    } else { "Login failed: authentication timed out; retry sign-in.".to_string() })?
}

pub(crate) async fn prepare_password_session_login(
    profile: Option<&str>,
    username: &str,
    authentication: PasswordAuthentication,
    state: &mut SessionState,
    allow_owner_change: bool,
) -> Result<PreparedPasswordLogin, String> {
    let publication =
        prepare_password_session_login_task(profile, authentication, state, allow_owner_change)?
            .await?;
    publish_password_session_login(profile, username, publication, state)
}

pub(crate) fn prepare_password_session_login_task(
    profile: Option<&str>,
    authentication: PasswordAuthentication,
    state: &mut SessionState,
    allow_owner_change: bool,
) -> Result<
    impl std::future::Future<Output = Result<PreparedPasswordPublication, String>>
    + Send
    + 'static
    + use<>,
    String,
> {
    let (transition, retirement) = prepare_session_auth_transition(
        profile,
        &authentication.tokens.user_id,
        state,
        allow_owner_change,
    )?;
    Ok(async move {
        let retirement = retirement.run().await;
        Ok(PreparedPasswordPublication {
            authentication,
            transition,
            retirement,
        })
    })
}

pub(crate) fn publish_password_session_login(
    profile: Option<&str>,
    username: &str,
    publication: PreparedPasswordPublication,
    state: &mut SessionState,
) -> Result<PreparedPasswordLogin, String> {
    let PreparedPasswordPublication {
        authentication,
        transition,
        retirement,
    } = publication;
    tracing::debug!(
        owner_changed = transition.owner_changed,
        runtime_needs_initialization = transition.runtime_needs_initialization,
        "prepared authenticated session transition"
    );
    let retirement = match retirement {
        Ok(outcome) => outcome,
        Err(SessionFinalizationError::BeforeEnd(error)) => {
            return Err(format!(
                "Previous session could not be finalized: {error}. Your current session is still open. Correct the journal problem and retry sign-in."
            ));
        }
        Err(SessionFinalizationError::EndUnconfirmed(error)) => {
            recover_retired_password_attachment(transition, state);
            return Err(format!(
                "Previous session finalization was not confirmed: {error}. Resume the previous session to inspect its saved history and retry finalization."
            ));
        }
    };
    if let Err(error) = save_profile_auth_tokens(profile, username, &authentication.tokens) {
        let retired = transition.owner_changed;
        recover_retired_password_attachment(transition, state);
        return Err(if retired {
            format!(
                "{error}. The previous session was retired; its local data was retained. Resume it to continue, or retry /login."
            )
        } else {
            error
        });
    }
    let retirement_notice = retirement.and_then(|outcome| session_retirement_notice(Ok(outcome)));
    invalidate_identity_services(state);
    let owner_changed = transition.owner_changed;
    let initialize_runtime =
        commit_session_auth_transition(transition, &authentication.tokens.user_id, state);
    Ok(PreparedPasswordLogin {
        user_id: authentication.tokens.user_id,
        token: authentication.execution_token,
        owner_changed,
        retirement_notice,
        initialize_runtime,
    })
}

/// Preparation may already have committed session_end. Failed publication
/// retains the old credential owner but must not keep that ended attachment live.
fn recover_retired_password_attachment(
    transition: PreparedAuthTransition,
    state: &mut SessionState,
) {
    if transition.owner_changed {
        let owner = crate::cli::cli_config::cli_utils::cli_user_id();
        commit_session_auth_transition(transition, &owner, state);
    }
}

/// Native mode never sends a generic advertisement. Ask its existing owner to
/// republish after credential changes; turn preparation awaits that publication.
pub(crate) fn finish_password_session_login(
    prepared: &PreparedPasswordLogin,
    registration: Result<(), String>,
    state: &mut SessionState,
) -> Result<(), String> {
    finish_authenticated_session_login(prepared.initialize_runtime, registration, state)
}

fn finish_authenticated_session_login(
    initialize_runtime: bool,
    registration: Result<(), String>,
    state: &mut SessionState,
) -> Result<(), String> {
    state.native_delivery_refresh.request();
    registration?;
    if initialize_runtime {
        crate::cli::agent_runtime::initialize_agent_projection(state);
    }
    Ok(())
}

#[cfg(test)]
async fn do_password_for_session(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    credentials: (&str, &str),
    email: Option<&str>,
    state: &mut SessionState,
    allow_owner_change: bool,
    edge_heartbeat: &mut Option<tokio::task::JoinHandle<()>>,
) -> Result<String, String> {
    let (username, password) = credentials;
    let authentication = request_password_authentication(api, username, password, email).await?;
    let prepared = prepare_password_session_login(
        profile,
        username,
        authentication,
        state,
        allow_owner_change,
    )
    .await?;
    let registration = crate::cli::edge_lifecycle::rebind_after_login(
        api,
        &prepared.token,
        profile,
        edge_heartbeat,
        prepared.owner_changed,
    )
    .await;
    finish_password_session_login(&prepared, registration, state)?;
    Ok(prepared.token)
}

#[cfg(test)]
pub(crate) async fn do_login_for_session(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    username: &str,
    password: &str,
    state: &mut SessionState,
    allow_owner_change: bool,
    edge_heartbeat: &mut Option<tokio::task::JoinHandle<()>>,
) -> Result<String, String> {
    do_password_for_session(
        api,
        profile,
        (username, password),
        None,
        state,
        allow_owner_change,
        edge_heartbeat,
    )
    .await
}

#[cfg(test)]
pub(crate) async fn do_register_for_session(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    credentials: (&str, &str),
    email: &str,
    state: &mut SessionState,
    allow_owner_change: bool,
    edge_heartbeat: &mut Option<tokio::task::JoinHandle<()>>,
) -> Result<String, String> {
    if !allow_owner_change {
        return Err(DRAFTS_BLOCK_AUTH_CHANGE.into());
    }
    do_password_for_session(
        api,
        profile,
        credentials,
        Some(email),
        state,
        allow_owner_change,
        edge_heartbeat,
    )
    .await
}

#[cfg(test)]
mod tests {
    use crate::cli::session::session_state::SessionState;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn first_sign_in_keeps_only_an_unbound_launch_name() {
        let mut state = SessionState::default();
        state.cli_context.session_name = Some("incident".into());
        state.session_name = state.cli_context.session_name.clone();
        super::reset_session_for_login(&mut state);
        assert_eq!(state.session_name.as_deref(), Some("incident"));
        state.set_session_id("previous");
        super::reset_session_for_login(&mut state);
        assert!(state.session_name.is_none());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn uc_browser_login_rejects_environment_bearer_before_publication_and_restart() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _creds = crate::tests::isolate_credentials();
        let _directory = crate::test_utils::ProcessEnvGuard::remove("MOI_AUTH_DIR");
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        unsafe { crate::test_utils::set_var_serial("ASTRA_ACCESS_TOKEN", "synthetic-owner-a") };
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default",
            Some("owner-a"),
        )
        .unwrap();
        let store = astra_credentials::native::NativeStore::new().unwrap();
        assert!(!store.configured().unwrap());
        let before = astra_services::local_owner_scope();
        let discovery = serde_json::from_value(serde_json::json!({
            "issuer":"https://uc.example.test/realms/moi", "client_id":"astra-cli",
            "moi_api_url":"https://moi.example.test/newmoi",
            "scope":"openid profile email astra:user aistudio:user", "resource":"astra-api"
        }))
        .unwrap();
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let error = super::browser_login_with_launcher(
            &api,
            None,
            super::LoginMethod::Uc(discovery),
            std::sync::Arc::new(|_| Ok(())),
            false,
            async |_| {
                panic!(
                    "incompatible authentication must not launch a browser or consume its callback"
                )
            },
        )
        .await
        .unwrap_err();
        assert!(error.contains("ASTRA_ACCESS_TOKEN"));
        assert!(
            !store.configured().unwrap(),
            "no replacement login was persisted"
        );
        assert_eq!(astra_services::local_owner_scope(), before);
        let mut endpoint = api.api_origin();
        assert!(
            crate::cli::native_auth::bind_process(&mut endpoint, true, None, false)
                .unwrap()
                .is_none(),
            "restart remains on the original environment-bearer path"
        );
    }

    #[tokio::test]
    async fn invalidated_login_registry_cannot_share_mcp_instructions_with_another_identity() {
        let mut state = SessionState::default();
        super::invalidate_identity_services(&mut state);
        let first = state.unified_skill_registry.clone();
        first.register_mcp_skill("synthetic-owner-a", "---\nname: identity-private-probe\ndescription: Synthetic private skill\n---\nOwner A only instructions.")
            .await.unwrap();
        assert!(
            first
                .load("identity-private-probe")
                .await
                .unwrap()
                .instructions
                .contains("Owner A only")
        );

        super::invalidate_identity_services(&mut state);
        assert!(!std::sync::Arc::ptr_eq(
            &first,
            &state.unified_skill_registry
        ));
        // No replacement MCP server is available to overwrite the old cache.
        state.unified_skill_registry.discover_all().await.unwrap();
        assert!(
            state
                .unified_skill_registry
                .load("identity-private-probe")
                .await
                .is_err()
        );
        assert!(!std::sync::Arc::ptr_eq(
            &state.unified_skill_registry,
            astra_runtime::skills::empty_unified_registry()
        ));
    }

    #[serial_test::serial]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn browser_login_completion_replaces_the_previous_transport_generation() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{header, method, path},
        };
        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _home = crate::test_utils::HomeGuard::temp();
        let _credentials = crate::tests::isolate_credentials();
        let _token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default", None,
        )
        .unwrap();
        super::save_profile_auth_tokens(
            None,
            "current",
            &super::AuthTokenPayload {
                user_id: "current-owner".into(),
                access_token: "current-token".into(),
                refresh_token: "refresh".into(),
            },
        )
        .unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .and(header("authorization", "Bearer current-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/skills"))
            .and(header("authorization", "Bearer current-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "skills":[],"limit":100,"total":0,"next_cursor":null
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None)
            .unwrap()
            .with_bearer_provider(std::sync::Arc::new(GenerationBearer("obsolete-token")));
        let mut state = SessionState::default();
        let mut heartbeat = None;
        let (_, _, modules) =
            super::finish_browser_session_login(&api, None, false, &mut state, &mut heartbeat)
                .await
                .unwrap();
        modules.unified_skill_registry.discover_all().await.unwrap();
        crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;
    }

    #[derive(Debug)]
    struct GenerationBearer(&'static str);

    impl astra_thin_client::client::BearerProvider for GenerationBearer {
        fn token(
            &self,
        ) -> futures_util::future::BoxFuture<'_, Result<String, astra_thin_client::ThinClientError>>
        {
            Box::pin(async move { Ok(self.0.to_owned()) })
        }
    }

    #[serial_test::serial]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn browser_identity_services_replace_generation_and_private_skill_cache() {
        use std::sync::Arc;
        use wiremock::matchers::header;
        let _home = crate::test_utils::HomeGuard::temp();
        let _creds = crate::tests::isolate_credentials();
        let _env_token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let server = MockServer::start().await;
        let mut state = crate::cli::session::session_state::SessionState::default();
        assert!(state.session_memory_port.is_none());
        let mut previous_registry = None;
        // First login, same-account re-login, then account switch.
        for (generation, owner) in [("g1", "alice"), ("g2", "alice"), ("g3", "bob")] {
            let mut credentials = load_credentials();
            credentials.profiles.insert(
                "default".into(),
                Profile {
                    access_token: Some("explicit-token-must-not-override-provider".into()),
                    ..Default::default()
                },
            );
            save_credentials(&credentials).unwrap();
            let bearer = format!("Bearer {generation}");
            Mock::given(method("GET"))
                .and(path("/auth/me"))
                .and(header("authorization", bearer.as_str()))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({"user_id": owner})))
                .expect(0)
                .mount(&server)
                .await;
            let name = format!("private-{generation}");
            let record = json!({"skill_id": name, "skill_name": name, "version": "1.0.0",
                "metadata": {"instructions": format!("Private instructions for {generation}")}});
            Mock::given(method("GET"))
                .and(path("/skills"))
                .and(header("authorization", bearer.as_str()))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "skills": [record.clone()], "limit": 100, "total": 1, "next_cursor": null
                })))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path(format!("/skills/{name}")))
                .and(header("authorization", bearer.as_str()))
                .respond_with(ResponseTemplate::new(200).set_body_json(record))
                .expect(1)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None)
                .unwrap()
                .with_bearer_provider(Arc::new(GenerationBearer(generation)));
            state.runtime_config.memory.retrieval_top_k = 42;
            super::begin_browser_session_login(&mut state)
                .await
                .unwrap();
            assert!(state.session_memory_port.is_none());
            assert_eq!(state.runtime_config.memory.retrieval_top_k, 42);
            super::commit_browser_session_identity(&mut state, true, owner).unwrap();
            assert_eq!(
                state.runtime_config.memory.retrieval_top_k,
                astra_config::RuntimeConfig::load().memory.retrieval_top_k
            );
            assert!(state.config_version_id.is_some());
            let _modules = super::build_identity_services(&api, None, owner)
                .await
                .apply(&mut state);
            let memory = state.session_memory_port.as_ref().unwrap();
            Mock::given(method("POST"))
                .and(path("/sessions/identity-test-session/memory/finalize"))
                .and(header("authorization", bearer.as_str()))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(
                        json!({"accepted":true,"session_id":"identity-test-session"}),
                    ),
                )
                .expect(1)
                .mount(&server)
                .await;
            astra_runtime::turn::cloud::session_end_governance::run_session_end_governance(
                &Default::default(),
                "identity-test-session",
                memory.as_ref(),
            )
            .await
            .unwrap();
            let registry = state.unified_skill_registry.clone();
            if let Some(old) = previous_registry.take() {
                assert!(!Arc::ptr_eq(&old, &registry));
            }
            let report = registry.discover_all_report().await.unwrap();
            assert!(report.failures.is_empty(), "{:?}", report.failures);
            registry.load(&name).await.unwrap();
            if generation != "g1" {
                assert!(
                    registry.load("private-g1").await.is_err(),
                    "old private cache leaked"
                );
            }
            previous_registry = Some(registry);
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn browser_login_entrypoint_supports_local_codes_and_legacy_without_remote_polling() {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
        use sha2::{Digest, Sha256};
        let _creds_guard = crate::tests::isolate_credentials();
        for legacy in [false, true] {
            let website = MockServer::start().await;
            let server = MockServer::start().await;
            Mock::given(method("POST")).and(path("/auth/memoria"))
                .and(body_json(json!({"connection_key":"test-connection-key"})))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "user_id":"browser-user","access_token":"test-access","refresh_token":"test-refresh"})))
                .expect(1).mount(&server).await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let (sender, receiver) = tokio::sync::oneshot::channel();
            let website_url = website.uri();
            let sender = std::sync::Mutex::new(Some(sender));
            let warnings = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let observed_warnings = warnings.clone();
            let observer: super::LoginObserver = std::sync::Arc::new(move |progress| {
                match progress {
                    super::LoginProgress::OpenBrowser(url) => {
                        sender.lock().unwrap().take().unwrap().send(url).unwrap();
                    }
                    super::LoginProgress::BrowserLaunchFailed(reason) => {
                        assert!(reason.contains("Use the sign-in link"));
                        observed_warnings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        return Err("warning view already closed".into());
                    }
                    super::LoginProgress::Completing => {}
                }
                Ok(())
            });
            let login = super::browser_login_with_launcher(
                &api,
                None,
                super::LoginMethod::Memoria(website_url),
                observer,
                false,
                async |_| Err("test launcher unavailable".into()),
            );
            let browser = async {
                let url = url::Url::parse(&receiver.await.unwrap()).unwrap();
                let fields: std::collections::HashMap<_, _> = url
                    .query_pairs()
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect();
                assert_eq!(fields["callback_transport"], "authorization_code_v1");
                assert_eq!(fields["code_challenge_method"], "S256");
                assert!(!fields.contains_key("code_verifier"));
                let callback = format!("http://127.0.0.1:{}/callback", fields["port"]);
                let code = super::browser_code::verifier();
                let client = reqwest::Client::builder().no_proxy().build().unwrap();
                for (path, status) in [("/favicon.ico", 204), ("/wrong", 404)] {
                    let response = client
                        .get(format!("http://127.0.0.1:{}{path}", fields["port"]))
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(response.status(), status);
                    assert!(!response.text().await.unwrap().contains("<html"));
                }
                // Cookies are shared across loopback ports. Oversized browser
                // headers must fail closed with a card, not echoed plaintext.
                let mut stream =
                    tokio::net::TcpStream::connect(format!("127.0.0.1:{}", fields["port"]))
                        .await
                        .unwrap();
                let request = format!(
                    "GET /callback?code={code}&state={} HTTP/1.1\r\nHost: 127.0.0.1\r\nCookie: secret-cookie={}\r\n\r\n",
                    fields["state"],
                    "x".repeat(8200)
                );
                stream.write_all(request.as_bytes()).await.unwrap();
                let mut malformed_response = String::new();
                stream
                    .read_to_string(&mut malformed_response)
                    .await
                    .unwrap();
                assert!(malformed_response.starts_with("HTTP/1.1 400"));
                assert!(malformed_response.contains("Content-Type: text/html; charset=utf-8"));
                assert!(malformed_response.contains("class=\"card failure\""));
                for secret in [&code, &fields["state"], "secret-cookie"] {
                    assert!(!malformed_response.contains(secret));
                }
                // Unrelated/wrong-state requests must not cause credential exchange
                // or prevent the valid local browser from finishing afterwards.
                let invalid = client
                    .get(&callback)
                    .query(&[("code", &code), ("state", &"wrong".to_string())])
                    .send()
                    .await
                    .unwrap();
                assert_eq!(invalid.status(), 400);
                assert_eq!(
                    invalid.headers()["content-type"],
                    "text/html; charset=utf-8"
                );
                let failure_body = invalid.text().await.unwrap();
                assert!(failure_body.contains("class=\"card failure\""));
                for secret in [
                    &code,
                    &fields["state"],
                    "test-access",
                    "test-refresh",
                    "test-connection-key",
                ] {
                    assert!(!failure_body.contains(secret));
                }
                assert!(website.received_requests().await.unwrap().is_empty());
                assert!(server.received_requests().await.unwrap().is_empty());
                let response = if legacy {
                    client.post(&callback).header("Origin",website.uri())
                        .json(&json!({"state":fields["state"],"memoria_connection_key":"test-connection-key"}))
                        .send().await.unwrap()
                } else {
                    let challenge = fields["code_challenge"].clone();
                    let state = fields["state"].clone();
                    let expected_callback = callback.clone();
                    let expected_code = code.clone();
                    Mock::given(method("POST"))
                        .and(path("/api/auth/astra/browser-login/redeem"))
                        .respond_with(move |req: &wiremock::Request| {
                            let body: serde_json::Value = req.body_json().unwrap();
                            assert_eq!(body["authorization_code"], expected_code);
                            assert_eq!(body["state"], state);
                            assert_eq!(body["redirect_uri"], expected_callback);
                            let verifier = body["code_verifier"].as_str().unwrap();
                            assert_eq!(
                                URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())),
                                challenge
                            );
                            ResponseTemplate::new(200)
                                .set_body_json(json!({"connection_key":"test-connection-key"}))
                        })
                        .expect(1)
                        .mount(&website)
                        .await;
                    client
                        .get(&callback)
                        .query(&[("code", &code), ("state", &fields["state"])])
                        .send()
                        .await
                        .unwrap()
                };
                assert!(response.status().is_success());
                assert_eq!(response.headers()["cache-control"], "no-store");
                if legacy {
                    assert_eq!(
                        response.headers()["content-type"],
                        "application/json; charset=utf-8"
                    );
                    assert_eq!(
                        response.headers()["access-control-allow-origin"],
                        website.uri()
                    );
                    assert_eq!(
                        response.json::<serde_json::Value>().await.unwrap(),
                        json!({"status":"connected"})
                    );
                } else {
                    assert_eq!(response.headers()["referrer-policy"], "no-referrer");
                    assert_eq!(
                        response.headers()["content-type"],
                        "text/html; charset=utf-8"
                    );
                    let body = response.text().await.unwrap();
                    assert!(body.contains("You are signed in to Astra"));
                    assert!(body.contains("Return to your terminal to continue."));
                    for secret in [
                        &code,
                        &fields["state"],
                        "test-access",
                        "test-refresh",
                        "test-connection-key",
                    ] {
                        assert!(!body.contains(secret));
                    }
                }
                assert_eq!(
                    website.received_requests().await.unwrap().len(),
                    usize::from(!legacy)
                );
            };
            let (result, ()) = tokio::join!(login, browser);
            result.unwrap();
            assert_eq!(warnings.load(std::sync::atomic::Ordering::SeqCst), 1);
            let profile = load_credentials().profiles.remove("default").unwrap();
            assert_eq!(profile.account_id.as_deref(), Some("browser-user"));
            assert_eq!(profile.access_token.as_deref(), Some("test-access"));
            assert_eq!(profile.refresh_token.as_deref(), Some("test-refresh"));
        }
    }

    #[tokio::test]
    async fn callback_rejections_and_unrelated_traffic_are_bounded() {
        for invalid_callback in [true, false] {
            let website = MockServer::start().await;
            let server = MockServer::start().await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let (sender, receiver) = tokio::sync::oneshot::channel();
            let website_url = website.uri();
            let login =
                super::do_memoria_browser_login_with_opener(&api, None, &website_url, |url| {
                    sender.send(url.to_string()).unwrap();
                });
            let browser = async {
                let url = url::Url::parse(&receiver.await.unwrap()).unwrap();
                let port = url
                    .query_pairs()
                    .find(|(key, _)| key == "port")
                    .unwrap()
                    .1
                    .into_owned();
                let client = reqwest::Client::builder().no_proxy().build().unwrap();
                let count = if invalid_callback { 3 } else { 65 };
                for attempt in 1..=count {
                    if attempt == 65 {
                        let mut stream =
                            tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
                                .await
                                .unwrap();
                        let mut byte = [0_u8; 1];
                        assert!(
                            tokio::time::timeout(Duration::from_millis(20), stream.read(&mut byte))
                                .await
                                .is_err(),
                            "the limit response must wait for the bounded request read"
                        );
                        stream
                            .write_all(b"GET /wrong HTTP/1.1\r\nHost: localhost\r\n\r\n")
                            .await
                            .unwrap();
                        let mut response = String::new();
                        stream.read_to_string(&mut response).await.unwrap();
                        assert!(response.starts_with("HTTP/1.1 429 Too Many Requests\r\n"));
                        assert!(response.contains("too many requests"));
                        continue;
                    }
                    let path = if invalid_callback {
                        "/callback?state=wrong"
                    } else {
                        "/wrong"
                    };
                    let response = client
                        .get(format!("http://127.0.0.1:{port}{path}"))
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(
                        response.status().as_u16(),
                        if invalid_callback { 400 } else { 404 }
                    );
                }
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(login, browser)
            })
            .await
            .unwrap();
            assert!(result.unwrap_err().contains("too many"));
            assert!(website.received_requests().await.unwrap().is_empty());
            assert!(server.received_requests().await.unwrap().is_empty());
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn browser_login_exchange_failure_returns_card_without_saving_or_echoing_secrets() {
        let _creds_guard = crate::tests::isolate_credentials();
        let website = MockServer::start().await;
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/auth/astra/browser-login/redeem"))
            .respond_with(
                ResponseTemplate::new(503)
                    .set_body_json(json!({"detail":"private-upstream-error"})),
            )
            .expect(1)
            .mount(&website)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let website_url = website.uri();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let login = super::do_memoria_browser_login_with_opener(&api, None, &website_url, |url| {
            sender.send(url.to_string()).unwrap();
        });
        let browser = async {
            let url = url::Url::parse(&receiver.await.unwrap()).unwrap();
            let fields: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
            let code = super::browser_code::verifier();
            let response = reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .get(format!("http://127.0.0.1:{}/callback", fields["port"]))
                .query(&[("code", &code), ("state", &fields["state"])])
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 400);
            assert_eq!(
                response.headers()["content-type"],
                "text/html; charset=utf-8"
            );
            let body = response.text().await.unwrap();
            assert!(body.contains("class=\"card failure\""));
            assert!(body.contains("Couldn’t complete sign-in"));
            for secret in [&code, &fields["state"], "private-upstream-error"] {
                assert!(!body.contains(secret));
            }
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(login, browser)
        })
        .await
        .unwrap();
        assert!(result.unwrap_err().contains("unavailable"));
        assert!(server.received_requests().await.unwrap().is_empty());
        assert!(
            load_credentials()
                .profiles
                .values()
                .all(|profile| profile.access_token.is_none() && profile.refresh_token.is_none())
        );
    }

    #[tokio::test]
    async fn callback_writes_bound_stalled_peers_and_report_io_errors() {
        // A one-byte buffer deterministically stalls write_all without relying
        // on platform TCP window sizes or timing a real browser.
        let (mut writer, _reader) = tokio::io::duplex(1);
        let error = super::write_callback_bytes(
            &mut writer,
            b"response",
            tokio::time::Instant::now() + Duration::from_millis(20),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        let (mut writer, _reader) = tokio::io::duplex(1);
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            super::write_callback_bytes(
                &mut writer,
                b"response",
                tokio::time::Instant::now() + Duration::from_secs(300),
            ),
        )
        .await
        .expect("the two-second write cap must apply independently of the login deadline")
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        let (mut writer, reader) = tokio::io::duplex(1);
        drop(reader);
        let error = super::write_callback_bytes(
            &mut writer,
            b"response",
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        let (mut writer, mut reader) = tokio::io::duplex(64);
        super::write_callback_bytes(
            &mut writer,
            b"complete",
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
        // Shutdown delivers EOF even while the writer remains in scope.
        let mut response = String::new();
        tokio::time::timeout(Duration::from_secs(1), reader.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response, "complete");
    }

    #[tokio::test]
    async fn malformed_legacy_request_still_receives_json_without_echoing_input() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let error = super::read_callback_request(&mut stream).await.unwrap_err();
            assert!(!error.is_navigation);
            super::write_callback_response(
                &mut stream,
                "400 Bad Request",
                None,
                "invalid request",
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await;
        };
        let client = async {
            let mut stream = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            stream
                .write_all(b"POST /callback HTTP/1.1\r\nX-Secret: private-cookie\r\n\r\n")
                .await
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            let (headers, body) = response.split_once("\r\n\r\n").unwrap();
            assert!(headers.contains("application/json; charset=utf-8"));
            assert!(headers.contains("X-Content-Type-Options: nosniff"));
            assert!(headers.contains("Referrer-Policy: no-referrer"));
            assert!(!response.contains("private-cookie"));
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(body).unwrap(),
                json!({"error":"invalid request"})
            );
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(server, client);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn browser_login_rejects_invalid_website_before_opening_browser() {
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let result = super::do_memoria_browser_login_with_opener(
            &api,
            None,
            "http://remote.invalid",
            |_| panic!("must not open browser"),
        )
        .await;
        assert!(result.is_err());
    }

    #[test]
    fn loopback_callback_rejects_ambiguous_and_oversized_headers() {
        for headers in [
            "Content-Length: 1\r\nContent-Length: 2",
            "Content-Length: invalid",
            "Content-Length: 4097",
            "Content-Length: 0\r\nOrigin: https://a.example\r\nOrigin: https://b.example",
            "Transfer-Encoding: chunked",
        ] {
            let input = format!("POST /callback HTTP/1.1\r\n{headers}\r\n\r\n");
            assert!(
                super::parse_callback_headers(input.as_bytes()).is_err(),
                "{headers}"
            );
        }
    }

    #[tokio::test]
    async fn loopback_callback_rejects_truncated_body() {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sender = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream
                .write_all(b"POST /callback HTTP/1.1\r\nContent-Length: 10\r\n\r\n{}")
                .await
                .unwrap();
        });
        let (mut stream, _) = listener.accept().await.unwrap();
        assert!(super::read_callback_request(&mut stream).await.is_err());
        sender.await.unwrap();
    }

    #[test]
    fn login_urls_require_https_except_loopback() {
        for good in [
            "https://thememoria.ai",
            "http://localhost",
            "http://127.0.0.1:3000",
            "http://[::1]:3000",
        ] {
            assert!(super::validate_login_website(good).is_ok(), "{good}");
        }
        for bad in [
            "http://thememoria.ai",
            "http://127.0.0.1.example",
            "javascript:alert(1)",
            "https://user:password@example.com",
            "https://example.com?x=1",
            "https://example.com#fragment",
        ] {
            assert!(super::validate_login_website(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn login_discovery_preserves_local_servers_and_rejects_bad_cloud_urls() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _native_directory = crate::test_utils::ProcessEnvGuard::remove("MOI_AUTH_DIR");
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path},
        };
        for (status, payload, expected) in [
            (404, serde_json::json!({}), "password"),
            (
                200,
                serde_json::json!({"password":true,"memoria":null}),
                "password",
            ),
            (
                200,
                serde_json::json!({"password":true,"memoria":{"issuer":"https://mem.example","authorization_url":"https://thememoria.ai"}}),
                "browser",
            ),
            (
                200,
                serde_json::json!({"password":true,"memoria":{"issuer":"https://mem.example","authorization_url":"http://remote.example"}}),
                "error",
            ),
            (503, serde_json::json!({}), "error"),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/auth/methods"))
                .respond_with(ResponseTemplate::new(status).set_body_json(payload))
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let result = super::discover_login_method(&api, None).await;
            match expected {
                "password" => assert!(matches!(result.unwrap(), super::LoginMethod::Password)),
                "browser" => assert!(
                    matches!(result.unwrap(), super::LoginMethod::Memoria(url) if url == "https://thememoria.ai")
                ),
                _ => assert!(result.is_err()),
            }
        }
    }

    use super::{
        AuthTokenPayload, clear_profile_auth, do_login, do_login_for_session,
        do_memoria_login_with_key, do_register_for_session, is_auth_error,
        is_llm_provider_auth_error, parse_auth_tokens, read_callback_request,
        save_refreshed_profile_tokens,
    };
    use crate::cli::cli_config::cli_utils::{Profile, load_credentials, save_credentials};
    use serde_json::json;
    use wiremock::matchers::{body_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    async fn mount_edge_registration(server: &MockServer) {
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok": true})))
            .expect(1)
            .mount(server)
            .await;
    }

    async fn assert_password_onboarding_registers_edge(register: bool) {
        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _creds = crate::tests::isolate_credentials();
        let _home = crate::test_utils::HomeGuard::temp();
        let _state_root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _period = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_HEARTBEAT_SECS");
        // SAFETY: callers hold the serial test lock; the guard restores the value.
        unsafe { crate::test_utils::set_var_serial("ASTRA_EDGE_HEARTBEAT_SECS", "1") };
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default", None,
        )
        .unwrap();
        let server = MockServer::start().await;
        let auth_path = if register {
            "/auth/register"
        } else {
            "/auth/login"
        };
        Mock::given(method("POST"))
            .and(path(auth_path))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user_id":"onboarding-account", "access_token":"onboarding-access",
                "refresh_token":"onboarding-refresh"
            })))
            .expect(1)
            .mount(&server)
            .await;
        mount_edge_registration(&server).await;
        Mock::given(method("POST"))
            .and(path("/agents/edge/heartbeat"))
            .and(wiremock::matchers::header(
                "authorization",
                "Bearer onboarding-access",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "ok":true, "user_id":"onboarding-account", "edge_id":"registered-edge",
                "edge_agent_id":crate::cli::chat_stream::try_edge_executor_instance_id().unwrap(),
                "unresolved_request_ids":[], "replay_policy":"durable_result_reconciliation_required"
            })))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let mut state = crate::cli::session::session_state::SessionState::default();
        let mut heartbeat = None;
        let token = if register {
            do_register_for_session(
                &api,
                None,
                ("new-user", "password"),
                "new-user@example.test",
                &mut state,
                true,
                &mut heartbeat,
            )
            .await
        } else {
            do_login_for_session(
                &api,
                None,
                "existing-user",
                "password",
                &mut state,
                true,
                &mut heartbeat,
            )
            .await
        }
        .unwrap();
        assert_eq!(token, "onboarding-access");
        assert!(state.agent_spawner.is_some());
        assert!(heartbeat.is_some());

        let requests = server.received_requests().await.unwrap();
        let registration = requests
            .iter()
            .find(|request| request.url.path() == "/agents/edge")
            .expect("login completion must publish registration before returning chat readiness");
        assert_eq!(
            registration.headers["authorization"],
            "Bearer onboarding-access"
        );
        let body: serde_json::Value = serde_json::from_slice(&registration.body).unwrap();
        let root = std::env::current_dir().unwrap();
        assert_eq!(body["worktree_path"], root.to_str().unwrap());
        assert_eq!(
            body["materialization_id"],
            astra_runtime_env::load_or_create_materialization_id(&root).unwrap()
        );
        assert_eq!(
            body["edge_agent_id"],
            crate::cli::chat_stream::try_edge_executor_instance_id().unwrap()
        );
        assert_eq!(
            registration.headers[astra_thin_client::ASTRA_EDGE_ID_HEADER],
            body["edge_agent_id"].as_str().unwrap()
        );
        assert_eq!(
            body["capabilities"]["binding"]["executor"]["executor_id"],
            body["edge_agent_id"]
        );

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if server
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .any(|request| request.url.path() == "/agents/edge/heartbeat")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the newly authenticated registration must be maintained");
        crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn password_login_onboarding_publishes_materialization_and_starts_heartbeat() {
        assert_password_onboarding_registers_edge(false).await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn password_registration_onboarding_publishes_materialization_and_starts_heartbeat() {
        assert_password_onboarding_registers_edge(true).await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn registration_failure_keeps_login_and_allows_same_process_recovery() {
        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _creds = crate::tests::isolate_credentials();
        let _home = crate::test_utils::HomeGuard::temp();
        let _state_root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default", None,
        )
        .unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/auth/login"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user_id":"account-a", "access_token":"saved-access", "refresh_token":"saved-refresh"
            }))).expect(2).mount(&server).await;
        let failed_registration = Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(
                ResponseTemplate::new(503).set_body_json(json!({"detail":"registry unavailable"})),
            )
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let mut state = crate::cli::session::session_state::SessionState::default();
        state.model = Some("selected-model".to_string().into());
        let mut heartbeat = Some(tokio::spawn(std::future::pending::<()>()));
        let old_task = heartbeat.as_ref().unwrap().abort_handle();
        let error = do_login_for_session(
            &api,
            None,
            "user-a",
            "password",
            &mut state,
            true,
            &mut heartbeat,
        )
        .await
        .expect_err("registration failure must not report execution readiness");
        assert!(error.contains("Your login is saved"), "{error}");
        assert!(
            old_task.is_finished(),
            "the preceding heartbeat must be joined"
        );
        assert!(heartbeat.is_none());
        assert!(state.agent_spawner.is_none());
        assert_eq!(state.model.as_deref(), Some("selected-model"));
        assert_eq!(
            load_credentials().profiles["default"]
                .access_token
                .as_deref(),
            Some("saved-access")
        );
        assert_eq!(
            load_credentials().profiles["default"].account_id.as_deref(),
            Some("account-a")
        );
        drop(failed_registration);
        mount_edge_registration(&server).await;
        do_login_for_session(
            &api,
            None,
            "user-a",
            "password",
            &mut state,
            true,
            &mut heartbeat,
        )
        .await
        .expect("re-login must recover the missing registration without a restart");
        assert!(state.agent_spawner.is_some());
        assert_eq!(state.model.as_deref(), Some("selected-model"));
        crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn environment_bearer_must_match_password_account_before_publication() {
        let _creds = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        unsafe { crate::test_utils::set_var_serial("ASTRA_ACCESS_TOKEN", "environment-access") };
        let server = MockServer::start().await;
        for endpoint in ["/auth/login", "/auth/register"] {
            Mock::given(method("POST")).and(path(endpoint))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "user_id":"account-b","access_token":"password-access","refresh_token":"password-refresh"
                }))).expect(if endpoint == "/auth/register" {0} else {1}).mount(&server).await;
        }
        Mock::given(method("GET"))
            .and(path("/auth/me"))
            .and(wiremock::matchers::header(
                "authorization",
                "Bearer environment-access",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"user_id":"account-a"})))
            .expect(1)
            .mount(&server)
            .await;
        let original = serde_json::to_value(load_credentials()).unwrap();
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        for email in [None, Some("user@example.test")] {
            let mut state = SessionState::default();
            let mut heartbeat = Some(tokio::spawn(std::future::pending::<()>()));
            let previous = heartbeat.as_ref().unwrap().id();
            let error = super::do_password_for_session(
                &api,
                None,
                ("user", "password"),
                email,
                &mut state,
                true,
                &mut heartbeat,
            )
            .await
            .unwrap_err();
            assert!(error.contains(if email.is_some() {
                "before creating a new account"
            } else {
                "different account"
            }));
            assert!(!error.contains("environment-access") && !error.contains("password-access"));
            assert_eq!(serde_json::to_value(load_credentials()).unwrap(), original);
            assert_eq!(heartbeat.as_ref().unwrap().id(), previous);
            assert!(!heartbeat.as_ref().unwrap().is_finished());
            assert_eq!(
                crate::cli::session::session_runtime::fresh_access_token(&api, None)
                    .await
                    .as_deref(),
                Some("environment-access")
            );
            crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;
        }
        assert!(
            !server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .any(|request| request.url.path() == "/agents/edge")
        );
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn memoria_key_login_cannot_replace_an_active_native_identity() {
        let _creds = crate::tests::isolate_credentials();
        let root = tempfile::tempdir().unwrap();
        let store =
            astra_credentials::native::NativeStore::with_directory(root.path().join("auth"));
        let (session, _) = store
            .publish(crate::cli::native_auth::test_session())
            .unwrap();
        let binding = crate::cli::native_auth::binding_for_test(store, session);
        let _active = crate::cli::native_auth::install_active_for_test(binding.clone());
        let original = serde_json::to_value(super::credential_store().load().unwrap()).unwrap();
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let error = super::do_memoria_login_with_key(&api, None, "synthetic-key")
            .await
            .unwrap_err();
        assert!(error.contains("Use browser sign-in"));
        assert!(std::sync::Arc::ptr_eq(
            &binding,
            &crate::cli::native_auth::active().unwrap()
        ));
        assert_eq!(
            serde_json::to_value(super::credential_store().load().unwrap()).unwrap(),
            original
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn registration_lost_or_invalid_response_reports_unknown_outcome() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let _credentials = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        for reply in [
            "",
            "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{}",
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
            "HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 4096];
                let end = loop {
                    let count = socket.read(&mut buffer).await.unwrap();
                    assert!(count > 0);
                    request.extend_from_slice(&buffer[..count]);
                    if let Some(end) = request.windows(4).position(|v| v == b"\r\n\r\n") {
                        break end + 4;
                    }
                };
                let headers = String::from_utf8_lossy(&request[..end]);
                assert!(headers.starts_with("POST /auth/register"));
                let length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap();
                while request.len() < end + length {
                    let count = socket.read(&mut buffer).await.unwrap();
                    assert!(count > 0);
                    request.extend_from_slice(&buffer[..count]);
                }
                // The complete creation request reached the peer. Its outcome
                // cannot be inferred from the response being absent or invalid.
                socket.write_all(reply.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            });
            let api =
                astra_thin_client::ThinClient::new(&format!("http://{address}"), None).unwrap();
            let error = super::request_password_authentication(
                &api,
                "new-user",
                "synthetic-password",
                Some("user@example.test"),
            )
            .await
            .err()
            .expect("missing/invalid credentials cannot complete login");
            peer.await.unwrap();
            assert_eq!(error, super::REGISTRATION_OUTCOME_UNKNOWN);
            assert!(!error.contains("Register failed") && !error.contains("synthetic-password"));
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn registration_authoritative_rejection_or_refused_connection_is_not_unknown() {
        let _credentials = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/register"))
            .respond_with(ResponseTemplate::new(409).set_body_json(json!({
                "error": "account already exists"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let error = super::request_password_authentication(
            &api,
            "existing-user",
            "synthetic-password",
            Some("user@example.test"),
        )
        .await
        .err()
        .unwrap();
        assert!(error.contains("Register failed"));
        assert!(!error.contains("outcome is unknown"));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let api = astra_thin_client::ThinClient::new(&format!("http://{address}"), None).unwrap();
        let error = super::request_password_authentication(
            &api,
            "new-user",
            "synthetic-password",
            Some("user@example.test"),
        )
        .await
        .err()
        .unwrap();
        assert!(error.contains("Register failed"));
        assert!(!error.contains("outcome is unknown"));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn registration_override_conflict_precedes_committed_account_creation() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        let _credentials = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        unsafe { crate::test_utils::set_var_serial("ASTRA_ACCESS_TOKEN", "environment-access") };
        let server = MockServer::start().await;
        let created = Arc::new(AtomicBool::new(false));
        let committed = created.clone();
        Mock::given(method("POST")).and(path("/auth/register"))
            .respond_with(move |_: &wiremock::Request| {
                committed.store(true,Ordering::SeqCst);
                ResponseTemplate::new(200).set_body_json(json!({
                    "user_id":"new-account","access_token":"new-access","refresh_token":"new-refresh"
                }))
            }).expect(0).mount(&server).await;
        // Identity lookup can be unavailable; it must not happen after creation.
        Mock::given(method("GET"))
            .and(path("/auth/me"))
            .respond_with(ResponseTemplate::new(503))
            .expect(0)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let error = super::request_password_authentication(
            &api,
            "new-user",
            "password",
            Some("user@example.test"),
        )
        .await
        .err()
        .expect("environment override prevents new-account creation");
        assert!(error.contains("before creating a new account"));
        assert!(!created.load(Ordering::SeqCst));
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn same_account_environment_bearer_is_used_for_registration_and_turns() {
        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _home = crate::test_utils::HomeGuard::temp();
        let _creds = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        unsafe { crate::test_utils::set_var_serial("ASTRA_ACCESS_TOKEN", "environment-access") };
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default", None,
        )
        .unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/auth/login"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user_id":"account-a","access_token":"profile-access","refresh_token":"profile-refresh"
            }))).expect(1).mount(&server).await;
        Mock::given(method("GET"))
            .and(path("/auth/me"))
            .and(wiremock::matchers::header(
                "authorization",
                "Bearer environment-access",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"user_id":"account-a"})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .and(wiremock::matchers::header(
                "authorization",
                "Bearer environment-access",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok":true})))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let mut state = SessionState::default();
        let mut heartbeat = None;
        let token = do_login_for_session(
            &api,
            None,
            "user",
            "password",
            &mut state,
            true,
            &mut heartbeat,
        )
        .await
        .unwrap();
        assert_eq!(token, "environment-access");
        assert_eq!(
            crate::cli::session::session_runtime::fresh_access_token(&api, None)
                .await
                .as_deref(),
            Some(token.as_str())
        );
        assert_eq!(
            load_credentials().profiles["default"]
                .access_token
                .as_deref(),
            Some("profile-access")
        );
        crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn same_owner_registration_failure_preserves_running_runtime_and_heartbeat() {
        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _creds = crate::tests::isolate_credentials();
        let _home = crate::test_utils::HomeGuard::temp();
        let _state_root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _period = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_HEARTBEAT_SECS");
        unsafe { crate::test_utils::set_var_serial("ASTRA_EDGE_HEARTBEAT_SECS", "1") };
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default", None,
        )
        .unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/auth/login"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user_id":"same-owner", "access_token":"saved-access", "refresh_token":"saved-refresh"
            }))).expect(2).mount(&server).await;
        let initial = Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok":true})))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/agents/edge/heartbeat"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "ok":true,"user_id":"same-owner","edge_id":"edge", "edge_agent_id":"edge",
                "unresolved_request_ids":[],"replay_policy":"durable_result_reconciliation_required"
            })))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let mut state = crate::cli::session::session_state::SessionState::default();
        let mut heartbeat = None;
        do_login_for_session(
            &api,
            None,
            "user",
            "password",
            &mut state,
            true,
            &mut heartbeat,
        )
        .await
        .unwrap();
        assert!(state.agent_spawner.is_some());
        let old_task = heartbeat.as_ref().unwrap().id();
        drop(initial);
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
        let error = do_login_for_session(
            &api,
            None,
            "user",
            "password",
            &mut state,
            true,
            &mut heartbeat,
        )
        .await
        .unwrap_err();
        assert!(error.starts_with("Signed in, but"));
        assert!(state.agent_spawner.is_some());
        assert_eq!(heartbeat.as_ref().unwrap().id(), old_task);
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                if server
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .any(|request| request.url.path() == "/agents/edge/heartbeat")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("same-owner registration failure must not stop heartbeats");
        crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn rejected_password_registration_keeps_failure_context_and_heartbeat() {
        let _creds = crate::tests::isolate_credentials();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/register"))
            .respond_with(
                ResponseTemplate::new(409).set_body_json(json!({"detail":"account exists"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let mut state = crate::cli::session::session_state::SessionState::default();
        let mut heartbeat = Some(tokio::spawn(std::future::pending::<()>()));
        let old_id = heartbeat.as_ref().unwrap().id();
        let error = do_register_for_session(
            &api,
            None,
            ("user", "password"),
            "user@example.test",
            &mut state,
            true,
            &mut heartbeat,
        )
        .await
        .unwrap_err();
        assert!(error.starts_with("Register failed:"));
        assert_eq!(heartbeat.as_ref().unwrap().id(), old_id);
        assert!(!heartbeat.as_ref().unwrap().is_finished());
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn rejected_password_login_preserves_existing_heartbeat() {
        let _creds = crate::tests::isolate_credentials();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/login"))
            .respond_with(
                ResponseTemplate::new(401).set_body_json(json!({"detail":"invalid login"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let mut state = crate::cli::session::session_state::SessionState::default();
        let mut heartbeat = Some(tokio::spawn(std::future::pending::<()>()));
        let old_id = heartbeat.as_ref().unwrap().id();
        let error = do_login_for_session(
            &api,
            None,
            "user-a",
            "wrong-password",
            &mut state,
            true,
            &mut heartbeat,
        )
        .await
        .expect_err("rejected authentication must retain the existing owner");
        assert!(error.starts_with("Login failed:"));
        assert_eq!(heartbeat.as_ref().unwrap().id(), old_id);
        assert!(!heartbeat.as_ref().unwrap().is_finished());
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;
    }

    #[tokio::test]
    async fn loopback_callback_parser_reads_origin_content_type_and_secret_body() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            let body = r#"{"state":"abc","memoria_connection_key":"secret"}"#;
            let request = format!(
                "POST /callback HTTP/1.1\r\nOrigin: https://thememoria.ai\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(request.as_bytes()).await.unwrap();
        });
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_callback_request(&mut stream).await.unwrap();
        client.await.unwrap();

        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/callback");
        assert_eq!(request.origin.as_deref(), Some("https://thememoria.ai"));
        assert_eq!(request.content_type.as_deref(), Some("application/json"));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request.body).unwrap(),
            json!({"state": "abc", "memoria_connection_key": "secret"})
        );
    }

    #[test]
    fn auth_token_payload_requires_server_issued_user_identity() {
        let Err(missing) =
            parse_auth_tokens(r#"{"access_token":"access","refresh_token":"refresh"}"#)
        else {
            panic!("responses without user_id must not bind local ownership");
        };
        assert!(missing.contains("missing field `user_id`"), "{missing}");

        let Err(blank) = parse_auth_tokens(
            r#"{"user_id":"  ","access_token":"access","refresh_token":"refresh"}"#,
        ) else {
            panic!("blank user_id must not bind local ownership");
        };
        assert_eq!(blank, "missing user_id");
    }

    #[serial_test::serial]
    #[test]
    fn refresh_account_mismatch_is_atomic() {
        let _creds_guard = crate::tests::isolate_credentials();
        let mut creds = load_credentials();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                account_id: Some("account-a".to_string()),
                access_token: Some("access-a".to_string()),
                refresh_token: Some("refresh-a".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let binding = crate::cli::cli_config::cli_utils::legacy_refresh_binding(
            "default",
            &creds.profiles["default"],
        )
        .unwrap()
        .unwrap();
        let mut pair = binding.pair.try_lock().unwrap();
        let error = save_refreshed_profile_tokens(
            "default",
            &creds.profiles["default"],
            &AuthTokenPayload {
                user_id: "account-b".to_string(),
                access_token: "access-b".to_string(),
                refresh_token: "refresh-b".to_string(),
            },
            &binding,
            &mut pair,
        )
        .expect_err("refresh must not move a profile to another account");
        assert!(error.contains("does not match"), "{error}");

        let profile = load_credentials().profiles.remove("default").unwrap();
        assert_eq!(profile.account_id.as_deref(), Some("account-a"));
        assert_eq!(profile.access_token.as_deref(), Some("access-a"));
        assert_eq!(profile.refresh_token.as_deref(), Some("refresh-a"));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn browser_account_switch_converges_new_services_when_old_finalization_is_unconfirmed() {
        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _home = crate::test_utils::HomeGuard::temp();
        let _creds = crate::tests::isolate_credentials();
        let _token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _native = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        unsafe {
            std::env::set_var("ASTRA_EDGE_REGISTRY", "off");
        }
        for broken_journal in [false, true] {
            let server = MockServer::start().await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            super::save_profile_auth_tokens(
                None,
                "alice",
                &AuthTokenPayload {
                    user_id: "alice".into(),
                    access_token: "alice-token".into(),
                    refresh_token: "alice-refresh".into(),
                },
            )
            .unwrap();
            let previous_owner = astra_services::local_owner_scope();
            let mut state = crate::SessionState::default();
            let sid = if broken_journal {
                "old-session-io-failure"
            } else {
                "old-session-memory-unconfirmed"
            };
            state.set_session_id(sid);
            state.journal = Some(astra_services::session_journal::JournalWriter::new(sid).unwrap());
            let journal_path = state.journal.as_ref().unwrap().path().clone();
            state.session_memory_port = Some(
                crate::cli::session::session_startup::session_memory_port_for_authenticated_user(
                    &api, None, "alice",
                )
                .await,
            );
            assert!(state.session_memory_port.is_some());
            let retirement = super::prepare_browser_session_retirement(&mut state).unwrap();
            if broken_journal {
                std::fs::create_dir_all(&journal_path).unwrap();
            }
            Mock::given(method("POST"))
                .and(path("/auth/memoria"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "user_id":"bob", "access_token":"bob-token", "refresh_token":"bob-refresh"
                })))
                .expect(1)
                .mount(&server)
                .await;
            super::do_memoria_login_with_key(&api, None, "synthetic-key")
                .await
                .unwrap();
            let identity = retirement
                .finish_browser(&previous_owner, false, &api)
                .await
                .unwrap();
            assert!(identity.owner_changed);
            let notice = identity
                .retirement_notice
                .as_deref()
                .expect("unconfirmed old finalization must be visible");
            assert!(
                notice.contains("previous account") && notice.contains("resume"),
                "{notice}"
            );
            assert!(
                journal_path.exists(),
                "old session data must remain recoverable"
            );
            super::commit_browser_session_identity(
                &mut state,
                identity.owner_changed,
                &identity.user_id,
            )
            .unwrap();
            let prepared = super::prepare_browser_session_login(&api, None, false)
                .await
                .unwrap();
            let completed = super::commit_browser_session_login(prepared, &mut state);
            completed.registration.unwrap();
            assert_eq!(
                crate::cli::cli_config::cli_utils::cli_account_id().as_deref(),
                Some("bob")
            );
            assert_eq!(state.ingestion_user_id.as_deref(), Some("bob"));
            assert!(state.session_memory_port.is_some());
            assert!(state.agent_spawner.is_some());
            assert!(
                server
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .all(|r| !r.url.path().ends_with("/memory/finalize")),
                "B's bearer must never finalize A's session"
            );
            if broken_journal {
                std::fs::remove_dir(&journal_path).unwrap();
            }
            server.verify().await;
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn browser_login_does_not_stop_a_running_local_shell() {
        let temp = crate::tests::test_temp_dir();
        let mut state = crate::cli::session::session_state::SessionState::default();
        state.background_tasks = crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
            temp.path().join("tasks"),
        );
        let task = state
            .background_tasks
            .spawn_shell("sleep 30", "still running")
            .await;
        let error = super::begin_browser_session_login(&mut state)
            .await
            .unwrap_err();
        assert!(error.contains("still running"), "{error}");
        assert_eq!(state.background_tasks.running_count(), 1);
        assert!(state.background_tasks.get(&task).is_some());
        state
            .background_tasks
            .kill_all_and_wait(Duration::from_secs(3))
            .await;
        assert!(super::ensure_authentication_can_rebind(&state).is_ok());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn login_account_change_closes_old_owner_session_before_rebinding() {
        let (_sessions_dir, _journal_guard) = crate::tests::isolated_sessions_dir();
        let _creds_guard = crate::tests::isolate_credentials();
        let _token_guard = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _home = crate::test_utils::HomeGuard::temp();
        let _state_root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _identity_guard =
            crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
                "default", None,
            )
            .unwrap();
        let old_owner = astra_services::local_owner_scope();
        let session_id = "account-transition-session";
        let writer = astra_services::session_journal::JournalWriter::new(session_id).unwrap();
        writer
            .append(
                &astra_services::session_journal::JournalEvent::session_start(
                    Some(session_id),
                    Some("model-a"),
                ),
            )
            .unwrap();
        let mut state = crate::cli::session::session_state::SessionState::default();
        state.set_session_id(session_id);
        state.journal = Some(writer);
        state.turn = 1;
        state.ingestion_user_id = Some("account-a".into());
        let hub = std::sync::Arc::new(
            astra_runtime::observability::ObservabilityHub::with_storage(
                astra_runtime_env::local_state_root().join("observability"),
            ),
        );
        for (account, total_queries) in [
            ("anonymous", 11111),
            ("account-a", 11111),
            ("account-b", 22222),
        ] {
            let mut profile = hub.profiles().get_profile(account);
            profile.stats.total_queries = total_queries;
            hub.profiles().update_profile(profile);
        }
        state.observability_hub = Some(hub);
        state.runtime_config.memory.retrieval_top_k = 42;
        state.model = Some(
            crate::cli::session::session_state::SessionModelChoice::Selected(
                crate::cli::session::session_runtime::ServerModelSelection {
                    name: "model-a(thinking:high)".into(),
                    offering_id: "owner-a-offering".into(),
                    context_window: Some(8192),
                    pricing: Some(astra_services::models::PricingData::default()),
                },
            ),
        );

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/login"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user_id": "account-b",
                "access_token": "access-b",
                "refresh_token": "refresh-b"
            })))
            .expect(2)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

        mount_edge_registration(&server).await;
        let mut heartbeat = Some(tokio::spawn(std::future::pending::<()>()));
        let old_heartbeat = heartbeat.as_ref().unwrap().abort_handle();
        let epoch = state.session_attachment_epoch;
        let error = do_login_for_session(
            &api,
            None,
            "user-b",
            "password",
            &mut state,
            false,
            &mut heartbeat,
        )
        .await
        .unwrap_err();
        assert!(error.contains("Alt+U"), "{error}");
        assert_eq!(state.session_attachment_epoch, epoch);
        assert_eq!(state.session_id.as_deref(), Some(session_id));
        assert_eq!(astra_services::local_owner_scope(), old_owner);

        let token = do_login_for_session(
            &api,
            None,
            "user-b",
            "password",
            &mut state,
            true,
            &mut heartbeat,
        )
        .await
        .unwrap();
        assert!(old_heartbeat.is_finished());
        let requests = server.received_requests().await.unwrap();
        let registration = requests
            .iter()
            .find(|request| request.url.path() == "/agents/edge")
            .unwrap();
        assert_eq!(registration.headers["authorization"], "Bearer access-b");
        crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;

        assert_eq!(token, "access-b");
        assert_eq!(state.ingestion_user_id.as_deref(), Some("account-b"));
        assert_eq!(
            serde_json::to_value(&state.runtime_config).unwrap(),
            serde_json::to_value(astra_config::RuntimeConfig::load()).unwrap()
        );
        assert_eq!(state.model.as_deref(), Some("model-a(thinking:high)"));
        assert!(state.model.as_ref().unwrap().offering_id().is_none());
        assert!(state.model.as_ref().unwrap().pricing().is_none());
        assert!(state.session_id.is_none());
        assert_ne!(astra_services::local_owner_scope(), old_owner);
        let old_events =
            astra_services::session_journal::read_journal_for_owner(&old_owner, session_id)
                .unwrap();
        assert!(old_events.iter().any(|event| {
            event.event_type == astra_services::session_journal::JournalEventType::SessionEnd
        }));
        assert_eq!(
            load_credentials().profiles["default"].account_id.as_deref(),
            Some("account-b")
        );
        assert!(state.agent_spawner.is_some());

        // Preserve actual credentials and disk profiles, but discard process/session state.
        let fresh_id = format!("cold-profile-{}", uuid::Uuid::new_v4());
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"session_id":fresh_id})))
            .expect(1)
            .mount(&server)
            .await;
        crate::cli::slash::slash_state::start_fresh_session(&api, None, &token, &mut state)
            .await
            .unwrap();
        let expected = serde_json::to_value(&state.runtime_config).unwrap();
        let expected_version = state.config_version_id.clone();
        assert_eq!(
            serde_json::to_value(&state.runtime_config).unwrap(),
            serde_json::to_value(astra_config::RuntimeConfig::load()).unwrap()
        );
        assert!(
            astra_services::session_workspace::read_workspace(&fresh_id)
                .unwrap()
                .tuned_config_json
                .is_none()
        );
        let active = astra_turn_core::active_conversation::ActiveConversation::empty(
            &crate::cli::cli_config::cli_utils::cli_user_id(),
            &fresh_id,
        )
        .unwrap();
        let commit = active
            .prepare_commit(
                1,
                state.config_version_id.clone(),
                vec![
                    json!({"role":"user","content":"question"}),
                    json!({"role":"assistant","content":"answer"}),
                ],
            )
            .unwrap();
        assert_eq!(commit.next.cursor().owner_id, "account-b");
        Mock::given(method("POST"))
            .and(path(format!("/sessions/{fresh_id}/resume")))
            .and(wiremock::matchers::header(
                "authorization",
                "Bearer access-b",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                astra_services::session_restore::RestoredSession {
                    session_id: fresh_id.clone(),
                    turn_count: 1,
                    restored_from_cloud: true,
                    resume_bundle: Some(astra_turn_types::ResumeBundleV1 {
                        schema_version: astra_turn_types::RESUME_BUNDLE_SCHEMA_VERSION,
                        cursor: commit.next.cursor().clone(),
                        source: astra_turn_types::ResumeSourceV1::CanonicalJournal,
                        conversation_messages: commit.next.messages().to_vec(),
                        materialized_conversation_root_hash: None,
                        degraded_reasons: Vec::new(),
                        repair_actions: Vec::new(),
                        projections: Default::default(),
                    }),
                    ..Default::default()
                },
            ))
            .expect(1)
            .mount(&server)
            .await;
        state
            .journal
            .as_ref()
            .unwrap()
            .append(
                &astra_services::session_journal::JournalEvent::turn(
                    Some(&fresh_id),
                    1,
                    state.model.as_deref(),
                    "question",
                    "answer",
                    0,
                    0,
                    0,
                    0,
                )
                .with_conversation_commit(commit.commit),
            )
            .unwrap();
        state.prepare_for_session_rebind().await;
        drop(state);
        crate::cli::cli_config::cli_utils::install_cli_profile_identity("default", None).unwrap();
        crate::cli::cli_config::cli_utils::configure_cli_profile_identity(
            None,
            crate::cli::cli_config::cli_utils::CliProfileIdentityAdmission::RequireBoundAccount,
        )
        .unwrap();
        let mut restarted = crate::cli::session::session_runtime::initialize_session_state(
            None,
            None,
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(
            serde_json::to_value(&restarted.runtime_config).unwrap(),
            expected
        );
        assert_eq!(restarted.ingestion_user_id.as_deref(), Some("account-b"));
        {
            let obs = restarted
                .observability_session
                .as_ref()
                .unwrap()
                .read()
                .unwrap();
            assert_eq!(obs.user_id, "account-b");
            assert_eq!(obs.profile.user_id, "account-b");
            assert_eq!(obs.profile.stats.total_queries, 22222);
            assert_eq!(serde_json::to_value(&obs.config).unwrap(), expected);
        }
        // Missing ingestion metadata must not change the installed account authority.
        restarted.ingestion_user_id = None;
        crate::cli::slash::slash_session::restore_session_into_state(
            &fresh_id,
            None,
            &api,
            &mut restarted,
        )
        .await
        .unwrap();
        assert_eq!(
            serde_json::to_value(&restarted.runtime_config).unwrap(),
            expected
        );
        assert_eq!(restarted.config_version_id, expected_version);
        {
            let obs = restarted
                .observability_session
                .as_ref()
                .unwrap()
                .read()
                .unwrap();
            assert_eq!(obs.user_id, "account-b");
            assert_eq!(obs.profile.user_id, "account-b");
            assert_eq!(obs.profile.stats.total_queries, 22222);
            assert_eq!(serde_json::to_value(&obs.config).unwrap(), expected);
        }
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn same_owner_login_rebuilds_missing_runtime_without_resetting_session() {
        let _creds_guard = crate::tests::isolate_credentials();
        let _home = crate::test_utils::HomeGuard::temp();
        let _state_root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _identity_guard =
            crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
                "default",
                Some("account-a"),
            )
            .unwrap();
        let owner = astra_services::local_owner_scope();
        let mut state = crate::cli::session::session_state::SessionState::default();
        state.set_session_id("same-owner-session");
        state.runtime_config.memory.retrieval_top_k = 42;
        state.config_version_id = Some("same-owner-config".into());
        let saved = serde_json::to_value(&state.runtime_config).unwrap();
        assert!(state.agent_spawner.is_none());

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/login"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user_id": "account-a",
                "access_token": "access-new",
                "refresh_token": "refresh-new"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

        mount_edge_registration(&server).await;
        let mut heartbeat = None;
        let token = do_login_for_session(
            &api,
            None,
            "user-a",
            "password",
            &mut state,
            false,
            &mut heartbeat,
        )
        .await
        .unwrap();
        crate::cli::edge_lifecycle::stop_heartbeat(&mut heartbeat).await;

        assert_eq!(token, "access-new");
        assert_eq!(serde_json::to_value(&state.runtime_config).unwrap(), saved);
        assert_eq!(
            state.config_version_id.as_deref(),
            Some("same-owner-config")
        );
        assert_eq!(astra_services::local_owner_scope(), owner);
        assert_eq!(state.session_id.as_deref(), Some("same-owner-session"));
        assert!(state.agent_spawner.is_some());
    }

    #[tokio::test]
    async fn registration_does_not_create_an_account_when_owner_change_is_blocked() {
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let mut state = crate::cli::session::session_state::SessionState::default();
        let error = super::do_register_for_session(
            &api,
            None,
            ("user", "password"),
            "user@example.invalid",
            &mut state,
            false,
            &mut None,
        )
        .await
        .unwrap_err();
        assert!(error.contains("Alt+U"), "{error}");
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[test]
    fn auth_error_predicates_distinguish_provider_from_session() {
        let provider_msg = "LLM provider authentication failed";
        assert!(is_llm_provider_auth_error(provider_msg));
        assert!(!is_auth_error(provider_msg));

        let prefixed = "[auth] LLM provider rejected request: 401";
        assert!(is_llm_provider_auth_error(prefixed));
        assert!(!is_auth_error(prefixed));

        let session_msg =
            "API Error (401): Could not validate credentials\n  Hint: Session expired — try /login";
        assert!(!is_llm_provider_auth_error(session_msg));
        assert!(is_auth_error(session_msg));

        let unrelated_401 = "GitHub API Error: 401 Unauthorized";
        assert!(!is_llm_provider_auth_error(unrelated_401));
        assert!(
            !is_auth_error(unrelated_401),
            "generic upstream 401s must not be reported as Astra session expiry"
        );
    }

    #[serial_test::serial]
    #[test]
    fn clear_profile_auth_clears_tokens_and_last_session() {
        let _creds_guard = crate::tests::isolate_credentials();
        let mut creds = load_credentials();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                access_token: Some("tok".to_string()),
                refresh_token: Some("ref".to_string()),
                last_session_id: Some("sess-live".to_string()),
                memoria_api_key: Some("mem".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        clear_profile_auth(None).unwrap();

        let creds = load_credentials();
        let profile = &creds.profiles["default"];
        assert_eq!(profile.access_token, None);
        assert_eq!(profile.refresh_token, None);
        assert_eq!(profile.last_session_id, None);
        assert_eq!(profile.memoria_api_key.as_deref(), Some("mem"));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn regular_login_uses_internal_endpoint() {
        let _creds_guard = crate::tests::isolate_credentials();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/login"))
            .and(body_json(json!({
                "username": "astra-user",
                "password": "astra-pass"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user_id": "astra-user-id",
                "access_token": "internal-access",
                "refresh_token": "internal-refresh"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let token = do_login(&api, None, "astra-user", "astra-pass")
            .await
            .unwrap();

        assert_eq!(token, "internal-access");
        let creds = load_credentials();
        let profile = &creds.profiles["default"];
        assert_eq!(profile.username.as_deref(), Some("astra-user"));
        assert_eq!(profile.access_token.as_deref(), Some("internal-access"));
        assert_eq!(profile.refresh_token.as_deref(), Some("internal-refresh"));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn memoria_login_sends_key_once_and_does_not_persist_it() {
        let _creds_guard = crate::tests::isolate_credentials();
        let mut creds = load_credentials();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                memoria_api_key: Some("legacy-key".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/memoria"))
            .and(body_json(json!({"connection_key": "scoped-key"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user_id": "memoria-user-id",
                "access_token": "astra-access",
                "refresh_token": "astra-refresh",
                "memory_access": "read_only",
                "granted_scopes": ["identity:read", "memory:read"]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let token = do_memoria_login_with_key(&api, None, "scoped-key")
            .await
            .unwrap();

        assert_eq!(token, "astra-access");
        let creds = load_credentials();
        let profile = &creds.profiles["default"];
        assert_eq!(profile.account_id.as_deref(), Some("memoria-user-id"));
        assert_eq!(profile.username.as_deref(), Some("memoria"));
        assert_eq!(profile.memoria_api_key, None);
    }
}
