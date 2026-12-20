//! Edge registration and heartbeat. See `docs/design/edge-runtime-tool-boundary.md`.

use std::cell::Cell;
pub(crate) mod native_delivery;
pub(crate) mod provider_interaction;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use crate::cli::chat_stream::{try_edge_executor_instance_id_typed, workspace_identity};
use crate::cli::session::session_runtime::{attempt_token_refresh, current_access_token};
use astra_thin_client::edge::edge_runtime_environment_capabilities;
use astra_thin_client::{
    EdgeHeartbeatRequest, EdgeHeartbeatResponse, EdgeRegisterRequest, ThinClient, ThinClientError,
};

/// Maximum number of completed request IDs to track for deduplication.
const MAX_COMPLETED_REQUEST_IDS: usize = 256;
const EDGE_REGISTER_TIMEOUT: Duration = Duration::from_secs(15);

/// Process-scoped edge lifecycle state shared by the heartbeat loop and all
/// edge-side SSE hosts within this CLI process.
#[derive(Default)]
struct EdgeLifecycleContext {
    completed_request_ids: Mutex<VecDeque<String>>,
    pending_tool_requests: AtomicU32,
    last_reconciliation_signature: Mutex<Option<HeartbeatReconciliationSignature>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct HeartbeatReconciliationSignature {
    replay_policy: astra_thin_client::EdgeHeartbeatReplayPolicy,
    unresolved_request_ids: Vec<String>,
}

impl EdgeLifecycleContext {
    fn record_completed_request(&self, request_id: String) {
        if let Ok(mut ids) = self.completed_request_ids.lock() {
            if ids.len() >= MAX_COMPLETED_REQUEST_IDS {
                ids.pop_front();
            }
            ids.push_back(request_id);
        }
    }

    fn completed_request_ids_snapshot(&self) -> Vec<String> {
        self.completed_request_ids
            .lock()
            .map(|ids| ids.iter().cloned().collect())
            .unwrap_or_default()
    }

    fn inc_pending_tool_requests(&self) {
        self.pending_tool_requests.fetch_add(1, Ordering::AcqRel);
    }

    fn dec_pending_tool_requests(&self) {
        let _ =
            self.pending_tool_requests
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |val| {
                    if val > 0 { Some(val - 1) } else { None }
                });
    }

    fn pending_tool_request_count(&self) -> u32 {
        self.pending_tool_requests.load(Ordering::Acquire)
    }

    fn reconciliation_changed(&self, response: &EdgeHeartbeatResponse) -> bool {
        let mut unresolved_request_ids = response.unresolved_request_ids.clone();
        unresolved_request_ids.sort();
        unresolved_request_ids.dedup();
        let next = response
            .requires_reconciliation()
            .then_some(HeartbeatReconciliationSignature {
                replay_policy: response.replay_policy,
                unresolved_request_ids,
            });
        let Ok(mut previous) = self.last_reconciliation_signature.lock() else {
            // A poisoned diagnostics lock must not hide a correctness warning.
            return next.is_some();
        };
        if *previous == next {
            return false;
        }
        *previous = next;
        previous.is_some()
    }

    fn jitter(&self, delay: Duration) -> Duration {
        // Per-call entropy from the wall clock's nanosecond residue. The previous
        // shape used `self.jitter_clock.elapsed().as_millis() % 500`, which was
        // deterministic at any heartbeat period that's a multiple of 500ms (e.g.
        // the default 120s) — the modulo always landed on 0, defeating the
        // thundering-herd mitigation it was meant to provide.
        //
        // SystemTime is good enough here: we only need ~9 bits of entropy and
        // the cost is one syscall. Deliberately not introducing a `rand`
        // dependency just for jitter.
        //
        // We also mix in a per-thread monotonic counter so that jitter varies
        // even on platforms where the OS clock has coarse resolution (e.g.
        // macOS returns subsec_nanos in multiples of 1000).
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos() as u64)
            .unwrap_or(0);
        let seq = JITTER_SEQ.with(|c| {
            let v = c.get();
            c.set(v.wrapping_add(1));
            v
        });
        let jitter_ms = (nanos ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15)) % 500;
        delay + Duration::from_millis(jitter_ms)
    }

    #[cfg(test)]
    fn reset_for_test(&self) {
        if let Ok(mut ids) = self.completed_request_ids.lock() {
            ids.clear();
        }
        self.pending_tool_requests.store(0, Ordering::Relaxed);
        if let Ok(mut signature) = self.last_reconciliation_signature.lock() {
            *signature = None;
        }
    }
}

static EDGE_LIFECYCLE: std::sync::LazyLock<EdgeLifecycleContext> =
    std::sync::LazyLock::new(EdgeLifecycleContext::default);

fn edge_lifecycle() -> &'static EdgeLifecycleContext {
    &EDGE_LIFECYCLE
}

/// Record a recently completed tool request ID for heartbeat dedup.
pub(crate) fn record_completed_request(request_id: String) {
    edge_lifecycle().record_completed_request(request_id);
}

fn completed_request_ids_snapshot() -> Vec<String> {
    edge_lifecycle().completed_request_ids_snapshot()
}

pub(crate) struct PendingToolRequestGuard<'a> {
    ctx: &'a EdgeLifecycleContext,
}

impl PendingToolRequestGuard<'static> {
    pub(crate) fn acquire() -> Self {
        let ctx = edge_lifecycle();
        ctx.inc_pending_tool_requests();
        Self { ctx }
    }
}

impl Drop for PendingToolRequestGuard<'_> {
    fn drop(&mut self) {
        self.ctx.dec_pending_tool_requests();
    }
}

/// When `ASTRA_EDGE_REGISTRY` is `0`, `false`, or `off`, skip register and heartbeat.
pub fn edge_cloud_registry_enabled() -> bool {
    !matches!(
        std::env::var("ASTRA_EDGE_REGISTRY").as_deref(),
        Ok("0") | Ok("false") | Ok("off")
    )
}

// ── backoff helpers ────────────────────────────────────────────────────────

// Per-thread counter to ensure jitter varies even when the OS clock has
// coarse resolution (e.g. macOS `subsec_nanos()` always returns multiples of
// 1000, making `nanos % 500` a constant zero).
thread_local! {
    static JITTER_SEQ: Cell<u64> = const { Cell::new(0) };
}

/// Returns `delay_secs` with a random jitter in [0, 500] ms.
pub(crate) fn jitter(delay: Duration) -> Duration {
    edge_lifecycle().jitter(delay)
}

/// Exponential backoff sequence with jitter, capped at 30 s.
fn backoff_delay(consecutive_failures: u32) -> Duration {
    let base: u64 = match consecutive_failures {
        0 => 1,
        1 => 2,
        2 => 4,
        3 => 8,
        4 => 16,
        _ => 30,
    };
    jitter(Duration::from_secs(base))
}

/// Determine heartbeat interval from env `ASTRA_EDGE_HEARTBEAT_SECS` (default 120).
/// Returns `None` when set to `0` (heartbeat disabled).
fn heartbeat_period() -> Option<Duration> {
    let secs: u64 = std::env::var("ASTRA_EDGE_HEARTBEAT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(120);
    if secs == 0 {
        None
    } else {
        Some(Duration::from_secs(secs))
    }
}

fn enrich_register_body(body: &mut EdgeRegisterRequest) {
    if body.hostname.is_none() {
        body.hostname = std::env::var("HOSTNAME")
            .ok()
            .or_else(|| std::env::var("COMPUTERNAME").ok());
    }
    if body.worktree_path.is_none()
        && let Ok(cwd) = std::env::current_dir()
    {
        body.worktree_path = cwd.to_str().map(String::from);
    }
}

fn attach_runtime_environment_capabilities(body: &mut EdgeRegisterRequest) {
    let Some(worktree_path) = body.worktree_path.clone() else {
        body.capabilities = None;
        return;
    };
    body.capabilities = Some(edge_runtime_environment_capabilities(
        &body.edge_agent_id,
        worktree_path,
    ));
}

#[derive(Debug)]
pub(crate) enum RegistrationFailure {
    Configuration(String),
    LocalState(astra_runtime_env::MaterializationIdError),
    Request(ThinClientError),
}

impl RegistrationFailure {
    fn into_thin_error(self) -> ThinClientError {
        match self {
            Self::Request(error) => error,
            Self::Configuration(error) => ThinClientError::InvalidInput(error),
            Self::LocalState(error) => ThinClientError::InvalidInput(error.into()),
        }
    }
}

/// How a pre-turn Edge registration failure surfaces at an output boundary.
pub(crate) enum TurnRegistrationError {
    /// Coded, non-retryable local workspace failure; no turn was requested.
    Workspace { code: &'static str, message: String },
    /// Any other failure, rendered as before.
    Other(ThinClientError),
}

impl From<RegistrationFailure> for TurnRegistrationError {
    fn from(failure: RegistrationFailure) -> Self {
        match failure {
            RegistrationFailure::LocalState(error) => Self::Workspace {
                code: error.code(),
                message: error.into(),
            },
            other => Self::Other(other.into_thin_error()),
        }
    }
}

fn interactive_http_registry_enabled() -> Result<bool, RegistrationFailure> {
    if super::runner_terminal_auth::active().is_some() || !edge_cloud_registry_enabled() {
        return Ok(false);
    }
    // The native WebSocket owns both registration and renewal when selected.
    native_delivery::native_collaborators_requested()
        .map(|native| !native)
        .map_err(RegistrationFailure::Configuration)
}

async fn register_interactive_edge_once_classified(
    api: &ThinClient,
    token: &str,
) -> Result<(), RegistrationFailure> {
    if !interactive_http_registry_enabled()? {
        return Ok(());
    }
    register_edge_before_turn(api, token).await
}

/// Preserve coded local failures at each caller's output boundary.
pub(crate) async fn register_edge_before_turn(
    api: &ThinClient,
    token: &str,
) -> Result<(), RegistrationFailure> {
    if !edge_cloud_registry_enabled() {
        return Ok(());
    }
    post_registration(api, token, &registration_body().await?).await
}

async fn registration_body() -> Result<EdgeRegisterRequest, RegistrationFailure> {
    let transport_id = try_edge_executor_instance_id_typed()
        .await
        .map_err(RegistrationFailure::LocalState)?;
    let mut body = EdgeRegisterRequest::new(transport_id);
    enrich_register_body(&mut body);
    if let Some(worktree_path) = body.worktree_path.as_deref() {
        body.materialization_id = Some(
            workspace_identity(Path::new(worktree_path))
                .await
                .map_err(RegistrationFailure::LocalState)?,
        );
    }
    attach_runtime_environment_capabilities(&mut body);
    Ok(body)
}

async fn post_registration(
    api: &ThinClient,
    token: &str,
    body: &EdgeRegisterRequest,
) -> Result<(), RegistrationFailure> {
    api.post_agents_edge_register(Some(token), Some(&body.edge_agent_id), body)
        .await
        .map_err(RegistrationFailure::Request)?;
    Ok(())
}

async fn send_heartbeat(
    api: &ThinClient,
    token: &str,
) -> Result<Option<EdgeHeartbeatResponse>, ThinClientError> {
    if !edge_cloud_registry_enabled() {
        return Ok(None);
    }
    let id = try_edge_executor_instance_id_typed()
        .await
        .map_err(|error| ThinClientError::InvalidInput(error.to_string()))?;
    let hb = EdgeHeartbeatRequest {
        edge_agent_id: id.to_string(),
        pending_request_count: edge_lifecycle().pending_tool_request_count(),
        last_seen_request_ids: completed_request_ids_snapshot(),
    };
    let response = api
        .post_agents_edge_heartbeat(Some(token), Some(id), &hb)
        .await?;

    Ok(Some(response))
}

fn spawn_edge_heartbeat(
    api: ThinClient,
    token: String,
    profile: Option<String>,
) -> Option<tokio::task::JoinHandle<()>> {
    let period = heartbeat_period()?;
    Some(tokio::spawn(async move {
        let mut interval = tokio::time::interval(period);
        interval.tick().await; // skip immediate first tick — register just happened
        let mut token = token;
        let mut failures: u32 = 0;
        loop {
            interval.tick().await;
            match send_heartbeat(&api, &token).await {
                Ok(Some(reconciliation)) => {
                    failures = 0;
                    if reconciliation.requires_reconciliation() {
                        if edge_lifecycle().reconciliation_changed(&reconciliation) {
                            tracing::error!(
                                target: "astra.edge.reconnect",
                                unresolved_request_ids = ?reconciliation.unresolved_request_ids,
                                replay_policy = ?reconciliation.replay_policy,
                                "edge heartbeat reported unresolved invocations; automatic tool re-execution is forbidden without durable result evidence"
                            );
                        } else {
                            tracing::trace!(
                                target: "astra.edge.reconnect",
                                unresolved_count = reconciliation.unresolved_request_ids.len(),
                                "edge heartbeat reconciliation state is unchanged"
                            );
                        }
                    } else {
                        edge_lifecycle().reconciliation_changed(&reconciliation);
                    }
                }
                Ok(None) => {
                    failures = 0;
                }
                Err(e) if is_unauthorized(&e) => {
                    if attempt_token_refresh(&api, profile.as_deref()).await
                        && let Some(fresh) = current_access_token(profile.as_deref())
                    {
                        token = fresh;
                        failures = 0;
                    } else {
                        return;
                    }
                }
                Err(_) => {
                    failures += 1;
                    let delay = backoff_delay(failures);
                    tracing::warn!(
                        target: "astra.edge.heartbeat",
                        consecutive_failures = failures,
                        backoff_secs = delay.as_secs_f64(),
                        "heartbeat failed, backing off"
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }))
}

/// Replace the login generation's heartbeat only after authentication commits.
/// Registration must settle before this interactive login can report readiness.
#[cfg(test)]
pub(crate) async fn rebind_after_login(
    api: &ThinClient,
    token: &str,
    profile: Option<&str>,
    heartbeat: &mut Option<tokio::task::JoinHandle<()>>,
    owner_changed: bool,
) -> Result<(), String> {
    rebind_after_login_with_timeout(
        api,
        token,
        profile,
        heartbeat,
        owner_changed,
        EDGE_REGISTER_TIMEOUT,
    )
    .await
}

#[cfg(test)]
async fn rebind_after_login_with_timeout(
    api: &ThinClient,
    token: &str,
    profile: Option<&str>,
    heartbeat: &mut Option<tokio::task::JoinHandle<()>>,
    owner_changed: bool,
    timeout: Duration,
) -> Result<(), String> {
    prepare_login_rebind(heartbeat, owner_changed).await;
    register_after_login_with_timeout(api, token, timeout).await?;
    complete_login_rebind(api, token, profile, heartbeat).await;
    Ok(())
}

pub(crate) async fn prepare_login_rebind(
    heartbeat: &mut Option<tokio::task::JoinHandle<()>>,
    owner_changed: bool,
) {
    // An account switch must retire the previous authority before registration.
    // A same-owner retry keeps its working lease alive until replacement succeeds.
    if owner_changed || !edge_cloud_registry_enabled() {
        stop_heartbeat(heartbeat).await;
    }
}

pub(crate) async fn register_after_login(api: &ThinClient, token: &str) -> Result<(), String> {
    register_after_login_with_timeout(api, token, EDGE_REGISTER_TIMEOUT).await
}

async fn register_after_login_with_timeout(
    api: &ThinClient,
    token: &str,
    timeout: Duration,
) -> Result<(), String> {
    match tokio::time::timeout(
        timeout,
        register_interactive_edge_once_classified(api, token),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => return Err(login_registration_error(&error)),
        Err(_) => {
            tracing::warn!(target: "astra.edge.registration", operation = "login_rebind", failure_kind = "timeout", timeout_secs = timeout.as_secs(), "Edge registration did not settle before the login deadline");
            return Err("Signed in, but local execution registration timed out. Your login is saved; retry /login or restart Astra before chatting.".into());
        }
    }
    Ok(())
}

pub(crate) async fn complete_login_rebind(
    api: &ThinClient,
    token: &str,
    profile: Option<&str>,
    heartbeat: &mut Option<tokio::task::JoinHandle<()>>,
) {
    stop_heartbeat(heartbeat).await;
    if matches!(interactive_http_registry_enabled(), Ok(true)) {
        *heartbeat =
            spawn_edge_heartbeat(api.clone(), token.to_owned(), profile.map(str::to_owned));
    }
}

/// Test fixture: make the current directory's saved checkout binding stale
/// (as after re-cloning at the same path) by changing the persisted witness
/// to another valid identity. Uses the UUID `.checkout` witness when present,
/// otherwise the legacy canonical `.id` owner.
#[cfg(test)]
pub(crate) fn make_current_checkout_binding_stale_for_test() {
    let workspace = std::env::current_dir()
        .and_then(|path| path.canonicalize())
        .expect("current dir");
    let owner = astra_runtime_env::materialization_id_path_in_state(
        &workspace,
        &astra_core::local_state::default_local_state_root(),
    );
    let checkout = owner.with_extension("checkout");
    let witness = if checkout.exists() { checkout } else { owner };
    let mut value = std::fs::read_to_string(&witness).expect("saved witness");
    let last = value.pop().expect("non-empty witness");
    value.push(if last == 'a' { 'b' } else { 'a' });
    std::fs::write(&witness, value).expect("rewrite witness");
}

fn login_registration_error(error: &RegistrationFailure) -> String {
    format!(
        "Signed in, but {} Your login is saved.",
        registration_error("login_rebind", error)
    )
}

fn registration_error(operation: &'static str, error: &RegistrationFailure) -> String {
    // Raw HTTP bodies, URLs and filesystem paths can contain private data.
    let (kind, status, recovery) = match error {
        RegistrationFailure::Configuration(_) => (
            "configuration",
            None,
            "Set ASTRA_NATIVE_COLLABORATORS to true/false or 1/0, then restart Astra.",
        ),
        RegistrationFailure::LocalState(_) => (
            "local_state",
            None,
            "Check that the workspace and local Astra state are writable, then retry /login or restart Astra before chatting.",
        ),
        RegistrationFailure::Request(ThinClientError::Api { status, .. }) => (
            "server",
            Some(status.as_u16()),
            match status.as_u16() {
                403 => "Check your account's workspace access before retrying /login.",
                429 => "Wait for the server's rate limit to clear, then retry /login.",
                _ => {
                    "Retry /login or restart Astra. If the issue persists, check the server registration service."
                }
            },
        ),
        RegistrationFailure::Request(ThinClientError::Http(_)) => (
            "transport",
            None,
            "Check connectivity, then retry /login or restart Astra before chatting.",
        ),
        _ => (
            "response_or_credentials",
            None,
            "Retry /login or restart Astra. If the issue persists, check the server registration service.",
        ),
    };
    tracing::warn!(target: "astra.edge.registration", operation, failure_kind = kind, http_status = status, "Edge registration failed");
    let status = status
        .map(|code| format!(" (HTTP {code})"))
        .unwrap_or_default();
    format!("Astra's local execution registration failed{status}. {recovery}")
}

pub(crate) async fn stop_heartbeat(heartbeat: &mut Option<tokio::task::JoinHandle<()>>) {
    if let Some(task) = heartbeat.take() {
        task.abort();
        let _ = task.await;
    }
}

/// Startup registration is an upsert for this process. Never replay a chat
/// or tool request to repair a missing registration.
pub(crate) async fn register_and_start_heartbeat(
    api: &ThinClient,
    token: &str,
    profile: Option<&str>,
) -> Result<Option<tokio::task::JoinHandle<()>>, String> {
    let startup_error = |error| registration_error("startup", &error);
    if !interactive_http_registry_enabled().map_err(startup_error)? {
        return Ok(None);
    }
    // Freeze identity and capabilities once. A retry only repeats this upsert.
    let register = async {
        let body = registration_body().await.map_err(startup_error)?;
        let mut token = token.to_owned();
        if let Err(error) = post_registration(api, &token, &body).await {
            match &error {
                RegistrationFailure::Request(err) if is_unauthorized(err) => {
                    if !attempt_token_refresh(api, profile).await {
                        return Err(startup_error(error));
                    }
                    token = current_access_token(profile).ok_or_else(|| startup_error(error))?;
                }
                RegistrationFailure::Request(err) if retryable_registration(err) => {
                    tracing::warn!(target: "astra.edge.registration", operation = "startup", "Retrying a transient Edge registration failure");
                    tokio::time::sleep(jitter(Duration::from_millis(100))).await;
                }
                _ => return Err(startup_error(error)),
            }
            post_registration(api, &token, &body)
                .await
                .map_err(startup_error)?;
        }
        Ok::<_, String>(token)
    };
    let token = tokio::time::timeout(EDGE_REGISTER_TIMEOUT, register).await.map_err(|_| {
        tracing::warn!(target: "astra.edge.registration", operation = "startup", failure_kind = "timeout", "Edge registration timed out");
        "Local execution registration timed out. Retry /login or restart Astra before chatting.".to_string()
    })??;
    Ok(spawn_edge_heartbeat(
        api.clone(),
        token,
        profile.map(str::to_owned),
    ))
}

fn retryable_registration(error: &ThinClientError) -> bool {
    match error {
        ThinClientError::Http(error) => error.is_connect(),
        ThinClientError::Api { status, .. } => matches!(status.as_u16(), 500 | 502 | 503 | 504),
        _ => false,
    }
}

/// True when a `ThinClientError` represents a server-side 401.
fn is_unauthorized(err: &ThinClientError) -> bool {
    matches!(
        err,
        ThinClientError::Api { status, .. } if *status == reqwest::StatusCode::UNAUTHORIZED
    )
}

#[cfg(test)]
mod tests {
    use super::{
        EdgeLifecycleContext, PendingToolRequestGuard, attach_runtime_environment_capabilities,
        backoff_delay, completed_request_ids_snapshot, edge_cloud_registry_enabled, edge_lifecycle,
        heartbeat_period, jitter, record_completed_request, register_edge_before_turn,
        send_heartbeat,
    };
    use astra_thin_client::{
        ASTRA_EDGE_ID_HEADER, EdgeHeartbeatReplayPolicy, EdgeHeartbeatResponse,
        EdgeRegisterRequest, ThinClient,
    };
    use serial_test::serial;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use wiremock::matchers::{header_exists, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// `serial_test::serial` on callers avoids concurrent env access from other tests.
    fn env_set(key: &str, value: &str) {
        // SAFETY: only used from `#[serial]` tests in this module.
        unsafe { std::env::set_var(key, value) }
    }

    fn env_remove(key: &str) {
        // SAFETY: only used from `#[serial]` tests in this module.
        unsafe { std::env::remove_var(key) }
    }

    #[test]
    #[serial]
    fn edge_cloud_registry_enabled_respects_env() {
        let prev = std::env::var("ASTRA_EDGE_REGISTRY").ok();
        env_remove("ASTRA_EDGE_REGISTRY");
        assert!(edge_cloud_registry_enabled());
        env_set("ASTRA_EDGE_REGISTRY", "0");
        assert!(!edge_cloud_registry_enabled());
        env_set("ASTRA_EDGE_REGISTRY", "false");
        assert!(!edge_cloud_registry_enabled());
        env_set("ASTRA_EDGE_REGISTRY", "off");
        assert!(!edge_cloud_registry_enabled());
        match &prev {
            Some(v) => env_set("ASTRA_EDGE_REGISTRY", v),
            None => env_remove("ASTRA_EDGE_REGISTRY"),
        }
    }

    #[test]
    #[serial]
    fn heartbeat_period_parsing() {
        let prev = std::env::var("ASTRA_EDGE_HEARTBEAT_SECS").ok();
        env_remove("ASTRA_EDGE_HEARTBEAT_SECS");
        assert_eq!(heartbeat_period(), Some(Duration::from_secs(120)));
        env_set("ASTRA_EDGE_HEARTBEAT_SECS", "0");
        assert_eq!(heartbeat_period(), None);
        env_set("ASTRA_EDGE_HEARTBEAT_SECS", "30");
        assert_eq!(heartbeat_period(), Some(Duration::from_secs(30)));
        match &prev {
            Some(v) => env_set("ASTRA_EDGE_HEARTBEAT_SECS", v),
            None => env_remove("ASTRA_EDGE_HEARTBEAT_SECS"),
        }
    }

    #[tokio::test]
    #[serial]
    async fn register_disabled_skips_http() {
        let prev_reg = std::env::var("ASTRA_EDGE_REGISTRY").ok();
        env_set("ASTRA_EDGE_REGISTRY", "0");
        let api = ThinClient::new("http://127.0.0.1:1", None).expect("url");
        let r = register_edge_before_turn(&api, "token").await;
        assert!(r.is_ok());
        match &prev_reg {
            Some(v) => env_set("ASTRA_EDGE_REGISTRY", v),
            None => env_remove("ASTRA_EDGE_REGISTRY"),
        }
    }

    #[tokio::test]
    #[serial]
    async fn login_rebind_honors_explicit_registry_disable() {
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        env_set("ASTRA_EDGE_REGISTRY", "off");
        let api = ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let mut heartbeat = Some(tokio::spawn(std::future::pending::<()>()));
        let previous = heartbeat.as_ref().unwrap().abort_handle();
        super::rebind_after_login(&api, "token", None, &mut heartbeat, true)
            .await
            .expect("explicit registry disable must not attempt registration");
        assert!(previous.is_finished());
        assert!(
            heartbeat.is_none(),
            "disabled registry must not start a heartbeat"
        );
    }

    #[tokio::test]
    #[serial]
    async fn direct_registration_keeps_noninteractive_policy_with_native_env_present() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _native = crate::test_utils::ProcessEnvGuard::remove("ASTRA_NATIVE_COLLABORATORS");
        env_set("ASTRA_NATIVE_COLLABORATORS", "1");
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok":true})))
            .expect(1)
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        register_edge_before_turn(&api, "token").await.unwrap();
        server.verify().await;
    }

    #[tokio::test]
    #[serial]
    async fn native_mode_never_queues_generic_publications_for_late_delivery() {
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _native = crate::test_utils::ProcessEnvGuard::remove("ASTRA_NATIVE_COLLABORATORS");
        let _period = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_HEARTBEAT_SECS");
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(60)))
            .expect(0)
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        for enabled in ["1", "true"] {
            env_set("ASTRA_NATIVE_COLLABORATORS", enabled);
            assert!(
                super::register_and_start_heartbeat(&api, "token", None)
                    .await
                    .unwrap()
                    .is_none()
            );
            let mut heartbeat = Some(tokio::spawn(std::future::pending::<()>()));
            let previous = heartbeat.as_ref().unwrap().abort_handle();
            for _ in 0..3 {
                tokio::time::timeout(
                    Duration::from_secs(1),
                    super::rebind_after_login(&api, "token", None, &mut heartbeat, false),
                )
                .await
                .unwrap()
                .unwrap();
                assert!(heartbeat.is_none());
            }
            assert!(previous.is_finished());
        }
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "no generic POST may enter a proxy queue, including on re-login"
        );
    }

    #[tokio::test]
    #[serial]
    async fn login_registration_deadline_bounds_stalled_headers_and_body() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let _home = crate::test_utils::HomeGuard::temp();
        let _state_root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        for send_headers in [false, true] {
            for owner_changed in [false, true] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let api =
                    ThinClient::new(&format!("http://{}", listener.local_addr().unwrap()), None)
                        .unwrap();
                let (sent, received) = tokio::sync::oneshot::channel();
                let peer = tokio::spawn(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut buf = [0; 8192];
                    let read = stream.read(&mut buf).await.unwrap();
                    assert!(
                        read > 0,
                        "registration must send request bytes before stalling"
                    );
                    if send_headers {
                        stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{").await.unwrap();
                    }
                    let _ = sent.send(());
                    std::future::pending::<()>().await;
                });
                let mut heartbeat = Some(tokio::spawn(std::future::pending::<()>()));
                let previous = heartbeat.as_ref().unwrap().abort_handle();
                // Keep a generous real dispatch budget. Only advance the
                // virtual clock once the peer has observed the request and
                // (for the body case) delivered headers.
                let mut registration = Box::pin(super::rebind_after_login_with_timeout(
                    &api,
                    "token",
                    None,
                    &mut heartbeat,
                    owner_changed,
                    Duration::from_secs(60),
                ));
                tokio::select! {
                    result = &mut registration => panic!("registration completed before the stalled peer barrier: {result:?}"),
                    ready = tokio::time::timeout(Duration::from_secs(10), received) => ready.expect("peer dispatch barrier").expect("request reached peer"),
                }
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(61)).await;
                let error = registration.await.unwrap_err();
                tokio::time::resume();
                assert!(error.contains("timed out"));
                assert!(error.contains("Your login is saved"));
                assert_eq!(previous.is_finished(), owner_changed);
                assert_eq!(heartbeat.is_none(), owner_changed);
                super::stop_heartbeat(&mut heartbeat).await;
                peer.abort();
                let _ = peer.await;
            }
        }
    }

    #[test]
    fn login_registration_errors_distinguish_local_state_without_disclosing_causes() {
        use super::RegistrationFailure;
        use astra_thin_client::ThinClientError;
        let local = super::login_registration_error(&RegistrationFailure::LocalState(
            String::from("private-path").into(),
        ));
        assert!(local.contains("writable"));
        assert!(!local.contains("private-path"));
        let remote =
            super::login_registration_error(&RegistrationFailure::Request(ThinClientError::Api {
                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                body: "private-response".into(),
            }));
        assert!(remote.contains("server registration service"));
        assert!(!remote.contains("private-response"));
        let auth = super::login_registration_error(&RegistrationFailure::Request(
            ThinClientError::InvalidInput("credential unavailable".into()),
        ));
        assert!(!auth.contains("writable") && !auth.contains("credential unavailable"));
    }

    #[tokio::test]
    #[serial]
    async fn http_mode_registers_and_starts_heartbeat() {
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _native = crate::test_utils::ProcessEnvGuard::remove("ASTRA_NATIVE_COLLABORATORS");
        let _period = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_HEARTBEAT_SECS");
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .and(header_exists("authorization"))
            .and(header_exists(ASTRA_EDGE_ID_HEADER))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;

        let api = ThinClient::new(&server.uri(), None).expect("url");
        let mut heartbeat = super::register_and_start_heartbeat(&api, "test-bearer", None)
            .await
            .unwrap();
        assert!(heartbeat.is_some());
        super::stop_heartbeat(&mut heartbeat).await;

        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        let body: serde_json::Value = serde_json::from_slice(&received[0].body).expect("json body");
        assert!(body.get("edge_agent_id").and_then(|v| v.as_str()).is_some());
        assert!(body.get("capabilities").is_some());
    }

    #[tokio::test]
    #[serial]
    async fn startup_registration_recovers_once_without_masking_a_rejection() {
        use crate::test_utils::ProcessEnvGuard;
        let _registry = ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _native = ProcessEnvGuard::remove("ASTRA_NATIVE_COLLABORATORS");
        let _period = ProcessEnvGuard::remove("ASTRA_EDGE_HEARTBEAT_SECS");
        for (first, second, expected_calls, recovered) in [
            (503, 200, 2, true),
            (503, 503, 2, false),
            (409, 200, 1, false),
            (429, 200, 1, false),
            (403, 200, 1, false),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/agents/edge"))
                .respond_with(ResponseTemplate::new(first).set_body_string("private-upstream-body"))
                .up_to_n_times(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/agents/edge"))
                .respond_with(
                    ResponseTemplate::new(second).set_body_json(serde_json::json!({"ok":true})),
                )
                .mount(&server)
                .await;
            let api = ThinClient::new(&server.uri(), None).unwrap();
            let result = super::register_and_start_heartbeat(&api, "test-token", None).await;
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), expected_calls, "{first} then {second}");
            if requests.len() == 2 {
                assert!(
                    requests[0].body == requests[1].body,
                    "the registration changed on retry"
                );
            }
            if recovered {
                let mut heartbeat = result.unwrap();
                assert!(heartbeat.is_some());
                super::stop_heartbeat(&mut heartbeat).await;
            } else {
                let warning = result.unwrap_err();
                assert!(warning.contains("/login"));
                assert!(warning.contains(&format!("HTTP {first}")));
                assert!(!warning.contains("private-upstream-body"));
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn register_enriches_hostname_from_env() {
        let prev_host = std::env::var("HOSTNAME").ok();
        let prev_reg = std::env::var("ASTRA_EDGE_REGISTRY").ok();
        env_set("HOSTNAME", "unit-test-host");
        env_remove("ASTRA_EDGE_REGISTRY");

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;

        let api = ThinClient::new(&server.uri(), None).expect("url");
        register_edge_before_turn(&api, "t")
            .await
            .expect("register");

        let received = server.received_requests().await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&received[0].body).expect("json body");
        assert_eq!(
            body.get("hostname").and_then(|v| v.as_str()),
            Some("unit-test-host")
        );

        match &prev_host {
            Some(v) => env_set("HOSTNAME", v),
            None => env_remove("HOSTNAME"),
        }
        match &prev_reg {
            Some(v) => env_set("ASTRA_EDGE_REGISTRY", v),
            None => env_remove("ASTRA_EDGE_REGISTRY"),
        }
    }

    // ── backoff / heartbeat tests ───────────────────────────────────────────

    #[test]
    fn backoff_delay_sequence() {
        // Without env jitter overrides, verify base delays are correct.
        // (Jitter adds 0-500ms, so we check the floor.)
        assert!(backoff_delay(0) >= Duration::from_secs(1));
        assert!(backoff_delay(1) >= Duration::from_secs(2));
        assert!(backoff_delay(2) >= Duration::from_secs(4));
        assert!(backoff_delay(3) >= Duration::from_secs(8));
        assert!(backoff_delay(4) >= Duration::from_secs(16));
        assert!(backoff_delay(5) >= Duration::from_secs(30));
        assert!(backoff_delay(100) >= Duration::from_secs(30));
        // Jitter < 500ms
        assert!(backoff_delay(0) < Duration::from_millis(1500));
        assert!(backoff_delay(5) < Duration::from_millis(30500));
    }

    /// Regression: the old jitter implementation used
    /// `(jitter_clock.elapsed().as_millis() % 500)`, which was deterministic
    /// at any heartbeat period that was a multiple of 500ms (the default 120s
    /// landed on `jitter_ms == 0` every cycle). Sample 16 calls and assert at
    /// least two distinct jitter values — a defective constant-jitter would
    /// always return the same one.
    #[test]
    fn jitter_varies_across_calls() {
        let mut samples = std::collections::HashSet::new();
        for _ in 0..16 {
            samples.insert(jitter(Duration::from_secs(0)).as_millis());
            // Spin briefly so SystemTime nanos advance (~µs resolution suffices).
            std::thread::sleep(Duration::from_micros(50));
        }
        assert!(
            samples.len() >= 2,
            "jitter must vary across calls (saw {} unique values)",
            samples.len()
        );
    }

    #[test]
    #[serial]
    fn pending_request_counter() {
        let ctx = edge_lifecycle();
        ctx.pending_tool_requests.store(0, Ordering::Relaxed);
        assert_eq!(ctx.pending_tool_requests.load(Ordering::Relaxed), 0);

        ctx.inc_pending_tool_requests();
        ctx.inc_pending_tool_requests();
        assert_eq!(ctx.pending_tool_requests.load(Ordering::Relaxed), 2);

        ctx.dec_pending_tool_requests();
        assert_eq!(ctx.pending_tool_requests.load(Ordering::Relaxed), 1);

        ctx.dec_pending_tool_requests();
        assert_eq!(ctx.pending_tool_requests.load(Ordering::Relaxed), 0);

        ctx.dec_pending_tool_requests();
        assert_eq!(
            ctx.pending_tool_requests.load(Ordering::Relaxed),
            0,
            "counter must saturate at zero instead of wrapping"
        );
    }

    #[tokio::test]
    #[serial]
    async fn heartbeat_includes_pending_count() {
        env_remove("ASTRA_EDGE_REGISTRY");
        let ctx = edge_lifecycle();
        ctx.pending_tool_requests.store(3, Ordering::Relaxed);

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/agents/edge/heartbeat"))
            .and(header_exists("authorization"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true,
                "user_id": "user-1",
                "edge_id": "transport-1",
                "edge_agent_id": "edge-1",
                "unresolved_request_ids": [],
                "replay_policy": "durable_result_reconciliation_required",
                "ack_request_ids": []
            })))
            .mount(&server)
            .await;

        let api = ThinClient::new(&server.uri(), None).expect("url");
        send_heartbeat(&api, "test-token").await.expect("heartbeat");

        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        let body: serde_json::Value = serde_json::from_slice(&received[0].body).expect("json body");
        assert_eq!(
            body.get("pending_request_count").and_then(|v| v.as_u64()),
            Some(3)
        );
        // last_seen_request_ids present (may be empty or contain prior completions)
        assert!(
            body.get("last_seen_request_ids")
                .and_then(|v| v.as_array())
                .is_some(),
            "heartbeat must include last_seen_request_ids"
        );

        ctx.pending_tool_requests.store(0, Ordering::Relaxed);
    }

    #[test]
    fn heartbeat_reconciliation_requires_durable_identity() {
        let reconciliation = EdgeHeartbeatResponse {
            ok: true,
            user_id: "user-1".to_string(),
            edge_id: "transport-1".to_string(),
            edge_agent_id: "edge-1".to_string(),
            unresolved_request_ids: vec!["invocation-new".to_string()],
            replay_policy: EdgeHeartbeatReplayPolicy::DurableResultReconciliationRequired,
            ack_request_ids: Vec::new(),
        };

        assert_eq!(
            reconciliation.unresolved_request_ids,
            vec!["invocation-new"]
        );
        assert!(reconciliation.requires_reconciliation());
    }

    #[test]
    fn reconciliation_errors_only_when_the_unresolved_state_changes() {
        let ctx = EdgeLifecycleContext::default();
        let unresolved = EdgeHeartbeatResponse {
            ok: true,
            user_id: "user-1".to_string(),
            edge_id: "transport-1".to_string(),
            edge_agent_id: "edge-1".to_string(),
            unresolved_request_ids: vec!["invocation-2".to_string(), "invocation-1".to_string()],
            replay_policy: EdgeHeartbeatReplayPolicy::DurableResultReconciliationRequired,
            ack_request_ids: Vec::new(),
        };

        assert!(ctx.reconciliation_changed(&unresolved));
        assert!(
            !ctx.reconciliation_changed(&EdgeHeartbeatResponse {
                unresolved_request_ids: vec![
                    "invocation-1".to_string(),
                    "invocation-2".to_string()
                ],
                ..unresolved.clone()
            }),
            "ordering-only differences must not amplify the same error"
        );

        let resolved = EdgeHeartbeatResponse {
            unresolved_request_ids: Vec::new(),
            ..unresolved.clone()
        };
        assert!(
            !ctx.reconciliation_changed(&resolved),
            "recovery clears diagnostics state without emitting an error"
        );
        assert!(
            ctx.reconciliation_changed(&unresolved),
            "a recurrence after recovery must be visible"
        );
    }

    #[test]
    #[serial]
    fn completed_request_ids_ring_buffer() {
        let ctx = edge_lifecycle();
        if let Ok(mut ids) = ctx.completed_request_ids.lock() {
            ids.clear();
        }
        for i in 0..300 {
            record_completed_request(format!("req-{i}"));
        }
        let snapshot = completed_request_ids_snapshot();
        assert_eq!(snapshot.len(), 256, "ring buffer caps at 256 entries");
        // Oldest entries evicted
        assert!(!snapshot.contains(&"req-0".to_string()));
        // Newest entries preserved
        assert!(snapshot.contains(&"req-299".to_string()));
    }

    #[test]
    #[serial]
    fn pending_request_guard_decrements_on_drop() {
        let ctx = edge_lifecycle();
        ctx.pending_tool_requests.store(0, Ordering::Relaxed);
        {
            let _guard = PendingToolRequestGuard::acquire();
            assert_eq!(ctx.pending_tool_requests.load(Ordering::Acquire), 1);
        }
        assert_eq!(ctx.pending_tool_requests.load(Ordering::Acquire), 0);
    }

    #[test]
    fn attach_runtime_environment_capabilities_uses_registered_worktree() {
        let mut body = EdgeRegisterRequest::new("edge-test");
        body.worktree_path = Some("/workspace/project".to_string());

        attach_runtime_environment_capabilities(&mut body);

        let capabilities = body.capabilities.expect("runtime capabilities");
        let decoded: astra_runtime_env::RuntimeEnvironmentAdvertisement =
            serde_json::from_value(capabilities.clone())
                .expect("current consumer accepts advertisement");
        assert_eq!(
            decoded.schema_version,
            astra_runtime_env::RuntimeEnvironmentAdvertisement::SCHEMA_VERSION
        );
        assert!(decoded.provider_discovery.is_empty());
        assert_eq!(
            capabilities["binding"]["workspace"]["kind"],
            "edge_workspace"
        );
        assert_eq!(
            capabilities["binding"]["workspace"]["cwd"],
            "/workspace/project"
        );
        assert_eq!(
            capabilities["binding"]["executor"]["executor_id"],
            "edge-test"
        );
        assert_eq!(
            capabilities["binding"]["capabilities"]["runtime"]["runtime_has_shell"],
            true
        );
    }
}
