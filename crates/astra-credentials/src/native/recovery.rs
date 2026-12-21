//! Optional hints kept outside auth.json (older clients reject unknown fields).
//! Neither file authorizes a request. Missing or stale data disables recovery.
use super::*;
use std::{
    sync::LazyLock,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

// The original generation-only marker remains readable. A deadline uses
// wall time because a process-local Instant cannot survive a restart.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Attempt {
    Sent(String),
    Deferred {
        generation: String,
        retry_at: Duration,
    },
}

fn retry_deadline(value: &reqwest::header::HeaderValue, now: Duration) -> Option<Duration> {
    let raw = value.to_str().ok()?.trim();
    if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) {
        return Some(now.saturating_add(Duration::from_secs(raw.parse().unwrap_or(u64::MAX))));
    }
    Some(
        httpdate::parse_http_date(raw)
            .ok()?
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}

#[derive(Serialize, Deserialize)]
pub(super) struct LoginMetadata {
    generation: String,
    lineage: String,
    offline_access: Option<bool>,
    last_refresh_at: Option<i64>,
}

impl NativeSession {
    pub fn same_owner(&self, other: &Self) -> bool {
        self.environment == other.environment
            && self.subject == other.subject
            && self.astra_user_id == other.astra_user_id
            && self.moi_principal_id == other.moi_principal_id
            && self.catalog_user_id == other.catalog_user_id
    }

    pub fn shares_issuer_session(&self, other: &Self) -> bool {
        self.environment.issuer == other.environment.issuer
            && self.subject == other.subject
            && self.session_id == other.session_id
    }
}

impl NativeStore {
    fn read_hint<T: serde::de::DeserializeOwned>(&self, name: &str) -> Option<T> {
        let file = private_open(&self.root.join(name), false).ok()?;
        serde_json::from_reader(file.take(4096)).ok()
    }

    fn write_hint(&self, name: &str, value: &impl Serialize) -> std::io::Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(&self.root)?;
        serde_json::to_writer(file.as_file_mut(), value)?;
        file.as_file().sync_all()?;
        file.persist(self.root.join(name))?;
        sync_auth_directory(&self.root)
    }

    pub(super) fn metadata(&self, session: &NativeSession) -> LoginMetadata {
        self.read_hint::<LoginMetadata>("auth-login.json")
            .filter(|m| m.generation == session.generation && !m.lineage.is_empty())
            .unwrap_or_else(|| LoginMetadata {
                generation: session.generation.clone(),
                lineage: session.generation.clone(),
                offline_access: None,
                last_refresh_at: None,
            })
    }

    pub fn login_lineage(&self, session: &NativeSession) -> String {
        self.metadata(session).lineage
    }

    pub fn login_details(&self, session: &NativeSession) -> (Option<bool>, Option<i64>) {
        let info = self.metadata(session);
        (info.offline_access, info.last_refresh_at)
    }

    // Called only under auth.lock, after successful publication. A failed
    // metadata write cannot roll back a committed login or cause revocation.
    pub(super) fn save_metadata(&self, metadata: &LoginMetadata) {
        if self.write_hint("auth-login.json", metadata).is_err() {
            tracing::warn!("native login metadata could not be saved");
        }
    }

    pub(super) fn new_login(
        &self,
        session: &NativeSession,
        previous: Option<&NativeSession>,
        offline_access: Option<bool>,
    ) -> LoginMetadata {
        // Only the verified browser/device publication path supplies a
        // scope decision (including Some(false) for an online grant).
        // Generic credential replacement starts a new authority.
        let lineage = previous
            .filter(|old| offline_access.is_some() && session.same_owner(old))
            .map(|old| self.login_lineage(old))
            .unwrap_or_else(|| session.generation.clone());
        LoginMetadata {
            generation: session.generation.clone(),
            lineage,
            offline_access,
            last_refresh_at: None,
        }
    }

    pub(super) fn refreshed(&self, session: &NativeSession) -> LoginMetadata {
        LoginMetadata {
            last_refresh_at: unix_now().ok(),
            ..self.metadata(session)
        }
    }

    // Per-environment rotation lock protects this hint across process exits.
    // Only sent, ambiguous attempts are eligible. Legacy pending intents,
    // rejected grants and invalid replacement credentials stay fenced.
    fn attempt_name(session: &NativeSession) -> String {
        format!("refresh-attempt-{}.json", session.environment.key())
    }

    fn retry_clock(&self) -> Duration {
        #[cfg(test)]
        let now = self.retry_now.unwrap_or_else(SystemTime::now);
        #[cfg(not(test))]
        let now = SystemTime::now();
        now.duration_since(UNIX_EPOCH).unwrap_or_default()
    }

    pub(super) fn interrupted_attempt(&self, session: &NativeSession) -> Option<Duration> {
        match self.read_hint::<Attempt>(&Self::attempt_name(session))? {
            Attempt::Sent(generation) if generation == session.generation => Some(Duration::ZERO),
            Attempt::Deferred {
                generation,
                retry_at,
            } if generation == session.generation => Some(retry_at),
            _ => None,
        }
    }

    pub(super) fn check_pending_attempt(
        &self,
        session: &NativeSession,
    ) -> Result<(), CredentialFailure> {
        let retry_at = self
            .interrupted_attempt(session)
            .ok_or(CredentialFailure::RotationInterrupted)?;
        if self.retry_clock() < retry_at {
            return Err(CredentialFailure::RefreshDeferred);
        }
        Ok(())
    }

    pub(super) async fn mark_attempt(
        &self,
        session: &NativeSession,
        active: bool,
        rotation: &std::sync::Arc<File>,
    ) {
        let attempt = active.then(|| Attempt::Sent(session.generation.clone()));
        self.store_attempt(session, attempt, rotation).await;
    }

    async fn store_attempt(
        &self,
        session: &NativeSession,
        attempt: Option<Attempt>,
        rotation: &std::sync::Arc<File>,
    ) {
        let name = Self::attempt_name(session);
        let guard = rotation.clone();
        let result = self
            .blocking(move |store| {
                let _guard = guard;
                if let Some(attempt) = attempt {
                    if store.write_hint(&name, &attempt).is_ok() {
                        return Ok(());
                    }
                    // Never fall back to a stale unrestricted marker when
                    // persisting a server backoff fails.
                    tracing::warn!("native refresh marker write failed; disabling recovery");
                }
                let io = {
                    let path = store.root.join(name);
                    match fs::remove_file(&path) {
                        Ok(()) => sync_auth_directory(&store.root),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                        // If the directory stopped accepting writes, invalidate
                        // the existing private file before releasing the lock.
                        Err(e) => {
                            let file = private_open(&path, true).map_err(|_| e.to_string())?;
                            file.set_len(0).and_then(|_| file.sync_all())
                        }
                    }
                };
                if io.is_err_and(|e| e.kind() != std::io::ErrorKind::NotFound) {
                    return Err("cannot persist recovery marker".into());
                }
                Ok(())
            })
            .await;
        if result.is_err() {
            tracing::warn!("native refresh recovery marker unavailable");
        }
    }
}

#[derive(Deserialize)]
struct Policy {
    issuer: String,
    token_endpoint: String,
    astra_cli_refresh_token_reusable: Option<bool>,
}

pub(super) async fn confirm_reuse(
    store: &NativeStore,
    expected: &NativeSession,
    client: &reqwest::Client,
    rotation: &std::sync::Arc<File>,
) -> Result<(), CredentialFailure> {
    let env = &expected.environment;
    let response = client
        .get(format!(
            "{}/.well-known/openid-configuration?astra_cli_refresh_policy=1",
            env.issuer
        ))
        .header(reqwest::header::CACHE_CONTROL, "no-cache, no-store")
        .timeout(Duration::from_secs(4))
        .send()
        .await
        .map_err(|_| CredentialFailure::NetworkUnavailable)?;
    if !response.status().is_success() {
        return Err(CredentialFailure::NetworkUnavailable);
    }
    let policy: Policy = bounded_json(response)
        .await
        .map_err(|_| CredentialFailure::RotationUnconfirmed)?;
    if policy.issuer != env.issuer || policy.token_endpoint != env.token_endpoint {
        return Err(CredentialFailure::RotationUnconfirmed);
    }
    match policy.astra_cli_refresh_token_reusable {
        Some(true) => Ok(()),
        Some(false) => {
            // Retire only replay eligibility, never the durable pending fence.
            store.mark_attempt(expected, false, rotation).await;
            Err(CredentialFailure::RotationInterrupted)
        }
        // UC omits this field on contention, lookup failure and older versions.
        // Keep the intent fenced without claiming that a new login is required.
        None => Err(CredentialFailure::RotationUnconfirmed),
    }
}

static SETTLING: LazyLock<tokio::sync::watch::Sender<usize>> =
    LazyLock::new(|| tokio::sync::watch::channel(0).0);
pub(super) struct Settlement;
impl Settlement {
    pub(super) fn start() -> Self {
        SETTLING.send_modify(|count| *count += 1);
        Self
    }
}
impl Drop for Settlement {
    fn drop(&mut self) {
        SETTLING.send_modify(|count| *count -= 1);
    }
}

/// Allow a detached rotation to finish when its caller was cancelled.
pub async fn drain_native_refresh(timeout: Duration) {
    let mut count = SETTLING.subscribe();
    let _ = tokio::time::timeout(timeout, count.wait_for(|n| *n == 0)).await;
}

/// A connect failure is safe only before the first possible send. Never
/// repeat an operation on behalf of the caller, only the token exchange.
pub(super) async fn send_refresh(
    store: &NativeStore,
    expected: &NativeSession,
    client: &reqwest::Client,
    mut request: reqwest::Request,
    rotation: &std::sync::Arc<File>,
    diagnostic: &RotationDiagnostic,
) -> Result<reqwest::Response, CredentialFailure> {
    let mut retry = if expected.refresh_pending {
        None
    } else {
        request.try_clone()
    };
    loop {
        diagnostic
            .record("http", "request_started", None, None, None)
            .await;
        match client.execute(request).await {
            Ok(response) if response.status().is_success() => return Ok(response),
            Ok(response) => {
                #[derive(Deserialize)]
                struct OAuthError {
                    error: String,
                }
                let status = response.status();
                let id = response_request_id(&response);
                let transient = status.is_server_error() || status.as_u16() == 429;
                let delay = response.headers().get(reqwest::header::RETRY_AFTER);
                let delayed = delay.is_some();
                let retry_at = delay
                    .filter(|_| transient)
                    .and_then(|v| retry_deadline(v, store.retry_clock()));
                if let Some(retry_at) = retry_at {
                    // Record the deadline before awaiting the response body.
                    store
                        .store_attempt(
                            expected,
                            Some(Attempt::Deferred {
                                generation: expected.generation.clone(),
                                retry_at,
                            }),
                            rotation,
                        )
                        .await;
                }
                let denied = bounded_json::<OAuthError>(response)
                    .await
                    .is_ok_and(|body| body.error == "invalid_grant");
                let rejected = status.as_u16() == 400 && denied;
                if denied || !transient {
                    store.mark_attempt(expected, false, rotation).await;
                }
                diagnostic
                    .record(
                        "http",
                        if rejected {
                            "grant_rejected"
                        } else {
                            "outcome_unknown"
                        },
                        Some(status.as_u16()),
                        id.as_deref(),
                        None,
                    )
                    .await;
                if rejected {
                    return Err(log_rotation_failure(CredentialFailure::RotationRejected));
                }
                if !denied && retry_at.is_some() {
                    return Err(CredentialFailure::RefreshDeferred);
                }
                if denied || !transient || delayed {
                    break;
                }
            }
            Err(error) if error.is_connect() && retry.is_some() => {
                diagnostic
                    .record(
                        "http",
                        "connect_failed",
                        None,
                        None,
                        Some(&transport_cause(error)),
                    )
                    .await;
                store.mark_attempt(expected, false, rotation).await;
                clear_unsent_rotation(store, expected, rotation, diagnostic).await?;
                diagnostic
                    .record(
                        "settled",
                        "connection_failure_preserved_session",
                        None,
                        None,
                        None,
                    )
                    .await;
                return Err(log_rotation_failure(CredentialFailure::NetworkUnavailable));
            }
            Err(error) => {
                let reason = if error.is_timeout() {
                    "request_timeout"
                } else {
                    "transport_failed"
                };
                diagnostic
                    .record("http", reason, None, None, Some(&transport_cause(error)))
                    .await;
            }
        }
        let Some(next) = retry.take() else { break };
        match confirm_reuse(store, expected, client, rotation).await {
            Ok(()) => {}
            Err(CredentialFailure::RotationInterrupted) => {
                return Err(log_rotation_failure(CredentialFailure::RotationInterrupted));
            }
            Err(_) => break,
        }
        let current = store.credential_current(false).await?;
        if current.generation != expected.generation
            || !current.same_owner(expected)
            || current.workspace_id != expected.workspace_id
            || current.role_id != expected.role_id
            || !current.refresh_pending
        {
            return Err(CredentialFailure::AccountChanged);
        }
        diagnostic
            .record("http", "retry_reusable_grant", None, None, None)
            .await;
        request = next;
    }
    Err(log_rotation_failure(CredentialFailure::RotationUnconfirmed))
}
