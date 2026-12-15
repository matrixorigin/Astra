//! Local provider execution under one durable installation owner. Configuration
//! and credentials stay local; only public bindings and bounded response custody
//! leave this boundary.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;

use astra_credentials::{
    LocalCredentialRef, LocalModelConfig, LocalModelConfigLease, LocalModelConfigStore,
    LocalSecretStore, ResolvedLocalCredential,
};
use astra_inference_adapter::transport::{
    DeliveryEvidence, ExecutionLimits, ExecutionStatus, ExecutionTerminal, ProviderEvent,
    ProviderTransport, ResponseMode, provider_headers,
};
use astra_inference_adapter::{ExactProviderRequest, ProviderProtocol, RequestIdentity};
use astra_turn_types::runner_inference::*;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, Notify, RwLock, Semaphore, broadcast, mpsc};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub use crate::inference_journal::{InferenceHostError, RetainedTerminal};
use crate::inference_journal::{InferenceJournal, JournalRecord, RecordState};

const MAX_BINDINGS: usize = 256;
const MAX_ACTIVE: usize = RUNNER_INFERENCE_MAX_ACTIVE_ATTEMPTS;
const RESPONSE_OVERHEAD_RESERVE: usize = 64 * 1024;

/// Provisional preview events are intentionally disposable.  A bounded
/// broadcast keeps a slow/reconnecting Server from applying backpressure to
/// provider I/O or terminal custody.  Sequence gaps are observable by the
/// protocol consumer and the durable terminal remains the recovery boundary.
pub const INFERENCE_PREVIEW_CHANNEL_CAPACITY: usize = 32;
/// Keep each preview payload within the normal response-chunk budget.  The
/// complete provider event is still retained for canonical custody; an
/// oversized event is simply represented by a sequence gap in the preview.
const INFERENCE_PREVIEW_EVENT_BYTES: usize = RUNNER_INFERENCE_CHUNK_BYTES;

/// One normalized provider event for live, provisional Runner progress.
///
/// This value is never persisted and is not response/usage authority.  It is
/// keyed by the immutable attempt identity so a shared host cannot mix
/// sessions or users in a consumer, even when several attempts are active.
#[derive(Clone, PartialEq, Eq)]
pub struct InferencePreview {
    pub attempt: RunnerInferenceAttemptIdentity,
    pub sequence: u64,
    pub event: Option<RunnerInferenceProviderEvent>,
}

impl std::fmt::Debug for InferencePreview {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InferencePreview")
            .field("attempt_id", &self.attempt.attempt_id)
            .field("sequence", &self.sequence)
            .field("event", &self.event)
            .finish()
    }
}

#[cfg(all(test, unix))]
#[path = "inference_tests.rs"]
mod tests;

pub struct InferenceOwner {
    pub deployment_identity: String,
    pub user_id: String,
    pub runner_id: RunnerInferenceId,
}

impl std::fmt::Debug for InferenceOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InferenceOwner(<authenticated local scope>)")
    }
}

/// A conservative authenticated clock observation. The round-trip bound is
/// subtracted from grant lifetime; reconnect cannot extend an absolute grant.
#[derive(Clone, Copy, Debug)]
pub struct GrantClock {
    server_unix_ms: u64,
    observed: Instant,
    continuous_observed: Duration,
    #[cfg(test)]
    simulated_suspend: Duration,
    uncertainty: Duration,
}

#[derive(Clone, Copy)]
pub(crate) struct GrantClockObservation {
    instant: Instant,
    continuous: Option<Duration>,
}

impl GrantClockObservation {
    pub(crate) fn now() -> Self {
        Self {
            instant: Instant::now(),
            continuous: continuous_time(),
        }
    }
}

/// Unlike `Instant` on Apple platforms, these monotonic clocks include sleep.
/// They are independent of wall-clock/NTP adjustments. Unsupported/failed
/// clocks cannot authorize a new grant or retirement evidence.
fn continuous_time() -> Option<Duration> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        #[cfg(target_os = "linux")]
        let id = libc::CLOCK_BOOTTIME;
        #[cfg(target_os = "macos")]
        let id = libc::CLOCK_MONOTONIC_RAW;
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `time` is a valid writable timespec, and `id` is the
        // platform's supported suspend-inclusive monotonic clock.
        if unsafe { libc::clock_gettime(id, &mut time) } != 0
            || !(0..1_000_000_000).contains(&time.tv_nsec)
        {
            return None;
        }
        Some(Duration::new(
            u64::try_from(time.tv_sec).ok()?,
            time.tv_nsec as u32,
        ))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

impl GrantClock {
    pub(crate) fn observed(
        server_unix_ms: u64,
        hello_sent: GrantClockObservation,
        received: GrantClockObservation,
    ) -> Result<Self, InferenceHostError> {
        let continuous_observed = received
            .continuous
            .ok_or(InferenceHostError::InvalidRequest)?;
        let uncertainty = continuous_observed
            .checked_sub(
                hello_sent
                    .continuous
                    .ok_or(InferenceHostError::InvalidRequest)?,
            )
            .ok_or(InferenceHostError::InvalidRequest)?
            .max(
                received
                    .instant
                    .saturating_duration_since(hello_sent.instant),
            );
        if uncertainty > Duration::from_secs(5) {
            return Err(InferenceHostError::InvalidRequest);
        }
        Ok(Self {
            server_unix_ms,
            observed: received.instant,
            continuous_observed,
            #[cfg(test)]
            simulated_suspend: Duration::ZERO,
            uncertainty,
        })
    }

    fn elapsed(&self) -> Option<Duration> {
        // The earlier Instant also retains the receive-to-observation interval
        // and supports deterministic Tokio virtual-time contract tests.
        let continuous = continuous_time()?.checked_sub(self.continuous_observed)?;
        #[cfg(test)]
        let continuous = continuous.checked_add(self.simulated_suspend)?;
        Some(continuous.max(self.observed.elapsed()))
    }

    pub(crate) fn latest_server_time(&self) -> u64 {
        let Some(elapsed) = self.elapsed() else {
            return u64::MAX;
        };
        self.server_unix_ms
            .saturating_add(elapsed.as_millis().min(u64::MAX as u128) as u64)
            .saturating_add(self.uncertainty.as_millis() as u64)
    }

    /// Retirement uses the lower clock bound, unlike conservative start denial.
    pub(crate) fn earliest_server_time(&self) -> u64 {
        let Some(elapsed) = self.elapsed() else {
            return 0;
        };
        self.server_unix_ms
            .saturating_add(elapsed.as_millis().min(u64::MAX as u128) as u64)
            .saturating_sub(self.uncertainty.as_millis() as u64)
    }

    fn deadline(
        &self,
        grant: &RunnerInferenceDispatchGrant,
    ) -> Result<Instant, InferenceHostError> {
        let now = self.latest_server_time();
        if grant.start_before_unix_ms <= now
            || grant.deadline_unix_ms <= now
            || grant.start_before_unix_ms > grant.deadline_unix_ms
        {
            return Err(InferenceHostError::InvalidRequest);
        }
        let remaining = Duration::from_millis(grant.deadline_unix_ms - now);
        Instant::now()
            .checked_add(remaining)
            .ok_or(InferenceHostError::InvalidRequest)
    }

    async fn wait_until(&self, deadline_unix_ms: u64) {
        loop {
            let remaining = deadline_unix_ms.saturating_sub(self.latest_server_time());
            if remaining == 0 {
                return;
            }
            // Tokio timers can pause during sleep. After wake, recheck the
            // suspend-inclusive authority within 250ms instead of extending
            // an already executing provider request by the sleep duration.
            tokio::time::sleep(Duration::from_millis(remaining.min(250))).await;
        }
    }
}

#[derive(Debug)]
pub enum DispatchOutcome {
    Started,
    Active,
    Fenced,
    EndedWithoutTerminal,
    NotStarted(RunnerInferenceStartEvidence),
    Terminal(RetainedTerminal),
    Acknowledged,
    Retired,
    Quarantined,
    Unknown,
}

#[derive(Clone, Default)]
struct HostState {
    revision: uuid::Uuid,
    attached_environment: HashMap<String, (u64, Arc<ResolvedLocalCredential>)>,
    managed: bool,
    native_clients: HashMap<String, astra_credentials::native_device::NativeDeviceAttachment>,
    clients: HashMap<String, HashMap<String, (u64, Arc<ResolvedLocalCredential>)>>,
}

struct ActiveAttempt {
    grant: RunnerInferenceDispatchGrant,
    cancellation: CancellationToken,
    persisting_terminal: bool,
}

struct AttemptControl {
    grant: RunnerInferenceDispatchGrant,
    gate: Arc<Mutex<()>>,
    cancellation: CancellationToken,
}

pub(crate) struct CancelSignal(Arc<AttemptControl>);

/// Releases preparation capacity even when its caller is cancelled before the
/// durable fence. After fencing, ownership moves to the provider task.
struct ActiveReservation {
    host: Arc<InferenceHost>,
    attempt_id: String,
}

impl Drop for ActiveReservation {
    fn drop(&mut self) {
        self.host.active.lock().unwrap().remove(&self.attempt_id);
    }
}

/// Local attachment identity is deliberately separate from the durable host.
/// A terminal's environment cannot replace another terminal's provider account.
pub fn local_binding_id(name: &str, client: Option<&str>) -> String {
    match client {
        None => format!("{:x}", Sha256::digest(name.as_bytes())),
        Some(client) => {
            attachment_binding_id("env", "astra-environment-attachment-v1", name, client)
        }
    }
}

/// Stable identity for a native attachment across temporary unpublication.
pub fn native_binding_id(name: &str, context: &str) -> String {
    attachment_binding_id("native", "astra-native-attachment-v1", name, context)
}

fn attachment_binding_id(prefix: &str, domain: &str, name: &str, context: &str) -> String {
    let mut hash = Sha256::new();
    for field in [domain, context, name] {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    format!("{prefix}-{}", &format!("{:x}", hash.finalize())[..56])
}

#[cfg(test)]
type TestPreparationPause = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);
#[cfg(test)]
type TestFencePause = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

pub struct InferenceHost {
    #[cfg(test)]
    preparation_pause: std::sync::Mutex<Option<TestPreparationPause>>,
    #[cfg(test)]
    fence_pause: std::sync::Mutex<Option<TestFencePause>>,
    owner: InferenceOwner,
    journal_id: RunnerInferenceId,
    process_boot_nonce: RunnerInferenceId,
    journal: Arc<std::sync::Mutex<InferenceJournal>>,
    models_path: PathBuf,
    secrets_root: PathBuf,
    chatgpt: Option<Arc<crate::chatgpt::Client>>,
    transport: ProviderTransport,
    state: Arc<RwLock<HostState>>,
    active: std::sync::Mutex<HashMap<String, ActiveAttempt>>,
    attempt_locks: std::sync::Mutex<HashMap<String, Weak<AttemptControl>>>,
    publication_gate: Arc<Semaphore>,
    terminal_ready: Notify,
    preview_tx: broadcast::Sender<InferencePreview>,
}

impl std::fmt::Debug for InferenceHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InferenceHost")
            .field("journal_id", &self.journal_id)
            .field("process_boot_nonce", &self.process_boot_nonce)
            .finish()
    }
}

impl InferenceHost {
    pub async fn open(
        root: PathBuf,
        owner: InferenceOwner,
        models_path: PathBuf,
        secrets_root: PathBuf,
        transport: ProviderTransport,
        native: Option<astra_credentials::native::NativeStore>,
    ) -> Result<Arc<Self>, InferenceHostError> {
        if owner.user_id.is_empty()
            || owner.user_id.len() > 255
            || owner.deployment_identity.is_empty()
            || owner.deployment_identity.len() > 4096
        {
            return Err(InferenceHostError::OwnerMismatch);
        }
        let owner_sha256 = format!(
            "{:x}",
            Sha256::digest(
                serde_json::to_vec(&(&owner.deployment_identity, &owner.user_id, &owner.runner_id))
                    .map_err(|_| InferenceHostError::OwnerMismatch)?
            )
        );
        let journal =
            tokio::task::spawn_blocking(move || InferenceJournal::open(root, owner_sha256))
                .await
                .map_err(|_| InferenceHostError::JournalIo)??;
        let journal_id = journal.journal_id().clone();
        let (preview_tx, _) = broadcast::channel(INFERENCE_PREVIEW_CHANNEL_CAPACITY);
        let host = Arc::new(Self {
            #[cfg(test)]
            preparation_pause: std::sync::Mutex::new(None),
            #[cfg(test)]
            fence_pause: std::sync::Mutex::new(None),
            owner,
            journal_id,
            process_boot_nonce: RunnerInferenceId::new(uuid::Uuid::new_v4().to_string())
                .map_err(|_| InferenceHostError::Corrupt)?,
            journal: Arc::new(std::sync::Mutex::new(journal)),
            models_path,
            secrets_root,
            chatgpt: native
                .as_ref()
                .map(|_| crate::chatgpt::Client::new())
                .transpose()
                .map_err(|_| InferenceHostError::CredentialUnavailable)?,
            transport,
            state: Arc::new(RwLock::new(HostState::default())),
            active: std::sync::Mutex::new(HashMap::new()),
            attempt_locks: std::sync::Mutex::new(HashMap::new()),
            publication_gate: Arc::new(Semaphore::new(1)),
            terminal_ready: Notify::new(),
            preview_tx,
        });
        // Recovered fences are evidence of possible delivery, never requests to
        // replay. Persist their unknown terminal before advertising capacity.
        host.with_journal(|journal| {
            for grant in journal.fenced() {
                let response = RunnerInferenceResponse {
                    events: Vec::new(),
                    transport: RunnerInferenceTransportTerminal {
                        http_error: None,
                        status: RunnerInferenceTransportStatus::Transport,
                        delivery: RunnerInferenceDeliveryEvidence::MayHaveDispatched,
                        provider_bytes: 0,
                        events_delivered: 0,
                    },
                };
                let terminal = physical_terminal(&response, ProviderProtocol::OpenAiCompatible);
                let payload = RetainedTerminal::new(
                    terminal,
                    serde_json::to_string(&response).map_err(|_| InferenceHostError::Corrupt)?,
                )?;
                journal.complete(&grant, payload)?;
            }
            Ok(())
        })
        .await?;
        Ok(host)
    }

    pub fn owner_runner_id(&self) -> &str {
        self.owner.runner_id.as_str()
    }

    pub fn journal_id(&self) -> &RunnerInferenceId {
        &self.journal_id
    }
    pub fn process_boot_nonce(&self) -> &RunnerInferenceId {
        &self.process_boot_nonce
    }

    /// Subscribe to disposable live provider previews.  The stream is
    /// intentionally not replayable: a lagging/reconnecting observer must
    /// converge from the same durable terminal custody as every other client.
    pub fn subscribe_preview(&self) -> broadcast::Receiver<InferencePreview> {
        self.preview_tx.subscribe()
    }

    async fn config(&self) -> Result<LocalModelConfig, InferenceHostError> {
        Ok(self.config_lease().await?.into_config())
    }

    async fn config_lease(&self) -> Result<LocalModelConfigLease, InferenceHostError> {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let path = self.models_path.clone();
                let lease = tokio::task::spawn_blocking(move || {
                    LocalModelConfigStore::with_path(path)
                        .try_lease()
                        .map_err(|_| InferenceHostError::BindingUnavailable)
                })
                .await
                .map_err(|_| InferenceHostError::JournalIo)??;
                if let Some(lease) = lease {
                    return Ok(lease);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .map_err(|_| InferenceHostError::Capacity)?
    }

    pub async fn bindings(
        &self,
    ) -> Result<Vec<RunnerInferenceBindingDefinition>, InferenceHostError> {
        let config = self.config().await?;
        let state = self.state.read().await;
        self.project_bindings(&config, &state, false).await
    }

    async fn project_bindings(
        &self,
        config: &LocalModelConfig,
        state: &HostState,
        reject_overflow: bool,
    ) -> Result<Vec<RunnerInferenceBindingDefinition>, InferenceHostError> {
        if config.models.is_empty() && config.chatgpt_models.is_empty() {
            return Ok(Vec::new());
        }
        let (published, pending, publication_revision) = self
            .with_journal(|journal| {
                Ok((
                    journal.published(),
                    journal.pending_binding_id(),
                    journal.publication_revision(),
                ))
            })
            .await?;
        let candidates = Self::binding_candidates(config, state);
        if reject_overflow && candidates.len() > MAX_BINDINGS {
            return Err(InferenceHostError::Capacity);
        }
        let mut definitions: Vec<RunnerInferenceBindingDefinition> = candidates
            .into_iter()
            .map(|(name, client)| {
                let model = &config.models[name];
                let identity = self.binding_identity(
                    &published,
                    publication_revision,
                    local_binding_id(name, client),
                    model.binding_revision,
                )?;
                Ok(RunnerInferenceBindingDefinition {
                    identity,
                    display_name: RunnerInferenceModelName::new(name.clone())
                        .map_err(|_| InferenceHostError::BindingUnavailable)?,
                    model_name: RunnerInferenceModelName::new(model.model.clone())
                        .map_err(|_| InferenceHostError::BindingUnavailable)?,
                    protocol: RunnerInferenceProtocol::OpenAiChatCompletions,
                    source:
                        astra_turn_types::runner_inference::RunnerInferenceSource::StaticCredential,
                    supported_reasoning_efforts: Vec::new(),
                    context_window: std::num::NonZeroU32::new(model.context_window)
                        .ok_or(InferenceHostError::BindingUnavailable)?,
                    max_output_tokens: std::num::NonZeroU32::new(model.max_output_tokens)
                        .ok_or(InferenceHostError::BindingUnavailable)?,
                })
            })
            .collect::<Result<_, InferenceHostError>>()?;
        if !config.chatgpt_models.is_empty() {
            let mut seen = std::collections::HashSet::new();
            for attachment in state.native_clients.values() {
                let key = attachment.binding_key();
                // An expired/revoked terminal never suppresses another valid
                // terminal of this account; it simply has no publication.
                let (scope, session, native) = match self.chatgpt_scope(attachment).await {
                    Ok(scope) => scope,
                    Err(InferenceHostError::Capacity) => return Err(InferenceHostError::Capacity),
                    Err(_) => continue,
                };
                let store = astra_credentials::chatgpt::Store::new(&scope);
                let connections = tokio::task::spawn_blocking(move || store.list())
                    .await
                    .map_err(|_| InferenceHostError::CredentialUnavailable)?
                    .map_err(|_| InferenceHostError::CredentialUnavailable)?;
                let mut selected = HashMap::new();
                for (name, model) in &config.chatgpt_models {
                    let id = model.connection_ref;
                    let revision = model.authorization_revision;
                    let allowed = if let Some(allowed) = selected.get(&(id, revision)) {
                        *allowed
                    } else {
                        let store = native.clone();
                        let expected = session.clone();
                        let selection = tokio::task::spawn_blocking(move || {
                            store.try_device_connection_selected(&expected, id, revision)
                        })
                        .await;
                        let allowed = match selection {
                            Ok(Ok(Some(allowed))) => allowed,
                            Ok(Ok(None)) => return Err(InferenceHostError::Capacity),
                            _ => false,
                        };
                        selected.insert((id, revision), allowed);
                        allowed
                    };
                    if !allowed {
                        continue;
                    }
                    if !connections.iter().any(|connection| {
                        connection.connection_ref == model.connection_ref
                            && connection.authorization_revision == model.authorization_revision
                            && connection.enabled
                            && matches!(
                                connection.credential_state,
                                astra_credentials::chatgpt::CredentialState::Ready
                                    | astra_credentials::chatgpt::CredentialState::Refreshing { .. }
                            )
                    }) {
                        continue;
                    }
                    if !seen.insert(native_binding_id(name, &key)) {
                        continue;
                    }
                    let definition = RunnerInferenceBindingDefinition {
                        identity: self.binding_identity(
                            &published,
                            publication_revision,
                            native_binding_id(name, &key),
                            model.binding_revision,
                        )?,
                        display_name: RunnerInferenceModelName::new(name.clone())
                            .map_err(|_| InferenceHostError::BindingUnavailable)?,
                        model_name: RunnerInferenceModelName::new(model.model.clone())
                            .map_err(|_| InferenceHostError::BindingUnavailable)?,
                        protocol: RunnerInferenceProtocol::OpenAiResponses,
                        source: RunnerInferenceSource::Chatgpt {
                            connection_ref: RunnerInferenceId::new(
                                model.connection_ref.to_string(),
                            )
                            .map_err(|_| InferenceHostError::BindingUnavailable)?,
                            authorization_revision: NonZeroU64::new(model.authorization_revision)
                                .ok_or(
                                InferenceHostError::BindingUnavailable,
                            )?,
                            native_context: native_context(&session)?,
                        },
                        supported_reasoning_efforts: model.supported_reasoning_efforts.clone(),
                        context_window: std::num::NonZeroU32::new(model.context_window)
                            .ok_or(InferenceHostError::BindingUnavailable)?,
                        max_output_tokens: std::num::NonZeroU32::new(model.max_output_tokens)
                            .ok_or(InferenceHostError::BindingUnavailable)?,
                    };
                    definition
                        .validate()
                        .map_err(|_| InferenceHostError::BindingUnavailable)?;
                    definitions.push(definition);
                    if reject_overflow && definitions.len() > MAX_BINDINGS {
                        return Err(InferenceHostError::Capacity);
                    }
                }
            }
        }
        if definitions.len() > MAX_BINDINGS {
            // Configuration and consent can grow outside the IPC attachment
            // lock. Keep already-published bindings and the outstanding
            // operation ahead of new candidates, with a stable tie-breaker.
            let is_new = |id: &str| pending.as_deref() != Some(id) && !published.contains_key(id);
            definitions.sort_unstable_by(|left, right| {
                let left = left.identity.binding_id.as_str();
                let right = right.identity.binding_id.as_str();
                (is_new(left), left).cmp(&(is_new(right), right))
            });
            definitions.truncate(MAX_BINDINGS);
        }
        Ok(definitions)
    }

    async fn chatgpt_scope(
        &self,
        attachment: &astra_credentials::native_device::NativeDeviceAttachment,
    ) -> Result<
        (
            astra_credentials::LocalModelScope,
            astra_credentials::native::NativeSession,
            astra_credentials::native::NativeStore,
        ),
        InferenceHostError,
    > {
        let attachment = attachment.clone();
        let models_path = self.models_path.clone();
        let user_id = self.owner.user_id.clone();
        tokio::task::spawn_blocking(move || {
            let (store, session) = attachment
                .try_resolve()
                .map_err(|_| InferenceHostError::CredentialUnavailable)?
                .ok_or(InferenceHostError::Capacity)?;
            let scope = astra_credentials::LocalModelScope::for_native_identity(&session)
                .map_err(|_| InferenceHostError::CredentialUnavailable)?;
            if scope.models().path() != models_path || scope.account_id() != user_id {
                return Err(InferenceHostError::OwnerMismatch);
            }
            Ok((scope, session, store))
        })
        .await
        .map_err(|_| InferenceHostError::CredentialUnavailable)?
    }

    pub async fn attach_native_client(
        &self,
        client: &str,
        attachment: astra_credentials::native_device::NativeDeviceAttachment,
    ) -> Result<(), InferenceHostError> {
        self.chatgpt_scope(&attachment).await?;
        let config = self.config().await?;
        let mut state = self.state.write().await;
        if !state.clients.contains_key(client) || self.chatgpt.is_none() {
            return Err(InferenceHostError::OwnerMismatch);
        }
        let mut proposed = state.clone();
        proposed
            .native_clients
            .insert(client.to_owned(), attachment);
        self.project_bindings(&config, &proposed, true).await?;
        proposed.revision = uuid::Uuid::new_v4();
        *state = proposed;
        Ok(())
    }

    /// An inference host belongs to the account, not its launching terminal.
    /// Reconnect can use any still-authorized native attachment. The private
    /// references are re-read by NativeStore; no token is retained here.
    pub async fn native_connection_owner(
        &self,
    ) -> Result<
        (
            astra_credentials::native::NativeStore,
            astra_credentials::native::NativeSession,
        ),
        InferenceHostError,
    > {
        let candidates: Vec<_> = self
            .state
            .read()
            .await
            .native_clients
            .values()
            .cloned()
            .collect();
        for candidate in candidates {
            if let Ok((_, session, store)) = self.chatgpt_scope(&candidate).await
                && !session.refresh_pending
                && !session.access_token.is_empty()
            {
                return Ok((store, session));
            }
        }
        Err(InferenceHostError::CredentialUnavailable)
    }

    fn binding_identity(
        &self,
        published: &std::collections::BTreeMap<String, RunnerInferenceBindingIdentity>,
        publication_revision: u64,
        binding_id: String,
        revision: u64,
    ) -> Result<RunnerInferenceBindingIdentity, InferenceHostError> {
        let profile_revision =
            NonZeroU64::new(revision).ok_or(InferenceHostError::BindingUnavailable)?;
        let binding_id = RunnerInferenceId::new(binding_id)
            .map_err(|_| InferenceHostError::BindingUnavailable)?;
        // A not-yet-published binding must already differ from every retired
        // identity, even before its next publication is acknowledged.
        let binding_revision = match published.get(binding_id.as_str()) {
            Some(previous) if previous.profile_revision == profile_revision => {
                previous.binding_revision
            }
            _ => NonZeroU64::new(
                publication_revision
                    .checked_add(1)
                    .ok_or(InferenceHostError::Capacity)?,
            )
            .ok_or(InferenceHostError::Capacity)?,
        };
        Ok(RunnerInferenceBindingIdentity {
            runner_id: self.owner.runner_id.clone(),
            journal_id: self.journal_id.clone(),
            binding_id,
            binding_revision,
            profile_revision,
        })
    }

    fn binding_candidates<'a>(
        config: &'a LocalModelConfig,
        state: &'a HostState,
    ) -> Vec<(&'a String, Option<&'a str>)> {
        let mut candidates = Vec::new();
        for (name, model) in &config.models {
            if !state.managed {
                if !matches!(model.credential, LocalCredentialRef::Environment { .. })
                    || state
                        .attached_environment
                        .get(name)
                        .is_some_and(|(revision, _)| *revision == model.binding_revision)
                {
                    candidates.push((name, None));
                }
            } else if matches!(model.credential, LocalCredentialRef::Environment { .. }) {
                for (client, credentials) in &state.clients {
                    if credentials
                        .get(name)
                        .is_some_and(|(revision, _)| *revision == model.binding_revision)
                    {
                        candidates.push((name, Some(client.as_str())));
                    }
                }
            } else if !state.clients.is_empty() {
                candidates.push((name, None));
            }
        }
        candidates
    }

    /// Must be set before the managed connection can publish or accept work.
    pub async fn enable_managed(&self) {
        let mut state = self.state.write().await;
        state.managed = true;
        state.revision = uuid::Uuid::new_v4();
    }

    pub async fn attach_client(&self, client: String) -> Result<(), InferenceHostError> {
        let mut state = self.state.write().await;
        if !state.managed || state.clients.len() >= 32 || state.clients.contains_key(&client) {
            return Err(InferenceHostError::Capacity);
        }
        state.clients.insert(client, HashMap::new());
        state.revision = uuid::Uuid::new_v4();
        Ok(())
    }

    pub async fn refresh_client(
        &self,
        client: &str,
        config_revision: u64,
        credentials: Vec<(String, u64, ResolvedLocalCredential)>,
    ) -> Result<(), InferenceHostError> {
        let config = self.config().await?;
        if config.revision != config_revision {
            return Err(InferenceHostError::BindingUnavailable);
        }
        let mut state = self.state.write().await;
        if !state.clients.contains_key(client) {
            return Err(InferenceHostError::OwnerMismatch);
        }
        let mut replacement = HashMap::new();
        for (name, revision, credential) in credentials {
            if !config.models.get(&name).is_some_and(|model| {
                model.binding_revision == revision
                    && matches!(model.credential, LocalCredentialRef::Environment { .. })
            }) {
                return Err(InferenceHostError::BindingUnavailable);
            }
            if replacement
                .insert(name, (revision, Arc::new(credential)))
                .is_some()
            {
                return Err(InferenceHostError::InvalidRequest);
            }
        }
        let current = &state.clients[client];
        if current.len() == replacement.len()
            && current.iter().all(|(name, (revision, _))| {
                replacement
                    .get(name)
                    .is_some_and(|(next, _)| next == revision)
            })
        {
            // Credentials may rotate without changing the binding population.
            state.clients.insert(client.to_owned(), replacement);
        } else {
            let mut proposed = state.clone();
            proposed.clients.insert(client.to_owned(), replacement);
            self.project_bindings(&config, &proposed, true).await?;
            *state = proposed;
        }
        state.revision = uuid::Uuid::new_v4();
        Ok(())
    }

    pub async fn detach_client(&self, client: &str) {
        // Active requests already own their exact prepared headers. Detach
        // prevents new dispatch and retires this attachment's publication; it
        // is not a cancel command and never destroys retained custody.
        let mut state = self.state.write().await;
        state.clients.remove(client);
        state.native_clients.remove(client);
        state.revision = uuid::Uuid::new_v4();
        self.terminal_ready.notify_one();
    }

    #[cfg(all(test, unix))]
    pub(crate) fn set_chatgpt_for_test(&mut self, client: Arc<crate::chatgpt::Client>) {
        self.chatgpt = Some(client);
    }

    #[cfg(unix)]
    pub(crate) fn try_close_rotations(&self) -> bool {
        self.chatgpt
            .as_ref()
            .is_none_or(|client| client.try_close_rotations())
    }

    /// Stop admitting refresh claims and drain the detached owners before
    /// dropping the managed runtime on an explicit termination signal.
    #[cfg(unix)]
    pub(crate) async fn close_rotations(&self) {
        if let Some(client) = &self.chatgpt {
            client.close_rotations().await;
        }
    }

    pub async fn active_count(&self) -> usize {
        self.active.lock().unwrap().len()
    }

    /// Live previews are disposable and may only be admitted while the exact
    /// local attempt is still in the host's active-attempt set.  Once the
    /// provider task persists terminal custody it is removed from this set;
    /// queued broadcast events are then deliberately dropped instead of
    /// reopening connection-local progress state after terminal delivery.
    pub async fn is_attempt_active(&self, attempt: &RunnerInferenceAttemptIdentity) -> bool {
        if attempt.user_id != self.owner.user_id
            || attempt.binding.runner_id != self.owner.runner_id
            || attempt.binding.journal_id != self.journal_id
        {
            return false;
        }
        self.active
            .lock()
            .unwrap()
            .get(attempt.attempt_id.as_str())
            .is_some_and(|active| active.grant.attempt == *attempt)
    }

    #[cfg(test)]
    pub(crate) async fn set_attempt_active_for_test(
        &self,
        attempt: &RunnerInferenceAttemptIdentity,
        active: bool,
    ) {
        let mut state = self.active.lock().unwrap();
        if active {
            state.insert(
                attempt.attempt_id.as_str().to_owned(),
                ActiveAttempt {
                    grant: RunnerInferenceDispatchGrant {
                        attempt: attempt.clone(),
                        grant_id: attempt.attempt_id.clone(),
                        process_boot_nonce: self.process_boot_nonce.clone(),
                        run_authority: None,
                        start_before_unix_ms: 1,
                        stream_idle_ms: None,
                        deadline_unix_ms: 2,
                    },
                    cancellation: CancellationToken::new(),
                    persisting_terminal: false,
                },
            );
        } else {
            state.remove(attempt.attempt_id.as_str());
        }
    }

    /// Environment material must come from the attaching process, never from
    /// whichever terminal happened to start a shared host. It is not persisted.
    pub async fn attach_environment(
        &self,
        name: String,
        binding_revision: u64,
        credential: ResolvedLocalCredential,
    ) -> Result<(), InferenceHostError> {
        let config = self.config().await?;
        let mut state = self.state.write().await;
        if !config.models.get(&name).is_some_and(|model| {
            model.binding_revision == binding_revision
                && matches!(model.credential, LocalCredentialRef::Environment { .. })
        }) {
            return Err(InferenceHostError::BindingUnavailable);
        }
        state
            .attached_environment
            .insert(name, (binding_revision, Arc::new(credential)));
        state.revision = uuid::Uuid::new_v4();
        Ok(())
    }

    /// Replace the standalone terminal's complete snapshot. Missing variables
    /// revoke old slots; a concurrent configuration update cannot apply stale material.
    pub async fn refresh_environment(
        &self,
        config_revision: u64,
        credentials: Vec<(String, u64, ResolvedLocalCredential)>,
    ) -> Result<(), InferenceHostError> {
        let lease = self.config_lease().await?;
        let mut state = self.state.write().await;
        let config = lease.config();
        if config.revision != config_revision {
            return Err(InferenceHostError::BindingUnavailable);
        }
        let mut replacement = HashMap::new();
        for (name, revision, credential) in credentials {
            if !config.models.get(&name).is_some_and(|model| {
                model.binding_revision == revision
                    && matches!(model.credential, LocalCredentialRef::Environment { .. })
            }) {
                return Err(InferenceHostError::BindingUnavailable);
            }
            replacement.insert(name, (revision, Arc::new(credential)));
        }
        state.attached_environment = replacement;
        state.revision = uuid::Uuid::new_v4();
        Ok(())
    }

    fn validate_owner(
        &self,
        grant: &RunnerInferenceDispatchGrant,
    ) -> Result<(), InferenceHostError> {
        if grant.attempt.user_id != self.owner.user_id
            || grant.attempt.binding.runner_id != self.owner.runner_id
            || grant.attempt.binding.journal_id != self.journal_id
        {
            return Err(InferenceHostError::OwnerMismatch);
        }
        Ok(())
    }

    fn attempt_lock(
        &self,
        grant: &RunnerInferenceDispatchGrant,
    ) -> Result<Arc<AttemptControl>, InferenceHostError> {
        let id = grant.attempt.attempt_id.as_str();
        let mut locks = self.attempt_locks.lock().unwrap();
        locks.retain(|_, lock| lock.strong_count() != 0);
        if let Some(lock) = locks.get(id).and_then(Weak::upgrade) {
            if lock.grant != *grant {
                return Err(InferenceHostError::IdentityConflict);
            }
            return Ok(lock);
        }
        let lock = Arc::new(AttemptControl {
            grant: grant.clone(),
            gate: Arc::new(Mutex::new(())),
            cancellation: CancellationToken::new(),
        });
        locks.insert(id.to_owned(), Arc::downgrade(&lock));
        Ok(lock)
    }

    fn reserve(
        self: &Arc<Self>,
        grant: &RunnerInferenceDispatchGrant,
        cancellation: CancellationToken,
    ) -> Result<(ActiveReservation, CancellationToken), InferenceHostError> {
        let mut active = self.active.lock().unwrap();
        if active.len() >= MAX_ACTIVE {
            return Err(InferenceHostError::Capacity);
        }
        let attempt_id = grant.attempt.attempt_id.as_str().to_owned();
        if active.contains_key(&attempt_id) {
            return Err(InferenceHostError::IdentityConflict);
        }
        active.insert(
            attempt_id.clone(),
            ActiveAttempt {
                grant: grant.clone(),
                cancellation: cancellation.clone(),
                persisting_terminal: false,
            },
        );
        Ok((
            ActiveReservation {
                host: self.clone(),
                attempt_id,
            },
            cancellation,
        ))
    }

    async fn retain_no_start(
        &self,
        grant: &RunnerInferenceDispatchGrant,
        evidence: RunnerInferenceStartEvidence,
        status: RunnerInferenceTransportStatus,
        safe_now: u64,
    ) -> Result<DispatchOutcome, InferenceHostError> {
        let valid = matches!(
            (evidence, status),
            (
                RunnerInferenceStartEvidence::CancelledWithoutFence,
                RunnerInferenceTransportStatus::Cancelled
            ) | (
                RunnerInferenceStartEvidence::ExpiredWithoutFence,
                RunnerInferenceTransportStatus::Deadline
            ) | (
                RunnerInferenceStartEvidence::RejectedWithoutFence,
                RunnerInferenceTransportStatus::CredentialUnavailable
                    | RunnerInferenceTransportStatus::BindingUnavailable
                    | RunnerInferenceTransportStatus::CapacityUnavailable
                    | RunnerInferenceTransportStatus::Protocol
            )
        );
        if !valid {
            return Err(InferenceHostError::IdentityConflict);
        }
        let response = RunnerInferenceResponse {
            events: vec![RunnerInferenceProviderEvent::Eof],
            transport: RunnerInferenceTransportTerminal {
                http_error: None,
                status,
                delivery: RunnerInferenceDeliveryEvidence::NotDispatched,
                provider_bytes: 0,
                events_delivered: 1,
            },
        };
        let payload = RetainedTerminal::new(
            physical_terminal(&response, ProviderProtocol::OpenAiCompatible),
            serde_json::to_string(&response).map_err(|_| InferenceHostError::Corrupt)?,
        )?;
        let stored = grant.clone();
        match self
            .with_journal(move |journal| {
                journal.complete_without_start(&stored, evidence, payload, safe_now)
            })
            .await
        {
            Ok(()) => {
                self.terminal_ready.notify_one();
                Ok(DispatchOutcome::NotStarted(evidence))
            }
            Err(InferenceHostError::HistoryUnavailable) => Ok(DispatchOutcome::Unknown),
            Err(error) => Err(error),
        }
    }

    pub async fn dispatch(
        self: &Arc<Self>,
        grant: RunnerInferenceDispatchGrant,
        request_json: String,
        clock: GrantClock,
    ) -> Result<DispatchOutcome, InferenceHostError> {
        self.validate_owner(&grant)?;
        let attempt_lock = self.attempt_lock(&grant)?;
        let attempt_guard = attempt_lock.gate.clone().lock_owned().await;
        let existing = self.lookup(&grant).await?;
        if let Some(existing) = existing {
            return self.reconcile_record(&grant, existing).await;
        }
        if grant.process_boot_nonce != self.process_boot_nonce {
            return Err(InferenceHostError::WrongIncarnation);
        }
        if grant.start_before_unix_ms <= clock.latest_server_time() {
            return self
                .retain_no_start(
                    &grant,
                    RunnerInferenceStartEvidence::ExpiredWithoutFence,
                    RunnerInferenceTransportStatus::Deadline,
                    clock.earliest_server_time(),
                )
                .await;
        }
        let preparation = tokio::select! {
            biased;
            _ = attempt_lock.cancellation.cancelled() => {
                return self.retain_no_start(
                    &grant,
                    RunnerInferenceStartEvidence::CancelledWithoutFence,
                    RunnerInferenceTransportStatus::Cancelled,
                    clock.earliest_server_time(),
                ).await;
            }
            result = async {
            let deadline = clock.deadline(&grant)?;
            let (reservation, cancellation) =
                self.reserve(&grant, attempt_lock.cancellation.clone())?;
            #[cfg(test)]
            {
                let pause = self.preparation_pause.lock().unwrap().take();
                if let Some((entered, release)) = pause {
                    let _ = entered.send(());
                    release.await.map_err(|_| InferenceHostError::JournalIo)?;
                }
            }
            // Provider refresh and platform verification may wait on network.
            // Snapshot without retaining publication locks, then revalidate
            // under the existing leases immediately before the durable fence.
            let config_snapshot = self.config().await?;
            let state = self.state.read().await.clone();
            let config = &config_snapshot;
            let definitions = self.project_bindings(config, &state, false).await?;
            let definition = definitions
                .iter()
                .find(|definition| definition.identity == grant.attempt.binding)
                .ok_or(InferenceHostError::BindingUnavailable)?;
            let protocol = match definition.protocol {
                RunnerInferenceProtocol::OpenAiChatCompletions => {
                    ProviderProtocol::OpenAiCompatible
                }
                RunnerInferenceProtocol::OpenAiResponses => ProviderProtocol::OpenAiResponses,
            };
            let artifact = ExactProviderRequest::verify_received(
                bytes::Bytes::from(request_json),
                &RequestIdentity {
                    protocol,
                    sha256: grant.attempt.request.sha256.as_str().to_owned(),
                    bytes: grant.attempt.request.byte_len.get(),
                },
                RUNNER_INFERENCE_ARTIFACT_BYTES,
            )
            .map_err(|_| InferenceHostError::InvalidRequest)?;
            let value: Value = serde_json::from_slice(&artifact.body())
                .map_err(|_| InferenceHostError::InvalidRequest)?;
            let progress = grant
                .stream_idle_ms
                .map(|idle| StreamProgress::new(idle, &value));

            if value.get("model").and_then(Value::as_str) != Some(definition.model_name.as_str())
                || value.get("n").is_some_and(|n| n.as_u64() != Some(1))
                || value
                    .get("stream")
                    .is_some_and(|stream| !stream.is_boolean())
            {
                return Err(InferenceHostError::InvalidRequest);
            }
            let output_limit = match definition.protocol {
                RunnerInferenceProtocol::OpenAiResponses => {
                    if value.get("max_completion_tokens").is_some()
                        || value.get("max_tokens").is_some()
                    {
                        return Err(InferenceHostError::InvalidRequest);
                    }
                    value.get("max_output_tokens").and_then(Value::as_u64)
                }
                RunnerInferenceProtocol::OpenAiChatCompletions => {
                    if value.get("max_output_tokens").is_some()
                        || value.get("max_completion_tokens").is_some()
                            && value.get("max_tokens").is_some()
                    {
                        return Err(InferenceHostError::InvalidRequest);
                    }
                    value
                        .get("max_completion_tokens")
                        .or_else(|| value.get("max_tokens"))
                        .and_then(Value::as_u64)
                }
            }
            .ok_or(InferenceHostError::InvalidRequest)?;
            if output_limit == 0 || output_limit > u64::from(definition.max_output_tokens.get()) {
                return Err(InferenceHostError::InvalidRequest);
            }
            let mode = if value
                .get("stream")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                match definition.protocol {
                    RunnerInferenceProtocol::OpenAiResponses => {
                        ResponseMode::SseUntil(astra_core::model_wire::responses::is_terminal_event)
                    }
                    RunnerInferenceProtocol::OpenAiChatCompletions => ResponseMode::Sse,
                }
            } else {
                ResponseMode::Json
            };
            let (request, native_lease, credential_lease) = match &definition.source {
                RunnerInferenceSource::StaticCredential => {
                    let (name, client) = Self::binding_candidates(config, &state)
                        .into_iter()
                        .find(|(name, client)| {
                            local_binding_id(name, *client)
                                == definition.identity.binding_id.as_str()
                        })
                        .ok_or(InferenceHostError::BindingUnavailable)?;
                    let model = &config.models[name];
                    let protected;
                    let key = match &model.credential {
                        LocalCredentialRef::Environment { .. } => client
                            .and_then(|client| state.clients.get(client))
                            .unwrap_or(&state.attached_environment)
                            .get(name)
                            .filter(|(revision, _)| *revision == model.binding_revision)
                            .map(|(_, key)| key.expose_to_local_transport())
                            .ok_or(InferenceHostError::CredentialUnavailable)?,
                        LocalCredentialRef::None => "",
                        _ => {
                            let root = self.secrets_root.clone();
                            let reference = model.credential.clone();
                            protected = tokio::task::spawn_blocking(move || {
                                LocalSecretStore::with_root(root)
                                    .resolve(&reference)
                                    .map_err(|_| InferenceHostError::CredentialUnavailable)
                            })
                            .await
                            .map_err(|_| InferenceHostError::JournalIo)??;
                            protected
                                .as_ref()
                                .map(ResolvedLocalCredential::expose_to_local_transport)
                                .unwrap_or_default()
                        }
                    };
                    let headers = provider_headers(ProviderProtocol::OpenAiCompatible, key, [])
                        .map_err(|_| InferenceHostError::InvalidRequest)?;
                    let endpoint =
                        astra_inference_adapter::openai::chat_completions_endpoint(&model.base_url)
                            .map_err(|_| InferenceHostError::InvalidRequest)?;
                    let prepared = self
                        .transport
                        .prepare(endpoint.as_str(), headers, &artifact, None)
                        .map_err(|_| InferenceHostError::InvalidRequest)?;
                    (prepared, None, None)
                }
                RunnerInferenceSource::Chatgpt {
                    connection_ref,
                    authorization_revision,
                    native_context: expected_context,
                } => {
                    if value.get("stream").and_then(Value::as_bool) != Some(true)
                        || value.get("store").and_then(Value::as_bool) != Some(false)
                        || value.get("previous_response_id").is_some()
                    {
                        return Err(InferenceHostError::InvalidRequest);
                    }
                    let mut selected = None;
                    for attachment in state.native_clients.values() {
                        let key = attachment.binding_key();
                        let Some(model) = config
                            .chatgpt_models
                            .iter()
                            .find(|(name, _)| {
                                native_binding_id(name, &key)
                                    == definition.identity.binding_id.as_str()
                            })
                            .map(|(_, model)| model)
                        else {
                            continue;
                        };
                        let (scope, session, native) = match self.chatgpt_scope(attachment).await {
                            Ok(scope) => scope,
                            Err(InferenceHostError::Capacity) => return Err(InferenceHostError::Capacity),
                            Err(_) => continue,
                        };
                        if &native_context(&session)? == expected_context {
                            let check_store = native.clone();
                            let check_session = session.clone();
                            let id = model.connection_ref;
                            let revision = model.authorization_revision;
                            match tokio::task::spawn_blocking(move || {
                                check_store.try_device_connection_lease(&check_session, id, revision)
                            }).await {
                                Ok(Ok(Some(_))) => {}
                                Ok(Ok(None)) => return Err(InferenceHostError::Capacity),
                                _ => continue,
                            }
                            selected = Some((model, scope, session, native));
                            break;
                        }
                    }
                    let (model, scope, session, native) =
                        selected.ok_or(InferenceHostError::BindingUnavailable)?;
                    if connection_ref.as_str() != model.connection_ref.to_string()
                        || authorization_revision.get() != model.authorization_revision
                    {
                        return Err(InferenceHostError::BindingUnavailable);
                    }
                    let store = astra_credentials::chatgpt::Store::new(&scope);
                    let (connection, tokens) = self
                        .chatgpt
                        .as_ref()
                        .ok_or(InferenceHostError::CredentialUnavailable)?
                        .credentials(store.clone(), model.connection_ref)
                        .await
                        .map_err(|error| match error {
                            crate::chatgpt::Error::Credentials(
                                astra_credentials::chatgpt::Error::Busy,
                            ) => InferenceHostError::Capacity,
                            _ => InferenceHostError::CredentialUnavailable,
                        })?;
                    if connection.authorization_revision != authorization_revision.get() {
                        return Err(InferenceHostError::BindingUnavailable);
                    }
                    verify_native_session(&native, &session).await?;
                    let headers = provider_headers(
                        ProviderProtocol::OpenAiResponses,
                        tokens.access_token(),
                        [],
                    )
                    .map_err(|_| InferenceHostError::CredentialUnavailable)?;
                    let prepared = self
                        .transport
                        .prepare(
                            &self
                                .chatgpt
                                .as_ref()
                                .ok_or(InferenceHostError::CredentialUnavailable)?
                                .responses_endpoint(),
                            headers,
                            &artifact,
                            None,
                        )
                        .map_err(|_| InferenceHostError::InvalidRequest)?;
                    let id = model.connection_ref;
                    let native_revision = authorization_revision.get();
                    let lease = tokio::task::spawn_blocking(move || {
                        native.try_device_connection_lease(&session, id, native_revision)
                    })
                    .await
                    .map_err(|_| InferenceHostError::CredentialUnavailable)?
                    .map_err(|_| InferenceHostError::CredentialUnavailable)?
                    .ok_or(InferenceHostError::Capacity)?;
                    let id = model.connection_ref;
                    let authorization_revision = connection.authorization_revision;
                    let token_version = connection.token_version;
                    let credential_lease = tokio::task::spawn_blocking(move || {
                        store.execution_lease(id, authorization_revision, token_version)
                    })
                    .await
                    .map_err(|_| InferenceHostError::CredentialUnavailable)?
                    .map_err(|error| match error {
                        astra_credentials::chatgpt::Error::Busy => InferenceHostError::Capacity,
                        _ => InferenceHostError::CredentialUnavailable,
                    })?;
                    (prepared, Some(lease), Some(credential_lease))
                }
            };
            let config_lease = self.config_lease().await?;
            let current_state = self.state.clone().read_owned().await;
            if config_lease.config() != &config_snapshot || current_state.revision != state.revision
            {
                return Err(InferenceHostError::BindingUnavailable);
            }
            Ok::<_, InferenceHostError>((
                request,
                mode,
                progress,
                deadline,
                config_lease,
                current_state,
                reservation,
                cancellation,
                native_lease,
                credential_lease,
                protocol,
            ))
            } => result,
        };
        let (
            request,
            mode,
            progress,
            deadline,
            config_lease,
            state,
            reservation,
            cancellation,
            native_lease,
            credential_lease,
            protocol,
        ) = match preparation {
            Ok(prepared) => prepared,
            Err(error) => {
                // Only an authenticated, exact current-incarnation grant may
                // receive negative evidence. Persistence failure is not proof.
                let status = match error {
                    InferenceHostError::CredentialUnavailable => {
                        RunnerInferenceTransportStatus::CredentialUnavailable
                    }
                    InferenceHostError::BindingUnavailable => {
                        RunnerInferenceTransportStatus::BindingUnavailable
                    }
                    InferenceHostError::Capacity => {
                        RunnerInferenceTransportStatus::CapacityUnavailable
                    }
                    InferenceHostError::JournalIo
                    | InferenceHostError::Corrupt
                    | InferenceHostError::UnsafeStorage
                    | InferenceHostError::UnsupportedPlatform
                    | InferenceHostError::AlreadyRunning => return Err(error),
                    _ => RunnerInferenceTransportStatus::Protocol,
                };
                return self
                    .retain_no_start(
                        &grant,
                        RunnerInferenceStartEvidence::RejectedWithoutFence,
                        status,
                        clock.earliest_server_time(),
                    )
                    .await;
            }
        };
        if cancellation.is_cancelled() {
            return self
                .retain_no_start(
                    &grant,
                    RunnerInferenceStartEvidence::CancelledWithoutFence,
                    RunnerInferenceTransportStatus::Cancelled,
                    clock.earliest_server_time(),
                )
                .await;
        }
        if grant.start_before_unix_ms <= clock.latest_server_time() {
            return self
                .retain_no_start(
                    &grant,
                    RunnerInferenceStartEvidence::ExpiredWithoutFence,
                    RunnerInferenceTransportStatus::Deadline,
                    clock.earliest_server_time(),
                )
                .await;
        }
        // The attempt lock orders cancel/no-start evidence against this fence;
        // the read lease excludes attachment changes without blocking other
        // dispatches or cancellation signalling.
        let host = self.clone();
        tokio::spawn(async move {
            // Once durable fencing is submitted, this task owns the entire
            // handoff. Dropping a socket or dispatch caller cannot strand a fence
            // whose blocking filesystem operation continued after cancellation.
            let _attempt_guard = attempt_guard;
            let stored = grant.clone();
            #[cfg(test)]
            let pause = host.fence_pause.lock().unwrap().take();
            let safe_now = clock.earliest_server_time();
            match host
                .with_journal(move |journal| {
                    #[cfg(test)]
                    if let Some((entered, release)) = pause {
                        let _ = entered.send(());
                        release.recv().map_err(|_| InferenceHostError::JournalIo)?;
                    }
                    journal.fence(&stored, safe_now)
                })
                .await
            {
                Ok(true) => {}
                Ok(false) => return Err(InferenceHostError::IdentityConflict),
                Err(InferenceHostError::Capacity) => {
                    return host
                        .retain_no_start(
                            &grant,
                            RunnerInferenceStartEvidence::RejectedWithoutFence,
                            RunnerInferenceTransportStatus::CapacityUnavailable,
                            safe_now,
                        )
                        .await;
                }
                Err(InferenceHostError::HistoryUnavailable) => return Ok(DispatchOutcome::Unknown),
                Err(error) => return Err(error),
            }
            // The durable fence now owns the exact revision/material snapshot.
            // A concurrent CLI mutation may proceed only after this point.
            drop(config_lease);
            drop(state);
            drop(credential_lease);
            drop(native_lease);
            let preview_tx = host.preview_tx.clone();
            let preview_attempt = grant.attempt.clone();
            tokio::spawn(async move {
                // A slow durable commit can cross the start cutoff. The fence is
                // already conservative, but no HTTP request may begin afterwards.
                let deadline = if grant.start_before_unix_ms <= clock.latest_server_time() {
                    Instant::now()
                } else {
                    deadline
                };
                let payload = execute_and_retain(
                    &host.transport,
                    request,
                    mode,
                    protocol,
                    deadline,
                    &cancellation,
                    PreviewTarget {
                        progress,
                        sender: Some(&preview_tx),
                        attempt: preview_attempt,
                        clock,
                        deadline_unix_ms: grant.deadline_unix_ms,
                    },
                )
                .await;
                if let Some(active) = host.active.lock().unwrap().get_mut(&reservation.attempt_id) {
                    active.persisting_terminal = true;
                }
                let stored = grant.clone();
                let result = match payload {
                    Ok(payload) => {
                        host.with_journal(move |journal| journal.complete(&stored, payload))
                            .await
                    }
                    Err(error) => Err(error),
                };
                drop(reservation);
                if result.is_err() {
                    tracing::error!(
                        "local inference terminal persistence failed; attempt remains fenced"
                    );
                }
                host.terminal_ready.notify_one();
            });
            Ok(DispatchOutcome::Started)
        })
        .await
        .map_err(|_| InferenceHostError::JournalIo)?
    }

    pub async fn cancel(
        &self,
        grant: &RunnerInferenceDispatchGrant,
    ) -> Result<DispatchOutcome, InferenceHostError> {
        let signal = self.signal_cancel(grant)?;
        let attempt_lock = signal.0;
        let _attempt_guard = attempt_lock.gate.lock().await;
        if let Some(record) = self.lookup(grant).await? {
            return self.reconcile_record(grant, record).await;
        }
        if grant.process_boot_nonce != self.process_boot_nonce {
            // The replacement process cannot prove that the old grant never
            // executed. Preserve unknown for bounded reconciliation, including
            // when Server run cancellation takes precedence over reconciliation.
            return Ok(DispatchOutcome::Unknown);
        }
        self.retain_no_start(
            grant,
            RunnerInferenceStartEvidence::CancelledWithoutFence,
            RunnerInferenceTransportStatus::Cancelled,
            0,
        )
        .await
    }

    /// This only signals an exact locally known attempt. The returned guard
    /// keeps cancellation intent alive until the ordered durable handler runs.
    pub(crate) fn signal_cancel(
        &self,
        grant: &RunnerInferenceDispatchGrant,
    ) -> Result<CancelSignal, InferenceHostError> {
        self.validate_owner(grant)?;
        // Signal first: unrelated journal/configuration I/O must not delay an
        // active provider's cancellation. Exact identity is checked locally.
        {
            let active = self.active.lock().unwrap();
            if let Some(active) = active.get(grant.attempt.attempt_id.as_str()) {
                if active.grant != *grant {
                    return Err(InferenceHostError::IdentityConflict);
                }
                active.cancellation.cancel();
            }
        }
        let attempt_lock = self.attempt_lock(grant)?;
        attempt_lock.cancellation.cancel();
        Ok(CancelSignal(attempt_lock))
    }

    pub async fn reconcile(
        &self,
        grant: &RunnerInferenceDispatchGrant,
    ) -> Result<DispatchOutcome, InferenceHostError> {
        self.validate_owner(grant)?;
        match self.lookup(grant).await? {
            Some(record) => self.reconcile_record(grant, record).await,
            None => Ok(DispatchOutcome::Unknown),
        }
    }

    async fn reconcile_record(
        &self,
        grant: &RunnerInferenceDispatchGrant,
        record: JournalRecord,
    ) -> Result<DispatchOutcome, InferenceHostError> {
        if !matches!(&record.state, RecordState::ExecutionFenced) {
            return Ok(outcome(record));
        }
        if grant.process_boot_nonce != self.process_boot_nonce {
            return Ok(DispatchOutcome::Fenced);
        }
        let owner = self
            .active
            .lock()
            .unwrap()
            .get(grant.attempt.attempt_id.as_str())
            .filter(|active| active.grant == *grant)
            .map(|active| active.persisting_terminal);
        match owner {
            Some(false) => Ok(DispatchOutcome::Active),
            Some(true) => Ok(DispatchOutcome::Fenced),
            None => {
                // Terminal persistence completes before releasing the reservation.
                // Re-read after observing release so a concurrent successful
                // write cannot be mistaken for lost terminal evidence.
                Ok(self
                    .lookup(grant)
                    .await?
                    .map(outcome)
                    .unwrap_or(DispatchOutcome::Unknown))
            }
        }
    }

    pub async fn acknowledge(
        &self,
        ack: RunnerInferenceTerminalAck,
    ) -> Result<(), InferenceHostError> {
        if ack.attempt.user_id != self.owner.user_id
            || ack.attempt.binding.journal_id != self.journal_id
        {
            return Err(InferenceHostError::OwnerMismatch);
        }
        self.with_journal(move |journal| journal.acknowledge(&ack))
            .await
    }

    pub async fn next_publication(
        self: &Arc<Self>,
    ) -> Result<Option<RunnerInferenceBindingPublication>, InferenceHostError> {
        let permit = self
            .publication_gate
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| InferenceHostError::JournalIo)?;
        let host = self.clone();
        // A blocking local-store read can outlive the socket. Keep the permit
        // with that operation so reconnects cannot start unbounded readers.
        tokio::spawn(async move {
            let _permit = permit;
            let desired = host.bindings().await?;
            host.with_journal(move |journal| journal.next_publication(desired))
                .await
        })
        .await
        .map_err(|_| InferenceHostError::JournalIo)?
    }

    pub async fn retire_terminal(
        &self,
        receipt: RunnerInferenceTerminalRetirement,
    ) -> Result<(), InferenceHostError> {
        if receipt.attempt.user_id != self.owner.user_id
            || receipt.attempt.binding.runner_id != self.owner.runner_id
            || receipt.attempt.binding.journal_id != self.journal_id
        {
            return Err(InferenceHostError::OwnerMismatch);
        }
        self.with_journal(move |journal| journal.retire(&receipt))
            .await
    }

    pub async fn quarantine_terminal(
        &self,
        attempt: RunnerInferenceAttemptIdentity,
        terminal_sha256: RunnerInferenceDigest,
        reason: RunnerInferenceRejection,
    ) -> Result<(), InferenceHostError> {
        self.with_journal(move |journal| journal.quarantine(&attempt, &terminal_sha256, reason))
            .await
    }

    pub async fn publication_ack(
        &self,
        receipt: RunnerInferenceBindingReceipt,
    ) -> Result<(), InferenceHostError> {
        self.with_journal(move |journal| journal.publication_ack(&receipt))
            .await
    }

    pub async fn pending(
        &self,
        limit: usize,
    ) -> Result<Vec<(RunnerInferenceDispatchGrant, RetainedTerminal)>, InferenceHostError> {
        self.with_journal(move |journal| {
            Ok(journal
                .pending(limit)
                .into_iter()
                .filter_map(|record| match record.state {
                    RecordState::TerminalAwaitingAck { payload }
                    | RecordState::NotStartedAwaitingAck { payload, .. } => {
                        Some((record.grant, payload))
                    }
                    _ => None,
                })
                .collect())
        })
        .await
    }

    pub async fn terminal_ready(&self) {
        self.terminal_ready.notified().await;
    }

    async fn lookup(
        &self,
        grant: &RunnerInferenceDispatchGrant,
    ) -> Result<Option<JournalRecord>, InferenceHostError> {
        let grant = grant.clone();
        self.with_journal(move |journal| journal.record(&grant).map(|record| record.cloned()))
            .await
    }

    async fn with_journal<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut InferenceJournal) -> Result<T, InferenceHostError> + Send + 'static,
    ) -> Result<T, InferenceHostError> {
        let journal = self.journal.clone();
        tokio::task::spawn_blocking(move || {
            let mut journal = journal.lock().map_err(|_| InferenceHostError::JournalIo)?;
            operation(&mut journal)
        })
        .await
        .map_err(|_| InferenceHostError::JournalIo)?
    }
}

fn outcome(record: JournalRecord) -> DispatchOutcome {
    match record.state {
        RecordState::ExecutionFenced => DispatchOutcome::EndedWithoutTerminal,
        RecordState::NotStartedAwaitingAck { evidence, .. } => {
            DispatchOutcome::NotStarted(evidence)
        }
        RecordState::TerminalAwaitingAck { payload } => DispatchOutcome::Terminal(payload),
        RecordState::Acknowledged { .. } => DispatchOutcome::Acknowledged,
        RecordState::Retired { .. } => DispatchOutcome::Retired,
        RecordState::TerminalQuarantined { .. } => DispatchOutcome::Quarantined,
    }
}

// A live preview must always be a prefix of the events eligible for custody.
// Use the same serialized size for both budgets, including during the final drain.
fn retain_provider_event(
    events: &mut Vec<RunnerInferenceProviderEvent>,
    encoded_bytes: &mut usize,
    event: ProviderEvent,
    preview: &mut PreviewTarget<'_>,
) -> Result<bool, InferenceHostError> {
    let event = match event {
        ProviderEvent::Json(value) => RunnerInferenceProviderEvent::Json(value),
        ProviderEvent::Done => RunnerInferenceProviderEvent::Done,
        ProviderEvent::Eof => RunnerInferenceProviderEvent::Eof,
    };
    let size = serde_json::to_vec(&event)
        .map_err(|_| InferenceHostError::TooLarge)?
        .len();
    if size + 1 > RUNNER_INFERENCE_ARTIFACT_BYTES.saturating_sub(*encoded_bytes) {
        return Ok(false);
    }
    *encoded_bytes += size + 1;
    let index = events.len();
    events.push(event);
    if let Some(sender) = preview.sender
        && sender.receiver_count() > 0
    {
        let event = (size <= INFERENCE_PREVIEW_EVENT_BYTES).then(|| events[index].clone());
        if event.is_none() {
            preview.sender = None;
        }
        let _ = sender.send(InferencePreview {
            attempt: preview.attempt.clone(),
            sequence: index as u64,
            event,
        });
    }
    Ok(true)
}

// Only actual text, reasoning or arguments for a tool in the frozen request
// renew an uncapped stream. SSE comments and metadata cannot keep it alive.
struct StreamProgress {
    idle: NonZeroU64,
    tools: std::collections::HashSet<String>,
    tool_items: std::collections::HashSet<String>,
    chat_tools: std::collections::HashSet<u64>,
}

impl StreamProgress {
    fn new(idle: NonZeroU64, request: &Value) -> Self {
        let tools = request["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|tool| {
                tool["name"]
                    .as_str()
                    .or_else(|| tool["function"]["name"].as_str())
            })
            .map(str::to_owned)
            .collect();
        Self {
            idle,
            tools,
            tool_items: Default::default(),
            chat_tools: Default::default(),
        }
    }

    fn observes(&mut self, event: &ProviderEvent, protocol: ProviderProtocol) -> bool {
        let ProviderEvent::Json(value) = event else {
            return false;
        };
        let text = |v: &Value| v.as_str().is_some_and(|s| !s.trim().is_empty());
        if protocol == ProviderProtocol::OpenAiResponses {
            return match value["type"].as_str() {
                Some(
                    "response.output_text.delta"
                    | "response.reasoning_text.delta"
                    | "response.reasoning_summary_text.delta",
                ) => text(&value["delta"]),
                Some("response.output_item.added") => {
                    let item = &value["item"];
                    if item["type"] == "function_call"
                        && item["name"]
                            .as_str()
                            .is_some_and(|name| self.tools.contains(name))
                        && let Some(id) = item["id"].as_str()
                    {
                        self.tool_items.insert(id.to_owned());
                    }
                    false
                }
                Some("response.function_call_arguments.delta") => {
                    value["item_id"]
                        .as_str()
                        .is_some_and(|id| self.tool_items.contains(id))
                        && value["delta"].as_str().is_some_and(|s| !s.is_empty())
                }
                _ => false,
            };
        }
        let delta = &value["choices"][0]["delta"];
        let mut progress = text(&delta["content"])
            || text(&delta["reasoning_content"])
            || text(&delta["reasoning"]);
        for call in delta["tool_calls"].as_array().into_iter().flatten() {
            if let Some(index) = call["index"].as_u64() {
                if let Some(name) = call["function"]["name"].as_str() {
                    if self.tools.contains(name) {
                        self.chat_tools.insert(index);
                    } else {
                        self.chat_tools.remove(&index);
                    }
                }
                progress |= self.chat_tools.contains(&index)
                    && call["function"]["arguments"]
                        .as_str()
                        .is_some_and(|s| !s.is_empty());
            }
        }
        progress
    }
}

struct PreviewTarget<'a> {
    progress: Option<StreamProgress>,
    sender: Option<&'a broadcast::Sender<InferencePreview>>,
    attempt: RunnerInferenceAttemptIdentity,
    clock: GrantClock,
    deadline_unix_ms: u64,
}

async fn execute_and_retain(
    transport: &ProviderTransport,
    request: astra_inference_adapter::transport::PreparedHttpAttempt,
    mode: ResponseMode,
    protocol: ProviderProtocol,
    deadline: Instant,
    cancellation: &CancellationToken,
    mut preview: PreviewTarget<'_>,
) -> Result<RetainedTerminal, InferenceHostError> {
    let (sender, mut receiver) = mpsc::channel(4);
    let limits = ExecutionLimits {
        event_bytes: 1024 * 1024,
        total_bytes: RUNNER_INFERENCE_ARTIFACT_BYTES,
        events: 16_384,
    };
    let execution_cancel = cancellation.child_token();
    let hard_deadline =
        (preview.progress.is_none() || deadline <= Instant::now()).then_some(deadline);
    let execution = transport.execute(
        request,
        mode,
        limits,
        hard_deadline,
        &execution_cancel,
        &sender,
    );
    tokio::pin!(execution);
    let mut io_deadline = preview.deadline_unix_ms;
    let mut deadline_reached = false;
    let mut events = Vec::new();
    let mut encoded_bytes = RESPONSE_OVERHEAD_RESERVE;
    let mut overflow = false;
    let mut terminal;
    loop {
        tokio::select! {
            biased;
            _ = preview.clock.wait_until(io_deadline), if !deadline_reached => {
                deadline_reached = true;
                execution_cancel.cancel();
            }
            Some(event) = receiver.recv(), if !overflow => {
                if let Some(progress) = preview.progress.as_mut()
                    && progress.observes(&event, protocol) {
                    io_deadline = preview.clock.latest_server_time().saturating_add(progress.idle.get());
                }
                if !retain_provider_event(&mut events, &mut encoded_bytes, event, &mut preview)? {
                    overflow = true;
                    execution_cancel.cancel();
                    receiver.close();
                }
            }
            result = &mut execution => {
                terminal = result;
                // Its last sends may already be queued. Never keep a suffix
                // after the first event that did not fit.
                while !overflow && let Ok(event) = receiver.try_recv() {
                    overflow = !retain_provider_event(&mut events, &mut encoded_bytes, event, &mut preview)?;
                }
                break;
            }
        }
    }
    // The event branch is biased above, so a ready event is consumed before a
    // ready terminal and no successful final queued event disappears.
    if overflow {
        terminal.status = ExecutionStatus::Limit;
    } else if deadline_reached && terminal.status == ExecutionStatus::Cancelled {
        terminal.status = ExecutionStatus::Deadline;
    }
    let response = RunnerInferenceResponse {
        events,
        transport: map_transport(terminal),
    };
    RetainedTerminal::new(
        physical_terminal(&response, protocol),
        serde_json::to_string(&response).map_err(|_| InferenceHostError::TooLarge)?,
    )
}

fn map_transport(terminal: ExecutionTerminal) -> RunnerInferenceTransportTerminal {
    RunnerInferenceTransportTerminal {
        http_error: terminal.http_error,
        status: match terminal.status {
            ExecutionStatus::Complete => RunnerInferenceTransportStatus::Complete,
            ExecutionStatus::Cancelled => RunnerInferenceTransportStatus::Cancelled,
            ExecutionStatus::Deadline => RunnerInferenceTransportStatus::Deadline,
            ExecutionStatus::Transport => RunnerInferenceTransportStatus::Transport,
            ExecutionStatus::Protocol => RunnerInferenceTransportStatus::Protocol,
            ExecutionStatus::Limit => RunnerInferenceTransportStatus::Limit,
            ExecutionStatus::ConsumerClosed => RunnerInferenceTransportStatus::ConsumerClosed,
            ExecutionStatus::HttpError => RunnerInferenceTransportStatus::HttpError,
        },
        delivery: match terminal.delivery {
            DeliveryEvidence::NotDispatched => RunnerInferenceDeliveryEvidence::NotDispatched,
            DeliveryEvidence::MayHaveDispatched => {
                RunnerInferenceDeliveryEvidence::MayHaveDispatched
            }
            DeliveryEvidence::ResponseHeaders => RunnerInferenceDeliveryEvidence::ResponseHeaders,
        },
        provider_bytes: terminal.provider_bytes,
        events_delivered: terminal.events_delivered,
    }
}

fn physical_terminal(
    response: &RunnerInferenceResponse,
    protocol: ProviderProtocol,
) -> InferenceInvocationTerminal {
    let mut status = match (response.transport.status, response.transport.delivery) {
        (RunnerInferenceTransportStatus::Complete, _) => InferenceTerminalStatus::Succeeded,
        (RunnerInferenceTransportStatus::HttpError, _) => InferenceTerminalStatus::Failed,
        (_, RunnerInferenceDeliveryEvidence::ResponseHeaders)
            if response.transport.http_error.is_some() =>
        {
            InferenceTerminalStatus::Failed
        }
        (
            RunnerInferenceTransportStatus::Cancelled,
            RunnerInferenceDeliveryEvidence::NotDispatched,
        ) => InferenceTerminalStatus::Cancelled,
        (
            RunnerInferenceTransportStatus::Deadline
            | RunnerInferenceTransportStatus::Transport
            | RunnerInferenceTransportStatus::CredentialUnavailable
            | RunnerInferenceTransportStatus::BindingUnavailable
            | RunnerInferenceTransportStatus::CapacityUnavailable
            | RunnerInferenceTransportStatus::Protocol
            | RunnerInferenceTransportStatus::Limit,
            RunnerInferenceDeliveryEvidence::NotDispatched,
        ) => InferenceTerminalStatus::Failed,
        _ => InferenceTerminalStatus::DeliveryUnknown,
    };
    let (provider_response_id, usage) = if protocol == ProviderProtocol::OpenAiResponses {
        let mut accumulator = astra_core::model_wire::responses::ResponseAccumulator::default();
        for event in &response.events {
            let RunnerInferenceProviderEvent::Json(value) = event else {
                continue;
            };
            if let Err(error) = accumulator.observe(value) {
                if status == InferenceTerminalStatus::Succeeded {
                    status = match error {
                        astra_core::model_wire::responses::ResponsesStreamError::Provider(_) => {
                            InferenceTerminalStatus::Failed
                        }
                        _ => InferenceTerminalStatus::DeliveryUnknown,
                    };
                }
                break;
            }
        }
        if status == InferenceTerminalStatus::Succeeded && !accumulator.completed() {
            status = InferenceTerminalStatus::DeliveryUnknown;
        }
        let usage = normalize_openai_compatible_usage(
            &astra_turn_types::token_usage::responses_usage_update(&accumulator.output.usage),
        );
        (accumulator.output.response_id, usage)
    } else {
        let provider_response_id = response.events.iter().find_map(|event| match event {
            RunnerInferenceProviderEvent::Json(value) => value
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| id.len() <= 255)
                .map(str::to_owned),
            _ => None,
        });
        let usage = response.events.iter().rev().find_map(|event| match event {
            RunnerInferenceProviderEvent::Json(value) => value
                .get("usage")
                .and_then(Value::as_object)
                .and_then(astra_turn_types::runner_inference::normalize_openai_compatible_usage),
            _ => None,
        });
        (provider_response_id, usage)
    };
    InferenceInvocationTerminal {
        status,
        usage: usage.clone().unwrap_or_default(),
        usage_status: if usage.is_some() {
            if status == InferenceTerminalStatus::DeliveryUnknown {
                InferenceUsageStatus::ProviderPartial
            } else {
                InferenceUsageStatus::ProviderExact
            }
        } else {
            InferenceUsageStatus::Unavailable
        },
        provider_response_id,
        error_kind: (status != InferenceTerminalStatus::Succeeded).then(|| {
            match response.transport.status {
                RunnerInferenceTransportStatus::CredentialUnavailable => {
                    "runner_credential_unavailable"
                }
                RunnerInferenceTransportStatus::BindingUnavailable => "runner_binding_unavailable",
                RunnerInferenceTransportStatus::CapacityUnavailable => {
                    "runner_capacity_unavailable"
                }
                _ => "runner_provider_transport",
            }
            .to_string()
        }),
        error_message: None,
    }
}

fn native_context(
    session: &astra_credentials::native::NativeSession,
) -> Result<RunnerNativeContext, InferenceHostError> {
    let id = |value: String| {
        RunnerInferenceId::new(value).map_err(|_| InferenceHostError::BindingUnavailable)
    };
    Ok(RunnerNativeContext {
        session_id: id(session.session_id.clone())?,
        workspace_id: id(session
            .workspace_id
            .clone()
            .ok_or(InferenceHostError::BindingUnavailable)?)?,
        role_candidate: session.role_id.clone().map(id).transpose()?,
    })
}

async fn verify_native_session(
    store: &astra_credentials::native::NativeStore,
    session: &astra_credentials::native::NativeSession,
) -> Result<(), InferenceHostError> {
    // Provider credentials never travel here. This is the existing platform
    // auth owner, using native network policy, independently of OpenAI egress.
    tokio::time::timeout(Duration::from_secs(25), async {
        let credential = store
            .credential("astra", Some(&session.generation))
            .await
            .map_err(|_| InferenceHostError::CredentialUnavailable)?;
        if credential.endpoint != session.environment.astra_url
            || credential.subject != session.subject
            || credential.environment != session.environment.key()
        {
            return Err(InferenceHostError::OwnerMismatch);
        }
        let api = astra_thin_client::ThinClient::new(&credential.endpoint, None)
            .map_err(|_| InferenceHostError::CredentialUnavailable)?;
        #[derive(serde::Deserialize)]
        struct Identity {
            user_id: String,
        }
        let identity: Identity = api
            .get_authed_json_bounded(
                &credential.access_token,
                astra_thin_client::paths::AUTH_ME,
                64 * 1024,
            )
            .await
            .map_err(|_| InferenceHostError::CredentialUnavailable)?;
        if identity.user_id != session.astra_user_id {
            return Err(InferenceHostError::OwnerMismatch);
        }
        Ok(())
    })
    .await
    .map_err(|_| InferenceHostError::CredentialUnavailable)?
}

/// Declare an authenticated inference connection without any tool executor capacity.
pub fn control_only_capabilities(edge_id: &str) -> serde_json::Value {
    use astra_runtime_env::{
        ExecutorBinding, PolicyIntent, RunBinding, RuntimeBinding, RuntimeEnvironmentAdvertisement,
        ToolRegistry, WorkspaceBinding,
    };
    let mut binding = RunBinding::resolve(
        WorkspaceBinding::none(),
        ExecutorBinding::edge_agent(edge_id.to_owned()),
        RuntimeBinding::host_process(format!("inference-host:{edge_id}")),
        PolicyIntent::local_developer(),
        &ToolRegistry::new(vec![]),
    );
    binding.tool_surface.tool_names.clear();
    binding.tool_surface.admissions.clear();
    let mut advertisement = RuntimeEnvironmentAdvertisement::new(binding);
    advertisement.provider_discovery.clear();
    let mut capabilities =
        serde_json::to_value(advertisement).expect("control-only capabilities serialize");
    capabilities["protocol_capabilities"][RUNNER_PREVIEW_CAPABILITY] = Value::Bool(true);
    capabilities
}
