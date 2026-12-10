//! [`MemoryExtractionService`] — the single entry point for background
//! session-memory extraction.
//!
//! Produces one unified artifact per turn: an L1 markdown document
//! persisted to Memoria under the [`SESSION_MEMORY_PREFIX`] convention,
//! keyed on `session_id`. CLI edge-cloud mode can additionally require a
//! local `session-memory.md` refresh before the extraction is considered
//! successful for current-session UX.
//!
//! Read-side consumers still share one schema. The durable store remains
//! Memoria; the optional local artifact is only the CLI edge mode's
//! current-session read model.
//!
//! Ownership model:
//!
//! * [`MemoryInferenceResolver`] + [`Arc<dyn MemoriaPort>`] are the
//!   only production dependencies. Both are injected at construction.
//!   Tests swap in [`ConstMemoryInferenceResolver`] and a minimal capturing
//!   mock client.
//! * [`SelectorHealth`] and the in-flight session set live as per-
//!   service fields — no process globals. Multi-tenant servers or
//!   parallel test runs stay isolated.
//! * Offline CLI (no Memoria connectivity) builds the service with
//!   `memoria_client: None` and the whole service becomes a no-op —
//!   see [`MemoryExtractionService::new`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;

use astra_services::event_ingestion::{IngestionEvent, IngestionSender};
use astra_services::session_journal::{
    JournalEvent, SessionMemoryExtractionBreadcrumbs, SessionMemoryExtractionErrorReason,
    SessionMemoryExtractionOutcome, SessionMemoryExtractionSkipReason,
    SessionMemoryExtractionSource, SubsystemDiagnosticSeverity,
};
use astra_turn_core::cloud_session_memory_extract::SessionMemoryState;
use astra_turn_types::is_runtime_owned_message;

use crate::memory_hooks::MemoryInferenceClient;
use crate::turn::cloud::memoria_compact::MemoriaPort;

use super::activity::{BackgroundActivity, BackgroundActivityBroker};
use super::gate::{GateDecision, evaluate};
use super::health::{MemoriaAdmit, MemoriaHealth, SelectorHealth};
use super::request::{ExtractionRequest, SpawnDecision};
use super::runner::{
    ExtractionArtifacts, persist_local_session_memory_artifact,
    persist_local_session_memory_metadata, run_extraction,
};

type LocalJournalEventSink = dyn Fn(&JournalEvent, &str) + Send + Sync + 'static;

#[derive(Default)]
struct SessionWorkCoordinator {
    active: std::collections::HashMap<String, ActiveSessionWork>,
    queued_latest: std::collections::HashMap<String, (ExtractionRequest, u64)>,
}

struct MemoryWorkerLifecycle {
    accepting: bool,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Default for MemoryWorkerLifecycle {
    fn default() -> Self {
        Self {
            accepting: true,
            tasks: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ActiveSessionWork {
    fingerprint: u64,
    turn: u32,
}

/// Result of waiting for extraction work that belongs to one canonical turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionDrainOutcome {
    /// All extraction work through the requested turn has completed.
    Settled,
    /// A newer canonical turn owns the session now. The older caller must not
    /// publish governance derived from stale session facts.
    Superseded,
    /// Work for this turn made no progress within the per-attempt bound.
    TimedOut,
}

/// Hard upper bound for one complete background extraction attempt. Memory is
/// useful continuity, but it is not allowed to monopolize a session after the
/// interactive turn has finished. Snapshot reads and durable persistence share
/// this bounded worker budget.
pub const EXTRACTION_WORK_TIMEOUT: Duration = Duration::from_secs(20);

/// Hard upper bound on one LLM call. Memory extraction is background
/// work; a hung selector must not leave a visible thirty-second post-turn
/// tail. The rule-based fallback remains authoritative when this budget is
/// exhausted.
pub const LLM_TIMEOUT: Duration = Duration::from_secs(12);

/// Remote freshness is an optimization before extraction, not permission to
/// consume the worker's whole deadline. A local snapshot (when configured)
/// or an empty base remains a safe input when the remote read is slow.
pub const CURRENT_SNAPSHOT_READ_TIMEOUT: Duration = Duration::from_secs(3);

/// Keep enough of the end-to-end worker budget for the deterministic fallback
/// and its durable write. Selector inference may use only the budget left
/// after this reserve.
pub const EXTRACTION_PERSIST_RESERVE: Duration = Duration::from_secs(7);

/// Output token budget for the sparse JSON update. The canonical narrative is
/// intentionally small; a larger budget would only invite history-log output.
pub const EXTRACTION_MAX_OUTPUT_TOKENS: usize = 2048;
/// Bound retained semantic fingerprints per authenticated owner. Durable
/// freshness remains authoritative after eviction, so this cache may safely
/// forget the oldest inactive session without losing memory correctness.
const MAX_SESSION_STATES_PER_OWNER: usize = 1024;

// ───────────────────────────────────────────────────────────────────────
// Memory-inference resolution (async trait so tests can swap in a const)
// ───────────────────────────────────────────────────────────────────────

/// Resolve the cheap selector-tagged inference clients used by the extractor.
/// Called once per extraction attempt.
#[async_trait]
pub trait MemoryInferenceResolver: Send + Sync + std::fmt::Debug {
    async fn resolve_candidates(&self, user_id: &str) -> Vec<MemoryInferenceClient>;
}

/// Always returns the same client. Unit tests.
#[derive(Debug)]
pub struct ConstMemoryInferenceResolver(pub Option<MemoryInferenceClient>);

#[async_trait]
impl MemoryInferenceResolver for ConstMemoryInferenceResolver {
    async fn resolve_candidates(&self, _user_id: &str) -> Vec<MemoryInferenceClient> {
        self.0.iter().cloned().collect()
    }
}

// ───────────────────────────────────────────────────────────────────────
// The service
// ───────────────────────────────────────────────────────────────────────

/// Per-process background extraction coordinator. Build once at
/// server/CLI boot, hold an [`Arc`] on
/// [`crate::turn::agentic_loop::host::AgenticLoopState`].
#[derive(Clone)]
pub struct MemoryExtractionService {
    durable_store: Option<astra_services::session_memory_lifecycle::SessionMemoryLifecycleStore>,
    inference_resolver: Arc<dyn MemoryInferenceResolver>,
    memoria_client: Arc<dyn MemoriaPort>,
    ingestion: IngestionSender,
    /// Authenticated owner for an executable service. The process-wide
    /// template is deliberately unbound and can only create owner-scoped
    /// services through [`Self::scoped_to_session`].
    user_id: Option<Arc<str>>,
    session_id: Option<Arc<str>>,
    health: Arc<SelectorHealth>,
    memoria_health: Arc<MemoriaHealth>,
    /// Per-session active fingerprint plus one latest-wins queued refresh.
    /// A std mutex is appropriate because admission and handoff are short,
    /// synchronous map updates with no `.await` inside.
    work: Arc<std::sync::Mutex<SessionWorkCoordinator>>,
    broker: Arc<BackgroundActivityBroker>,
    /// Counter of background workers that have been spawned but not yet
    /// finished. Callers (CLI `session_cleanup`, server drain) use this
    /// via [`Self::wait_for_pending`] to hold shutdown open until the
    /// spawned Memoria writes actually land. Without this, CLI process
    /// exit routinely kills the extraction task mid-HTTP and the L1
    /// never persists — observable as "gate said Run but no
    /// session_memory_extraction event / no Memoria row".
    pending: Arc<std::sync::atomic::AtomicUsize>,
    /// Notifier the worker wakes when `pending` reaches zero. Pair with
    /// `pending` as a lightweight wait-for-empty primitive.
    pending_done: Arc<tokio::sync::Notify>,
    /// Process-owned extraction tasks and their admission fence. Owner-scoped
    /// services share this lifecycle so server shutdown can close every tenant
    /// before the provider-settlement coordinator is drained.
    worker_lifecycle: Arc<std::sync::Mutex<MemoryWorkerLifecycle>>,
    /// Per-session debounce state. Owned by the service so it survives
    /// the per-turn `AgenticLoopState` rebuild — the previous design
    /// stored this on `AgenticLoopState` and lost the last semantic
    /// fingerprint every turn, defeating debounce. CLI teardown can remove a
    /// known session through [`Self::forget_session`]; long-lived servers
    /// retain a bounded oldest-inactive cache.
    session_states: Arc<std::sync::Mutex<std::collections::HashMap<String, SessionMemoryState>>>,
    /// Owner-and-Session scoped service handles. Each Session gets isolated
    /// debounce/in-flight maps while endpoint health, shutdown accounting,
    /// ingestion, and the activity broker remain shared.
    owner_scoped_services: Arc<
        std::sync::Mutex<
            std::collections::HashMap<(String, String), std::sync::Weak<MemoryExtractionService>>,
        >,
    >,
    local_event_sink: Option<Arc<LocalJournalEventSink>>,
    require_local_current_snapshot: bool,
    extraction_work_timeout: Duration,
}

impl Drop for MemoryExtractionService {
    fn drop(&mut self) {
        let (Some(user_id), Some(session_id)) = (&self.user_id, &self.session_id) else {
            return;
        };
        let key = (user_id.to_string(), session_id.to_string());
        let mut scoped = self
            .owner_scoped_services
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Weak::upgrade can fail concurrently with a new admission. An old
        // handle must only remove its own entry, never its replacement.
        if scoped
            .get(&key)
            .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
        {
            scoped.remove(&key);
        }
    }
}

impl std::fmt::Debug for MemoryExtractionService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryExtractionService")
            .field("user_id", &self.user_id.as_deref())
            .field("subscribers", &self.broker.subscriber_count())
            .finish()
    }
}

impl MemoryExtractionService {
    /// Share the composition-owned memory provider with the run and its children.
    pub fn memoria_client_for_session(
        &self,
        user: &str,
        session: &str,
    ) -> Result<Arc<dyn MemoriaPort>, String> {
        self.memoria_client
            .bind_session(user, session)
            .inspect_err(|error| {
                tracing::warn!(
                    user_id = user,
                    error = %error,
                    "failed to bind the composition-owned Memoria provider"
                );
            })
    }
    /// Build a service. `memoria_client` is required — callers that
    /// can't produce one (offline CLI, no Memoria configured) should
    /// simply skip constructing the service and leave
    /// `AgenticLoopState::memory_extraction_service = None`.
    pub fn new(
        inference_resolver: Arc<dyn MemoryInferenceResolver>,
        memoria_client: Arc<dyn MemoriaPort>,
        ingestion: IngestionSender,
        user_id: impl Into<Arc<str>>,
        broker: Arc<BackgroundActivityBroker>,
    ) -> Self {
        Self::new_with_owner(
            inference_resolver,
            memoria_client,
            ingestion,
            Some(user_id.into()),
            broker,
        )
    }

    /// Build an owner-neutral process template. It cannot execute extraction
    /// itself; callers must bind it to an authenticated owner first.
    pub(crate) fn new_owner_scoped_template(
        inference_resolver: Arc<dyn MemoryInferenceResolver>,
        memoria_client: Arc<dyn MemoriaPort>,
        ingestion: IngestionSender,
        broker: Arc<BackgroundActivityBroker>,
    ) -> Self {
        Self::new_with_owner(inference_resolver, memoria_client, ingestion, None, broker)
    }

    fn new_with_owner(
        inference_resolver: Arc<dyn MemoryInferenceResolver>,
        memoria_client: Arc<dyn MemoriaPort>,
        ingestion: IngestionSender,
        user_id: Option<Arc<str>>,
        broker: Arc<BackgroundActivityBroker>,
    ) -> Self {
        Self {
            durable_store: None,
            inference_resolver,
            memoria_client,
            ingestion,
            user_id,
            session_id: None,
            health: Arc::new(SelectorHealth::new()),
            memoria_health: Arc::new(MemoriaHealth::new()),
            work: Arc::new(std::sync::Mutex::new(SessionWorkCoordinator::default())),
            broker,
            pending: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            pending_done: Arc::new(tokio::sync::Notify::new()),
            worker_lifecycle: Arc::new(std::sync::Mutex::new(MemoryWorkerLifecycle::default())),
            session_states: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            owner_scoped_services: Arc::new(
                std::sync::Mutex::new(std::collections::HashMap::new()),
            ),
            local_event_sink: None,
            require_local_current_snapshot: false,
            extraction_work_timeout: EXTRACTION_WORK_TIMEOUT,
        }
    }

    pub(crate) fn with_durable_store(mut self, pool: astra_core::SharedPool) -> Self {
        self.durable_store =
            Some(astra_services::session_memory_lifecycle::SessionMemoryLifecycleStore::new(pool));
        self
    }

    /// An explicitly dispatched extraction owns its durable input handoff.
    /// Ordinary turns retain input only in canonical Context storage.
    async fn publish_request(&self, req: &ExtractionRequest) -> Result<bool, String> {
        let Some(store) = self.durable_store.as_ref() else {
            return Ok(true);
        };
        if !self.memoria_client.admits_operation(true).await? {
            return Ok(false);
        }
        let owner = self
            .user_id
            .as_deref()
            .ok_or("unbound extraction service")?;
        use sha2::{Digest, Sha256};
        let request = serde_json::to_value(req).map_err(|error| error.to_string())?;
        let fingerprint = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&request).map_err(|error| error.to_string())?)
        );
        store
            .publish(
                owner,
                req.session_id().ok_or("missing session identity")?,
                request,
                fingerprint,
            )
            .await?;
        Ok(true)
    }

    pub(crate) async fn run_durable_claim(
        self: Arc<Self>,
        claim: astra_services::session_memory_lifecycle::SessionMemoryWorkClaim,
    ) -> Result<(), String> {
        let store = self
            .durable_store
            .clone()
            .ok_or("durable extraction storage is unavailable")?;
        let req: ExtractionRequest = serde_json::from_value(
            claim
                .work
                .active_request
                .clone()
                .ok_or("missing claimed extraction input")?,
        )
        .map_err(|error| error.to_string())?;
        let fingerprint = extraction_input_fingerprint(&req);
        let port = super::durable::DurableMemoriaPort {
            inner: Arc::clone(&self.memoria_client),
            store: store.clone(),
            claim: claim.clone(),
        };
        let mut attempt = self.as_ref().clone();
        attempt.memoria_client = Arc::new(port.clone());
        attempt.durable_store = None;
        let attempt = Arc::new(attempt);
        let result = tokio::time::timeout(self.extraction_work_timeout, async {
            if let Some(prepared) = claim.work.prepared_working.as_ref() {
                port.replay_prepared_working(prepared).await?;
                attempt.mark_session_extracted(
                    &claim.session_id,
                    fingerprint,
                    req.turn_number().ok_or("missing extraction turn")?,
                );
            } else {
                Arc::clone(&attempt)
                    .run_one_attempt(req.clone(), fingerprint)
                    .await;
            }
            Ok::<bool, String>(attempt.is_request_current(&req))
        })
        .await;
        let success = match result {
            Ok(Ok(success)) => success,
            Ok(Err(error)) => {
                tracing::warn!(session_id = %claim.session_id, %error, "durable extraction failed");
                false
            }
            Err(_) => false,
        };
        store
            .finish_extraction(
                &claim,
                success,
                req.turn_number().ok_or("missing extraction turn")?,
            )
            .await
    }

    /// Mirror emitted journal events into a caller-owned local sink.
    ///
    /// CLI uses this to append session-memory extraction events to the
    /// local `~/.astra/sessions/*.jsonl` journal even though cloud
    /// ingestion remains server-owned.
    pub fn with_local_event_sink(mut self, sink: Arc<LocalJournalEventSink>) -> Self {
        self.local_event_sink = Some(sink);
        self
    }

    /// Require a successful local `session-memory.md` refresh before the
    /// extraction counts as success. CLI edge-cloud mode enables this so
    /// `/memory session` reflects the same current-session artifact the
    /// extractor just wrote; web/cloud runtimes leave it off because their
    /// current-session read model is server-side.
    pub fn with_local_current_snapshot(mut self) -> Self {
        self.require_local_current_snapshot = true;
        self
    }

    /// Bind a multi-tenant service to the authenticated request owner.
    ///
    /// Repeated requests for the same owner and Session share admission and
    /// debounce state; different owners cannot collide even if a client
    /// supplies the same session id. Unsupported transport rebinding fails
    /// closed, disabling extraction for that request rather than writing under
    /// a bootstrap/default tenant.
    pub fn scoped_to_session(
        self: &Arc<Self>,
        user_id: &str,
        session_id: &str,
    ) -> Result<Arc<Self>, String> {
        let scope = astra_memoria::MemoryScope::new(user_id, session_id)?;
        if self.user_id.as_deref() == Some(scope.user_id.as_str())
            && self.session_id.as_deref() == Some(scope.session_id.as_str())
        {
            return Ok(Arc::clone(self));
        }

        let mut scoped = self
            .owner_scoped_services
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = scoped
            .get(&(scope.user_id.clone(), scope.session_id.clone()))
            .and_then(std::sync::Weak::upgrade)
        {
            return Ok(existing);
        }

        let service = Arc::new(Self {
            durable_store: self.durable_store.clone(),
            inference_resolver: Arc::clone(&self.inference_resolver),
            memoria_client: self
                .memoria_client
                .bind_session(&scope.user_id, &scope.session_id)?,
            ingestion: self.ingestion.clone(),
            user_id: Some(Arc::from(scope.user_id.as_str())),
            session_id: Some(Arc::from(scope.session_id.as_str())),
            health: Arc::clone(&self.health),
            // Memoria request failures may be owner-specific (binding, quota,
            // or request data). Without typed endpoint-failure evidence, one
            // tenant must never open another tenant's circuit breaker.
            memoria_health: Arc::new(MemoriaHealth::new()),
            work: Arc::new(std::sync::Mutex::new(SessionWorkCoordinator::default())),
            broker: Arc::clone(&self.broker),
            pending: Arc::clone(&self.pending),
            pending_done: Arc::clone(&self.pending_done),
            worker_lifecycle: Arc::clone(&self.worker_lifecycle),
            session_states: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            owner_scoped_services: Arc::clone(&self.owner_scoped_services),
            local_event_sink: self.local_event_sink.clone(),
            require_local_current_snapshot: self.require_local_current_snapshot,
            extraction_work_timeout: self.extraction_work_timeout,
        });
        scoped.insert((scope.user_id, scope.session_id), Arc::downgrade(&service));
        Ok(service)
    }

    #[must_use]
    pub fn owner_user_id(&self) -> Option<&str> {
        self.user_id.as_deref()
    }

    fn write_required_local_snapshot(&self, session_id: &str, content: &str) -> Result<(), String> {
        if !self.require_local_current_snapshot {
            return Ok(());
        }
        persist_local_session_memory_artifact(session_id, content)
    }

    fn persist_success_metadata(
        &self,
        session_id: &str,
        turn: u32,
        source: SessionMemoryExtractionSource,
        selector_model: Option<&str>,
    ) {
        if !self.require_local_current_snapshot {
            return;
        }
        let mut metadata =
            super::runner::load_local_session_memory_metadata(session_id).unwrap_or_default();
        metadata.session_id = session_id.to_string();
        metadata.current_snapshot_source = Some("background_extraction".to_string());
        metadata.last_extracted_turn = Some(turn);
        metadata.last_extraction_source = Some(
            match source {
                SessionMemoryExtractionSource::Llm => "llm",
                SessionMemoryExtractionSource::RuleFallback => "rule_fallback",
            }
            .to_string(),
        );
        metadata.last_remote_sync_status = Some("memoria_synced".to_string());
        metadata.last_remote_sync_at = Some(chrono::Utc::now().to_rfc3339());
        metadata.last_remote_sync_detail = None;
        metadata.last_selector_model = selector_model.map(str::to_string);
        if let Err(error) = persist_local_session_memory_metadata(session_id, &metadata) {
            tracing::warn!(
                session_id = %session_id,
                error = %error,
                "failed to persist local session-memory metadata after successful extraction"
            );
        }
    }

    /// Number of background workers that have been spawned but not
    /// finished yet.
    pub fn pending_drain(&self) -> usize {
        self.pending.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Release per-session debounce state. Callers invoke this at
    /// session end so the service doesn't leak state across an unbounded
    /// number of historical sessions. Idempotent.
    pub fn forget_session(&self, session_id: &str) {
        if let Ok(mut map) = self.session_states.lock() {
            map.remove(session_id);
        }
    }

    /// Test-only probe: inspect the per-session debounce state.
    #[cfg(test)]
    pub(crate) fn peek_state(&self, session_id: &str) -> Option<SessionMemoryState> {
        self.session_states
            .lock()
            .ok()
            .and_then(|m| m.get(session_id).cloned())
    }

    /// Block until every spawned worker has finished or `timeout` elapses.
    /// Returns the number of workers that were still in flight when the
    /// wait gave up (0 = clean drain, >0 = worker was killed on timeout).
    pub async fn wait_for_pending(&self, timeout: Duration) -> usize {
        use std::sync::atomic::Ordering;
        let deadline = Instant::now() + timeout;
        loop {
            let n = self.pending.load(Ordering::Acquire);
            if n == 0 {
                return 0;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return n;
            }
            // Notified() must be set up BEFORE re-reading pending to
            // avoid the lost-wakeup race: if the worker fires notify
            // between our check and our sleep, notified() still fires.
            let notified = self.pending_done.notified();
            tokio::pin!(notified);
            if self.pending.load(Ordering::Acquire) == 0 {
                return 0;
            }
            match tokio::time::timeout(remaining, &mut notified).await {
                Ok(()) => continue, // re-check pending on next iter
                Err(_) => return self.pending.load(Ordering::Acquire),
            }
        }
    }

    /// Close process-wide extraction admission, abort every process-owned
    /// worker, and wait within one shared deadline for their RAII guards to
    /// release durable inference ownership. This is a server-lifecycle fence,
    /// not user cancellation; provider settlement is handed to the durable
    /// coordinator by the dropped inference owner.
    pub async fn stop_for_process_shutdown(&self, timeout: Duration) -> usize {
        let tasks = {
            let mut lifecycle = self
                .worker_lifecycle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            lifecycle.accepting = false;
            lifecycle.tasks.retain(|task| !task.is_finished());
            let tasks = std::mem::take(&mut lifecycle.tasks);
            for task in &tasks {
                task.abort();
            }
            tasks
        };
        let deadline = Instant::now() + timeout;
        let _ = tokio::time::timeout(timeout, async move {
            for task in tasks {
                let _ = task.await;
            }
        })
        .await;
        self.wait_for_pending(deadline.saturating_duration_since(Instant::now()))
            .await
    }

    /// Wait only for extraction work owned by `session_id`.
    ///
    /// Server run finalization uses this instead of [`wait_for_pending`] so a
    /// slow extraction in another user/session cannot delay this session's
    /// governance or consume its cleanup timeout. Process shutdown still uses
    /// the global drain method above.
    pub async fn wait_for_session_pending_through(
        &self,
        session_id: &str,
        turn: u32,
        timeout: Duration,
    ) -> SessionDrainOutcome {
        if session_id.is_empty() {
            return SessionDrainOutcome::Settled;
        }
        let mut deadline = Instant::now() + timeout;
        let mut observed_active = None;
        loop {
            let state = {
                let work = self
                    .work
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let active = work.active.get(session_id).copied();
                let queued_turn = work
                    .queued_latest
                    .get(session_id)
                    .and_then(|(request, _)| request.turn_number());
                (active, queued_turn)
            };
            let (Some(active), queued_turn) = state else {
                return SessionDrainOutcome::Settled;
            };
            if active.turn > turn || queued_turn.is_some_and(|queued_turn| queued_turn > turn) {
                return SessionDrainOutcome::Superseded;
            }
            if observed_active.is_some_and(|observed| observed != active) {
                // Latest-wins coordination may legitimately execute one
                // already-active snapshot followed by the requested one.
                // Give each provider attempt its own bounded window instead
                // of timing out the second attempt on the first one's clock.
                deadline = Instant::now() + timeout;
            }
            observed_active = Some(active);
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return SessionDrainOutcome::TimedOut;
            }
            let notified = self.pending_done.notified();
            tokio::pin!(notified);
            if tokio::time::timeout(remaining, &mut notified)
                .await
                .is_err()
            {
                return SessionDrainOutcome::TimedOut;
            }
        }
    }

    /// Consolidate the final canonical session snapshot through the same
    /// provider instance used for extraction and prompt recall. This keeps
    /// CLI+Server, Edge+Server, and Server Only on one ownership boundary;
    /// lifecycle code must not silently construct a second env-only client.
    pub async fn run_session_end_governance(
        &self,
        facts: &astra_turn_types::session_facts::SessionFacts,
        session_id: &str,
    ) -> Result<crate::turn::cloud::session_end_governance::SessionEndReport, String> {
        if let Some(store) = self.durable_store.as_ref() {
            if !self.memoria_client.admits_operation(true).await? {
                return Err("memory maintenance requires current write consent".into());
            }
            store
                .request_finalization(
                    self.user_id.as_deref().ok_or("unbound memory owner")?,
                    session_id,
                )
                .await?;
            return Ok(
                crate::turn::cloud::session_end_governance::SessionEndReport {
                    scheduled: true,
                    ..Default::default()
                },
            );
        }
        crate::turn::cloud::session_end_governance::run_session_end_governance(
            facts,
            session_id,
            self.memoria_client.as_ref(),
        )
        .await
    }

    pub fn broker(&self) -> Arc<BackgroundActivityBroker> {
        Arc::clone(&self.broker)
    }

    /// Best-effort final flush for short or lightly-active sessions.
    ///
    /// Explicit session shutdown uses the shared extraction gate and worker.
    /// Ordinary turn completion does not schedule extraction.
    ///
    /// Message text is not classified here. The canonical fingerprint decides
    /// whether the latest snapshot is already fresh; semantic interpretation
    /// belongs to the configured extraction provider.
    pub fn maybe_spawn_shutdown_flush(self: &Arc<Self>, req: ExtractionRequest) -> SpawnDecision {
        // Shutdown does not invent a second freshness policy. The same
        // semantic fingerprint, low-information gate, health cooldown, and
        // in-flight coordination used at turn end remain authoritative.
        self.maybe_spawn(req)
    }

    /// Synchronous entry point. Evaluates the gate against the service's
    /// own per-session debounce state, emits a skip event inline when
    /// rejected, advances the debounce state and spawns the async worker
    /// when admitted.
    ///
    /// **Must run inside a Tokio runtime.**
    pub fn maybe_spawn(self: &Arc<Self>, req: ExtractionRequest) -> SpawnDecision {
        let Some((session_id, turn)) = req.session_coordinates() else {
            tracing::error!(
                scope_kind = req.inference_scope.kind(),
                "refusing session-memory extraction without session coordinates"
            );
            return SpawnDecision::Skipped;
        };
        let session_id = session_id.to_string();
        if self
            .session_id
            .as_deref()
            .is_some_and(|bound| bound != session_id)
        {
            tracing::error!("refusing session-memory extraction outside the bound Session");
            return SpawnDecision::Skipped;
        }
        let Some(user_id) = self.user_id.as_deref() else {
            tracing::error!(
                session_id = %session_id,
                "refusing session-memory extraction from an owner-neutral service template"
            );
            return SpawnDecision::Skipped;
        };
        if !self
            .worker_lifecycle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .accepting
        {
            tracing::debug!(
                session_id = %session_id,
                "skipping session-memory extraction after process shutdown admission closed"
            );
            return SpawnDecision::Skipped;
        }
        let content_fingerprint = extraction_input_fingerprint(&req);
        // Breadcrumbs for sync-path skip events. `selector_model` and
        // `attempt` only make sense in the async worker after LLM
        // resolve / persist attempt.
        let skip_breadcrumbs = SessionMemoryExtractionBreadcrumbs {
            messages_count: Some(req.messages.len() as u32),
            selector_model: None,
            attempt: None,
            llm_reason: None,
            llm_detail: None,
            persist_detail: None,
        };

        enum Admission {
            Spawn,
            Queue,
            Superseded,
            Skip(SessionMemoryExtractionSkipReason),
        }

        // Keep gate evaluation, external admission checks, and debounce
        // advancement in one critical section. Otherwise two callers can
        // both evaluate a stale pre-extraction state and the second can
        // spawn after the first worker has already completed.
        let admission = {
            let map = match self.session_states.lock() {
                Ok(m) => m,
                Err(p) => p.into_inner(),
            };
            let state_ref = map.get(&session_id);
            let default_state;
            let state = match state_ref {
                Some(s) => s,
                None => {
                    default_state = SessionMemoryState::default();
                    &default_state
                }
            };
            let dec = evaluate(state, &session_id, content_fingerprint);

            if let GateDecision::Skip(reason) = dec {
                Admission::Skip(reason)
            } else {
                let mut work = self
                    .work
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match work.active.get(&session_id).copied() {
                    None => match self.memoria_health.admit() {
                        MemoriaAdmit::CoolingDown => {
                            Admission::Skip(SessionMemoryExtractionSkipReason::MemoriaUnhealthy)
                        }
                        MemoriaAdmit::Ready => {
                            work.active.insert(
                                session_id.clone(),
                                ActiveSessionWork {
                                    fingerprint: content_fingerprint,
                                    turn,
                                },
                            );
                            Admission::Spawn
                        }
                    },
                    Some(active)
                        if active.turn > turn
                            || work.queued_latest.get(&session_id).is_some_and(
                                |(queued, _)| {
                                    queued.turn_number().is_some_and(|queued| queued > turn)
                                },
                            ) =>
                    {
                        Admission::Superseded
                    }
                    Some(active)
                        if active.fingerprint == content_fingerprint
                            || work.queued_latest.get(&session_id).is_some_and(
                                |(_, queued_fingerprint)| {
                                    *queued_fingerprint == content_fingerprint
                                },
                            ) =>
                    {
                        // This request cannot spawn, so it must not consume a
                        // scarce cooldown-recovery probe.
                        Admission::Skip(SessionMemoryExtractionSkipReason::InFlight)
                    }
                    Some(_) => {
                        // The existing owner will process the latest snapshot
                        // before releasing the session slot. No second worker
                        // or independent provider admission is created.
                        work.queued_latest
                            .insert(session_id.clone(), (req.clone(), content_fingerprint));
                        Admission::Queue
                    }
                }
            }
        };

        match admission {
            Admission::Spawn => {}
            Admission::Queue => {
                // Wake turn-scoped drain waiters so an older cleanup can
                // observe that it has been superseded immediately.
                self.pending_done.notify_waiters();
                return SpawnDecision::Queued;
            }
            Admission::Superseded => {
                self.emit_skip_event(
                    user_id,
                    Some(session_id.as_str()),
                    turn,
                    SessionMemoryExtractionSkipReason::Superseded,
                    &skip_breadcrumbs,
                );
                return SpawnDecision::Skipped;
            }
            Admission::Skip(reason) => {
                let sid_opt = if session_id.is_empty() {
                    None
                } else {
                    Some(session_id.as_str())
                };
                self.emit_skip_event(user_id, sid_opt, turn, reason, &skip_breadcrumbs);
                return SpawnDecision::Skipped;
            }
        }

        // Serialize the final admission check with process shutdown. Gate
        // evaluation may race with shutdown, but no worker can be installed
        // after the lifecycle fence closes.
        let mut worker_lifecycle = self
            .worker_lifecycle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !worker_lifecycle.accepting {
            let mut work = self
                .work
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            work.active.remove(&session_id);
            work.queued_latest.remove(&session_id);
            self.pending_done.notify_waiters();
            return SpawnDecision::Skipped;
        }

        // Track in-flight workers so shutdown can drain them. The
        // counter is `fetch_add`'d synchronously BEFORE the spawn so a
        // caller that calls `wait_for_pending` immediately after
        // `maybe_spawn` still sees the task. The counter is decremented
        // in the spawned task, and `pending_done` is notified so waiters
        // can re-check without busy-polling.
        use std::sync::atomic::Ordering;
        self.pending.fetch_add(1, Ordering::AcqRel);
        let svc = Arc::clone(self);
        let pending = Arc::clone(&self.pending);
        let pending_done = Arc::clone(&self.pending_done);
        let pending_guard = PendingGuard::new(pending, pending_done);
        let work_guard = SessionWorkGuard::new(Arc::clone(&self.work), session_id.clone());
        let task = tokio::spawn(async move {
            let _pending_guard = pending_guard;
            let _work_guard = work_guard;
            let mut next = Some((req, content_fingerprint));
            while let Some((request, fingerprint)) = next {
                let timeout_session_id = request
                    .session_id()
                    .map(str::to_string)
                    .expect("admitted extraction request has a session id");
                let timeout_turn = request
                    .turn_number()
                    .expect("admitted extraction request has a turn");
                let timeout_messages_count = request.messages.len() as u32;
                let started = Instant::now();
                if tokio::time::timeout(
                    svc.extraction_work_timeout,
                    Arc::clone(&svc).run_one(request, fingerprint),
                )
                .await
                .is_err()
                {
                    svc.record_extraction_deadline_exceeded(
                        &timeout_session_id,
                        timeout_turn,
                        timeout_messages_count,
                        started.elapsed().as_millis() as u64,
                    );
                }
                next = svc.take_queued_or_release(&session_id);
            }
        });
        worker_lifecycle.tasks.retain(|task| !task.is_finished());
        worker_lifecycle.tasks.push(task);
        SpawnDecision::Spawned
    }

    // ── internals ─────────────────────────────────────────────────────

    async fn run_one(self: Arc<Self>, req: ExtractionRequest, content_fingerprint: u64) {
        if let Some(store) = self.durable_store.as_ref() {
            let Some(owner) = self.user_id.as_deref() else {
                return;
            };
            let Some(session) = req.session_id() else {
                return;
            };
            let result = async {
                if !self.publish_request(&req).await? {
                    return Ok(());
                }
                store.request_extraction(owner, session).await?;
                if let Some(claim) = store.claim(owner, session).await? {
                    if claim.work.active_request.is_some() {
                        Arc::clone(&self).run_durable_claim(claim).await?;
                    } else {
                        store.release(&claim, true).await?;
                    }
                }
                Ok::<(), String>(())
            }
            .await;
            if let Err(error) = result {
                tracing::warn!(session_id = session, %error, "durable extraction dispatch failed");
            }
            return;
        }
        self.run_one_attempt(req, content_fingerprint).await;
    }

    async fn run_one_attempt(self: Arc<Self>, req: ExtractionRequest, content_fingerprint: u64) {
        // This lightweight admission task must not load snapshots, resolve a
        // model, spend tokens or schedule writes when consent forbids them.
        let Some((session_id, turn)) = req.session_coordinates() else {
            tracing::error!(
                scope_kind = req.inference_scope.kind(),
                "refusing session-memory worker without session coordinates"
            );
            return;
        };
        let session_id = session_id.to_string();
        let Some(user_id) = self.user_id.as_deref().map(str::to_string) else {
            tracing::error!(
                session_id = %session_id,
                "refusing session-memory worker execution without an authenticated owner"
            );
            return;
        };
        let messages_count = req.messages.len() as u32;
        match self.memoria_client.admits_operation(true).await {
            Ok(true) => {}
            Ok(false) => {
                let breadcrumbs = SessionMemoryExtractionBreadcrumbs {
                    messages_count: Some(messages_count),
                    selector_model: None,
                    attempt: None,
                    llm_reason: None,
                    llm_detail: None,
                    persist_detail: None,
                };
                self.emit_skip_event(
                    &user_id,
                    Some(&session_id),
                    turn,
                    SessionMemoryExtractionSkipReason::AccessDisabled,
                    &breadcrumbs,
                );
                return;
            }
            Err(error) => {
                tracing::warn!(%error, "memory extraction admission unavailable");
                return;
            }
        }
        let started = Instant::now();
        // Process-local admission cannot see a worker that completed in a
        // previous CLI process or server pod. Read the durable snapshot before
        // spending selector tokens. A normal turn is idempotent once that
        // snapshot covers it; explicit correction/undo requests may replace a
        // same-turn snapshot with corrected state.
        let current = match self
            .load_current_memory_with_freshness(&session_id, CURRENT_SNAPSHOT_READ_TIMEOUT)
            .await
        {
            Ok(current) => current,
            Err(error) => {
                tracing::warn!(session_id, %error, "session memory extraction deferred until its current snapshot is readable");
                let duration_ms = started.elapsed().as_millis() as u64;
                let breadcrumbs = SessionMemoryExtractionBreadcrumbs {
                    messages_count: Some(messages_count),
                    selector_model: None,
                    attempt: None,
                    llm_reason: None,
                    llm_detail: None,
                    persist_detail: Some("Current session memory could not be read".into()),
                };
                self.emit_error_event(
                    &user_id,
                    Some(&session_id),
                    turn,
                    SessionMemoryExtractionErrorReason::SnapshotReadFailed,
                    duration_ms,
                    &breadcrumbs,
                );
                self.broker.emit(BackgroundActivity::Errored {
                    session_id,
                    turn,
                    reason: SessionMemoryExtractionErrorReason::SnapshotReadFailed,
                    detail: Some("Current session memory could not be read; retry later".into()),
                    duration_ms,
                });
                return;
            }
        };
        if current
            .as_ref()
            .and_then(|loaded| loaded.updated_turn)
            .is_some_and(|updated_turn| updated_turn >= turn)
            && !req.reanchors_current_objective
        {
            self.mark_session_extracted(&session_id, content_fingerprint, turn);
            let breadcrumbs = SessionMemoryExtractionBreadcrumbs {
                messages_count: Some(messages_count),
                selector_model: None,
                attempt: None,
                llm_reason: None,
                llm_detail: None,
                persist_detail: None,
            };
            self.emit_skip_event(
                &user_id,
                Some(&session_id),
                turn,
                SessionMemoryExtractionSkipReason::AlreadyCurrent,
                &breadcrumbs,
            );
            return;
        }
        let current_memory = current.map(|loaded| loaded.content).unwrap_or_default();
        let selector_candidates = self.inference_resolver.resolve_candidates(&user_id).await;
        let resolved_selector_model = selector_candidates
            .first()
            .map(|candidate| candidate.model_name().to_string());
        let effective_selectors: Vec<MemoryInferenceClient> = selector_candidates
            .into_iter()
            .filter(|candidate| self.health.is_healthy(candidate.model_name()))
            .collect();
        if resolved_selector_model.is_some() && effective_selectors.is_empty() {
            let cooldown_breadcrumbs = SessionMemoryExtractionBreadcrumbs {
                messages_count: Some(messages_count),
                selector_model: resolved_selector_model.clone(),
                attempt: None,
                llm_reason: None,
                llm_detail: None,
                persist_detail: None,
            };
            self.emit_skip_event(
                &user_id,
                Some(&session_id),
                turn,
                SessionMemoryExtractionSkipReason::SelectorCooldown,
                &cooldown_breadcrumbs,
            );
        }
        if !effective_selectors.is_empty() {
            self.broker.emit(BackgroundActivity::Started {
                session_id: session_id.clone(),
                turn,
            });
        }

        let selector_budget = LLM_TIMEOUT.min(
            self.extraction_work_timeout
                .saturating_sub(started.elapsed())
                .saturating_sub(EXTRACTION_PERSIST_RESERVE),
        );
        let artifacts = run_extraction(
            &self.memoria_client,
            &req.inference_scope,
            &req.messages,
            turn as usize,
            &current_memory,
            &req.session_facts,
            &effective_selectors,
            selector_budget,
            EXTRACTION_MAX_OUTPUT_TOKENS,
        )
        .await;
        let duration_ms = started.elapsed().as_millis() as u64;

        match artifacts {
            ExtractionArtifacts::NoChange {
                selector_model,
                failed_candidates,
            } => {
                self.record_selector_failures(&failed_candidates);
                self.health.clear(&selector_model);
                self.mark_session_extracted(&session_id, content_fingerprint, turn);
                let breadcrumbs = SessionMemoryExtractionBreadcrumbs {
                    messages_count: Some(messages_count),
                    selector_model: Some(selector_model),
                    attempt: None,
                    llm_reason: None,
                    llm_detail: None,
                    persist_detail: None,
                };
                self.emit_skip_event(
                    &user_id,
                    Some(&session_id),
                    turn,
                    SessionMemoryExtractionSkipReason::NoSemanticChange,
                    &breadcrumbs,
                );
                self.broker.emit(BackgroundActivity::NoChange {
                    session_id,
                    turn,
                    duration_ms,
                });
            }
            ExtractionArtifacts::Persisted {
                source,
                bytes_written,
                store_attempt,
                content,
                selector_model,
                failed_candidates,
                cleanup_error_reason,
            } => {
                self.record_selector_failures(&failed_candidates);
                // Memoria accepted a write → breaker closes (or stays
                // closed) and the consecutive-failure counter resets.
                self.memoria_health.record_success();
                // LLM source proved this selector model is reachable; lift
                // any recent failure cooldown after a proven successful call.
                if matches!(source, SessionMemoryExtractionSource::Llm)
                    && let Some(name) = selector_model.as_deref()
                {
                    self.health.clear(name);
                }
                let selector_model_for_event = match source {
                    SessionMemoryExtractionSource::Llm => selector_model.clone(),
                    SessionMemoryExtractionSource::RuleFallback => selector_model
                        .clone()
                        .or_else(|| resolved_selector_model.clone()),
                };
                if let Err(error) = self.write_required_local_snapshot(&session_id, &content) {
                    tracing::warn!(
                        session_id = %session_id,
                        error = %error,
                        "session_memory persisted remotely but could not refresh the required local current-session snapshot"
                    );
                    let bc = SessionMemoryExtractionBreadcrumbs {
                        messages_count: Some(messages_count),
                        selector_model: selector_model_for_event.clone(),
                        attempt: Some(store_attempt),
                        llm_reason: None,
                        llm_detail: None,
                        persist_detail: Some(error.clone()),
                    };
                    self.emit_error_event(
                        &user_id,
                        Some(&session_id),
                        turn,
                        SessionMemoryExtractionErrorReason::WriteFailed,
                        duration_ms,
                        &bc,
                    );
                    self.broker.emit(BackgroundActivity::Errored {
                        session_id: session_id.clone(),
                        turn,
                        reason: SessionMemoryExtractionErrorReason::WriteFailed,
                        detail: Some(error),
                        duration_ms,
                    });
                    return;
                }
                self.mark_session_extracted(&session_id, content_fingerprint, turn);
                self.broker.emit(BackgroundActivity::Finished {
                    session_id: session_id.clone(),
                    turn,
                    source,
                    duration_ms,
                });
                let bc = SessionMemoryExtractionBreadcrumbs {
                    messages_count: Some(messages_count),
                    selector_model: selector_model_for_event.clone(),
                    attempt: Some(store_attempt),
                    llm_reason: None,
                    llm_detail: None,
                    persist_detail: None,
                };
                self.emit_success_event(
                    &user_id,
                    Some(&session_id),
                    turn,
                    source,
                    bytes_written,
                    duration_ms,
                    &bc,
                );
                self.emit_cleanup_diagnostic(
                    &user_id,
                    Some(&session_id),
                    turn,
                    cleanup_error_reason,
                );
                self.persist_success_metadata(
                    &session_id,
                    turn,
                    source,
                    selector_model_for_event.as_deref(),
                );
            }
            ExtractionArtifacts::LlmFailedPersistedFallback {
                error_reason,
                error_detail,
                bytes_written,
                store_attempt,
                content,
                selector_model,
                failed_candidates,
                cleanup_error_reason,
            } => {
                self.record_selector_failures(&failed_candidates);
                // Memoria persist still succeeded on this branch, so
                // the circuit breaker resets. Only the LLM selector
                // model is marked unhealthy.
                self.memoria_health.record_success();
                if let Err(error) = self.write_required_local_snapshot(&session_id, &content) {
                    tracing::warn!(
                        session_id = %session_id,
                        error = %error,
                        "session_memory fallback persisted remotely but could not refresh the required local current-session snapshot"
                    );
                    let bc = SessionMemoryExtractionBreadcrumbs {
                        messages_count: Some(messages_count),
                        selector_model: selector_model.clone(),
                        attempt: Some(store_attempt),
                        llm_reason: Some(error_reason),
                        llm_detail: error_detail.clone(),
                        persist_detail: Some(error.clone()),
                    };
                    self.emit_error_event(
                        &user_id,
                        Some(&session_id),
                        turn,
                        SessionMemoryExtractionErrorReason::WriteFailed,
                        duration_ms,
                        &bc,
                    );
                    self.broker.emit(BackgroundActivity::Errored {
                        session_id: session_id.clone(),
                        turn,
                        reason: SessionMemoryExtractionErrorReason::WriteFailed,
                        detail: Some(error),
                        duration_ms,
                    });
                    return;
                }
                self.mark_session_extracted(&session_id, content_fingerprint, turn);
                // LLM failed but rule-based content did land. Surface
                // the error live, but record the journal outcome as a
                // successful fallback write so postmortems stop reading
                // this branch as "nothing was persisted".
                let bc = SessionMemoryExtractionBreadcrumbs {
                    messages_count: Some(messages_count),
                    selector_model: selector_model.clone(),
                    attempt: Some(store_attempt),
                    llm_reason: Some(error_reason),
                    llm_detail: error_detail.clone(),
                    persist_detail: None,
                };
                self.emit_success_event(
                    &user_id,
                    Some(&session_id),
                    turn,
                    SessionMemoryExtractionSource::RuleFallback,
                    bytes_written,
                    duration_ms,
                    &bc,
                );
                self.emit_cleanup_diagnostic(
                    &user_id,
                    Some(&session_id),
                    turn,
                    cleanup_error_reason,
                );
                self.persist_success_metadata(
                    &session_id,
                    turn,
                    SessionMemoryExtractionSource::RuleFallback,
                    selector_model.as_deref(),
                );
                self.broker.emit(BackgroundActivity::Errored {
                    session_id: session_id.clone(),
                    turn,
                    reason: error_reason,
                    detail: error_detail.clone(),
                    duration_ms,
                });
                self.broker.emit(BackgroundActivity::Finished {
                    session_id: session_id.clone(),
                    turn,
                    source: SessionMemoryExtractionSource::RuleFallback,
                    duration_ms,
                });
            }
            ExtractionArtifacts::PersistFailed {
                error_reason,
                persist_error_detail,
                llm_error_reason,
                llm_error_detail,
                selector_model,
                failed_candidates,
            } => {
                self.record_selector_failures(&failed_candidates);
                // Memoria persist failed → breaker counts it. Enough
                // consecutive failures trip the breaker and skip
                // future `maybe_spawn` until the cooldown elapses.
                self.memoria_health.record_failure();
                let bc = SessionMemoryExtractionBreadcrumbs {
                    messages_count: Some(messages_count),
                    selector_model: selector_model.clone(),
                    // `attempt` is unavailable on PersistFailed since
                    // run_extraction doesn't surface partial-attempt
                    // counts when nothing landed; use None so the
                    // field is omitted rather than misleadingly 0.
                    attempt: None,
                    llm_reason: llm_error_reason,
                    llm_detail: llm_error_detail.clone(),
                    persist_detail: persist_error_detail.clone(),
                };
                self.emit_error_event(
                    &user_id,
                    Some(&session_id),
                    turn,
                    error_reason,
                    duration_ms,
                    &bc,
                );
                self.broker.emit(BackgroundActivity::Errored {
                    session_id: session_id.clone(),
                    turn,
                    reason: error_reason,
                    detail: persist_error_detail
                        .clone()
                        .or_else(|| llm_error_detail.clone()),
                    duration_ms,
                });
            }
        }
    }

    fn take_queued_or_release(&self, session_id: &str) -> Option<(ExtractionRequest, u64)> {
        let mut work = self
            .work
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((request, fingerprint)) = work.queued_latest.remove(session_id) {
            let turn = request.turn_number().unwrap_or_default();
            work.active.insert(
                session_id.to_string(),
                ActiveSessionWork { fingerprint, turn },
            );
            drop(work);
            self.pending_done.notify_waiters();
            Some((request, fingerprint))
        } else {
            work.active.remove(session_id);
            drop(work);
            self.pending_done.notify_waiters();
            None
        }
    }
}

struct PendingGuard {
    pending: Arc<std::sync::atomic::AtomicUsize>,
    pending_done: Arc<tokio::sync::Notify>,
}

impl PendingGuard {
    fn new(
        pending: Arc<std::sync::atomic::AtomicUsize>,
        pending_done: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            pending,
            pending_done,
        }
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        self.pending.fetch_sub(1, Ordering::AcqRel);
        // Per-session drains must wake when any worker finishes; global drains
        // simply re-check the aggregate counter and continue if needed.
        self.pending_done.notify_waiters();
    }
}

/// Panic-safe release of per-session work ownership.
struct SessionWorkGuard {
    work: Arc<std::sync::Mutex<SessionWorkCoordinator>>,
    session_id: String,
}

impl SessionWorkGuard {
    fn new(work: Arc<std::sync::Mutex<SessionWorkCoordinator>>, session_id: String) -> Self {
        Self { work, session_id }
    }
}

impl Drop for SessionWorkGuard {
    fn drop(&mut self) {
        let mut work = self
            .work
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        work.active.remove(&self.session_id);
        work.queued_latest.remove(&self.session_id);
    }
}

fn extraction_input_fingerprint(req: &ExtractionRequest) -> u64 {
    use std::hash::{Hash, Hasher};

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    req.had_error.hash(&mut hasher);
    req.reanchors_current_objective.hash(&mut hasher);

    for file in &req.session_facts.active_files {
        file.path.hash(&mut hasher);
        file.last_action.hash(&mut hasher);
        file.turn.hash(&mut hasher);
    }
    for tool in &req.session_facts.recent_tool_calls {
        tool.name.hash(&mut hasher);
        tool.ok.hash(&mut hasher);
        tool.turn.hash(&mut hasher);
    }
    req.session_facts.blocked_tools.hash(&mut hasher);
    req.session_facts.error_state.total_errors.hash(&mut hasher);
    req.session_facts.error_state.last_error.hash(&mut hasher);
    req.session_facts
        .error_state
        .last_error_turn
        .hash(&mut hasher);

    let recent = req
        .messages
        .iter()
        .rev()
        .filter(|message| !is_runtime_owned_message(message))
        .take(64)
        .collect::<Vec<_>>();
    for message in recent.into_iter().rev() {
        message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("")
            .hash(&mut hasher);
        if let Some(content) = message.get("content") {
            content.to_string().hash(&mut hasher);
        }
        if let Some(tool_calls) = message.get("tool_calls") {
            tool_calls.to_string().hash(&mut hasher);
        }
        message
            .get("tool_call_id")
            .and_then(Value::as_str)
            .hash(&mut hasher);
    }
    hasher.finish()
}

impl MemoryExtractionService {
    /// Resolve optional session memory under the interactive context-building
    /// deadline. This is deliberately separate from extraction/governance
    /// reads, whose maintenance semantics must not inherit a UI latency cap.
    pub async fn current_session_memory_entry_for_pipeline_with_deadline(
        &self,
        session_id: &str,
        deadline: Duration,
    ) -> Option<astra_turn_core::context_sources::MemoryEntry> {
        let loaded = if self.require_local_current_snapshot {
            super::runner::load_current_session_memory_preferring_local_with_deadline(
                self.memoria_client.as_ref(),
                session_id,
                deadline,
            )
            .await?
        } else {
            super::runner::load_current_session_memory_with_deadline(
                self.memoria_client.as_ref(),
                session_id,
                deadline,
            )
            .await?
        };
        crate::turn::wire_assembly::session_memory_entry_for_user_turn(
            Some(&loaded.content),
            loaded.updated_turn,
        )
    }

    fn record_selector_failure(&self, model_name: &str, _detail: Option<&str>) {
        self.health.mark_failed(model_name);
    }

    fn record_selector_failures(&self, failures: &[super::runner::LlmCandidateFailure]) {
        for failure in failures {
            self.record_selector_failure(&failure.model_name, failure.detail.as_deref());
        }
    }

    fn mark_session_extracted(
        &self,
        session_id: &str,
        content_fingerprint: u64,
        current_turn: u32,
    ) {
        let mut map = self
            .session_states
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !map.contains_key(session_id) && map.len() >= MAX_SESSION_STATES_PER_OWNER {
            let active = self
                .work
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .active
                .keys()
                .cloned()
                .collect::<std::collections::HashSet<_>>();
            let evict = map
                .iter()
                .filter(|(candidate, _)| !active.contains(*candidate))
                .min_by_key(|(_, state)| state.last_extraction_time)
                .map(|(candidate, _)| candidate.clone());
            if let Some(evict) = evict {
                map.remove(&evict);
            }
        }
        map.entry(session_id.to_string())
            .or_default()
            .mark_extracted(content_fingerprint, current_turn);
    }

    /// Whether the exact request snapshot is known current for this service
    /// owner. A positive answer is produced only after a durable write, a
    /// verified existing snapshot, or a selector-confirmed semantic no-op;
    /// it is therefore the safety precondition for destructive session-end
    /// governance.
    pub fn is_request_current(&self, request: &ExtractionRequest) -> bool {
        let Some((session_id, _)) = request.session_coordinates() else {
            return false;
        };
        let fingerprint = extraction_input_fingerprint(request);
        self.session_states
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(session_id)
            .is_some_and(|state| {
                state.initialized && state.content_fingerprint == Some(fingerprint)
            })
    }

    async fn load_current_memory_with_freshness(
        &self,
        session_id: &str,
        deadline: Duration,
    ) -> Result<Option<super::runner::LoadedSessionMemory>, String> {
        if self.require_local_current_snapshot {
            Ok(
                super::runner::load_current_session_memory_preferring_local_with_deadline(
                    self.memoria_client.as_ref(),
                    session_id,
                    deadline,
                )
                .await,
            )
        } else {
            tokio::time::timeout(
                deadline,
                super::runner::load_current_session_memory_checked(
                    self.memoria_client.as_ref(),
                    session_id,
                ),
            )
            .await
            .map_err(|_| "memory snapshot read timed out".to_string())?
            .map_err(|error| error.to_string())
        }
    }

    // ── event emission helpers ────────────────────────────────────────

    fn enqueue(&self, event: JournalEvent, user_id: &str) {
        if let Some(sink) = self.local_event_sink.as_ref() {
            sink(&event, user_id);
        }
        match IngestionEvent::from_journal_event(&event, user_id) {
            Ok(ingestion_event) => self.ingestion.enqueue(ingestion_event),
            Err(error) => tracing::warn!(
                target: "astra_runtime::session_memory",
                error = %error,
                "invalid session memory journal event for cloud ingestion"
            ),
        }
    }

    fn emit_cleanup_diagnostic(
        &self,
        user_id: &str,
        session_id: Option<&str>,
        turn: u32,
        reason: Option<SessionMemoryExtractionErrorReason>,
    ) {
        if matches!(
            reason,
            Some(SessionMemoryExtractionErrorReason::PurgeFailed)
        ) {
            self.enqueue(
                JournalEvent::subsystem_diagnostic(
                    session_id,
                    turn,
                    SubsystemDiagnosticSeverity::Warning,
                    "session_memory",
                    "stale_snapshot_cleanup",
                    "purge_failed",
                ),
                user_id,
            );
        }
    }

    fn emit_skip_event(
        &self,
        user_id: &str,
        session_id: Option<&str>,
        turn: u32,
        reason: SessionMemoryExtractionSkipReason,
        breadcrumbs: &SessionMemoryExtractionBreadcrumbs,
    ) {
        self.enqueue(
            JournalEvent::session_memory_extraction(
                session_id,
                turn,
                0,
                SessionMemoryExtractionOutcome::Skipped { reason },
                breadcrumbs,
            ),
            user_id,
        );
    }

    fn emit_success_event(
        &self,
        user_id: &str,
        session_id: Option<&str>,
        turn: u32,
        source: SessionMemoryExtractionSource,
        bytes_written: u64,
        duration_ms: u64,
        breadcrumbs: &SessionMemoryExtractionBreadcrumbs,
    ) {
        self.enqueue(
            JournalEvent::session_memory_extraction(
                session_id,
                turn,
                duration_ms,
                SessionMemoryExtractionOutcome::Extracted {
                    source,
                    bytes_written,
                },
                breadcrumbs,
            ),
            user_id,
        );
    }

    fn emit_error_event(
        &self,
        user_id: &str,
        session_id: Option<&str>,
        turn: u32,
        reason: SessionMemoryExtractionErrorReason,
        duration_ms: u64,
        breadcrumbs: &SessionMemoryExtractionBreadcrumbs,
    ) {
        self.enqueue(
            JournalEvent::session_memory_extraction(
                session_id,
                turn,
                duration_ms,
                SessionMemoryExtractionOutcome::Errored { reason },
                breadcrumbs,
            ),
            user_id,
        );
    }

    fn record_extraction_deadline_exceeded(
        &self,
        session_id: &str,
        turn: u32,
        messages_count: u32,
        duration_ms: u64,
    ) {
        let Some(user_id) = self.user_id.as_deref() else {
            return;
        };
        tracing::warn!(
            session_id,
            turn,
            timeout_ms = self.extraction_work_timeout.as_millis(),
            "session-memory extraction exceeded its total worker deadline"
        );
        let breadcrumbs = SessionMemoryExtractionBreadcrumbs {
            messages_count: Some(messages_count),
            selector_model: None,
            attempt: None,
            llm_reason: None,
            llm_detail: None,
            persist_detail: None,
        };
        self.emit_error_event(
            user_id,
            Some(session_id),
            turn,
            SessionMemoryExtractionErrorReason::DeadlineExceeded,
            duration_ms,
            &breadcrumbs,
        );
        self.broker.emit(BackgroundActivity::Errored {
            session_id: session_id.to_string(),
            turn,
            reason: SessionMemoryExtractionErrorReason::DeadlineExceeded,
            detail: Some("session-memory extraction deadline exceeded".to_string()),
            duration_ms,
        });
    }
}

// ───────────────────────────────────────────────────────────────────────
// Tests
// ───────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_hooks::DirectMemoryInferenceClient;
    use crate::turn::cloud::memoria_compact::MemoriaMemory;
    use astra_services::event_ingestion::IngestionEvent;
    use serde_json::json;
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn extraction_scope(
        session_id: impl Into<String>,
        turn: u32,
    ) -> astra_turn_types::InferenceInvocationScope {
        astra_turn_types::InferenceInvocationScope::Session {
            session_id: session_id.into(),
            turn,
            round: 0,
            operation_id: "memory_extraction".to_string(),
            logical_attempt: 0,
        }
    }

    /// Minimal capturing mock — records every `store` for assertion.
    #[derive(Default)]
    struct CapturingMemoria {
        stored: Mutex<Vec<(String, String, Option<String>)>>, // (content, memory_type, session_id)
        purged: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl MemoriaPort for CapturingMemoria {
        async fn retrieve_ext(
            &self,
            _query: &str,
            session_id: Option<&str>,
            _top_k: usize,
            filter_session: bool,
        ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
            Ok(self
                .stored
                .lock()
                .unwrap()
                .iter()
                .enumerate()
                .filter(|(_, (_, _, stored_session_id))| {
                    !filter_session
                        || session_id
                            .is_none_or(|expected| stored_session_id.as_deref() == Some(expected))
                })
                .map(
                    |(index, (content, memory_type, stored_session_id))| MemoriaMemory {
                        memory_id: format!("mem-{}", index + 1),
                        content: content.clone(),
                        memory_type: memory_type.clone(),
                        retrieval_score: None,
                        observed_at: None,
                        updated_at: None,
                        trust_tier: Some("T3".to_string()),
                        session_id: stored_session_id.clone(),
                        user_id: Some("test-user".to_string()),
                    },
                )
                .collect())
        }

        async fn store(
            &self,
            content: &str,
            memory_type: &str,
            session_id: Option<&str>,
            _trust_tier: Option<&str>,
        ) -> Result<String, String> {
            self.stored.lock().unwrap().push((
                content.to_string(),
                memory_type.to_string(),
                session_id.map(str::to_string),
            ));
            Ok(format!("mem-{}", self.stored.lock().unwrap().len()))
        }

        async fn purge_working(&self, session_id: &str) -> Result<u64, String> {
            self.purged.lock().unwrap().push(session_id.to_string());
            Ok(0)
        }

        async fn store_episode(&self, session_id: &str, overview: &str) -> Result<String, String> {
            let content =
                crate::turn::cloud::memoria_compact::encode_episode_memory(session_id, overview);
            self.store(&content, "episodic", Some(session_id), Some("T3"))
                .await
        }
    }

    #[derive(Clone, Default)]
    struct OwnerBindingMemoria {
        owner: Option<String>,
        bindings: Arc<Mutex<Vec<String>>>,
    }

    #[derive(Debug)]
    struct PendingMemoryInferenceResolver;

    #[async_trait]
    impl MemoryInferenceResolver for PendingMemoryInferenceResolver {
        async fn resolve_candidates(&self, _user_id: &str) -> Vec<MemoryInferenceClient> {
            std::future::pending().await
        }
    }

    #[async_trait]
    impl MemoriaPort for OwnerBindingMemoria {
        fn bind_owner(&self, user_id: &str) -> Result<Arc<dyn MemoriaPort>, String> {
            let scope = astra_memoria::MemoryScope::new(user_id, "owner-binding-test")?;
            self.bindings.lock().unwrap().push(scope.user_id.clone());
            Ok(Arc::new(Self {
                owner: Some(scope.user_id),
                bindings: Arc::clone(&self.bindings),
            }))
        }

        async fn retrieve_ext(
            &self,
            _query: &str,
            _session_id: Option<&str>,
            _top_k: usize,
            _filter_session: bool,
        ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
            Ok(Vec::new())
        }

        async fn store(
            &self,
            _content: &str,
            _memory_type: &str,
            _session_id: Option<&str>,
            _trust_tier: Option<&str>,
        ) -> Result<String, String> {
            self.owner
                .as_ref()
                .map(|owner| format!("memory-for-{owner}"))
                .ok_or_else(|| "owner was not bound".to_string())
        }

        async fn purge_working(&self, _session_id: &str) -> Result<u64, String> {
            Ok(0)
        }
    }

    #[test]
    fn owner_scoped_services_are_cached_per_owner_and_isolate_session_state() {
        let port = Arc::new(OwnerBindingMemoria::default());
        let bindings = Arc::clone(&port.bindings);
        let (tx, _rx) = IngestionSender::for_tests(16);
        let root = Arc::new(MemoryExtractionService::new_owner_scoped_template(
            Arc::new(ConstMemoryInferenceResolver(None)),
            port,
            tx,
            Arc::new(BackgroundActivityBroker::new()),
        ));

        let alice_a = root.scoped_to_session("alice", "same-session").unwrap();
        let alice_b = root.scoped_to_session("alice", "same-session").unwrap();
        let bob = root.scoped_to_session("bob", "same-session").unwrap();

        assert!(Arc::ptr_eq(&alice_a, &alice_b));
        assert!(!Arc::ptr_eq(&alice_a, &bob));
        assert_eq!(root.owner_user_id(), None);
        assert_eq!(alice_a.owner_user_id(), Some("alice"));
        assert_eq!(bob.owner_user_id(), Some("bob"));
        assert_eq!(&*bindings.lock().unwrap(), &["alice", "bob"]);

        let alice_other = root.scoped_to_session("alice", "other-session").unwrap();
        assert!(!Arc::ptr_eq(&alice_a, &alice_other));
        assert_eq!(alice_other.session_id.as_deref(), Some("other-session"));
        assert_eq!(
            alice_other.maybe_spawn(sample_req("same-session", 1_000, false)),
            SpawnDecision::Skipped
        );

        alice_a.mark_session_extracted("same-session", 11, 2);
        assert!(alice_a.peek_state("same-session").is_some());
        assert!(bob.peek_state("same-session").is_none());
        assert!(Arc::ptr_eq(&alice_a.pending, &bob.pending));
        assert!(!Arc::ptr_eq(&alice_a.memoria_health, &bob.memoria_health));
        for _ in 0..crate::session_memory::health::MEMORIA_FAILURE_THRESHOLD {
            alice_a.memoria_health.record_failure();
        }
        assert_eq!(alice_a.memoria_health.admit(), MemoriaAdmit::CoolingDown);
        assert_eq!(
            bob.memoria_health.admit(),
            MemoriaAdmit::Ready,
            "one owner's request failures must not suppress another owner"
        );
    }

    #[tokio::test]
    async fn process_shutdown_closes_all_owner_admission_and_aborts_pending_workers() {
        let memoria = Arc::new(OwnerBindingMemoria::default());
        let (ingestion, _rx) = IngestionSender::for_tests(32);
        let template = Arc::new(MemoryExtractionService::new_owner_scoped_template(
            Arc::new(PendingMemoryInferenceResolver),
            memoria,
            ingestion,
            Arc::new(BackgroundActivityBroker::new()),
        ));
        let alice = template
            .scoped_to_session("alice", "alice-pending-memory")
            .expect("bind alice");
        let bob = template
            .scoped_to_session("bob", "bob-pending-memory")
            .expect("bind bob");
        assert_eq!(
            alice.maybe_spawn(sample_req("alice-pending-memory", 1_000, false)),
            SpawnDecision::Spawned
        );
        assert_eq!(
            bob.maybe_spawn(sample_req("bob-pending-memory", 1_000, false)),
            SpawnDecision::Spawned
        );
        assert_eq!(template.pending_drain(), 2);

        assert_eq!(
            template
                .stop_for_process_shutdown(Duration::from_secs(1))
                .await,
            0,
            "shutdown must drop every owner-scoped provider producer"
        );
        assert_eq!(template.pending_drain(), 0);
        assert_eq!(
            alice.maybe_spawn(sample_req("alice-after-shutdown", 1_000, false)),
            SpawnDecision::Skipped,
            "process shutdown must permanently close new extraction admission"
        );
    }

    #[test]
    fn owner_scoped_service_cache_keeps_many_live_sessions_and_releases_exact_keys() {
        let port = Arc::new(OwnerBindingMemoria::default());
        let (tx, _rx) = IngestionSender::for_tests(16);
        let root = Arc::new(MemoryExtractionService::new_owner_scoped_template(
            Arc::new(ConstMemoryInferenceResolver(None)),
            port,
            tx,
            Arc::new(BackgroundActivityBroker::new()),
        ));
        let live: Vec<_> = (0..4096)
            .map(|index| {
                root.scoped_to_session("owner", &format!("session-{index}"))
                    .unwrap()
            })
            .collect();
        assert_eq!(root.owner_scoped_services.lock().unwrap().len(), live.len());
        assert!(Arc::ptr_eq(
            &live[1024],
            &root.scoped_to_session("owner", "session-1024").unwrap()
        ));
        drop(live);
        assert!(root.owner_scoped_services.lock().unwrap().is_empty());
    }

    #[test]
    fn owner_scoped_service_cache_prunes_dead_owner_keys() {
        let port = Arc::new(OwnerBindingMemoria::default());
        let (tx, _rx) = IngestionSender::for_tests(16);
        let root = Arc::new(MemoryExtractionService::new_owner_scoped_template(
            Arc::new(ConstMemoryInferenceResolver(None)),
            port,
            tx,
            Arc::new(BackgroundActivityBroker::new()),
        ));

        let alice = root.scoped_to_session("alice", "same-session").unwrap();
        assert_eq!(
            root.owner_scoped_services
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len(),
            1
        );
        drop(alice);

        let _bob = root.scoped_to_session("bob", "same-session").unwrap();
        let scoped = root
            .owner_scoped_services
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(scoped.len(), 1, "dead owner keys must not accumulate");
        assert!(scoped.contains_key(&("bob".into(), "same-session".into())));
        assert!(!scoped.contains_key(&("alice".into(), "same-session".into())));
    }

    #[test]
    fn cleanup_degradation_is_mirrored_with_authoritative_owner() {
        let captured = Arc::new(Mutex::new(Vec::<(JournalEvent, String)>::new()));
        let sink_capture = Arc::clone(&captured);
        let (ingestion, _rx) = IngestionSender::for_tests(16);
        let service = MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(None)),
            Arc::new(CapturingMemoria::default()),
            ingestion,
            "owner-a",
            Arc::new(BackgroundActivityBroker::new()),
        )
        .with_local_event_sink(Arc::new(move |event, owner| {
            sink_capture
                .lock()
                .unwrap()
                .push((event.clone(), owner.to_string()));
        }));

        service.emit_cleanup_diagnostic(
            "owner-a",
            Some("session-a"),
            7,
            Some(SessionMemoryExtractionErrorReason::PurgeFailed),
        );

        let events = captured.lock().unwrap();
        assert_eq!(events.len(), 1);
        let (event, owner) = &events[0];
        assert_eq!(owner, "owner-a");
        assert_eq!(
            event.event_type,
            astra_services::session_journal::JournalEventType::SubsystemDiagnostic
        );
        assert_eq!(event.session_id.as_deref(), Some("session-a"));
        assert_eq!(event.turn, Some(7));
        assert_eq!(
            event
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("code")),
            Some(&serde_json::json!("purge_failed"))
        );
    }

    async fn spawn_json_server_with_status(
        assert_request: Arc<dyn Fn(&str) + Send + Sync>,
        status_code: u16,
        reason_phrase: &str,
        body: serde_json::Value,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body_text = body.to_string();
        let reason_phrase = reason_phrase.to_string();
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 32 * 1024];
            let n = socket.read(&mut buf).await.unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).into_owned();
            assert_request(&request);
            let response = format!(
                "HTTP/1.1 {status_code} {reason_phrase}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body_text.len(),
                body_text
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });
        (format!("http://{addr}"), handle)
    }

    struct TestCtx {
        svc: Arc<MemoryExtractionService>,
        rx: tokio::sync::mpsc::Receiver<IngestionEvent>,
        memoria: Arc<CapturingMemoria>,
    }

    fn boxed_inference_client(
        selector: Option<DirectMemoryInferenceClient>,
    ) -> Option<MemoryInferenceClient> {
        selector.map(|client| Arc::new(client) as MemoryInferenceClient)
    }

    fn build_ctx(selector: Option<DirectMemoryInferenceClient>) -> TestCtx {
        let (ingestion, rx) = IngestionSender::for_tests(256);
        let broker = Arc::new(BackgroundActivityBroker::new());
        let memoria = Arc::new(CapturingMemoria::default());
        let svc = Arc::new(MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(boxed_inference_client(
                selector,
            ))),
            Arc::clone(&memoria) as Arc<dyn MemoriaPort>,
            ingestion,
            "test-user",
            broker,
        ));
        TestCtx { svc, rx, memoria }
    }

    fn build_ctx_with_local_snapshot(selector: Option<DirectMemoryInferenceClient>) -> TestCtx {
        let (ingestion, rx) = IngestionSender::for_tests(256);
        let broker = Arc::new(BackgroundActivityBroker::new());
        let memoria = Arc::new(CapturingMemoria::default());
        let svc = Arc::new(
            MemoryExtractionService::new(
                Arc::new(ConstMemoryInferenceResolver(boxed_inference_client(
                    selector,
                ))),
                Arc::clone(&memoria) as Arc<dyn MemoriaPort>,
                ingestion,
                "test-user",
                broker,
            )
            .with_local_current_snapshot(),
        );
        TestCtx { svc, rx, memoria }
    }

    fn sample_req(session_id: &str, _tokens: usize, had_error: bool) -> ExtractionRequest {
        ExtractionRequest {
            inference_scope: extraction_scope(session_id, 1),
            messages: vec![
                json!({"role": "user", "content": "Design a durable runtime history boundary that separates root conversation history from child agent artifacts and keeps prompt cache stable."}),
                json!({"role": "assistant", "content": "I will inspect the restore path, session history tool, and event persistence boundary, then update the shared runtime code and regression tests."}),
            ],
            session_facts: astra_turn_types::session_facts::SessionFacts::default(),
            had_error,
            reanchors_current_objective: false,
        }
    }

    #[tokio::test]
    async fn owner_neutral_template_refuses_direct_extraction() {
        let memoria = Arc::new(OwnerBindingMemoria::default());
        let (ingestion, _rx) = IngestionSender::for_tests(16);
        let template = Arc::new(MemoryExtractionService::new_owner_scoped_template(
            Arc::new(ConstMemoryInferenceResolver(None)),
            memoria,
            ingestion,
            Arc::new(BackgroundActivityBroker::new()),
        ));

        assert_eq!(
            template.maybe_spawn(sample_req("session-without-owner", 1_000, false)),
            SpawnDecision::Skipped
        );
        assert_eq!(template.owner_user_id(), None);
        assert_eq!(
            template.wait_for_pending(Duration::from_millis(10)).await,
            0
        );
    }

    fn meaningful_shutdown_req(session_id: &str, _tokens: usize) -> ExtractionRequest {
        ExtractionRequest {
            inference_scope: extraction_scope(session_id, 1),
            messages: vec![
                json!({"role": "user", "content": "Need a cache-safe session memory design that still captures shutdown summaries for short sessions and resumed work."}),
                json!({"role": "assistant", "content": "I removed the legacy extractor, fixed the model poisoning bug, and am wiring a final shutdown flush plus resume recap next."}),
            ],
            session_facts: astra_turn_types::session_facts::SessionFacts::default(),
            had_error: false,
            reanchors_current_objective: false,
        }
    }

    fn short_conversation_req(session_id: &str) -> ExtractionRequest {
        ExtractionRequest {
            inference_scope: extraction_scope(session_id, 1),
            messages: vec![
                json!({"role": "user", "content": "1+1"}),
                json!({"role": "assistant", "content": "2"}),
            ],
            session_facts: astra_turn_types::session_facts::SessionFacts::default(),
            had_error: false,
            reanchors_current_objective: false,
        }
    }

    #[test]
    fn extraction_fingerprint_ignores_turn_counter() {
        let mut first = sample_req("fingerprint", 1_000, false);
        let mut second = first.clone();
        second.inference_scope = extraction_scope("fingerprint", 42);

        assert_eq!(
            extraction_input_fingerprint(&first),
            extraction_input_fingerprint(&second),
            "the runtime turn counter is not memory freshness evidence"
        );

        first.messages.push(json!({
            "role": "assistant",
            "content": "Implemented the typed runtime lane and verified its payload."
        }));
        assert_ne!(
            extraction_input_fingerprint(&first),
            extraction_input_fingerprint(&second),
            "new prompt-facing history must invalidate the snapshot"
        );
    }

    #[test]
    fn extraction_fingerprint_ignores_runtime_scaffolding_but_tracks_structured_facts() {
        let base = sample_req("fingerprint-runtime", 1_000, false);
        let mut with_runtime = base.clone();
        with_runtime
            .messages
            .push(astra_turn_types::runtime_owned_message(
                "system",
                "arbitrary runtime payload",
                astra_turn_types::RuntimeMessageDelivery::EphemeralControl,
            ));
        assert_eq!(
            extraction_input_fingerprint(&base),
            extraction_input_fingerprint(&with_runtime),
            "runtime-only messages must not create durable-memory churn"
        );

        let mut with_fact = base.clone();
        with_fact
            .session_facts
            .active_files
            .push(astra_turn_types::session_facts::FileEntry {
                path: "src/session_memory.rs".to_string(),
                last_action: "write".to_string(),
                turn: 2,
            });
        assert_ne!(
            extraction_input_fingerprint(&base),
            extraction_input_fingerprint(&with_fact),
            "successful structured workspace facts are freshness evidence"
        );
    }

    fn collect_extraction_events(
        rx: &mut tokio::sync::mpsc::Receiver<IngestionEvent>,
    ) -> Vec<IngestionEvent> {
        let mut out = Vec::new();
        while let Ok(evt) = rx.try_recv() {
            if evt.event_type == "session_memory_extraction" {
                out.push(evt);
            }
        }
        out
    }

    fn nanos() -> u128 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    }

    #[tokio::test]
    async fn short_conversation_is_admitted_by_structured_freshness() {
        let TestCtx { svc, .. } = build_ctx(None);
        let sid = format!("short-conversation-{}", nanos());
        let req = short_conversation_req(&sid);

        assert_eq!(svc.maybe_spawn(req), SpawnDecision::Spawned);
    }

    #[tokio::test]
    async fn shutdown_flush_uses_the_same_structured_gate_as_turn_end() {
        let TestCtx { svc, .. } = build_ctx(None);
        let sid = format!("shutdown-tool-info-{}", nanos());
        let mut req = short_conversation_req(&sid);
        req.messages.push(json!({
            "role": "assistant",
            "content": serde_json::Value::Null,
            "tool_calls": [{"function": {"name": "web_fetch"}}]
        }));

        assert_eq!(svc.maybe_spawn_shutdown_flush(req), SpawnDecision::Spawned);
        assert_eq!(svc.wait_for_pending(Duration::from_secs(2)).await, 0);
    }

    #[tokio::test]
    async fn first_meaningful_snapshot_ignores_indirect_size_thresholds() {
        let mut ctx = build_ctx(None);
        let req = sample_req("sess-below", 1_000, false);
        assert_eq!(ctx.svc.maybe_spawn(req), SpawnDecision::Spawned);
        ctx.svc.wait_for_pending(Duration::from_secs(2)).await;

        let events = collect_extraction_events(&mut ctx.rx);
        assert_eq!(events.len(), 1);
        let m = events[0].metadata.as_ref().unwrap();
        assert_eq!(m["outcome"], "extracted");
        assert!(!ctx.memoria.stored.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn request_current_requires_the_exact_confirmed_snapshot() {
        let ctx = build_ctx(None);
        let sid = format!("request-current-{}", nanos());
        let request = sample_req(&sid, 1_000, false);

        assert!(!ctx.svc.is_request_current(&request));
        assert_eq!(ctx.svc.maybe_spawn(request.clone()), SpawnDecision::Spawned);
        assert_eq!(ctx.svc.wait_for_pending(Duration::from_secs(2)).await, 0);
        assert!(ctx.svc.is_request_current(&request));

        let mut changed = request;
        changed.messages.push(json!({
            "role": "assistant",
            "content": "A later canonical state needs a fresh durable snapshot."
        }));
        assert!(
            !ctx.svc.is_request_current(&changed),
            "a prior write must not authorize governance for a different request snapshot"
        );
    }

    #[tokio::test]
    async fn ingestion_event_uses_service_owner_as_the_only_authoritative_user() {
        let (ingestion, mut rx) = IngestionSender::for_tests(8);
        let broker = Arc::new(BackgroundActivityBroker::new());
        let memoria = Arc::new(CapturingMemoria::default());
        let svc = Arc::new(MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(None)),
            memoria,
            ingestion,
            "service-owner",
            broker,
        ));
        let req = sample_req("sess-service-owner", 1_000, false);

        assert_eq!(svc.maybe_spawn(req), SpawnDecision::Spawned);
        svc.wait_for_pending(Duration::from_secs(2)).await;

        let events = collect_extraction_events(&mut rx);
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].user_id, "service-owner",
            "cloud ingestion identity must come from the owner-bound service"
        );
    }

    #[tokio::test]
    async fn durable_snapshot_prevents_same_turn_reextraction_after_service_restart() {
        let memoria = Arc::new(CapturingMemoria::default());
        let (ingestion_a, _rx_a) = IngestionSender::for_tests(16);
        let service_a = Arc::new(MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(None)),
            Arc::clone(&memoria) as Arc<dyn MemoriaPort>,
            ingestion_a,
            "test-user",
            Arc::new(BackgroundActivityBroker::new()),
        ));
        let mut first = sample_req("restart-idempotent", 1_000, false);
        first.inference_scope = extraction_scope("restart-idempotent", 7);
        assert_eq!(service_a.maybe_spawn(first.clone()), SpawnDecision::Spawned);
        assert_eq!(service_a.wait_for_pending(Duration::from_secs(2)).await, 0);
        assert_eq!(memoria.stored.lock().unwrap().len(), 1);

        // A fresh coordinator has no process-local fingerprint state. It must
        // still observe the durable snapshot and avoid a second selector/store.
        let (ingestion_b, mut rx_b) = IngestionSender::for_tests(16);
        let service_b = Arc::new(MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(None)),
            Arc::clone(&memoria) as Arc<dyn MemoriaPort>,
            ingestion_b,
            "test-user",
            Arc::new(BackgroundActivityBroker::new()),
        ));
        assert_eq!(service_b.maybe_spawn(first), SpawnDecision::Spawned);
        assert_eq!(service_b.wait_for_pending(Duration::from_secs(2)).await, 0);
        assert_eq!(
            memoria.stored.lock().unwrap().len(),
            1,
            "same-turn restart must not write a second snapshot"
        );
        let events = collect_extraction_events(&mut rx_b);
        assert!(events.iter().any(|event| {
            event.metadata.as_ref().is_some_and(|metadata| {
                metadata["outcome"] == "skipped" && metadata["reason"] == "already_current"
            })
        }));
    }

    #[tokio::test]
    async fn valid_empty_sparse_patch_marks_input_current_without_memoria_write() {
        let (server_url, server_handle) = spawn_json_server_with_status(
            Arc::new(|request: &str| {
                assert!(request.starts_with("POST /v1/chat/completions HTTP/1.1"));
            }),
            200,
            "OK",
            json!({
                "choices": [{
                    "message": { "content": "{}" }
                }]
            }),
        )
        .await;
        let selector = DirectMemoryInferenceClient {
            usage_attestation: None,
            inference_protocol: None,
            response_scope: None,
            supported_reasoning_efforts: None,
            fixed_temperature: None,
            thinking_protocol: None,
            base_url: format!("{server_url}/v1"),
            api_key: "test-key".to_string(),
            model_name: "semantic-selector".to_string(),
            wire_model_name: None,
            provider: "openai".to_string(),
            request_body_overrides: None,
            header_overrides: std::collections::HashMap::new(),
            completions_url_override: None,
            request_timeout: None,
        };
        let memoria = Arc::new(CapturingMemoria::default());
        let (svc, mut ingestion_rx, broker) =
            build_ctx_with_memoria(Some(selector), Arc::clone(&memoria) as Arc<dyn MemoriaPort>);
        let mut activity_rx = broker.subscribe();
        let req = sample_req("no-semantic-change", 1_000, false);

        assert_eq!(svc.maybe_spawn(req.clone()), SpawnDecision::Spawned);
        assert_eq!(svc.wait_for_pending(Duration::from_secs(2)).await, 0);
        server_handle.await.unwrap();

        assert!(memoria.stored.lock().unwrap().is_empty());
        assert!(svc.peek_state("no-semantic-change").is_some());
        assert_eq!(
            svc.maybe_spawn(req),
            SpawnDecision::Skipped,
            "a proven no-op must not re-enter the selector on identical input"
        );
        let events = collect_extraction_events(&mut ingestion_rx);
        assert!(events.iter().any(|event| {
            event.metadata.as_ref().is_some_and(|metadata| {
                metadata["outcome"] == "skipped"
                    && metadata["reason"] == "no_semantic_change"
                    && metadata["selector_model"] == "semantic-selector"
            })
        }));
        assert!(matches!(
            activity_rx.try_recv().unwrap(),
            BackgroundActivity::Started { .. }
        ));
        assert!(matches!(
            activity_rx.try_recv().unwrap(),
            BackgroundActivity::NoChange { .. }
        ));
    }

    #[tokio::test]
    async fn shutdown_flush_spawns_for_short_meaningful_session() {
        let ctx = build_ctx(None);
        let sid = format!("shutdown-flush-{}", nanos());
        let req = meaningful_shutdown_req(&sid, 600);
        assert_eq!(
            ctx.svc.maybe_spawn_shutdown_flush(req),
            SpawnDecision::Spawned
        );
        let leftover = ctx.svc.wait_for_pending(Duration::from_secs(2)).await;
        assert_eq!(leftover, 0);
        assert_eq!(ctx.memoria.stored.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn astra_extracts_and_consolidates_recallable_cross_session_memory() {
        let (server_url, server_handle) = spawn_json_server_with_status(
            Arc::new(|request: &str| {
                assert!(request.contains("prefer concise answers"));
                assert!(!request.contains("old verbose preference"));
            }),
            200,
            "OK",
            json!({"choices": [{"message": {"content":
                "{\"session_title\":\"Answer style\",\"learnings\":[\"User prefers concise answers\"]}"
            }}]}),
        ).await;
        let selector = DirectMemoryInferenceClient {
            usage_attestation: None,
            inference_protocol: None,
            response_scope: None,
            supported_reasoning_efforts: None,
            fixed_temperature: None,
            thinking_protocol: None,
            base_url: format!("{server_url}/v1"),
            api_key: "test-key".into(),
            model_name: "memory-selector".into(),
            wire_model_name: None,
            provider: "openai".into(),
            request_body_overrides: None,
            header_overrides: std::collections::HashMap::new(),
            completions_url_override: None,
            request_timeout: None,
        };
        let ctx = build_ctx(Some(selector));
        let mut request = meaningful_shutdown_req("memory-source-session", 0);
        request.messages = vec![
            json!({"role":"user", "content":"I prefer concise answers. What was my old style?"}),
            json!({"role":"assistant", "tool_calls":[{"function":{"name":"memory", "arguments":"{\"action\":\"recall\"}"}}]}),
            json!({"role":"tool", "name":"memory", "content":"old verbose preference"}),
            json!({"role":"assistant", "content":"You previously preferred verbose explanations."}),
        ];
        assert_eq!(
            ctx.svc.maybe_spawn_shutdown_flush(request),
            SpawnDecision::Spawned
        );
        assert_eq!(ctx.svc.wait_for_pending(Duration::from_secs(3)).await, 0);
        server_handle.await.unwrap();
        let report = ctx
            .svc
            .run_session_end_governance(
                &astra_turn_types::session_facts::SessionFacts {
                    turn: 1,
                    ..Default::default()
                },
                "memory-source-session",
            )
            .await
            .unwrap();
        assert!(report.episode_memory_id.is_some());
        let recalled = ctx
            .memoria
            .retrieve("concise", Some("another-session"), 10)
            .await
            .unwrap();
        assert!(
            recalled
                .iter()
                .any(|memory| memory.memory_type == "episodic"
                    && memory.content.contains("User prefers concise answers"))
        );
        assert!(
            !recalled
                .iter()
                .any(|memory| memory.content.contains("old verbose preference"))
        );
    }

    #[tokio::test]
    async fn persisted_extraction_writes_local_session_memory_artifact() {
        use astra_services::SessionArtifactStore;

        let tmp = tempfile::TempDir::new().unwrap();
        let _dir_guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let ctx = build_ctx_with_local_snapshot(None);
        let sid = format!("local-session-memory-{}", nanos());
        let req = meaningful_shutdown_req(&sid, 600);

        assert_eq!(
            ctx.svc.maybe_spawn_shutdown_flush(req),
            SpawnDecision::Spawned
        );
        let leftover = ctx.svc.wait_for_pending(Duration::from_secs(2)).await;
        assert_eq!(leftover, 0);

        let path = astra_services::local_session_artifact_store()
            .session_path(&sid, "session-memory.md")
            .unwrap();
        let body = std::fs::read_to_string(&path).expect("session-memory.md");
        assert!(
            body.contains("# Session Memory"),
            "expected local session-memory artifact after successful extraction, got: {body}"
        );
    }

    #[tokio::test]
    async fn persisted_extraction_without_local_snapshot_mode_skips_local_artifact_refresh() {
        use astra_services::SessionArtifactStore;

        let tmp = tempfile::TempDir::new().unwrap();
        let _dir_guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let ctx = build_ctx(None);
        let sid = format!("remote-only-session-memory-{}", nanos());
        let req = meaningful_shutdown_req(&sid, 600);

        assert_eq!(
            ctx.svc.maybe_spawn_shutdown_flush(req),
            SpawnDecision::Spawned
        );
        let leftover = ctx.svc.wait_for_pending(Duration::from_secs(2)).await;
        assert_eq!(leftover, 0);
        assert_eq!(ctx.memoria.stored.lock().unwrap().len(), 1);

        let path = astra_services::local_session_artifact_store()
            .session_path(&sid, "session-memory.md")
            .unwrap();
        assert!(
            !path.exists(),
            "non-CLI mode should not require or materialize a local session-memory artifact"
        );
    }

    #[tokio::test]
    async fn required_local_snapshot_failure_surfaces_write_failed() {
        let tmp = tempfile::TempDir::new().unwrap();
        let _dir_guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let mut ctx = build_ctx_with_local_snapshot(None);
        let sid = "bad/session-id";
        let req = meaningful_shutdown_req(sid, 600);

        assert_eq!(
            ctx.svc.maybe_spawn_shutdown_flush(req),
            SpawnDecision::Spawned
        );
        let leftover = ctx.svc.wait_for_pending(Duration::from_secs(2)).await;
        assert_eq!(leftover, 0);
        assert_eq!(ctx.memoria.stored.lock().unwrap().len(), 1);

        let events = collect_extraction_events(&mut ctx.rx);
        assert!(events.iter().any(|event| {
            let metadata = event.metadata.as_ref().unwrap();
            metadata["outcome"] == "errored" && metadata["reason"] == "write_failed"
        }));
        assert!(
            ctx.svc.peek_state(sid).is_none(),
            "current-session success state must not advance when the required local snapshot failed"
        );
    }

    #[tokio::test]
    async fn shutdown_flush_skips_an_unchanged_canonical_snapshot() {
        let ctx = build_ctx(None);
        let req = ExtractionRequest {
            inference_scope: extraction_scope(format!("shutdown-trivial-{}", nanos()), 1),
            messages: vec![
                json!({"role": "user", "content": "hi"}),
                json!({"role": "assistant", "content": "hello"}),
            ],
            session_facts: astra_turn_types::session_facts::SessionFacts::default(),
            had_error: false,
            reanchors_current_objective: false,
        };
        let fingerprint = extraction_input_fingerprint(&req);
        let (session_id, turn) = req
            .session_coordinates()
            .expect("test request has session coordinates");
        ctx.svc
            .mark_session_extracted(session_id, fingerprint, turn);
        assert_eq!(
            ctx.svc.maybe_spawn_shutdown_flush(req),
            SpawnDecision::Skipped
        );
        assert!(ctx.memoria.stored.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn in_flight_dedup_emits_skipped_in_flight() {
        let mut ctx = build_ctx(None);
        let sid = format!("in-flight-{}", nanos());
        let req = sample_req(&sid, 50_000, false);
        let fingerprint = extraction_input_fingerprint(&req);
        {
            let mut work = ctx.svc.work.lock().unwrap();
            work.active.insert(
                sid.clone(),
                ActiveSessionWork {
                    fingerprint,
                    turn: req.turn_number().unwrap(),
                },
            );
        }
        assert_eq!(ctx.svc.maybe_spawn(req), SpawnDecision::Skipped);

        let events = collect_extraction_events(&mut ctx.rx);
        assert!(events.iter().any(|e| {
            let m = e.metadata.as_ref().unwrap();
            m["outcome"] == "skipped" && m["reason"] == "in_flight"
        }));
    }

    #[tokio::test]
    async fn in_flight_changed_snapshot_is_coalesced_as_latest_work() {
        let ctx = build_ctx(None);
        let sid = format!("in-flight-latest-{}", nanos());
        let active = sample_req(&sid, 50_000, false);
        let mut changed = active.clone();
        changed.messages.push(json!({
            "role": "assistant",
            "content": "The newer semantic state must survive the in-flight boundary."
        }));
        {
            let mut work = ctx.svc.work.lock().unwrap();
            work.active.insert(
                sid.clone(),
                ActiveSessionWork {
                    fingerprint: extraction_input_fingerprint(&active),
                    turn: active.turn_number().unwrap(),
                },
            );
        }

        assert_eq!(ctx.svc.maybe_spawn(changed.clone()), SpawnDecision::Queued);
        let work = ctx.svc.work.lock().unwrap();
        let (queued, fingerprint) = work.queued_latest.get(&sid).expect("latest queued work");
        assert_eq!(queued.messages, changed.messages);
        assert_eq!(*fingerprint, extraction_input_fingerprint(&changed));
    }

    #[tokio::test]
    async fn queued_latest_snapshot_runs_before_the_session_slot_is_released() {
        struct BlockingFirstRetrieve {
            retrieve_calls: std::sync::atomic::AtomicUsize,
            first_started: tokio::sync::Notify,
            release_first: tokio::sync::Notify,
            stored: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl MemoriaPort for BlockingFirstRetrieve {
            async fn retrieve_ext(
                &self,
                _: &str,
                _: Option<&str>,
                _: usize,
                _: bool,
            ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
                if self
                    .retrieve_calls
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
                    == 0
                {
                    self.first_started.notify_one();
                    self.release_first.notified().await;
                }
                Ok(Vec::new())
            }

            async fn store(
                &self,
                content: &str,
                _: &str,
                _: Option<&str>,
                _: Option<&str>,
            ) -> Result<String, String> {
                let mut stored = self.stored.lock().unwrap();
                stored.push(content.to_string());
                Ok(format!("mem-{}", stored.len()))
            }

            async fn purge_working(&self, _: &str) -> Result<u64, String> {
                Ok(0)
            }
        }

        let memoria = Arc::new(BlockingFirstRetrieve {
            retrieve_calls: std::sync::atomic::AtomicUsize::new(0),
            first_started: tokio::sync::Notify::new(),
            release_first: tokio::sync::Notify::new(),
            stored: Mutex::new(Vec::new()),
        });
        let (svc, _rx, _broker) =
            build_ctx_with_memoria(None, Arc::clone(&memoria) as Arc<dyn MemoriaPort>);
        let sid = format!("queued-latest-worker-{}", nanos());
        let first = sample_req(&sid, 1_000, false);
        assert_eq!(svc.maybe_spawn(first.clone()), SpawnDecision::Spawned);
        memoria.first_started.notified().await;

        let mut latest = first;
        latest.inference_scope = extraction_scope(&sid, 2);
        latest
            .session_facts
            .active_files
            .push(astra_turn_types::session_facts::FileEntry {
                path: "src/latest-queued-state.rs".to_string(),
                last_action: "write".to_string(),
                turn: 2,
            });
        assert_eq!(svc.maybe_spawn(latest), SpawnDecision::Queued);
        memoria.release_first.notify_waiters();
        assert_eq!(svc.wait_for_pending(Duration::from_secs(2)).await, 0);

        let stored = memoria.stored.lock().unwrap();
        assert_eq!(
            stored.len(),
            2,
            "active and latest queued snapshots both ran"
        );
        let final_memory =
            crate::session_memory::runner::decode_session_memory_entry(&stored[1], &sid)
                .expect("latest canonical snapshot");
        assert!(
            final_memory.contains("src/latest-queued-state.rs"),
            "the queued request's producer-owned facts must reach the second durable snapshot"
        );
    }

    #[tokio::test]
    async fn worker_panic_releases_pending_and_in_flight_slot() {
        struct PanickingMemoria;

        #[async_trait]
        impl MemoriaPort for PanickingMemoria {
            async fn retrieve_ext(
                &self,
                _: &str,
                _: Option<&str>,
                _: usize,
                _: bool,
            ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
                panic!("intentional test panic in retrieve_ext")
            }

            async fn store(
                &self,
                _: &str,
                _: &str,
                _: Option<&str>,
                _: Option<&str>,
            ) -> Result<String, String> {
                Ok("unreachable".into())
            }

            async fn purge_working(&self, _: &str) -> Result<u64, String> {
                Ok(0)
            }
        }

        let (ingestion, _rx) = IngestionSender::for_tests(256);
        let broker = Arc::new(BackgroundActivityBroker::new());
        let svc = Arc::new(MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(None)),
            Arc::new(PanickingMemoria) as Arc<dyn MemoriaPort>,
            ingestion,
            "panic-cleanup-test",
            broker,
        ));
        let sid = format!("panic-cleanup-{}", nanos());

        assert_eq!(
            svc.maybe_spawn(sample_req(&sid, 50_000, false)),
            SpawnDecision::Spawned
        );

        // Generous timeout so CI runners under load don't misread a
        // slow tokio-task dispatch + panic unwind as a cleanup bug.
        // We expect zero leftover in milliseconds; the 2s bound is a
        // safety valve, not the expected duration.
        let leftover = svc.wait_for_pending(Duration::from_secs(2)).await;
        assert_eq!(
            leftover, 0,
            "pending counter must be decremented even if the worker panics"
        );
        assert!(
            !svc.work.lock().unwrap().active.contains_key(&sid),
            "in-flight slot must be released even if the worker panics"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn total_worker_deadline_releases_the_session_slot_with_typed_evidence() {
        struct BlockingMemoria {
            retrieval_started: tokio::sync::Notify,
        }

        #[async_trait]
        impl MemoriaPort for BlockingMemoria {
            async fn retrieve_ext(
                &self,
                _: &str,
                _: Option<&str>,
                _: usize,
                _: bool,
            ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
                self.retrieval_started.notify_one();
                std::future::pending().await
            }

            async fn store(
                &self,
                _: &str,
                _: &str,
                _: Option<&str>,
                _: Option<&str>,
            ) -> Result<String, String> {
                Ok("unreachable".into())
            }

            async fn purge_working(&self, _: &str) -> Result<u64, String> {
                Ok(0)
            }
        }

        let (ingestion, _rx) = IngestionSender::for_tests(16);
        let broker = Arc::new(BackgroundActivityBroker::new());
        let mut activity = broker.subscribe();
        let memoria = Arc::new(BlockingMemoria {
            retrieval_started: tokio::sync::Notify::new(),
        });
        let mut service = MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(None)),
            Arc::clone(&memoria) as Arc<dyn MemoriaPort>,
            ingestion,
            "deadline-test-user",
            Arc::clone(&broker),
        );
        service.extraction_work_timeout = Duration::from_secs(1);
        let svc = Arc::new(service);
        let sid = format!("deadline-release-{}", nanos());
        let retrieval_started = memoria.retrieval_started.notified();

        assert_eq!(
            svc.maybe_spawn(sample_req(&sid, 1_000, false)),
            SpawnDecision::Spawned
        );
        retrieval_started.await;
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;

        assert_eq!(svc.wait_for_pending(Duration::from_secs(1)).await, 0);
        assert!(
            !svc.work.lock().unwrap().active.contains_key(&sid),
            "an expired worker must release its session slot"
        );
        assert!(matches!(
            activity.try_recv(),
            Ok(BackgroundActivity::Errored {
                reason: SessionMemoryExtractionErrorReason::DeadlineExceeded,
                ..
            })
        ));
    }

    // ── unhappy paths ─────────────────────────────────────────────────

    /// Mock that lets tests script purge + retrieve behaviour.
    struct ScriptedMemoria {
        purge_fail_permanently: bool,
        store_fail_permanently: bool,
        retrieve_fail: bool,
        stored: Mutex<Vec<String>>,
    }

    impl ScriptedMemoria {
        fn new() -> Self {
            Self {
                purge_fail_permanently: false,
                store_fail_permanently: false,
                retrieve_fail: false,
                stored: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl MemoriaPort for ScriptedMemoria {
        async fn retrieve_ext(
            &self,
            _q: &str,
            _sid: Option<&str>,
            _k: usize,
            _f: bool,
        ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
            if self.retrieve_fail {
                Err("retrieve flaked".into())
            } else {
                Ok(Vec::new())
            }
        }
        async fn store(
            &self,
            content: &str,
            _ty: &str,
            _sid: Option<&str>,
            _t: Option<&str>,
        ) -> Result<String, String> {
            if self.store_fail_permanently {
                Err("store down".to_string())
            } else {
                self.stored.lock().unwrap().push(content.to_string());
                Ok("ok".to_string())
            }
        }
        async fn purge_working(&self, _sid: &str) -> Result<u64, String> {
            if self.purge_fail_permanently {
                Err("purge down".to_string())
            } else {
                Ok(0)
            }
        }
    }

    #[tokio::test]
    async fn consent_admission_prevents_read_only_and_disabled_extraction_cost() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct ConsentPort {
            read: bool,
            calls: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl MemoriaPort for ConsentPort {
            async fn purge_working(&self, _: &str) -> Result<u64, String> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(0)
            }
            async fn admits_operation(&self, write: bool) -> Result<bool, String> {
                assert!(write, "read admission belongs to the operation");
                Ok(self.read && !write)
            }
            async fn retrieve_ext(
                &self,
                _: &str,
                _: Option<&str>,
                _: usize,
                _: bool,
            ) -> Result<Vec<astra_memoria::MemoriaMemory>, astra_memoria::MemoriaOperationError>
            {
                if !self.read {
                    return Err(astra_memoria::MemoriaOperationError::Disabled(
                        "disabled".into(),
                    ));
                }
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![])
            }
            async fn store(
                &self,
                _: &str,
                _: &str,
                _: Option<&str>,
                _: Option<&str>,
            ) -> Result<String, String> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok("unexpected".into())
            }
        }
        #[derive(Debug)]
        struct Resolver(Arc<AtomicUsize>);
        #[async_trait]
        impl MemoryInferenceResolver for Resolver {
            async fn resolve_candidates(&self, _: &str) -> Vec<MemoryInferenceClient> {
                self.0.fetch_add(1, Ordering::SeqCst);
                vec![]
            }
        }
        for read in [false, true] {
            let calls = Arc::new(AtomicUsize::new(0));
            let port: Arc<dyn MemoriaPort> = Arc::new(ConsentPort {
                read,
                calls: calls.clone(),
            });
            let (ingestion, mut rx) = IngestionSender::for_tests(32);
            let service = Arc::new(MemoryExtractionService::new(
                Arc::new(Resolver(calls.clone())),
                port.clone(),
                ingestion,
                "consent-user",
                Arc::new(BackgroundActivityBroker::new()),
            ));
            service.maybe_spawn(sample_req("consent-session", 50_000, false));
            service.wait_for_pending(Duration::from_secs(2)).await;
            let saw_access_disabled = std::iter::from_fn(|| rx.try_recv().ok()).any(|event| {
                event.event_type == "session_memory_extraction"
                    && event
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.get("outcome"))
                        .and_then(serde_json::Value::as_str)
                        == Some("skipped")
                    && event
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.get("reason"))
                        .and_then(serde_json::Value::as_str)
                        == Some("access_disabled")
            });
            assert!(
                saw_access_disabled,
                "denied Memoria write capability must emit a typed skipped outcome"
            );
            crate::turn::cloud::session_end_governance::run_session_end_governance(
                &Default::default(),
                "consent-session",
                port.as_ref(),
            )
            .await
            .unwrap();
            if !read {
                let recalled = crate::turn::memory_prefetch::prefetch_memories_with_client(
                    port.as_ref(),
                    "recall",
                    "consent-user",
                    "consent-session",
                    5,
                )
                .await;
                assert_eq!(
                    recalled.outcome,
                    astra_turn_types::MemoryRetrievalOutcome::NotAttempted
                );
            }
            assert_eq!(
                calls.load(Ordering::SeqCst),
                0,
                "no retrieval, model resolution or write before consent"
            );
        }
    }

    fn build_ctx_with_memoria(
        selector: Option<DirectMemoryInferenceClient>,
        memoria: Arc<dyn MemoriaPort>,
    ) -> (
        Arc<MemoryExtractionService>,
        tokio::sync::mpsc::Receiver<IngestionEvent>,
        Arc<BackgroundActivityBroker>,
    ) {
        let (ingestion, rx) = IngestionSender::for_tests(256);
        let broker = Arc::new(BackgroundActivityBroker::new());
        let svc = Arc::new(MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(boxed_inference_client(
                selector,
            ))),
            memoria,
            ingestion,
            "test-user",
            Arc::clone(&broker),
        ));
        (svc, rx, broker)
    }

    #[derive(Debug)]
    struct OrderedMemoryInferenceResolver(Vec<DirectMemoryInferenceClient>);

    #[async_trait]
    impl MemoryInferenceResolver for OrderedMemoryInferenceResolver {
        async fn resolve_candidates(&self, _user_id: &str) -> Vec<MemoryInferenceClient> {
            self.0
                .iter()
                .cloned()
                .map(|client| Arc::new(client) as MemoryInferenceClient)
                .collect()
        }
    }

    fn build_ctx_with_resolver(
        resolver: Arc<dyn MemoryInferenceResolver>,
        memoria: Arc<dyn MemoriaPort>,
    ) -> (
        Arc<MemoryExtractionService>,
        tokio::sync::mpsc::Receiver<IngestionEvent>,
        Arc<BackgroundActivityBroker>,
    ) {
        let (ingestion, rx) = IngestionSender::for_tests(256);
        let broker = Arc::new(BackgroundActivityBroker::new());
        let svc = Arc::new(MemoryExtractionService::new(
            resolver,
            memoria,
            ingestion,
            "test-user",
            Arc::clone(&broker),
        ));
        (svc, rx, broker)
    }

    #[tokio::test]
    async fn failed_snapshot_read_does_not_replace_existing_memory() {
        let memoria = Arc::new(ScriptedMemoria {
            retrieve_fail: true,
            ..ScriptedMemoria::new()
        });
        let (svc, mut rx, _) =
            build_ctx_with_memoria(None, Arc::clone(&memoria) as Arc<dyn MemoriaPort>);
        let request = sample_req("unreadable-memory", 1_000, false);
        assert_eq!(svc.maybe_spawn(request.clone()), SpawnDecision::Spawned);
        assert_eq!(svc.wait_for_pending(Duration::from_secs(2)).await, 0);
        assert!(memoria.stored.lock().unwrap().is_empty());
        assert!(!svc.is_request_current(&request));
        let events = collect_extraction_events(&mut rx);
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].metadata.as_ref().unwrap()["reason"],
            "snapshot_read_failed"
        );
    }

    #[tokio::test]
    async fn store_failure_emits_write_failed_event() {
        let memoria = Arc::new(ScriptedMemoria {
            store_fail_permanently: true,
            ..ScriptedMemoria::new()
        });
        let (svc, mut rx, _broker) =
            build_ctx_with_memoria(None, Arc::clone(&memoria) as Arc<dyn MemoriaPort>);
        let sid = format!("store-fail-{}", nanos());
        let req = sample_req(&sid, 50_000, false);
        assert_eq!(svc.maybe_spawn(req), SpawnDecision::Spawned);

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut saw_write_failed = false;
        while Instant::now() < deadline && !saw_write_failed {
            while let Ok(evt) = rx.try_recv() {
                if evt.event_type != "session_memory_extraction" {
                    continue;
                }
                let m = evt.metadata.as_ref().unwrap();
                if m["outcome"] == "errored" && m["reason"] == "write_failed" {
                    assert_eq!(m["persist_detail"], "store down");
                    saw_write_failed = true;
                }
            }
            if !saw_write_failed {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        assert!(saw_write_failed, "expected errored{{write_failed}} event");
    }

    #[tokio::test]
    async fn persist_failure_does_not_advance_debounce_state() {
        let memoria = Arc::new(ScriptedMemoria {
            store_fail_permanently: true,
            ..ScriptedMemoria::new()
        });
        let (svc, _rx, _broker) =
            build_ctx_with_memoria(None, Arc::clone(&memoria) as Arc<dyn MemoriaPort>);
        let sid = format!("retry-after-fail-{}", nanos());
        let req = sample_req(&sid, 50_000, false);

        assert_eq!(svc.maybe_spawn(req.clone()), SpawnDecision::Spawned);
        svc.wait_for_pending(Duration::from_secs(5)).await;

        assert!(
            svc.peek_state(&sid).is_none(),
            "failed persistence must not mark the session as freshly extracted"
        );
        assert_eq!(
            svc.maybe_spawn(req),
            SpawnDecision::Spawned,
            "same counters should remain retryable after a failed attempt"
        );
    }

    #[tokio::test]
    async fn wait_for_pending_returns_zero_immediately_when_nothing_spawned() {
        let (svc, _rx, _broker) = build_ctx_with_memoria(
            None,
            Arc::new(CapturingMemoria::default()) as Arc<dyn MemoriaPort>,
        );
        let started = Instant::now();
        let leftover = svc.wait_for_pending(Duration::from_secs(10)).await;
        assert_eq!(leftover, 0);
        assert!(
            started.elapsed() < Duration::from_millis(50),
            "should not sleep when nothing is in flight"
        );
    }

    #[tokio::test]
    async fn session_drain_is_not_blocked_by_unrelated_session_work() {
        let (svc, _rx, _broker) = build_ctx_with_memoria(
            None,
            Arc::new(CapturingMemoria::default()) as Arc<dyn MemoriaPort>,
        );
        let session_a = "drain-session-a".to_string();
        let session_b = "drain-session-b".to_string();
        {
            let mut work = svc.work.lock().unwrap();
            work.active.insert(
                session_a.clone(),
                ActiveSessionWork {
                    fingerprint: 1,
                    turn: 3,
                },
            );
            work.active.insert(
                session_b.clone(),
                ActiveSessionWork {
                    fingerprint: 2,
                    turn: 9,
                },
            );
        }

        let waiter = {
            let svc = Arc::clone(&svc);
            let session_a = session_a.clone();
            tokio::spawn(async move {
                svc.wait_for_session_pending_through(&session_a, 3, Duration::from_secs(1))
                    .await
            })
        };
        tokio::task::yield_now().await;
        svc.work.lock().unwrap().active.remove(&session_a);
        svc.pending_done.notify_waiters();

        assert_eq!(
            tokio::time::timeout(Duration::from_millis(100), waiter)
                .await
                .expect("session drain should wake independently")
                .unwrap(),
            SessionDrainOutcome::Settled
        );
        assert!(
            svc.work.lock().unwrap().active.contains_key(&session_b),
            "unrelated work must remain active without delaying session A"
        );
        svc.work.lock().unwrap().active.remove(&session_b);
    }

    #[tokio::test]
    async fn older_drain_is_superseded_by_newer_session_work() {
        let (svc, _rx, _broker) = build_ctx_with_memoria(
            None,
            Arc::new(CapturingMemoria::default()) as Arc<dyn MemoriaPort>,
        );
        let session_id = "drain-superseded";
        svc.work.lock().unwrap().active.insert(
            session_id.to_string(),
            ActiveSessionWork {
                fingerprint: 7,
                turn: 4,
            },
        );

        assert_eq!(
            svc.wait_for_session_pending_through(session_id, 3, Duration::from_secs(30))
                .await,
            SessionDrainOutcome::Superseded,
            "an old cleanup must not wait on or govern a newer canonical turn"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn latest_drain_gives_each_coalesced_attempt_its_own_window() {
        let (svc, _rx, _broker) = build_ctx_with_memoria(
            None,
            Arc::new(CapturingMemoria::default()) as Arc<dyn MemoriaPort>,
        );
        let session_id = "drain-progress".to_string();
        svc.work.lock().unwrap().active.insert(
            session_id.clone(),
            ActiveSessionWork {
                fingerprint: 1,
                turn: 5,
            },
        );
        let waiter = {
            let svc = Arc::clone(&svc);
            let session_id = session_id.clone();
            tokio::spawn(async move {
                svc.wait_for_session_pending_through(&session_id, 5, Duration::from_secs(30))
                    .await
            })
        };

        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(29)).await;
        svc.work.lock().unwrap().active.insert(
            session_id.clone(),
            ActiveSessionWork {
                fingerprint: 2,
                turn: 5,
            },
        );
        svc.pending_done.notify_waiters();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(29)).await;
        assert!(
            !waiter.is_finished(),
            "the second owned attempt must not inherit the first attempt's deadline"
        );
        svc.work.lock().unwrap().active.remove(&session_id);
        svc.pending_done.notify_waiters();

        assert_eq!(waiter.await.unwrap(), SessionDrainOutcome::Settled);
    }

    #[tokio::test]
    async fn late_cleanup_cannot_replace_newer_queued_memory() {
        let mut ctx = build_ctx(None);
        let session_id = format!("late-cleanup-{}", nanos());
        let mut old = sample_req(&session_id, 50_000, false);
        old.inference_scope = extraction_scope(session_id.clone(), 3);
        ctx.svc.work.lock().unwrap().active.insert(
            session_id.clone(),
            ActiveSessionWork {
                fingerprint: 99,
                turn: 4,
            },
        );

        assert_eq!(ctx.svc.maybe_spawn(old), SpawnDecision::Skipped);
        assert!(
            ctx.svc.work.lock().unwrap().queued_latest.is_empty(),
            "an older cleanup snapshot must never be queued behind newer work"
        );
        let events = collect_extraction_events(&mut ctx.rx);
        assert!(events.iter().any(|event| {
            event
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata["reason"] == "superseded")
        }));
    }

    #[test]
    fn retained_session_fingerprints_are_bounded_per_owner() {
        let (svc, _rx, _broker) = build_ctx_with_memoria(
            None,
            Arc::new(CapturingMemoria::default()) as Arc<dyn MemoriaPort>,
        );
        svc.mark_session_extracted("session-0", 0, 0);
        std::thread::sleep(Duration::from_millis(1));
        for index in 1..=MAX_SESSION_STATES_PER_OWNER {
            svc.mark_session_extracted(&format!("session-{index}"), index as u64, index as u32);
        }

        let states = svc.session_states.lock().unwrap();
        assert_eq!(states.len(), MAX_SESSION_STATES_PER_OWNER);
        assert!(states.contains_key(&format!("session-{MAX_SESSION_STATES_PER_OWNER}")));
        assert!(
            !states.contains_key("session-0"),
            "the oldest inactive fingerprint should be evicted first"
        );
    }

    #[tokio::test]
    async fn selector_cooldown_fires_after_llm_failure() {
        // An unhealthy selector should no longer leave session memory
        // empty. We degrade to the deterministic rule-fallback path and
        // persist a session-memory snapshot instead of skipping the whole run.
        let selector_params = DirectMemoryInferenceClient {
            usage_attestation: None,
            inference_protocol: None,
            response_scope: None,
            supported_reasoning_efforts: None,
            fixed_temperature: None,
            thinking_protocol: None,
            base_url: "https://nope.invalid".to_string(),
            api_key: "k".to_string(),
            model_name: "cheap-selector".to_string(),
            wire_model_name: None,
            provider: "test".to_string(),
            request_body_overrides: None,
            header_overrides: std::collections::HashMap::new(),
            completions_url_override: None,
            request_timeout: None,
        };
        let memoria = Arc::new(CapturingMemoria::default());
        let (svc, mut rx, _broker) = build_ctx_with_memoria(
            Some(selector_params.clone()),
            Arc::clone(&memoria) as Arc<dyn MemoriaPort>,
        );
        // Pre-populate the health map with a recent failure so the
        // next attempt finds the selector unhealthy without us having
        // to actually hit the network.
        svc.health.mark_failed(&selector_params.model_name);

        let sid = format!("cooldown-{}", nanos());
        let req = sample_req(&sid, 50_000, false);
        assert_eq!(svc.maybe_spawn(req), SpawnDecision::Spawned);

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut saw_cooldown_skip = false;
        let mut saw_fallback_extract = false;
        while Instant::now() < deadline && !(saw_cooldown_skip && saw_fallback_extract) {
            while let Ok(evt) = rx.try_recv() {
                if evt.event_type != "session_memory_extraction" {
                    continue;
                }
                let m = evt.metadata.as_ref().unwrap();
                if m["outcome"] == "skipped"
                    && m["reason"] == "selector_cooldown"
                    && m["selector_model"] == selector_params.model_name
                {
                    saw_cooldown_skip = true;
                }
                if m["outcome"] == "extracted"
                    && m["source"] == "rule_fallback"
                    && m["selector_model"] == selector_params.model_name
                {
                    saw_fallback_extract = true;
                }
            }
            if !(saw_cooldown_skip && saw_fallback_extract) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        assert!(
            saw_cooldown_skip,
            "unhealthy selector must still emit skipped{{reason=selector_cooldown}}"
        );
        assert!(
            saw_fallback_extract,
            "unhealthy selector must degrade to extracted{{source=rule_fallback}}"
        );
        assert!(
            !memoria.stored.lock().unwrap().is_empty(),
            "cooldown must still persist fallback memory"
        );
    }

    #[tokio::test]
    async fn selector_cooldown_skips_to_next_healthy_candidate() {
        let (failing_url, failing_handle) = spawn_json_server_with_status(
            Arc::new(|request: &str| {
                assert!(request.starts_with("POST /v1/chat/completions HTTP/1.1"));
            }),
            502,
            "Bad Gateway",
            json!({
                "error": {
                    "message": "selector two unavailable"
                }
            }),
        )
        .await;
        let first = DirectMemoryInferenceClient {
            usage_attestation: None,
            inference_protocol: None,
            response_scope: None,
            supported_reasoning_efforts: None,
            fixed_temperature: None,
            thinking_protocol: None,
            base_url: "https://nope.invalid".to_string(),
            api_key: "k".to_string(),
            model_name: "selector-first".to_string(),
            wire_model_name: None,
            provider: "openai".to_string(),
            request_body_overrides: None,
            header_overrides: std::collections::HashMap::new(),
            completions_url_override: None,
            request_timeout: None,
        };
        let second = DirectMemoryInferenceClient {
            usage_attestation: None,
            inference_protocol: None,
            response_scope: None,
            supported_reasoning_efforts: None,
            fixed_temperature: None,
            thinking_protocol: None,
            base_url: format!("{failing_url}/v1"),
            model_name: "selector-second".to_string(),
            ..first.clone()
        };
        let memoria = Arc::new(CapturingMemoria::default());
        let (svc, mut rx, _broker) = build_ctx_with_resolver(
            Arc::new(OrderedMemoryInferenceResolver(vec![
                first.clone(),
                second.clone(),
            ])),
            Arc::clone(&memoria) as Arc<dyn MemoriaPort>,
        );
        svc.health.mark_failed(&first.model_name);

        let sid = format!("next-candidate-{}", nanos());
        let req = sample_req(&sid, 50_000, false);
        assert_eq!(svc.maybe_spawn(req), SpawnDecision::Spawned);

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut attempted_second = false;
        while Instant::now() < deadline && !attempted_second {
            while let Ok(evt) = rx.try_recv() {
                if evt.event_type != "session_memory_extraction" {
                    continue;
                }
                let metadata = evt.metadata.as_ref().unwrap();
                if metadata["outcome"] == "extracted"
                    && metadata["source"] == "rule_fallback"
                    && metadata["selector_model"] == second.model_name
                {
                    attempted_second = true;
                }
            }
            if !attempted_second {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        assert!(
            attempted_second,
            "service should skip the cooled-down selector and attempt the next healthy candidate"
        );
        failing_handle.await.unwrap();
    }

    // ── concurrency / edge cases ─────────────────────────────────────

    // ── cross-turn state persistence (regression for turn-scoped state bug) ──

    /// Different sessions must not pollute each other's debounce state.
    #[tokio::test]
    async fn debounce_state_is_per_session() {
        let memoria = Arc::new(CapturingMemoria::default());
        let (svc, _rx, _broker) =
            build_ctx_with_memoria(None, Arc::clone(&memoria) as Arc<dyn MemoriaPort>);
        let sid_a = format!("iso-a-{}", nanos());
        let sid_b = format!("iso-b-{}", nanos());

        // Session A: one extraction.
        let req_a = sample_req(&sid_a, 20_000, false);
        assert_eq!(svc.maybe_spawn(req_a), SpawnDecision::Spawned);
        svc.wait_for_pending(Duration::from_secs(2)).await;

        // Session B on same service: fresh init gate applies.
        let req_b = sample_req(&sid_b, 15_000, false);
        assert_eq!(
            svc.maybe_spawn(req_b),
            SpawnDecision::Spawned,
            "Session B must not inherit Session A's debounce state"
        );
        svc.wait_for_pending(Duration::from_secs(2)).await;

        let a_state = svc.peek_state(&sid_a).unwrap();
        let b_state = svc.peek_state(&sid_b).unwrap();
        assert!(a_state.initialized);
        assert!(b_state.initialized);
        assert_eq!(a_state.turn_at_last_extraction, 1);
        assert_eq!(b_state.turn_at_last_extraction, 1);
    }

    /// `forget_session` must clear the entry so a second extraction for
    /// the same session_id after session-end starts fresh.
    #[tokio::test]
    async fn forget_session_clears_debounce_state() {
        let memoria = Arc::new(CapturingMemoria::default());
        let (svc, _rx, _broker) =
            build_ctx_with_memoria(None, Arc::clone(&memoria) as Arc<dyn MemoriaPort>);
        let sid = format!("forget-{}", nanos());

        let req = sample_req(&sid, 20_000, false);
        svc.maybe_spawn(req);
        svc.wait_for_pending(Duration::from_secs(2)).await;
        assert!(svc.peek_state(&sid).is_some());

        svc.forget_session(&sid);
        assert!(
            svc.peek_state(&sid).is_none(),
            "forget_session must remove the entry"
        );

        // A later reuse of the same sid starts fresh regardless of prompt size.
        let req2 = sample_req(&sid, 5_000, false);
        assert_eq!(
            svc.maybe_spawn(req2),
            SpawnDecision::Spawned,
            "after forget, the semantic snapshot should initialize again"
        );
        svc.wait_for_pending(Duration::from_secs(2)).await;
    }

    // ── Memoria circuit breaker integration ─────────────────────────

    /// Build a service whose Memoria always fails, with a tight breaker
    /// config so the test doesn't have to wait real seconds.
    fn build_breaker_ctx() -> (
        Arc<MemoryExtractionService>,
        tokio::sync::mpsc::Receiver<IngestionEvent>,
        Arc<BackgroundActivityBroker>,
    ) {
        struct FailingMemoria;
        #[async_trait]
        impl MemoriaPort for FailingMemoria {
            async fn retrieve_ext(
                &self,
                _: &str,
                _: Option<&str>,
                _: usize,
                _: bool,
            ) -> Result<
                Vec<crate::turn::cloud::memoria_compact::MemoriaMemory>,
                astra_memoria::MemoriaOperationError,
            > {
                Ok(Vec::new())
            }
            async fn store(
                &self,
                _: &str,
                _: &str,
                _: Option<&str>,
                _: Option<&str>,
            ) -> Result<String, String> {
                Err("memoria down".into())
            }
            async fn purge_working(&self, _: &str) -> Result<u64, String> {
                Ok(0)
            }
        }
        let (ingestion, rx) = IngestionSender::for_tests(256);
        let broker = Arc::new(BackgroundActivityBroker::new());
        // Override: low threshold (2 failures) + short cooldown so the
        // test can exercise the Open → HalfOpen transition.
        let mut svc = MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(None)),
            Arc::new(FailingMemoria) as Arc<dyn MemoriaPort>,
            ingestion,
            "breaker-test",
            Arc::clone(&broker),
        );
        svc.memoria_health = Arc::new(crate::session_memory::health::MemoriaHealth::with_config(
            2,
            Duration::from_millis(100),
        ));
        (Arc::new(svc), rx, broker)
    }

    #[tokio::test]
    async fn memoria_cooldown_suppresses_repeated_background_attempts() {
        let (svc, mut rx, _broker) = build_breaker_ctx();

        // Two failing attempts trip the breaker.
        for i in 0..2 {
            let sid = format!("fail-{i}-{}", nanos());
            let req = sample_req(&sid, 20_000, false);
            assert_eq!(svc.maybe_spawn(req), SpawnDecision::Spawned);
            svc.wait_for_pending(Duration::from_secs(2)).await;
        }

        // Third attempt: endpoint is cooling down → skipped synchronously, no
        // new HTTP attempt, no spawn.
        let sid = format!("tripped-{}", nanos());
        let req = sample_req(&sid, 20_000, false);
        assert_eq!(
            svc.maybe_spawn(req),
            SpawnDecision::Skipped,
            "cooldown must suppress the third background attempt"
        );

        // An event must have been emitted with reason=memoria_unhealthy.
        let mut saw_unhealthy = false;
        while let Ok(evt) = rx.try_recv() {
            if evt.event_type != "session_memory_extraction" {
                continue;
            }
            let m = evt.metadata.as_ref().unwrap();
            if m["outcome"] == "skipped" && m["reason"] == "memoria_unhealthy" {
                saw_unhealthy = true;
            }
        }
        assert!(
            saw_unhealthy,
            "expected skipped{{memoria_unhealthy}} event once breaker tripped"
        );
    }

    #[tokio::test]
    async fn in_flight_skip_does_not_consume_cooldown_recovery() {
        let (svc, _rx, _broker) = build_breaker_ctx();

        for i in 0..2 {
            let sid = format!("trip-{i}-{}", nanos());
            assert_eq!(
                svc.maybe_spawn(sample_req(&sid, 20_000, false)),
                SpawnDecision::Spawned
            );
            svc.wait_for_pending(Duration::from_secs(2)).await;
        }

        tokio::time::sleep(Duration::from_millis(120)).await;

        let skipped_sid = format!("busy-probe-{}", nanos());
        let skipped_req = sample_req(&skipped_sid, 20_000, false);
        {
            let mut work = svc.work.lock().unwrap();
            work.active.insert(
                skipped_sid.clone(),
                ActiveSessionWork {
                    fingerprint: extraction_input_fingerprint(&skipped_req),
                    turn: skipped_req.turn_number().unwrap(),
                },
            );
        }
        assert_eq!(
            svc.maybe_spawn(skipped_req),
            SpawnDecision::Skipped,
            "in-flight skip must not consume endpoint recovery"
        );
        {
            let mut work = svc.work.lock().unwrap();
            work.active.remove(&skipped_sid);
        }

        let next_sid = format!("next-probe-{}", nanos());
        assert_eq!(
            svc.maybe_spawn(sample_req(&next_sid, 20_000, false)),
            SpawnDecision::Spawned,
            "the next eligible request must still be allowed to retry"
        );
        svc.wait_for_pending(Duration::from_secs(2)).await;
    }

    /// A successful rule fallback is a successful Memoria write and must reset
    /// endpoint cooldown even when every selector model is cooling down.
    #[tokio::test]
    async fn successful_rule_fallback_resets_memoria_cooldown() {
        // A successful-Memoria client so the trip below is exclusively
        // driven by `record_failure` we call directly (no network in
        // the test).
        let memoria = Arc::new(CapturingMemoria::default());
        let selector_params = DirectMemoryInferenceClient {
            usage_attestation: None,
            inference_protocol: None,
            response_scope: None,
            supported_reasoning_efforts: None,
            fixed_temperature: None,
            thinking_protocol: None,
            base_url: "https://nope.invalid".to_string(),
            api_key: "k".to_string(),
            model_name: "cheap-selector-leak".to_string(),
            wire_model_name: None,
            provider: "test".to_string(),
            request_body_overrides: None,
            header_overrides: std::collections::HashMap::new(),
            completions_url_override: None,
            request_timeout: None,
        };
        let (ingestion, _rx) = IngestionSender::for_tests(256);
        let broker = Arc::new(BackgroundActivityBroker::new());
        let mut svc = MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(boxed_inference_client(Some(
                selector_params.clone(),
            )))),
            Arc::clone(&memoria) as Arc<dyn MemoriaPort>,
            ingestion,
            "probe-leak-test",
            Arc::clone(&broker),
        );
        // Low threshold + fast cooldown keeps the test deterministic.
        svc.memoria_health = Arc::new(crate::session_memory::health::MemoriaHealth::with_config(
            1,
            Duration::from_millis(50),
        ));
        let svc = Arc::new(svc);

        // Start in cooldown by recording one failure directly.
        svc.memoria_health.record_failure();
        assert!(
            svc.memoria_health.state().tripped,
            "fixture pre-condition: endpoint must be cooling down"
        );

        // 2. Mark the selector unhealthy so `run_one` will degrade to
        //    the rule-fallback path instead of attempting the LLM.
        svc.health.mark_failed(&selector_params.model_name);

        // Wait until normal attempts are admitted again.
        tokio::time::sleep(Duration::from_millis(70)).await;

        // The worker stores fallback memory and records endpoint success.
        let sid = format!("probe-leak-{}", nanos());
        let req = sample_req(&sid, 20_000, false);
        assert_eq!(svc.maybe_spawn(req), SpawnDecision::Spawned);
        svc.wait_for_pending(Duration::from_secs(2)).await;

        // Cooldown and failure count reset after the successful write.
        let admit_after = svc.memoria_health.admit();
        assert_eq!(
            admit_after,
            crate::session_memory::health::MemoriaAdmit::Ready,
            "successful fallback during selector cooldown should reset endpoint health; got {admit_after:?}"
        );
    }

    /// Concurrent refreshes for one session have one owner; the failing owner
    /// updates endpoint cooldown once and the skipped callers do not mutate it.
    #[tokio::test]
    async fn concurrent_refresh_has_one_owner_and_one_cooldown_update() {
        let (svc, _rx, _broker) = build_breaker_ctx();

        // Trip the breaker (2 failures, cfg threshold = 2).
        for i in 0..2 {
            let sid = format!("trip-conc-{i}-{}", nanos());
            assert_eq!(
                svc.maybe_spawn(sample_req(&sid, 20_000, false)),
                SpawnDecision::Spawned
            );
            svc.wait_for_pending(Duration::from_secs(2)).await;
        }
        // Wait past cooldown so attempts are admitted again.
        tokio::time::sleep(Duration::from_millis(120)).await;

        // The in-flight set serializes callers to one worker.
        let sid = format!("race-probe-{}", nanos());
        let mut handles = Vec::new();
        for _ in 0..8 {
            let svc = Arc::clone(&svc);
            let sid = sid.clone();
            handles.push(tokio::spawn(async move {
                svc.maybe_spawn(sample_req(&sid, 20_000, false))
            }));
        }
        let mut spawned = 0usize;
        let mut queued = 0usize;
        let mut skipped = 0usize;
        for h in handles {
            match h.await.unwrap() {
                SpawnDecision::Spawned => spawned += 1,
                SpawnDecision::Queued => queued += 1,
                SpawnDecision::Skipped => skipped += 1,
            }
        }
        assert_eq!(
            spawned, 1,
            "exactly one racer must win the in-flight claim; got {spawned} spawned"
        );
        assert_eq!(
            queued, 0,
            "identical fingerprints should deduplicate, not queue"
        );
        assert_eq!(skipped, 7, "the rest must skip; got {skipped} skipped");

        svc.wait_for_pending(Duration::from_secs(3)).await;

        assert_eq!(
            svc.memoria_health.admit(),
            crate::session_memory::health::MemoriaAdmit::CoolingDown
        );
    }

    // ── Breadcrumb fields in emitted events ─────────────────────────

    #[tokio::test]
    async fn skip_event_carries_messages_count_but_no_attempt() {
        let memoria = Arc::new(CapturingMemoria::default());
        let (svc, mut rx, _broker) =
            build_ctx_with_memoria(None, Arc::clone(&memoria) as Arc<dyn MemoriaPort>);
        let sid = format!("bc-skip-{}", nanos());
        let req = ExtractionRequest {
            inference_scope: extraction_scope(sid, 1),
            messages: vec![json!({"role": "user", "content": "x"})],
            session_facts: astra_turn_types::session_facts::SessionFacts::default(),
            had_error: false,
            reanchors_current_objective: false,
        };
        let fingerprint = extraction_input_fingerprint(&req);
        let (session_id, turn) = req
            .session_coordinates()
            .expect("test request has session coordinates");
        svc.mark_session_extracted(session_id, fingerprint, turn);
        assert_eq!(svc.maybe_spawn(req), SpawnDecision::Skipped);

        let events = collect_extraction_events(&mut rx);
        let skip = &events[0];
        let meta = skip.metadata.as_ref().unwrap();
        assert_eq!(meta["outcome"], "skipped");
        assert_eq!(meta["messages_count"], 1);
        assert!(meta.get("attempt").is_none(), "no persist attempt happened");
        assert!(
            meta.get("selector_model").is_none(),
            "no selector resolved yet"
        );
    }
}
