//! Background extraction from canonical Context into owner-scoped Memoria.
//! The existing durable worker owns scheduling, retries and progress.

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

use crate::memory_hooks::MemoryInferenceClient;
use crate::turn::cloud::memoria_compact::MemoriaPort;

use super::activity::{BackgroundActivity, BackgroundActivityBroker};
use super::health::SelectorHealth;
use super::request::ExtractionRequest;
use super::runner::{ExtractionArtifacts, ExtractionTarget, run_extraction};

type LocalJournalEventSink = dyn Fn(&JournalEvent, &str) + Send + Sync + 'static;

enum BatchOutcome {
    Complete,
    Checkpoint(String),
    Failed,
}

/// Hard upper bound for one complete background extraction attempt. Memory is
/// useful continuity, but it is not allowed to monopolize a session after the
/// interactive turn has finished. Snapshot reads and durable persistence share
/// this bounded worker budget.
pub const EXTRACTION_WORK_TIMEOUT: Duration = Duration::from_secs(20);

/// Hard upper bound on one LLM call. Memory extraction is background
/// work; a hung selector must not leave a visible thirty-second post-turn
/// tail. An exhausted budget leaves extraction pending for a later retry.
pub const LLM_TIMEOUT: Duration = Duration::from_secs(12);

/// A failed or slow snapshot read must not authorize replacing existing memory.
pub const CURRENT_SNAPSHOT_READ_TIMEOUT: Duration = Duration::from_secs(3);

/// Keep enough of the end-to-end worker budget for a durable write after
/// selector inference.
pub const EXTRACTION_PERSIST_RESERVE: Duration = Duration::from_secs(7);

/// Output token budget for the sparse JSON update. The canonical narrative is
/// intentionally small; a larger budget would only invite history-log output.
pub const EXTRACTION_MAX_OUTPUT_TOKENS: usize = 2048;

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
#[cfg(test)]
#[derive(Debug)]
pub struct ConstMemoryInferenceResolver(pub Option<MemoryInferenceClient>);

#[cfg(test)]
#[async_trait]
impl MemoryInferenceResolver for ConstMemoryInferenceResolver {
    async fn resolve_candidates(&self, _user_id: &str) -> Vec<MemoryInferenceClient> {
        self.0.iter().cloned().collect()
    }
}

// ───────────────────────────────────────────────────────────────────────
// The service
// ───────────────────────────────────────────────────────────────────────

/// Shared extraction dependencies; durable work owns execution coordination.
#[derive(Clone)]
pub struct MemoryExtractionService {
    durable_store: Option<astra_services::session_memory_lifecycle::SessionMemoryLifecycleStore>,
    inference_resolver: Arc<dyn MemoryInferenceResolver>,
    memoria_client: Arc<dyn MemoriaPort>,
    ingestion: IngestionSender,
    user_id: Option<Arc<str>>,
    session_id: Option<Arc<str>>,
    health: Arc<SelectorHealth>,
    broker: Arc<BackgroundActivityBroker>,
    local_event_sink: Option<Arc<LocalJournalEventSink>>,
    extraction_work_timeout: Duration,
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
    #[cfg(test)]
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
            broker,
            local_event_sink: None,
            extraction_work_timeout: EXTRACTION_WORK_TIMEOUT,
        }
    }

    pub(crate) fn with_durable_store(mut self, pool: astra_core::SharedPool) -> Self {
        self.durable_store =
            Some(astra_services::session_memory_lifecycle::SessionMemoryLifecycleStore::new(pool));
        self
    }

    pub(crate) async fn run_durable_claim(
        self: Arc<Self>,
        mut claim: astra_services::session_memory_lifecycle::SessionMemoryWorkClaim,
        canonical_messages: Vec<Value>,
        initial_snapshot: Option<super::runner::SessionMemorySnapshot>,
    ) -> Result<(), String> {
        let store = self
            .durable_store
            .clone()
            .ok_or("durable extraction storage is unavailable")?;
        let request: ExtractionRequest = serde_json::from_value(
            claim
                .work
                .active_request
                .clone()
                .ok_or("missing claimed extraction input")?,
        )
        .map_err(|error| error.to_string())?;
        if !matches!(
            &request.inference_scope,
            astra_turn_types::InferenceInvocationScope::Session { .. }
        ) || request.session_id() != Some(claim.session_id.as_str())
        {
            return Err("memory extraction Session scope mismatch".into());
        }
        let start = request.canonical.next_batch as usize;
        let batches = super::runner::durable_extraction_batches(&canonical_messages, start);
        if batches.is_empty() {
            return Err("canonical memory batch is outside its source".into());
        }
        let turn = request.turn_number().ok_or("missing extraction turn")?;
        let total = start
            .checked_add(batches.len())
            .ok_or("memory batch overflow")?;
        for (offset, messages) in batches.into_iter().enumerate() {
            let index = start + offset;
            let batch = u32::try_from(index).map_err(|_| "memory batch overflow")?;
            let final_batch = index + 1 == total;
            let partial_snapshot = claim
                .work
                .active_request
                .as_ref()
                .and_then(|request| request.pointer("/canonical/partial_snapshot"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let scope = request
                .inference_scope
                .with_round(batch)
                .with_operation_id(format!("memory_extraction:{}", claim.token));
            let messages_count = messages.len() as u32;
            let port = super::durable::DurableMemoriaPort {
                inner: Arc::clone(&self.memoria_client),
                store: store.clone(),
                claim: claim.clone(),
            };
            let mut attempt = self.as_ref().clone();
            attempt.memoria_client = Arc::new(port.clone());
            let attempt = Arc::new(attempt);
            let started = Instant::now();
            let result = tokio::time::timeout(self.extraction_work_timeout, async {
                if let Some(prepared) = claim.work.prepared_working.as_ref() {
                    if !final_batch {
                        return Err("prepared memory write before final batch".to_string());
                    }
                    port.replay_prepared_working(prepared).await?;
                    Ok::<BatchOutcome, String>(BatchOutcome::Complete)
                } else {
                    Ok(Arc::clone(&attempt)
                        .run_one_attempt(
                            scope,
                            messages,
                            request.session_facts.clone(),
                            partial_snapshot.as_deref(),
                            partial_snapshot.is_none().then(|| initial_snapshot.clone()),
                            !final_batch,
                        )
                        .await)
                }
            })
            .await;
            let outcome = match result {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(error)) => {
                    tracing::warn!(session_id = %claim.session_id, %error, "durable extraction failed");
                    BatchOutcome::Failed
                }
                Err(_) => {
                    attempt.record_extraction_deadline_exceeded(
                        &claim.session_id,
                        turn,
                        messages_count,
                        started.elapsed().as_millis() as u64,
                    );
                    BatchOutcome::Failed
                }
            };
            let checkpoint = match outcome {
                BatchOutcome::Complete => None,
                BatchOutcome::Checkpoint(snapshot) if !final_batch => Some(snapshot),
                BatchOutcome::Checkpoint(_) => {
                    return Err("checkpoint from final memory batch".into());
                }
                BatchOutcome::Failed => return store.finish_extraction(&claim, false, turn).await,
            };
            if final_batch {
                return store.finish_extraction(&claim, true, turn).await;
            }
            claim.work = store
                .advance_extraction_batch(&claim, batch, checkpoint)
                .await?;
        }
        Err("canonical memory extraction has no remaining batch".into())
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

    /// Bind the shared service to the current authenticated Session.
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
        let mut service = self.as_ref().clone();
        service.memoria_client = self
            .memoria_client
            .bind_session(&scope.user_id, &scope.session_id)?;
        service.user_id = Some(Arc::from(scope.user_id));
        service.session_id = Some(Arc::from(scope.session_id));
        Ok(Arc::new(service))
    }

    async fn run_one_attempt(
        self: Arc<Self>,
        scope: astra_turn_types::InferenceInvocationScope,
        messages: Vec<Value>,
        session_facts: astra_turn_types::session_facts::SessionFacts,
        partial_snapshot: Option<&str>,
        initial_snapshot: Option<Option<super::runner::SessionMemorySnapshot>>,
        checkpoint_only: bool,
    ) -> BatchOutcome {
        // This lightweight admission task must not load snapshots, resolve a
        // model, spend tokens or schedule writes when consent forbids them.
        let Some((session_id, turn)) = scope.session_id().zip(scope.turn()) else {
            tracing::error!(
                scope_kind = scope.kind(),
                "refusing session-memory worker without session coordinates"
            );
            return BatchOutcome::Failed;
        };
        if self.session_id.as_deref() != Some(session_id) {
            tracing::error!("refusing memory extraction outside its bound Session");
            return BatchOutcome::Failed;
        }
        let session_id = session_id.to_string();
        let Some(user_id) = self.user_id.as_deref().map(str::to_string) else {
            tracing::error!(
                session_id = %session_id,
                "refusing session-memory worker execution without an authenticated owner"
            );
            return BatchOutcome::Failed;
        };
        let messages_count = messages.len() as u32;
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
                return BatchOutcome::Failed;
            }
            Err(error) => {
                tracing::warn!(%error, "memory extraction admission unavailable");
                return BatchOutcome::Failed;
            }
        }
        let started = Instant::now();
        // Merge the latest owner-scoped snapshot; a turn number alone cannot
        // prove an earlier extraction saw every part of the canonical head.
        let current_result = if let Some(partial) = partial_snapshot {
            match self.memoria_client.admits_operation(false).await {
                Ok(true) => super::runner::decode_session_memory_snapshot(partial, &session_id)
                    .map(Some)
                    .ok_or_else(|| "invalid memory extraction checkpoint".to_string()),
                Ok(false) => Err("memory read authority is unavailable".into()),
                Err(error) => Err(error),
            }
        } else if let Some(snapshot) = initial_snapshot {
            Ok(snapshot)
        } else {
            self.load_current_memory_with_freshness(&session_id, CURRENT_SNAPSHOT_READ_TIMEOUT)
                .await
        };
        let current = match current_result {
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
                return BatchOutcome::Failed;
            }
        };
        let current_memory = current
            .map(|snapshot| snapshot.to_markdown())
            .unwrap_or_default();
        let selector_candidates = self.inference_resolver.resolve_candidates(&user_id).await;
        let resolved_selector_model = selector_candidates
            .first()
            .map(|candidate| candidate.model_name().to_string());
        let effective_selectors: Vec<MemoryInferenceClient> = selector_candidates
            .into_iter()
            .filter(|candidate| {
                self.health
                    .is_healthy(&self.selector_health_key(candidate.model_name()))
            })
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
        if !checkpoint_only && !effective_selectors.is_empty() {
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
            &scope,
            &messages,
            turn as usize,
            &current_memory,
            &session_facts,
            &effective_selectors,
            selector_budget,
            EXTRACTION_MAX_OUTPUT_TOKENS,
            if checkpoint_only {
                ExtractionTarget::Checkpoint
            } else if partial_snapshot.is_some() {
                ExtractionTarget::PublishCheckpoint
            } else {
                ExtractionTarget::Publish
            },
        )
        .await;
        let duration_ms = started.elapsed().as_millis() as u64;

        match artifacts {
            ExtractionArtifacts::Checkpoint {
                snapshot,
                selector_model,
                failed_candidates,
            } => {
                self.record_selector_failures(&failed_candidates);
                self.health
                    .clear(&self.selector_health_key(&selector_model));
                BatchOutcome::Checkpoint(snapshot)
            }
            ExtractionArtifacts::NoChange {
                selector_model,
                failed_candidates,
            } => {
                self.record_selector_failures(&failed_candidates);
                self.health
                    .clear(&self.selector_health_key(&selector_model));
                if checkpoint_only {
                    return BatchOutcome::Complete;
                }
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
                BatchOutcome::Complete
            }
            ExtractionArtifacts::Persisted {
                bytes_written,
                store_attempt,
                selector_model,
                failed_candidates,
                cleanup_error_reason,
                ..
            } => {
                self.record_selector_failures(&failed_candidates);
                self.health
                    .clear(&self.selector_health_key(&selector_model));
                let source = SessionMemoryExtractionSource::Llm;
                self.broker.emit(BackgroundActivity::Finished {
                    session_id: session_id.clone(),
                    turn,
                    source,
                    duration_ms,
                });
                let bc = SessionMemoryExtractionBreadcrumbs {
                    messages_count: Some(messages_count),
                    selector_model: Some(selector_model.clone()),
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
                BatchOutcome::Complete
            }
            ExtractionArtifacts::InferenceFailed {
                error_reason,
                error_detail,
                selector_model,
                failed_candidates,
            } => {
                self.record_selector_failures(&failed_candidates);
                let breadcrumbs = SessionMemoryExtractionBreadcrumbs {
                    messages_count: Some(messages_count),
                    selector_model: selector_model.or(resolved_selector_model),
                    attempt: None,
                    llm_reason: Some(error_reason),
                    llm_detail: error_detail.clone(),
                    persist_detail: None,
                };
                self.emit_error_event(
                    &user_id,
                    Some(&session_id),
                    turn,
                    error_reason,
                    duration_ms,
                    &breadcrumbs,
                );
                self.broker.emit(BackgroundActivity::Errored {
                    session_id,
                    turn,
                    reason: error_reason,
                    detail: error_detail,
                    duration_ms,
                });
                BatchOutcome::Failed
            }
            ExtractionArtifacts::PersistFailed {
                error_reason,
                persist_error_detail,
                selector_model,
                failed_candidates,
            } => {
                self.record_selector_failures(&failed_candidates);
                let bc = SessionMemoryExtractionBreadcrumbs {
                    messages_count: Some(messages_count),
                    selector_model: selector_model.clone(),
                    // `attempt` is unavailable on PersistFailed since
                    // run_extraction doesn't surface partial-attempt
                    // counts when nothing landed; use None so the
                    // field is omitted rather than misleadingly 0.
                    attempt: None,
                    llm_reason: None,
                    llm_detail: None,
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
                    detail: persist_error_detail,
                    duration_ms,
                });
                BatchOutcome::Failed
            }
        }
    }
}

impl MemoryExtractionService {
    fn selector_health_key(&self, model_name: &str) -> String {
        let user = self.user_id.as_deref().unwrap_or_default();
        format!("{}:{user}{model_name}", user.len())
    }

    fn record_selector_failure(&self, model_name: &str, _detail: Option<&str>) {
        self.health
            .mark_failed(&self.selector_health_key(model_name));
    }

    fn record_selector_failures(&self, failures: &[super::runner::LlmCandidateFailure]) {
        for failure in failures {
            self.record_selector_failure(&failure.model_name, failure.detail.as_deref());
        }
    }

    async fn load_current_memory_with_freshness(
        &self,
        session_id: &str,
        deadline: Duration,
    ) -> Result<Option<super::runner::SessionMemorySnapshot>, String> {
        tokio::time::timeout(
            deadline,
            super::runner::load_current_session_memory_snapshot(
                self.memoria_client.as_ref(),
                session_id,
            ),
        )
        .await
        .map_err(|_| "memory snapshot read timed out".to_string())?
        .map_err(|error| error.to_string())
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TestPort {
        admitted: bool,
        fail_read: bool,
        fail_store: bool,
        reads: Arc<AtomicUsize>,
        writes: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl MemoriaPort for TestPort {
        async fn retrieve_scoped_inventory(
            &self,
            session_id: &str,
            max_memories: usize,
            _memory_types: &[&str],
        ) -> Result<Vec<astra_memoria::MemoriaMemory>, astra_memoria::MemoriaOperationError>
        {
            self.retrieve_ext("", Some(session_id), max_memories, true)
                .await
        }

        async fn admits_operation(&self, _write: bool) -> Result<bool, String> {
            Ok(self.admitted)
        }

        async fn retrieve_ext(
            &self,
            _query: &str,
            _session: Option<&str>,
            _top_k: usize,
            _filter_session: bool,
        ) -> Result<Vec<astra_memoria::MemoriaMemory>, astra_memoria::MemoriaOperationError>
        {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if self.fail_read {
                Err("memory unavailable".into())
            } else {
                Ok(Vec::new())
            }
        }

        async fn store(
            &self,
            _content: &str,
            _memory_type: &str,
            _session: Option<&str>,
            _tier: Option<&str>,
        ) -> Result<String, String> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            if self.fail_store {
                Err("memory store unavailable".into())
            } else {
                Ok("stored".into())
            }
        }

        async fn purge_working(&self, _session: &str) -> Result<u64, String> {
            Ok(0)
        }
    }

    #[derive(Debug)]
    struct CountingResolver(Arc<AtomicUsize>);

    #[async_trait]
    impl MemoryInferenceResolver for CountingResolver {
        async fn resolve_candidates(&self, _user: &str) -> Vec<MemoryInferenceClient> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Vec::new()
        }
    }

    #[tokio::test]
    async fn admission_and_snapshot_errors_do_not_spend_or_replace_memory() {
        for (admitted, fail_read, reason, expected_reads) in [
            (false, false, "access_disabled", 0),
            (true, true, "snapshot_read_failed", 1),
            (true, false, "llm_error", 1),
        ] {
            let reads = Arc::new(AtomicUsize::new(0));
            let writes = Arc::new(AtomicUsize::new(0));
            let resolves = Arc::new(AtomicUsize::new(0));
            let port = Arc::new(TestPort {
                admitted,
                fail_read,
                fail_store: false,
                reads: reads.clone(),
                writes: writes.clone(),
            });
            let (ingestion, mut events) = IngestionSender::for_tests(16);
            let mut service = MemoryExtractionService::new(
                Arc::new(CountingResolver(resolves.clone())),
                port,
                ingestion,
                "owner",
                Arc::new(BackgroundActivityBroker::new()),
            );
            service.session_id = Some(Arc::from("session"));
            let scope = astra_turn_types::InferenceInvocationScope::Session {
                session_id: "session".into(),
                turn: 1,
                round: 0,
                operation_id: "memory_extraction".into(),
                logical_attempt: 0,
            };
            assert!(matches!(
                Arc::new(service)
                    .run_one_attempt(
                        scope,
                        vec![
                            serde_json::json!({"role":"user", "content":"Remember the correction"})
                        ],
                        Default::default(),
                        None,
                        None,
                        false,
                    )
                    .await,
                BatchOutcome::Failed
            ));
            assert_eq!(reads.load(Ordering::SeqCst), expected_reads);
            assert_eq!(writes.load(Ordering::SeqCst), 0);
            assert_eq!(
                resolves.load(Ordering::SeqCst),
                usize::from(admitted && !fail_read)
            );
            let event = events.try_recv().expect("typed extraction outcome");
            assert_eq!(event.metadata.as_ref().unwrap()["reason"], reason);
        }
    }

    #[derive(Debug)]
    struct TestInference;

    #[async_trait]
    impl crate::memory_hooks::MemoryInferencePort for TestInference {
        fn model_name(&self) -> &str {
            "test-model"
        }

        async fn complete(
            &self,
            _request: crate::memory_hooks::MemoryInferenceRequest<'_>,
        ) -> Result<crate::memory_hooks::MemoryInferenceResponse, astra_core::ClassifiedError>
        {
            Ok(crate::memory_hooks::MemoryInferenceResponse {
                text: r#"{"learnings":["Prefer concise responses"]}"#.into(),
                model_used: "test-model".into(),
                judgment_provenance: None,
            })
        }
    }

    #[tokio::test]
    async fn failed_write_is_reported_and_never_counts_as_completed() {
        let writes = Arc::new(AtomicUsize::new(0));
        let port = Arc::new(TestPort {
            admitted: true,
            fail_read: false,
            fail_store: true,
            reads: Arc::new(AtomicUsize::new(0)),
            writes: writes.clone(),
        });
        let (ingestion, mut events) = IngestionSender::for_tests(16);
        let mut service = MemoryExtractionService::new(
            Arc::new(ConstMemoryInferenceResolver(Some(Arc::new(TestInference)))),
            port,
            ingestion,
            "owner",
            Arc::new(BackgroundActivityBroker::new()),
        );
        service.session_id = Some(Arc::from("session"));
        let scope = astra_turn_types::InferenceInvocationScope::Session {
            session_id: "session".into(),
            turn: 1,
            round: 0,
            operation_id: "memory_extraction".into(),
            logical_attempt: 0,
        };
        assert!(matches!(
            Arc::new(service)
                .run_one_attempt(
                    scope,
                    vec![serde_json::json!({"role":"user", "content":"Prefer concise responses"})],
                    Default::default(),
                    None,
                    None,
                    false,
                )
                .await,
            BatchOutcome::Failed
        ));
        assert_eq!(writes.load(Ordering::SeqCst), 2);
        let event = events.try_recv().expect("typed extraction failure");
        assert_eq!(event.metadata.as_ref().unwrap()["reason"], "write_failed");
    }
}
