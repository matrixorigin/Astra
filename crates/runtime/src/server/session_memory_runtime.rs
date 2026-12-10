//! Recovery driver for canonical extraction and session-end governance.
use crate::turn::cloud::memoria_compact::UserScopedMemoriaPort;
use crate::{AppState, session_memory::durable::DurableMemoriaPort};
use astra_services::session_memory_lifecycle::SessionMemoryLifecycleStore;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

const ACTIVE_RECOVERY_INTERVAL: Duration = Duration::from_secs(2);
const IDLE_RECOVERY_INTERVAL: Duration = Duration::from_secs(30);
const DISCOVERY_CANDIDATE_LIMIT: i64 = 32;
const EXTRACTIONS_PER_DISCOVERY_SLICE: usize = 2;
const DISCOVERY_RETRY_DELAYS: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(30)];
static DISCOVERY_LIMIT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

/// A new root conversation is a low-frequency opportunity to refresh stale
/// unfinished sessions. Discovery is best effort; the canonical heads remain
/// intact if the server stops before a request reaches the existing work owner.
pub(crate) fn schedule_stale_session_extractions(
    state: &AppState,
    user: String,
    current_session: String,
    provider: Option<astra_services::runs::ProviderRunOwner>,
) {
    if state.shared_pool.is_none()
        || state.auth_service.memoria_credentials().is_none()
        || state
            .matrix_cloud_runtime
            .as_ref()
            .and_then(|runtime| runtime.clone_memory_extraction_service())
            .is_none()
    {
        return;
    }
    let state = state.clone();
    tokio::spawn(async move {
        let result = retry_discovery(|| {
            discover_stale_session_extractions(&state, &user, &current_session, provider.as_ref())
        })
        .await;
        if let Err(error) = result {
            tracing::warn!(%error, "session memory discovery deferred until another opportunity");
        }
    });
}

async fn retry_discovery<F, Fut>(mut discover: F) -> Result<(), String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
{
    for delay in DISCOVERY_RETRY_DELAYS {
        match discover().await {
            Ok(()) => return Ok(()),
            Err(error) => {
                tracing::debug!(%error, ?delay, "retrying optional session memory discovery");
                tokio::time::sleep(delay).await;
            }
        }
    }
    discover().await
}

pub(crate) async fn discover_stale_session_extractions(
    state: &AppState,
    user: &str,
    current_session: &str,
    provider: Option<&astra_services::runs::ProviderRunOwner>,
) -> Result<(), String> {
    let pool = state
        .shared_pool
        .as_ref()
        .ok_or("memory database unavailable")?;
    let resolver = state
        .auth_service
        .memoria_credentials()
        .ok_or("memory authority unavailable")?;
    let store = SessionMemoryLifecycleStore::new(pool.clone());
    let mut client = UserScopedMemoriaPort::new(resolver, user.into());
    if state.memoria_self_hosted_fallback_enabled
        && let Some(key) = state.memoria_master_key.clone()
    {
        client = client.with_self_hosted_fallback(state.memoria_base_url.clone(), key);
    }
    let mut local_authority_checked = false;
    let mut after: Option<(chrono::NaiveDateTime, String)> = None;
    let mut deferred = false;
    loop {
        // Release the shared quota after each bounded slice so a large history
        // cannot monopolize discovery or restart from its oldest candidate.
        let permit = tokio::time::timeout(Duration::from_secs(30), DISCOVERY_LIMIT.acquire())
            .await
            .map_err(|_| "memory discovery capacity timed out")?
            .map_err(|_| "memory discovery is shutting down")?;
        let mut scheduled = 0;
        let slice = tokio::time::timeout(Duration::from_secs(30), async {
            // Exclude completed and already queued work before applying the limit.
            // Metadata is only a prefilter; authority is verified below.
            let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
                "SELECT s.session_id, h.completed_turn, p.pref_value, s.last_active_at
         FROM agent_sessions s
         JOIN session_context_heads h ON h.isolation_domain = 'server'
             AND h.owner_user_id = s.user_id AND h.session_id = s.session_id
             AND h.branch_id = 'main' AND h.completed_turn > 0
         LEFT JOIN agent_session_memory_work w ON w.user_id = s.user_id AND w.session_id = s.session_id
         LEFT JOIN user_preferences p ON p.user_id = s.user_id AND p.pref_key = 'auto_memory_enabled'
         WHERE s.user_id = ",
            );
            query
                .push_bind(user)
                .push(" AND s.session_id <> ")
                .push_bind(current_session);
            // JSON null unquotes to the text "null", which MatrixOne cannot cast to
            // an integer. Treat it as the same missing watermark as an absent field.
            query.push(
                " AND s.status = 'active' AND s.delete_requested_at IS NULL
          AND COALESCE(JSON_UNQUOTE(JSON_EXTRACT(s.metadata, '$.__astra_auto_memory_disabled_v1')), 'false') <> 'true'
          AND (w.session_id IS NULL OR (w.complete <> 0 AND h.completed_turn >
            COALESCE(CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(w.state_json, '$.completed_turn')), 'null') AS UNSIGNED), 0)))",
            );
            if let Some(owner) = provider {
                query
            .push(" AND JSON_UNQUOTE(JSON_EXTRACT(s.metadata, '$.__astra_provider_scope_owner_v1.provider_id')) = ")
            .push_bind(&owner.provider_id)
            .push(" AND JSON_UNQUOTE(JSON_EXTRACT(s.metadata, '$.__astra_provider_scope_owner_v1.provider_scope_id')) = ")
            .push_bind(&owner.provider_scope_id);
                if owner.provider_id == "moi" {
                    // Verify the proof even when a fork supplies the conversation binding.
                    query.push(" AND NULLIF(JSON_UNQUOTE(JSON_EXTRACT(s.metadata, '$.__astra_provider_memory_scope_proof_v1')), 'null') IS NOT NULL");
                }
            }
            if let Some((last_active, session)) = &after {
                query
                    .push(" AND (s.last_active_at > ")
                    .push_bind(*last_active)
                    .push(" OR (s.last_active_at = ")
                    .push_bind(*last_active)
                    .push(" AND s.session_id > ")
                    .push_bind(session.clone())
                    .push("))");
            }
            query
                .push(" ORDER BY s.last_active_at ASC, s.session_id ASC LIMIT ")
                .push_bind(DISCOVERY_CANDIDATE_LIMIT);
            let candidates = query
                .build_query_as::<(String, i64, Option<String>, chrono::NaiveDateTime)>()
                .fetch_all(pool.get())
                .await
                .map_err(|error| error.to_string())?;
            let candidate_count = candidates.len();
            let more = candidate_count == DISCOVERY_CANDIDATE_LIMIT as usize;
            let mut exhausted = true;
            for (index, (session, turn, preference, last_active)) in candidates.into_iter().enumerate() {
                if preference.as_deref().is_some_and(|value| {
                    matches!(
                        value.trim().to_ascii_lowercase().as_str(),
                        "false" | "0" | "no" | "off"
                    )
                }) {
                    return Ok(true);
                }
                let accepted = tokio::time::timeout(Duration::from_secs(5), async {
                    let Ok(turn) = u32::try_from(turn) else {
                        return Ok(Some(false));
                    };
                    if let Some(owner) = provider {
                        let authorized = if owner.provider_id == "moi" {
                            astra_services::session_fork_coordinator::authorize_existing_provider_memory_session(
                                pool.get(), user, &session, owner, &state.fernet_encryptor,
                            ).await
                        } else {
                            astra_services::session_fork_coordinator::authorize_existing_provider_session(
                                pool.get(), user, &session, owner, Some(&state.fernet_encryptor),
                            ).await
                        };
                        match authorized {
                            Ok(()) => {}
                            Err(astra_services::session_fork_coordinator::SessionForkCoordinatorError::Database { source, .. }) => {
                                return Err(format!("memory discovery authority unavailable: {source}"));
                            }
                            Err(_) => return Ok(Some(false)),
                        }
                    }
                    // Local authority is owner-scoped; provider authority may be
                    // workspace-scoped. The worker rechecks it before each operation.
                    if provider.is_some() || !local_authority_checked {
                        let candidate_client = if provider.is_some() {
                            client.clone().with_session(&session)
                        } else {
                            client.clone()
                        };
                        match tokio::time::timeout(
                            Duration::from_secs(2),
                            candidate_client.transport_for_operations(&[false, true]),
                        ).await {
                            Ok(Ok(_)) => local_authority_checked = true,
                            Ok(Err(astra_memoria::MemoriaOperationError::Disabled(_))) => {
                                return Ok(provider.map(|_| false));
                            }
                            Ok(Err(_)) | Err(_) => {
                                // Provider scope was verified above. Queue through the
                                // normal worker, which rechecks current grants before
                                // reading Context or contacting Memoria.
                            }
                        }
                    }
                    store.request_canonical_extraction(user, &session, turn).await.map(Some)
                }).await;
                let accepted = match accepted {
                    Ok(Ok(result)) => result,
                    Ok(Err(error)) => {
                        tracing::debug!(session_id = %session, %error, "memory discovery candidate deferred");
                        deferred = true;
                        after = Some((last_active, session));
                        continue;
                    }
                    Err(_) => {
                        tracing::debug!(session_id = %session, "memory discovery candidate timed out");
                        deferred = true;
                        after = Some((last_active, session));
                        continue;
                    }
                };
                after = Some((last_active, session));
                let Some(accepted) = accepted else { return Ok(true); };
                if accepted {
                    scheduled += 1;
                    if scheduled == EXTRACTIONS_PER_DISCOVERY_SLICE {
                        exhausted = index + 1 == candidate_count;
                        break;
                    }
                }
            }
            Ok::<bool, String>(exhausted && !more)
        }).await;
        drop(permit);
        if scheduled > 0 {
            state.session_memory_wakeup.notify_one();
        }
        match slice {
            Ok(Ok(true)) if deferred => {
                return Err("some memory discovery candidates could not be confirmed".into());
            }
            Ok(Ok(true)) => return Ok(()),
            Ok(Ok(false)) => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err("memory discovery slice timed out".into()),
        }
        tokio::time::sleep(ACTIVE_RECOVERY_INTERVAL).await;
    }
}

pub(crate) fn spawn_session_memory_recovery(
    state: AppState,
    cancel: CancellationToken,
) -> Option<tokio::task::JoinHandle<()>> {
    let pool = state.shared_pool.clone()?;
    state.auth_service.memoria_credentials()?;
    let store = SessionMemoryLifecycleStore::new(pool);
    Some(tokio::spawn(async move {
        while !cancel.is_cancelled() {
            let scan_started = tokio::time::Instant::now();
            let earliest_scan = scan_started + ACTIVE_RECOVERY_INTERVAL;
            let idle_deadline = scan_started + IDLE_RECOVERY_INTERVAL;
            let (due, next_scan) = match store
                .scan_recovery(16, IDLE_RECOVERY_INTERVAL.as_secs())
                .await
            {
                Ok(scan) if scan.due.is_empty() => {
                    let next_scan = scan.retry_after.map_or(idle_deadline, |delay| {
                        (tokio::time::Instant::now() + delay).min(idle_deadline)
                    });
                    (scan.due, next_scan)
                }
                Ok(scan) => (scan.due, earliest_scan),
                Err(error) => {
                    tracing::warn!(%error, "session memory recovery scan failed");
                    (Vec::new(), earliest_scan)
                }
            };
            use futures_util::{StreamExt, stream};
            let state = &state;
            let store = &store;
            let cancel = &cancel;
            stream::iter(due)
                .for_each_concurrent(2, |(user, session)| async move {
                    tokio::select! {
                        _ = cancel.cancelled() => {},
                        result = drive_session_memory_work(state, store, &user, &session) => {
                            if let Err(error) = result {
                                tracing::warn!(session_id = session, %error, "session memory recovery remains pending");
                            }
                        }
                    }
                })
                .await;
            if !wait_for_recovery_scan(
                &state.session_memory_wakeup,
                cancel,
                earliest_scan,
                next_scan,
            )
            .await
            {
                break;
            }
        }
    }))
}

async fn wait_for_recovery_scan(
    wakeup: &tokio::sync::Notify,
    cancel: &CancellationToken,
    earliest_scan: tokio::time::Instant,
    next_scan: tokio::time::Instant,
) -> bool {
    // A local commit may advance the deadline to the existing scan floor.
    tokio::select! {
        biased;
        _ = cancel.cancelled() => false,
        _ = async {
            tokio::select! {
                _ = wakeup.notified() => {},
                _ = tokio::time::sleep_until(next_scan) => {},
            }
            tokio::time::sleep_until(earliest_scan).await;
        } => true,
    }
}

pub(crate) async fn drive_session_memory_work(
    state: &AppState,
    store: &SessionMemoryLifecycleStore,
    user: &str,
    session: &str,
) -> Result<(), String> {
    let Some(claim) = store.claim(user, session).await? else {
        return Ok(());
    };
    let result = tokio::time::timeout(Duration::from_secs(60), async {
        use astra_memoria::MemoriaPort;
        let resolver = state
            .auth_service
            .memoria_credentials()
            .ok_or("memory authority is unavailable")?;
        let mut client = UserScopedMemoriaPort::new(resolver, user.into()).with_session(session);
        if state.memoria_self_hosted_fallback_enabled
            && let Some(key) = state.memoria_master_key.clone()
        {
            client = client.with_self_hosted_fallback(state.memoria_base_url.clone(), key);
        }
        if !client.admits_operation(true).await? {
            return Err("durable memory maintenance awaits current consent".into());
        }
        let mut current_claim = claim.clone();
        if let Some(head) = store.missing_input_head(user, session).await? {
            let mut facts: astra_turn_types::session_facts::SessionFacts = claim
                .work
                .latest_facts
                .as_ref()
                .map(|facts| serde_json::from_value(facts.clone()))
                .transpose()
                .map_err(|error| error.to_string())?
                .unwrap_or_default();
            facts.turn = head.cursor.completed_turn;
            let request = crate::session_memory::ExtractionRequest {
                inference_scope: astra_turn_types::InferenceInvocationScope::Session {
                    session_id: session.into(),
                    turn: head.cursor.completed_turn,
                    round: 0,
                    operation_id: "memory_extraction".into(),
                    logical_attempt: 0,
                },
                canonical: crate::session_memory::CanonicalExtraction {
                    head: head.clone(),
                    next_batch: 0,
                    partial_snapshot: None,
                    source_fingerprint: None,
                },
                session_facts: facts,
            };
            use sha2::{Digest, Sha256};
            let value = serde_json::to_value(&request).map_err(|error| error.to_string())?;
            let fingerprint = format!(
                "{:x}",
                Sha256::digest(serde_json::to_vec(&value).map_err(|error| error.to_string())?)
            );
            current_claim.work = store
                .publish_recovery(&claim, value, fingerprint, head.cursor.completed_turn)
                .await?;
        }
        if current_claim.work.active_request.is_some() {
            let value = current_claim
                .work
                .active_request
                .as_ref()
                .ok_or("missing extraction source")?;
            let mut request: crate::session_memory::ExtractionRequest =
                serde_json::from_value(value.clone()).map_err(|error| error.to_string())?;
            if request.canonical.head.key.isolation_domain != "server"
                || request.canonical.head.key.branch_id != "main"
                || request.canonical.head.key.owner_user_id != user
                || request.canonical.head.key.session_id != session
                || request.session_id() != Some(session)
                || Some(request.canonical.head.cursor.completed_turn) != request.turn_number()
            {
                return Err("canonical memory input scope mismatch".into());
            }
            // This is the read the extractor already required; retaining its
            // result avoids a second Memoria request before the first batch.
            let initial_snapshot = {
                let port = DurableMemoriaPort {
                    inner: Arc::new(client.clone()),
                    store: store.clone(),
                    claim: current_claim.clone(),
                };
                let (work, snapshot) = tokio::time::timeout(
                    crate::session_memory::service::CURRENT_SNAPSHOT_READ_TIMEOUT,
                    port.read_extraction_source(),
                )
                .await
                .map_err(|_| "memory snapshot read timed out")??;
                request.canonical.source_fingerprint = work
                    .active_request
                    .as_ref()
                    .and_then(|value| value.pointer("/canonical/source_fingerprint"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned);
                current_claim.work = work;
                snapshot
            };
            use astra_services::session_context_coordinator::{
                DatabaseSessionContextCoordinator, SessionContextCoordinator,
            };
            let source = &request.canonical;
            let coordinator = DatabaseSessionContextCoordinator::new(
                state
                    .shared_pool
                    .clone()
                    .ok_or("missing canonical context pool")?,
            );
            let base = current_claim.work.completed_source.as_ref().filter(|base| {
                source.source_fingerprint.as_ref() == Some(&base.snapshot_fingerprint)
                    && Some(base.head.cursor.completed_turn) == current_claim.work.completed_turn
                    && base.head.key == source.head.key
                    && base.head.cursor.compaction_generation
                        == source.head.cursor.compaction_generation
                    && base.head.cursor.conversation_seq < source.head.cursor.conversation_seq
            });
            let messages = if let Some(base) = base {
                coordinator
                    .materialize_append_after(&source.head, &base.head)
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or("canonical memory baseline diverged")?
            } else {
                coordinator
                    .materialize(&source.head)
                    .await
                    .map_err(|error| error.to_string())?
                    .messages
            };
            let service = state
                .matrix_cloud_runtime
                .as_ref()
                .and_then(|runtime| runtime.clone_memory_extraction_service())
                .ok_or("memory extraction owner is unavailable")?;
            return service
                .scoped_to_session(user, session)?
                .run_durable_claim(current_claim, messages, initial_snapshot)
                .await;
        }
        if !current_claim.work.finalize_requested {
            return Err("canonical memory extraction input is unavailable".into());
        }
        let mut client = DurableMemoriaPort {
            inner: Arc::new(client),
            store: store.clone(),
            claim: current_claim,
        };
        let plan = client.prepare_plan().await?;
        client.claim.work.plan =
            Some(serde_json::to_value(&plan).map_err(|error| error.to_string())?);
        let report = crate::turn::cloud::session_end_governance::run_session_end_governance(
            &plan.facts,
            session,
            &client,
        )
        .await?;
        tracing::info!(
            session_id = session,
            consolidation_complete = report.consolidation_complete(),
            reflection_failed = report.reflection_failed,
            scene_failures = report.scene_persist_failures,
            "durable session memory governance finished"
        );
        client.finish_governance(&report).await
    })
    .await;
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error))
            if error == astra_services::session_memory_lifecycle::EXTRACTION_SOURCE_RESTART =>
        {
            store.release(&claim, true).await
        }
        Ok(Err(error)) => {
            store.release(&claim, false).await?;
            Err(error)
        }
        Err(_) => {
            store.release(&claim, false).await?;
            Err("durable session memory attempt deadline exceeded".into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn discovery_retries_temporary_failures_without_repeating_success() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let attempts = AtomicUsize::new(0);
        retry_discovery(|| {
            attempts.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
        .await
        .unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        let attempts = AtomicUsize::new(0);
        let started = tokio::time::Instant::now();
        retry_discovery(|| {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt < 2 {
                    Err("temporarily unavailable".into())
                } else {
                    Ok(())
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        assert_eq!(started.elapsed(), Duration::from_secs(31));

        let attempts = AtomicUsize::new(0);
        let result = retry_discovery(|| {
            attempts.fetch_add(1, Ordering::SeqCst);
            async { Err("unavailable".into()) }
        })
        .await;
        assert_eq!(result.unwrap_err(), "unavailable");
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn memory_recovery_bounds_local_hints_and_keeps_retry_deadlines() {
        use tokio::time::Instant;

        let wakeup = tokio::sync::Notify::new();
        let cancel = CancellationToken::new();

        let start = Instant::now();
        for _ in 0..3 {
            let scan = Instant::now();
            wakeup.notify_one();
            assert!(
                wait_for_recovery_scan(
                    &wakeup,
                    &cancel,
                    scan + ACTIVE_RECOVERY_INTERVAL,
                    scan + IDLE_RECOVERY_INTERVAL,
                )
                .await
            );
        }
        assert_eq!(start.elapsed(), ACTIVE_RECOVERY_INTERVAL * 3);

        for delay in [
            ACTIVE_RECOVERY_INTERVAL,
            Duration::from_secs(5),
            IDLE_RECOVERY_INTERVAL,
        ] {
            let scan = Instant::now();
            assert!(
                wait_for_recovery_scan(
                    &wakeup,
                    &cancel,
                    scan + ACTIVE_RECOVERY_INTERVAL,
                    scan + delay
                )
                .await
            );
            assert_eq!(scan.elapsed(), delay);
        }

        cancel.cancel();
        let scan = Instant::now();
        assert!(
            !wait_for_recovery_scan(
                &wakeup,
                &cancel,
                scan + ACTIVE_RECOVERY_INTERVAL,
                scan + IDLE_RECOVERY_INTERVAL,
            )
            .await
        );
    }
}
