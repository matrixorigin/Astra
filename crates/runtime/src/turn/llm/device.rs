//! Device custody is interpreted by the canonical provider collectors.
use super::*;
use std::{
    hash::{Hash, Hasher},
    sync::Arc,
};

/// Request-local transport under an existing canonical Run. The database
/// retains immutable grant/response evidence; this type owns no Run lease.
#[derive(Clone)]
pub(crate) struct RunDeviceInference {
    pool: astra_core::SharedPool,
    models: Arc<dyn astra_services::ModelService>,
    edges: astra_server_types::edge_connection_pool::EdgeConnectionPool,
    user_id: String,
    scope: astra_turn_types::InferenceInvocationScope,
    authority: super::super::durable::DurableInferenceRunAuthority,
}

impl RunDeviceInference {
    pub(crate) fn new(
        pool: astra_core::SharedPool,
        edges: astra_server_types::edge_connection_pool::EdgeConnectionPool,
        models: Arc<dyn astra_services::ModelService>,
        user_id: String,
        scope: astra_turn_types::InferenceInvocationScope,
        authority: super::super::durable::DurableInferenceRunAuthority,
    ) -> Result<Self, astra_core::ClassifiedError> {
        if scope.run_id().is_none() {
            return Err(responses::error(
                astra_core::ErrorKind::ContractViolation,
                "device_run_scope_missing",
            ));
        }
        Ok(Self {
            pool,
            models,
            edges,
            user_id,
            scope,
            authority,
        })
    }

    pub(super) async fn execute(
        &self,
        mut prepared: PreparedStreamingCall<'_>,
        cancel: LlmCancel<'_>,
        callback: Option<&mut LlmStreamCallback<'_>>,
        observer: &dyn ProviderAttemptObserver,
        budget: Option<Duration>,
    ) -> Result<LlmCallResult, astra_core::ClassifiedError> {
        use astra_services::inference_execution::runner as custody;
        let binding = prepared.route.device_binding.ok_or_else(|| {
            responses::error(
                astra_core::ErrorKind::ContractViolation,
                "device_binding_missing",
            )
        })?;
        if binding.user_id != self.user_id || prepared.route.subscription.is_some() {
            return Err(responses::error(
                astra_core::ErrorKind::ContractViolation,
                "device_binding_owner_mismatch",
            ));
        }
        custody::require_runner_purpose(prepared.purpose).map_err(service_error)?;
        let admission_started = Instant::now();
        let offering = astra_services::runner_model_bindings::runner_offering_id(
            &self.user_id,
            &binding.definition.identity,
        );
        let setup_remaining = budget
            .unwrap_or_else(llm_total_budget)
            .saturating_sub(prepared.preparation_elapsed);
        let fresh = before_device_dispatch(
            self.models
                .admit_model_offering(self.user_id.clone(), offering),
            cancel,
            setup_remaining,
        )
        .await?
        .map_err(astra_services::models::device_admission_error)?;
        let Some(fresh_binding) = fresh
            .device_binding
            .as_ref()
            .filter(|fresh| fresh.same_model(binding))
        else {
            return Err(responses::error(
                astra_core::ErrorKind::InvalidRequest,
                "device_binding_changed",
            ));
        };
        if let Some(error) = self.authority.local_fence_error("device inference") {
            return Err(error);
        }
        let index = begin_observed_provider_attempt(Some(observer), prepared.request.identity())
            .await?
            .ok_or_else(|| {
                responses::error(
                    astra_core::ErrorKind::ContractViolation,
                    "device_attempt_missing",
                )
            })?;
        prepared.preparation_elapsed = prepared
            .preparation_elapsed
            .saturating_add(admission_started.elapsed());
        let phase = std::sync::atomic::AtomicU8::new(0);
        let result = self
            .execute_attempt(
                prepared,
                cancel,
                callback,
                observer,
                budget,
                index,
                &phase,
                &fresh_binding.socket,
            )
            .await;
        let mut terminal = match &result {
            Ok(result) => provider_attempt_terminal_from_result(result),
            Err(error) => provider_attempt_terminal_from_error(error),
        };
        if result.is_err() && phase.load(Ordering::Acquire) == 1 {
            terminal.status = astra_services::InferenceTerminalStatus::DeliveryUnknown;
        }
        observer.finish_attempt(index, &terminal).await?;
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_attempt(
        &self,
        prepared: PreparedStreamingCall<'_>,
        cancel: LlmCancel<'_>,
        mut callback: Option<&mut LlmStreamCallback<'_>>,
        observer: &dyn ProviderAttemptObserver,
        budget: Option<Duration>,
        index: u32,
        phase: &std::sync::atomic::AtomicU8,
        socket: &astra_services::runner_model_bindings::RunnerInferenceSocket,
    ) -> Result<LlmCallResult, astra_core::ClassifiedError> {
        use astra_services::inference_execution::runner as custody;
        use astra_services::inference_execution::runner_wait::RunnerReadiness;
        let started = Instant::now();
        let binding = prepared
            .route
            .device_binding
            .expect("device route validated before admission");
        let input = astra_services::InferenceInvocationInput {
            user_id: self.user_id.clone(),
            scope: self.scope.clone(),
            run_authority: Some(self.authority.observed_authority().clone()),
            offering_id: astra_services::runner_model_bindings::runner_offering_id(
                &self.user_id,
                &binding.definition.identity,
            ),
            resolved_model_name: binding.definition.model_name.as_str().into(),
            upstream_model_name: binding.definition.model_name.as_str().into(),
            provider: binding.definition.provider().into(),
            purpose: prepared.purpose,
            execution_placement: astra_services::ModelExecutionPlacement::Edge,
            access_kind: astra_services::ModelAccessKind::ThisDevice,
        };
        let invocation =
            astra_services::plan_inference_invocation(input.clone()).map_err(service_error)?;
        let wire = super::super::durable::service_wire_identity(prepared.request.identity())?;
        let rolling = budget.is_none();
        let remaining = budget
            .unwrap_or_else(llm_total_budget)
            .saturating_sub(prepared.preparation_elapsed);
        if remaining.is_zero() {
            return Err(responses::error(
                astra_core::ErrorKind::ProviderDeadline,
                "device_deadline",
            ));
        }
        let deadline = std::time::SystemTime::now()
            .checked_add(remaining)
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|time| u64::try_from(time.as_millis()).ok())
            .ok_or_else(|| {
                responses::error(
                    astra_core::ErrorKind::ContractViolation,
                    "device_deadline_invalid",
                )
            })?;
        let mut context = astra_services::ModelRequestContextSeed::server_default();
        context.topology = astra_services::ModelRequestTopology::EdgeServer;
        context.execution_binding = "edge".into();
        let plan = custody::plan_runner_provider_attempt_dispatch(
            custody::RunnerProviderAttemptDispatchInput {
                invocation: &invocation,
                attempt_index: index,
                wire,
                request_context: context,
                binding,
                request: &prepared.request.body(),
                deadline_unix_ms: deadline,
                stream_idle_ms: if rolling {
                    std::num::NonZeroU64::new(
                        llm_semantic_progress_timeout()
                            .as_secs()
                            .saturating_mul(1000),
                    )
                } else {
                    None
                },
            },
        )
        .map_err(service_error)?;
        let reservation = self
            .edges
            .runner_continuation_waiters
            .reserve(&self.pool, &self.user_id)
            .map_err(readiness_reservation_error)?;
        let mut preview = (callback.is_some()
            && prepared.route.inference_protocol == Some(LlmProviderProtocol::OpenAiResponses))
        .then(DevicePreview::default);
        // Reuse a requested preview as a liveness hint; calls without preview
        // must not pay for another relay handshake before provider dispatch.
        let mut progress = if preview.is_some() {
            try_device_preview(
                crate::server::runner_preview::subscribe(&self.edges, plan.grant(), socket),
                cancel,
                remaining.saturating_sub(started.elapsed()),
            )
            .await?
        } else {
            None
        };
        let preview_unavailable = preview.is_some() && progress.is_none();
        let dispatch_remaining = remaining.saturating_sub(started.elapsed());
        if dispatch_remaining.is_zero() {
            return Err(responses::error(
                astra_core::ErrorKind::ProviderDeadline,
                "device_admission_timeout",
            ));
        }
        let mut cancellation = DeviceCancellation {
            pool: self.pool.clone(),
            edges: self.edges.clone(),
            identity: plan.grant().attempt.clone(),
            reservation: Some(reservation),
            armed: false,
        };
        let admission = async {
            // A cancelled/ambiguous commit may already be discoverable by the
            // socket owner. Record possible delivery before polling it.
            cancellation.armed = true;
            phase.store(1, Ordering::Release);
            observer.note_dispatch_started(index);
            let admitted = custody::admit_runner_provider_attempt_dispatch(&self.pool, &plan).await;
            if admitted.as_ref().is_err_and(|error| {
                matches!(
                    error.kind,
                    astra_services::ServiceErrorKind::Invalid
                        | astra_services::ServiceErrorKind::NotFound
                        | astra_services::ServiceErrorKind::Conflict
                        | astra_services::ServiceErrorKind::ConflictTransient
                        | astra_services::ServiceErrorKind::Verification
                )
            }) {
                phase.store(0, Ordering::Release);
                cancellation.armed = false;
            }
            admitted
        };
        let grant = tokio::select! {
            biased;
            _=wait_llm_cancel(cancel)=>return Err(responses::error(astra_core::ErrorKind::Cancelled,"device_cancelled")),
            result=tokio::time::timeout(dispatch_remaining.min(Duration::from_secs(25)),admission)=>result
                .map_err(|_|responses::error(astra_core::ErrorKind::ProviderDeadline,"device_admission_timeout"))?
                .map_err(service_error)?,
        };
        observer.note_remote_request_id(index, grant.attempt.attempt_id.as_str());
        if preview_unavailable && let Some(callback) = callback.as_deref_mut() {
            callback(LlmStreamUpdate::DevicePreviewInterrupted);
        }
        let initial_deadline =
            tokio::time::Instant::now() + remaining.saturating_sub(started.elapsed());
        let readiness = cancellation
            .reservation
            .as_mut()
            .expect("device reservation");
        readiness
            .subscribe(&grant.attempt, (!rolling).then_some(initial_deadline))
            .map_err(service_error)?;
        let armed = &mut cancellation.armed;
        let relay_lifetime = progress
            .as_ref()
            .map(|_| tokio_util::sync::CancellationToken::new());
        if let Some(lifetime) = &relay_lifetime {
            self.edges
                .runner_continuation_waiters
                .note_relay(&grant.attempt, lifetime.clone());
        }
        self.edges
            .notify_runner_inference(&self.user_id, grant.attempt.binding.runner_id.as_str());
        // A grant can cross the socket before its acknowledgement. Never retry
        // the provider request on a timeout, disconnect or lost Server future.
        let wait = async {
            let mut until = initial_deadline;
            loop {
                match readiness.current() {
                    RunnerReadiness::Ready => {
                        // A committed terminal needs no cancellation, even if
                        // reading its retained payload subsequently fails.
                        *armed = false;
                        break;
                    }
                    RunnerReadiness::Unavailable => {
                        return Err(response_recovery_error(
                            astra_core::ErrorKind::ContractViolation,
                            "terminal_unavailable",
                        ));
                    }
                    RunnerReadiness::DeliveryUnknown => {
                        return Err(astra_core::ClassifiedError::new(
                            astra_core::ErrorKind::StreamTransport,
                            "Astra could not recover the result from this device. The provider request may have run.",
                        ).with_details_json(json!({
                            "source": "device_inference",
                            "code": "device_terminal_unavailable",
                            "retry_safety": "none",
                        }).to_string()));
                    }
                    RunnerReadiness::Executing(observation_expires) if rolling => {
                        until = until.max(observation_expires);
                    }
                    RunnerReadiness::Executing(_) | RunnerReadiness::Waiting => {}
                }
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(until) => return Err(responses::error(astra_core::ErrorKind::ProviderDeadline, "device_deadline")),
                    changed = readiness.changed() => changed.map_err(|_| response_recovery_error(
                        astra_core::ErrorKind::Unknown,
                        "observation_closed",
                    ))?,
                    batch = receive_preview(&mut progress) => {
                        match batch {
                            Some(batch) if batch.attempt == grant.attempt
                                && batch.validate_wire_bounds().is_ok() => {
                                if let (Some(preview), Some(callback)) = (preview.as_mut(), callback.as_deref_mut()) {
                                    preview.observe(&batch.events, callback);
                                    if preview.stopped {
                                        progress = None;
                                        if let Some(lifetime) = &relay_lifetime { lifetime.cancel(); }
                                        self.edges.runner_continuation_waiters.notify();
                                    }
                                }
                            }
                            _ => {
                                // A gap/closed ring stops provisional display;
                                // the terminal replays the undisplayed suffix.
                                progress = None;
                                if let Some(lifetime) = &relay_lifetime { lifetime.cancel(); }
                                self.edges.runner_continuation_waiters.notify();
                                if let (Some(preview), Some(callback)) = (preview.as_mut(), callback.as_deref_mut()) {
                                    preview.interrupt(callback);
                                }
                            }
                        }
                    }
                }
            }
            tokio::time::timeout_at(
                until,
                custody::load_run_owned_runner_response(&self.pool, &input, &grant.attempt),
            )
            .await
            .map_err(|_| response_recovery_error(astra_core::ErrorKind::DatabaseError, "timeout"))?
            .map_err(response_recovery_service_error)
        };
        let evidence = tokio::select! {
            biased;
            _=wait_llm_cancel(cancel)=>return Err(responses::error(astra_core::ErrorKind::Cancelled,"device_cancelled")),
            result=wait=>result?,
        };
        cancellation.armed = false;
        drop(cancellation.reservation.take());
        phase.store(2, Ordering::Release);
        if let Some(rejection) = evidence.admission_rejection {
            return Err(rejection);
        }
        let response: astra_turn_types::runner_inference::RunnerInferenceResponse =
            serde_json::from_slice(evidence.response.as_bytes()).map_err(|_| {
                responses::error(
                    astra_core::ErrorKind::ContractViolation,
                    "device_response_invalid",
                )
            })?;
        collect_prepared_custody_response(
            response,
            prepared,
            started,
            callback,
            preview,
            Some((observer, index)),
        )
        .await
    }
}

// Only read-only setup belongs here. Dropping a committing dispatch would
// require delivery-unknown accounting, which execute_attempt owns separately.
async fn before_device_dispatch<T>(
    read: impl std::future::Future<Output = T>,
    cancel: LlmCancel<'_>,
    remaining: Duration,
) -> Result<T, astra_core::ClassifiedError> {
    let deadline = tokio::time::Instant::now() + remaining;
    tokio::select! {
        biased;
        _ = wait_llm_cancel(cancel) => Err(responses::error(astra_core::ErrorKind::Cancelled, "device_cancelled")),
        _ = async {
            if !remaining.is_zero() { tokio::time::sleep_until(deadline).await; }
        } => Err(responses::error(astra_core::ErrorKind::ProviderDeadline, "device_admission_timeout")),
        result = read => Ok(result),
    }
}

async fn try_device_preview(
    subscription: impl std::future::Future<
        Output = Result<crate::server::runner_preview::StreamHandle, astra_core::ClassifiedError>,
    >,
    cancel: LlmCancel<'_>,
    remaining: Duration,
) -> Result<Option<crate::server::runner_preview::StreamHandle>, astra_core::ClassifiedError> {
    // Optional transport setup gets a small fraction of the work budget.
    let budget = (remaining / 10).min(Duration::from_secs(1));
    match before_device_dispatch(subscription, cancel, budget).await {
        Ok(Ok(stream)) => Ok(Some(stream)),
        Err(error) if error.kind == astra_core::ErrorKind::Cancelled => Err(error),
        _ => {
            tracing::debug!("Device live preview unavailable; awaiting durable response");
            Ok(None)
        }
    }
}

async fn receive_preview(
    receiver: &mut Option<crate::server::runner_preview::StreamHandle>,
) -> Option<astra_turn_types::runner_inference::RunnerInferenceProgressBatch> {
    use futures_util::StreamExt;
    match receiver {
        Some(receiver) => receiver.next().await,
        None => std::future::pending().await,
    }
}

/// Disposable presentation only. The canonical collector still validates the
/// custodied response, tools, usage, and completion. A contiguous preview prefix
/// is hashed so final replay cannot silently substitute different provider facts.
#[derive(Default)]
struct DevicePreview {
    sequence: usize,
    bytes: usize,
    digest: sha2::Sha256,
    accumulator: astra_core::model_wire::responses::ResponseAccumulator,
    update_digest: sha2::Sha256,
    update_count: usize,
    stopped: bool,
}

fn hash_preview_delta(digest: &mut sha2::Sha256, text: &str, reasoning: bool) {
    use sha2::Digest;
    digest.update([u8::from(reasoning)]);
    digest.update((text.len() as u64).to_le_bytes());
    digest.update(text.as_bytes());
}

impl DevicePreview {
    fn interrupt(&mut self, callback: &mut LlmStreamCallback<'_>) {
        if !self.stopped {
            self.stopped = true;
            callback(LlmStreamUpdate::DevicePreviewInterrupted);
        }
    }

    fn observe(
        &mut self,
        events: &[astra_turn_types::runner_inference::RunnerInferenceProgressEvent],
        callback: &mut LlmStreamCallback<'_>,
    ) {
        use astra_turn_types::runner_inference::{
            RUNNER_INFERENCE_ARTIFACT_BYTES, RunnerInferenceProviderEvent,
        };
        use sha2::Digest;
        if self.stopped {
            return;
        }
        if events.is_empty() {
            self.interrupt(callback);
            return;
        }
        for item in events {
            if item.sequence < self.sequence as u64 {
                continue;
            }
            if item.sequence != self.sequence as u64 {
                self.interrupt(callback);
                return;
            }
            let Ok(encoded) = serde_json::to_vec(&item.event) else {
                self.interrupt(callback);
                return;
            };
            self.bytes = self.bytes.saturating_add(encoded.len());
            if self.bytes > RUNNER_INFERENCE_ARTIFACT_BYTES || self.sequence >= 65_536 {
                self.interrupt(callback);
                return;
            }
            self.digest.update((encoded.len() as u64).to_le_bytes());
            self.digest.update(encoded);
            self.sequence += 1;
            let RunnerInferenceProviderEvent::Json(value) = &item.event else {
                self.stopped = true;
                return;
            };
            if astra_core::model_wire::responses::is_terminal_event(value) {
                // The durable decoder owns completion, tools, usage and provider
                // errors. A relay closing after this point is normal.
                self.stopped = true;
                return;
            }
            match self.accumulator.observe(value) {
                Ok(Some((delta, reasoning))) => {
                    hash_preview_delta(&mut self.update_digest, &delta, reasoning);
                    self.update_count += 1;
                    callback(if reasoning {
                        LlmStreamUpdate::Reasoning(delta)
                    } else {
                        LlmStreamUpdate::Text(delta)
                    });
                }
                Ok(None) => {}
                Err(_) => {
                    self.interrupt(callback);
                    return;
                }
            }
        }
    }

    fn matches_custody(
        &self,
        events: &[astra_turn_types::runner_inference::RunnerInferenceProviderEvent],
    ) -> bool {
        use sha2::Digest;
        if events.len() < self.sequence {
            return false;
        }
        let mut digest = sha2::Sha256::new();
        for event in &events[..self.sequence] {
            let Ok(encoded) = serde_json::to_vec(event) else {
                return false;
            };
            digest.update((encoded.len() as u64).to_le_bytes());
            digest.update(encoded);
        }
        digest.finalize() == self.digest.clone().finalize()
    }
}

#[derive(Default)]
struct CustodyTools {
    authorized: HashSet<String>,
    declared: HashSet<String>,
}

async fn collect_prepared_custody_response(
    response: astra_turn_types::runner_inference::RunnerInferenceResponse,
    prepared: PreparedStreamingCall<'_>,
    started: Instant,
    callback: Option<&mut LlmStreamCallback<'_>>,
    preview: Option<DevicePreview>,
    usage_observer: Option<(&dyn ProviderAttemptObserver, u32)>,
) -> Result<LlmCallResult, astra_core::ClassifiedError> {
    // A text-only turn can still advertise schemas for cache continuity.
    // Preserve those attempts for rejection without granting execution.
    let tools = CustodyTools {
        authorized: prepared.authorized_tool_names,
        declared: prepared.declared_tool_names,
    };
    let mut result = collect_custody_response(
        response,
        prepared.route,
        started,
        tools,
        prepared.wire_output_limit,
        callback,
        preview,
        usage_observer,
    )
    .await;
    if let Ok(result) = &mut result {
        result.judgment_provenance = prepared.judgment_provenance;
    }
    result
}

#[allow(clippy::too_many_arguments)]
async fn collect_custody_response(
    response: astra_turn_types::runner_inference::RunnerInferenceResponse,
    route: LlmExecutionRoute<'_>,
    started: Instant,
    tools: CustodyTools,
    wire_output_limit: Option<usize>,
    callback: Option<&mut LlmStreamCallback<'_>>,
    preview: Option<DevicePreview>,
    usage_observer: Option<(&dyn ProviderAttemptObserver, u32)>,
) -> Result<LlmCallResult, astra_core::ClassifiedError> {
    use sha2::Digest;

    let Some(preview) = preview else {
        return collect_response(
            response,
            route,
            started,
            tools,
            wire_output_limit,
            callback,
            usage_observer,
        )
        .await;
    };
    if !preview.matches_custody(&response.events) {
        return Err(responses::error(
            astra_core::ErrorKind::ContractViolation,
            "device_preview_custody_mismatch",
        ));
    }
    let DevicePreview {
        update_digest,
        update_count,
        accumulator,
        ..
    } = preview;
    // The canonical collector reconstructs the output; the preview's copy is
    // no longer needed once the durable prefix has been checked.
    drop(accumulator);
    let expected_digest = update_digest.finalize();
    let mut actual_digest = sha2::Sha256::new();
    let mut remaining = update_count;
    let mut mismatch = false;
    let mut callback = callback;
    let mut reconcile = |update| {
        if remaining > 0 {
            match &update {
                LlmStreamUpdate::Text(text) => hash_preview_delta(&mut actual_digest, text, false),
                LlmStreamUpdate::Reasoning(text) => {
                    hash_preview_delta(&mut actual_digest, text, true);
                }
                _ => mismatch = true,
            }
            remaining -= 1;
            if remaining == 0 {
                mismatch |= actual_digest.clone().finalize() != expected_digest;
            }
        } else if !mismatch && let Some(callback) = callback.as_mut() {
            callback(update);
        }
    };
    let result = collect_response(
        response,
        route,
        started,
        tools,
        wire_output_limit,
        Some(&mut reconcile),
        usage_observer,
    )
    .await;
    if result.is_ok() && (mismatch || remaining != 0) {
        return Err(responses::error(
            astra_core::ErrorKind::ContractViolation,
            "device_preview_decode_mismatch",
        ));
    }
    result
}

fn readiness_reservation_error(error: astra_services::ServiceError) -> astra_core::ClassifiedError {
    if error.kind != astra_services::ServiceErrorKind::ConflictTransient {
        return service_error(error);
    }
    astra_core::ClassifiedError::new(
        astra_core::ErrorKind::ResourceLimit,
        "Device inference capacity is temporarily full. Retry after pending work settles.",
    )
    .with_details_json(
        json!({"source":"device_inference","code":"device_inference_capacity"}).to_string(),
    )
}

fn service_error(error: astra_services::ServiceError) -> astra_core::ClassifiedError {
    let kind = match error.kind {
        astra_services::ServiceErrorKind::NotFound => astra_core::ErrorKind::MissingModelSelection,
        astra_services::ServiceErrorKind::Invalid
        | astra_services::ServiceErrorKind::Conflict
        | astra_services::ServiceErrorKind::Verification => astra_core::ErrorKind::InvalidRequest,
        _ => astra_core::ErrorKind::ServerError,
    };
    astra_core::ClassifiedError::new(kind,"Device model execution could not be admitted; inspect /model and the device connection")
        .with_details_json(json!({"source":"device_inference","code":"device_inference_control_unavailable","reason":error.kind.as_str(),"retry_safety":"none"}).to_string())
}

fn response_recovery_service_error(
    error: astra_services::ServiceError,
) -> astra_core::ClassifiedError {
    use astra_services::ServiceErrorKind;
    let kind = match error.kind {
        ServiceErrorKind::Persistence => astra_core::ErrorKind::DatabaseError,
        ServiceErrorKind::NotFound
        | ServiceErrorKind::Invalid
        | ServiceErrorKind::Conflict
        | ServiceErrorKind::Verification => astra_core::ErrorKind::ContractViolation,
        _ => astra_core::ErrorKind::Unknown,
    };
    response_recovery_error(kind, error.kind.as_str())
}

fn response_recovery_error(
    kind: astra_core::ErrorKind,
    reason: &str,
) -> astra_core::ClassifiedError {
    astra_core::ClassifiedError::new(
        kind,
        "Astra could not recover the device model result. The provider request may have run; inspect the session before retrying.",
    )
    .with_details_json(json!({
        "source": "device_inference",
        "code": "device_response_recovery_failed",
        "reason": reason,
        "retry_safety": "none",
    }).to_string())
}

struct DeviceCancellation {
    pool: astra_core::SharedPool,
    edges: astra_server_types::edge_connection_pool::EdgeConnectionPool,
    identity: astra_turn_types::runner_inference::RunnerInferenceAttemptIdentity,
    reservation:
        Option<astra_services::inference_execution::runner_wait::RunnerReadinessReservation>,
    armed: bool,
}

// Device cancellations share the process budget with child and fanout
// cancellations; leave capacity for those independent control paths.
static DEVICE_CANCELLATION_CAPACITY: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(
    crate::turn::run_control::CANCELLATION_RETRY_GLOBAL_CONCURRENCY / 2,
);

async fn retry_device_cancellation<F, Fut>(
    capacity: &tokio::sync::Semaphore,
    device_capacity: &tokio::sync::Semaphore,
    user_capacity: &tokio::sync::Semaphore,
    stagger: Duration,
    mut request: F,
) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = astra_services::ServiceResult<()>>,
{
    // The existing device reservation bounds this wait even when other
    // cancellation owners have occupied the shared database budget.
    let acquire = || async {
        // Queue a user's own work before the shared permits, so a stalled
        // session cannot place its whole cancellation backlog ahead of other users.
        let user = user_capacity.acquire().await.ok()?;
        let device = device_capacity.acquire().await.ok()?;
        let shared = capacity.acquire().await.ok()?;
        Some((user, device, shared))
    };
    let Some(first) = acquire().await else {
        return false;
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut first = Some(first);
        for delay in [
            Duration::ZERO,
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
        ] {
            if !delay.is_zero() {
                tokio::time::sleep(delay + stagger).await;
            }
            let permits = if let Some(permits) = first.take() {
                permits
            } else {
                let Some(permits) = acquire().await else {
                    return false;
                };
                permits
            };
            let result = request().await;
            drop(permits);
            match result {
                Ok(()) => return true,
                Err(error)
                    if matches!(
                        error.kind,
                        astra_services::ServiceErrorKind::NotFound
                            | astra_services::ServiceErrorKind::Persistence
                            | astra_services::ServiceErrorKind::Network
                    ) => {}
                Err(_) => return false,
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}

impl Drop for DeviceCancellation {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let (pool, edges, identity) =
            (self.pool.clone(), self.edges.clone(), self.identity.clone());
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let Some(mut reservation) = self.reservation.take() else {
                return;
            };
            reservation.stop_observing();
            let user_capacity = reservation.cancellation_capacity();
            runtime.spawn(async move {
                // Keep the existing slot until cancellation settles, without
                // retaining a readiness subscription or adding SQL polling.
                let _reservation = reservation;
                // Admission may still be committing when the caller drops.
                // The shared cancellation budget is held only during SQL.
                let capacity = crate::turn::run_control::cancellation_retry_global_capacity();
                // Stable staggering prevents simultaneous failures from retrying
                // in lockstep without delaying the first cancellation attempt.
                let mut hash = std::collections::hash_map::DefaultHasher::new();
                identity.attempt_id.as_str().hash(&mut hash);
                let stagger = Duration::from_millis(hash.finish() % 251);
                if retry_device_cancellation(
                    capacity,
                    &DEVICE_CANCELLATION_CAPACITY,
                    &user_capacity,
                    stagger,
                    || {
                        astra_services::inference_execution::runner::request_runner_cancellation(
                            &pool,
                            &identity.user_id,
                            &identity,
                        )
                    },
                )
                .await
                {
                    edges.notify_runner_inference(
                        &identity.user_id,
                        identity.binding.runner_id.as_str(),
                    );
                }
                // An uncertain write remains subject to the existing Run fence
                // and pool-scoped recovery, without speculative socket wakes.
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn collect_response(
    response: astra_turn_types::runner_inference::RunnerInferenceResponse,
    route: LlmExecutionRoute<'_>,
    _started: Instant,
    tools: CustodyTools,
    wire_output_limit: Option<usize>,
    stream_callback: Option<&mut LlmStreamCallback<'_>>,
    usage_observer: Option<(&dyn ProviderAttemptObserver, u32)>,
) -> Result<LlmCallResult, astra_core::ClassifiedError> {
    use astra_turn_types::runner_inference::{
        RunnerInferenceDeliveryEvidence, RunnerInferenceProviderEvent,
        RunnerInferenceTransportStatus,
    };

    // The runner preserves HTTP evidence on rejection. Successful custody
    // alone does not establish an HTTP status or upstream request ID.
    if let (Some((observer, index)), Some(http)) = (usage_observer, &response.transport.http_error)
    {
        observer.note_http_response(index, http.status, http.request_id.as_deref());
    }
    let model_name = route.model_name;
    let is_responses = route.inference_protocol == Some(LlmProviderProtocol::OpenAiResponses);
    let has_responses_terminal = is_responses
        && matches!(
            response.events.last(),
            Some(RunnerInferenceProviderEvent::Json(event))
                if astra_core::model_wire::responses::is_terminal_event(event)
        );
    let mut saw_eof = false;
    let mut chunks = Vec::with_capacity(response.events.len());
    // Release each custodied JSON event as it is encoded for the shared codec,
    // rather than retaining both full representations during the replay.
    for event in response.events {
        if saw_eof {
            return Err(astra_core::ClassifiedError::new(
                astra_core::ErrorKind::ContractViolation,
                "Runner response contains provider events after EOF",
            ));
        }
        match event {
            RunnerInferenceProviderEvent::Json(value) => {
                let mut chunk = Vec::from("data: ".as_bytes());
                serde_json::to_writer(&mut chunk, &value).map_err(|_| {
                    astra_core::ClassifiedError::new(
                        astra_core::ErrorKind::ContractViolation,
                        "Runner response event serialization failed",
                    )
                })?;
                chunk.extend_from_slice(b"\n\n");
                chunks.push(Ok(Bytes::from(chunk)));
            }
            RunnerInferenceProviderEvent::Done => {
                chunks.push(Ok(Bytes::from_static(b"data: [DONE]\n\n")));
            }
            RunnerInferenceProviderEvent::Eof => saw_eof = true,
        }
    }
    if response.transport.status == RunnerInferenceTransportStatus::Complete
        && !saw_eof
        && !has_responses_terminal
    {
        return Err(astra_core::ClassifiedError::new(
            astra_core::ErrorKind::ContractViolation,
            "Runner response is missing its provider terminal or EOF evidence",
        ));
    }
    let has_stream_data = !chunks.is_empty() || response.transport.provider_bytes > 0;
    let mut stream_evidence = json!({});
    let collected = if chunks.is_empty()
        && response.transport.status != RunnerInferenceTransportStatus::Complete
    {
        // HTTP rejection and local no-start outcomes legitimately contain no
        // provider stream. Preserve their typed terminal instead of asking the
        // success-stream decoder to manufacture a protocol diagnosis.
        LlmCallResult::default()
    } else {
        // These bytes are already durably custodied: provider execution and
        // its cancellation/deadline have ended. Decode them under a fresh,
        // bounded local budget so an expired invocation clock or late user
        // cancellation cannot erase provider facts that already exist.
        let decode_started = Instant::now();
        let decoded = if is_responses {
            responses::collect_stream(
                futures_util::stream::iter(chunks),
                None,
                &route,
                responses::StreamSource::RunnerEvents,
                &tools.declared,
                LlmCancel::None,
                stream_callback,
                decode_started,
                Some(std::time::Duration::from_secs(30)),
                None,
                usage_observer,
            )
            .await
        } else {
            collect_llm_stream_for_wire_with_declared_names(
                futures_util::stream::iter(chunks),
                model_name,
                decode_started,
                Some(std::time::Duration::from_secs(30)),
                LlmCancel::None,
                std::time::Duration::from_secs(30),
                std::time::Duration::from_secs(30),
                &tools.authorized,
                &tools.declared,
                stream_callback,
                usage_observer,
            )
            .await
        };
        match decoded {
            Ok(collected) => collected,
            Err(error) if response.transport.status != RunnerInferenceTransportStatus::Complete => {
                // The Runner's durable transport terminal owns failure
                // classification. The OpenAI-compatible decoder may reject a
                // truncated event sequence, but its partial result remains
                // useful evidence and must survive into the classified error.
                if let StreamCollectError::Provider { error, .. } = &error
                    && let Some(observed) = error
                        .details_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                {
                    // The finite custody buffer ending does not prove upstream EOF.
                    copy_stream_evidence(&mut stream_evidence, &observed);
                }
                partial(error)
            }
            Err(error) => {
                return Err(match error {
                    StreamCollectError::Provider { error, partial, .. } => {
                        attach_llm_result_details(error, &partial)
                    }
                    StreamCollectError::Cancelled { partial } => attach_llm_result_details(
                        astra_core::ClassifiedError::new(
                            astra_core::ErrorKind::Cancelled,
                            "Runner response collection cancelled",
                        ),
                        &partial,
                    ),
                    StreamCollectError::ProviderWorkDeadline { partial, .. }
                    | StreamCollectError::IdleTimeout { partial, .. }
                    | StreamCollectError::SemanticProgressTimeout { partial, .. } => {
                        attach_llm_result_details(
                            astra_core::ClassifiedError::new(
                                astra_core::ErrorKind::ProviderDeadline,
                                "Runner response collection exceeded its bounded deadline",
                            ),
                            &partial,
                        )
                    }
                    StreamCollectError::Transport { partial, .. } => attach_llm_result_details(
                        astra_core::ClassifiedError::new(
                            astra_core::ErrorKind::ContractViolation,
                            "Runner response contains invalid OpenAI-compatible events",
                        ),
                        &partial,
                    ),
                });
            }
        }
    };

    let mut collected = collected;

    if response.transport.status != RunnerInferenceTransportStatus::Complete {
        let kind = match response.transport.status {
            RunnerInferenceTransportStatus::Cancelled => astra_core::ErrorKind::Cancelled,
            RunnerInferenceTransportStatus::Deadline => astra_core::ErrorKind::ProviderDeadline,
            RunnerInferenceTransportStatus::HttpError => {
                let evidence = response.transport.http_error.ok_or_else(|| {
                    astra_core::ClassifiedError::new(
                        astra_core::ErrorKind::ContractViolation,
                        "Runner provider rejection is missing HTTP evidence",
                    )
                })?;
                let status = evidence.status;
                let structured = evidence.structured();
                let mut error =
                    provider_access_error(status, Some(&structured)).unwrap_or_else(|| {
                        if status == 402 {
                            payment_required_error(Some(&structured))
                        } else {
                            astra_core::ClassifiedError::new(
                                provider_http_error_kind_with_projection(
                                    status,
                                    Some(&structured),
                                    None,
                                ),
                                provider_http_rejection_message(
                                    status,
                                    Some(&structured),
                                    format!("LLM request rejected: {status}"),
                                ),
                            )
                        }
                    });
                let mut details = error
                    .details_json
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok())
                    .unwrap_or_else(|| json!({}));
                if let Some(code) = evidence.code {
                    details["code"] = Value::String(code);
                }
                if let Some(category) = evidence.category {
                    details["type"] = Value::String(category);
                }
                error = error.with_details_json(details.to_string());
                return Err(attach_llm_result_details(
                    attach_provider_request_id(error, status, evidence.request_id.as_deref()),
                    &collected,
                ));
            }
            RunnerInferenceTransportStatus::CredentialUnavailable => astra_core::ErrorKind::Auth,
            RunnerInferenceTransportStatus::BindingUnavailable => {
                astra_core::ErrorKind::MissingModelSelection
            }
            RunnerInferenceTransportStatus::CapacityUnavailable => {
                astra_core::ErrorKind::ResourceLimit
            }
            RunnerInferenceTransportStatus::Protocol | RunnerInferenceTransportStatus::Limit => {
                astra_core::ErrorKind::ContractViolation
            }
            _ => astra_core::ErrorKind::StreamTransport,
        };
        let mut error = astra_core::ClassifiedError::new(
            kind,
            format!(
                "Runner provider attempt ended with {:?}",
                response.transport.status
            ),
        );
        // Headers prove a response even if the first byte never arrived.
        // Only body evidence can imply a buffered or interrupted frame.
        if response.transport.http_error.is_none()
            && (response.transport.delivery == RunnerInferenceDeliveryEvidence::ResponseHeaders
                || has_stream_data
                || saw_eof)
        {
            stream_evidence["provider_response_observed"] = true.into();
            if is_responses && has_stream_data && stream_evidence.get("stream_delivery").is_none() {
                stream_evidence["stream_delivery"] =
                    json!(astra_core::error_kind::StreamDeliveryEvidence::UnverifiedFrame);
                stream_evidence["stream_before_output"] = false.into();
            }
            error = error.with_details_json(stream_evidence.to_string());
        }
        if let Some(evidence) = response.transport.http_error {
            error =
                attach_provider_request_id(error, evidence.status, evidence.request_id.as_deref());
        }
        return Err(attach_llm_result_details(error, &collected));
    }
    reconcile_missing_output_cap_finish_reason(&mut collected, wire_output_limit);
    Ok(collected)
}

fn partial(error: StreamCollectError) -> LlmCallResult {
    match error {
        StreamCollectError::Provider { partial, .. }
        | StreamCollectError::IdleTimeout { partial, .. }
        | StreamCollectError::SemanticProgressTimeout { partial, .. }
        | StreamCollectError::ProviderWorkDeadline { partial, .. }
        | StreamCollectError::Transport { partial, .. }
        | StreamCollectError::Cancelled { partial } => partial,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn cancellation_retries_late_admission_and_releases_capacity() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let capacity = tokio::sync::Semaphore::new(1);
        let device_capacity = tokio::sync::Semaphore::new(1);
        let user_capacity = tokio::sync::Semaphore::new(1);
        let calls = AtomicUsize::new(0);
        let held = capacity.acquire().await.unwrap();
        let pending = retry_device_cancellation(
            &capacity,
            &device_capacity,
            &user_capacity,
            Duration::ZERO,
            || async {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        );
        tokio::pin!(pending);
        tokio::select! {
            _ = &mut pending => panic!("capacity wait must not discard cancellation"),
            _ = tokio::time::sleep(Duration::from_secs(15)) => {}
        }
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        drop(held);
        assert!(pending.await);
        assert_eq!(calls.swap(0, Ordering::Relaxed), 1);

        let started = tokio::time::Instant::now();
        let result = retry_device_cancellation(
            &capacity,
            &device_capacity,
            &user_capacity,
            Duration::ZERO,
            || async {
                assert_eq!(capacity.available_permits(), 0);
                match calls.fetch_add(1, Ordering::Relaxed) {
                    0 => Err(astra_services::ServiceError::not_found("not committed yet")),
                    1 => Err(astra_services::ServiceError::new(
                        astra_services::ServiceErrorKind::Network,
                        "temporary failure",
                    )),
                    _ => Ok(()),
                }
            },
        );
        tokio::pin!(result);
        tokio::select! {
            _ = &mut result => panic!("the first failure must be retried"),
            _ = tokio::time::sleep(Duration::from_millis(1)) => {}
        }
        assert_eq!(
            capacity.available_permits(),
            1,
            "backoff must not hold capacity"
        );
        assert_eq!(device_capacity.available_permits(), 1);
        assert_eq!(user_capacity.available_permits(), 1);
        assert!(result.await);
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert_eq!(started.elapsed(), Duration::from_millis(1500));

        let calls = AtomicUsize::new(0);
        assert!(
            !retry_device_cancellation(
                &capacity,
                &device_capacity,
                &user_capacity,
                Duration::ZERO,
                || async {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Err(astra_services::ServiceError::conflict("invalid identity"))
                }
            )
            .await
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        assert!(
            !retry_device_cancellation(
                &capacity,
                &device_capacity,
                &user_capacity,
                Duration::ZERO,
                || { std::future::pending() }
            )
            .await
        );
        assert_eq!(
            capacity.available_permits(),
            1,
            "timeout must release capacity"
        );
        assert_eq!(device_capacity.available_permits(), 1);
        assert_eq!(user_capacity.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_device_cancellations_have_bounded_database_work() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        const SESSIONS: usize = 1000;
        const CAPACITY: usize = crate::turn::run_control::CANCELLATION_RETRY_GLOBAL_CONCURRENCY;
        const DEVICE_CAPACITY: usize = CAPACITY / 2;
        let capacity = Arc::new(tokio::sync::Semaphore::new(CAPACITY));
        let device_capacity = Arc::new(tokio::sync::Semaphore::new(DEVICE_CAPACITY));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let saturated = Arc::new(tokio::sync::Notify::new());
        let mut tasks = tokio::task::JoinSet::new();
        for session in 0..SESSIONS {
            let (capacity, device_capacity, active, peak, calls, saturated) = (
                capacity.clone(),
                device_capacity.clone(),
                active.clone(),
                peak.clone(),
                calls.clone(),
                saturated.clone(),
            );
            tasks.spawn(async move {
                let user_capacity = tokio::sync::Semaphore::new(4);
                retry_device_cancellation(
                    &capacity,
                    &device_capacity,
                    &user_capacity,
                    Duration::from_millis(session as u64 % 251),
                    || async {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(current, Ordering::SeqCst);
                        if current == DEVICE_CAPACITY {
                            saturated.notify_one();
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        active.fetch_sub(1, Ordering::SeqCst);
                        Err(astra_services::ServiceError::not_found("not committed"))
                    },
                )
                .await
            });
        }
        tokio::time::timeout(Duration::from_secs(1), saturated.notified())
            .await
            .expect("device cancellation budget must become saturated");
        let other = capacity
            .try_acquire()
            .expect("other cancellation owners retain capacity");
        drop(other);
        while let Some(result) = tasks.join_next().await {
            assert!(!result.unwrap());
        }
        assert_eq!(calls.load(Ordering::SeqCst), SESSIONS * 5);
        assert_eq!(peak.load(Ordering::SeqCst), DEVICE_CAPACITY);
        assert_eq!(active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_user_does_not_queue_other_users_behind_its_cancellations() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let global = Arc::new(tokio::sync::Semaphore::new(32));
        let device = Arc::new(tokio::sync::Semaphore::new(16));
        let slow_user = Arc::new(tokio::sync::Semaphore::new(4));
        let queued = Arc::new(AtomicUsize::new(0));
        let ready = Arc::new(tokio::sync::Notify::new());
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..128 {
            let (global, device, slow_user, queued, ready) = (
                global.clone(),
                device.clone(),
                slow_user.clone(),
                queued.clone(),
                ready.clone(),
            );
            tasks.spawn(async move {
                if queued.fetch_add(1, Ordering::SeqCst) + 1 == 128 {
                    ready.notify_one();
                }
                retry_device_cancellation(&global, &device, &slow_user, Duration::ZERO, || {
                    std::future::pending()
                })
                .await
            });
        }
        ready.notified().await;
        assert_eq!(slow_user.available_permits(), 0);
        assert_eq!(device.available_permits(), 12);

        let healthy_user = tokio::sync::Semaphore::new(4);
        let started = tokio::time::Instant::now();
        assert!(
            tokio::time::timeout(
                Duration::from_millis(1),
                retry_device_cancellation(
                    &global,
                    &device,
                    &healthy_user,
                    Duration::ZERO,
                    || async { Ok(()) },
                ),
            )
            .await
            .expect("another user's healthy cancellation must not wait for the stalled wave")
        );
        assert_eq!(started.elapsed(), Duration::ZERO);

        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        assert_eq!(global.available_permits(), 32);
        assert_eq!(device.available_permits(), 16);
        assert_eq!(slow_user.available_permits(), 4);
    }

    async fn insert_device_cancellation_fixture(
        pool: &astra_core::SharedPool,
        user: &str,
        session: &str,
        attempt: &str,
    ) -> astra_turn_types::runner_inference::RunnerInferenceDispatchGrant {
        use astra_turn_types::runner_inference::{
            RunnerInferenceAttemptIdentity, RunnerInferenceDispatchGrant,
        };

        let identity: RunnerInferenceAttemptIdentity = serde_json::from_value(json!({
            "user_id":user,"scope":{"kind":"run","session_id":session,"run_id":"run","turn":0,"round":0,"operation_id":"main","logical_attempt":0},
            "invocation_id":attempt,"attempt_id":attempt,
            "binding":{"runner_id":"runner","journal_id":"journal","binding_id":"model","binding_revision":1,"profile_revision":1},
            "request":{"artifact_id":"request","sha256":"a".repeat(64),"byte_len":1}
        })).unwrap();
        let grant: RunnerInferenceDispatchGrant = serde_json::from_value(json!({
            "attempt":identity,"grant_id":"grant","process_boot_nonce":"boot",
            "start_before_unix_ms":1,"deadline_unix_ms":4_000_000_000_000u64
        }))
        .unwrap();
        sqlx::query("INSERT INTO agent_sessions (session_id,user_id,status,event_count,project_retention_policy,created_at,updated_at,last_active_at) VALUES (?,?,'active',0,'session',NOW(6),NOW(6),NOW(6))")
            .bind(session).bind(user).execute(pool.get()).await.unwrap();
        sqlx::query("INSERT INTO agent_session_lifecycle_fences (session_id,user_id) VALUES (?,?)")
            .bind(session)
            .bind(user)
            .execute(pool.get())
            .await
            .unwrap();
        sqlx::query("INSERT INTO inference_provider_attempts (attempt_id,invocation_id,user_id,session_id,run_id,attempt_index,provider,admission_token,provider_protocol,provider_wire_hash,provider_wire_bytes,status,usage_status,runner_id,runner_journal_id,runner_grant_json,runner_execution_observed_at) VALUES (?,?,?,?,'run',0,'chatgpt',?,'openai_compatible',?,1,'started','unavailable','runner','journal',?,NOW(6))")
            .bind(attempt).bind(attempt).bind(user).bind(session).bind("a".repeat(32)).bind("b".repeat(64))
            .bind(serde_json::to_string(&grant).unwrap()).execute(pool.get()).await.unwrap();
        grant
    }

    async fn remove_device_cancellation_fixtures(pool: &astra_core::SharedPool, user: &str) {
        for query in [
            "DELETE FROM inference_provider_attempts WHERE user_id=?",
            "DELETE FROM agent_session_lifecycle_fences WHERE user_id=?",
            "DELETE FROM agent_sessions WHERE user_id=?",
        ] {
            sqlx::query(query)
                .bind(user)
                .execute(pool.get())
                .await
                .unwrap();
        }
    }

    async fn observed_device_attempt() -> (
        super::super::super::run_scoped::RunScopedProviderObserver,
        u32,
    ) {
        use super::super::super::run_scoped::RunScopedProviderObserver;
        let authority = super::super::super::durable::DurableInferenceRunAuthority::new(
            1,
            "synthetic-owner",
            0,
            None,
            None,
            None,
        );
        let observer = RunScopedProviderObserver::new(authority);
        let prepared = prepare_streaming_call(
            LlmCall {
                purpose: astra_turn_types::InferencePurpose::RequiredCompaction,
                messages: &[],
                tools: &[],
                cache_capability: None,
                route: route(),
                max_output_tokens: Some(100),
                temperature: None,
                thinking: &ThinkingConfig::ModelDefault,
            },
            RuntimeToolChoice::None,
        )
        .unwrap();
        let index = begin_observed_provider_attempt(Some(&observer), prepared.request.identity())
            .await
            .unwrap()
            .unwrap();
        observer.note_dispatch_started(index);
        (observer, index)
    }

    #[tokio::test]
    #[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
    async fn dropped_device_cancellation_retains_its_slot_until_database_capacity_returns() {
        assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
        let settings = astra_core::MatrixOneSettings::from_env();
        let catalog =
            std::env::var("ASTRA_DATABASE_BOOTSTRAP_CATALOG").unwrap_or_else(|_| "mysql".into());
        astra_services::ensure_core_schema(&settings, &catalog)
            .await
            .unwrap();
        let pool = astra_core::SharedPool::new(&settings).await.unwrap();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let user = format!("device-cancel-{suffix}");
        let session = format!("session-{suffix}");
        let grant = insert_device_cancellation_fixture(&pool, &user, &session, "attempt").await;

        let edges = astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
        let (socket, _receiver) = tokio::sync::mpsc::channel(1);
        let generation = edges.register(&user, "runner", None, None, socket);
        let wake = edges
            .runner_inference_wakeup(&user, "runner", generation)
            .unwrap();
        let mut reservation = edges
            .runner_continuation_waiters
            .reserve(&pool, &user)
            .unwrap();
        reservation.subscribe(&grant.attempt, None).unwrap();
        let held = crate::turn::run_control::cancellation_retry_global_capacity()
            .acquire_many(crate::turn::run_control::CANCELLATION_RETRY_GLOBAL_CONCURRENCY as u32)
            .await
            .unwrap();

        tokio::time::pause();
        drop(DeviceCancellation {
            pool: pool.clone(),
            edges: edges.clone(),
            identity: grant.attempt.clone(),
            reservation: Some(reservation),
            armed: true,
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(15)).await;
        let others = (0..127)
            .map(|_| {
                edges
                    .runner_continuation_waiters
                    .reserve(&pool, &user)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(
            edges
                .runner_continuation_waiters
                .reserve(&pool, &user)
                .is_err()
        );
        tokio::time::resume();
        drop(held);
        tokio::time::timeout(Duration::from_secs(10), wake.notified())
            .await
            .expect("Runner must be woken after cancellation commits");
        let cancelled: i64 = sqlx::query_scalar("SELECT IF(runner_cancel_requested_at IS NULL,0,1) FROM inference_provider_attempts WHERE user_id=? AND attempt_id='attempt'")
            .bind(&user).fetch_one(pool.get()).await.unwrap();
        assert_eq!(cancelled, 1);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if edges
                    .runner_continuation_waiters
                    .reserve(&pool, &user)
                    .is_ok()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("settled cancellation must release its slot");
        drop(others);
        remove_device_cancellation_fixtures(&pool, &user).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
    async fn blocked_user_cancellations_do_not_block_another_users_runner() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
        let settings = astra_core::MatrixOneSettings::from_env();
        let catalog =
            std::env::var("ASTRA_DATABASE_BOOTSTRAP_CATALOG").unwrap_or_else(|_| "mysql".into());
        astra_services::ensure_core_schema(&settings, &catalog)
            .await
            .unwrap();
        let pool = astra_core::SharedPool::new(&settings).await.unwrap();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let slow_user = format!("slow-{suffix}");
        let healthy_user = format!("healthy-{suffix}");
        let mut slow = Vec::new();
        for index in 0..16 {
            let session = format!("slow-{index}-{suffix}");
            let attempt = format!("attempt-{index}");
            let grant =
                insert_device_cancellation_fixture(&pool, &slow_user, &session, &attempt).await;
            slow.push((session, grant));
        }
        let healthy_session = format!("healthy-{suffix}");
        let healthy =
            insert_device_cancellation_fixture(&pool, &healthy_user, &healthy_session, "healthy")
                .await;
        let mut blocked = pool.get().begin().await.unwrap();
        for (session, _) in &slow {
            astra_services::storage::lock_agent_session_write_fence(
                &mut blocked,
                session,
                &slow_user,
            )
            .await
            .unwrap();
        }

        let edges = astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
        let queued = Arc::new(AtomicUsize::new(0));
        let ready = Arc::new(tokio::sync::Notify::new());
        let mut tasks = tokio::task::JoinSet::new();
        let mut capacity = None;
        for (_, grant) in slow {
            let reservation = edges
                .runner_continuation_waiters
                .reserve(&pool, &slow_user)
                .unwrap();
            let user_capacity = reservation.cancellation_capacity();
            capacity = Some(user_capacity.clone());
            let (pool, queued, ready) = (pool.clone(), queued.clone(), ready.clone());
            tasks.spawn(async move {
                let _reservation = reservation;
                if queued.fetch_add(1, Ordering::SeqCst) + 1 == 16 {
                    ready.notify_one();
                }
                retry_device_cancellation(
                    crate::turn::run_control::cancellation_retry_global_capacity(),
                    &DEVICE_CANCELLATION_CAPACITY,
                    &user_capacity,
                    Duration::ZERO,
                    || {
                        astra_services::inference_execution::runner::request_runner_cancellation(
                            &pool,
                            &grant.attempt.user_id,
                            &grant.attempt,
                        )
                    },
                )
                .await
            });
        }
        ready.notified().await;
        assert_eq!(capacity.unwrap().available_permits(), 0);

        let (socket, _receiver) = tokio::sync::mpsc::channel(1);
        let generation = edges.register(&healthy_user, "runner", None, None, socket);
        let wake = edges
            .runner_inference_wakeup(&healthy_user, "runner", generation)
            .unwrap();
        let reservation = edges
            .runner_continuation_waiters
            .reserve(&pool, &healthy_user)
            .unwrap();
        drop(DeviceCancellation {
            pool: pool.clone(),
            edges: edges.clone(),
            identity: healthy.attempt,
            reservation: Some(reservation),
            armed: true,
        });
        tokio::time::timeout(Duration::from_secs(8), wake.notified())
            .await
            .expect("healthy Runner must be woken while the other user's rows remain locked");
        let cancelled: i64 = sqlx::query_scalar("SELECT IF(runner_cancel_requested_at IS NULL,0,1) FROM inference_provider_attempts WHERE user_id=? AND attempt_id='healthy'")
            .bind(&healthy_user).fetch_one(pool.get()).await.unwrap();
        assert_eq!(cancelled, 1);
        let still_blocked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM inference_provider_attempts WHERE user_id=? AND runner_cancel_requested_at IS NULL")
            .bind(&slow_user).fetch_one(pool.get()).await.unwrap();
        assert_eq!(still_blocked, 16);
        blocked.rollback().await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            while let Some(result) = tasks.join_next().await {
                assert!(result.unwrap());
            }
        })
        .await
        .expect("blocked cancellations must complete after their row locks are released");
        remove_device_cancellation_fixtures(&pool, &slow_user).await;
        remove_device_cancellation_fixtures(&pool, &healthy_user).await;
    }

    #[tokio::test(start_paused = true)]
    async fn read_only_device_admission_obeys_work_deadline_and_cancel() {
        use astra_core::ErrorKind;
        let token = tokio_util::sync::CancellationToken::new();
        let cancel = LlmCancel::Token(&token);
        let pending = std::future::pending::<()>;
        let duration = Duration::from_millis(30);
        let start = tokio::time::Instant::now();
        let error = before_device_dispatch(pending(), cancel, duration)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::ProviderDeadline);
        assert_eq!(start.elapsed(), duration);
        let signal = token.clone();
        tokio::spawn(async move { signal.cancel() });
        let error = before_device_dispatch(pending(), cancel, duration)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Cancelled);
        for (cancel, kind) in [
            (cancel, ErrorKind::Cancelled),
            (LlmCancel::None, ErrorKind::ProviderDeadline),
        ] {
            let error = before_device_dispatch(
                async { panic!("expired admission was polled") },
                cancel,
                Duration::ZERO,
            )
            .await
            .unwrap_err();
            assert_eq!(error.kind, kind);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn preview_busy_missing_or_stalled_leaves_time_for_device_admission() {
        use astra_core::ErrorKind;
        let remaining = Duration::from_millis(100);
        for kind in [ErrorKind::ResourceLimit, ErrorKind::StreamTransport] {
            let subscription = async { Err(responses::error(kind, "preview unavailable")) };
            assert!(
                try_device_preview(subscription, LlmCancel::None, remaining)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let start = tokio::time::Instant::now();
        assert!(
            try_device_preview(std::future::pending(), LlmCancel::None, remaining)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(start.elapsed(), Duration::from_millis(10));
        let token = tokio_util::sync::CancellationToken::new();
        token.cancel();
        let cancelled =
            try_device_preview(std::future::pending(), LlmCancel::Token(&token), remaining)
                .await
                .err()
                .unwrap();
        assert_eq!(cancelled.kind, ErrorKind::Cancelled);
    }

    #[test]
    fn admission_failure_preserves_owner_message_code_and_failure_class() {
        for (status, expected) in [
            (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                astra_core::ErrorKind::ServerError,
            ),
            (
                axum::http::StatusCode::FORBIDDEN,
                astra_core::ErrorKind::PolicyDenied,
            ),
            (
                axum::http::StatusCode::UNAUTHORIZED,
                astra_core::ErrorKind::Auth,
            ),
            (
                axum::http::StatusCode::CONFLICT,
                astra_core::ErrorKind::InvalidRequest,
            ),
        ] {
            let error = astra_services::models::device_admission_error((
                status,
                axum::Json(
                    astra_core::ErrorResponse::new("Select this workspace model again from /model")
                        .with_error_code("device_model_source_denied"),
                ),
            ));
            assert_eq!(error.kind, expected);
            assert!(error.message.contains("/model"));
            assert!(
                error
                    .details_json
                    .as_deref()
                    .unwrap()
                    .contains("device_model_source_denied")
            );
        }
        let capacity = readiness_reservation_error(astra_services::ServiceError::new(
            astra_services::ServiceErrorKind::ConflictTransient,
            "capacity",
        ));
        assert_eq!(capacity.kind, astra_core::ErrorKind::ResourceLimit);
        assert!(capacity.message.contains("pending work"));
        assert!(!capacity.message.contains("/model"));
        assert!(
            capacity
                .details_json
                .unwrap()
                .contains("device_inference_capacity")
        );
    }

    #[test]
    fn custody_read_failure_reports_uncertain_delivery_without_suggesting_model_selection() {
        use astra_services::{ServiceError, ServiceErrorKind};
        for (reason, kind) in [
            (
                ServiceErrorKind::NotFound,
                astra_core::ErrorKind::ContractViolation,
            ),
            (
                ServiceErrorKind::Conflict,
                astra_core::ErrorKind::ContractViolation,
            ),
            (
                ServiceErrorKind::Persistence,
                astra_core::ErrorKind::DatabaseError,
            ),
            (ServiceErrorKind::Network, astra_core::ErrorKind::Unknown),
            (ServiceErrorKind::Internal, astra_core::ErrorKind::Unknown),
        ] {
            let failure =
                response_recovery_service_error(ServiceError::new(reason, "private details"));
            assert_eq!(failure.kind, kind);
            assert!(!failure.kind.is_retryable());
            assert!(failure.message.contains("may have run"));
            assert!(!failure.message.contains("/model"));
            assert!(!failure.message.contains("private details"));
            let details: Value =
                serde_json::from_str(failure.details_json.as_ref().unwrap()).unwrap();
            assert_eq!(details["reason"], reason.as_str());
            assert_eq!(details["retry_safety"], "none");
        }
    }

    use astra_turn_types::runner_inference::*;
    fn route() -> LlmExecutionRoute<'static> {
        LlmExecutionRoute {
            usage_attestation: None,
            device_binding: None,
            inference_protocol: Some(LlmProviderProtocol::OpenAiResponses),
            response_scope: Some("00000000-0000-4000-8000-000000000001"),
            subscription: None,
            fixed_temperature: None,
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            model_name: "fixture-model",
            wire_model_name: None,
            api_key: "",
            base_url: "https://api.openai.com/v1",
            provider: "chatgpt",
            header_overrides: None,
            request_body_overrides: None,
            completions_url_override: None,
            request_timeout: None,
        }
    }
    fn response(
        events: Vec<RunnerInferenceProviderEvent>,
        status: RunnerInferenceTransportStatus,
    ) -> RunnerInferenceResponse {
        RunnerInferenceResponse {
            events,
            transport: RunnerInferenceTransportTerminal {
                http_error: None,
                status,
                delivery: RunnerInferenceDeliveryEvidence::ResponseHeaders,
                provider_bytes: 32,
                events_delivered: 1,
            },
        }
    }
    fn terminal(output: Value) -> RunnerInferenceProviderEvent {
        RunnerInferenceProviderEvent::Json(
            json!({"type":"response.completed","response":{"id":"response-fixture","status":"completed","output":output,"usage":{"input_tokens":12,"output_tokens":3,"input_tokens_details":{"cached_tokens":2}}}}),
        )
    }
    fn text_delta(text: &str) -> RunnerInferenceProviderEvent {
        RunnerInferenceProviderEvent::Json(json!({
            "type":"response.output_text.delta", "output_index":0,
            "content_index":0, "delta":text,
        }))
    }

    #[tokio::test]
    async fn device_custody_preserves_qualified_usage_through_run_observer() {
        for status in [
            RunnerInferenceTransportStatus::Complete,
            RunnerInferenceTransportStatus::Transport,
        ] {
            let (observer, index) = observed_device_attempt().await;
            let result = collect_custody_response(
                response(vec![terminal(json!([{"type":"message","role":"assistant","content":[{"type":"output_text","text":"summary"}]}])), RunnerInferenceProviderEvent::Eof], status),
                route(), Instant::now(), CustodyTools::default(), Some(100), None, None,
                Some((&observer, index)),
            ).await;
            let terminal = match &result {
                Ok(result) => provider_attempt_terminal_from_result(result),
                Err(error) => provider_attempt_terminal_from_error(error),
            };
            observer.finish_attempt(index, &terminal).await.unwrap();
            assert_eq!(
                result.is_ok(),
                status == RunnerInferenceTransportStatus::Complete
            );
            let facts = observer.facts();
            let fact = &facts[0];
            assert_eq!(fact.measured_input_tokens, Some(12));
            assert_eq!(fact.observed_input_tokens(), 12);
            assert_eq!(
                fact.qualified_usage.unwrap().to_json(),
                serde_json::json!({
                    "measured_input_tokens":12, "cached_input_tokens":2, "output_tokens":3
                })
            );
        }
    }

    #[tokio::test]
    async fn preview_is_visible_before_custody_and_final_replay_does_not_duplicate_it() {
        let mut preview = DevicePreview::default();
        let first = text_delta("hel");
        let mut updates = Vec::new();
        preview.observe(
            &[RunnerInferenceProgressEvent {
                sequence: 0,
                event: first.clone(),
            }],
            &mut |update| updates.push(update),
        );
        // No terminal exists yet: this proves presentation is incremental.
        assert_eq!(updates, vec![LlmStreamUpdate::Text("hel".into())]);
        let input = response(
            vec![
                first,
                text_delta("lo"),
                terminal(
                    json!([{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]}]),
                ),
                RunnerInferenceProviderEvent::Eof,
            ],
            RunnerInferenceTransportStatus::Complete,
        );
        let output = collect_custody_response(
            input,
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            Some(&mut |update| updates.push(update)),
            Some(preview),
            None,
        )
        .await
        .unwrap();
        assert_eq!(output.full_text, "hello");
        assert_eq!(
            updates,
            vec![
                LlmStreamUpdate::Text("hel".into()),
                LlmStreamUpdate::Text("lo".into())
            ]
        );
    }

    #[tokio::test]
    async fn large_preview_replays_only_the_remaining_output() {
        let chunk = "x".repeat(4096);
        let mut preview = DevicePreview::default();
        let mut events = Vec::new();
        let mut delivered_bytes = 0;
        let mut delivered_chunks = 0;
        for sequence in 0..256 {
            let event = text_delta(&chunk);
            preview.observe(
                &[RunnerInferenceProgressEvent {
                    sequence,
                    event: event.clone(),
                }],
                &mut |update| {
                    if let LlmStreamUpdate::Text(text) = update {
                        delivered_bytes += text.len();
                        delivered_chunks += 1;
                    }
                },
            );
            events.push(event);
        }
        let expected = format!("{}end", chunk.repeat(256));
        events.extend([
            text_delta("end"),
            terminal(json!([{"type":"message","role":"assistant","content":[{"type":"output_text","text":expected}]}])),
            RunnerInferenceProviderEvent::Eof,
        ]);
        let output = collect_custody_response(
            response(events, RunnerInferenceTransportStatus::Complete),
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            Some(&mut |update| {
                if let LlmStreamUpdate::Text(text) = update {
                    delivered_bytes += text.len();
                    delivered_chunks += 1;
                }
            }),
            Some(preview),
            None,
        )
        .await
        .unwrap();
        assert_eq!(output.full_text, expected);
        assert_eq!(delivered_bytes, expected.len());
        assert_eq!(delivered_chunks, 257);
    }

    #[tokio::test]
    async fn preview_decode_mismatch_never_emits_the_custody_suffix() {
        use sha2::Digest;

        let first = text_delta("a");
        let mut preview = DevicePreview::default();
        let mut updates = Vec::new();
        preview.observe(
            &[RunnerInferenceProgressEvent {
                sequence: 0,
                event: first.clone(),
            }],
            &mut |update| updates.push(update),
        );
        // Fault injection: durable events agree but the presented decoding differs.
        preview.update_digest.update(b"different decoding");
        let input = response(
            vec![
                first,
                text_delta("b"),
                terminal(
                    json!([{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ab"}]}]),
                ),
            ],
            RunnerInferenceTransportStatus::Complete,
        );
        let error = collect_custody_response(
            input,
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            Some(&mut |update| updates.push(update)),
            Some(preview),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            error
                .details_json
                .unwrap()
                .contains("device_preview_decode_mismatch")
        );
        assert_eq!(updates, [LlmStreamUpdate::Text("a".into())]);
    }

    #[tokio::test]
    async fn preview_gap_stops_live_display_and_custody_supplies_the_missing_suffix() {
        let mut preview = DevicePreview::default();
        let first = text_delta("a");
        let mut updates = Vec::new();
        preview.observe(
            &[
                RunnerInferenceProgressEvent {
                    sequence: 0,
                    event: first.clone(),
                },
                RunnerInferenceProgressEvent {
                    sequence: 0,
                    event: first.clone(),
                },
                RunnerInferenceProgressEvent {
                    sequence: 2,
                    event: text_delta("c"),
                },
            ],
            &mut |update| updates.push(update),
        );
        assert!(preview.stopped);
        preview.interrupt(&mut |update| updates.push(update));
        assert_eq!(
            updates,
            [
                LlmStreamUpdate::Text("a".into()),
                LlmStreamUpdate::DevicePreviewInterrupted
            ]
        );
        let input = response(
            vec![
                first,
                text_delta("b"),
                text_delta("c"),
                terminal(
                    json!([{"type":"message","role":"assistant","content":[{"type":"output_text","text":"abc"}]}]),
                ),
                RunnerInferenceProviderEvent::Eof,
            ],
            RunnerInferenceTransportStatus::Complete,
        );
        let output = collect_custody_response(
            input,
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            Some(&mut |update| updates.push(update)),
            Some(preview),
            None,
        )
        .await
        .unwrap();
        assert_eq!(output.full_text, "abc");
        assert_eq!(
            updates,
            [
                LlmStreamUpdate::Text("a".into()),
                LlmStreamUpdate::DevicePreviewInterrupted,
                LlmStreamUpdate::Text("b".into()),
                LlmStreamUpdate::Text("c".into())
            ]
        );
    }

    #[tokio::test]
    async fn omitted_tail_warns_before_custody_then_replays_only_the_suffix() {
        let mut preview = DevicePreview::default();
        let suffix = "x".repeat(32 * 1024);
        let text = format!("a{suffix}");
        let first = text_delta("a");
        let mut updates = Vec::new();
        preview.observe(
            &[RunnerInferenceProgressEvent {
                sequence: 0,
                event: first.clone(),
            }],
            &mut |u| updates.push(u),
        );
        preview.observe(&[], &mut |u| updates.push(u));
        preview.interrupt(&mut |u| updates.push(u)); // delayed terminal header closes the relay
        assert_eq!(
            updates,
            [
                LlmStreamUpdate::Text("a".into()),
                LlmStreamUpdate::DevicePreviewInterrupted
            ]
        );
        let retained = response(
            vec![
                first,
                text_delta(&suffix),
                terminal(
                    json!([{"type":"message","role":"assistant","content":[{"type":"output_text","text":text}]}]),
                ),
            ],
            RunnerInferenceTransportStatus::Complete,
        );
        let output = collect_custody_response(
            retained,
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            Some(&mut |u| updates.push(u)),
            Some(preview),
            None,
        )
        .await
        .unwrap();
        assert_eq!(output.full_text, text);
        assert_eq!(updates[2..], [LlmStreamUpdate::Text(suffix)]);
    }

    #[tokio::test]
    async fn custody_size_limit_preserves_the_same_partial_failure_with_or_without_preview() {
        let first = text_delta("partial");
        let mut failures = Vec::new();
        for live in [false, true] {
            let mut updates = Vec::new();
            let mut preview = live.then(DevicePreview::default);
            if let Some(preview) = preview.as_mut() {
                preview.observe(
                    &[RunnerInferenceProgressEvent {
                        sequence: 0,
                        event: first.clone(),
                    }],
                    &mut |update| updates.push(update),
                );
            }
            let error = collect_custody_response(
                response(vec![first.clone()], RunnerInferenceTransportStatus::Limit),
                route(),
                Instant::now(),
                CustodyTools::default(),
                None,
                Some(&mut |update| updates.push(update)),
                preview,
                None,
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("Limit"));
            assert_eq!(updates, [LlmStreamUpdate::Text("partial".into())]);
            failures.push((error.kind, error.details_json));
        }
        assert_eq!(failures[0], failures[1]);
    }

    #[tokio::test]
    async fn custody_tool_rejection_takes_precedence_over_unreplayed_preview() {
        let mut events = vec![
            text_delta("first"),
            RunnerInferenceProviderEvent::Json(json!({
                "type":"response.output_item.added",
                "item":{"id":"item","type":"function_call","name":"not_admitted"},
            })),
            text_delta("later"),
        ];
        let mut preview = DevicePreview::default();
        let progress: Vec<_> = events
            .iter()
            .cloned()
            .enumerate()
            .map(|(sequence, event)| RunnerInferenceProgressEvent {
                sequence: sequence as u64,
                event,
            })
            .collect();
        preview.observe(&progress, &mut |_| {});
        events.push(RunnerInferenceProviderEvent::Eof);
        let error = collect_custody_response(
            response(events, RunnerInferenceTransportStatus::Complete),
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            None,
            Some(preview),
            None,
        )
        .await
        .unwrap_err();
        assert!(error.details_json.unwrap().contains("tool_not_admitted"));
    }

    #[tokio::test]
    async fn preview_cannot_substitute_durable_facts_or_authorize_tools() {
        let mut preview = DevicePreview::default();
        preview.observe(
            &[RunnerInferenceProgressEvent {
                sequence: 0,
                event: text_delta("provisional"),
            }],
            &mut |_| {},
        );
        let input = response(
            vec![text_delta("different"), RunnerInferenceProviderEvent::Eof],
            RunnerInferenceTransportStatus::Complete,
        );
        let error = collect_custody_response(
            input,
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            None,
            Some(preview),
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind, astra_core::ErrorKind::ContractViolation);

        let mut preview = DevicePreview::default();
        let tool = terminal(
            json!([{"type":"function_call","id":"item","call_id":"call","name":"not_admitted","arguments":"{}"}]),
        );
        preview.observe(
            &[RunnerInferenceProgressEvent {
                sequence: 0,
                event: tool.clone(),
            }],
            &mut |_| panic!("tool preview is not an executable callback"),
        );
        preview.interrupt(&mut |_| panic!("a semantic terminal is not an interrupted preview"));
        let input = response(
            vec![tool, RunnerInferenceProviderEvent::Eof],
            RunnerInferenceTransportStatus::Complete,
        );
        let error = collect_custody_response(
            input,
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            None,
            Some(preview),
            None,
        )
        .await
        .unwrap_err();
        assert!(error.details_json.unwrap().contains("tool_not_admitted"));
    }

    #[tokio::test]
    async fn custody_uses_responses_codec_and_stable_connection_scope() {
        let input = response(
            vec![
                terminal(
                    json!([{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]}]),
                ),
                RunnerInferenceProviderEvent::Eof,
            ],
            RunnerInferenceTransportStatus::Complete,
        );
        let output = collect_response(
            input,
            route(),
            Instant::now(),
            CustodyTools::default(),
            Some(100),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(output.full_text, "hello");
        assert_eq!(output.response_id.as_deref(), Some("response-fixture"));
        assert_eq!(
            output.provider_continuation.unwrap()["connection_id"],
            "00000000-0000-4000-8000-000000000001"
        );
        let usage = crate::turn::token_usage::TokenUsage::from_partial_json_map(&output.usage);
        assert_eq!(usage.cached_input_tokens, 2);
        // The provider omitted cache creation. Preserve the measured inclusive
        // input total without inventing a zero creation bucket or fresh count.
        assert!(!output.usage.contains_key("input_tokens"));
        assert!(!output.usage_presence.fresh_input_tokens);
        assert_eq!(output.usage_presence.measured_input_tokens, Some(12));
        assert_eq!(usage.output_tokens, 3);
    }
    #[tokio::test]
    async fn chat_settlement_preserves_attempts_for_rejection_on_both_transports() {
        let messages = [json!({"role":"user","content":"finish"})];
        let tools = [json!({"type":"function","function":{
            "name":"lookup","description":"Lookup","parameters":{"type":"object","properties":{}}
        }})];
        let plan = "I will look it up.";
        let markup = r#"<|tool_call_begin|>functions.lookup:0<|tool_call_argument_begin|>{}<|tool_call_end|>"#;
        for delta in [
            json!({"content":plan,"tool_calls":[{"index":0,"id":"call","type":"function",
                "function":{"name":"lookup","arguments":"{}"}}]}),
            json!({"content":format!("{plan}\n{markup}")}),
        ] {
            let mut chat = route();
            chat.inference_protocol = Some(LlmProviderProtocol::OpenAiCompatible);
            chat.provider = "openai";
            let prepared = prepare_streaming_call(
                LlmCall {
                    purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
                    messages: &messages,
                    tools: &tools,
                    cache_capability: None,
                    route: chat,
                    max_output_tokens: Some(100),
                    temperature: None,
                    thinking: &ThinkingConfig::ModelDefault,
                },
                RuntimeToolChoice::None,
            )
            .unwrap();
            assert!(prepared.authorized_tool_names.is_empty());
            let event = json!({"choices":[{"index":0,"delta":delta,"finish_reason":"tool_calls"}]});
            let http = collect_llm_stream_for_wire_with_declared_names(
                futures_util::stream::iter([Ok(Bytes::from(format!(
                    "data: {event}\n\ndata: [DONE]\n\n"
                )))]),
                prepared.route.model_name,
                Instant::now(),
                None,
                LlmCancel::None,
                stream_idle_timeout(),
                stream_idle_timeout_after_progress(),
                &prepared.authorized_tool_names,
                &prepared.declared_tool_names,
                None,
                None,
            )
            .await
            .unwrap();
            let replay = collect_prepared_custody_response(
                response(
                    vec![
                        RunnerInferenceProviderEvent::Json(event),
                        RunnerInferenceProviderEvent::Done,
                        RunnerInferenceProviderEvent::Eof,
                    ],
                    RunnerInferenceTransportStatus::Complete,
                ),
                prepared,
                Instant::now(),
                None,
                None,
                None,
            )
            .await
            .unwrap();
            for result in [http, replay] {
                assert_eq!(result.full_text.trim(), plan);
                assert!(result.requests_before_filter.is_none());
                let [attempt] = result.tool_calls.as_slice() else {
                    panic!("expected a single rejected attempt")
                };
                assert_eq!(attempt["function"]["name"], "lookup");
                assert_eq!(attempt["function"]["arguments"], "{}");
            }
        }
    }

    #[tokio::test]
    async fn responses_settlement_decodes_declared_calls_without_authorizing_them() {
        let messages = [json!({"role":"user","content":"finish"})];
        let tools = [json!({"type":"function","function":{
            "name":"lookup","description":"Lookup","parameters":{"type":"object","properties":{}}
        }})];
        let prepare = || {
            prepare_streaming_call(
                LlmCall {
                    purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
                    messages: &messages,
                    tools: &tools,
                    cache_capability: None,
                    route: route(),
                    max_output_tokens: Some(100),
                    temperature: None,
                    thinking: &ThinkingConfig::ModelDefault,
                },
                RuntimeToolChoice::None,
            )
            .unwrap()
        };
        let prepared = prepare();
        assert!(prepared.authorized_tool_names.is_empty());
        let output = |name: &str| {
            terminal(json!([
                {"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]},
                {"type":"function_call","id":"item","call_id":"call","name":name,"arguments":"{}"}
            ]))
        };
        let RunnerInferenceProviderEvent::Json(event) = output("lookup") else {
            unreachable!()
        };
        let http = responses::collect_stream(
            futures_util::stream::iter([Ok(Bytes::from(format!("data: {event}\n\n")))]),
            None,
            &prepared.route,
            responses::StreamSource::Http,
            &prepared.declared_tool_names,
            LlmCancel::None,
            None,
            Instant::now(),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(http.full_text, "done");
        assert_eq!(http.tool_calls[0]["function"]["name"], "lookup");
        for name in ["lookup", "undeclared"] {
            let replay = collect_prepared_custody_response(
                response(
                    vec![output(name), RunnerInferenceProviderEvent::Eof],
                    RunnerInferenceTransportStatus::Complete,
                ),
                prepare(),
                Instant::now(),
                None,
                None,
                None,
            )
            .await;
            if name == "lookup" {
                let replay = replay.unwrap();
                assert_eq!(replay.full_text, http.full_text);
                assert_eq!(replay.tool_calls, http.tool_calls);
            } else {
                assert!(
                    replay
                        .unwrap_err()
                        .details_json
                        .unwrap()
                        .contains("tool_not_admitted")
                );
            }
        }
    }

    #[tokio::test]
    async fn framing_completion_never_authorizes_an_unadvertised_tool() {
        let input = response(
            vec![terminal(
                json!([{"type":"function_call","id":"item","call_id":"call","name":"not_admitted","arguments":"{}"}]),
            )],
            RunnerInferenceTransportStatus::Complete,
        );
        let failure = collect_response(
            input,
            route(),
            Instant::now(),
            CustodyTools::default(),
            Some(100),
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(failure.details_json.unwrap().contains("tool_not_admitted"));
    }
    #[tokio::test]
    async fn device_http_errors_use_the_provider_classification_and_safe_details() {
        use astra_core::ErrorKind;
        for (status, code, kind) in [
            (401, None, ErrorKind::Auth),
            (
                403,
                Some("subscription_sharing_user_not_eligible"),
                ErrorKind::ProviderForbidden,
            ),
            (403, None, ErrorKind::ProviderForbidden),
            (403, Some("permission_denied"), ErrorKind::ProviderForbidden),
            (403, Some("invalid_api_key"), ErrorKind::Auth),
            (
                403,
                Some("insufficient_quota"),
                ErrorKind::ProviderQuotaExhausted,
            ),
            (
                429,
                Some("insufficient_quota"),
                ErrorKind::ProviderQuotaExhausted,
            ),
            (429, None, ErrorKind::RateLimit),
        ] {
            let mut input = response(vec![], RunnerInferenceTransportStatus::HttpError);
            input.transport.http_error = serde_json::from_value(
                json!({"status":status, "code":code, "request_id":"req_0123456789abcdef"}),
            )
            .unwrap();
            let (observer, index) = observed_device_attempt().await;
            let error = collect_response(
                input,
                route(),
                Instant::now(),
                CustodyTools::default(),
                None,
                None,
                Some((&observer, index)),
            )
            .await
            .expect_err("provider rejected the request");
            let facts = observer.facts();
            assert_eq!(facts[0].http_status, Some(status));
            assert_eq!(
                facts[0].upstream_request_id.as_deref(),
                Some("req_0123456789abcdef")
            );
            assert_eq!(error.kind, kind);
            let details: Value = serde_json::from_str(&error.details_json.unwrap()).unwrap();
            assert_eq!(details["request_id"], "req_0123456789abcdef");
            assert_eq!(details["http_status"], status);
            assert_eq!(details["code"].as_str(), code);
        }
    }
    #[tokio::test]
    async fn cancellation_retains_observed_provider_rejection_details() {
        for (status, kind) in [
            (
                RunnerInferenceTransportStatus::Cancelled,
                astra_core::ErrorKind::Cancelled,
            ),
            (
                RunnerInferenceTransportStatus::Deadline,
                astra_core::ErrorKind::ProviderDeadline,
            ),
        ] {
            let mut input = response(vec![], status);
            input.transport.http_error =
                Some(astra_core::error_kind::ProviderHttpEvidence::from_response(
                    403,
                    None,
                    Some("req_0123456789abcdef".into()),
                ));
            let error = collect_response(
                input,
                route(),
                Instant::now(),
                CustodyTools::default(),
                None,
                None,
                None,
            )
            .await
            .unwrap_err();
            assert_eq!(error.kind, kind);
            let details: Value = serde_json::from_str(&error.details_json.unwrap()).unwrap();
            assert_eq!(details["http_status"], 403);
            assert_eq!(details["request_id"], "req_0123456789abcdef");
        }
    }

    #[tokio::test]
    async fn device_rejection_without_http_evidence_is_a_contract_error() {
        let input = response(vec![], RunnerInferenceTransportStatus::HttpError);
        let error = collect_response(
            input,
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind, astra_core::ErrorKind::ContractViolation);
    }
    #[tokio::test]
    async fn runner_stream_evidence_survives_terminal_projection_without_http_status() {
        use RunnerInferenceDeliveryEvidence::{MayHaveDispatched, ResponseHeaders};
        use RunnerInferenceTransportStatus::{Complete, Deadline, Protocol};
        for (events, status, delivery, bytes) in [
            (vec![], Deadline, MayHaveDispatched, 0),
            (vec![], Deadline, ResponseHeaders, 0),
            (vec![], Deadline, ResponseHeaders, 32),
            (vec![], Protocol, ResponseHeaders, 32),
            (
                vec![RunnerInferenceProviderEvent::Eof],
                Complete,
                ResponseHeaders,
                0,
            ),
        ] {
            let mut input = response(events, status);
            input.transport.provider_bytes = bytes;
            input.transport.delivery = delivery;
            input.transport.events_delivered = input.events.len() as u64;
            let error = collect_response(
                input,
                route(),
                Instant::now(),
                CustodyTools::default(),
                None,
                None,
                None,
            )
            .await
            .unwrap_err();
            let mut details: Value =
                serde_json::from_str(error.details_json.as_deref().unwrap_or("{}")).unwrap();
            let observed = delivery == ResponseHeaders;
            assert_eq!(details["provider_response_observed"] == true, observed);
            let block = if bytes == 0 {
                "missing_recovery_evidence"
            } else {
                "output_or_uncertain_delivery"
            };
            if error.kind.allows_provider_recovery() {
                details["recovery_block"] = json!(block);
            }
            let error = error.with_details_json(details.to_string());
            let metadata = astra_services::models::ModelErrorMetadata::from_error(&error).unwrap();
            metadata.validate().unwrap();
            let fields = metadata.wire_fields();
            assert_eq!(
                fields["source"],
                if observed {
                    "provider_response"
                } else {
                    "provider_recovery"
                }
            );
            if bytes == 0 && status == Deadline {
                assert!(!fields.contains_key("stream_delivery"));
            } else {
                assert_eq!(fields["stream_delivery"], "unverified_frame");
            }
            assert!(!fields.contains_key("provider_http_status"));
            if status == Deadline {
                assert_eq!(fields["recovery_block"], block);
            }
        }
    }

    #[tokio::test]
    async fn runner_replay_cannot_prove_original_frame_boundaries() {
        use RunnerInferenceTransportStatus::{Complete, Deadline};
        use astra_core::sse_blocks::{SseBlankLineUtf8Buf, SseJsonEvent, validated_sse_event};

        let reasoning =
            "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"thinking\"}\n\n";
        for (raw, status, kind) in [
            (
                format!("{reasoning}data: {{\"type\":\"response.output_item.added\""),
                Deadline,
                astra_core::ErrorKind::ProviderDeadline,
            ),
            (
                format!("event: response.output_text.delta\n{reasoning}"),
                Complete,
                astra_core::ErrorKind::StreamTransport,
            ),
        ] {
            // Use the Runner's framing primitives. Both inputs retain exactly
            // the same JSON, even though one also has a transport EOF.
            let mut frames = SseBlankLineUtf8Buf::new();
            let mut bytes = raw.as_bytes();
            let block = frames.next_frame(&mut bytes, None).unwrap().unwrap();
            let Some(SseJsonEvent::Data(event)) = validated_sse_event(&block).unwrap() else {
                panic!("expected reasoning event");
            };
            assert!(frames.next_frame(&mut bytes, None).unwrap().is_none());
            assert_eq!(frames.buffered_bytes() > 0, status == Deadline);
            let mut events = vec![RunnerInferenceProviderEvent::Json(event)];
            if status == Complete {
                events.push(RunnerInferenceProviderEvent::Eof);
            }
            let error = collect_response(
                response(events, status),
                route(),
                Instant::now(),
                CustodyTools::default(),
                None,
                None,
                None,
            )
            .await
            .unwrap_err();
            assert_eq!(error.kind, kind);
            let details: Value =
                serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
            assert_eq!(details["partial_reasoning"], "thinking");
            assert_eq!(details["stream_before_output"], false);
            assert_eq!(details["stream_delivery"], "unverified_frame");
        }
    }

    #[tokio::test]
    async fn runner_deadline_preserves_unfinished_tool_selection_after_reasoning() {
        let input = response(
            vec![
                RunnerInferenceProviderEvent::Json(
                    json!({"type":"response.reasoning_summary_text.delta","delta":"thinking"}),
                ),
                RunnerInferenceProviderEvent::Json(
                    json!({"type":"response.output_item.added","item":{"type":"function_call","name":"lookup","id":"item"}}),
                ),
            ],
            RunnerInferenceTransportStatus::Deadline,
        );
        let error = collect_response(
            input,
            route(),
            Instant::now(),
            CustodyTools {
                declared: HashSet::from(["lookup".into()]),
                authorized: HashSet::from(["lookup".into()]),
            },
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind, astra_core::ErrorKind::ProviderDeadline);
        let details: Value = serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
        assert_eq!(details["partial_reasoning"], "thinking");
        assert_eq!(details["tool_calls"], json!([]));
        assert_eq!(details["stream_before_output"], false);
        let fields = astra_services::models::ModelErrorMetadata::from_error(&error)
            .unwrap()
            .wire_fields();
        assert_eq!(fields["stream_delivery"], "tool_selection");
        assert!(!fields.contains_key("stream_failure_reason"));
        assert!(!fields.contains_key("provider_http_status"));
    }

    #[tokio::test]
    async fn provider_eof_without_response_completed_is_not_success() {
        let input = response(
            vec![RunnerInferenceProviderEvent::Eof],
            RunnerInferenceTransportStatus::Complete,
        );
        assert!(
            collect_response(
                input,
                route(),
                Instant::now(),
                CustodyTools::default(),
                None,
                None,
                None
            )
            .await
            .is_err()
        );
    }
    #[tokio::test]
    async fn completed_response_after_an_eof_is_a_contract_error() {
        let input = response(
            vec![RunnerInferenceProviderEvent::Eof, terminal(json!([]))],
            RunnerInferenceTransportStatus::Complete,
        );
        let failure = collect_response(
            input,
            route(),
            Instant::now(),
            CustodyTools::default(),
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(failure.kind, astra_core::ErrorKind::ContractViolation);
    }
    #[tokio::test]
    async fn device_route_cannot_fall_through_to_server_http() {
        use std::num::{NonZeroU32, NonZeroU64};
        let id = |value: &str| RunnerInferenceId::new(value.to_owned()).unwrap();
        let binding = astra_services::runner_model_bindings::ResolvedRunnerModelBinding {
            user_id: "owner".into(),
            publication_revision: 1,
            process_boot_nonce: id("boot"),
            socket: astra_services::runner_model_bindings::RunnerInferenceSocket {
                connection_id: "synthetic-socket".into(),
                relay_origin: None,
            },
            definition: RunnerInferenceBindingDefinition {
                identity: RunnerInferenceBindingIdentity {
                    runner_id: id("runner"),
                    journal_id: id("journal"),
                    binding_id: id("binding"),
                    binding_revision: NonZeroU64::new(1).unwrap(),
                    profile_revision: NonZeroU64::new(1).unwrap(),
                },
                display_name: RunnerInferenceModelName::new("fixture-model").unwrap(),
                model_name: RunnerInferenceModelName::new("fixture-model").unwrap(),
                protocol: RunnerInferenceProtocol::OpenAiResponses,
                source: RunnerInferenceSource::Chatgpt {
                    connection_ref: id("00000000-0000-4000-8000-000000000001"),
                    authorization_revision: NonZeroU64::new(1).unwrap(),
                    native_context: astra_turn_types::runner_inference::RunnerNativeContext {
                        session_id: RunnerInferenceId::new("platform-session").unwrap(),
                        workspace_id: RunnerInferenceId::new("workspace").unwrap(),
                        role_candidate: None,
                    },
                },
                context_window: NonZeroU32::new(4096).unwrap(),
                max_output_tokens: NonZeroU32::new(128).unwrap(),
                supported_reasoning_efforts: Vec::new(),
            },
        };
        let mut route = route();
        route.device_binding = Some(&binding);
        let messages = [json!({"role":"user","content":"hello"})];
        let prepared = prepare_streaming_call(
            LlmCall {
                purpose: astra_turn_types::InferencePurpose::PrimaryAgent,
                messages: &messages,
                tools: &[],
                cache_capability: None,
                route,
                max_output_tokens: Some(128),
                temperature: None,
                thinking: &ThinkingConfig::ModelDefault,
            },
            RuntimeToolChoice::None,
        )
        .unwrap();
        let failure = call_prepared_llm_attempts(
            prepared,
            LlmCancel::None,
            None,
            None,
            Some(Duration::from_secs(1)),
        )
        .await
        .unwrap_err();
        assert!(
            failure
                .details_json
                .unwrap()
                .contains("device_inference_owner_missing")
        );
    }
}
