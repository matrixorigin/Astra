//! Bounded inference control/transfer worker for one authenticated connection.
//! All execution state stays in the services ledger. The only local buffers are
//! disposable transport assemblies; losing them never acknowledges custody.

use std::{collections::HashMap, time::Duration};

use astra_core::SharedPool;
use astra_server_types::{
    edge_connection_pool::EdgeConnectionPool,
    edge_ws_protocol::{EdgeClientMessage, EdgeServerMessage},
};
use astra_services::{
    inference_execution::runner::*,
    runner_model_bindings::*,
    service_error::{ServiceError, ServiceErrorKind},
};
use astra_turn_types::runner_inference::*;
use sha2::{Digest, Sha256};
use tokio::sync::{Semaphore, SemaphorePermit, mpsc};

pub(super) const CONTROL_CAPACITY: usize = 32;
const WINDOW_BYTES: usize = 8 * RUNNER_INFERENCE_CHUNK_BYTES;
const MAX_CONNECTION_TRANSFERS: usize = RUNNER_INFERENCE_MAX_TRANSFERS;
/// One authenticated identity check per attempt is enough for the disposable
/// progress stream. Keep the connection-local cache bounded; terminal custody
/// does not depend on this cache and remains recoverable after eviction.
const MAX_CONNECTION_PROGRESS_ATTEMPTS: usize = 128;
// Global request/response body reservation; queued chunks add at most the
// bounded transport channel window. No unbounded per-connection body inventory.
static TRANSFER_KIB: Semaphore = Semaphore::const_new(65 * 1024);
// Keep room for one maximum-size completed result. Starting a request must
// not consume the space needed to release a different Runner's result.
const SMALL_RESPONSE_RESERVE_KIB: u32 = 1024;
const RESPONSE_RESERVE_KIB: u32 =
    (RUNNER_INFERENCE_ARTIFACT_BYTES / 1024) as u32 + SMALL_RESPONSE_RESERVE_KIB;

fn reserve_request(semaphore: &Semaphore, size: usize) -> Option<SemaphorePermit<'_>> {
    if size > RUNNER_INFERENCE_ARTIFACT_BYTES {
        return None;
    }
    let needed = size.div_ceil(1024) as u32;
    let mut permit = semaphore
        .try_acquire_many(needed + RESPONSE_RESERVE_KIB)
        .ok()?;
    // Dropping the extra permits keeps the reserve available to responses.
    permit.split(needed as usize)
}

struct ResponseAssembly {
    header: RunnerInferenceTerminalTransfer,
    bytes: Vec<u8>,
    credited_through: usize,
    updated: tokio::time::Instant,
    _reservation: SemaphorePermit<'static>,
}

struct RequestTransfer {
    bytes: Vec<u8>,
    offset: usize,
    updated: tokio::time::Instant,
    _reservation: SemaphorePermit<'static>,
}

#[derive(Default)]
struct TransportBuffers {
    responses: HashMap<RunnerInferenceId, ResponseAssembly>,
    requests: HashMap<RunnerInferenceId, RequestTransfer>,
}

fn request_credit_end(
    sent: usize,
    next_offset: u32,
    credit_bytes: u32,
    total: usize,
) -> Result<usize, RunnerInferenceRejection> {
    if next_offset as usize > sent || credit_bytes == 0 || credit_bytes as usize > WINDOW_BYTES {
        return Err(RunnerInferenceRejection::InvalidEvidence);
    }
    Ok((next_offset as usize + credit_bytes as usize).min(total))
}

fn next_request_chunk(
    text: &str,
    offset: usize,
    through: usize,
) -> Option<(usize, RunnerInferenceChunkData)> {
    let mut end = (offset + RUNNER_INFERENCE_CHUNK_BYTES).min(through);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    if end == offset {
        return None;
    }
    RunnerInferenceChunkData::new(text[offset..end].to_owned())
        .ok()
        .map(|data| (end, data))
}

fn valid_response(response: &RunnerInferenceResponse, terminal: InferenceTerminalStatus) -> bool {
    response.events.len() <= 131_072
        && (terminal != InferenceTerminalStatus::Succeeded
            || response.transport.status == RunnerInferenceTransportStatus::Complete)
        && match &response.transport.http_error {
            Some(evidence) => {
                response.events.is_empty()
                    && response.transport.delivery
                        == RunnerInferenceDeliveryEvidence::ResponseHeaders
                    && (100..1000).contains(&evidence.status)
                    && !(200..300).contains(&evidence.status)
                    && matches!(
                        response.transport.status,
                        RunnerInferenceTransportStatus::HttpError
                            | RunnerInferenceTransportStatus::Cancelled
                            | RunnerInferenceTransportStatus::Deadline
                    )
                    && terminal == InferenceTerminalStatus::Failed
            }
            None => response.transport.status != RunnerInferenceTransportStatus::HttpError,
        }
}

impl ResponseAssembly {
    fn reserve<'a>(
        header: &RunnerInferenceTerminalTransfer,
        semaphore: &'a Semaphore,
    ) -> Result<SemaphorePermit<'a>, RunnerInferenceRejection> {
        header
            .terminal
            .validate_wire_bounds()
            .map_err(|_| RunnerInferenceRejection::InvalidEvidence)?;
        let size = header.response_bytes.get() as usize;
        if size > RUNNER_INFERENCE_ARTIFACT_BYTES {
            return Err(RunnerInferenceRejection::CapacityUnavailable);
        }
        let needed = size.div_ceil(1024) as u32;
        let reserve = if needed > SMALL_RESPONSE_RESERVE_KIB {
            SMALL_RESPONSE_RESERVE_KIB
        } else {
            0
        };
        let mut permit = semaphore
            .try_acquire_many(needed + reserve)
            .map_err(|_| RunnerInferenceRejection::CapacityUnavailable)?;
        if reserve == 0 {
            Ok(permit)
        } else {
            Ok(permit
                .split(needed as usize)
                .expect("reserved response permits"))
        }
    }

    fn new(header: RunnerInferenceTerminalTransfer, reservation: SemaphorePermit<'static>) -> Self {
        let size = header.response_bytes.get() as usize;
        Self {
            header,
            bytes: Vec::with_capacity(size),
            credited_through: size.min(WINDOW_BYTES),
            updated: tokio::time::Instant::now(),
            _reservation: reservation,
        }
    }

    fn append(
        &mut self,
        chunk: &RunnerInferencePayloadChunk,
    ) -> Result<bool, RunnerInferenceRejection> {
        let offset = chunk.offset as usize;
        let data = chunk.data.as_bytes();
        let end = offset
            .checked_add(data.len())
            .ok_or(RunnerInferenceRejection::InvalidEvidence)?;
        if offset < self.bytes.len() {
            if self.bytes.get(offset..end) != Some(data) {
                return Err(RunnerInferenceRejection::InvalidEvidence);
            }
            return Ok(false);
        }
        if offset != self.bytes.len()
            || end > self.credited_through
            || end > self.header.response_bytes.get() as usize
        {
            return Err(RunnerInferenceRejection::InvalidEvidence);
        }
        self.bytes.extend_from_slice(data);
        self.updated = tokio::time::Instant::now();
        Ok(self.bytes.len() == self.header.response_bytes.get() as usize)
    }

    fn credit(&mut self, generation: u64) -> EdgeServerMessage {
        self.credited_through =
            (self.bytes.len() + WINDOW_BYTES).min(self.header.response_bytes.get() as usize);
        EdgeServerMessage::InferenceResponseCredit {
            attempt_id: self.header.attempt.attempt_id.clone(),
            delivery_generation: generation,
            next_offset: self.bytes.len() as u32,
            credit_bytes: (self.credited_through - self.bytes.len()) as u32,
        }
    }
}

fn rejection(error: &ServiceError) -> RunnerInferenceRejection {
    match error.kind {
        ServiceErrorKind::Persistence | ServiceErrorKind::Network | ServiceErrorKind::Internal => {
            RunnerInferenceRejection::StorageUnavailable
        }
        ServiceErrorKind::Conflict | ServiceErrorKind::ConflictTransient => {
            RunnerInferenceRejection::PublicationConflict
        }
        _ => RunnerInferenceRejection::InvalidEvidence,
    }
}

async fn terminal_rejection(
    db: &SharedPool,
    connection: &AuthenticatedRunnerConnection,
    generation: u64,
    transfer: &RunnerInferenceTerminalTransfer,
    reason: RunnerInferenceRejection,
) -> EdgeServerMessage {
    let reason = if reason == RunnerInferenceRejection::CapacityUnavailable {
        reason
    } else {
        match retired_runner_terminal(db, connection, &transfer.attempt, &transfer.terminal_sha256)
            .await
        {
            Ok(Some(receipt)) => {
                return EdgeServerMessage::InferenceTerminalRetired {
                    receipt: Box::new(receipt),
                    delivery_generation: generation,
                };
            }
            Ok(None) => reason,
            Err(error) => rejection(&error),
        }
    };
    EdgeServerMessage::InferenceRejected {
        attempt_id: Some(transfer.attempt.attempt_id.clone()),
        reason,
    }
}

async fn send(
    pool: &EdgeConnectionPool,
    connection: &AuthenticatedRunnerConnection,
    generation: u64,
    message: EdgeServerMessage,
) -> bool {
    matches!(
        tokio::time::timeout(
            Duration::from_secs(3),
            pool.send_runner_inference_message(
                &connection.user_id,
                connection.runner_id.as_str(),
                generation,
                message
            )
        )
        .await,
        Ok(Ok(()))
    )
}

/// Cheap ingress check before queueing, including current-socket generation.
/// It intentionally grants no durable authority; the worker/service checks that.
pub(super) fn validate_ingress(
    message: &EdgeClientMessage,
    user: &str,
    runner: &str,
    generation: u64,
) -> bool {
    let matches_identity = |identity: &RunnerInferenceAttemptIdentity| {
        identity.user_id == user
            && identity.binding.runner_id.as_str() == runner
            && identity.scope.session_id().is_some_and(|id| id.len() <= 64)
            && identity.scope.run_id().is_none_or(|id| id.len() <= 64)
            && identity.scope.operation_id().len() <= 64
    };
    match message {
        EdgeClientMessage::InferenceHello { .. } => true,
        EdgeClientMessage::InferenceBindingPublish { publication } => {
            publication.change.identity().runner_id.as_str() == runner
        }
        EdgeClientMessage::InferenceStartEvidence {
            grant,
            delivery_generation,
            ..
        }
        | EdgeClientMessage::InferenceCapacityRetired {
            grant,
            delivery_generation,
            ..
        } => *delivery_generation == generation && matches_identity(&grant.attempt),
        EdgeClientMessage::InferenceProgress {
            progress,
            delivery_generation,
        } => {
            *delivery_generation == generation
                && matches_identity(&progress.attempt)
                && progress.validate_wire_bounds().is_ok()
        }
        EdgeClientMessage::InferenceTerminal {
            transfer,
            delivery_generation,
        } => {
            *delivery_generation == generation
                && matches_identity(&transfer.attempt)
                && transfer.terminal.validate_wire_bounds().is_ok()
                && transfer.response_bytes.get() as usize <= RUNNER_INFERENCE_ARTIFACT_BYTES
        }
        EdgeClientMessage::InferenceResponseChunk {
            delivery_generation,
            ..
        }
        | EdgeClientMessage::InferenceRequestCredit {
            delivery_generation,
            ..
        } => *delivery_generation == generation,
        _ => false,
    }
}

/// Scan local durable demand immediately across pages; idle sockets do not consume page slots.
pub(in crate::server) fn spawn_recovery(
    db: SharedPool,
    pool: EdgeConnectionPool,
    cancel: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let pool_id = pool.inference_pool_id().to_string();
    tokio::spawn(async move {
        loop {
            if pool.has_local_inference_connection() {
                let mut after = None;
                loop {
                    let result = tokio::select! {
                        _ = cancel.cancelled() => return,
                        result = pending_runner_owners(&db, &pool_id, after.as_ref()) => result,
                    };
                    let page = match result {
                        Ok(page) => page,
                        Err(error) => {
                            tracing::debug!(kind = ?error.kind, "Runner inference recovery scan failed");
                            break;
                        }
                    };
                    for (runner, user) in &page {
                        pool.notify_runner_inference(user, runner);
                    }
                    if page.len() < RECOVERY_OWNER_BATCH {
                        break;
                    }
                    after = page.into_iter().last();
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    })
}

type Admissions = tokio::task::JoinSet<(Option<RunnerDeliveryClaim>, SemaphorePermit<'static>)>;

pub(super) async fn run(
    db: Option<SharedPool>,
    models: std::sync::Arc<dyn astra_services::ModelService>,
    pool: EdgeConnectionPool,
    connection: AuthenticatedRunnerConnection,
    generation: u64,
    mut receiver: mpsc::Receiver<EdgeClientMessage>,
) {
    let Some(wakeup) = pool.runner_inference_wakeup(
        &connection.user_id,
        connection.runner_id.as_str(),
        generation,
    ) else {
        return;
    };
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut admissions = Admissions::new();
    let mut negotiated = false;
    let mut buffers = TransportBuffers::default();
    let mut progress_attempts = HashMap::<String, RunnerInferenceAttemptIdentity>::new();
    loop {
        if !pool.is_current_inference_connection(
            &connection.user_id,
            connection.runner_id.as_str(),
            generation,
        ) {
            break;
        }
        // Use fair polling: a continuously readable progress channel must
        // not starve dispatch/cancellation wakeups or terminal maintenance.
        tokio::select! {
            message = receiver.recv() => {
                let Some(message) = message else { break; };
                if !validate_ingress(&message, &connection.user_id, connection.runner_id.as_str(), generation) { break; }
                let Some(db) = db.as_ref() else {
                    if !send(&pool, &connection, generation, EdgeServerMessage::InferenceHelloAck {
                        negotiation: RunnerInferenceNegotiation::Unavailable { reason: RunnerInferenceRejection::InferenceUnsupported }
                    }).await { break; }
                    continue;
                };
                let wake_delivery = matches!(message, EdgeClientMessage::InferenceHello { .. } | EdgeClientMessage::InferenceBindingPublish { .. });
                let response = handle_message(
                    db,
                    &pool,
                    &connection,
                    generation,
                    &mut negotiated,
                    &mut buffers,
                    &mut progress_attempts,
                    message,
                ).await;
                if let Some(response) = response {
                    if !send(&pool, &connection, generation, response).await { break; }
                }
                if negotiated && wake_delivery { wakeup.notify_one(); }
            }
            _ = wakeup.notified(), if negotiated => {
                if let Some(db) = db.as_ref() { schedule_deliveries(db, &models, &pool, &connection, generation, &mut buffers.requests, &mut admissions).await; }
            }
            result = admissions.join_next(), if !admissions.is_empty() => {
                if let Some(Ok((Some(claim), permit))) = result && let Some(db) = db.as_ref() {
                    deliver_claim(db, &pool, &connection, generation, &mut buffers.requests, claim, Some(permit)).await;
                }
            }
            _ = interval.tick() => {
                let expired_responses = buffers.responses.iter()
                    .filter(|(_, assembly)| assembly.updated.elapsed() >= Duration::from_secs(30))
                    .map(|(attempt_id, _)| attempt_id.clone())
                    .collect::<Vec<_>>();
                for attempt_id in expired_responses {
                    buffers.responses.remove(&attempt_id);
                    if !send(&pool, &connection, generation, EdgeServerMessage::InferenceRejected {
                        attempt_id: Some(attempt_id),
                        reason: RunnerInferenceRejection::CapacityUnavailable,
                    }).await {
                        return;
                    }
                }
                buffers.requests.retain(|_, transfer| transfer.updated.elapsed() < Duration::from_secs(30));
            }
        }
    }
    // Delivery cancellation loses only a transport claim, never the grant or
    // Runner result authority. Durable reconciliation will replay exact facts.
}

async fn handle_message(
    db: &SharedPool,
    pool: &EdgeConnectionPool,
    connection: &AuthenticatedRunnerConnection,
    generation: u64,
    negotiated: &mut bool,
    buffers: &mut TransportBuffers,
    progress_attempts: &mut HashMap<String, RunnerInferenceAttemptIdentity>,
    message: EdgeClientMessage,
) -> Option<EdgeServerMessage> {
    if !*negotiated
        && !matches!(
            message,
            EdgeClientMessage::InferenceHello { .. }
                | EdgeClientMessage::InferenceBindingPublish { .. }
        )
    {
        return Some(EdgeServerMessage::InferenceRejected {
            attempt_id: None,
            reason: RunnerInferenceRejection::InferenceUnsupported,
        });
    }
    let TransportBuffers {
        responses: transfers,
        requests,
    } = buffers;
    match message {
        EdgeClientMessage::InferenceHello {
            protocol_version,
            journal_id,
            process_boot_nonce,
        } => {
            let negotiation = match enroll_runner_inference(
                db,
                connection,
                &pool.inference_pool_id().to_string(),
                protocol_version,
                &journal_id,
                &process_boot_nonce,
            )
            .await
            {
                Ok(()) => {
                    *negotiated = true;
                    pool.mark_inference_enrolled(
                        &connection.user_id,
                        connection.runner_id.as_str(),
                        generation,
                    );
                    // A repeated hello is a new logical transport session from
                    // the protocol's point of view. Do not carry identity
                    // authorizations across that boundary.
                    progress_attempts.clear();
                    RunnerInferenceNegotiation::accepted(
                        protocol_version,
                        generation,
                        chrono::Utc::now().timestamp_millis().max(0) as u64,
                    )
                }
                Err(error) => RunnerInferenceNegotiation::Unavailable {
                    reason: if protocol_version != RUNNER_INFERENCE_PROTOCOL_VERSION {
                        RunnerInferenceRejection::ProtocolVersionUnsupported
                    } else {
                        rejection(&error)
                    },
                },
            };
            Some(EdgeServerMessage::InferenceHelloAck { negotiation })
        }
        EdgeClientMessage::InferenceBindingPublish { publication } => {
            let checked = pool.validate_runner_inference_publication(
                &connection.user_id,
                connection.runner_id.as_str(),
                generation,
                &publication,
            );
            let result = match checked {
                Err(reason) => Err(reason),
                Ok(()) if !*negotiated => Err(RunnerInferenceRejection::InferenceUnsupported),
                Ok(()) => publish_runner_binding(db, connection, &publication)
                    .await
                    .map_err(|error| rejection(&error)),
            };
            Some(match result {
                Ok(receipt) => EdgeServerMessage::InferenceBindingAck { receipt },
                Err(reason) => EdgeServerMessage::InferenceBindingRejected {
                    rejection: RunnerInferenceBindingRejection {
                        operation_id: publication.operation_id.clone(),
                        reason,
                    },
                },
            })
        }
        EdgeClientMessage::InferenceStartEvidence {
            grant, evidence, ..
        } => match record_runner_start_evidence(db, connection, &grant, evidence).await {
            Ok(observed_until) => {
                if matches!(
                    evidence,
                    RunnerInferenceStartEvidence::ExecutionActive
                        | RunnerInferenceStartEvidence::ExecutionEndedWithoutTerminal
                ) {
                    let socket = pool.inference_socket_disconnect(
                        &connection.user_id,
                        connection.runner_id.as_str(),
                        &connection.edge_id,
                    );
                    pool.runner_continuation_waiters
                        .note_local_execution(&grant.attempt, observed_until.zip(socket));
                }
                if evidence == RunnerInferenceStartEvidence::ExecutionEndedWithoutTerminal {
                    progress_attempts.remove(grant.attempt.attempt_id.as_str());
                }
                None
            }
            Err(error) => Some(EdgeServerMessage::InferenceRejected {
                attempt_id: Some(grant.attempt.attempt_id),
                reason: rejection(&error),
            }),
        },
        EdgeClientMessage::InferenceCapacityRetired {
            grant,
            process_boot_nonce,
            ..
        } => match retire_runner_capacity(db, connection, &grant, &process_boot_nonce).await {
            Ok(()) => None,
            Err(error) => Some(EdgeServerMessage::InferenceRejected {
                attempt_id: Some(grant.attempt.attempt_id),
                reason: rejection(&error),
            }),
        },
        EdgeClientMessage::InferenceProgress { progress, .. } => {
            let attempt_id = progress.attempt.attempt_id.clone();
            if progress_attempts
                .get(attempt_id.as_str())
                .is_some_and(|known| known != &progress.attempt)
            {
                return Some(EdgeServerMessage::InferenceRejected {
                    attempt_id: Some(attempt_id),
                    reason: RunnerInferenceRejection::InvalidEvidence,
                });
            }
            if !progress_attempts.contains_key(attempt_id.as_str()) {
                if progress_attempts.len() >= MAX_CONNECTION_PROGRESS_ATTEMPTS {
                    return Some(EdgeServerMessage::InferenceRejected {
                        attempt_id: Some(attempt_id),
                        reason: RunnerInferenceRejection::CapacityUnavailable,
                    });
                }
                // Authenticate the immutable attempt once per connection. The
                // subsequent preview batches use this exact identity cache,
                // avoiding per-token/per-batch SQL while preventing a Runner
                // from injecting text for a different durable attempt.
                if let Err(error) =
                    validate_runner_terminal_attempt(db, connection, &progress.attempt).await
                {
                    return Some(EdgeServerMessage::InferenceRejected {
                        attempt_id: Some(attempt_id),
                        reason: rejection(&error),
                    });
                }
                progress_attempts.insert(attempt_id.as_str().to_owned(), progress.attempt.clone());
            }
            match pool.publish_runner_inference_progress(*progress) {
                Ok(()) => None,
                Err(reason) => Some(EdgeServerMessage::InferenceRejected {
                    attempt_id: Some(attempt_id),
                    reason,
                }),
            }
        }
        EdgeClientMessage::InferenceTerminal { transfer, .. } => {
            let id = transfer.attempt.attempt_id.clone();
            if let Some(existing) = transfers.get_mut(&id) {
                return Some(if existing.header == *transfer {
                    existing.credit(generation)
                } else {
                    EdgeServerMessage::InferenceRejected {
                        attempt_id: Some(id),
                        reason: RunnerInferenceRejection::InvalidEvidence,
                    }
                });
            }
            let reservation = if transfers.len() >= MAX_CONNECTION_TRANSFERS {
                Err(RunnerInferenceRejection::CapacityUnavailable)
            } else {
                ResponseAssembly::reserve(&transfer, &TRANSFER_KIB)
            };
            let reservation = match reservation {
                Ok(reservation) => reservation,
                Err(reason) => {
                    return Some(EdgeServerMessage::InferenceRejected {
                        attempt_id: Some(id),
                        reason,
                    });
                }
            };
            // Capacity rejection must not open a transaction on every retry.
            // The reservation is bounded and releases on every failure path;
            // the response buffer is allocated only after durable validation.
            let result = validate_runner_terminal_attempt(db, connection, &transfer.attempt)
                .await
                .map_err(|error| rejection(&error));
            if let Err(reason) = result {
                drop(reservation);
                return Some(
                    terminal_rejection(db, connection, generation, &transfer, reason).await,
                );
            }
            let mut assembly = ResponseAssembly::new(*transfer, reservation);
            pool.close_runner_inference_progress(&assembly.header.attempt);
            let credit = assembly.credit(generation);
            transfers.insert(id, assembly);
            Some(credit)
        }
        EdgeClientMessage::InferenceResponseChunk {
            attempt_id, chunk, ..
        } => {
            let Some(assembly) = transfers.get_mut(&attempt_id) else {
                return Some(EdgeServerMessage::InferenceRejected {
                    attempt_id: Some(attempt_id),
                    reason: RunnerInferenceRejection::InvalidEvidence,
                });
            };
            match assembly.append(&chunk) {
                Err(reason) => {
                    transfers.remove(&attempt_id);
                    Some(EdgeServerMessage::InferenceRejected {
                        attempt_id: Some(attempt_id),
                        reason,
                    })
                }
                Ok(false) => {
                    if assembly.credited_through - assembly.bytes.len()
                        < RUNNER_INFERENCE_CHUNK_BYTES
                    {
                        Some(assembly.credit(generation))
                    } else {
                        None
                    }
                }
                Ok(true) => {
                    let assembly = transfers.remove(&attempt_id).expect("present assembly");
                    let valid_hash = format!("{:x}", Sha256::digest(&assembly.bytes))
                        == assembly.header.response_sha256.as_str();
                    let response =
                        serde_json::from_slice::<RunnerInferenceResponse>(&assembly.bytes);
                    let valid = response.as_ref().is_ok_and(|response| {
                        valid_response(response, assembly.header.terminal.status)
                    });
                    if !valid_hash || !valid {
                        return Some(EdgeServerMessage::InferenceRejected {
                            attempt_id: Some(attempt_id),
                            reason: RunnerInferenceRejection::InvalidEvidence,
                        });
                    }
                    match take_runner_terminal_custody(
                        db,
                        connection,
                        &assembly.header.attempt,
                        &assembly.header.terminal,
                        &assembly.bytes,
                        &assembly.header.terminal_sha256,
                    )
                    .await
                    {
                        Ok(ack) => {
                            progress_attempts.remove(attempt_id.as_str());
                            pool.runner_continuation_waiters
                                .terminal_committed(&assembly.header.attempt);
                            pool.notify_runner_inference(
                                &connection.user_id,
                                connection.runner_id.as_str(),
                            );
                            Some(EdgeServerMessage::InferenceTerminalAck {
                                ack: Box::new(ack),
                                delivery_generation: generation,
                            })
                        }
                        Err(error) => Some(
                            terminal_rejection(
                                db,
                                connection,
                                generation,
                                &assembly.header,
                                rejection(&error),
                            )
                            .await,
                        ),
                    }
                }
            }
        }
        EdgeClientMessage::InferenceRequestCredit {
            attempt_id,
            next_offset,
            credit_bytes,
            ..
        } => {
            let Some(transfer) = requests.get_mut(&attempt_id) else {
                return Some(EdgeServerMessage::InferenceRejected {
                    attempt_id: Some(attempt_id),
                    reason: RunnerInferenceRejection::InvalidEvidence,
                });
            };
            let through = match request_credit_end(
                transfer.offset,
                next_offset,
                credit_bytes,
                transfer.bytes.len(),
            ) {
                Ok(through) => through,
                Err(reason) => {
                    requests.remove(&attempt_id);
                    return Some(EdgeServerMessage::InferenceRejected {
                        attempt_id: Some(attempt_id),
                        reason,
                    });
                }
            };
            let Ok(text) = std::str::from_utf8(&transfer.bytes) else {
                return None;
            };
            if through <= transfer.offset {
                return None;
            }
            while transfer.offset < through {
                let Some((end, data)) = next_request_chunk(text, transfer.offset, through) else {
                    break;
                };
                if !send(
                    pool,
                    connection,
                    generation,
                    EdgeServerMessage::InferenceRequestChunk {
                        attempt_id: attempt_id.clone(),
                        delivery_generation: generation,
                        chunk: RunnerInferencePayloadChunk {
                            offset: transfer.offset as u32,
                            data,
                        },
                    },
                )
                .await
                {
                    requests.remove(&attempt_id);
                    return None;
                }
                transfer.offset = end;
                transfer.updated = tokio::time::Instant::now();
            }
            if transfer.offset == text.len() {
                requests.remove(&attempt_id);
            }
            None
        }
        _ => None,
    }
}

async fn schedule_deliveries(
    db: &SharedPool,
    models: &std::sync::Arc<dyn astra_services::ModelService>,
    pool: &EdgeConnectionPool,
    connection: &AuthenticatedRunnerConnection,
    generation: u64,
    requests: &mut HashMap<RunnerInferenceId, RequestTransfer>,
    admissions: &mut Admissions,
) {
    let Ok(grants) = list_runner_reconciliation(db, connection, 8).await else {
        return;
    };
    for (grant, maintenance) in grants {
        // Reserve transport capacity before taking a durable start claim.
        // Cancellation and reconciliation do not need request buffer space.
        let size = grant.attempt.request.byte_len.get();
        let reservation = if size <= RUNNER_INFERENCE_ARTIFACT_BYTES as u64
            && requests.len() + admissions.len() < MAX_CONNECTION_TRANSFERS
            && !requests.contains_key(&grant.attempt.attempt_id)
        {
            reserve_request(&TRANSFER_KIB, size as usize)
        } else {
            None
        };
        if reservation.is_none() && !maintenance {
            continue;
        }
        let Ok(Some(claim)) = claim_runner_delivery_with_transport(
            db,
            connection,
            &grant.attempt,
            reservation.is_some(),
        )
        .await
        else {
            continue;
        };
        if let RunnerDeliveryAction::Authorize(grant) = claim.action {
            let Some(permit) = reservation else { continue };
            let models = models.clone();
            let connection = connection.clone();
            let db = db.clone();
            admissions.spawn(async move {
                let result = authorize_runner_dispatch(
                    &db,
                    models.as_ref(),
                    &connection,
                    &grant,
                    &claim.token,
                )
                .await;
                (result.ok().flatten(), permit)
            });
        } else {
            deliver_claim(
                db,
                pool,
                connection,
                generation,
                requests,
                claim,
                reservation,
            )
            .await;
        }
    }
}

async fn deliver_claim(
    db: &SharedPool,
    pool: &EdgeConnectionPool,
    connection: &AuthenticatedRunnerConnection,
    generation: u64,
    requests: &mut HashMap<RunnerInferenceId, RequestTransfer>,
    claim: RunnerDeliveryClaim,
    reservation: Option<SemaphorePermit<'static>>,
) {
    match claim.action {
        RunnerDeliveryAction::Authorize(_) => {
            unreachable!("authorization reservations cannot be transmitted")
        }
        RunnerDeliveryAction::Dispatch(grant) => {
            let Some(reservation) = reservation else {
                return;
            };
            let Ok(bytes) = load_runner_request_custody(db, connection, &grant, &claim.token).await
            else {
                return;
            };
            let id = grant.attempt.attempt_id.clone();
            if !send(
                pool,
                connection,
                generation,
                EdgeServerMessage::InferenceDispatch {
                    grant: Box::new(grant),
                    delivery_generation: generation,
                },
            )
            .await
            {
                return;
            }
            requests.insert(
                id,
                RequestTransfer {
                    bytes: bytes.into_bytes(),
                    offset: 0,
                    updated: tokio::time::Instant::now(),
                    _reservation: reservation,
                },
            );
        }
        RunnerDeliveryAction::Cancel(grant) => {
            requests.remove(&grant.attempt.attempt_id);
            send(
                pool,
                connection,
                generation,
                EdgeServerMessage::InferenceCancel {
                    grant: Box::new(grant),
                    delivery_generation: generation,
                },
            )
            .await;
        }
        RunnerDeliveryAction::Reconcile(grant) => {
            requests.remove(&grant.attempt.attempt_id);
            send(
                pool,
                connection,
                generation,
                EdgeServerMessage::InferenceReconcile {
                    grant: Box::new(grant),
                    delivery_generation: generation,
                },
            )
            .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(value: &str) -> RunnerInferenceId {
        RunnerInferenceId::new(value).unwrap()
    }

    fn header(byte_len: usize) -> RunnerInferenceTerminalTransfer {
        serde_json::from_value(serde_json::json!({
            "attempt": {
                "user_id": "owner", "scope": {"kind":"session", "session_id":"session", "turn":0, "round":0, "operation_id":"operation", "logical_attempt":0},
                "invocation_id":"invocation", "attempt_id":"attempt",
                "binding":{"runner_id":"runner","journal_id":"journal","binding_id":"binding","binding_revision":1,"profile_revision":1},
                "request":{"artifact_id":"request","sha256":"a".repeat(64),"byte_len":2}
            },
            "terminal":{"status":"succeeded","usage":{"input":{"fresh_input_tokens":0,"cache_read_tokens":0,"cache_creation_tokens":0},"output_tokens":0},
                "usage_status":"unavailable","provider_response_id":null,"error_kind":null,"error_message":null},
            "response_sha256":"b".repeat(64),"response_bytes":byte_len,"terminal_sha256":"c".repeat(64)
        })).unwrap()
    }

    fn chunk(offset: usize, data: &str) -> RunnerInferencePayloadChunk {
        RunnerInferencePayloadChunk {
            offset: offset as u32,
            data: RunnerInferenceChunkData::new(data.into()).unwrap(),
        }
    }

    #[test]
    fn response_custody_rejects_inconsistent_http_evidence() {
        let mut response = RunnerInferenceResponse {
            events: vec![],
            transport: RunnerInferenceTransportTerminal {
                status: RunnerInferenceTransportStatus::HttpError,
                delivery: RunnerInferenceDeliveryEvidence::ResponseHeaders,
                http_error: Some(astra_core::error_kind::ProviderHttpEvidence::from_response(
                    403, None, None,
                )),
                provider_bytes: 0,
                events_delivered: 0,
            },
        };
        assert!(valid_response(&response, InferenceTerminalStatus::Failed));
        response.transport.status = RunnerInferenceTransportStatus::Cancelled;
        assert!(valid_response(&response, InferenceTerminalStatus::Failed));
        assert!(!valid_response(
            &response,
            InferenceTerminalStatus::Succeeded
        ));
        response.transport.delivery = RunnerInferenceDeliveryEvidence::NotDispatched;
        assert!(!valid_response(&response, InferenceTerminalStatus::Failed));
        response.transport.delivery = RunnerInferenceDeliveryEvidence::ResponseHeaders;
        response.transport.http_error.as_mut().unwrap().status = 200;
        assert!(!valid_response(&response, InferenceTerminalStatus::Failed));
        response.transport.http_error = None;
        response.transport.status = RunnerInferenceTransportStatus::HttpError;
        assert!(!valid_response(&response, InferenceTerminalStatus::Failed));
    }

    #[test]
    fn runner_request_credit_is_cumulative_across_utf8_short_chunks() {
        let text = format!("abc{}", "界".repeat(WINDOW_BYTES));
        let through = request_credit_end(0, 0, WINDOW_BYTES as u32, text.len()).unwrap();
        let mut offset = 0;
        let mut bytes = Vec::new();
        while let Some((end, data)) = next_request_chunk(&text, offset, through) {
            bytes.extend_from_slice(data.as_bytes());
            offset = end;
            if offset == through {
                break;
            }
        }
        assert_eq!(bytes, text.as_bytes()[..offset]);
        assert!(through - offset < 4);
        // Credit was generated before the previous window's last short chunk
        // arrived. Its absolute right edge still authorizes forward progress.
        let early = offset - 9;
        let next =
            request_credit_end(offset, early as u32, WINDOW_BYTES as u32, text.len()).unwrap();
        assert!(next > offset);
        assert!(next_request_chunk(&text, offset, next).is_some());
        assert!(
            request_credit_end(offset, offset as u32 + 1, WINDOW_BYTES as u32, text.len()).is_err()
        );
        assert!(
            request_credit_end(offset, offset as u32, WINDOW_BYTES as u32 + 1, text.len()).is_err()
        );
    }

    #[test]
    fn runner_response_assembly_rejects_gaps_conflicting_duplicates_and_uncredited_bytes() {
        static TEST_TRANSFER_KIB: Semaphore = Semaphore::const_new(65 * 1024);
        let transfer = header(WINDOW_BYTES + 1);
        let reservation = ResponseAssembly::reserve(&transfer, &TEST_TRANSFER_KIB).unwrap();
        let mut assembly = ResponseAssembly::new(transfer, reservation);
        assert!(!assembly.append(&chunk(0, "a")).unwrap());
        assert!(
            !assembly.append(&chunk(0, "a")).unwrap(),
            "identical duplicate adds no bytes"
        );
        assert_eq!(
            assembly.append(&chunk(0, "b")),
            Err(RunnerInferenceRejection::InvalidEvidence)
        );
        assert_eq!(
            assembly.append(&chunk(2, "a")),
            Err(RunnerInferenceRejection::InvalidEvidence)
        );
        assert_eq!(assembly.bytes, b"a");
        while assembly.bytes.len() < WINDOW_BYTES {
            let size = (WINDOW_BYTES - assembly.bytes.len()).min(RUNNER_INFERENCE_CHUNK_BYTES);
            assert!(
                !assembly
                    .append(&chunk(assembly.bytes.len(), &"a".repeat(size)))
                    .unwrap()
            );
        }
        assert_eq!(
            assembly.append(&chunk(WINDOW_BYTES, "z")),
            Err(RunnerInferenceRejection::InvalidEvidence)
        );
        assert!(
            matches!(assembly.credit(7), EdgeServerMessage::InferenceResponseCredit {
            next_offset, credit_bytes: 1, delivery_generation: 7, ..
        } if next_offset == WINDOW_BYTES as u32)
        );
        assert!(assembly.append(&chunk(WINDOW_BYTES, "z")).unwrap());
        assert_eq!(assembly.bytes.len(), WINDOW_BYTES + 1);
        assert!(
            ResponseAssembly::reserve(
                &header(RUNNER_INFERENCE_ARTIFACT_BYTES + 1),
                &TEST_TRANSFER_KIB
            )
            .is_err()
        );
    }

    #[test]
    fn request_reservations_leave_room_for_completed_results() {
        let semaphore = Semaphore::new(65 * 1024);
        let requests: Vec<_> = (0..3)
            .map(|_| reserve_request(&semaphore, RUNNER_INFERENCE_ARTIFACT_BYTES).unwrap())
            .collect();
        assert!(reserve_request(&semaphore, 1).is_none());
        let result =
            ResponseAssembly::reserve(&header(RUNNER_INFERENCE_ARTIFACT_BYTES), &semaphore)
                .unwrap();
        // A large terminal may fill the main budget but cannot starve a
        // different Runner's small terminal.
        let small = ResponseAssembly::reserve(&header(1), &semaphore).unwrap();
        assert!(
            ResponseAssembly::reserve(&header(RUNNER_INFERENCE_ARTIFACT_BYTES), &semaphore)
                .is_err()
        );
        drop(small);
        drop(result);
        assert!(ResponseAssembly::reserve(&header(1), &semaphore).is_ok());
        drop(requests);
        assert_eq!(semaphore.available_permits(), 65 * 1024);
    }

    #[test]
    fn runner_inference_ingress_fences_owner_runner_generation_and_metadata_bounds() {
        let retirement = EdgeClientMessage::InferenceCapacityRetired {
            grant: Box::new(RunnerInferenceDispatchGrant {
                attempt: header(16).attempt,
                grant_id: id("grant"),
                process_boot_nonce: id("old-boot"),
                run_authority: None,
                start_before_unix_ms: 1,
                stream_idle_ms: None,
                deadline_unix_ms: 2,
            }),
            process_boot_nonce: id("new-boot"),
            delivery_generation: 7,
        };
        assert!(validate_ingress(&retirement, "owner", "runner", 7));
        assert!(!validate_ingress(&retirement, "other-owner", "runner", 7));
        assert!(!validate_ingress(&retirement, "owner", "other-runner", 7));
        assert!(!validate_ingress(&retirement, "owner", "runner", 8));
        let valid = EdgeClientMessage::InferenceTerminal {
            transfer: Box::new(header(16)),
            delivery_generation: 7,
        };
        assert!(validate_ingress(&valid, "owner", "runner", 7));
        assert!(!validate_ingress(&valid, "other-owner", "runner", 7));
        assert!(!validate_ingress(&valid, "owner", "other-runner", 7));
        assert!(!validate_ingress(&valid, "owner", "runner", 8));
        let mut forged = header(16);
        forged.terminal.error_message = Some("private-canary".repeat(500));
        let forged = EdgeClientMessage::InferenceTerminal {
            transfer: Box::new(forged),
            delivery_generation: 7,
        };
        assert!(!validate_ingress(&forged, "owner", "runner", 7));
        assert!(!format!("{forged:?}").contains("private-canary"));

        let progress = EdgeClientMessage::InferenceProgress {
            progress: Box::new(
                RunnerInferenceProgressBatch::new(
                    header(16).attempt,
                    vec![RunnerInferenceProgressEvent {
                        sequence: 0,
                        event: RunnerInferenceProviderEvent::Json(serde_json::json!({
                            "choices": [{"delta": {"content": "preview"}}]
                        })),
                    }],
                )
                .unwrap(),
            ),
            delivery_generation: 7,
        };
        assert!(validate_ingress(&progress, "owner", "runner", 7));
        assert!(!validate_ingress(&progress, "other-owner", "runner", 7));
        assert!(!validate_ingress(&progress, "owner", "runner", 8));
    }

    #[tokio::test]
    async fn runner_inference_worker_without_durable_owner_never_accepts_or_enrolls() {
        let pool = EdgeConnectionPool::new();
        let (outbound, mut messages) = mpsc::channel(4);
        let generation = pool.register("owner", "runner", None, None, outbound);
        let (sender, receiver) = mpsc::channel(CONTROL_CAPACITY);
        let connection = AuthenticatedRunnerConnection {
            user_id: "owner".into(),
            runner_id: id("runner"),
            edge_id: "edge".into(),
        };
        let worker = tokio::spawn(run(
            None,
            std::sync::Arc::new(astra_services::UnconfiguredModelService),
            pool.clone(),
            connection,
            generation,
            receiver,
        ));
        sender
            .send(EdgeClientMessage::InferenceHello {
                protocol_version:
                    astra_turn_types::runner_inference::RUNNER_INFERENCE_PROTOCOL_VERSION,
                journal_id: id("journal"),
                process_boot_nonce: id("boot"),
            })
            .await
            .unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(1), messages.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            reply.message(),
            EdgeServerMessage::InferenceHelloAck {
                negotiation: RunnerInferenceNegotiation::Unavailable {
                    reason: RunnerInferenceRejection::InferenceUnsupported
                }
            }
        ));
        assert!(pool.get_pending_requests_for_user("owner").is_empty());
        assert!(pool.get_all_user_edges("owner")[0].capabilities.is_none());
        drop(sender);
        tokio::time::timeout(Duration::from_secs(1), worker)
            .await
            .unwrap()
            .unwrap();
    }
}
