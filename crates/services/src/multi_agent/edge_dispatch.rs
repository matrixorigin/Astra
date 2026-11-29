//! Edge dispatch relay: cross-pod tool dispatch via DB-backed queue.
//!
//! When the in-memory edge ledger times out or a tool targets an agent connected
//! to a different pod, the dispatch relay persists the request and the
//! owning pod's process-wide wake observer notifies its edge WS handler for
//! delivery. The observer also recovers work committed before subscription.
//! Results flow back through `deliver_result`.
//!
//! Split from the monolithic `multi_agent.rs`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};
use futures_util::{FutureExt, TryStreamExt};
use sha2::{Digest, Sha256};
use sqlx::{MySql, Row};
use tokio::sync::{Notify, watch};

use super::edge_registry::AND_FRESH_EDGE_LEASE_SQL;
use super::metrics::{SharedMultiAgentMetrics, saturating_decrement};
use crate::cancellation_safe_db::{CancellationSafePoolConnection, CancellationSafeTransaction};
use crate::db_row::RowExt as EdgeDispatchDbRow;
use crate::interaction_contract::edge_dispatch_status;

/// Maximum serialized result read by an explicit inspection. Normal tool
/// delivery is bounded by the server's 4 MiB request limit; allow room for
/// serialization while keeping each recovery read bounded.
pub const MAX_INSPECTED_EDGE_RESULT_BYTES: u64 = 8 * 1024 * 1024;
// Relayed requests may be buffered before a client connects. Cap that copy
// independently of the transport's own on-wire limits.
const MAX_RELAY_REQUEST_BYTES: usize = 4 * 1024 * 1024;
const MAX_RELAY_REQUEST_KIB: u32 = (MAX_RELAY_REQUEST_BYTES / 1024) as u32;
const RELAY_CLAIM_ROWS: usize = 50;
const AND_CLAIMABLE_EDGE_STATE_SQL: &str = " AND registration_state IN (1, 2)";
pub const RELAY_PAYLOAD_BUDGET_KIB: u32 = 512 * 1024;
/// Bounds relay generations and matches the runtime WebSocket admission cap.
pub const EDGE_RELAY_OWNER_LIMIT: usize = 1024;

fn relay_payload_kib(bytes: usize) -> u32 {
    bytes.div_ceil(1024).max(1) as u32
}

pub const EDGE_DISPATCH_CANCELLED_REASON: &str = "cancelled";

/// Bound aggregate memory used by exceptional exact-result reads.
pub static EDGE_EXACT_RESULT_READS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

/// A bounded result whose contents still require executor identity and hash validation.
#[derive(Debug)]
pub struct UnvalidatedEdgeResult {
    json: String,
    _permit: tokio::sync::SemaphorePermit<'static>,
}

impl UnvalidatedEdgeResult {
    pub fn json(&self) -> &str {
        &self.json
    }

    /// Used by service implementations that already have a bounded result.
    pub fn try_new(json: String) -> Option<Self> {
        if json.len() as u64 > MAX_INSPECTED_EDGE_RESULT_BYTES {
            return None;
        }
        let permit = EDGE_EXACT_RESULT_READS.try_acquire().ok()?;
        Some(Self {
            json,
            _permit: permit,
        })
    }
}

#[derive(Debug)]
pub enum EdgeDispatchTerminal {
    UnvalidatedToolResult(UnvalidatedEdgeResult),
    ServerReceipt(EdgeDispatchServerReceipt),
}

#[derive(Debug)]
pub enum TimeoutReconciliation {
    /// The relay row was still pending. Other delivery paths are not ruled out.
    ExpiredBeforeClaim,
    Terminal(EdgeDispatchTerminal),
    Unknown,
}

#[derive(Debug)]
pub struct EdgeDispatchRow {
    pub user_id: String,
    pub session_id: String,
    pub run_id: String,
    pub turn_chain_id: String,
    pub edge_agent_id: String,
    pub request_id: String,
    pub payload_json: String,
    pub payload_capacity: Option<tokio::sync::OwnedSemaphorePermit>,
    pub pending_wait_us: u64,
}

type ClaimDispatchRows<'a> = Box<
    dyn Fn(
            tokio::sync::OwnedSemaphorePermit,
            usize,
        ) -> BoxFuture<'a, Result<Vec<EdgeDispatchRow>, String>>
        + Send
        + 'a,
>;

/// A bounded estimate for sizing the reservation. The caller reserves room for
/// one request, acquires the claim permit, and rechecks delivery authority.
pub struct PreparedEdgeDispatch<'a> {
    // None means the probe found more rows than fit in one claim.
    remaining: Option<usize>,
    claim: ClaimDispatchRows<'a>,
}

impl<'a> PreparedEdgeDispatch<'a> {
    /// Prepare a claim that selects at most the requested number of live rows.
    pub fn from_probe(
        count: usize,
        claim: impl Fn(
            tokio::sync::OwnedSemaphorePermit,
            usize,
        ) -> BoxFuture<'a, Result<Vec<EdgeDispatchRow>, String>>
        + Send
        + 'a,
    ) -> Option<Self> {
        (count != 0).then(|| Self {
            remaining: (count <= RELAY_CLAIM_ROWS).then_some(count),
            claim: Box::new(claim),
        })
    }

    /// A full claim can continue from the probe without another read. For a
    /// saturated probe the first short claim ends the drain.
    pub async fn claim(
        mut self,
        mut capacity: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<(Vec<EdgeDispatchRow>, Option<Self>), String> {
        let request_kib = MAX_RELAY_REQUEST_KIB as usize;
        if capacity.num_permits() < request_kib {
            return Err("edge dispatch claim requires a request reservation".into());
        }
        // Expand only once the caller is ready to submit SQL. A probe or claim
        // waiter should not reserve memory for an entire batch.
        let payload = capacity.semaphore();
        let target = self.remaining.unwrap_or(RELAY_CLAIM_ROWS);
        let extra = target
            .saturating_sub(capacity.num_permits() / request_kib)
            .min(payload.available_permits() / request_kib)
            * request_kib;
        if extra > 0
            && let Ok(tail) = payload.clone().try_acquire_many_owned(extra as u32)
        {
            capacity.merge(tail);
        }
        let limit = target.min(capacity.num_permits() / request_kib);
        let rows = (self.claim)(capacity, limit).await?;
        self.remaining = self.remaining.map(|count| count.saturating_sub(rows.len()));
        let remainder = (rows.len() == limit && self.remaining != Some(0)).then_some(self);
        Ok((rows, remainder))
    }
}

impl EdgeDispatchRow {
    pub fn identity(&self) -> EdgeDispatchIdentity {
        EdgeDispatchIdentity::new(
            self.user_id.clone(),
            self.session_id.clone(),
            self.run_id.clone(),
            self.turn_chain_id.clone(),
            self.request_id.clone(),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct EdgeDispatchIdentity {
    pub user_id: String,
    pub session_id: String,
    pub run_id: String,
    pub turn_chain_id: String,
    pub request_id: String,
}

/// A server-owned observation about the dispatch row, not a tool completion.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeDispatchServerReceipt {
    pub kind: EdgeDispatchServerReceiptKind,
    pub identity: EdgeDispatchIdentity,
    pub edge_agent_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeDispatchServerReceiptKind {
    ExpiredBeforeClaim,
    Cancelled,
}

impl EdgeDispatchServerReceipt {
    pub fn parse_matching(body: &str, identity: &EdgeDispatchIdentity, edge: &str) -> Option<Self> {
        let receipt: Self = serde_json::from_str(body).ok()?;
        (receipt.identity == *identity && receipt.edge_agent_id == edge).then_some(receipt)
    }
}

/// A bounded, read-only observation of a dispatch belonging to one run.
#[derive(Debug, Clone)]
pub struct EdgeDispatchObservation {
    pub edge_owner_user_id: String,
    pub turn_chain_id: String,
    pub request_id: String,
    pub edge_agent_id: String,
    pub status: String,
    pub tool_name: Option<String>,
    /// Present only for an exact read when the stored result fits the limit.
    pub result_json: Option<String>,
    pub result_too_large: bool,
}

impl EdgeDispatchIdentity {
    pub fn new(
        user_id: impl Into<String>,
        session_id: impl Into<String>,
        run_id: impl Into<String>,
        turn_chain_id: impl Into<String>,
        request_id: impl Into<String>,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            session_id: session_id.into(),
            run_id: run_id.into(),
            turn_chain_id: turn_chain_id.into(),
            request_id: request_id.into(),
        }
    }

    pub fn is_complete(&self) -> bool {
        !self.user_id.trim().is_empty()
            && !self.session_id.trim().is_empty()
            && !self.run_id.trim().is_empty()
            && !self.turn_chain_id.trim().is_empty()
            && !self.request_id.trim().is_empty()
    }

    pub fn for_request_id(&self, request_id: impl Into<String>) -> Self {
        Self {
            user_id: self.user_id.clone(),
            session_id: self.session_id.clone(),
            run_id: self.run_id.clone(),
            turn_chain_id: self.turn_chain_id.clone(),
            request_id: request_id.into(),
        }
    }

    fn request_id_json_value(&self) -> serde_json::Value {
        serde_json::json!({
            "user_id": self.user_id,
            "session_id": self.session_id,
            "run_id": self.run_id,
            "turn_chain_id": self.turn_chain_id,
            "request_id": self.request_id,
        })
    }
}

fn json_payloads_match(persisted: &str, replayed: &str) -> Result<bool, String> {
    let persisted = serde_json::from_str::<serde_json::Value>(persisted)
        .map_err(|error| format!("persisted durable payload is invalid JSON: {error}"))?;
    let replayed = serde_json::from_str::<serde_json::Value>(replayed)
        .map_err(|error| format!("replayed durable payload is invalid JSON: {error}"))?;
    Ok(persisted == replayed)
}

fn dispatch_run_owner(
    identity: &EdgeDispatchIdentity,
    invocation: Option<&serde_json::Value>,
) -> Result<String, String> {
    let Some(invocation) = invocation else {
        // The interactive tool-request lane is owned by the run user itself.
        return Ok(identity.user_id.clone());
    };
    let invocation =
        <astra_turn_types::ToolInvocationIdentity as serde::Deserialize>::deserialize(invocation)
            .map_err(|_| "invalid dispatch identity")?;
    if invocation.session_id != identity.session_id
        || invocation.run_id != identity.run_id
        || invocation.turn_chain_id != identity.turn_chain_id
        || invocation.storage_key() != identity.request_id
    {
        return Err("dispatch invocation identity does not match its key".into());
    }
    Ok(invocation.user_id)
}

async fn rollback_edge_dispatch_tx(mut tx: CancellationSafeTransaction, context: &'static str) {
    if let Err(error) = tx.rollback().await {
        tracing::warn!(context, %error, "edge_dispatch rollback failed");
    }
}

/// Disposition of a result against the authenticated dispatch identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeDispatchDelivery {
    Accepted,
    /// The authoritative dispatch is absent or has already failed.
    Retired,
    /// A matching dispatch exists but did not accept the result.
    Rejected,
}

impl EdgeDispatchDelivery {
    pub fn accepted(self) -> bool {
        self == Self::Accepted
    }
}

/// A conflicting durable result is different from an unavailable dispatch.
#[derive(Debug, thiserror::Error)]
pub enum EdgeDispatchDeliveryError {
    #[error("a different result is already recorded for this tool request")]
    PayloadConflict,
    #[error("edge dispatch service is not configured")]
    Unconfigured,
    #[error("edge dispatch database failure: {0}")]
    Database(#[source] sqlx::Error),
    #[error("{0}")]
    Unavailable(String),
}

impl EdgeDispatchDeliveryError {
    /// A recoverable storage failure can leave the Edge's result unacknowledged.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Database(error)
            if classify_dispatch_database_error(error) != ObservationFailure::Permanent)
    }
}

impl From<String> for EdgeDispatchDeliveryError {
    fn from(error: String) -> Self {
        Self::Unavailable(error)
    }
}

impl From<&str> for EdgeDispatchDeliveryError {
    fn from(error: &str) -> Self {
        Self::Unavailable(error.to_string())
    }
}

#[async_trait]
pub trait EdgeDispatchService: Send + Sync {
    /// Atomically admit a durable request, preserving its serialized payload.
    async fn admit_dispatch(
        &self,
        _identity: &EdgeDispatchIdentity,
        _edge_agent_id: &str,
        _payload: &serde_json::Value,
    ) -> Result<EdgeDispatchAdmission, EdgeDispatchAdmissionError> {
        Err(EdgeDispatchAdmissionError::Rejected(
            "durable Edge admission is unavailable".to_string(),
        ))
    }

    /// Scope the local wake to the selected connection. The durable request
    /// stays eligible for a successor to claim.
    async fn admit_dispatch_with_wake_target(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        payload: &serde_json::Value,
        _wake_connection_id: Option<&str>,
    ) -> Result<EdgeDispatchAdmission, EdgeDispatchAdmissionError> {
        self.admit_dispatch(identity, edge_agent_id, payload).await
    }

    /// Atomically admit and claim direct delivery without a registry lease,
    /// such as a CLI callback.
    async fn admit_and_claim_direct_dispatch(
        &self,
        _identity: &EdgeDispatchIdentity,
        _edge_agent_id: &str,
        _payload: &serde_json::Value,
    ) -> Result<EdgeDirectDispatchAdmission, EdgeDispatchAdmissionError> {
        Err(EdgeDispatchAdmissionError::Rejected(
            "direct Edge admission is unavailable".to_string(),
        ))
    }

    /// Admit a direct WebSocket delivery under the exact registry lease.
    /// Returns `None` when the socket lost its lease and no invocation exists.
    async fn admit_and_claim_socket_dispatch(
        &self,
        _identity: &EdgeDispatchIdentity,
        _edge_agent_id: &str,
        _payload: &serde_json::Value,
        _connection_id: &str,
    ) -> Result<Option<EdgeDirectDispatchAdmission>, EdgeDispatchAdmissionError> {
        Err(EdgeDispatchAdmissionError::Rejected(
            "registered Edge socket admission is unavailable".into(),
        ))
    }

    /// Resource limits for durable claim, delivery, and settlement work.
    fn pending_limits(&self) -> Option<&EdgeDispatchLimits> {
        None
    }

    /// Record a direct dispatch that was not sent but whose durable
    /// terminalization could not be confirmed. Adapters exposing dispatch
    /// metrics should override this hook.
    fn record_unconfirmed_direct_settlement(&self) {}

    /// Claim pending dispatches for a (user, agent) pair.
    async fn poll_pending(
        &self,
        user_id: &str,
        edge_agent_id: &str,
    ) -> Result<Vec<EdgeDispatchRow>, String>;

    /// Size a claim from a batched observation or the existing read-only probe.
    /// The caller holds its claim permit for any probe query.
    async fn prepare_poll_pending<'a>(
        &'a self,
        _user_id: &'a str,
        _edge_agent_id: &'a str,
        _connection_id: Option<&'a str>,
        _observed_pending: Option<usize>,
    ) -> Result<Option<PreparedEdgeDispatch<'a>>, String> {
        Err("edge dispatch pending probe is unavailable".into())
    }

    /// Settle claimed rows the owner has not attempted to send with their
    /// canonical non-execution receipts. Concurrent terminal results win.
    async fn settle_unsent(
        &self,
        _edge_agent_id: &str,
        _receipts: &[(EdgeDispatchIdentity, String)],
    ) -> Result<(), EdgeDispatchDeliveryError> {
        Err(EdgeDispatchDeliveryError::Unconfigured)
    }

    /// Subscribe to durable-admission wakeups. Database-backed implementations
    /// must discover work admitted by other pods and before subscription.
    /// A registry connection ID scopes observations to that exact socket.
    /// `None` in the result means durable dispatch is not configured.
    async fn subscribe_pending_wakeup(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
        _connection_id: Option<&str>,
    ) -> Result<Option<tokio::sync::watch::Receiver<EdgeDispatchWake>>, String> {
        Err("edge dispatch wake notifications are unavailable".to_string())
    }

    /// Persist a tool result and report whether the exact outcome is durable.
    async fn deliver_result(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        result_json: &str,
    ) -> Result<bool, EdgeDispatchDeliveryError>;

    /// The socket also needs to know when it can release the Edge journal.
    async fn deliver_socket_result(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        result_json: &str,
    ) -> Result<EdgeDispatchDelivery, EdgeDispatchDeliveryError> {
        self.deliver_result(identity, edge_agent_id, result_json)
            .await
            .map(|accepted| {
                if accepted {
                    EdgeDispatchDelivery::Accepted
                } else {
                    EdgeDispatchDelivery::Rejected
                }
            })
    }

    /// Terminal runs may settle only a previously claimed dispatch or replay
    /// the same completed result. An unclaimed pending request was not sent.
    async fn deliver_terminal_result(
        &self,
        _identity: &EdgeDispatchIdentity,
        _edge_agent_id: &str,
        _result_json: &str,
    ) -> Result<bool, EdgeDispatchDeliveryError> {
        Err("terminal dispatch settlement is unavailable".into())
    }

    /// Move an in-flight dispatch to a failed terminal state. For
    /// `EDGE_DISPATCH_CANCELLED_REASON`, only a pending row can be changed.
    /// `Ok(true)` confirms that this update changed the row.
    async fn fail_dispatch(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        reason: &str,
    ) -> Result<bool, String>;

    /// Reconcile a timed-out relay without replaying it. Expiration proves only
    /// that this particular relay was not claimed, not global non-execution.
    async fn reconcile_timeout(
        &self,
        _identity: &EdgeDispatchIdentity,
        _edge_agent_id: &str,
    ) -> Result<TimeoutReconciliation, String> {
        Err("dispatch timeout reconciliation is unavailable".into())
    }

    /// Poll for a specific request's result. Returns Some(result_json) when completed.
    /// Some(zero) performs one exact durable read without subscribing;
    /// Some(nonzero) bounds the wait; None retains the subscription until
    /// resolution or caller cancellation. No path treats cache absence as
    /// evidence that a durable result does not exist.
    async fn wait_result(
        &self,
        identity: &EdgeDispatchIdentity,
        timeout: Option<std::time::Duration>,
    ) -> Result<Option<String>, String>;

    /// Inspect one run's retained dispatches. An exact read can also
    /// reconcile a single invocation when its delivery route is unavailable.
    async fn inspect_run_dispatches(
        &self,
        _user_id: &str,
        _session_id: &str,
        _run_id: &str,
        _after: Option<(&str, &str)>,
        _exact: Option<(&str, &str)>,
    ) -> Result<Vec<EdgeDispatchObservation>, String> {
        Err("durable tool outcome inspection is unavailable".into())
    }

    /// Clean up stale dispatches older than `older_than`.
    async fn cleanup_stale(&self, older_than: std::time::Duration) -> Result<u64, String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeDispatchAdmission {
    Pending,
    Terminal(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeDirectDispatchAdmission {
    Claimed,
    Observing,
    Terminal(String),
}

/// Certainty at the durable admission boundary matters independently from
/// whether the transport operation itself returned an error.
///
/// `Rejected` proves that this requested dispatch was not admitted. In
/// contrast, `OutcomeUnknown` means the durable insert or its verification may
/// have committed before the caller lost the response, so retrying through a
/// different transport could duplicate an external side effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeDispatchFailureStage {
    Begin,
    Insert,
    Verify,
    Claim,
    Commit,
    Rollback,
    TerminalResult,
    Adapter,
}

impl std::fmt::Display for EdgeDispatchFailureStage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Begin => "database connection acquisition",
            Self::Insert => "database insert",
            Self::Verify => "database verification",
            Self::Claim => "dispatch claim",
            Self::Commit => "database commit",
            Self::Rollback => "database rollback",
            Self::TerminalResult => "terminal result verification",
            Self::Adapter => "dispatch adapter",
        })
    }
}

/// Only fixed, non-secret information may cross the admission boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeDispatchFailureCause {
    Unspecified,
    PoolTimeout,
    PoolClosed,
    Connection,
    Tls,
    AccessDenied,
    Database(Option<u16>),
    InvalidData,
}

impl std::fmt::Display for EdgeDispatchFailureCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unspecified => formatter.write_str("unspecified cause"),
            Self::PoolTimeout => formatter.write_str("connection acquisition timed out"),
            Self::PoolClosed => formatter.write_str("connection pool is closed"),
            Self::Connection => formatter.write_str("database connection failed"),
            Self::Tls => formatter.write_str("database TLS failed"),
            Self::AccessDenied => formatter.write_str("database access denied"),
            Self::Database(Some(code)) => write!(formatter, "database error (code {code})"),
            Self::Database(None) => formatter.write_str("database error"),
            Self::InvalidData => formatter.write_str("invalid database response"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeDispatchFailure {
    pub stage: EdgeDispatchFailureStage,
    pub cause: EdgeDispatchFailureCause,
}

impl From<EdgeDispatchFailureStage> for EdgeDispatchFailure {
    fn from(stage: EdgeDispatchFailureStage) -> Self {
        Self {
            stage,
            cause: EdgeDispatchFailureCause::Unspecified,
        }
    }
}

impl std::fmt::Display for EdgeDispatchFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.stage)?;
        if self.cause != EdgeDispatchFailureCause::Unspecified {
            write!(formatter, ": {}", self.cause)?;
        }
        Ok(())
    }
}

fn edge_admission_database_error(
    stage: EdgeDispatchFailureStage,
    error: sqlx::Error,
) -> EdgeDispatchAdmissionError {
    use EdgeDispatchFailureCause as Cause;
    let cause = match &error {
        sqlx::Error::PoolTimedOut => Cause::PoolTimeout,
        sqlx::Error::PoolClosed => Cause::PoolClosed,
        sqlx::Error::Io(_) => Cause::Connection,
        sqlx::Error::Tls(_) => Cause::Tls,
        sqlx::Error::Database(database) => {
            let number = database
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .map(|error| error.number());
            if matches!(number, Some(1044 | 1045 | 1142 | 1143 | 1227))
                || matches!(database.code().as_deref(), Some("28000" | "42501"))
            {
                Cause::AccessDenied
            } else {
                Cause::Database(number)
            }
        }
        sqlx::Error::ColumnNotFound(_)
        | sqlx::Error::ColumnDecode { .. }
        | sqlx::Error::Decode(_)
        | sqlx::Error::Protocol(_) => Cause::InvalidData,
        _ => Cause::Unspecified,
    };
    EdgeDispatchAdmissionError::OutcomeUnknown(EdgeDispatchFailure { stage, cause })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeDispatchAdmissionError {
    Rejected(String),
    OutcomeUnknown(EdgeDispatchFailure),
}

impl std::fmt::Display for EdgeDispatchAdmissionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(message) => formatter.write_str(message),
            Self::OutcomeUnknown(failure) => write!(formatter, "{failure}"),
        }
    }
}

impl std::error::Error for EdgeDispatchAdmissionError {}

enum EdgeAdmissionMode<'a> {
    Relay(Option<&'a str>),
    Direct(Option<&'a str>),
}

fn push_current_socket(
    query: &mut sqlx::QueryBuilder<MySql>,
    user_id: &str,
    edge_agent_id: &str,
    connection_id: &str,
) {
    // A finalized registration may already have a local sender while its
    // publication to remote route discovery is still in progress.
    query
        .push("EXISTS (SELECT 1 FROM edge_agent_registry WHERE user_id = ")
        .push_bind(user_id)
        .push(" AND edge_agent_id = ")
        .push_bind(edge_agent_id)
        .push(" AND edge_id = ")
        .push_bind(connection_id)
        .push(AND_CLAIMABLE_EDGE_STATE_SQL)
        .push(AND_FRESH_EDGE_LEASE_SQL)
        .push(")");
}

pub struct DatabaseEdgeDispatchService {
    metrics: Option<SharedMultiAgentMetrics>,
    wait_coordinator: Arc<EdgeDispatchWaitCoordinator>,
    wake_hub: Arc<EdgeDispatchWakeHub>,
    limits: EdgeDispatchLimits,
}

/// Per-service limits for relay payloads, in-flight batches, and database work.
pub struct EdgeDispatchLimits {
    pub claim: tokio::sync::Semaphore,
    relay_payload: Arc<tokio::sync::Semaphore>,
    pub relay_owners: Arc<tokio::sync::Semaphore>,
    pub settlement: tokio::sync::Semaphore,
}

impl EdgeDispatchLimits {
    pub fn new(pool_size: u32) -> Self {
        let claims = dispatch_claim_concurrency(pool_size) as usize;
        Self {
            claim: tokio::sync::Semaphore::new(claims),
            relay_payload: Arc::new(tokio::sync::Semaphore::new(
                RELAY_PAYLOAD_BUDGET_KIB as usize,
            )),
            relay_owners: Arc::new(tokio::sync::Semaphore::new(EDGE_RELAY_OWNER_LIMIT)),
            settlement: tokio::sync::Semaphore::new(claims.min(4)),
        }
    }

    pub async fn acquire_relay_payload(
        &self,
        payload_kib: u32,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, tokio::sync::AcquireError> {
        self.relay_payload
            .clone()
            .acquire_many_owned(payload_kib)
            .await
    }

    /// Join the shared FIFO with room for one request.
    pub async fn reserve_relay_request(
        &self,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, tokio::sync::AcquireError> {
        self.acquire_relay_payload(MAX_RELAY_REQUEST_KIB).await
    }
}

impl DatabaseEdgeDispatchService {
    pub fn new(pool: sqlx::Pool<sqlx::MySql>) -> Self {
        // Reserve pool capacity for heartbeats and normal requests if a slow
        // wake query causes many Edges to probe at once.
        let limits = EdgeDispatchLimits::new(pool.options().get_max_connections());
        Self {
            metrics: None,
            wait_coordinator: Arc::new(EdgeDispatchWaitCoordinator::new(pool.clone())),
            wake_hub: Arc::new(EdgeDispatchWakeHub::new(pool)),
            limits,
        }
    }

    pub fn from_shared(shared: &astra_core::SharedPool) -> Self {
        Self::new(shared.get().clone())
    }

    pub fn with_metrics(mut self, metrics: SharedMultiAgentMetrics) -> Self {
        let _ = self.wait_coordinator.metrics.set(metrics.clone());
        self.metrics = Some(metrics);
        self
    }

    async fn admit(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        payload: &serde_json::Value,
        mode: EdgeAdmissionMode<'_>,
    ) -> Result<Option<EdgeDirectDispatchAdmission>, EdgeDispatchAdmissionError> {
        use EdgeDispatchAdmissionError::{OutcomeUnknown, Rejected};
        use EdgeDispatchFailureStage as Stage;

        if !identity.is_complete() {
            return Err(Rejected("edge dispatch identity is incomplete".to_string()));
        }
        if edge_agent_id.trim().is_empty() {
            return Err(Rejected("edge dispatch owner is required".to_string()));
        }
        let run_owner = dispatch_run_owner(identity, payload.get("identity")).map_err(Rejected)?;
        if edge_agent_id.chars().take(256).count() > 255
            || [
                identity.user_id.as_str(),
                identity.session_id.as_str(),
                identity.run_id.as_str(),
                identity.turn_chain_id.as_str(),
                identity.request_id.as_str(),
                run_owner.as_str(),
            ]
            .iter()
            .any(|key| key.chars().take(129).count() > 128)
        {
            return Err(Rejected(
                "edge dispatch identity exceeds its storage width".into(),
            ));
        }
        let tool = payload
            .get("tool")
            .and_then(serde_json::Value::as_str)
            .filter(|name| name.len() <= 255);
        let (relay, connection_id, wake_connection_id) = match mode {
            EdgeAdmissionMode::Relay(wake_connection_id) => (true, None, wake_connection_id),
            EdgeAdmissionMode::Direct(connection_id) => (false, connection_id, None),
        };
        let (payload_json, digest) = if relay {
            let json = crate::storage::encode_bounded_json(payload, MAX_RELAY_REQUEST_BYTES)
                .map_err(|_| Rejected(format!(
                    "edge relay request could not be encoded within its {MAX_RELAY_REQUEST_BYTES}-byte storage limit"
                )))?;
            let digest = Sha256::digest(json.as_bytes());
            (Some(json), digest)
        } else {
            let mut digest = Sha256::new();
            serde_json::to_writer(&mut digest, payload)
                .map_err(|_| Rejected("edge dispatch request could not be encoded".into()))?;
            (None, digest.finalize())
        };
        let payload_digest = format!("{digest:x}");
        let mut connection = self
            .wait_coordinator
            .acquire()
            .await
            .map_err(|error| edge_admission_database_error(Stage::Begin, error))?;
        let mut insert = sqlx::QueryBuilder::<MySql>::new(
            "INSERT INTO edge_pending_dispatch \
             (user_id, session_id, run_id, turn_chain_id, edge_agent_id, request_id, \
              run_owner_user_id, tool_name, payload_digest, payload_json, status, dispatched_at)",
        );
        insert.push(if connection_id.is_some() {
            " SELECT "
        } else {
            " VALUES ("
        });
        insert
            .separated(", ")
            .push_bind(&identity.user_id)
            .push_bind(&identity.session_id)
            .push_bind(&identity.run_id)
            .push_bind(&identity.turn_chain_id)
            .push_bind(edge_agent_id)
            .push_bind(&identity.request_id)
            .push_bind(&run_owner)
            .push_bind(tool)
            .push_bind(&payload_digest)
            .push_bind(payload_json.as_deref())
            .push_bind(if relay { "pending" } else { "dispatched" })
            .push("IF(")
            .push_bind_unseparated(relay)
            .push_unseparated(", NULL, NOW(6))");
        if let Some(connection_id) = connection_id {
            insert.push(" WHERE ");
            push_current_socket(&mut insert, &identity.user_id, edge_agent_id, connection_id);
        } else {
            insert.push(")");
        }
        insert.push(astra_core::matrixone_null_shape_comment([
            tool.is_some(),
            payload_json.is_some(),
        ]));
        let insert = insert.build().execute(connection.connection_mut()).await;
        let socket_unavailable = match insert {
            Ok(result) if result.rows_affected() == 1 => {
                connection.release();
                if let Some(metrics) = &self.metrics {
                    metrics.dispatch_queue_depth.fetch_add(1, Ordering::Relaxed);
                }
                return Ok(Some(if relay {
                    self.wake_hub
                        .notify(&identity.user_id, edge_agent_id, wake_connection_id)
                        .await;
                    EdgeDirectDispatchAdmission::Observing
                } else {
                    EdgeDirectDispatchAdmission::Claimed
                }));
            }
            Ok(result) if connection_id.is_some() && result.rows_affected() == 0 => true,
            Ok(_) => return Err(OutcomeUnknown(Stage::Insert.into())),
            Err(sqlx::Error::Database(error)) if error.is_unique_violation() => false,
            Err(error) => return Err(edge_admission_database_error(Stage::Insert, error)),
        };
        // Reconcile existing invocations even when this socket no longer owns
        // the registration. Only a new physical claim needs a current lease.
        let mut tx = CancellationSafeTransaction::begin_on(connection)
            .await
            .map_err(|error| edge_admission_database_error(Stage::Verify, error))?;
        let row = sqlx::query(
            "SELECT edge_agent_id, payload_digest, status, result_json \
             FROM edge_pending_dispatch \
             WHERE user_id = ? AND session_id = ? AND run_id = ? \
               AND turn_chain_id = ? AND request_id = ? FOR UPDATE",
        )
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.request_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| edge_admission_database_error(Stage::Verify, error))?;
        let Some(row) = row else {
            tx.rollback()
                .await
                .map_err(|error| edge_admission_database_error(Stage::Rollback, error))?;
            return if socket_unavailable {
                Ok(None)
            } else {
                Err(OutcomeUnknown(Stage::Verify.into()))
            };
        };
        let stored_edge: String = row
            .try_get("edge_agent_id")
            .map_err(|error| edge_admission_database_error(Stage::Verify, error))?;
        let stored_digest: String = row
            .try_get("payload_digest")
            .map_err(|error| edge_admission_database_error(Stage::Verify, error))?;
        if stored_edge != edge_agent_id || stored_digest != payload_digest {
            tx.rollback()
                .await
                .map_err(|error| edge_admission_database_error(Stage::Rollback, error))?;
            return Err(Rejected(format!(
                "edge_dispatch identity {} conflicts with its durable edge owner or payload",
                identity.request_id
            )));
        }
        let status: String = row
            .try_get("status")
            .map_err(|error| edge_admission_database_error(Stage::Verify, error))?;
        let wake = relay && status == "pending";
        let outcome = match status.as_str() {
            "pending" if !relay && !socket_unavailable => {
                let mut update = sqlx::QueryBuilder::<MySql>::new(
                    "UPDATE edge_pending_dispatch SET status = 'dispatched', dispatched_at = NOW(6), payload_json = NULL \
                     WHERE ",
                );
                push_edge_dispatch_keys(&mut update, [identity]);
                update
                    .push(" AND edge_agent_id = ")
                    .push_bind(edge_agent_id)
                    .push(" AND status = 'pending'");
                if let Some(connection_id) = connection_id {
                    update.push(" AND ");
                    push_current_socket(
                        &mut update,
                        &identity.user_id,
                        edge_agent_id,
                        connection_id,
                    );
                }
                let updated = update
                    .build()
                    .execute(&mut *tx)
                    .await
                    .map_err(|error| edge_admission_database_error(Stage::Claim, error))?;
                match updated.rows_affected() {
                    1 => EdgeDirectDispatchAdmission::Claimed,
                    // A successor can still claim the existing pending work.
                    0 if connection_id.is_some() => EdgeDirectDispatchAdmission::Observing,
                    _ => return Err(OutcomeUnknown(Stage::Claim.into())),
                }
            }
            "pending" => EdgeDirectDispatchAdmission::Observing,
            "dispatched" => EdgeDirectDispatchAdmission::Observing,
            "completed" | "failed" => {
                let result = row
                    .try_get::<Option<String>, _>("result_json")
                    .map_err(|error| edge_admission_database_error(Stage::TerminalResult, error))?
                    .ok_or(OutcomeUnknown(Stage::TerminalResult.into()))?;
                EdgeDirectDispatchAdmission::Terminal(result)
            }
            _ => return Err(OutcomeUnknown(Stage::Verify.into())),
        };
        tx.commit()
            .await
            .map_err(|error| edge_admission_database_error(Stage::Commit, error))?;
        if wake {
            self.wake_hub
                .notify(&identity.user_id, edge_agent_id, wake_connection_id)
                .await;
        }
        Ok(Some(outcome))
    }
}

fn dispatch_claim_concurrency(pool_size: u32) -> u32 {
    (pool_size / 4).clamp(1, 16)
}

/// The latest sizing hint. An admission or recovery wake requests a fresh
/// probe. A batched observation can size a claim directly.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EdgeDispatchWake {
    revision: u64,
    pending: Option<usize>,
}

impl EdgeDispatchWake {
    pub fn may_have_work(self) -> bool {
        self.pending != Some(0)
    }

    pub fn observed_pending(self) -> Option<usize> {
        self.pending
    }

    fn admitted(&mut self) {
        self.revision = self.revision.wrapping_add(1);
        self.pending = None;
    }

    fn recover(&mut self) {
        self.pending = None;
    }

    fn observe(&mut self, revision: u64, count: usize) -> bool {
        if self.revision != revision || (count == 0 && self.pending == Some(0)) {
            return false;
        }
        self.pending = Some(count);
        true
    }
}

// Owner, Runner, and the registry connection ID. Local-only subscriptions use
// an empty connection ID.
type WakeTarget = (String, String, String);
type WakeSubscriptions = HashMap<WakeTarget, watch::Sender<EdgeDispatchWake>>;

fn notify_live_subscribers(subscribers: &mut WakeSubscriptions) {
    subscribers.retain(|_, sender| {
        if sender.receiver_count() == 0 {
            false
        } else {
            sender.send_modify(EdgeDispatchWake::recover);
            true
        }
    });
}

struct EdgeDispatchWakeHub {
    subscribers: tokio::sync::Mutex<WakeSubscriptions>,
    pool: Option<sqlx::Pool<MySql>>,
    running: AtomicBool,
}

struct WakeQueryConnection {
    inner: sqlx::pool::PoolConnection<MySql>,
    completed: bool,
}

#[derive(Debug, thiserror::Error)]
enum WakeQueryError {
    #[error("edge dispatch wake observer has no database pool")]
    Unconfigured,
    #[error("edge dispatch wake pool acquisition: {0}")]
    Acquire(#[source] sqlx::Error),
    #[error("edge dispatch wake query: {0}")]
    Query(#[source] sqlx::Error),
    #[error("edge dispatch wake result decode: {0}")]
    Decode(#[source] sqlx::Error),
}

impl WakeQueryError {
    fn query_outcome_unknown(&self) -> bool {
        matches!(self, Self::Query(error) if !matches!(error, sqlx::Error::Database(_)))
    }
}

impl Drop for WakeQueryConnection {
    fn drop(&mut self) {
        if !self.completed {
            // Dropping a SQLx query does not necessarily stop its server-side
            // execution. Never return an unfinished observer query to the pool.
            self.inner.close_on_drop();
        }
    }
}

impl Default for EdgeDispatchWakeHub {
    fn default() -> Self {
        Self {
            subscribers: tokio::sync::Mutex::new(WakeSubscriptions::new()),
            pool: None,
            running: AtomicBool::new(false),
        }
    }
}

impl EdgeDispatchWakeHub {
    fn new(pool: sqlx::Pool<MySql>) -> Self {
        Self {
            pool: Some(pool),
            ..Self::default()
        }
    }

    async fn subscribe(
        self: &Arc<Self>,
        user_id: &str,
        edge_agent_id: &str,
        connection_id: Option<&str>,
    ) -> watch::Receiver<EdgeDispatchWake> {
        let key = (
            user_id.to_owned(),
            edge_agent_id.to_owned(),
            connection_id.unwrap_or_default().to_owned(),
        );
        let mut subscribers = self.subscribers.lock().await;
        if let Some(sender) = subscribers.get(&key)
            && sender.receiver_count() > 0
        {
            let receiver = sender.subscribe();
            drop(subscribers);
            self.ensure_cross_pod_observer();
            return receiver;
        }
        let (sender, receiver) = tokio::sync::watch::channel(EdgeDispatchWake::default());
        subscribers.insert(key, sender);
        drop(subscribers);
        self.ensure_cross_pod_observer();
        receiver
    }

    async fn notify(&self, user_id: &str, edge_agent_id: &str, connection_id: Option<&str>) {
        let target = (
            user_id.to_owned(),
            edge_agent_id.to_owned(),
            connection_id.unwrap_or_default().to_owned(),
        );
        let subscribers = self.subscribers.lock().await;
        if let Some(sender) = subscribers.get(&target)
            && sender.receiver_count() > 0
        {
            sender.send_modify(EdgeDispatchWake::admitted);
        }
    }

    fn ensure_cross_pod_observer(self: &Arc<Self>) {
        if self.pool.is_none()
            || self
                .running
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return;
        }
        let observer = self.clone();
        tokio::spawn(async move {
            loop {
                match std::panic::AssertUnwindSafe(observer.clone().run())
                    .catch_unwind()
                    .await
                {
                    Ok(Ok(())) => return,
                    Ok(Err(error)) => tracing::warn!(
                        %error,
                        "edge dispatch wake observation lost; retrying after recovery"
                    ),
                    Err(_) => tracing::error!(
                        "edge dispatch wake observer panicked; retrying after recovery"
                    ),
                }
                // A disconnected query may still be executing on MatrixOne.
                // Limit retries while recovery wakes continue to make progress.
                if tokio::time::timeout(
                    EDGE_DISPATCH_WAKE_UNKNOWN_RETRY_DELAY,
                    observer.clone().run_recovery_only(),
                )
                .await
                .is_ok()
                {
                    return;
                }
            }
        });
    }

    async fn run_recovery_only(self: Arc<Self>) {
        loop {
            {
                let mut subscribers = self.subscribers.lock().await;
                notify_live_subscribers(&mut subscribers);
                if subscribers.is_empty() {
                    self.running.store(false, Ordering::Release);
                    return;
                }
            }
            tokio::time::sleep(EDGE_DISPATCH_WAKE_RECOVERY_INTERVAL).await;
        }
    }

    async fn run(self: Arc<Self>) -> Result<(), WakeQueryError> {
        let mut retry_delay = EDGE_DISPATCH_WAKE_POLL_INTERVAL;
        let pool_size = self
            .pool
            .as_ref()
            .map_or(1, |pool| pool.options().get_max_connections());
        if pool_size <= dispatch_claim_concurrency(pool_size) + 1 {
            // A pool this small cannot reserve a connection for both the
            // observer and claims. Use the existing recovery wake instead.
            self.run_recovery_only().await;
            return Ok(());
        }
        loop {
            let targets = {
                let mut subscribers = self.subscribers.lock().await;
                subscribers.retain(|_, sender| sender.receiver_count() > 0);
                if subscribers.is_empty() {
                    // Keep this transition under the subscription lock: a new
                    // subscriber will start a replacement after the lock drops.
                    self.running.store(false, Ordering::Release);
                    return Ok(());
                }
                subscribers.keys().cloned().collect::<Vec<_>>()
            };

            let mut failed = false;
            let mut found_pending = false;
            for batch in targets.chunks(EDGE_DISPATCH_WAKE_BATCH_SIZE) {
                let snapshots = {
                    let subscribers = self.subscribers.lock().await;
                    batch
                        .iter()
                        .filter_map(|key| {
                            subscribers
                                .get(key)
                                .map(|sender| (key, sender.clone(), *sender.borrow()))
                        })
                        .collect::<Vec<_>>()
                };
                let mut recovery = tokio::time::interval_at(
                    tokio::time::Instant::now() + EDGE_DISPATCH_WAKE_RECOVERY_INTERVAL,
                    EDGE_DISPATCH_WAKE_RECOVERY_INTERVAL,
                );
                recovery.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let mut stalled = false;
                let query = self.pending_targets(batch);
                tokio::pin!(query);
                let result = loop {
                    tokio::select! {
                        result = &mut query => break result,
                        _ = recovery.tick() => {
                            if !stalled {
                                tracing::warn!("edge dispatch wake observation is slow; using bounded recovery probes");
                                stalled = true;
                            }
                            // Keep the submitted query alive. Closing a client
                            // connection does not guarantee database cancellation.
                            let mut subscribers = self.subscribers.lock().await;
                            notify_live_subscribers(&mut subscribers);
                        }
                    }
                };
                match result {
                    Ok(pending) => {
                        found_pending |= !pending.is_empty();
                        let subscribers = self.subscribers.lock().await;
                        for (key, observed_sender, before_query) in snapshots {
                            if let Some(sender) = subscribers.get(key)
                                && sender.same_channel(&observed_sender)
                                && sender.receiver_count() > 0
                            {
                                let count = pending.get(key).copied().unwrap_or(0);
                                sender.send_if_modified(|wake| {
                                    wake.observe(before_query.revision, count)
                                });
                            }
                        }
                    }
                    Err(error) => {
                        if error.query_outcome_unknown() {
                            return Err(error);
                        }
                        failed = true;
                        tracing::warn!(
                            %error,
                            batch_size = batch.len(),
                            "edge dispatch wake observation failed; will retry"
                        );
                        let subscribers = self.subscribers.lock().await;
                        for target in batch {
                            if let Some(sender) = subscribers.get(target) {
                                sender.send_modify(EdgeDispatchWake::recover);
                            }
                        }
                    }
                }
            }
            if failed {
                retry_delay = retry_delay
                    .saturating_mul(2)
                    .min(EDGE_DISPATCH_WAKE_RETRY_MAX);
            } else {
                retry_delay = if found_pending {
                    EDGE_DISPATCH_WAKE_POLL_INTERVAL
                } else {
                    EDGE_DISPATCH_WAKE_IDLE_INTERVAL
                };
            }
            tokio::time::sleep(retry_delay).await;
        }
    }

    async fn pending_targets(
        &self,
        targets: &[WakeTarget],
    ) -> Result<HashMap<WakeTarget, usize>, WakeQueryError> {
        let pool = self.pool.as_ref().ok_or(WakeQueryError::Unconfigured)?;
        if !self.has_live_targets(targets).await {
            return Ok(HashMap::new());
        }
        let mut query = sqlx::QueryBuilder::<MySql>::new(
            "SELECT pending.user_id, pending.edge_agent_id, pending.connection_id, pending.pending_count
             FROM (
                 SELECT d.user_id, d.edge_agent_id, targets.column_2 AS connection_id,
                        COUNT(*) AS pending_count
                 FROM edge_pending_dispatch AS d JOIN (VALUES ",
        );
        let mut owners = HashSet::new();
        let mut agents = HashSet::new();
        let mut pairs = query.separated(", ");
        for (user, edge, connection) in targets {
            owners.insert(user.as_str());
            agents.insert(edge.as_str());
            pairs
                .push("ROW(")
                .push_bind_unseparated(user)
                .push_unseparated(", ")
                .push_bind_unseparated(edge)
                .push_unseparated(", ")
                .push_bind_unseparated(connection)
                .push_unseparated(")");
        }
        pairs.push_unseparated(
            ") AS targets ON d.user_id = targets.column_0 AND d.edge_agent_id = targets.column_1
             WHERE d.status = 'pending'",
        );
        // Keep both indexed reads bounded to this batch. The exact joins
        // still reject the cross-pairs those filters can match.
        let push_key_filters = |query: &mut sqlx::QueryBuilder<MySql>, prefixes: [&str; 2]| {
            for (prefix, keys) in prefixes.into_iter().zip([&owners, &agents]) {
                query.push(prefix);
                let mut filter = query.separated(", ");
                for &key in keys {
                    filter.push_bind(key);
                }
                filter.push_unseparated(")");
            }
        };
        push_key_filters(
            &mut query,
            [" AND d.user_id IN (", " AND d.edge_agent_id IN ("],
        );
        // Reduce the dispatch rows to wake targets before looking up leases.
        // This observation is a hint. The locking claim rechecks the lease.
        query
            .push(
                " GROUP BY d.user_id, d.edge_agent_id, targets.column_2) AS pending
                    LEFT JOIN edge_agent_registry AS r
                      ON r.user_id = pending.user_id AND r.edge_agent_id = pending.edge_agent_id
                     AND r.edge_id = pending.connection_id",
            )
            .push(AND_CLAIMABLE_EDGE_STATE_SQL)
            .push(AND_FRESH_EDGE_LEASE_SQL);
        push_key_filters(
            &mut query,
            [" AND r.user_id IN (", " AND r.edge_agent_id IN ("],
        );
        query.push(" WHERE pending.connection_id = '' OR r.edge_id IS NOT NULL");
        let connection = pool.acquire().await.map_err(WakeQueryError::Acquire)?;
        if !self.has_live_targets(targets).await {
            return Ok(HashMap::new());
        }
        let mut connection = WakeQueryConnection {
            inner: connection,
            completed: false,
        };
        let wanted: HashSet<_> = targets.iter().collect();
        let mut pending = HashMap::new();
        let mut rows = query.build().fetch(&mut *connection.inner);
        while let Some(row) = rows.try_next().await.map_err(WakeQueryError::Query)? {
            let user_id: String = row.try_get("user_id").map_err(WakeQueryError::Decode)?;
            let edge_agent_id: String = row
                .try_get("edge_agent_id")
                .map_err(WakeQueryError::Decode)?;
            let connection_id: String = row
                .try_get("connection_id")
                .map_err(WakeQueryError::Decode)?;
            let target = (user_id, edge_agent_id, connection_id);
            if wanted.contains(&target) {
                let count: i64 = row
                    .try_get("pending_count")
                    .map_err(WakeQueryError::Decode)?;
                pending.insert(target, count.min((RELAY_CLAIM_ROWS + 1) as i64) as usize);
            }
        }
        drop(rows);
        connection.completed = true;
        Ok(pending)
    }

    async fn has_live_targets(&self, targets: &[WakeTarget]) -> bool {
        let subscribers = self.subscribers.lock().await;
        targets.iter().any(|target| {
            subscribers
                .get(target)
                .is_some_and(|sender| sender.receiver_count() > 0)
        })
    }
}

const EDGE_DISPATCH_WAIT_BATCH_SIZE: usize = 128;
const EDGE_DISPATCH_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(100);
const EDGE_DISPATCH_WAIT_PARALLEL_AFTER: Duration = Duration::from_millis(1_250);
const EDGE_DISPATCH_WAIT_URGENT: Duration = Duration::from_secs(3);
const EDGE_DISPATCH_WAIT_YIELD_AFTER: Duration = Duration::from_millis(2_300);
const EDGE_DISPATCH_WAIT_READ_LIMIT: Duration = Duration::from_secs(30);
const EDGE_DISPATCH_WAIT_BACKOFF_MAX: Duration = Duration::from_secs(2);
const EDGE_DISPATCH_WAIT_URGENT_POLL_MAX: Duration = Duration::from_millis(500);
const EDGE_DISPATCH_WAIT_READ_RESERVE: Duration =
    EDGE_DISPATCH_WAIT_POLL_INTERVAL.saturating_mul(4);
const EDGE_DISPATCH_WAIT_UNKNOWN_ERROR_BUDGET: Duration = Duration::from_secs(30);
const EDGE_DISPATCH_WAKE_BATCH_SIZE: usize = 1024;
const EDGE_DISPATCH_WAKE_POLL_INTERVAL: Duration = Duration::from_millis(100);
const EDGE_DISPATCH_WAKE_IDLE_INTERVAL: Duration = Duration::from_millis(500);
const EDGE_DISPATCH_WAKE_RECOVERY_INTERVAL: Duration = Duration::from_secs(2);
const EDGE_DISPATCH_WAKE_RETRY_MAX: Duration = Duration::from_secs(2);
const EDGE_DISPATCH_WAKE_UNKNOWN_RETRY_DELAY: Duration = Duration::from_secs(10);

type WaitResolution = Result<Option<String>, String>;
type WaitSender = watch::Sender<Option<WaitResolution>>;
type WaitSubscription = (EdgeDispatchIdentity, WaitSender);

#[derive(PartialEq, Eq)]
enum WaitRead {
    Ready {
        since: tokio::time::Instant,
        delay: Duration,
    },
    Reading(usize),
}

struct WaitRetry {
    group: Arc<()>,
    next_delay: Duration,
    batch_limit: usize,
}

struct ReadAttempt {
    slot: usize,
    batch: Vec<WaitSubscription>,
    started: tokio::time::Instant,
    last_row: std::sync::Mutex<tokio::time::Instant>,
    reading: AtomicBool,
    reclaim: Notify,
}

struct ReadHandoff {
    predecessor: Arc<ReadAttempt>,
    started: tokio::time::Instant,
}

impl ReadAttempt {
    fn idle_for(&self, now: tokio::time::Instant) -> Duration {
        now.saturating_duration_since(*self.last_row.lock().unwrap())
    }

    fn cover_live_deadlines(&self, waiters: &mut DispatchWaiters, now: tokio::time::Instant) {
        for (key, sender) in &self.batch {
            if let Some(waiter) = waiters.get_mut(key)
                && waiter.sender.same_channel(sender)
                && waiter.read == WaitRead::Reading(self.slot)
            {
                waiter.covered_deadline = waiter.deadline(now);
            }
        }
    }
}

type DispatchWaiters = HashMap<EdgeDispatchIdentity, EdgeDispatchWaiter>;

fn urgent_deadline(
    deadline: Option<tokio::time::Instant>,
    now: tokio::time::Instant,
) -> Option<tokio::time::Instant> {
    deadline.filter(|deadline| *deadline <= now + EDGE_DISPATCH_WAIT_URGENT)
}

struct EdgeDispatchWaitCoordinator {
    pool: sqlx::Pool<sqlx::MySql>,
    waiters: tokio::sync::Mutex<DispatchWaiters>,
    handoff: std::sync::Mutex<Option<ReadHandoff>>,
    running: AtomicBool,
    /// Attached by `DatabaseEdgeDispatchService::with_metrics`; unknown-outcome
    /// accounting is best effort when no metrics handle was attached.
    metrics: std::sync::OnceLock<SharedMultiAgentMetrics>,
}

struct EdgeDispatchWaiter {
    sender: WaitSender,
    // Each caller owns its deadline for as long as its result subscription lives.
    deadlines: Vec<Weak<tokio::time::Instant>>,
    unknown_since: Option<tokio::time::Instant>,
    read: WaitRead,
    covered_deadline: Option<tokio::time::Instant>,
    poll_delay: Duration,
    retry: Option<WaitRetry>,
}

impl EdgeDispatchWaiter {
    fn new(sender: WaitSender) -> Self {
        Self {
            sender,
            deadlines: Vec::new(),
            unknown_since: None,
            read: WaitRead::Ready {
                since: tokio::time::Instant::now(),
                delay: Duration::ZERO,
            },
            covered_deadline: None,
            poll_delay: EDGE_DISPATCH_WAIT_POLL_INTERVAL,
            retry: None,
        }
    }

    fn deadline(&self, now: tokio::time::Instant) -> Option<tokio::time::Instant> {
        self.deadlines
            .iter()
            .filter_map(Weak::upgrade)
            .map(|deadline| *deadline)
            .filter(|deadline| now < *deadline)
            .min()
    }

    fn ready_at(
        &self,
        since: tokio::time::Instant,
        delay: Duration,
        deadline: Option<tokio::time::Instant>,
    ) -> tokio::time::Instant {
        let ordinary = since + delay;
        let Some(deadline) = deadline else {
            return ordinary;
        };
        // A failure backs off requests that already had a turn.
        // A different live deadline can move one retry forward.
        if self.retry.is_some() && self.covered_deadline == Some(deadline) {
            return ordinary;
        }
        let cadence_at =
            |window, cadence| (since + cadence).max(deadline.checked_sub(window).unwrap_or(since));
        ordinary
            .min(cadence_at(
                EDGE_DISPATCH_WAIT_URGENT,
                EDGE_DISPATCH_WAIT_URGENT_POLL_MAX,
            ))
            .min(cadence_at(
                EDGE_DISPATCH_WAIT_URGENT_POLL_MAX,
                EDGE_DISPATCH_WAIT_POLL_INTERVAL,
            ))
    }

    fn observed_pending(&mut self, now: tokio::time::Instant) {
        self.unknown_since = None;
        self.retry = None;
        let delay = self.poll_delay;
        self.poll_delay = (2 * delay).min(EDGE_DISPATCH_WAIT_BACKOFF_MAX);
        self.read = WaitRead::Ready { since: now, delay };
    }

    fn batch_limit(&self) -> usize {
        self.retry
            .as_ref()
            .map_or(EDGE_DISPATCH_WAIT_BATCH_SIZE, |retry| retry.batch_limit)
    }

    fn shares_retry_batch(&self, other: &Self) -> bool {
        match (&self.retry, &other.retry) {
            (Some(a), Some(b)) => Arc::ptr_eq(&a.group, &b.group),
            (None, None) => true,
            _ => false,
        }
    }

    fn defer_read(
        &mut self,
        now: tokio::time::Instant,
        group: &Arc<()>,
        stalled_size: Option<usize>,
    ) {
        let delay = self
            .retry
            .as_ref()
            .map_or(EDGE_DISPATCH_WAIT_POLL_INTERVAL, |retry| retry.next_delay);
        let batch_limit = self.batch_limit();
        self.retry = Some(WaitRetry {
            group: group.clone(),
            next_delay: (2 * delay).min(EDGE_DISPATCH_WAIT_BACKOFF_MAX),
            batch_limit: stalled_size.map_or(batch_limit, |size| batch_limit.min(size.div_ceil(2))),
        });
        let delay = if stalled_size == Some(1) {
            EDGE_DISPATCH_WAIT_BACKOFF_MAX
        } else {
            delay
        };
        self.read = WaitRead::Ready { since: now, delay };
    }

    fn should_retry(&mut self, failure: &ObservationFailure, now: tokio::time::Instant) -> bool {
        match failure {
            ObservationFailure::Permanent => false,
            ObservationFailure::Transient => true,
            ObservationFailure::Unknown => {
                now.duration_since(*self.unknown_since.get_or_insert(now))
                    < EDGE_DISPATCH_WAIT_UNKNOWN_ERROR_BUDGET
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum WaitObservationError {
    #[error("edge_dispatch batched wait_result: {0}")]
    Query(#[source] sqlx::Error),
    #[error("{0}")]
    Invalid(String),
    #[error("edge_dispatch result read stalled")]
    ReadStalled,
}

#[derive(Debug, PartialEq, Eq)]
enum ObservationFailure {
    Permanent,
    Transient,
    Unknown,
}

fn database_observation_failure(state: Option<&str>, number: Option<u16>) -> ObservationFailure {
    // MatrixOne sends its native error number alongside a generic HY000
    // SQLSTATE for both invalid input and temporary service failures.
    if number.is_some_and(|number| (20500..=20508).contains(&number))
        || matches!(number, Some(20634 | 20635))
        || number == Some(1461) // MySQL prepared-statement capacity exhausted.
        || state.is_some_and(|state| state.starts_with("08") || state.starts_with("40"))
    {
        ObservationFailure::Transient
    } else if number == Some(20301)
        || state.is_some_and(|state| state.starts_with("42") || state.starts_with("28"))
    {
        ObservationFailure::Permanent
    } else {
        ObservationFailure::Unknown
    }
}

impl From<String> for WaitObservationError {
    fn from(error: String) -> Self {
        Self::Invalid(error)
    }
}

impl WaitObservationError {
    fn classification(&self) -> ObservationFailure {
        match self {
            Self::Query(error) => classify_dispatch_database_error(error),
            Self::Invalid(_) => ObservationFailure::Permanent,
            Self::ReadStalled => ObservationFailure::Transient,
        }
    }
}

fn classify_dispatch_database_error(error: &sqlx::Error) -> ObservationFailure {
    match error {
        sqlx::Error::Database(error) => database_observation_failure(
            error.code().as_deref(),
            error
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .map(|error| error.number()),
        ),
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::WorkerCrashed => ObservationFailure::Transient,
        _ => ObservationFailure::Permanent,
    }
}

impl EdgeDispatchWaitCoordinator {
    fn new(pool: sqlx::Pool<sqlx::MySql>) -> Self {
        Self {
            pool,
            waiters: tokio::sync::Mutex::new(DispatchWaiters::default()),
            handoff: std::sync::Mutex::new(None),
            running: AtomicBool::new(false),
            metrics: std::sync::OnceLock::new(),
        }
    }

    fn handoff_started(&self, attempt: &ReadAttempt) -> Option<tokio::time::Instant> {
        self.handoff
            .lock()
            .unwrap()
            .as_ref()
            .filter(|handoff| std::ptr::eq(handoff.predecessor.as_ref(), attempt))
            .map(|handoff| handoff.started)
    }

    async fn acquire(self: &Arc<Self>) -> Result<CancellationSafePoolConnection, sqlx::Error> {
        let coordinator = self.clone();
        CancellationSafePoolConnection::acquire_with_wait(&self.pool, move || {
            if let Some(handoff) = coordinator.handoff.lock().unwrap().as_ref() {
                handoff.predecessor.reclaim.notify_one();
            }
        })
        .await
    }

    fn resolve_observation_error(
        &self,
        waiter: EdgeDispatchWaiter,
        failure: &ObservationFailure,
        error: &str,
    ) {
        // One identity can have multiple subscribers. Count the identity only
        // when at least one subscriber is still present to receive the error.
        if waiter.sender.send(Some(Err(error.to_string()))).is_ok()
            && matches!(failure, ObservationFailure::Unknown)
            && let Some(metrics) = self.metrics.get()
        {
            metrics
                .dispatch_observation_unknown_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    async fn subscribe(
        self: &Arc<Self>,
        identity: EdgeDispatchIdentity,
        deadline: Option<&Arc<tokio::time::Instant>>,
    ) -> watch::Receiver<Option<WaitResolution>> {
        let receiver = {
            let mut waiters = self.waiters.lock().await;
            let (waiter, receiver) = if let Some(waiter) = waiters
                .get_mut(&identity)
                .filter(|waiter| !waiter.sender.is_closed())
            {
                let receiver = waiter.sender.subscribe();
                (waiter, receiver)
            } else {
                let (sender, receiver) = watch::channel(None);
                let waiter = waiters
                    .entry(identity)
                    .insert_entry(EdgeDispatchWaiter::new(sender))
                    .into_mut();
                (waiter, receiver)
            };
            if let Some(deadline) = deadline {
                waiter
                    .deadlines
                    .retain(|deadline| deadline.strong_count() != 0);
                waiter.deadlines.push(Arc::downgrade(deadline));
            }
            receiver
        };
        if self
            .running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let coordinator = self.clone();
            tokio::spawn(async move { coordinator.run().await });
        }
        receiver
    }

    async fn run(self: Arc<Self>) {
        // Keep regular reads within their existing share of the pool. An
        // urgent handoff can overlap one read within the configured limit.
        let max_connections = self.pool.options().get_max_connections();
        let regular_slots = if max_connections > 2 { 2 } else { 1 };
        let mut slots = [None::<Arc<ReadAttempt>>, None, None];
        let slots = &mut slots[..(regular_slots + 1).min(max_connections as usize)];
        let mut reads = FuturesUnordered::<BoxFuture<'static, usize>>::new();
        loop {
            let now = tokio::time::Instant::now();
            let mut next_scan = now + EDGE_DISPATCH_WAIT_POLL_INTERVAL;
            let mut waiters = self.waiters.lock().await;
            waiters.retain(|_, waiter| !waiter.sender.is_closed());
            if waiters.is_empty() && reads.is_empty() {
                self.running.store(false, Ordering::Release);
                return;
            }

            let handoff_deadline = {
                let handoff = self.handoff.lock().unwrap();
                handoff.as_ref().map(|handoff| {
                    let retire_at = handoff.started + EDGE_DISPATCH_WAIT_READ_RESERVE;
                    if retire_at <= now {
                        handoff.predecessor.reclaim.notify_one();
                    } else {
                        next_scan = next_scan.min(retire_at);
                    }
                    retire_at
                })
            };

            let mut deadlines = [None; 3];
            let mut revised = [None; 3];
            let mut ready = Vec::new();
            for (identity, waiter) in &*waiters {
                let deadline = waiter.deadline(now);
                let urgent = urgent_deadline(deadline, now);
                match waiter.read {
                    WaitRead::Ready { since, delay } => {
                        let at = waiter.ready_at(since, delay, deadline);
                        if at <= now {
                            ready.push(((urgent.is_none(), urgent, at), identity, waiter));
                        } else if deadline.is_some_and(|deadline| {
                            deadline <= now + EDGE_DISPATCH_WAIT_URGENT_POLL_MAX
                        }) {
                            next_scan = next_scan.min(at);
                        }
                    }
                    WaitRead::Reading(slot) => {
                        deadlines[slot] = deadlines[slot].into_iter().chain(deadline).min();
                        if urgent != waiter.covered_deadline {
                            revised[slot] = revised[slot].into_iter().chain(urgent).min();
                        }
                    }
                }
            }

            let first = ready.iter().min_by_key(|(priority, _, _)| *priority);
            let urgent = first.and_then(|(priority, _, _)| priority.1);
            let spare_slot = slots.iter().position(Option::is_none);
            // The predecessor lends its regular slot until the original
            // handoff deadline. A completed successor frees it for the next one.
            let free_slot = spare_slot.filter(|_| {
                reads.len() < regular_slots
                    || (urgent.is_some() && handoff_deadline.is_some_and(|at| now < at))
            });
            let queued = urgent.filter(|_| free_slot.is_none());
            let waiting_for_slot = free_slot.is_none() && !ready.is_empty();
            let reclaim = slots
                .iter()
                .flatten()
                .filter(|attempt| {
                    let deadline = deadlines[attempt.slot];
                    let idle = attempt.idle_for(now);
                    let age = now.saturating_duration_since(attempt.started);
                    let watchdog = (idle >= EDGE_DISPATCH_WAIT_READ_LIMIT
                        && (deadline.is_none() || waiting_for_slot))
                        || (waiting_for_slot
                            && deadline.is_none()
                            && age >= EDGE_DISPATCH_WAIT_READ_LIMIT);
                    let demand = queued.into_iter().chain(revised[attempt.slot]).min();
                    let contended = demand.is_some_and(|demand| {
                        let last_start = demand
                            .checked_sub(EDGE_DISPATCH_WAIT_READ_RESERVE)
                            .unwrap_or(now);
                        let earlier = deadline.is_none_or(|current| demand <= current);
                        if last_start > now {
                            next_scan = next_scan.min(last_start);
                            queued == Some(demand)
                                && earlier
                                && idle >= EDGE_DISPATCH_WAIT_YIELD_AFTER
                        } else {
                            idle >= EDGE_DISPATCH_WAIT_YIELD_AFTER
                                || (earlier && age >= EDGE_DISPATCH_WAIT_POLL_INTERVAL)
                        }
                    });
                    contended || watchdog
                })
                .max_by_key(|attempt| {
                    let deadline = deadlines[attempt.slot];
                    (
                        deadline.is_none(),
                        deadline,
                        std::cmp::Reverse(attempt.started),
                    )
                });
            let yielded = reclaim.filter(|attempt| {
                queued.is_some_and(|queued| {
                    revised[attempt.slot]
                        .is_none_or(|revised| queued <= revised + EDGE_DISPATCH_WAIT_POLL_INTERVAL)
                })
            });
            let (next_slot, previous) = match reclaim {
                Some(attempt) => {
                    let revised_deadline = revised[attempt.slot];
                    // Issue the queued read at its normal turn. The pool
                    // determines whether it can overlap the in-flight read.
                    let overlap = spare_slot.filter(|_| {
                        handoff_deadline.is_none()
                            && queued
                                .is_some_and(|queued| revised_deadline.is_none_or(|d| queued < d))
                            && urgent_deadline(deadlines[attempt.slot], now).is_some()
                            && attempt.reading.load(Ordering::Relaxed)
                    });
                    if let Some(slot) = overlap {
                        (Some(slot), Some(attempt.clone()))
                    } else {
                        attempt.reclaim.notify_one();
                        (None, None)
                    }
                }
                None => (free_slot, None),
            };
            let next_read = if let Some(&(priority, _, first)) = first
                && let Some(slot) = next_slot
                && (previous.is_some()
                    || reads.is_empty()
                    || slots.iter().flatten().any(|attempt| {
                        now >= attempt.started + EDGE_DISPATCH_WAIT_PARALLEL_AFTER
                            || (urgent.is_some()
                                && (priority.2 > attempt.started
                                    || now >= attempt.started + EDGE_DISPATCH_WAIT_POLL_INTERVAL))
                    })) {
                let limit = first.batch_limit();
                let pending = first.poll_delay > EDGE_DISPATCH_WAIT_POLL_INTERVAL;
                // A spare background read serves the oldest due work before
                // coalescing rows that the slow stream made ready later.
                let due_through = (urgent.is_none() && !reads.is_empty())
                    .then(|| priority.2 + EDGE_DISPATCH_WAIT_POLL_INTERVAL);
                // Keep slow background work and already-observed keys out
                // of a deadline-sensitive first read. Failed reads also
                // retry in their own batches.
                ready.retain(|(priority, _, waiter)| {
                    first.shares_retry_batch(waiter)
                        && due_through.is_none_or(|through| priority.2 <= through)
                        && (urgent.is_none()
                            || (priority.1.is_some()
                                && (waiter.poll_delay > EDGE_DISPATCH_WAIT_POLL_INTERVAL)
                                    == pending))
                });
                if ready.len() > limit {
                    ready.select_nth_unstable_by_key(limit, |(priority, _, _)| *priority);
                    ready.truncate(limit);
                }
                let batch: Vec<_> = ready
                    .into_iter()
                    .map(|(_, key, waiter)| (key.clone(), waiter.sender.clone()))
                    .collect();
                Some((slot, batch))
            } else {
                None
            };
            if let Some(attempt) = yielded {
                // The retry honors backoff for deadlines live at handoff.
                attempt.cover_live_deadlines(&mut waiters, now);
            }
            if let Some((slot, batch)) = next_read {
                for (key, _) in &batch {
                    let waiter = waiters.get_mut(key).unwrap();
                    waiter.read = WaitRead::Reading(slot);
                    waiter.covered_deadline = waiter.deadline(now);
                }
                let attempt = Arc::new(ReadAttempt {
                    slot,
                    batch,
                    started: now,
                    last_row: std::sync::Mutex::new(now),
                    reading: AtomicBool::new(false),
                    reclaim: Notify::new(),
                });
                if let Some(predecessor) = previous {
                    *self.handoff.lock().unwrap() = Some(ReadHandoff {
                        predecessor,
                        started: now,
                    });
                }
                slots[slot] = Some(attempt.clone());
                let coordinator = self.clone();
                reads.push(
                    async move {
                        coordinator.poll_batch(&attempt).await;
                        slot
                    }
                    .boxed(),
                );
            }
            drop(waiters);

            tokio::select! {
                Some(slot) = reads.next(), if !reads.is_empty() => {
                    slots[slot] = None;
                    let mut handoff = self.handoff.lock().unwrap();
                    if handoff.as_ref().is_some_and(|handoff| handoff.predecessor.slot == slot) {
                        *handoff = None;
                    }
                },
                _ = tokio::time::sleep_until(next_scan) => {}
            }
        }
    }

    async fn poll_batch(self: &Arc<Self>, attempt: &ReadAttempt) {
        let mut unread: HashMap<_, _> = attempt
            .batch
            .iter()
            .map(|(key, sender)| (key, sender))
            .collect();
        let failure = match self.read_batch(&mut unread, attempt).await {
            Ok(false) => return,
            Ok(true) => None,
            Err(error) => {
                tracing::warn!(%error, unread = unread.len(), "edge_dispatch batched result observation failed");
                // One token per failed attempt keeps independent failures separate.
                Some((
                    error.classification(),
                    error.to_string(),
                    matches!(error, WaitObservationError::ReadStalled).then_some(unread.len()),
                    Arc::new(()),
                ))
            }
        };
        if unread.is_empty() {
            return;
        }

        let now = tokio::time::Instant::now();
        let retry_from = if matches!(&failure, Some((_, _, Some(_), _))) {
            // The old read's retry window starts when its turn was handed off.
            self.handoff_started(attempt).unwrap_or(now)
        } else {
            now
        };
        let mut waiters = self.waiters.lock().await;
        for (identity, sender) in unread {
            let Some(waiter) = waiters.get_mut(identity).filter(|waiter| {
                waiter.read == WaitRead::Reading(attempt.slot)
                    && waiter.sender.same_channel(sender)
                    && !sender.is_closed()
            }) else {
                continue;
            };
            if let Some((failure, message, stalled_size, group)) = &failure {
                if waiter.should_retry(failure, now) {
                    waiter.defer_read(retry_from, group, *stalled_size);
                } else {
                    self.resolve_observation_error(
                        waiters.remove(identity).unwrap(),
                        failure,
                        message,
                    );
                }
            } else {
                let waiter = waiters.remove(identity).unwrap();
                let _ = waiter.sender.send(Some(Ok(None)));
            }
        }
    }

    /// A clean protocol end is the only evidence that an unread key is absent.
    async fn read_batch(
        self: &Arc<Self>,
        unread: &mut HashMap<&EdgeDispatchIdentity, &WaitSender>,
        attempt: &ReadAttempt,
    ) -> Result<bool, WaitObservationError> {
        let mut connection = tokio::select! {
            biased;
            _ = wait_for_unused_batch(unread.values().copied()) => return Ok(false),
            _ = attempt.reclaim.notified() => return Err(WaitObservationError::Query(sqlx::Error::PoolTimedOut)),
            result = self.acquire() => result,
        }
        .map_err(WaitObservationError::Query)?;
        // Pool checkout can wait after the batch was selected. Bind only
        // keys that still have a subscriber when the statement is sent.
        unread.retain(|_, sender| !sender.is_closed() && sender.borrow().is_none());
        let result = if unread.is_empty() {
            Ok(true)
        } else {
            attempt.reading.store(true, Ordering::Relaxed);
            self.stream_batch(unread, connection.connection_mut(), attempt)
                .await
        };
        if matches!(result, Ok(true)) {
            connection.release();
        } else {
            connection.discard();
        }
        result
    }

    async fn stream_batch(
        &self,
        unread: &mut HashMap<&EdgeDispatchIdentity, &WaitSender>,
        connection: &mut sqlx::MySqlConnection,
        attempt: &ReadAttempt,
    ) -> Result<bool, WaitObservationError> {
        let mut query = sqlx::QueryBuilder::<MySql>::new(
            "SELECT user_id, session_id, run_id, turn_chain_id, request_id, \
                    status, result_json \
             FROM edge_pending_dispatch WHERE ",
        );
        push_edge_dispatch_keys(&mut query, unread.keys().copied());
        let mut rows = query.build().fetch(connection);
        while !unread.is_empty() {
            let row = tokio::select! {
                biased;
                row = rows.try_next() => row.map_err(WaitObservationError::Query)?,
                _ = attempt.reclaim.notified() => return Err(WaitObservationError::ReadStalled),
                _ = wait_for_unused_batch(unread.values().copied()) => break,
            };
            let Some(row) = row else { return Ok(true) };
            let identity = EdgeDispatchIdentity::new(
                row.string_column("user_id")
                    .map_err(|error| edge_dispatch_decode_error("wait", "user_id", error))?,
                row.string_column("session_id")
                    .map_err(|error| edge_dispatch_decode_error("wait", "session_id", error))?,
                row.string_column("run_id")
                    .map_err(|error| edge_dispatch_decode_error("wait", "run_id", error))?,
                row.string_column("turn_chain_id")
                    .map_err(|error| edge_dispatch_decode_error("wait", "turn_chain_id", error))?,
                row.string_column("request_id")
                    .map_err(|error| edge_dispatch_decode_error("wait", "request_id", error))?,
            );
            let Some(sender) = unread
                .remove(&identity)
                .filter(|sender| !sender.is_closed())
            else {
                continue;
            };
            let result = decode_wait_row(&row, &identity);
            let mut waiters = self.waiters.lock().await;
            if let std::collections::hash_map::Entry::Occupied(mut entry) = waiters.entry(identity)
                && entry.get().sender.same_channel(sender)
                && entry.get().read == WaitRead::Reading(attempt.slot)
                && !sender.is_closed()
            {
                let now = tokio::time::Instant::now();
                *attempt.last_row.lock().unwrap() = now;
                match result {
                    Ok(None) => entry.get_mut().observed_pending(now),
                    result => {
                        let _ = entry.remove().sender.send(Some(result));
                    }
                }
            }
        }

        // Used evidence is complete or its subscribers have left. Give the
        // rest of the response one interval to reach a clean protocol end.
        let tail = tokio::select! {
            biased;
            result = tokio::time::timeout(
                EDGE_DISPATCH_WAIT_POLL_INTERVAL,
                rows.try_for_each(|_| std::future::ready(Ok(()))),
            ) => result,
            _ = attempt.reclaim.notified(), if self.handoff_started(attempt).is_some() => return Ok(false),
        };
        if let Ok(Err(error)) = &tail {
            tracing::debug!(%error, "edge_dispatch result stream failed while draining");
        }
        Ok(matches!(tail, Ok(Ok(()))))
    }

    async fn resolve(&self, identity: &EdgeDispatchIdentity, result_json: &str) {
        if let Some(waiter) = self.waiters.lock().await.remove(identity) {
            let _ = waiter.sender.send(Some(Ok(Some(result_json.to_string()))));
        }
    }
}

fn decode_wait_row(row: &sqlx::mysql::MySqlRow, identity: &EdgeDispatchIdentity) -> WaitResolution {
    let status: &str = row
        .try_get("status")
        .map_err(|error| edge_dispatch_decode_error("wait", "status", error))?;
    let result_json: Option<&str> = row
        .try_get("result_json")
        .map_err(|error| edge_dispatch_decode_error("wait", "result_json", error))?;
    if !edge_dispatch_status(status, result_json).is_terminal() {
        return Ok(None);
    }
    result_json
        .map(|json| Some(json.to_owned()))
        .ok_or_else(|| {
            format!(
                "edge_dispatch terminal identity {} has no result evidence",
                identity.request_id
            )
        })
}

async fn wait_for_unused_batch<'a>(senders: impl Iterator<Item = &'a WaitSender> + Clone) {
    // One live receiver is enough to keep the read useful.
    while let Some(sender) = senders.clone().find(|sender| !sender.is_closed()) {
        sender.closed().await;
    }
}

// MatrixOne rejects a row-value IN for the turn-scoped primary key.
fn push_edge_dispatch_keys<'q>(
    query: &mut sqlx::QueryBuilder<MySql>,
    identities: impl IntoIterator<Item = &'q EdgeDispatchIdentity>,
) {
    let mut keys = query.separated(" OR ");
    for identity in identities {
        keys.push("(user_id = ")
            .push_bind_unseparated(&identity.user_id)
            .push_unseparated(" AND session_id = ")
            .push_bind_unseparated(&identity.session_id)
            .push_unseparated(" AND run_id = ")
            .push_bind_unseparated(&identity.run_id)
            .push_unseparated(" AND turn_chain_id = ")
            .push_bind_unseparated(&identity.turn_chain_id)
            .push_unseparated(" AND request_id = ")
            .push_bind_unseparated(&identity.request_id)
            .push_unseparated(")");
    }
}

fn edge_dispatch_decode_error(context: &str, column: &'static str, error: sqlx::Error) -> String {
    format!("edge_dispatch {context} decode `{column}`: {error}")
}

fn decode_claimed_dispatch_row(row: &impl EdgeDispatchDbRow) -> Result<EdgeDispatchRow, String> {
    Ok(EdgeDispatchRow {
        user_id: row
            .string_column("user_id")
            .map_err(|e| edge_dispatch_decode_error("poll row", "user_id", e))?,
        session_id: row
            .string_column("session_id")
            .map_err(|e| edge_dispatch_decode_error("poll row", "session_id", e))?,
        run_id: row
            .string_column("run_id")
            .map_err(|e| edge_dispatch_decode_error("poll row", "run_id", e))?,
        turn_chain_id: row
            .string_column("turn_chain_id")
            .map_err(|e| edge_dispatch_decode_error("poll row", "turn_chain_id", e))?,
        edge_agent_id: row
            .string_column("edge_agent_id")
            .map_err(|e| edge_dispatch_decode_error("poll row", "edge_agent_id", e))?,
        request_id: row
            .string_column("request_id")
            .map_err(|e| edge_dispatch_decode_error("poll row", "request_id", e))?,
        payload_json: row
            .string_column("payload_json")
            .map_err(|e| edge_dispatch_decode_error("poll row", "payload_json", e))?,
        payload_capacity: None,
        pending_wait_us: non_negative_i64_column(row, "pending_wait_us", "poll row")? as u64,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct EdgeDispatchBacklogRow {
    pending_rows: u64,
    dispatched_rows: u64,
    oldest_pending_age_ms: u64,
    oldest_dispatched_age_ms: u64,
}

fn edge_dispatch_failed_result_json(request_id: serde_json::Value, output: String) -> String {
    serde_json::json!({
        "request_id": request_id,
        "status": "error",
        "output": output,
        "duration_ms": 0,
    })
    .to_string()
}

impl EdgeDispatchBacklogRow {
    fn empty() -> Self {
        Self {
            pending_rows: 0,
            dispatched_rows: 0,
            oldest_pending_age_ms: 0,
            oldest_dispatched_age_ms: 0,
        }
    }
}

const EDGE_DISPATCH_BACKLOG_SQL: &str = "SELECT \
    CAST(COALESCE(SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END), 0) AS SIGNED) AS pending_rows, \
    CAST(COALESCE(SUM(CASE WHEN status = 'dispatched' THEN 1 ELSE 0 END), 0) AS SIGNED) AS dispatched_rows, \
    CAST(CASE \
        WHEN MIN(CASE WHEN status = 'pending' THEN created_at ELSE NULL END) IS NULL \
            OR MIN(CASE WHEN status = 'pending' THEN created_at ELSE NULL END) > NOW(6) THEN 0 \
        ELSE TIMESTAMPDIFF(MICROSECOND, MIN(CASE WHEN status = 'pending' THEN created_at ELSE NULL END), NOW(6)) \
    END AS SIGNED) AS oldest_pending_age_us, \
    CAST(CASE \
        WHEN MIN(CASE WHEN status = 'dispatched' THEN created_at ELSE NULL END) IS NULL \
            OR MIN(CASE WHEN status = 'dispatched' THEN created_at ELSE NULL END) > NOW(6) THEN 0 \
        ELSE TIMESTAMPDIFF(MICROSECOND, MIN(CASE WHEN status = 'dispatched' THEN created_at ELSE NULL END), NOW(6)) \
    END AS SIGNED) AS oldest_dispatched_age_us \
    FROM edge_pending_dispatch \
    WHERE status IN ('pending', 'dispatched')";

fn non_negative_i64_column(
    row: &impl EdgeDispatchDbRow,
    column: &'static str,
    context: &str,
) -> Result<i64, String> {
    let value = row
        .i64_column(column)
        .map_err(|e| edge_dispatch_decode_error(context, column, e))?;
    if value < 0 {
        return Err(format!(
            "edge_dispatch {context} decode `{column}`: negative value {value}"
        ));
    }
    Ok(value)
}

fn micros_to_millis(us: u64) -> u64 {
    us.saturating_add(999) / 1000
}

fn decode_backlog_row(row: &impl EdgeDispatchDbRow) -> Result<EdgeDispatchBacklogRow, String> {
    Ok(EdgeDispatchBacklogRow {
        pending_rows: non_negative_i64_column(row, "pending_rows", "backlog row")? as u64,
        dispatched_rows: non_negative_i64_column(row, "dispatched_rows", "backlog row")? as u64,
        oldest_pending_age_ms: micros_to_millis(non_negative_i64_column(
            row,
            "oldest_pending_age_us",
            "backlog row",
        )? as u64),
        oldest_dispatched_age_ms: micros_to_millis(non_negative_i64_column(
            row,
            "oldest_dispatched_age_us",
            "backlog row",
        )? as u64),
    })
}

fn apply_backlog_metrics(metrics: &SharedMultiAgentMetrics, backlog: EdgeDispatchBacklogRow) {
    metrics
        .dispatch_pending_rows
        .store(backlog.pending_rows, Ordering::Relaxed);
    metrics
        .dispatch_dispatched_rows
        .store(backlog.dispatched_rows, Ordering::Relaxed);
    metrics
        .dispatch_oldest_pending_age_ms
        .store(backlog.oldest_pending_age_ms, Ordering::Relaxed);
    metrics
        .dispatch_oldest_dispatched_age_ms
        .store(backlog.oldest_dispatched_age_ms, Ordering::Relaxed);
}

/// Refresh DB-authoritative edge dispatch backlog gauges.
///
/// Hot-path counters are process-local approximations. This scrape-time query
/// gives operators the cross-pod truth for queue depth and oldest pending age.
pub async fn refresh_edge_dispatch_backlog_metrics(
    shared: &astra_core::SharedPool,
    metrics: &SharedMultiAgentMetrics,
) -> Result<(), String> {
    let row = sqlx::query(EDGE_DISPATCH_BACKLOG_SQL)
        .fetch_optional(shared.get())
        .await
        .map_err(|e| format!("edge_dispatch backlog metrics SELECT: {e}"))?;
    let backlog = match row {
        Some(row) => decode_backlog_row(&row)?,
        None => EdgeDispatchBacklogRow::empty(),
    };
    apply_backlog_metrics(metrics, backlog);
    Ok(())
}

fn validate_claimed_dispatch_update_count(expected: usize, actual: u64) -> Result<(), String> {
    if actual == expected as u64 {
        return Ok(());
    }
    Err(format!(
        "edge_dispatch poll UPDATE claimed {expected} rows but updated {actual}"
    ))
}

impl DatabaseEdgeDispatchService {
    async fn fail_dispatch_matching(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        reason: &str,
        pending_only: bool,
    ) -> Result<bool, String> {
        let cancelled = reason == EDGE_DISPATCH_CANCELLED_REASON;
        let server_receipt = if cancelled {
            // This is the dispatch protocol's machine-owned reason code.
            Some(EdgeDispatchServerReceiptKind::Cancelled)
        } else if pending_only {
            Some(EdgeDispatchServerReceiptKind::ExpiredBeforeClaim)
        } else {
            None
        };
        let result_json = if let Some(kind) = server_receipt {
            serde_json::to_string(&EdgeDispatchServerReceipt {
                kind,
                identity: identity.clone(),
                edge_agent_id: edge_agent_id.to_owned(),
            })
            .map_err(|error| format!("edge dispatch receipt serialization: {error}"))?
        } else {
            edge_dispatch_failed_result_json(
                identity.request_id_json_value(),
                format!("edge dispatch {reason}"),
            )
        };
        // Cancellation stops an unclaimed relay. Once claimed, cancellation is
        // only a request: keep the dispatch available for its actual result or
        // the relay's authoritative unsent receipt.
        let query = if pending_only || cancelled {
            "UPDATE edge_pending_dispatch \
             SET status = 'failed', result_json = ?, completed_at = NOW(6), payload_json = NULL \
             WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? \
               AND request_id = ? AND edge_agent_id = ? AND status = 'pending'"
        } else {
            "UPDATE edge_pending_dispatch \
             SET status = 'failed', result_json = ?, completed_at = NOW(6), payload_json = NULL \
             WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? \
               AND request_id = ? AND edge_agent_id = ? \
               AND status IN ('pending', 'dispatched')"
        };
        let mut connection = self
            .wait_coordinator
            .acquire()
            .await
            .map_err(|error| format!("edge_dispatch fail_dispatch connection: {error}"))?;
        let affected = sqlx::query(query)
            .bind(&result_json)
            .bind(&identity.user_id)
            .bind(&identity.session_id)
            .bind(&identity.run_id)
            .bind(&identity.turn_chain_id)
            .bind(&identity.request_id)
            .bind(edge_agent_id)
            .execute(connection.connection_mut())
            .await
            .map_err(|e| format!("edge_dispatch fail_dispatch: {e}"))?
            .rows_affected()
            > 0;
        connection.release();
        if affected && let Some(ref m) = self.metrics {
            saturating_decrement(&m.dispatch_queue_depth);
            m.dispatch_failed_total.fetch_add(1, Ordering::Relaxed);
        }
        if affected {
            self.wait_coordinator.resolve(identity, &result_json).await;
        }
        Ok(affected)
    }

    async fn deliver_result_matching(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        result_json: &str,
        allow_pending: bool,
    ) -> Result<EdgeDispatchDelivery, EdgeDispatchDeliveryError> {
        let start = std::time::Instant::now();
        let sql = if allow_pending {
            "UPDATE edge_pending_dispatch \
             SET status = 'completed', result_json = ?, completed_at = NOW(6), payload_json = NULL \
             WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? \
               AND request_id = ? AND edge_agent_id = ? AND status IN ('pending', 'dispatched')"
        } else {
            "UPDATE edge_pending_dispatch \
             SET status = 'completed', result_json = ?, completed_at = NOW(6), payload_json = NULL \
             WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? \
               AND request_id = ? AND edge_agent_id = ? AND status = 'dispatched'"
        };
        let mut connection = self
            .wait_coordinator
            .acquire()
            .await
            .map_err(EdgeDispatchDeliveryError::Database)?;
        let updated = sqlx::query(sql)
            .bind(result_json)
            .bind(&identity.user_id)
            .bind(&identity.session_id)
            .bind(&identity.run_id)
            .bind(&identity.turn_chain_id)
            .bind(&identity.request_id)
            .bind(edge_agent_id)
            .execute(connection.connection_mut())
            .await
            .map_err(EdgeDispatchDeliveryError::Database)?
            .rows_affected()
            > 0;
        // A reconnect may replay a result whose first delivery committed but
        // whose ACK was lost. MatrixOne's JSON column may normalize object key
        // order and whitespace, so compare JSON values rather than storage
        // serialization. A semantically conflicting body remains rejected.
        let delivery = if updated {
            connection.release();
            EdgeDispatchDelivery::Accepted
        } else {
            let row = sqlx::query(
                "SELECT status, result_json \
                 FROM edge_pending_dispatch \
                 WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? \
                   AND request_id = ? AND edge_agent_id = ?",
            )
            .bind(&identity.user_id)
            .bind(&identity.session_id)
            .bind(&identity.run_id)
            .bind(&identity.turn_chain_id)
            .bind(&identity.request_id)
            .bind(edge_agent_id)
            .fetch_optional(connection.connection_mut())
            .await
            .map_err(EdgeDispatchDeliveryError::Database)?;
            connection.release();
            match row {
                None => EdgeDispatchDelivery::Retired,
                Some(row) => {
                    let status = row
                        .try_get::<String, _>("status")
                        .map_err(EdgeDispatchDeliveryError::Database)?;
                    match status.as_str() {
                        "failed" => EdgeDispatchDelivery::Retired,
                        "completed" => {
                            let body = row
                                .try_get::<Option<String>, _>("result_json")
                                .map_err(EdgeDispatchDeliveryError::Database)?
                                .ok_or_else(|| {
                                    "edge_dispatch completed replay row is missing result_json"
                                        .to_string()
                                })?;
                            if !json_payloads_match(&body, result_json)? {
                                return Err(EdgeDispatchDeliveryError::PayloadConflict);
                            }
                            EdgeDispatchDelivery::Accepted
                        }
                        _ => EdgeDispatchDelivery::Rejected,
                    }
                }
            }
        };
        let accepted = delivery.accepted();
        if let Some(ref m) = self.metrics {
            m.dispatch_deliver_update_latency.record(start.elapsed());
            if updated {
                saturating_decrement(&m.dispatch_queue_depth);
                m.dispatch_deliver_hits_total
                    .fetch_add(1, Ordering::Relaxed);
            } else if !accepted {
                m.dispatch_deliver_misses_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        if accepted {
            self.wait_coordinator.resolve(identity, result_json).await;
        }
        Ok(delivery)
    }

    #[tracing::instrument(skip(self, capacity))]
    async fn claim_pending(
        &self,
        user_id: &str,
        edge_agent_id: &str,
        connection_id: Option<&str>,
        mut capacity: tokio::sync::OwnedSemaphorePermit,
        limit: usize,
    ) -> Result<Vec<EdgeDispatchRow>, String> {
        let connection = self
            .wait_coordinator
            .acquire()
            .await
            .map_err(|e| format!("edge_dispatch poll begin tx: {e}"))?;
        let mut tx = CancellationSafeTransaction::begin_on(connection)
            .await
            .map_err(|e| format!("edge_dispatch poll begin tx: {e}"))?;
        let payload_read_started = tokio::time::Instant::now();
        let selected = async {
            let mut claim = sqlx::QueryBuilder::<MySql>::new(
                "SELECT user_id, session_id, run_id, turn_chain_id, edge_agent_id, request_id, \
                 payload_json, COALESCE(TIMESTAMPDIFF(MICROSECOND, created_at, NOW(6)), 0) AS pending_wait_us \
                 FROM edge_pending_dispatch WHERE status = 'pending' AND user_id = ",
            );
            claim.push_bind(user_id).push(" AND edge_agent_id = ").push_bind(edge_agent_id);
            // The earlier probe is only a sizing hint. Authorize the current
            // socket in the same read that selects and locks the payloads.
            if let Some(connection_id) = connection_id {
                claim.push(" AND ");
                push_current_socket(&mut claim, user_id, edge_agent_id, connection_id);
            }
            claim
                .push(" ORDER BY created_at, request_id, session_id, run_id, turn_chain_id LIMIT ")
                .push_bind(limit as i64)
                .push(" FOR UPDATE");
            let mut rows = claim.build().fetch(&mut *tx);
            let mut claimed = Vec::with_capacity(limit);
            while let Some(row) = rows
                .try_next()
                .await
                .map_err(|error| format!("edge_dispatch poll SELECT payloads: {error}"))?
            {
                let mut dispatch = decode_claimed_dispatch_row(&row)?;
                let bytes = dispatch.payload_json.len();
                if bytes > MAX_RELAY_REQUEST_BYTES {
                    return Err("edge dispatch payload exceeds the relay storage limit".into());
                }
                // Return each row's unused allowance as soon as it is decoded.
                let mut reserved = capacity
                    .split(MAX_RELAY_REQUEST_KIB as usize)
                    .ok_or("edge dispatch claim exceeded its reserved row count")?;
                dispatch.payload_capacity = Some(
                    reserved
                        .split(relay_payload_kib(bytes) as usize)
                        .expect("validated dispatch payload fits its reservation"),
                );
                claimed.push(dispatch);
            }
            Ok::<_, String>(claimed)
        }
        .await;
        let mut claimed_rows = match selected {
            Ok(rows) => rows,
            Err(error) => {
                rollback_edge_dispatch_tx(tx, "poll select or decode").await;
                return Err(error);
            }
        };

        if claimed_rows.is_empty() {
            tx.commit()
                .await
                .map_err(|e| format!("edge_dispatch poll commit (no rows): {e}"))?;
            return Ok(vec![]);
        }

        let mut update = sqlx::QueryBuilder::<MySql>::new(
            "UPDATE edge_pending_dispatch \
             SET status = 'dispatched', dispatched_at = NOW(6), payload_json = NULL \
             WHERE status = 'pending' AND (",
        );
        let identities: Vec<_> = claimed_rows.iter().map(EdgeDispatchRow::identity).collect();
        push_edge_dispatch_keys(&mut update, identities.iter());
        update.push(")");
        let update_result = match update.build().execute(&mut *tx).await {
            Ok(result) => result,
            Err(e) => {
                rollback_edge_dispatch_tx(tx, "poll update").await;
                return Err(format!("edge_dispatch poll UPDATE: {e}"));
            }
        };
        if let Err(e) = validate_claimed_dispatch_update_count(
            claimed_rows.len(),
            update_result.rows_affected(),
        ) {
            rollback_edge_dispatch_tx(tx, "validate claimed dispatch count").await;
            return Err(e);
        }

        tx.commit()
            .await
            .map_err(|e| format!("edge_dispatch poll commit: {e}"))?;

        // The SQL age is sampled during the payload read. Conservatively
        // charge the read and commit time once, before the socket takes over.
        let claim_age_us =
            u64::try_from(payload_read_started.elapsed().as_micros()).unwrap_or(u64::MAX);
        for row in &mut claimed_rows {
            row.pending_wait_us = row.pending_wait_us.saturating_add(claim_age_us);
        }
        if let Some(ref m) = self.metrics {
            m.dispatch_claimed_total
                .fetch_add(claimed_rows.len() as u64, Ordering::Relaxed);
            for row in &claimed_rows {
                m.dispatch_claim_wait_latency
                    .record(std::time::Duration::from_micros(row.pending_wait_us));
            }
        }

        Ok(claimed_rows)
    }
}

#[async_trait]
impl EdgeDispatchService for DatabaseEdgeDispatchService {
    fn pending_limits(&self) -> Option<&EdgeDispatchLimits> {
        Some(&self.limits)
    }

    fn record_unconfirmed_direct_settlement(&self) {
        if let Some(metrics) = &self.metrics {
            metrics
                .dispatch_settlement_unknown_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    async fn admit_dispatch(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        payload: &serde_json::Value,
    ) -> Result<EdgeDispatchAdmission, EdgeDispatchAdmissionError> {
        self.admit_dispatch_with_wake_target(identity, edge_agent_id, payload, None)
            .await
    }

    async fn admit_dispatch_with_wake_target(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        payload: &serde_json::Value,
        wake_connection_id: Option<&str>,
    ) -> Result<EdgeDispatchAdmission, EdgeDispatchAdmissionError> {
        let admission = self
            .admit(
                identity,
                edge_agent_id,
                payload,
                EdgeAdmissionMode::Relay(wake_connection_id),
            )
            .await?
            .ok_or(EdgeDispatchAdmissionError::OutcomeUnknown(
                EdgeDispatchFailureStage::Verify.into(),
            ))?;
        match admission {
            EdgeDirectDispatchAdmission::Terminal(result) => {
                Ok(EdgeDispatchAdmission::Terminal(result))
            }
            EdgeDirectDispatchAdmission::Claimed | EdgeDirectDispatchAdmission::Observing => {
                Ok(EdgeDispatchAdmission::Pending)
            }
        }
    }

    async fn admit_and_claim_direct_dispatch(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        payload: &serde_json::Value,
    ) -> Result<EdgeDirectDispatchAdmission, EdgeDispatchAdmissionError> {
        self.admit(
            identity,
            edge_agent_id,
            payload,
            EdgeAdmissionMode::Direct(None),
        )
        .await?
        .ok_or(EdgeDispatchAdmissionError::OutcomeUnknown(
            EdgeDispatchFailureStage::Verify.into(),
        ))
    }

    async fn admit_and_claim_socket_dispatch(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        payload: &serde_json::Value,
        connection_id: &str,
    ) -> Result<Option<EdgeDirectDispatchAdmission>, EdgeDispatchAdmissionError> {
        self.admit(
            identity,
            edge_agent_id,
            payload,
            EdgeAdmissionMode::Direct(Some(connection_id)),
        )
        .await
    }

    async fn subscribe_pending_wakeup(
        &self,
        user_id: &str,
        edge_agent_id: &str,
        connection_id: Option<&str>,
    ) -> Result<Option<tokio::sync::watch::Receiver<EdgeDispatchWake>>, String> {
        Ok(Some(
            self.wake_hub
                .subscribe(user_id, edge_agent_id, connection_id)
                .await,
        ))
    }

    async fn poll_pending(
        &self,
        user_id: &str,
        edge_agent_id: &str,
    ) -> Result<Vec<EdgeDispatchRow>, String> {
        let probe = self
            .limits
            .claim
            .acquire()
            .await
            .map_err(|_| "edge dispatch claim budget closed")?;
        let prepared = self
            .prepare_poll_pending(user_id, edge_agent_id, None, None)
            .await?;
        drop(probe);
        let Some(prepared) = prepared else {
            return Ok(vec![]);
        };
        let capacity = self
            .limits
            .reserve_relay_request()
            .await
            .map_err(|_| "edge dispatch relay budget closed")?;
        let _claim = self
            .limits
            .claim
            .acquire()
            .await
            .map_err(|_| "edge dispatch claim budget closed")?;
        prepared.claim(capacity).await.map(|(rows, _)| rows)
    }

    async fn prepare_poll_pending<'a>(
        &'a self,
        user_id: &'a str,
        edge_agent_id: &'a str,
        connection_id: Option<&'a str>,
        observed_pending: Option<usize>,
    ) -> Result<Option<PreparedEdgeDispatch<'a>>, String> {
        let count = match observed_pending {
            Some(count) => count,
            None => {
                let mut connection = self
                    .wait_coordinator
                    .acquire()
                    .await
                    .map_err(|e| format!("edge_dispatch poll probe connection: {e}"))?;
                let mut rows = sqlx::query(
                    "SELECT 1 FROM edge_pending_dispatch \
                     WHERE status = 'pending' AND user_id = ? AND edge_agent_id = ? LIMIT ?",
                )
                .bind(user_id)
                .bind(edge_agent_id)
                .bind((RELAY_CLAIM_ROWS + 1) as i64)
                .fetch(connection.connection_mut());
                let mut count = 0;
                while rows
                    .try_next()
                    .await
                    .map_err(|error| format!("edge_dispatch poll probe: {error}"))?
                    .is_some()
                {
                    count += 1;
                }
                drop(rows);
                connection.release();
                count
            }
        };
        Ok(PreparedEdgeDispatch::from_probe(
            count,
            move |capacity, limit| {
                self.claim_pending(user_id, edge_agent_id, connection_id, capacity, limit)
                    .boxed()
            },
        ))
    }

    async fn settle_unsent(
        &self,
        edge_agent_id: &str,
        receipts: &[(EdgeDispatchIdentity, String)],
    ) -> Result<(), EdgeDispatchDeliveryError> {
        let Some((first, _)) = receipts.first() else {
            return Ok(());
        };
        if receipts
            .iter()
            .any(|(identity, _)| identity.user_id != first.user_id)
        {
            return Err("cannot settle dispatches from different users in one batch".into());
        }
        let mut update = sqlx::QueryBuilder::<MySql>::new(
            "UPDATE edge_pending_dispatch SET status = 'completed', completed_at = NOW(6), \
             result_json = CASE ",
        );
        for (identity, receipt) in receipts {
            update
                .push("WHEN session_id = ")
                .push_bind(&identity.session_id)
                .push(" AND run_id = ")
                .push_bind(&identity.run_id)
                .push(" AND turn_chain_id = ")
                .push_bind(&identity.turn_chain_id)
                .push(" AND request_id = ")
                .push_bind(&identity.request_id)
                .push(" THEN ")
                .push_bind(receipt);
        }
        update
            .push(" ELSE result_json END WHERE status = 'dispatched' AND edge_agent_id = ")
            .push_bind(edge_agent_id)
            .push(" AND (");
        push_edge_dispatch_keys(&mut update, receipts.iter().map(|(identity, _)| identity));
        update.push(")");
        let mut connection = self
            .wait_coordinator
            .acquire()
            .await
            .map_err(EdgeDispatchDeliveryError::Database)?;
        let updated = update
            .build()
            .execute(connection.connection_mut())
            .await
            .map_err(EdgeDispatchDeliveryError::Database)?
            .rows_affected();
        connection.release();
        if let Some(ref metrics) = self.metrics {
            for _ in 0..updated {
                saturating_decrement(&metrics.dispatch_queue_depth);
            }
            metrics
                .dispatch_deliver_hits_total
                .fetch_add(updated, Ordering::Relaxed);
        }
        // A partial update may have lost to a real result or an earlier
        // settlement. Let the existing observer read the winner in that case.
        if updated == receipts.len() as u64 {
            for (identity, receipt) in receipts {
                self.wait_coordinator.resolve(identity, receipt).await;
            }
        }
        Ok(())
    }

    async fn deliver_result(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        result_json: &str,
    ) -> Result<bool, EdgeDispatchDeliveryError> {
        self.deliver_socket_result(identity, edge_agent_id, result_json)
            .await
            .map(EdgeDispatchDelivery::accepted)
    }

    #[tracing::instrument(skip(self, identity, result_json), fields(user_id = %identity.user_id, session_id = %identity.session_id, run_id = %identity.run_id, turn_chain_id = %identity.turn_chain_id, request_id = %identity.request_id, edge_agent_id = %edge_agent_id))]
    async fn deliver_socket_result(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        result_json: &str,
    ) -> Result<EdgeDispatchDelivery, EdgeDispatchDeliveryError> {
        self.deliver_result_matching(identity, edge_agent_id, result_json, true)
            .await
    }

    async fn deliver_terminal_result(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        result_json: &str,
    ) -> Result<bool, EdgeDispatchDeliveryError> {
        self.deliver_result_matching(identity, edge_agent_id, result_json, false)
            .await
            .map(EdgeDispatchDelivery::accepted)
    }

    #[tracing::instrument(skip(self, identity), fields(user_id = %identity.user_id, session_id = %identity.session_id, run_id = %identity.run_id, turn_chain_id = %identity.turn_chain_id, edge_agent_id = %edge_agent_id, request_id = %identity.request_id, reason = %reason))]
    async fn fail_dispatch(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        reason: &str,
    ) -> Result<bool, String> {
        self.fail_dispatch_matching(identity, edge_agent_id, reason, false)
            .await
    }

    async fn reconcile_timeout(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
    ) -> Result<TimeoutReconciliation, String> {
        if self
            .fail_dispatch_matching(identity, edge_agent_id, "expired", true)
            .await?
        {
            return Ok(TimeoutReconciliation::ExpiredBeforeClaim);
        }
        // Do not queue unbounded large reads, and never delay expiry on the permit.
        let Ok(permit) = EDGE_EXACT_RESULT_READS.try_acquire() else {
            return Ok(TimeoutReconciliation::Unknown);
        };
        let mut connection = self
            .wait_coordinator
            .acquire()
            .await
            .map_err(|error| format!("edge dispatch timeout connection: {error}"))?;
        let row = sqlx::query(
            "SELECT status, CASE WHEN OCTET_LENGTH(result_json) <= ? THEN result_json ELSE NULL END AS result_json \
             FROM edge_pending_dispatch WHERE user_id = ? AND session_id = ? AND run_id = ? \
             AND turn_chain_id = ? AND request_id = ? AND edge_agent_id = ? \
             AND status IN ('completed', 'failed')",
        )
        .bind(MAX_INSPECTED_EDGE_RESULT_BYTES)
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.request_id)
        .bind(edge_agent_id)
        .fetch_optional(connection.connection_mut())
        .await
        .map_err(|error| format!("edge dispatch timeout reconciliation: {error}"))?;
        connection.release();
        let Some(row) = row else {
            return Ok(TimeoutReconciliation::Unknown);
        };
        let status: String = row.try_get("status").map_err(|error| error.to_string())?;
        let body: Option<String> = row
            .try_get("result_json")
            .map_err(|error| error.to_string())?;
        let Some(body) = body else {
            return Ok(TimeoutReconciliation::Unknown);
        };
        match status.as_str() {
            "completed" => Ok(TimeoutReconciliation::Terminal(
                EdgeDispatchTerminal::UnvalidatedToolResult(UnvalidatedEdgeResult {
                    json: body,
                    _permit: permit,
                }),
            )),
            "failed" => Ok(EdgeDispatchServerReceipt::parse_matching(
                &body,
                identity,
                edge_agent_id,
            )
            .map(|receipt| {
                TimeoutReconciliation::Terminal(EdgeDispatchTerminal::ServerReceipt(receipt))
            })
            .unwrap_or(TimeoutReconciliation::Unknown)),
            _ => Ok(TimeoutReconciliation::Unknown),
        }
    }

    async fn inspect_run_dispatches(
        &self,
        user_id: &str,
        session_id: &str,
        run_id: &str,
        after: Option<(&str, &str)>,
        exact: Option<(&str, &str)>,
    ) -> Result<Vec<EdgeDispatchObservation>, String> {
        if [user_id, session_id, run_id]
            .iter()
            .any(|part| part.trim().is_empty())
            || after.is_some_and(|(turn, request)| turn.is_empty() || request.is_empty())
            || exact.is_some_and(|(turn, request)| turn.is_empty() || request.is_empty())
            || (after.is_some() && exact.is_some())
        {
            return Err("invalid dispatch inspection identity".into());
        }
        let mut query = sqlx::QueryBuilder::<MySql>::new(
            "SELECT user_id, turn_chain_id, request_id, edge_agent_id, status, \
             run_owner_user_id, tool_name, ",
        );
        if exact.is_some() {
            // Keep the database/network read bounded even when a callback is huge.
            query
                .push("CASE WHEN OCTET_LENGTH(result_json) <= ")
                .push_bind(MAX_INSPECTED_EDGE_RESULT_BYTES)
                .push(" THEN result_json ELSE NULL END AS bounded_result, CASE WHEN OCTET_LENGTH(result_json) > ")
                .push_bind(MAX_INSPECTED_EDGE_RESULT_BYTES)
                .push(" THEN 1 ELSE 0 END AS result_too_large ");
        } else {
            query.push("NULL AS bounded_result, 0 AS result_too_large ");
        }
        query
            .push("FROM edge_pending_dispatch WHERE session_id = ")
            .push_bind(session_id)
            .push(" AND run_id = ")
            .push_bind(run_id);
        if let Some((turn, request)) = exact {
            query
                .push(" AND turn_chain_id = ")
                .push_bind(turn)
                .push(" AND request_id = ")
                .push_bind(request);
        } else if let Some((turn, request)) = after {
            query
                .push(" AND (turn_chain_id > ")
                .push_bind(turn)
                .push(" OR (turn_chain_id = ")
                .push_bind(turn)
                .push(" AND request_id > ")
                .push_bind(request)
                .push("))");
        }
        if exact.is_none() {
            query.push(" ORDER BY turn_chain_id, request_id, user_id LIMIT 17");
        } else {
            query.push(" LIMIT 2");
        }
        let mut connection = self
            .wait_coordinator
            .acquire()
            .await
            .map_err(|error| format!("edge dispatch inspection connection: {error}"))?;
        let rows = query
            .build()
            .fetch_all(connection.connection_mut())
            .await
            .map_err(|error| format!("edge dispatch inspection failed: {error}"))?;
        connection.release();
        let mut observations = Vec::with_capacity(rows.len());
        for row in rows {
            let identity = EdgeDispatchIdentity::new(
                row.try_get::<String, _>("user_id")
                    .map_err(|e| e.to_string())?,
                session_id,
                run_id,
                row.try_get::<String, _>("turn_chain_id")
                    .map_err(|e| e.to_string())?,
                row.try_get::<String, _>("request_id")
                    .map_err(|e| e.to_string())?,
            );
            let run_owner: String = row
                .try_get("run_owner_user_id")
                .map_err(|e| e.to_string())?;
            if run_owner != user_id {
                return Err("dispatch inspection scope does not match the run owner".into());
            }
            if observations
                .last()
                .is_some_and(|previous: &EdgeDispatchObservation| {
                    previous.turn_chain_id == identity.turn_chain_id
                        && previous.request_id == identity.request_id
                })
            {
                return Err("dispatch identity is ambiguous across Edge owners".into());
            }
            observations.push(EdgeDispatchObservation {
                edge_owner_user_id: identity.user_id,
                turn_chain_id: identity.turn_chain_id,
                request_id: identity.request_id,
                edge_agent_id: row.try_get("edge_agent_id").map_err(|e| e.to_string())?,
                status: row.try_get("status").map_err(|e| e.to_string())?,
                tool_name: row.try_get("tool_name").map_err(|e| e.to_string())?,
                result_json: row.try_get("bounded_result").map_err(|e| e.to_string())?,
                result_too_large: row
                    .try_get::<i32, _>("result_too_large")
                    .map_err(|e| e.to_string())?
                    != 0,
            });
        }
        Ok(observations)
    }

    #[tracing::instrument(skip(self, identity), fields(user_id = %identity.user_id, session_id = %identity.session_id, run_id = %identity.run_id, turn_chain_id = %identity.turn_chain_id, request_id = %identity.request_id, timeout_ms = ?timeout.map(|timeout| timeout.as_millis())))]
    async fn wait_result(
        &self,
        identity: &EdgeDispatchIdentity,
        timeout: Option<std::time::Duration>,
    ) -> Result<Option<String>, String> {
        if timeout.is_some_and(|timeout| timeout.is_zero()) {
            if !identity.is_complete() {
                return Err("edge result read requires complete owner identity".into());
            }
            let mut connection = self
                .wait_coordinator
                .acquire()
                .await
                .map_err(|error| format!("edge_dispatch exact result read: {error}"))?;
            let row = sqlx::query(
                "SELECT result_json FROM edge_pending_dispatch \
                 WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? \
                   AND request_id = ? AND status IN ('completed', 'failed')",
            )
            .bind(&identity.user_id)
            .bind(&identity.session_id)
            .bind(&identity.run_id)
            .bind(&identity.turn_chain_id)
            .bind(&identity.request_id)
            .fetch_optional(connection.connection_mut())
            .await
            .map_err(|error| format!("edge_dispatch exact result read: {error}"))?;
            connection.release();
            return row
                .map(|row| row.try_get::<Option<String>, _>("result_json"))
                .transpose()
                .map(Option::flatten)
                .map_err(|error| format!("edge_dispatch result decode: {error}"));
        }
        let deadline = timeout
            .and_then(|timeout| tokio::time::Instant::now().checked_add(timeout))
            .map(Arc::new);
        let mut receiver = self
            .wait_coordinator
            .subscribe(identity.clone(), deadline.as_ref())
            .await;
        let wait = async {
            loop {
                if let Some(resolution) = receiver.borrow().clone() {
                    return resolution;
                }
                receiver
                    .changed()
                    .await
                    .map_err(|_| "edge_dispatch wait coordinator stopped".to_string())?;
            }
        };
        let result = match deadline {
            Some(ref deadline) => tokio::time::timeout_at(**deadline, wait)
                .await
                .map_err(|_| ()),
            None => Ok(wait.await),
        };
        match result {
            Ok(result) => result,
            Err(_) => {
                tracing::warn!("edge_dispatch: batched wait_result timed out");
                if let Some(ref metrics) = self.metrics {
                    metrics
                        .dispatch_wait_result_timeouts_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok(None)
            }
        }
    }

    async fn cleanup_stale(&self, older_than: std::time::Duration) -> Result<u64, String> {
        let secs = older_than.as_secs() as i64;
        // A long-running request must not lose its callback window as soon as
        // its run ends. Reuse the run's existing update timestamp, which is
        // advanced by terminal transitions, rather than adding a cleanup lease.
        let expired_result_json = edge_dispatch_failed_result_json(
            serde_json::Value::Null,
            "edge dispatch expired".to_string(),
        );
        // Background cleanup must wait for pool capacity without reclaiming a result read.
        let mut connection = CancellationSafePoolConnection::acquire(&self.wait_coordinator.pool)
            .await
            .map_err(|error| format!("edge_dispatch cleanup connection: {error}"))?;
        let expired = sqlx::query(
            "UPDATE edge_pending_dispatch \
             SET status = 'failed', result_json = ?, completed_at = NOW(6), payload_json = NULL \
             WHERE status IN ('pending', 'dispatched') \
               AND created_at <= DATE_SUB(NOW(6), INTERVAL ? SECOND) \
               AND NOT EXISTS (SELECT 1 FROM agent_runs r \
                   WHERE r.user_id = edge_pending_dispatch.run_owner_user_id \
                     AND r.session_id = edge_pending_dispatch.session_id \
                     AND r.run_id = edge_pending_dispatch.run_id \
                     AND (r.status IN ('running', 'waiting', 'paused')
                          OR r.updated_at > DATE_SUB(NOW(6), INTERVAL ? SECOND)))",
        )
        .bind(expired_result_json)
        .bind(secs)
        .bind(secs)
        .execute(connection.connection_mut())
        .await
        .map_err(|e| format!("edge_dispatch expire stale: {e}"))?
        .rows_affected();
        if expired > 0
            && let Some(ref m) = self.metrics
        {
            for _ in 0..expired {
                saturating_decrement(&m.dispatch_queue_depth);
            }
            m.dispatch_cleanup_expired_total
                .fetch_add(expired, Ordering::Relaxed);
        }

        let deleted = sqlx::query(
            "DELETE FROM edge_pending_dispatch \
             WHERE status IN ('completed', 'failed') \
               AND COALESCE(completed_at, created_at) <= DATE_SUB(NOW(6), INTERVAL ? SECOND) \
               AND NOT EXISTS (SELECT 1 FROM agent_runs r \
                   WHERE r.user_id = edge_pending_dispatch.run_owner_user_id \
                     AND r.session_id = edge_pending_dispatch.session_id \
                     AND r.run_id = edge_pending_dispatch.run_id \
                     AND (r.status IN ('running', 'waiting', 'paused')
                          OR r.updated_at > DATE_SUB(NOW(6), INTERVAL ? SECOND)))",
        )
        .bind(secs)
        .bind(secs)
        .execute(connection.connection_mut())
        .await
        .map_err(|e| format!("edge_dispatch cleanup: {e}"))?;
        connection.release();
        if let Some(ref m) = self.metrics {
            m.dispatch_cleanup_deleted_total
                .fetch_add(deleted.rows_affected(), Ordering::Relaxed);
        }
        Ok(expired + deleted.rows_affected())
    }
}

pub struct UnconfiguredEdgeDispatchService;

#[async_trait]
impl EdgeDispatchService for UnconfiguredEdgeDispatchService {
    async fn subscribe_pending_wakeup(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
        _connection_id: Option<&str>,
    ) -> Result<Option<tokio::sync::watch::Receiver<EdgeDispatchWake>>, String> {
        Ok(None)
    }

    async fn poll_pending(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
    ) -> Result<Vec<EdgeDispatchRow>, String> {
        Err("edge dispatch service not configured".to_string())
    }
    async fn deliver_result(
        &self,
        _identity: &EdgeDispatchIdentity,
        _edge_agent_id: &str,
        _result_json: &str,
    ) -> Result<bool, EdgeDispatchDeliveryError> {
        Ok(false)
    }
    async fn deliver_terminal_result(
        &self,
        _identity: &EdgeDispatchIdentity,
        _edge_agent_id: &str,
        _result_json: &str,
    ) -> Result<bool, EdgeDispatchDeliveryError> {
        Err(EdgeDispatchDeliveryError::Unconfigured)
    }
    async fn fail_dispatch(
        &self,
        _identity: &EdgeDispatchIdentity,
        _edge_agent_id: &str,
        _reason: &str,
    ) -> Result<bool, String> {
        Err("edge dispatch service not configured".to_string())
    }
    async fn wait_result(
        &self,
        _identity: &EdgeDispatchIdentity,
        _timeout: Option<std::time::Duration>,
    ) -> Result<Option<String>, String> {
        Err("edge dispatch service not configured".to_string())
    }
    async fn cleanup_stale(&self, _older_than: std::time::Duration) -> Result<u64, String> {
        Err("edge dispatch service not configured".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn closed_dispatch_pool_reports_database_delivery_error() {
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .connect_lazy("mysql://localhost/test")
            .unwrap();
        pool.close().await;
        let dispatch = DatabaseEdgeDispatchService::new(pool);
        let identity = EdgeDispatchIdentity::new("user", "session", "run", "turn", "request");
        assert!(matches!(
            dispatch.deliver_result(&identity, "edge", "{}").await,
            Err(EdgeDispatchDeliveryError::Database(sqlx::Error::PoolClosed))
        ));
    }

    fn parse_dispatch_payload(json: &str) -> serde_json::Value {
        serde_json::from_str(json).expect("valid dispatch fixture")
    }
    use std::sync::atomic::{AtomicU64, AtomicUsize};
    use uuid::Uuid;

    static EDGE_DISPATCH_SCHEMA: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();

    #[test]
    fn admission_error_categorizes_failures_without_exposing_sources() {
        let secret = "fixture-secret-in-database-error";
        let failures = [
            (
                sqlx::Error::PoolTimedOut,
                EdgeDispatchFailureCause::PoolTimeout,
            ),
            (
                sqlx::Error::PoolClosed,
                EdgeDispatchFailureCause::PoolClosed,
            ),
            (
                sqlx::Error::Io(std::io::Error::other(secret)),
                EdgeDispatchFailureCause::Connection,
            ),
            (
                sqlx::Error::Protocol(secret.to_string()),
                EdgeDispatchFailureCause::InvalidData,
            ),
        ];
        for (error, cause) in failures {
            let mapped = edge_admission_database_error(EdgeDispatchFailureStage::Begin, error);
            assert_eq!(
                mapped,
                EdgeDispatchAdmissionError::OutcomeUnknown(EdgeDispatchFailure {
                    stage: EdgeDispatchFailureStage::Begin,
                    cause,
                })
            );
            assert!(!mapped.to_string().contains(secret));
            assert!(!format!("{mapped:?}").contains(secret));
        }
    }

    #[tokio::test]
    async fn admission_reports_connection_acquisition_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .acquire_timeout(Duration::from_millis(100))
            .connect_lazy(&format!("mysql://user:fixture-secret@{address}/unused"))
            .unwrap();
        let service = DatabaseEdgeDispatchService::new(pool.clone());
        let identity = EdgeDispatchIdentity::new("user", "session", "run", "turn", "request");
        let error = service
            .admit_dispatch(&identity, "edge", &json!({}))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            EdgeDispatchAdmissionError::OutcomeUnknown(EdgeDispatchFailure {
                stage: EdgeDispatchFailureStage::Begin,
                cause: EdgeDispatchFailureCause::PoolTimeout,
            })
        );
        assert!(!error.to_string().contains("fixture-secret"));
        pool.close().await;
    }

    #[tokio::test]
    async fn unconfirmed_direct_settlement_uses_service_metrics() {
        let pool =
            sqlx::MySqlPool::connect_lazy("mysql://unused@127.0.0.1:1/unused").expect("lazy pool");
        let metrics = super::super::metrics::shared_metrics();
        let service = DatabaseEdgeDispatchService::new(pool).with_metrics(metrics.clone());
        service.record_unconfirmed_direct_settlement();
        assert_eq!(
            metrics
                .dispatch_settlement_unknown_total
                .load(Ordering::Relaxed),
            1
        );
    }

    #[tokio::test]
    async fn observation_unknown_counts_identities_with_live_waiters() {
        let pool =
            sqlx::MySqlPool::connect_lazy("mysql://unused@127.0.0.1:1/unused").expect("lazy pool");
        let metrics = super::super::metrics::shared_metrics();
        let coordinator = EdgeDispatchWaitCoordinator::new(pool);
        assert!(coordinator.metrics.set(metrics.clone()).is_ok());

        let (sender, mut first) = tokio::sync::watch::channel(None);
        let mut second = sender.subscribe();
        coordinator.resolve_observation_error(
            EdgeDispatchWaiter::new(sender),
            &ObservationFailure::Unknown,
            "observation failed",
        );
        first.changed().await.unwrap();
        second.changed().await.unwrap();
        assert_eq!(
            first.borrow().as_ref(),
            Some(&Err("observation failed".into()))
        );
        assert_eq!(second.borrow().as_ref(), first.borrow().as_ref());
        assert_eq!(
            metrics
                .dispatch_observation_unknown_total
                .load(Ordering::Relaxed),
            1
        );

        let (sender, receiver) = tokio::sync::watch::channel(None);
        drop(receiver);
        coordinator.resolve_observation_error(
            EdgeDispatchWaiter::new(sender),
            &ObservationFailure::Unknown,
            "no subscriber",
        );
        let (sender, _receiver) = tokio::sync::watch::channel(None);
        coordinator.resolve_observation_error(
            EdgeDispatchWaiter::new(sender),
            &ObservationFailure::Permanent,
            "invalid query",
        );
        assert_eq!(
            metrics
                .dispatch_observation_unknown_total
                .load(Ordering::Relaxed),
            1
        );
    }

    async fn setup_edge_dispatch_db_it() -> astra_core::SharedPool {
        assert_eq!(
            std::env::var("ASTRA_TEST_DB_IT").as_deref(),
            Ok("1"),
            "set ASTRA_TEST_DB_IT=1 for ignored integration tests"
        );
        let settings = astra_core::MatrixOneSettings::from_env();
        EDGE_DISPATCH_SCHEMA
            .get_or_init(|| async {
                let catalog = std::env::var("ASTRA_DATABASE_BOOTSTRAP_CATALOG")
                    .unwrap_or_else(|_| "mysql".to_string());
                crate::storage::ensure_core_schema(&settings, &catalog)
                    .await
                    .expect("ensure_core_schema");
            })
            .await;
        astra_core::SharedPool::new(&settings)
            .await
            .expect("SharedPool::new")
    }

    async fn cleanup_edge_dispatch_fixture(
        pool: &astra_core::SharedPool,
        identity: &EdgeDispatchIdentity,
    ) {
        sqlx::query(
            "DELETE FROM edge_pending_dispatch \
             WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? AND request_id = ?",
        )
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.request_id)
        .execute(pool.get())
        .await
        .expect("cleanup edge dispatch fixture");
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn matrixone_waiter_survives_transient_observation_failure() {
        let pool = setup_edge_dispatch_db_it().await;
        let now = tokio::time::Instant::now();
        for statement in ["SELECT column_that_does_not_exist", "SELECT FROM"] {
            let error = sqlx::query(statement)
                .fetch_all(pool.get())
                .await
                .unwrap_err();
            assert_eq!(
                WaitObservationError::Query(error).classification(),
                ObservationFailure::Permanent
            );
        }
        let unknown = sqlx::query("SELECT MO_CTL('XX', 'nonsense', '')")
            .fetch_all(pool.get())
            .await
            .unwrap_err();
        let unknown = WaitObservationError::Query(unknown).classification();
        assert_eq!(unknown, ObservationFailure::Unknown);
        let (sender, _receiver) = tokio::sync::watch::channel(None);
        let mut waiter = EdgeDispatchWaiter::new(sender);
        assert!(waiter.should_retry(&unknown, now));
        assert!(!waiter.should_retry(&unknown, now + EDGE_DISPATCH_WAIT_UNKNOWN_ERROR_BUDGET));
        let writer = DatabaseEdgeDispatchService::from_shared(&pool);
        let id = Uuid::new_v4().to_string();
        let identity = EdgeDispatchIdentity::new(&id, &id, &id, &id, &id);
        writer
            .admit_dispatch(&identity, "edge", &json!({}))
            .await
            .unwrap();
        assert_eq!(writer.poll_pending(&id, "edge").await.unwrap().len(), 1);

        let mut settings = astra_core::MatrixOneSettings::from_env();
        let upstream = (settings.host.clone(), settings.port);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let unavailable = Arc::new(AtomicBool::new(true));
        let attempts = Arc::new(AtomicUsize::new(0));
        let proxy = {
            let unavailable = unavailable.clone();
            let attempts = attempts.clone();
            tokio::spawn(async move {
                while let Ok((mut client, _)) = listener.accept().await {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    if unavailable.load(Ordering::SeqCst) {
                        continue;
                    }
                    let upstream = upstream.clone();
                    tokio::spawn(async move {
                        if let Ok(mut server) = tokio::net::TcpStream::connect(upstream).await {
                            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                        }
                    });
                }
            })
        };
        settings.host = address.ip().to_string();
        settings.port = address.port();
        let observer_pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_millis(250))
            .connect_lazy(&settings.database_url_with_password())
            .unwrap();
        let observer = Arc::new(DatabaseEdgeDispatchService::new(observer_pool.clone()));
        let waiter = {
            let observer = observer.clone();
            let identity = identity.clone();
            tokio::spawn(async move {
                observer
                    .wait_result(&identity, Some(Duration::from_secs(10)))
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            while attempts.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the observer must encounter the injected outage");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !waiter.is_finished(),
            "a transient read error must not end the caller's wait"
        );
        writer
            .settle_unsent("edge", &[(identity.clone(), "receipt".into())])
            .await
            .unwrap();
        unavailable.store(false, Ordering::SeqCst);
        assert_eq!(waiter.await.unwrap().unwrap().as_deref(), Some("receipt"));
        observer_pool.close().await;
        proxy.abort();
        cleanup_edge_dispatch_fixture(&pool, &identity).await;
    }

    #[test]
    fn pending_observation_slows_background_polls_and_keeps_the_final_cadence() {
        let now = tokio::time::Instant::now();
        let (sender, _receiver) = watch::channel(None);
        let mut waiter = EdgeDispatchWaiter::new(sender);
        for _ in 0..6 {
            waiter.observed_pending(now);
        }
        let WaitRead::Ready { since, delay } = waiter.read else {
            panic!("a pending row should schedule a read");
        };
        let until = |ms| Some(now + Duration::from_millis(ms));
        assert_eq!(
            waiter.ready_at(since, delay, None),
            now + Duration::from_secs(2)
        );
        assert_eq!(
            waiter.ready_at(since, delay, until(3_600)),
            now + Duration::from_millis(600)
        );
        assert_eq!(
            waiter.ready_at(since, delay, until(450)),
            now + Duration::from_millis(100)
        );
    }

    #[test]
    fn observation_retries_share_only_the_failed_read_and_honor_a_new_deadline() {
        let now = tokio::time::Instant::now();
        let original = Some(now + Duration::from_secs(4));
        let sooner = Some(now + Duration::from_secs(2));
        let group = Arc::new(());
        let mut waiter = EdgeDispatchWaiter::new(watch::channel(None).0);
        waiter.covered_deadline = original;
        for _ in 0..6 {
            waiter.defer_read(now, &group, None);
        }
        let mut peer = EdgeDispatchWaiter::new(watch::channel(None).0);
        peer.defer_read(now, &Arc::new(()), None);
        assert!(!waiter.shares_retry_batch(&peer));
        peer.defer_read(now, &group, None);
        assert!(waiter.shares_retry_batch(&peer));

        let WaitRead::Ready { since, delay } = waiter.read else {
            panic!("a failed read should schedule a retry");
        };
        assert_eq!(
            waiter.ready_at(since, delay, original),
            now + Duration::from_secs(2)
        );
        assert_eq!(
            waiter.ready_at(since, delay, sooner),
            now + Duration::from_millis(500)
        );
        waiter.covered_deadline = sooner;
        waiter.defer_read(now, &group, None);
        assert_eq!(
            waiter.ready_at(since, delay, sooner),
            now + Duration::from_secs(2)
        );
    }

    #[test]
    fn observation_classifies_matrixone_busy_separately_from_invalid_input() {
        assert_eq!(
            database_observation_failure(Some("HY000"), Some(20508)),
            ObservationFailure::Transient
        );
        assert_eq!(
            database_observation_failure(Some("HY000"), Some(20301)),
            ObservationFailure::Permanent
        );
        assert_eq!(
            database_observation_failure(Some("42000"), Some(1461)),
            ObservationFailure::Transient
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
    async fn matrixone_unknown_observation_does_not_starve_other_batches_or_new_waiters() {
        let admin = setup_edge_dispatch_db_it().await;
        let database = format!("astra_wait_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE `{database}`")))
            .execute(admin.get())
            .await
            .unwrap();
        let mut settings = astra_core::MatrixOneSettings::from_env();
        settings.database = database.clone();
        let pool = astra_core::SharedPool::new(&settings).await.unwrap();
        sqlx::query(
            "CREATE TABLE base_dispatch (user_id VARCHAR(128), session_id VARCHAR(128), \
             run_id VARCHAR(128), turn_chain_id VARCHAR(128), request_id VARCHAR(128), \
             status VARCHAR(16), result_json TEXT)",
        )
        .execute(pool.get())
        .await
        .unwrap();
        let mut insert = sqlx::QueryBuilder::<MySql>::new(
            "INSERT INTO base_dispatch (user_id, session_id, run_id, turn_chain_id, request_id, status, result_json) ",
        );
        insert.push_values(0..300, |mut row, index| {
            row.push_bind("u")
                .push_bind("s")
                .push_bind("r")
                .push_bind("t")
                .push_bind(format!("q{index:03}"))
                .push_bind("pending")
                .push_bind("waiting");
        });
        insert.build().execute(pool.get()).await.unwrap();
        sqlx::query(
            "CREATE VIEW edge_pending_dispatch AS SELECT user_id, session_id, run_id, \
             turn_chain_id, request_id, status, CASE WHEN result_json = 'error' \
             THEN CAST(SLEEP(-1) AS CHAR) ELSE result_json END AS result_json \
             FROM base_dispatch",
        )
        .execute(pool.get())
        .await
        .unwrap();

        let metrics = super::super::metrics::shared_metrics();
        let service =
            DatabaseEdgeDispatchService::new(pool.get().clone()).with_metrics(metrics.clone());
        let coordinator = service.wait_coordinator.clone();
        let ordered: Vec<_> = (0..300)
            .map(|index| EdgeDispatchIdentity::new("u", "s", "r", "t", format!("q{index:03}")))
            .collect();
        let mut receivers = HashMap::new();
        {
            let mut waiters = coordinator.waiters.lock().await;
            let first = tokio::time::Instant::now();
            for (index, identity) in ordered.iter().enumerate() {
                let (sender, receiver) = tokio::sync::watch::channel(None);
                let mut waiter = EdgeDispatchWaiter::new(sender);
                // Assign explicit readiness so the failed and healthy keys
                // exercise different batches regardless of hash order.
                waiter.read = WaitRead::Ready {
                    since: first + Duration::from_micros(index as u64),
                    delay: Duration::ZERO,
                };
                receivers.insert(identity.clone(), receiver);
                waiters.insert(identity.clone(), waiter);
            }
        }
        let expired = ordered[128].clone();
        let recent = ordered[129].clone();
        let healthy = ordered[256].clone();
        let mut second_expired = coordinator.waiters.lock().await[&expired]
            .sender
            .subscribe();
        coordinator
            .waiters
            .lock()
            .await
            .get_mut(&expired)
            .unwrap()
            .unknown_since =
            Some(tokio::time::Instant::now() - EDGE_DISPATCH_WAIT_UNKNOWN_ERROR_BUDGET);
        for identity in [&expired, &recent] {
            sqlx::query("UPDATE base_dispatch SET result_json = 'error' WHERE request_id = ?")
                .bind(&identity.request_id)
                .execute(pool.get())
                .await
                .unwrap();
        }
        sqlx::query("UPDATE base_dispatch SET status = 'completed', result_json = 'healthy' WHERE request_id = ?")
            .bind(&healthy.request_id)
            .execute(pool.get())
            .await
            .unwrap();
        let task = tokio::spawn(coordinator.clone().run());
        for identity in [&expired, &healthy] {
            tokio::time::timeout(
                Duration::from_secs(5),
                receivers.get_mut(identity).unwrap().changed(),
            )
            .await
            .expect("both failed and later healthy batches must be observed")
            .unwrap();
        }
        second_expired.changed().await.unwrap();
        assert!(receivers[&expired].borrow().as_ref().unwrap().is_err());
        assert!(second_expired.borrow().as_ref().unwrap().is_err());
        // The observer publishes before incrementing the counter, but does
        // both while holding this lock.
        let waiters = coordinator.waiters.lock().await;
        assert_eq!(
            metrics
                .dispatch_observation_unknown_total
                .load(Ordering::Relaxed),
            1
        );
        drop(waiters);
        assert_eq!(
            receivers[&healthy]
                .borrow()
                .as_ref()
                .unwrap()
                .as_ref()
                .unwrap()
                .as_deref(),
            Some("healthy")
        );
        assert!(
            receivers[&recent].borrow().is_none(),
            "a newer waiter's budget must not inherit another's: {:?}",
            *receivers[&recent].borrow()
        );
        sqlx::query("UPDATE base_dispatch SET status = 'completed', result_json = 'recovered' WHERE request_id = ?")
            .bind(&recent.request_id)
            .execute(pool.get())
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            receivers.get_mut(&recent).unwrap().changed(),
        )
        .await
        .expect("newer waiter must remain subscribed until recovery")
        .unwrap();
        assert_eq!(
            receivers[&recent]
                .borrow()
                .as_ref()
                .unwrap()
                .as_ref()
                .unwrap()
                .as_deref(),
            Some("recovered")
        );
        struct CounterTarget(AtomicU64);
        impl super::super::metrics::MetricTarget for CounterTarget {
            fn register_counter(&self, _: &str, _: &str) {}
            fn register_gauge(&self, _: &str, _: &str) {}
            fn set_gauge(&self, _: &str, _: f64) {}
            fn set_counter(&self, name: &str, value: u64) {
                if name == "astra_edge_dispatch_observation_unknown_total" {
                    self.0.store(value, Ordering::Relaxed);
                }
            }
        }
        let target = CounterTarget(AtomicU64::new(0));
        metrics.register_with(&target);
        metrics.scrape_to(&target);
        assert_eq!(target.0.load(Ordering::Relaxed), 1);
        drop(receivers);
        drop(second_expired);
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
        pool.get().close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE `{database}`")))
            .execute(admin.get())
            .await
            .unwrap();
    }

    struct FakeEdgeDispatchRow {
        failed_column: Option<&'static str>,
    }

    impl FakeEdgeDispatchRow {
        fn complete() -> Self {
            Self {
                failed_column: None,
            }
        }

        fn fail_on(column: &'static str) -> Self {
            Self {
                failed_column: Some(column),
            }
        }
    }

    impl EdgeDispatchDbRow for FakeEdgeDispatchRow {
        fn json_column(&self, column: &str) -> Result<serde_json::Value, sqlx::Error> {
            if self.failed_column == Some(column) {
                return Err(sqlx::Error::ColumnNotFound(column.to_string()));
            }
            match column {
                "payload_json" => Ok(json!({"tool":"agent_fanout"})),
                _ => Err(sqlx::Error::ColumnNotFound(column.to_string())),
            }
        }

        fn i64_column(&self, column: &str) -> Result<i64, sqlx::Error> {
            if self.failed_column == Some(column) {
                return Err(sqlx::Error::ColumnNotFound(column.to_string()));
            }
            match column {
                "pending_wait_us" => Ok(1_234),
                "pending_rows" => Ok(3),
                "dispatched_rows" => Ok(2),
                "oldest_pending_age_us" => Ok(1_500),
                "oldest_dispatched_age_us" => Ok(2_001),
                _ => Err(sqlx::Error::ColumnNotFound(column.to_string())),
            }
        }

        fn string_column(&self, column: &str) -> Result<String, sqlx::Error> {
            if self.failed_column == Some(column) {
                return Err(sqlx::Error::ColumnNotFound(column.to_string()));
            }
            Ok(match column {
                "user_id" => "user-1",
                "session_id" => "session-1",
                "run_id" => "run-1",
                "turn_chain_id" => "turn-chain-1",
                "edge_agent_id" => "edge-1",
                "request_id" => "request-1",
                "payload_json" => r#"{"tool":"agent_fanout"}"#,
                _ => return Err(sqlx::Error::ColumnNotFound(column.to_string())),
            }
            .to_string())
        }

        fn optional_string_column(&self, column: &str) -> Result<Option<String>, sqlx::Error> {
            Err(sqlx::Error::ColumnNotFound(column.to_string()))
        }
    }

    #[test]
    fn claimed_dispatch_row_decode_preserves_values() {
        let row = decode_claimed_dispatch_row(&FakeEdgeDispatchRow::complete()).unwrap();

        assert_eq!(row.user_id, "user-1");
        assert_eq!(row.session_id, "session-1");
        assert_eq!(row.run_id, "run-1");
        assert_eq!(row.turn_chain_id, "turn-chain-1");
        assert_eq!(row.edge_agent_id, "edge-1");
        assert_eq!(row.request_id, "request-1");
        assert_eq!(row.payload_json, r#"{"tool":"agent_fanout"}"#);
        assert_eq!(row.pending_wait_us, 1_234);
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn relay_claim_waits_without_a_claim_permit_then_selects_current_work() {
        let pool = setup_edge_dispatch_db_it().await;
        let service = DatabaseEdgeDispatchService::from_shared(&pool);
        let user = format!("batch-queue-{}", uuid::Uuid::new_v4());
        let mut pressure = service
            .limits
            .acquire_relay_payload(RELAY_PAYLOAD_BUDGET_KIB)
            .await
            .unwrap();
        let first = EdgeDispatchIdentity::new(&user, "s", "r", "t", "first");
        let second = first.for_request_id("second");
        let third = first.for_request_id("third");
        let replacement = first.for_request_id("z-replacement");
        let small = first.for_request_id("small");
        let payload = json!({"tool":"bash","args":{"command":"pwd"}});
        for (identity, edge) in [
            (&first, "large"),
            (&second, "large"),
            (&third, "large"),
            (&small, "small"),
        ] {
            service
                .admit_dispatch(identity, edge, &payload)
                .await
                .unwrap();
        }

        let slots = service.limits.claim.available_permits();
        let mut waiting = Box::pin(service.poll_pending(&user, "large"));
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                tokio::select! {
                    result = &mut waiting => panic!("claim ran without payload capacity: {result:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {
                        if service.limits.claim.available_permits() == slots {
                            break;
                        }
                    }
                }
            }
        }).await.unwrap();
        // The probe has finished. Change the queue before releasing memory.
        assert!(
            service
                .fail_dispatch(&first, "large", EDGE_DISPATCH_CANCELLED_REASON)
                .await
                .unwrap()
        );
        service
            .admit_dispatch(&replacement, "large", &payload)
            .await
            .unwrap();
        drop(pressure.split(2 * MAX_RELAY_REQUEST_KIB as usize));
        let rows = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(EdgeDispatchRow::identity)
                .collect::<Vec<_>>(),
            [second, third]
        );
        let next =
            tokio::time::timeout(Duration::from_secs(5), service.poll_pending(&user, "small"))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(next[0].identity(), small);
        drop(rows);
        drop(next);
        let suffix =
            tokio::time::timeout(Duration::from_secs(5), service.poll_pending(&user, "large"))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(suffix[0].identity(), replacement);
        drop(pressure);
        sqlx::query("DELETE FROM edge_pending_dispatch WHERE user_id = ?")
            .bind(&user)
            .execute(pool.get())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn relay_claim_keeps_full_batch_width_and_releases_payload_per_row() {
        let pool = setup_edge_dispatch_db_it().await;
        let service = DatabaseEdgeDispatchService::from_shared(&pool);
        let user = format!("batch-limit-{}", uuid::Uuid::new_v4());
        let payload = json!({"tool":"bash","args":{"command":"x".repeat(512 * 1024)}});
        for request in 0..=RELAY_CLAIM_ROWS {
            let identity = EdgeDispatchIdentity::new(&user, "s", "r", "t", format!("{request:02}"));
            service
                .admit_dispatch(&identity, "edge", &payload)
                .await
                .unwrap();
        }
        let mut claimed = service.poll_pending(&user, "edge").await.unwrap();
        assert_eq!(claimed.len(), RELAY_CLAIM_ROWS);
        let row_kib = relay_payload_kib(claimed[0].payload_json.len()) as usize;
        let max = RELAY_PAYLOAD_BUDGET_KIB as usize;
        assert_eq!(
            service.limits.relay_payload.available_permits(),
            max - RELAY_CLAIM_ROWS * row_kib
        );
        drop(claimed.remove(0));
        assert_eq!(
            service.limits.relay_payload.available_permits(),
            max - (RELAY_CLAIM_ROWS - 1) * row_kib
        );
        drop(claimed);
        assert_eq!(service.limits.relay_payload.available_permits(), max);
        let suffix = service.poll_pending(&user, "edge").await.unwrap();
        assert_eq!(suffix.len(), 1);
        assert_eq!(suffix[0].request_id, format!("{RELAY_CLAIM_ROWS:02}"));
        sqlx::query("DELETE FROM edge_pending_dispatch WHERE user_id = ?")
            .bind(&user)
            .execute(pool.get())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pending_wakeup_is_connection_scoped_and_coalescing() {
        let hub = Arc::new(EdgeDispatchWakeHub::default());
        let mut intended = hub.subscribe("owner-a", "edge-a", Some("current")).await;
        let old_socket = hub.subscribe("owner-a", "edge-a", Some("old")).await;
        let other_owner = hub.subscribe("owner-b", "edge-a", Some("current")).await;
        let other_edge = hub.subscribe("owner-a", "edge-b", Some("current")).await;

        hub.notify("owner-a", "edge-a", Some("current")).await;
        intended.changed().await.unwrap();
        assert_eq!(intended.borrow().revision, 1);
        assert!(!old_socket.has_changed().unwrap());
        assert!(!other_owner.has_changed().unwrap());
        assert!(!other_edge.has_changed().unwrap());

        // Watch notifications intentionally coalesce; durable polling still
        // claims every queued row.
        hub.notify("owner-a", "edge-a", Some("current")).await;
        hub.notify("owner-a", "edge-a", Some("current")).await;
        intended.changed().await.unwrap();
        assert_eq!(intended.borrow().revision, 3);
    }

    #[test]
    fn pending_wakeup_fences_empty_against_admission_only() {
        let mut wake = EdgeDispatchWake::default();
        let old = wake.revision;
        wake.admitted();
        assert!(!wake.observe(old, 0));
        assert!(!wake.observe(old, 3));
        let before_query = wake.revision;
        wake.recover();
        assert!(wake.observe(before_query, 3));
        assert_eq!(wake.observed_pending(), Some(3));
        assert!(wake.observe(before_query, 0));
        assert!(!wake.may_have_work());
    }

    #[tokio::test]
    async fn small_pool_uses_recovery_wakes_without_opening_observer_connections() {
        for size in [1, 2] {
            let pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(size)
                .min_connections(0)
                .connect_lazy("mysql://root:unused@127.0.0.1:1/unused")
                .unwrap();
            let hub = Arc::new(EdgeDispatchWakeHub::new(pool.clone()));
            let mut wake = hub.subscribe("user", "edge", None).await;
            tokio::time::timeout(Duration::from_secs(1), wake.changed())
                .await
                .expect("small pool must still wake pending dispatches")
                .expect("wake source remains open");
            tokio::time::timeout(Duration::from_secs(3), wake.changed())
                .await
                .expect("small pool must keep recovering new pending dispatches")
                .expect("wake source remains open");
            assert_eq!(pool.size(), 0, "observer must leave the small pool free");
        }
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn matrixone_pending_observer_filters_cross_pairs() {
        let pool = setup_edge_dispatch_db_it().await;
        let service = DatabaseEdgeDispatchService::from_shared(&pool);
        let unique = Uuid::new_v4().to_string();
        let user_a = format!("wake-a-{unique}");
        let user_b = format!("wake-b-{unique}");
        let user_c = format!("wake-c-{unique}");
        let edge_a = format!("edge-a-{unique}");
        let edge_b = format!("edge-b-{unique}");
        let targets = vec![
            (user_a.clone(), edge_a.clone(), String::new()),
            (user_b.clone(), edge_b.clone(), String::new()),
        ];
        let mut receivers = Vec::new();
        {
            let mut subscribers = service.wake_hub.subscribers.lock().await;
            for key in &targets {
                let (sender, receiver) = tokio::sync::watch::channel(EdgeDispatchWake::default());
                subscribers.insert(key.clone(), sender);
                receivers.push(receiver);
            }
        }
        let rows = [
            (
                EdgeDispatchIdentity::new(&user_a, "s", "r", "t", "cross"),
                &edge_b,
            ),
            (
                EdgeDispatchIdentity::new(&user_c, "s", "r", "t", "unrelated"),
                &edge_a,
            ),
            (
                EdgeDispatchIdentity::new(&user_a, "s", "r", "t", "target-a"),
                &edge_a,
            ),
            (
                EdgeDispatchIdentity::new(&user_b, "s", "r", "t", "target-b"),
                &edge_b,
            ),
        ];
        for (identity, edge) in &rows[..2] {
            service
                .admit_dispatch(identity, edge, &json!({}))
                .await
                .unwrap();
        }
        assert!(
            service
                .wake_hub
                .pending_targets(&targets)
                .await
                .unwrap()
                .is_empty()
        );
        for (identity, edge) in &rows[2..] {
            service
                .admit_dispatch(identity, edge, &json!({}))
                .await
                .unwrap();
        }
        let found = service.wake_hub.pending_targets(&targets).await.unwrap();
        assert_eq!(found.len(), 2);
        assert!(targets.iter().all(|target| found.get(target) == Some(&1)));
        for (identity, _) in &rows {
            cleanup_edge_dispatch_fixture(&pool, identity).await;
        }
        drop(receivers);
    }

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
    async fn matrixone_slow_observer_preserves_recovery_and_pool_capacity() {
        let admin = setup_edge_dispatch_db_it().await;
        let database = format!("astra_test_wake_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE `{database}`")))
            .execute(admin.get())
            .await
            .expect("create isolated wake test database");
        let mut settings = astra_core::MatrixOneSettings::from_env();
        settings.database = database.clone();
        settings.db_pool_max_connections = 3;
        settings.db_pool_min_connections = 0;
        let pool = astra_core::SharedPool::new(&settings).await.unwrap();
        sqlx::query(
            "CREATE VIEW edge_agent_registry AS \
             SELECT 'slow-user' AS user_id, 'slow-edge' AS edge_agent_id, \
             'slow-connection' AS edge_id, 1 AS registration_state, NOW(6) AS last_heartbeat_at",
        )
        .execute(pool.get())
        .await
        .expect("create the current lease for the slow observer fixture");
        sqlx::query(
            "CREATE VIEW edge_pending_dispatch AS \
             SELECT 'slow-user' AS user_id, 'slow-edge' AS edge_agent_id, \
             IF(SLEEP(8) = 0, 'pending', 'error') AS status",
        )
        .execute(pool.get())
        .await
        .expect("create slow read-only observer fixture");

        // A TCP proxy lets this test sever exactly the observer connection,
        // including on MatrixOne versions without SQL KILL CONNECTION.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = listener.local_addr().unwrap();
        let upstream = (settings.host.clone(), settings.port);
        let disconnect = Arc::new(tokio::sync::Notify::new());
        let proxy_disconnect = disconnect.clone();
        let proxy = tokio::spawn(async move {
            let mut first = true;
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                let mut server = tokio::net::TcpStream::connect(&upstream).await.unwrap();
                let disconnect = first.then(|| proxy_disconnect.clone());
                first = false;
                tokio::spawn(async move {
                    if let Some(disconnect) = disconnect {
                        tokio::select! {
                            _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {},
                            _ = disconnect.notified() => {},
                        }
                    } else {
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                    }
                });
            }
        });
        settings.host = proxy_address.ip().to_string();
        settings.port = proxy_address.port();
        let observed_pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(3)
            .connect_lazy(&settings.database_url_with_password())
            .unwrap();
        let hub = Arc::new(EdgeDispatchWakeHub::new(observed_pool.clone()));
        let started = tokio::time::Instant::now();
        let mut wakes = vec![
            hub.subscribe("slow-user", "slow-edge", Some("slow-connection"))
                .await,
        ];
        for index in 0..512 {
            wakes.push(
                hub.subscribe("other-user", &format!("edge-{index}"), None)
                    .await,
            );
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let rows = sqlx::query("SHOW FULL PROCESSLIST")
                    .fetch_all(admin.get())
                    .await
                    .expect("inspect the isolated observer query");
                for row in rows {
                    let db = row.try_get::<Option<String>, _>("db").ok().flatten();
                    let info = row.try_get::<Option<String>, _>("info").ok().flatten();
                    if db.as_deref() == Some(database.as_str())
                        && info
                            .as_deref()
                            .is_some_and(|info| info.contains("FROM edge_pending_dispatch"))
                    {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a real slow observer query must start");
        tokio::time::timeout(Duration::from_secs(8), async {
            for wake in &mut wakes {
                wake.changed()
                    .await
                    .expect("wake subscription remains open");
            }
        })
        .await
        .expect("a slow batch must not block recovery for later batches");
        assert!(
            started.elapsed() >= EDGE_DISPATCH_WAKE_RECOVERY_INTERVAL,
            "the fixture must exercise the slow-cycle path, not an immediate error"
        );
        let mut late_wake = hub.subscribe("late-user", "late-edge", None).await;
        tokio::time::timeout(Duration::from_secs(3), late_wake.changed())
            .await
            .expect("a connection joining a stalled cycle must also receive recovery")
            .expect("late wake source remains open");
        // The observer owns its slow query until completion, while the pool
        // retains room for a normal request and for recovery claims.
        let mut connection = tokio::time::timeout(Duration::from_secs(3), observed_pool.acquire())
            .await
            .expect("slow observer must not exhaust the pool")
            .expect("available connection");
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "the ordinary request should not wait for the slow observer"
        );
        sqlx::query("SELECT 1")
            .execute(&mut *connection)
            .await
            .expect("ordinary connection works");
        drop(connection);

        // An actual connection loss must trigger temporary recovery, then
        // return to batched observation without restarting the Server.
        disconnect.notify_one();
        sqlx::query("DROP VIEW edge_pending_dispatch")
            .execute(pool.get())
            .await
            .expect("remove slow observer fixture");
        sqlx::query(
            "CREATE VIEW edge_pending_dispatch AS \
             SELECT 'slow-user' AS user_id, 'slow-edge' AS edge_agent_id, 'pending' AS status",
        )
        .execute(pool.get())
        .await
        .expect("replace it with a fast pending dispatch");
        let mut slow_wake = wakes.remove(0);
        let mut unrelated_wake = wakes.remove(0);
        drop(wakes);
        drop(late_wake);
        tokio::time::sleep(EDGE_DISPATCH_WAKE_UNKNOWN_RETRY_DELAY + Duration::from_secs(2)).await;
        slow_wake.borrow_and_update();
        unrelated_wake.borrow_and_update();
        tokio::time::timeout(Duration::from_secs(2), slow_wake.changed())
            .await
            .expect("the recovered observer must find pending work")
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(500), unrelated_wake.changed())
                .await
                .is_err(),
            "a recovered observer must stop broadcasting recovery probes"
        );
        drop(slow_wake);
        drop(unrelated_wake);
        tokio::time::timeout(Duration::from_secs(12), async {
            while hub.running.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("observer must finish its owned query and stop after disconnect");
        observed_pool.close().await;
        proxy.abort();
        pool.get().close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE `{database}`")))
            .execute(admin.get())
            .await
            .expect("drop isolated wake test database");
    }

    #[test]
    fn claimed_dispatch_row_decode_fails_loudly_on_any_column_error() {
        for column in [
            "user_id",
            "session_id",
            "run_id",
            "turn_chain_id",
            "edge_agent_id",
            "request_id",
            "payload_json",
            "pending_wait_us",
        ] {
            let error =
                decode_claimed_dispatch_row(&FakeEdgeDispatchRow::fail_on(column)).unwrap_err();
            assert!(
                error.contains("edge_dispatch poll row decode") && error.contains(column),
                "decode error should identify poll row column `{column}`: {error}"
            );
        }
    }

    #[test]
    fn backlog_row_decode_preserves_counts_and_rounds_age_up_to_ms() {
        let row = decode_backlog_row(&FakeEdgeDispatchRow::complete()).unwrap();

        assert_eq!(
            row,
            EdgeDispatchBacklogRow {
                pending_rows: 3,
                dispatched_rows: 2,
                oldest_pending_age_ms: 2,
                oldest_dispatched_age_ms: 3,
            }
        );
    }

    #[test]
    fn backlog_row_decode_fails_loudly_on_any_column_error() {
        for column in [
            "pending_rows",
            "dispatched_rows",
            "oldest_pending_age_us",
            "oldest_dispatched_age_us",
        ] {
            let error = decode_backlog_row(&FakeEdgeDispatchRow::fail_on(column)).unwrap_err();
            assert!(
                error.contains("edge_dispatch backlog row decode") && error.contains(column),
                "backlog decode error should identify `{column}`: {error}"
            );
        }
    }

    #[test]
    fn apply_backlog_metrics_updates_cross_pod_backlog_gauges() {
        let metrics = crate::multi_agent::metrics::shared_metrics();

        apply_backlog_metrics(
            &metrics,
            EdgeDispatchBacklogRow {
                pending_rows: 7,
                dispatched_rows: 5,
                oldest_pending_age_ms: 11_000,
                oldest_dispatched_age_ms: 13_000,
            },
        );

        assert_eq!(metrics.dispatch_pending_rows.load(Ordering::Relaxed), 7);
        assert_eq!(metrics.dispatch_dispatched_rows.load(Ordering::Relaxed), 5);
        assert_eq!(
            metrics
                .dispatch_oldest_pending_age_ms
                .load(Ordering::Relaxed),
            11_000
        );
        assert_eq!(
            metrics
                .dispatch_oldest_dispatched_age_ms
                .load(Ordering::Relaxed),
            13_000
        );
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn matrixone_backlog_metrics_decode_real_aggregate_types() {
        let pool = setup_edge_dispatch_db_it().await;
        let request_id = format!("edge-backlog-{}", Uuid::new_v4());
        let identity = EdgeDispatchIdentity::new(
            format!("user-{request_id}"),
            format!("session-{request_id}"),
            format!("run-{request_id}"),
            format!("chain-{request_id}"),
            &request_id,
        );
        cleanup_edge_dispatch_fixture(&pool, &identity).await;

        DatabaseEdgeDispatchService::from_shared(&pool)
            .admit_dispatch(&identity, "edge-backlog-agent", &json!({"tool":"probe"}))
            .await
            .expect("insert backlog fixture");

        let metrics = crate::multi_agent::metrics::shared_metrics();
        refresh_edge_dispatch_backlog_metrics(&pool, &metrics)
            .await
            .expect("MatrixOne SUM/COALESCE columns must decode as signed integers");
        assert!(
            metrics.dispatch_pending_rows.load(Ordering::Relaxed) >= 1,
            "the inserted pending row must be visible in DB-authoritative gauges"
        );

        cleanup_edge_dispatch_fixture(&pool, &identity).await;
    }

    #[test]
    fn failed_dispatch_result_json_uses_tool_error_status() {
        let identity =
            EdgeDispatchIdentity::new("user-1", "session-1", "run-1", "turn-chain-1", "request-1");
        let result = edge_dispatch_failed_result_json(
            identity.request_id_json_value(),
            "edge dispatch expired".to_string(),
        );
        let value: serde_json::Value =
            serde_json::from_str(&result).expect("failed result should be JSON");

        assert_eq!(value["request_id"], identity.request_id_json_value());
        assert_eq!(value["status"], "error");
        assert_eq!(value["output"], "edge dispatch expired");
        assert_eq!(value["duration_ms"], 0);
    }

    #[test]
    fn durable_payload_comparison_uses_json_semantics_not_database_formatting() {
        let persisted =
            r#"{"duration_ms": 12, "output": "ok", "request_id": "r1", "status": "completed"}"#;
        let reordered_replay =
            r#"{"request_id":"r1","status":"completed","output":"ok","duration_ms":12}"#;

        assert!(json_payloads_match(persisted, reordered_replay).unwrap());
        assert!(
            !json_payloads_match(
                persisted,
                r#"{"request_id":"r1","status":"completed","output":"changed","duration_ms":12}"#
            )
            .unwrap()
        );
        assert!(
            json_payloads_match(persisted, "not-json")
                .unwrap_err()
                .contains("replayed durable payload is invalid JSON")
        );
        assert!(
            json_payloads_match("not-json", reordered_replay)
                .unwrap_err()
                .contains("persisted durable payload is invalid JSON")
        );
    }

    #[test]
    fn dispatch_payload_serialization_is_ordered_and_keeps_numeric_types() {
        let payload: serde_json::Value = serde_json::from_str(
            r#"{"args":{"timestamp":8.949943645992772e17,"zero":-0.0},"tool":"bash"}"#,
        )
        .unwrap();
        let reordered: serde_json::Value = serde_json::from_str(
            r#"{"tool":"bash","args":{"zero":-0.0,"timestamp":8.949943645992772e17}}"#,
        )
        .unwrap();
        assert_eq!(payload.to_string(), reordered.to_string());
        let mut changed = reordered;
        changed["args"]["zero"] = json!(0.0);
        assert_ne!(payload.to_string(), changed.to_string());
    }

    #[test]
    fn claimed_dispatch_update_count_must_match_selected_rows() {
        validate_claimed_dispatch_update_count(2, 2).expect("matching counts are valid");

        let error = validate_claimed_dispatch_update_count(2, 1)
            .expect_err("claim/update mismatch must fail loudly");
        assert!(
            error.contains("claimed 2 rows but updated 1"),
            "error should identify claim/update mismatch: {error}"
        );
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn matrixone_tool_outcome_inspection_is_scoped_and_bounded() {
        let pool = setup_edge_dispatch_db_it().await;
        let writer = DatabaseEdgeDispatchService::from_shared(&pool);
        let reader = DatabaseEdgeDispatchService::from_shared(&pool);
        let suffix = Uuid::new_v4().to_string();
        let user = format!("inspect-{suffix}");
        let session = format!("session-{suffix}");
        let run = format!("run-{suffix}");
        let edge = format!("edge-{suffix}");
        for index in 0..18 {
            let identity = EdgeDispatchIdentity::new(
                &user,
                &session,
                &run,
                "turn",
                format!("request-{index:02}"),
            );
            writer
                .admit_and_claim_direct_dispatch(
                    &identity,
                    &edge,
                    &json!({"request_id": identity.request_id, "tool":"grep", "args":{}}),
                )
                .await
                .unwrap();
            let result = if index == 0 {
                json!({"output":"large".repeat(20_000)})
            } else {
                json!({"output":format!("result-{index}")})
            };
            assert!(
                writer
                    .deliver_result(&identity, &edge, &result.to_string())
                    .await
                    .unwrap()
            );
        }
        let page = reader
            .inspect_run_dispatches(&user, &session, &run, None, None)
            .await
            .unwrap();
        assert_eq!(page.len(), 17);
        assert!(page.iter().all(|row| row.result_json.is_none()));
        assert!(
            page.iter()
                .all(|row| row.tool_name.as_deref() == Some("grep"))
        );
        let next = reader
            .inspect_run_dispatches(
                &user,
                &session,
                &run,
                Some((&page[15].turn_chain_id, &page[15].request_id)),
                None,
            )
            .await
            .unwrap();
        assert_eq!(next.len(), 2);
        let result = reader
            .inspect_run_dispatches(&user, &session, &run, None, Some(("turn", "request-01")))
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(result[0].result_json.as_ref().unwrap())
                .unwrap()["output"],
            "result-1"
        );
        let large = reader
            .inspect_run_dispatches(&user, &session, &run, None, Some(("turn", "request-00")))
            .await
            .unwrap();
        assert!(!large[0].result_too_large);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(large[0].result_json.as_ref().unwrap())
                .unwrap()["output"],
            "large".repeat(20_000)
        );
        let pending = EdgeDispatchIdentity::new(&user, &session, &run, "turn", "pending-expire");
        assert_eq!(
            writer
                .admit_dispatch(&pending, &edge, &json!({"tool":"bash"}))
                .await
                .unwrap(),
            EdgeDispatchAdmission::Pending
        );
        assert!(matches!(
            writer.reconcile_timeout(&pending, &edge).await.unwrap(),
            TimeoutReconciliation::ExpiredBeforeClaim
        ));
        let expired = reader
            .inspect_run_dispatches(
                &user,
                &session,
                &run,
                None,
                Some((&pending.turn_chain_id, &pending.request_id)),
            )
            .await
            .unwrap();
        let receipt: EdgeDispatchServerReceipt =
            serde_json::from_str(expired[0].result_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            receipt.kind,
            EdgeDispatchServerReceiptKind::ExpiredBeforeClaim
        );
        assert_eq!(receipt.identity, pending);
        assert_eq!(receipt.edge_agent_id, edge);
        assert!(matches!(
            writer.reconcile_timeout(&pending, &edge).await.unwrap(),
            TimeoutReconciliation::Terminal(EdgeDispatchTerminal::ServerReceipt(receipt))
                if receipt.kind == EdgeDispatchServerReceiptKind::ExpiredBeforeClaim
                    && receipt.identity == pending && receipt.edge_agent_id == edge
        ));
        assert!(reader.poll_pending(&user, &edge).await.unwrap().is_empty());

        let raced = EdgeDispatchIdentity::new(&user, &session, &run, "turn", "raced-completion");
        writer
            .admit_dispatch(&raced, &edge, &json!({"tool":"bash"}))
            .await
            .unwrap();
        assert_eq!(reader.poll_pending(&user, &edge).await.unwrap().len(), 1);
        assert!(matches!(
            writer.reconcile_timeout(&raced, &edge).await.unwrap(),
            TimeoutReconciliation::Unknown
        ));
        let running = reader
            .inspect_run_dispatches(
                &user,
                &session,
                &run,
                None,
                Some((&raced.turn_chain_id, &raced.request_id)),
            )
            .await
            .unwrap();
        assert_eq!(running[0].status, "dispatched");
        assert!(running[0].result_json.is_none());
        assert!(
            writer
                .deliver_result(&raced, &edge, r#"{"status":"completed","output":"late"}"#)
                .await
                .unwrap()
        );
        let reconciled = writer.reconcile_timeout(&raced, &edge).await.unwrap();
        assert!(
            matches!(&reconciled, TimeoutReconciliation::Terminal(EdgeDispatchTerminal::UnvalidatedToolResult(body)) if body.json().contains("late"))
        );
        drop(reconciled);
        assert!(matches!(
            writer
                .reconcile_timeout(&raced, "wrong-edge")
                .await
                .unwrap(),
            TimeoutReconciliation::Unknown
        ));
        let completed = reader
            .inspect_run_dispatches(
                &user,
                &session,
                &run,
                None,
                Some((&raced.turn_chain_id, &raced.request_id)),
            )
            .await
            .unwrap();
        assert_eq!(completed[0].status, "completed");
        assert!(
            completed[0]
                .result_json
                .as_deref()
                .unwrap()
                .contains("late")
        );
        assert!(
            reader
                .inspect_run_dispatches("other-user", &session, &run, None, None)
                .await
                .is_err()
        );
        let invocation = astra_turn_types::ToolInvocationIdentity::new(
            &user,
            &session,
            &run,
            "turn",
            "service-account-call",
        )
        .unwrap();
        let edge_owner = format!("edge-owner-{suffix}");
        let cross_owner = EdgeDispatchIdentity::new(
            &edge_owner,
            &session,
            &run,
            "turn",
            invocation.storage_key(),
        );
        let payload = json!({"identity":invocation, "tool":"grep", "args":{}});
        writer
            .admit_and_claim_direct_dispatch(&cross_owner, &edge, &payload)
            .await
            .unwrap();
        let cross_result = reader
            .inspect_run_dispatches(
                &user,
                &session,
                &run,
                None,
                Some((&cross_owner.turn_chain_id, &cross_owner.request_id)),
            )
            .await
            .unwrap();
        assert_eq!(cross_result.len(), 1);
        assert_eq!(cross_result[0].edge_owner_user_id, edge_owner);
        assert!(
            reader
                .inspect_run_dispatches(
                    "other-user",
                    &session,
                    &run,
                    None,
                    Some((&cross_owner.turn_chain_id, &cross_owner.request_id)),
                )
                .await
                .is_err()
        );

        let other_owner = EdgeDispatchIdentity::new(
            format!("other-edge-owner-{suffix}"),
            &session,
            &run,
            "turn",
            &cross_owner.request_id,
        );
        writer
            .admit_and_claim_direct_dispatch(&other_owner, &edge, &payload)
            .await
            .unwrap();
        assert!(
            reader
                .inspect_run_dispatches(
                    &user,
                    &session,
                    &run,
                    None,
                    Some((&cross_owner.turn_chain_id, &cross_owner.request_id)),
                )
                .await
                .is_err(),
            "two owners for the same invocation must not be silently selected"
        );
        for identity in [&cross_owner, &other_owner] {
            sqlx::query("DELETE FROM edge_pending_dispatch WHERE user_id = ? AND session_id = ? AND run_id = ?")
                .bind(&identity.user_id).bind(&session).bind(&run).execute(pool.get()).await.unwrap();
        }
        sqlx::query(
            "DELETE FROM edge_pending_dispatch WHERE user_id = ? AND session_id = ? AND run_id = ?",
        )
        .bind(&user)
        .bind(&session)
        .bind(&run)
        .execute(pool.get())
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn matrixone_direct_admission_is_never_visible_to_relay_polling() {
        let pool = setup_edge_dispatch_db_it().await;
        let direct = DatabaseEdgeDispatchService::from_shared(&pool);
        let relay = DatabaseEdgeDispatchService::from_shared(&pool);
        let unique = Uuid::new_v4().to_string();
        let user_id = format!("direct-user-{unique}");
        let edge_agent_id = format!("direct-edge-{unique}");
        let identity = EdgeDispatchIdentity::new(
            &user_id,
            format!("session-{unique}"),
            format!("run-{unique}"),
            format!("chain-{unique}"),
            format!("request-{unique}"),
        );
        cleanup_edge_dispatch_fixture(&pool, &identity).await;
        let payload = json!({
            "request_id": identity.request_id,
            "tool": "bash",
            "args": {"command": "😀x".repeat(30_000)},
        })
        .to_string();

        let admission = direct
            .admit_and_claim_direct_dispatch(
                &identity,
                &edge_agent_id,
                &parse_dispatch_payload(&payload),
            )
            .await
            .expect("direct admission");

        assert_eq!(admission, EdgeDirectDispatchAdmission::Claimed);
        let persisted = sqlx::query(
            "SELECT edge_agent_id, payload_json, status \
             FROM edge_pending_dispatch \
             WHERE user_id = ? AND session_id = ? AND run_id = ? \
               AND turn_chain_id = ? AND request_id = ?",
        )
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.request_id)
        .fetch_one(pool.get())
        .await
        .expect("direct admission must persist its claimed row");
        assert_eq!(
            persisted
                .try_get::<String, _>("edge_agent_id")
                .expect("persisted edge owner"),
            edge_agent_id
        );
        assert_eq!(
            persisted
                .try_get::<String, _>("status")
                .expect("persisted dispatch status"),
            "dispatched"
        );
        assert_eq!(
            persisted
                .try_get::<Option<String>, _>("payload_json")
                .unwrap(),
            None
        );
        assert_eq!(
            direct
                .admit_and_claim_direct_dispatch(
                    &identity,
                    &edge_agent_id,
                    &parse_dispatch_payload(&payload)
                )
                .await
                .unwrap(),
            EdgeDirectDispatchAdmission::Observing
        );
        assert!(matches!(
            direct
                .admit_and_claim_direct_dispatch(&identity, &edge_agent_id, &json!({}))
                .await,
            Err(EdgeDispatchAdmissionError::Rejected(_))
        ));
        assert!(
            relay
                .poll_pending(&user_id, &edge_agent_id)
                .await
                .expect("relay poll")
                .is_empty(),
            "directly claimed credentials-free payload must never reach relay delivery"
        );
        cleanup_edge_dispatch_fixture(&pool, &identity).await;
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn matrixone_dispatch_round_trip_survives_cross_pod_delivery() {
        let pool = setup_edge_dispatch_db_it().await;
        let pod_a = DatabaseEdgeDispatchService::from_shared(&pool);
        let pod_b = DatabaseEdgeDispatchService::from_shared(&pool);
        let pod_c = DatabaseEdgeDispatchService::from_shared(&pool);

        let user_id = format!("edge-user-{}", Uuid::new_v4());
        let other_user_id = format!("edge-other-{}", Uuid::new_v4());
        let edge_agent_id = format!("edge-agent-{}", Uuid::new_v4());
        let other_edge_agent_id = format!("edge-other-agent-{}", Uuid::new_v4());
        let request_id = format!("edge-req-{}", Uuid::new_v4());
        let identity = EdgeDispatchIdentity::new(
            &user_id,
            format!("session-{request_id}"),
            format!("run-{request_id}"),
            format!("chain-{request_id}"),
            &request_id,
        );
        let other_identity = EdgeDispatchIdentity::new(
            &other_user_id,
            identity.session_id.clone(),
            identity.run_id.clone(),
            identity.turn_chain_id.clone(),
            &request_id,
        );
        cleanup_edge_dispatch_fixture(&pool, &identity).await;
        cleanup_edge_dispatch_fixture(&pool, &other_identity).await;
        let mut cross_pod_wakeup = pod_b
            .subscribe_pending_wakeup(&user_id, &edge_agent_id, None)
            .await
            .expect("database edge service starts wake subscription")
            .expect("database edge service exposes wake subscription");

        let payload = json!({
            "request_id": request_id,
            "tool": "bash",
            "args": {"cmd": "printf ok", "content": "😀x".repeat(30_000)}
        })
        .to_string();
        assert_eq!(
            pod_a
                .admit_dispatch(&identity, &edge_agent_id, &parse_dispatch_payload(&payload))
                .await
                .expect("admit pending dispatch"),
            EdgeDispatchAdmission::Pending
        );
        pod_a
            .admit_dispatch(&identity, &edge_agent_id, &parse_dispatch_payload(&payload))
            .await
            .expect("duplicate insert should be idempotent");
        tokio::time::timeout(Duration::from_secs(1), cross_pod_wakeup.changed())
            .await
            .expect("replacement pod should observe durable admission without 2s socket polling")
            .expect("wake observer remains active");

        let wrong_agent_rows = pod_b
            .poll_pending(&user_id, &other_edge_agent_id)
            .await
            .expect("wrong edge agent poll");
        assert!(wrong_agent_rows.is_empty());

        assert!(
            !pod_c
                .deliver_result(
                    &other_identity,
                    &edge_agent_id,
                    r#"{"status":"completed","output":"wrong-user"}"#,
                )
                .await
                .expect("wrong owner deliver should not error")
        );
        assert!(
            !pod_c
                .deliver_result(
                    &identity,
                    &other_edge_agent_id,
                    r#"{"status":"completed","output":"wrong-agent"}"#,
                )
                .await
                .expect("wrong agent deliver should not error")
        );

        let claimed = pod_b
            .poll_pending(&user_id, &edge_agent_id)
            .await
            .expect("correct edge agent poll");
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].user_id, user_id);
        assert_eq!(claimed[0].request_id, request_id);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&claimed[0].payload_json)
                .expect("claimed payload should be valid JSON"),
            serde_json::from_str::<serde_json::Value>(&payload).expect("payload should be JSON")
        );
        let persisted: Option<String> = sqlx::query_scalar(
            "SELECT payload_json FROM edge_pending_dispatch WHERE session_id = ? AND run_id = ? AND turn_chain_id = ? AND request_id = ? AND user_id = ?",
        )
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.request_id)
        .bind(&identity.user_id)
        .fetch_one(pool.get())
        .await
        .unwrap();
        assert_eq!(
            persisted, None,
            "relay claim keeps the execution payload in memory only"
        );
        let payload = json!({"tool": "bash", "args": {"cmd": "printf ok"}}).to_string();
        assert!(
            pod_b
                .poll_pending(&user_id, &edge_agent_id)
                .await
                .expect("already claimed poll")
                .is_empty(),
            "claimed dispatch must not be re-claimed by another pod"
        );

        let unsent = identity.for_request_id(format!("unsent-{request_id}"));
        let same_request_other_session = EdgeDispatchIdentity::new(
            &user_id,
            format!("other-session-{request_id}"),
            &identity.run_id,
            &identity.turn_chain_id,
            &unsent.request_id,
        );
        let cancelled = identity.for_request_id(format!("cancelled-{request_id}"));
        let cancelled_pending = identity.for_request_id(format!("cancelled-pending-{request_id}"));
        let cancelled_after = identity.for_request_id(format!("cancelled-after-{request_id}"));
        let other_edge = identity.for_request_id(format!("other-edge-{request_id}"));
        for (row, edge) in [
            (&unsent, &edge_agent_id),
            (&same_request_other_session, &edge_agent_id),
            (&cancelled, &edge_agent_id),
            (&cancelled_pending, &edge_agent_id),
            (&cancelled_after, &edge_agent_id),
            (&other_edge, &other_edge_agent_id),
        ] {
            pod_a
                .admit_dispatch(row, edge, &parse_dispatch_payload(&payload))
                .await
                .unwrap();
        }
        assert!(
            pod_c
                .fail_dispatch(&cancelled_pending, &edge_agent_id, "cancelled")
                .await
                .unwrap()
        );
        assert_eq!(
            pod_b
                .poll_pending(&user_id, &edge_agent_id)
                .await
                .unwrap()
                .len(),
            4
        );
        assert_eq!(
            pod_b
                .poll_pending(&user_id, &other_edge_agent_id)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            !pod_c
                .fail_dispatch(&cancelled, &edge_agent_id, "cancelled")
                .await
                .unwrap()
        );
        pod_b
            .settle_unsent(
                &edge_agent_id,
                &[
                    (unsent.clone(), r#"{"result":"unsent"}"#.into()),
                    (
                        same_request_other_session.clone(),
                        r#"{"result":"other session"}"#.into(),
                    ),
                    (cancelled.clone(), r#"{"result":"cancelled"}"#.into()),
                    (cancelled_after.clone(), r#"{"result":"settled"}"#.into()),
                    (other_edge.clone(), r#"{"result":"wrong edge"}"#.into()),
                ],
            )
            .await
            .expect("settle the untouched part of a claim in one update");
        assert!(
            !pod_c
                .fail_dispatch(&cancelled_after, &edge_agent_id, "cancelled")
                .await
                .unwrap()
        );
        assert_eq!(
            pod_c
                .wait_result(&unsent, Some(Duration::ZERO))
                .await
                .unwrap()
                .as_deref(),
            Some(r#"{"result":"unsent"}"#)
        );
        assert_eq!(
            pod_c
                .wait_result(&cancelled_after, Some(Duration::ZERO))
                .await
                .unwrap()
                .as_deref(),
            Some(r#"{"result":"settled"}"#)
        );
        assert_eq!(
            pod_c
                .wait_result(&same_request_other_session, Some(Duration::ZERO))
                .await
                .unwrap()
                .as_deref(),
            Some(r#"{"result":"other session"}"#),
            "equal request ids from different sessions must retain their own receipts"
        );
        assert!(
            pod_c
                .poll_pending(&user_id, &edge_agent_id)
                .await
                .unwrap()
                .is_empty(),
            "settled work must never be returned to the pending queue"
        );
        assert!(
            pod_c
                .poll_pending(&user_id, &other_edge_agent_id)
                .await
                .unwrap()
                .is_empty(),
            "settling unsent work must not reset a different Edge's claim"
        );
        let pending_receipt = pod_c
            .wait_result(&cancelled_pending, Some(Duration::ZERO))
            .await
            .unwrap()
            .unwrap();
        assert!(
            EdgeDispatchServerReceipt::parse_matching(
                &pending_receipt,
                &cancelled_pending,
                &edge_agent_id
            )
            .is_some_and(|receipt| receipt.kind == EdgeDispatchServerReceiptKind::Cancelled)
        );
        assert_eq!(
            pod_c
                .wait_result(&cancelled, Some(Duration::ZERO))
                .await
                .unwrap()
                .as_deref(),
            Some(r#"{"result":"cancelled"}"#),
            "a claimed unsent request must settle after cancellation"
        );

        let wait_identity = identity.clone();
        let wait = tokio::spawn(async move {
            pod_a
                .wait_result(&wait_identity, Some(std::time::Duration::from_secs(5)))
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let result_json = json!({
            "request_id": request_id,
            "status": "completed",
            "output": "ok",
            "duration_ms": 12,
            "tool_result_fields": {
                "nested": {
                    "integral_float": 86400.0,
                    "other_integral_float": 1800.0,
                    "fraction": 0.125,
                    "integer": 1800,
                    "large_integer": 9007199254740993_u64,
                }
            }
        })
        .to_string();
        assert!(
            pod_c
                .deliver_result(&identity, &edge_agent_id, &result_json)
                .await
                .expect("cross-pod deliver result")
        );
        let waited = wait
            .await
            .expect("wait task should join")
            .expect("wait_result should not fail")
            .expect("wait_result should observe completed result");
        let fresh_reader = DatabaseEdgeDispatchService::from_shared(&pool);
        let recovered = fresh_reader
            .wait_result(&identity, Some(std::time::Duration::ZERO))
            .await
            .expect("exact read must not require a prior waiter")
            .expect("completed durable row must survive coordinator recreation");
        assert_eq!(
            recovered, result_json,
            "durable receipts must preserve signed bytes, including numeric representation"
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&recovered).unwrap(),
            serde_json::from_str::<serde_json::Value>(&result_json).unwrap()
        );
        assert!(
            fresh_reader
                .wait_result(&other_identity, Some(std::time::Duration::ZERO))
                .await
                .unwrap()
                .is_none(),
            "exact recovery must preserve owner isolation"
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&waited)
                .expect("waited result should be JSON"),
            serde_json::from_str::<serde_json::Value>(&result_json).expect("result should be JSON")
        );
        assert!(
            pod_c
                .deliver_result(&identity, &edge_agent_id, &result_json)
                .await
                .expect("exact replay after lost acknowledgement"),
            "an exact terminal replay must be acknowledged idempotently"
        );
        let mut changed: serde_json::Value = serde_json::from_str(&result_json).unwrap();
        changed["tool_result_fields"]["nested"]["fraction"] = json!(0.25);
        assert!(matches!(
            pod_c
                .deliver_result(&identity, &edge_agent_id, &changed.to_string())
                .await,
            Err(EdgeDispatchDeliveryError::PayloadConflict)
        ));
        assert!(matches!(
            pod_c
                .deliver_result(
                    &identity,
                    &edge_agent_id,
                    r#"{"status":"completed","output":"duplicate"}"#,
                )
                .await,
            Err(EdgeDispatchDeliveryError::PayloadConflict)
        ));

        let row = sqlx::query(
            "SELECT status, result_json
             FROM edge_pending_dispatch
             WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? AND request_id = ?",
        )
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.request_id)
        .fetch_one(pool.get())
        .await
        .expect("load terminal dispatch row");
        let status: String = row.try_get("status").expect("status");
        let stored_result: Option<String> = row.try_get("result_json").expect("result_json");
        assert_eq!(status, "completed");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                stored_result.as_deref().expect("stored result_json")
            )
            .expect("stored result_json should be JSON"),
            serde_json::from_str::<serde_json::Value>(&result_json).expect("result should be JSON")
        );

        cleanup_edge_dispatch_fixture(&pool, &identity).await;
        cleanup_edge_dispatch_fixture(&pool, &other_identity).await;
        cleanup_edge_dispatch_fixture(&pool, &unsent).await;
        cleanup_edge_dispatch_fixture(&pool, &same_request_other_session).await;
        cleanup_edge_dispatch_fixture(&pool, &cancelled).await;
        cleanup_edge_dispatch_fixture(&pool, &cancelled_pending).await;
        cleanup_edge_dispatch_fixture(&pool, &cancelled_after).await;
        cleanup_edge_dispatch_fixture(&pool, &other_edge).await;
    }
}
