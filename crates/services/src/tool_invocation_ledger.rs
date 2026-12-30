//! MatrixOne-backed durable tool invocation ledger.
//!
//! This store owns persistence and atomic compare-and-set. Semantic result
//! caching is deliberately outside this module.

use std::collections::BTreeMap;

use crate::CancellationSafePoolConnection;
use astra_core::SharedPool;
use astra_turn_types::{
    DEFAULT_CONVERSATION_BRANCH_ID, DispatchCertainty, SessionKeyV1,
    ToolInvocationCompletionSource, ToolInvocationDecision, ToolInvocationDispatchLease,
    ToolInvocationFingerprint, ToolInvocationIdentity, ToolInvocationPrepareOutcome,
    ToolInvocationRecord, ToolInvocationResultPayload, ToolInvocationState,
    ToolInvocationTerminalOutcome,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{MySql, QueryBuilder, Row, Transaction};
use thiserror::Error;
use uuid::Uuid;

const TOOL_INVOCATION_RECORD_COLUMNS: &str = "JSON_UNQUOTE(fingerprint_json) AS fingerprint_json,
    JSON_UNQUOTE(decision_json) AS decision_json,
    JSON_UNQUOTE(outcome_json) AS outcome_json,
    JSON_UNQUOTE(completion_source_json) AS completion_source_json,
    state, dispatch_certainty, attempt_count, dispatch_owner";

const TOOL_INVOCATION_ARCHIVE_VERSION: &str = "tool-invocation-run-archive-v1";
const TOOL_INVOCATION_COMPACTION_BATCH_RECORDS: i64 = 32;
const TOOL_INVOCATION_ARCHIVE_CHUNK_MAX_BYTES: usize = 4 * 1024 * 1024;
const TOOL_INVOCATION_ARCHIVE_RETENTION_DAYS: i64 = 30;

/// Durable run-control position that a tool dispatcher has fully applied.
/// This is consumed only by the atomic `Prepared -> Dispatched` claim; it is
/// never forwarded to a provider or trusted from provider-authored arguments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolInvocationDispatchAdmission {
    pub expected_control_epoch: i64,
    pub expected_owner_generation: u64,
    pub expected_owner_pod_id: String,
    pub expected_execution_binding_generation: Option<u64>,
    pub expected_permission_revision: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolInvocationCompactionOutcome {
    pub archived_records: usize,
    pub remaining_records: u64,
    pub artifact_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolInvocationRunReconciliationOutcome {
    pub prepared_rejected: u64,
    pub inconsistent_prepared_unknown: u64,
    pub expired_dispatches_unknown: u64,
    pub active_dispatches_remaining: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolInvocationLifecycleDiagnostics {
    pub run_id: Option<String>,
    pub hot_total: u64,
    pub prepared: u64,
    pub dispatched: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub rejected: u64,
    pub outcome_unknown: u64,
    pub rejected_without_dispatch: u64,
    pub archive_chunks: u64,
    pub durable_artifact_references: u64,
    pub reconciliation_events: u64,
    pub compaction_deferred_events: u64,
    pub compaction_cursor_generation: Option<u64>,
    pub compaction_cursor_updated_at: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ToolInvocationArchiveChunk {
    version: String,
    user_id: String,
    session_id: String,
    run_id: String,
    records: Vec<ToolInvocationRecord>,
}

#[derive(Clone)]
pub struct DatabaseToolInvocationLedger {
    pool: SharedPool,
}

/// A missing hot row is only an observation, never a reservation or dispatch
/// grant. The later transactional insert/re-read still decides races.
#[derive(Clone, Debug)]
pub struct MissingToolInvocationPreparation {
    identity: ToolInvocationIdentity,
    tool: astra_turn_types::DurableToolReference,
    canonical_arguments_hash: String,
    redacted_arguments: Option<serde_json::Value>,
}

impl MissingToolInvocationPreparation {
    pub fn identity(&self) -> &ToolInvocationIdentity {
        &self.identity
    }

    pub fn matches_tool_and_arguments(&self, fingerprint: &ToolInvocationFingerprint) -> bool {
        self.tool == fingerprint.tool
            && self.canonical_arguments_hash == fingerprint.canonical_arguments_hash
    }
}

#[derive(Clone, Debug)]
pub enum ToolInvocationPreparationProbe {
    Existing(Box<ToolInvocationRecord>),
    Missing(Box<MissingToolInvocationPreparation>),
}

impl DatabaseToolInvocationLedger {
    pub fn new(pool: SharedPool) -> Self {
        Self { pool }
    }

    /// Reuse the original hot-ledger point read before semantic admission.
    /// The connection is released before judgment. A missing identity can
    /// still be archived; transactional continuation resolves that case.
    pub async fn probe_for_prepare(
        &self,
        identity: &ToolInvocationIdentity,
        fingerprint: &ToolInvocationFingerprint,
    ) -> Result<ToolInvocationPreparationProbe, ToolInvocationLedgerStoreError> {
        if let Some(record) = self.load_hot_record(identity).await? {
            if !record.fingerprint.same_tool_and_arguments(fingerprint) {
                return Err(ToolInvocationLedgerStoreError::IdentityConflict {
                    identity: Box::new(identity.clone()),
                });
            }
            return Ok(ToolInvocationPreparationProbe::Existing(Box::new(record)));
        }
        Ok(ToolInvocationPreparationProbe::Missing(Box::new(
            MissingToolInvocationPreparation {
                identity: identity.clone(),
                tool: fingerprint.tool.clone(),
                canonical_arguments_hash: fingerprint.canonical_arguments_hash.clone(),
                redacted_arguments: fingerprint.redacted_arguments.clone(),
            },
        )))
    }

    /// Return an existing identity or insert `Prepared` idempotently.
    ///
    /// Replay is independent of run admission: a terminal run may still own
    /// an authoritative hot or archived result. Only creation of a new
    /// identity is serialized with the run closure boundary. An existing
    /// identity with a different fingerprint is always a hard conflict.
    pub async fn prepare(
        &self,
        identity: &ToolInvocationIdentity,
        fingerprint: &ToolInvocationFingerprint,
        decision: &ToolInvocationDecision,
    ) -> Result<ToolInvocationPrepareOutcome, ToolInvocationLedgerStoreError> {
        self.prepare_internal(identity, fingerprint, decision, false)
            .await
    }

    pub async fn finish_prepare_after_miss(
        &self,
        missing: Box<MissingToolInvocationPreparation>,
        decision: &ToolInvocationDecision,
    ) -> Result<ToolInvocationPrepareOutcome, ToolInvocationLedgerStoreError> {
        let fingerprint = ToolInvocationFingerprint {
            tool: missing.tool.clone(),
            canonical_arguments_hash: missing.canonical_arguments_hash.clone(),
            policy_decision_id: decision.decision_id.clone(),
            redacted_arguments: missing.redacted_arguments.clone(),
        };
        self.prepare_internal(&missing.identity, &fingerprint, decision, true)
            .await
    }

    async fn prepare_internal(
        &self,
        identity: &ToolInvocationIdentity,
        fingerprint: &ToolInvocationFingerprint,
        decision: &ToolInvocationDecision,
        initial_hot_lookup_already_missed: bool,
    ) -> Result<ToolInvocationPrepareOutcome, ToolInvocationLedgerStoreError> {
        let fingerprint_json = serde_json::to_string(&fingerprint).map_err(|source| {
            ToolInvocationLedgerStoreError::Serialization {
                field: "fingerprint_json",
                source,
            }
        })?;
        let decision_json = serde_json::to_string(decision).map_err(|source| {
            ToolInvocationLedgerStoreError::Serialization {
                field: "decision_json",
                source,
            }
        })?;
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        if !initial_hot_lookup_already_missed
            && let Some(record) = load_record_in_tx(&mut tx, identity).await?
        {
            if !record.fingerprint.same_tool_and_arguments(fingerprint) {
                if rollback(tx, "prepare identity conflict").await.is_ok() {
                    connection.release();
                }
                return Err(ToolInvocationLedgerStoreError::IdentityConflict {
                    identity: Box::new(identity.clone()),
                });
            }
            tx.commit().await?;
            connection.release();
            return Ok(ToolInvocationPrepareOutcome::Existing(record));
        }
        if let Err(error) = lock_executable_run(&mut tx, identity).await {
            // Another worker may have inserted this identity and closed the
            // run during semantic admission after our missing probe. Check
            // the hot winner before falling back to archived recovery.
            if initial_hot_lookup_already_missed
                && matches!(
                    error,
                    ToolInvocationLedgerStoreError::RunNotExecutable { .. }
                        | ToolInvocationLedgerStoreError::RunNotFound { .. }
                )
                && let Some(record) = load_record_in_tx(&mut tx, identity).await?
            {
                if !record.fingerprint.same_tool_and_arguments(fingerprint) {
                    if rollback(tx, "prepare raced identity conflict")
                        .await
                        .is_ok()
                    {
                        connection.release();
                    }
                    return Err(ToolInvocationLedgerStoreError::IdentityConflict {
                        identity: Box::new(identity.clone()),
                    });
                }
                tx.commit().await?;
                connection.release();
                return Ok(ToolInvocationPrepareOutcome::Existing(record));
            }
            if rollback(tx, "prepare run admission denied").await.is_ok() {
                connection.release();
            } else {
                // Archive recovery needs another checkout. A failed rollback
                // leaves this physical connection untrusted, so close it
                // before starting that independent read.
                drop(connection);
            }
            if matches!(
                &error,
                ToolInvocationLedgerStoreError::RunNotExecutable { .. }
            ) {
                return match self.load_archived_record(identity).await {
                    Ok(Some(record)) => {
                        if !record.fingerprint.same_tool_and_arguments(fingerprint) {
                            Err(ToolInvocationLedgerStoreError::IdentityConflict {
                                identity: Box::new(identity.clone()),
                            })
                        } else {
                            Ok(ToolInvocationPrepareOutcome::Existing(record))
                        }
                    }
                    Ok(None)
                    | Err(ToolInvocationLedgerStoreError::TerminalRunRecordUnavailable {
                        ..
                    }) => Err(error),
                    Err(archive_error) => Err(archive_error),
                };
            }
            return Err(error);
        }
        let inserted = sqlx::query(
            "INSERT IGNORE INTO tool_invocation_ledger (
                user_id, session_id, run_id, turn_chain_id, invocation_id,
                identity_key, fingerprint_json, decision_json, state, dispatch_certainty, attempt_count
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'prepared', 'not_dispatched', 0)",
        )
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.invocation_id)
        .bind(identity.storage_key())
        .bind(&fingerprint_json)
        .bind(&decision_json)
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;

        let record = load_record_in_tx(&mut tx, identity).await?.ok_or_else(|| {
            ToolInvocationLedgerStoreError::MissingAfterPrepare {
                identity: identity.clone(),
            }
        })?;
        if !record.fingerprint.same_tool_and_arguments(fingerprint) {
            if rollback(tx, "prepare identity conflict").await.is_ok() {
                connection.release();
            }
            return Err(ToolInvocationLedgerStoreError::IdentityConflict {
                identity: Box::new(identity.clone()),
            });
        }
        tx.commit().await?;
        connection.release();

        Ok(if inserted {
            ToolInvocationPrepareOutcome::Prepared(record)
        } else {
            ToolInvocationPrepareOutcome::Existing(record)
        })
    }

    pub async fn get(
        &self,
        identity: &ToolInvocationIdentity,
    ) -> Result<Option<ToolInvocationRecord>, ToolInvocationLedgerStoreError> {
        match self.load_hot_record(identity).await? {
            Some(record) => Ok(Some(record)),
            None => self.load_archived_record(identity).await,
        }
    }

    async fn load_hot_record(
        &self,
        identity: &ToolInvocationIdentity,
    ) -> Result<Option<ToolInvocationRecord>, ToolInvocationLedgerStoreError> {
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let row = select_record_query(identity)
            .fetch_optional(connection.connection_mut())
            .await?;
        connection.release();
        row.as_ref()
            .map(|row| decode_record(row, identity))
            .transpose()
    }

    /// Bounded, owner-scoped evidence for introspect/reflect. This is a
    /// projection of the ledger, archive, reference, event, and maintenance
    /// authorities; it never controls invocation execution.
    pub async fn lifecycle_diagnostics(
        &self,
        user_id: &str,
        session_id: &str,
        run_id: Option<&str>,
    ) -> Result<ToolInvocationLifecycleDiagnostics, ToolInvocationLedgerStoreError> {
        let hot: (i64, i64, i64, i64, i64, i64, i64, i64) = if let Some(run_id) = run_id {
            sqlx::query_as(
                "SELECT COUNT(*),
                        CAST(COALESCE(SUM(CASE WHEN state = 'prepared' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'dispatched' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'succeeded' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'failed' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'rejected' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'outcome_unknown' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'rejected' AND dispatch_certainty = 'not_dispatched' THEN 1 ELSE 0 END), 0) AS SIGNED)
                 FROM tool_invocation_ledger
                 WHERE user_id = ? AND session_id = ? AND run_id = ?",
            )
            .bind(user_id)
            .bind(session_id)
            .bind(run_id)
            .fetch_one(self.pool.get())
            .await?
        } else {
            sqlx::query_as(
                "SELECT COUNT(*),
                        CAST(COALESCE(SUM(CASE WHEN state = 'prepared' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'dispatched' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'succeeded' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'failed' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'rejected' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'outcome_unknown' THEN 1 ELSE 0 END), 0) AS SIGNED),
                        CAST(COALESCE(SUM(CASE WHEN state = 'rejected' AND dispatch_certainty = 'not_dispatched' THEN 1 ELSE 0 END), 0) AS SIGNED)
                 FROM tool_invocation_ledger
                 WHERE user_id = ? AND session_id = ?",
            )
            .bind(user_id)
            .bind(session_id)
            .fetch_one(self.pool.get())
            .await?
        };
        let archive_chunks: i64 = if let Some(run_id) = run_id {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM tool_invocation_archive_chunks
                 WHERE user_id = ? AND session_id = ? AND run_id = ?",
            )
            .bind(user_id)
            .bind(session_id)
            .bind(run_id)
            .fetch_one(self.pool.get())
            .await?
        } else {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM tool_invocation_archive_chunks
                 WHERE user_id = ? AND session_id = ?",
            )
            .bind(user_id)
            .bind(session_id)
            .fetch_one(self.pool.get())
            .await?
        };
        let durable_artifact_references: i64 = if let Some(run_id) = run_id {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM session_artifact_references refs
                 WHERE refs.user_id = ? AND refs.session_id = ?
                   AND refs.reference_kind = 'invocation_ledger'
                   AND (
                       refs.reference_id = ?
                       OR EXISTS (
                           SELECT 1 FROM tool_invocation_ledger ledger
                           WHERE ledger.user_id = refs.user_id
                             AND ledger.session_id = refs.session_id
                             AND ledger.run_id = ?
                             AND ledger.identity_key = refs.reference_id
                       )
                   )",
            )
            .bind(user_id)
            .bind(session_id)
            .bind(run_id)
            .bind(run_id)
            .fetch_one(self.pool.get())
            .await?
        } else {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM session_artifact_references
                 WHERE user_id = ? AND session_id = ?
                   AND reference_kind = 'invocation_ledger'",
            )
            .bind(user_id)
            .bind(session_id)
            .fetch_one(self.pool.get())
            .await?
        };
        let events: (i64, i64) = if let Some(run_id) = run_id {
            sqlx::query_as(
                "SELECT
                    CAST(COALESCE(SUM(CASE WHEN event_type = 'tool_invocation_run_reconciled' THEN 1 ELSE 0 END), 0) AS SIGNED),
                    CAST(COALESCE(SUM(CASE WHEN event_type = 'tool_invocation_compaction_deferred' THEN 1 ELSE 0 END), 0) AS SIGNED)
                 FROM agent_events
                 WHERE user_id = ? AND session_id = ? AND run_id = ?",
            )
            .bind(user_id)
            .bind(session_id)
            .bind(run_id)
            .fetch_one(self.pool.get())
            .await?
        } else {
            sqlx::query_as(
                "SELECT
                    CAST(COALESCE(SUM(CASE WHEN event_type = 'tool_invocation_run_reconciled' THEN 1 ELSE 0 END), 0) AS SIGNED),
                    CAST(COALESCE(SUM(CASE WHEN event_type = 'tool_invocation_compaction_deferred' THEN 1 ELSE 0 END), 0) AS SIGNED)
                 FROM agent_events
                 WHERE user_id = ? AND session_id = ?",
            )
            .bind(user_id)
            .bind(session_id)
            .fetch_one(self.pool.get())
            .await?
        };
        let cursor: Option<(u64, String)> = sqlx::query_as(
            "SELECT scan_generation, CAST(compaction_updated_at AS CHAR)
             FROM sweeper_leases
             WHERE sweeper_name = 'runtime_sweepers'",
        )
        .fetch_optional(self.pool.get())
        .await?;
        let counts = [
            hot.0,
            hot.1,
            hot.2,
            hot.3,
            hot.4,
            hot.5,
            hot.6,
            hot.7,
            archive_chunks,
            durable_artifact_references,
            events.0,
            events.1,
        ]
        .map(|count| {
            u64::try_from(count)
                .map_err(|_| ToolInvocationLedgerStoreError::InvalidCompactionCount(count))
        });
        let [
            hot_total,
            prepared,
            dispatched,
            succeeded,
            failed,
            rejected,
            outcome_unknown,
            rejected_without_dispatch,
            archive_chunks,
            durable_artifact_references,
            reconciliation_events,
            compaction_deferred_events,
        ] = counts;
        Ok(ToolInvocationLifecycleDiagnostics {
            run_id: run_id.map(str::to_string),
            hot_total: hot_total?,
            prepared: prepared?,
            dispatched: dispatched?,
            succeeded: succeeded?,
            failed: failed?,
            rejected: rejected?,
            outcome_unknown: outcome_unknown?,
            rejected_without_dispatch: rejected_without_dispatch?,
            archive_chunks: archive_chunks?,
            durable_artifact_references: durable_artifact_references?,
            reconciliation_events: reconciliation_events?,
            compaction_deferred_events: compaction_deferred_events?,
            compaction_cursor_generation: cursor.as_ref().map(|(generation, _)| *generation),
            compaction_cursor_updated_at: cursor.map(|(_, updated_at)| updated_at),
        })
    }

    /// Reconcile a terminal run before archival. A prepared row proves the
    /// provider boundary was never crossed and becomes an explicit rejection;
    /// an expired or malformed dispatch lease cannot prove the provider
    /// outcome and becomes `OutcomeUnknown`. A live dispatch lease remains
    /// authoritative until it completes or expires.
    pub async fn reconcile_terminal_run(
        &self,
        user_id: &str,
        session_id: &str,
        run_id: &str,
    ) -> Result<ToolInvocationRunReconciliationOutcome, ToolInvocationLedgerStoreError> {
        // Tool lifecycle work can be cancelled with its owning run. The
        // physical checkout must remain guarded after the session fence is
        // acquired so an aborted task cannot strand that fence in the shared
        // pool.
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        let session = crate::storage::admit_session_event_write_with_facts(
            &mut tx, session_id, user_id, false,
        )
        .await?;
        let (run_status, tenant_id) =
            lock_terminal_run(&mut tx, user_id, session_id, run_id).await?;
        if session.tenant_id() != tenant_id.as_deref() {
            return Err(sqlx::Error::Protocol(
                "terminal Run tenant differs from its session".into(),
            )
            .into());
        }
        let completion_source = ToolInvocationCompletionSource::run_closure(&run_status)?;
        let result = ToolInvocationResultPayload::new(
            serde_json::json!({
                "status": "rejected",
                "reason": "run_closed_before_dispatch",
                "run_status": &run_status,
            })
            .to_string(),
            BTreeMap::from([
                (
                    "error_kind".to_string(),
                    serde_json::Value::String("run_closed".to_string()),
                ),
                (
                    "run_status".to_string(),
                    serde_json::Value::String(run_status.clone()),
                ),
                ("retryable".to_string(), serde_json::Value::Bool(false)),
            ]),
            None,
        )?;
        let outcome = ToolInvocationTerminalOutcome::Rejected {
            result,
            rejection_code: Some("run_closed".to_string()),
            retryable: false,
        };
        let outcome_json = serde_json::to_string(&outcome).map_err(|source| {
            ToolInvocationLedgerStoreError::Serialization {
                field: "outcome_json",
                source,
            }
        })?;
        let completion_source_json =
            serde_json::to_string(&completion_source).map_err(|source| {
                ToolInvocationLedgerStoreError::Serialization {
                    field: "completion_source_json",
                    source,
                }
            })?;
        let prepared_rejected = sqlx::query(
            "UPDATE tool_invocation_ledger
             SET state = 'rejected', dispatch_certainty = 'not_dispatched',
                 outcome_json = ?, completion_source_json = ?,
                 dispatch_owner = NULL, dispatch_lease_expires_at = NULL
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND state = 'prepared' AND attempt_count = 0",
        )
        .bind(outcome_json)
        .bind(completion_source_json)
        .bind(user_id)
        .bind(session_id)
        .bind(run_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let inconsistent_prepared_unknown = sqlx::query(
            "UPDATE tool_invocation_ledger
             SET state = 'outcome_unknown', dispatch_certainty = 'unknown',
                 dispatch_owner = NULL, dispatch_lease_expires_at = NULL
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND state = 'prepared' AND attempt_count > 0",
        )
        .bind(user_id)
        .bind(session_id)
        .bind(run_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let expired_dispatches_unknown = sqlx::query(
            "UPDATE tool_invocation_ledger
             SET state = 'outcome_unknown', dispatch_certainty = 'unknown',
                 dispatch_owner = NULL, dispatch_lease_expires_at = NULL
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND state = 'dispatched'
               AND (dispatch_owner IS NULL
                    OR dispatch_lease_expires_at IS NULL
                    OR dispatch_lease_expires_at <= CURRENT_TIMESTAMP(6))",
        )
        .bind(user_id)
        .bind(session_id)
        .bind(run_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let active_dispatches_remaining: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tool_invocation_ledger
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND state = 'dispatched'",
        )
        .bind(user_id)
        .bind(session_id)
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;
        let active_dispatches_remaining =
            u64::try_from(active_dispatches_remaining).map_err(|_| {
                ToolInvocationLedgerStoreError::InvalidCompactionCount(active_dispatches_remaining)
            })?;

        if prepared_rejected > 0
            || inconsistent_prepared_unknown > 0
            || expired_dispatches_unknown > 0
        {
            let event_id = Uuid::new_v4().to_string();
            let content = format!(
                "terminal run invocation reconciliation: prepared_rejected={prepared_rejected}, inconsistent_prepared_unknown={inconsistent_prepared_unknown}, expired_dispatches_unknown={expired_dispatches_unknown}, active_dispatches_remaining={active_dispatches_remaining}"
            );
            let metadata = serde_json::json!({
                "run_status": &run_status,
                "prepared_rejected": prepared_rejected,
                "inconsistent_prepared_unknown": inconsistent_prepared_unknown,
                "expired_dispatches_unknown": expired_dispatches_unknown,
                "active_dispatches_remaining": active_dispatches_remaining,
            });
            let payload_hash = crate::observation_capture::canonical_agent_event_payload_hash(
                &serde_json::json!({
                    "event_id": event_id, "session_id": session_id, "user_id": user_id,
                    "run_id": run_id, "event_type": "tool_invocation_run_reconciled",
                    "content": content, "metadata": metadata,
                }),
            );
            let insert = sqlx::query(astra_core::matrixone_statement_with_null_shape(
                "INSERT INTO agent_events
                 (tenant_id, event_id, session_id, user_id, run_id, event_type, content, metadata, payload_hash, ingestion_write_id, created_at)
                 VALUES (?, ?, ?, ?, ?, 'tool_invocation_run_reconciled', ?, ?, ?, ?, NOW(6))",
                [tenant_id.is_some()],
            ))
            .bind(&tenant_id)
            .bind(&event_id)
            .bind(session_id)
            .bind(user_id)
            .bind(run_id)
            .bind(content)
            .bind(metadata.to_string())
            .bind(payload_hash)
            .bind(Uuid::new_v4().to_string())
            .execute(&mut *tx)
            .await?;
            let inserted_events = crate::storage::rows_affected_to_i64(
                insert.rows_affected(),
                "tool invocation reconciliation event",
            )?;
            if inserted_events != 1 {
                return Err(sqlx::Error::Protocol(
                    "tool invocation reconciliation event was not inserted exactly once".into(),
                )
                .into());
            }
            crate::storage::bump_agent_session_event_count(
                &mut *tx,
                session_id,
                user_id,
                inserted_events,
                Some(&event_id),
            )
            .await?;
        }
        if active_dispatches_remaining > 0 {
            let scope = format!("{user_id}\0{session_id}\0{run_id}");
            let event_id = format!("invocation-deferred-{:x}", Sha256::digest(scope.as_bytes()));
            let already_recorded: Option<i8> = sqlx::query_scalar(
                "SELECT 1 FROM agent_events
                 WHERE user_id = ? AND event_id = ?",
            )
            .bind(user_id)
            .bind(&event_id)
            .fetch_optional(&mut *tx)
            .await?;
            if already_recorded.is_none() {
                let content = format!(
                    "terminal run retains {active_dispatches_remaining} actively leased tool invocation(s)"
                );
                let metadata = serde_json::json!({
                    "run_status": &run_status,
                    "active_dispatches_remaining": active_dispatches_remaining,
                    "resolution": "wait_for_completion_or_lease_expiry",
                });
                let payload_hash = crate::observation_capture::canonical_agent_event_payload_hash(
                    &serde_json::json!({
                        "event_id": event_id, "session_id": session_id, "user_id": user_id,
                        "run_id": run_id, "event_type": "tool_invocation_compaction_deferred",
                        "content": content, "metadata": metadata,
                    }),
                );
                sqlx::query(astra_core::matrixone_statement_with_null_shape(
                    "INSERT INTO agent_events
                     (tenant_id, event_id, session_id, user_id, run_id, event_type, content, metadata, payload_hash, ingestion_write_id, created_at)
                     VALUES (?, ?, ?, ?, ?, 'tool_invocation_compaction_deferred', ?, ?, ?, ?, NOW(6))",
                    [tenant_id.is_some()],
                ))
                .bind(&tenant_id)
                .bind(&event_id)
                .bind(session_id)
                .bind(user_id)
                .bind(run_id)
                .bind(content)
                .bind(metadata.to_string())
                .bind(payload_hash)
                .bind(Uuid::new_v4().to_string())
                .execute(&mut *tx)
                .await?;
                crate::storage::bump_agent_session_event_count(
                    &mut *tx,
                    session_id,
                    user_id,
                    1,
                    Some(&event_id),
                )
                .await?;
            }
        }
        tx.commit().await?;
        connection.release();
        Ok(ToolInvocationRunReconciliationOutcome {
            prepared_rejected,
            inconsistent_prepared_unknown,
            expired_dispatches_unknown,
            active_dispatches_remaining,
        })
    }

    /// Move a bounded batch of a terminal run's invocation records from the
    /// hot CAS table into one owner-scoped archive artifact. The artifact,
    /// lookup range, durable reference, and hot-row deletion commit together.
    pub async fn compact_terminal_run_batch(
        &self,
        user_id: &str,
        session_id: &str,
        run_id: &str,
    ) -> Result<ToolInvocationCompactionOutcome, ToolInvocationLedgerStoreError> {
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        let _run_status = lock_terminal_run(&mut tx, user_id, session_id, run_id).await?;
        let non_terminal_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tool_invocation_ledger
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND state IN ('prepared', 'dispatched')",
        )
        .bind(user_id)
        .bind(session_id)
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;
        let non_terminal_count = u64::try_from(non_terminal_count).map_err(|_| {
            ToolInvocationLedgerStoreError::InvalidCompactionCount(non_terminal_count)
        })?;
        if non_terminal_count > 0 {
            return Err(ToolInvocationLedgerStoreError::RunNotQuiescent {
                run_id: run_id.to_string(),
                non_terminal_count,
            });
        }

        // An `outcome_unknown` row is a live safety fact: the provider boundary
        // may have been crossed, but no terminal outcome is authoritative yet.
        // Keep it in the hot ledger so Session admission can continue to see
        // the unresolved effect after compaction. Archiving it would make a
        // later recovery capture look quiescent even though replay still needs
        // human/provider reconciliation.
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT turn_chain_id, invocation_id, identity_key, {TOOL_INVOCATION_RECORD_COLUMNS},
                    CAST(UNIX_TIMESTAMP(dispatch_lease_expires_at) * 1000 AS UNSIGNED)
                        AS dispatch_lease_expires_at_epoch_ms
                 FROM tool_invocation_ledger
                 WHERE user_id = ? AND session_id = ? AND run_id = ?
                   AND state <> 'outcome_unknown'
                 ORDER BY identity_key LIMIT ? FOR UPDATE",
        )))
        .bind(user_id)
        .bind(session_id)
        .bind(run_id)
        .bind(TOOL_INVOCATION_COMPACTION_BATCH_RECORDS)
        .fetch_all(&mut *tx)
        .await?;
        if rows.is_empty() {
            let remaining_records: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM tool_invocation_ledger
                 WHERE user_id = ? AND session_id = ? AND run_id = ?",
            )
            .bind(user_id)
            .bind(session_id)
            .bind(run_id)
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            connection.release();
            return Ok(ToolInvocationCompactionOutcome {
                archived_records: 0,
                remaining_records: u64::try_from(remaining_records).map_err(|_| {
                    ToolInvocationLedgerStoreError::InvalidCompactionCount(remaining_records)
                })?,
                artifact_id: None,
            });
        }

        let mut records = Vec::with_capacity(rows.len());
        let mut identity_keys = Vec::with_capacity(rows.len());
        for row in &rows {
            let identity = ToolInvocationIdentity::new(
                user_id,
                session_id,
                run_id,
                row.try_get::<String, _>("turn_chain_id")?,
                row.try_get::<String, _>("invocation_id")?,
            )?;
            let stored_identity_key: String = row.try_get("identity_key")?;
            let expected_identity_key = identity.storage_key();
            if stored_identity_key != expected_identity_key {
                return Err(ToolInvocationLedgerStoreError::IdentityKeyMismatch {
                    identity: Box::new(identity),
                    expected: expected_identity_key,
                    actual: stored_identity_key,
                });
            }
            records.push(decode_record(row, &identity)?);
            identity_keys.push(expected_identity_key);
        }
        let chunk = ToolInvocationArchiveChunk {
            version: TOOL_INVOCATION_ARCHIVE_VERSION.to_string(),
            user_id: user_id.to_string(),
            session_id: session_id.to_string(),
            run_id: run_id.to_string(),
            records,
        };
        let content_json = serde_json::to_string(&chunk).map_err(|source| {
            ToolInvocationLedgerStoreError::Serialization {
                field: "archive_chunk",
                source,
            }
        })?;
        if content_json.len() > TOOL_INVOCATION_ARCHIVE_CHUNK_MAX_BYTES {
            return Err(ToolInvocationLedgerStoreError::ArchiveChunkTooLarge {
                actual_bytes: content_json.len(),
                max_bytes: TOOL_INVOCATION_ARCHIVE_CHUNK_MAX_BYTES,
            });
        }
        let first_identity_key = identity_keys.first().cloned().expect("non-empty archive");
        let last_identity_key = identity_keys.last().cloned().expect("non-empty archive");
        let artifact_id = Uuid::now_v7().to_string();
        let content_hash = format!("sha256:{:x}", Sha256::digest(content_json.as_bytes()));
        let retention_until = (chrono::Utc::now()
            + chrono::Duration::days(TOOL_INVOCATION_ARCHIVE_RETENTION_DAYS))
        .naive_utc();
        let metadata = serde_json::json!({
            "contractVersion": TOOL_INVOCATION_ARCHIVE_VERSION,
            "recordCount": chunk.records.len(),
            "encodedBytes": content_json.len(),
            "contentHash": content_hash,
        });
        // MatrixOne 将无符号列的加法提升为 DECIMAL，显式保持分片序号的 i64 读取契约。
        let chunk_index: i64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(MAX(chunk_index), 0) + 1 AS SIGNED)
             FROM tool_invocation_archive_chunks
             WHERE user_id = ? AND session_id = ? AND run_id = ?",
        )
        .bind(user_id)
        .bind(session_id)
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;
        if chunk_index <= 0 {
            return Err(ToolInvocationLedgerStoreError::InvalidCompactionCount(
                chunk_index,
            ));
        }
        sqlx::query(
            "INSERT INTO session_artifacts
             (artifact_id, session_id, user_id, artifact_kind, source, content_json,
              metadata, retention_until, created_at)
             VALUES (?, ?, ?, 'tool_invocation_archive_v1', 'invocation_ledger_compactor',
                     ?, ?, ?, CURRENT_TIMESTAMP(6))",
        )
        .bind(&artifact_id)
        .bind(session_id)
        .bind(user_id)
        .bind(&content_json)
        .bind(metadata.to_string())
        .bind(retention_until)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO session_artifact_references
             (user_id, session_id, artifact_id, reference_kind, reference_id, created_at)
             VALUES (?, ?, ?, 'invocation_ledger', ?, CURRENT_TIMESTAMP(6))",
        )
        .bind(user_id)
        .bind(session_id)
        .bind(&artifact_id)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;
        // The hot invocation identity ceases to own large-result evidence in
        // the same transaction that removes its ledger row. Transfer that
        // reachability to the run archive without rewriting the artifact's
        // retention policy; otherwise per-invocation references grow forever
        // in long-lived sessions.
        // Bound both the SQL parameter count and memory even when one result
        // owns many artifacts. Delete only the observed, locked edges: shared
        // artifacts and references belonging to other invocations remain live.
        let mut after = (String::new(), String::new());
        loop {
            let mut query = QueryBuilder::<MySql>::new(
                "SELECT artifact_id, reference_id FROM session_artifact_references WHERE user_id = ",
            );
            query
                .push_bind(user_id)
                .push(" AND session_id = ")
                .push_bind(session_id)
                .push(" AND reference_kind = 'invocation_ledger' AND reference_id IN (");
            let mut keys = query.separated(", ");
            for key in &identity_keys {
                keys.push_bind(key);
            }
            keys.push_unseparated(")");
            query
                .push(" AND (artifact_id, reference_id) > (")
                .push_bind(&after.0)
                .push(", ")
                .push_bind(&after.1)
                .push(") ORDER BY artifact_id, reference_id LIMIT 128 FOR UPDATE");
            let edges = query.build().fetch_all(&mut *tx).await?;
            if edges.is_empty() {
                break;
            }
            let pairs = edges
                .iter()
                .map(|row| {
                    Ok((
                        row.try_get::<String, _>("artifact_id")?,
                        row.try_get::<String, _>("reference_id")?,
                    ))
                })
                .collect::<Result<Vec<_>, sqlx::Error>>()?;
            after = pairs.last().expect("non-empty edge page").clone();
            let artifacts = pairs
                .iter()
                .map(|(artifact, _)| artifact)
                .collect::<std::collections::BTreeSet<_>>();
            let mut insert = QueryBuilder::<MySql>::new(
                "INSERT IGNORE INTO session_artifact_references (user_id, session_id, artifact_id, reference_kind, reference_id, created_at) ",
            );
            insert.push_values(artifacts, |mut row, artifact| {
                row.push_bind(user_id)
                    .push_bind(session_id)
                    .push_bind(artifact)
                    .push_bind("invocation_ledger")
                    .push_bind(run_id)
                    .push("CURRENT_TIMESTAMP(6)");
            });
            insert.build().execute(&mut *tx).await?;
            let mut delete = QueryBuilder::<MySql>::new(
                "DELETE FROM session_artifact_references WHERE user_id = ",
            );
            delete.push_bind(user_id).push(" AND session_id = ").push_bind(session_id)
                .push(" AND reference_kind = 'invocation_ledger' AND (artifact_id, reference_id) IN (");
            let mut tuples = delete.separated(", ");
            for (artifact, reference) in &pairs {
                tuples
                    .push("(")
                    .push_bind_unseparated(artifact)
                    .push_unseparated(", ")
                    .push_bind_unseparated(reference)
                    .push_unseparated(")");
            }
            tuples.push_unseparated(")");
            delete.build().execute(&mut *tx).await?;
            if pairs.len() < 128 {
                break;
            }
        }
        sqlx::query(
            "INSERT INTO tool_invocation_archive_chunks
             (user_id, session_id, run_id, chunk_index, artifact_id,
              first_identity_key, last_identity_key, record_count, encoded_bytes, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP(6))",
        )
        .bind(user_id)
        .bind(session_id)
        .bind(run_id)
        .bind(chunk_index)
        .bind(&artifact_id)
        .bind(&first_identity_key)
        .bind(&last_identity_key)
        .bind(chunk.records.len() as u64)
        .bind(content_json.len() as u64)
        .execute(&mut *tx)
        .await?;
        let mut delete =
            QueryBuilder::<MySql>::new("DELETE FROM tool_invocation_ledger WHERE user_id = ");
        delete
            .push_bind(user_id)
            .push(" AND session_id = ")
            .push_bind(session_id)
            .push(" AND run_id = ")
            .push_bind(run_id)
            .push(" AND (turn_chain_id, invocation_id, identity_key) IN (");
        let mut tuples = delete.separated(", ");
        for record in &chunk.records {
            tuples
                .push("(")
                .push_bind_unseparated(&record.identity.turn_chain_id)
                .push_unseparated(", ")
                .push_bind_unseparated(&record.identity.invocation_id)
                .push_unseparated(", ")
                .push_bind_unseparated(record.identity.storage_key())
                .push_unseparated(")");
        }
        tuples.push_unseparated(")");
        let deleted = delete.build().execute(&mut *tx).await?.rows_affected();
        if deleted != chunk.records.len() as u64 {
            return Err(ToolInvocationLedgerStoreError::CompactionDeleteMismatch {
                expected: chunk.records.len(),
                actual: deleted,
            });
        }
        let remaining_records: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tool_invocation_ledger
             WHERE user_id = ? AND session_id = ? AND run_id = ?",
        )
        .bind(user_id)
        .bind(session_id)
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        connection.release();
        Ok(ToolInvocationCompactionOutcome {
            archived_records: chunk.records.len(),
            remaining_records: u64::try_from(remaining_records).map_err(|_| {
                ToolInvocationLedgerStoreError::InvalidCompactionCount(remaining_records)
            })?,
            artifact_id: Some(artifact_id),
        })
    }

    async fn load_archived_record(
        &self,
        identity: &ToolInvocationIdentity,
    ) -> Result<Option<ToolInvocationRecord>, ToolInvocationLedgerStoreError> {
        let identity_key = identity.storage_key();
        let mut found = None;
        let mut had_candidate = false;
        let mut after_chunk: Option<u64> = None;
        loop {
            let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
            // Keep candidate bodies bounded on both sides of the connection.
            // A single ordinary chunk still needs just one archive query.
            let rows = sqlx::query(
            "SELECT chunks.chunk_index, chunks.artifact_id, artifacts.status, artifacts.content_json
             FROM tool_invocation_archive_chunks chunks
             LEFT JOIN session_artifacts artifacts
               ON artifacts.user_id = chunks.user_id
              AND artifacts.session_id = chunks.session_id
              AND artifacts.artifact_id = chunks.artifact_id
             WHERE chunks.user_id = ? AND chunks.session_id = ? AND chunks.run_id = ?
               AND chunks.first_identity_key <= ? AND chunks.last_identity_key >= ?
               AND (? IS NULL OR chunks.chunk_index > ?)
             ORDER BY chunks.chunk_index LIMIT 2",
        )
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity_key)
        .bind(&identity_key)
        .bind(after_chunk)
        .bind(after_chunk)
        .fetch_all(connection.connection_mut()).await?;
            connection.release();
            let count = rows.len();
            if rows.is_empty() {
                break;
            }
            had_candidate = true;
            for row in rows {
                after_chunk = Some(row.try_get("chunk_index")?);
                let artifact_id: String = row.try_get("artifact_id")?;
                let status: Option<String> = row.try_get("status")?;
                let content_json: Option<String> = row.try_get("content_json")?;
                if status.as_deref() != Some("active") || content_json.is_none() {
                    return Err(ToolInvocationLedgerStoreError::ArchiveUnavailable {
                        artifact_id,
                        status,
                    });
                }
                let chunk: ToolInvocationArchiveChunk =
                    serde_json::from_str(&content_json.expect("checked archive content")).map_err(
                        |source| ToolInvocationLedgerStoreError::InvalidArchive {
                            artifact_id: artifact_id.clone(),
                            source,
                        },
                    )?;
                if chunk.version != TOOL_INVOCATION_ARCHIVE_VERSION
                    || chunk.user_id != identity.user_id
                    || chunk.session_id != identity.session_id
                    || chunk.run_id != identity.run_id
                {
                    return Err(ToolInvocationLedgerStoreError::ArchiveScopeMismatch {
                        artifact_id,
                    });
                }
                // Ranges are candidate indexes, not unique identities. A formerly
                // unknown invocation can settle inside an earlier chunk's range.
                for record in chunk.records {
                    if record.identity == *identity {
                        if found.is_some() {
                            return Err(ToolInvocationLedgerStoreError::DuplicateArchiveIdentity {
                                identity: identity.clone(),
                            });
                        }
                        found = Some(record);
                    }
                }
            }
            if count < 2 {
                break;
            }
        }
        if !had_candidate {
            let status: Option<String> = sqlx::query_scalar(
                "SELECT status FROM agent_runs
                 WHERE user_id = ? AND session_id = ? AND run_id = ?",
            )
            .bind(&identity.user_id)
            .bind(&identity.session_id)
            .bind(&identity.run_id)
            .fetch_optional(self.pool.get())
            .await?;
            if status
                .as_deref()
                .is_some_and(crate::runs::durable_run_status_is_terminal)
            {
                return Err(
                    ToolInvocationLedgerStoreError::TerminalRunRecordUnavailable {
                        identity: identity.clone(),
                    },
                );
            }
        }
        Ok(found)
    }

    /// Atomically grant one worker the right to cross the provider boundary.
    /// The run closure row is locked and revalidated in the same transaction
    /// as `Prepared -> Dispatched`; a prepared identity is not authority to
    /// start new work after its run closes. MatrixOne's clock owns the lease
    /// deadline, avoiding application-host clock skew in expiry decisions.
    pub async fn claim_dispatch(
        &self,
        identity: &ToolInvocationIdentity,
        owner_id: &str,
        lease_duration_ms: u64,
        admission: ToolInvocationDispatchAdmission,
    ) -> Result<ToolInvocationRecord, ToolInvocationLedgerStoreError> {
        validate_lease_input(owner_id, lease_duration_ms)?;
        let lease_duration_us = lease_duration_us(lease_duration_ms)?;
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        // Check Work's provider generation before granting Run action
        // authority. Provider switching must first clear the active Session
        // slot and unresolved invocation ledger, so a live dispatch cannot be
        // overtaken by the selection change.
        validate_execution_binding_generation_in_tx(
            &mut tx,
            identity,
            admission.expected_execution_binding_generation,
        )
        .await?;
        let action_id = tool_invocation_action_id(identity);
        let admission_outcome = crate::runs::admit_run_action_in_existing_transaction(
            &mut tx,
            crate::runs::AtomicRunActionAdmissionRequest {
                expected_permission_revision: admission.expected_permission_revision,
                user_id: &identity.user_id,
                run_id: &identity.run_id,
                expected_session_id: &identity.session_id,
                action_id: &action_id,
                expected_control_epoch: admission.expected_control_epoch,
                expected_owner_generation: admission.expected_owner_generation,
            },
            &admission.expected_owner_pod_id,
        )
        .await;
        let admission_outcome = match admission_outcome {
            Ok(outcome) => outcome,
            Err(reason) => {
                if rollback(tx, "tool dispatch action admission failed")
                    .await
                    .is_ok()
                {
                    connection.release();
                }
                return Err(ToolInvocationLedgerStoreError::ActionAdmissionFailed {
                    identity: Box::new(identity.clone()),
                    reason,
                });
            }
        };
        match admission_outcome {
            crate::runs::TransactionalRunActionAdmission::Granted { .. } => {}
            crate::runs::TransactionalRunActionAdmission::AlreadyStarted { event_index } => {
                if rollback(tx, "tool dispatch action was already started")
                    .await
                    .is_ok()
                {
                    connection.release();
                }
                return Err(ToolInvocationLedgerStoreError::ActionAlreadyStarted {
                    identity: Box::new(identity.clone()),
                    event_index,
                });
            }
            control @ (crate::runs::TransactionalRunActionAdmission::Superseded { .. }
            | crate::runs::TransactionalRunActionAdmission::PermissionModeChanged {
                ..
            }) => {
                let (index, permission_changed) = match control {
                    crate::runs::TransactionalRunActionAdmission::Superseded {
                        user_intent_event_index,
                    } => (user_intent_event_index, false),
                    crate::runs::TransactionalRunActionAdmission::PermissionModeChanged {
                        permission_event_index,
                    } => (permission_event_index, true),
                    _ => unreachable!(),
                };
                let rejection = || {
                    if permission_changed {
                        ToolInvocationLedgerStoreError::ActionPermissionModeChanged {
                            identity: Box::new(identity.clone()),
                            permission_event_index: index,
                        }
                    } else {
                        ToolInvocationLedgerStoreError::ActionSuperseded {
                            identity: Box::new(identity.clone()),
                            user_intent_event_index: index,
                        }
                    }
                };
                let (outcome, completion_source) = if permission_changed {
                    ToolInvocationTerminalOutcome::permission_mode_changed(index)?
                } else {
                    let result = ToolInvocationResultPayload::new(
                        serde_json::json!({
                            "status": "rejected", "reason": "superseded_by_guidance",
                            "user_intent_event_index": index,
                        })
                        .to_string(),
                        BTreeMap::from([
                            (
                                "error_kind".to_string(),
                                serde_json::Value::String("superseded_by_guidance".to_string()),
                            ),
                            ("retryable".to_string(), serde_json::Value::Bool(false)),
                            (
                                "user_intent_event_index".to_string(),
                                serde_json::Value::Number(index.into()),
                            ),
                        ]),
                        None,
                    )?;
                    (
                        ToolInvocationTerminalOutcome::Rejected {
                            result,
                            rejection_code: Some("superseded_by_guidance".to_string()),
                            retryable: false,
                        },
                        ToolInvocationCompletionSource::superseded_by_guidance(index)?,
                    )
                };
                let outcome_json = serde_json::to_string(&outcome).map_err(|source| {
                    ToolInvocationLedgerStoreError::Serialization {
                        field: "outcome_json",
                        source,
                    }
                })?;
                let completion_source_json =
                    serde_json::to_string(&completion_source).map_err(|source| {
                        ToolInvocationLedgerStoreError::Serialization {
                            field: "completion_source_json",
                            source,
                        }
                    })?;
                let closed = sqlx::query(
                    "UPDATE tool_invocation_ledger
                     SET state = 'rejected', dispatch_certainty = 'not_dispatched',
                         outcome_json = ?, completion_source_json = ?,
                         dispatch_owner = NULL, dispatch_lease_expires_at = NULL
                     WHERE user_id = ? AND session_id = ? AND run_id = ?
                       AND turn_chain_id = ? AND invocation_id = ?
                       AND state = 'prepared' AND attempt_count = 0",
                )
                .bind(outcome_json)
                .bind(completion_source_json)
                .bind(&identity.user_id)
                .bind(&identity.session_id)
                .bind(&identity.run_id)
                .bind(&identity.turn_chain_id)
                .bind(&identity.invocation_id)
                .execute(&mut *tx)
                .await
                .map_err(
                    |source| ToolInvocationLedgerStoreError::ActionAdmissionFailed {
                        identity: Box::new(identity.clone()),
                        reason: format!("persist superseded not-dispatched closure: {source}"),
                    },
                )?
                .rows_affected();
                if closed != 1 {
                    let actual = load_record_in_tx(&mut tx, identity).await?.ok_or_else(|| {
                        ToolInvocationLedgerStoreError::NotFound {
                            identity: identity.clone(),
                        }
                    })?;
                    if rollback(tx, "superseded tool dispatch closure mismatch")
                        .await
                        .is_ok()
                    {
                        connection.release();
                    }
                    if is_exact_nondispatch_rejection(&actual, &outcome, &completion_source) {
                        return Err(rejection());
                    }
                    return Err(ToolInvocationLedgerStoreError::ActionAdmissionFailed {
                        identity: Box::new(identity.clone()),
                        reason: format!(
                            "superseded closure conflicts with durable invocation state {:?}",
                            actual.state
                        ),
                    });
                }
                if let Err(source) = tx.commit().await {
                    drop(connection);
                    if matches!(
                        self.get(identity).await,
                        Ok(Some(record))
                            if is_exact_nondispatch_rejection(
                                &record,
                                &outcome,
                                &completion_source,
                            )
                    ) {
                        return Err(rejection());
                    }
                    return Err(ToolInvocationLedgerStoreError::ActionAdmissionFailed {
                        identity: Box::new(identity.clone()),
                        reason: format!("commit superseded not-dispatched closure: {source}"),
                    });
                }
                connection.release();
                return Err(rejection());
            }
            crate::runs::TransactionalRunActionAdmission::Inactive { status } => {
                if rollback(tx, "tool dispatch run inactive").await.is_ok() {
                    connection.release();
                }
                return Err(ToolInvocationLedgerStoreError::RunNotExecutable {
                    run_id: identity.run_id.clone(),
                    status,
                });
            }
            crate::runs::TransactionalRunActionAdmission::OwnerGenerationMismatch {
                actual_owner_generation,
            } => {
                if rollback(tx, "tool dispatch owner generation changed")
                    .await
                    .is_ok()
                {
                    connection.release();
                }
                return Err(ToolInvocationLedgerStoreError::RunOwnerGenerationMismatch {
                    run_id: identity.run_id.clone(),
                    expected_owner_generation: admission.expected_owner_generation,
                    actual_owner_generation,
                });
            }
            crate::runs::TransactionalRunActionAdmission::OwnerMismatch {
                actual_owner_pod_id,
            } => {
                if rollback(tx, "tool dispatch owner pod changed")
                    .await
                    .is_ok()
                {
                    connection.release();
                }
                return Err(ToolInvocationLedgerStoreError::RunOwnerMismatch {
                    run_id: identity.run_id.clone(),
                    expected_owner_pod_id: admission.expected_owner_pod_id.clone(),
                    actual_owner_pod_id,
                });
            }
            crate::runs::TransactionalRunActionAdmission::Missing => {
                if rollback(tx, "tool dispatch run missing").await.is_ok() {
                    connection.release();
                }
                return Err(ToolInvocationLedgerStoreError::RunNotFound {
                    user_id: identity.user_id.clone(),
                    run_id: identity.run_id.clone(),
                });
            }
        }
        let updated = sqlx::query(
            "UPDATE tool_invocation_ledger
             SET state = 'dispatched', dispatch_certainty = 'dispatched',
                 attempt_count = attempt_count + 1, dispatch_owner = ?,
                 dispatch_lease_expires_at = TIMESTAMPADD(MICROSECOND, ?, CURRENT_TIMESTAMP(6))
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND turn_chain_id = ? AND invocation_id = ? AND state = 'prepared'",
        )
        .bind(owner_id)
        .bind(lease_duration_us)
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.invocation_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        let record = load_record_in_tx(&mut tx, identity).await?;
        if updated != 1 {
            if rollback(tx, "claim-dispatch mismatch").await.is_ok() {
                connection.release();
            }
            return match record {
                Some(actual) => Err(ToolInvocationLedgerStoreError::StateMismatch {
                    identity: identity.clone(),
                    expected: ToolInvocationState::Prepared,
                    actual: actual.state,
                }),
                None => Err(ToolInvocationLedgerStoreError::NotFound {
                    identity: identity.clone(),
                }),
            };
        }
        let record = record.ok_or_else(|| ToolInvocationLedgerStoreError::NotFound {
            identity: identity.clone(),
        })?;
        if let Err(source) = tx.commit().await {
            drop(connection);
            // COMMIT acknowledgement loss is not evidence that the claim
            // rolled back. The provider boundary has not been crossed yet,
            // so this same owner may proceed only when an authoritative
            // reread proves that this exact Prepared -> Dispatched claim was
            // committed. A different owner/state/attempt remains fail-closed.
            return self
                .recover_dispatch_claim_after_commit_error(
                    identity,
                    owner_id,
                    lease_duration_us,
                    &admission,
                    source,
                )
                .await;
        }
        connection.release();
        Ok(record)
    }

    async fn recover_dispatch_claim_after_commit_error(
        &self,
        identity: &ToolInvocationIdentity,
        owner_id: &str,
        lease_duration_us: i64,
        admission: &ToolInvocationDispatchAdmission,
        original_commit_error: sqlx::Error,
    ) -> Result<ToolInvocationRecord, ToolInvocationLedgerStoreError> {
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        validate_execution_binding_generation_in_tx(
            &mut tx,
            identity,
            admission.expected_execution_binding_generation,
        )
        .await?;
        let action_id = tool_invocation_action_id(identity);
        let action = crate::runs::admit_run_action_in_existing_transaction(
            &mut tx,
            crate::runs::AtomicRunActionAdmissionRequest {
                expected_permission_revision: admission.expected_permission_revision,
                user_id: &identity.user_id,
                run_id: &identity.run_id,
                expected_session_id: &identity.session_id,
                action_id: &action_id,
                expected_control_epoch: admission.expected_control_epoch,
                expected_owner_generation: admission.expected_owner_generation,
            },
            &admission.expected_owner_pod_id,
        )
        .await
        .map_err(
            |reason| ToolInvocationLedgerStoreError::ActionAdmissionFailed {
                identity: Box::new(identity.clone()),
                reason: format!("recover dispatch commit acknowledgement: {reason}"),
            },
        )?;

        let updated = match action {
            crate::runs::TransactionalRunActionAdmission::Granted { .. } => sqlx::query(
                "UPDATE tool_invocation_ledger
                 SET state = 'dispatched', dispatch_certainty = 'dispatched',
                     attempt_count = attempt_count + 1, dispatch_owner = ?,
                     dispatch_lease_expires_at =
                         TIMESTAMPADD(MICROSECOND, ?, CURRENT_TIMESTAMP(6))
                 WHERE user_id = ? AND session_id = ? AND run_id = ?
                   AND turn_chain_id = ? AND invocation_id = ? AND state = 'prepared'",
            )
            .bind(owner_id)
            .bind(lease_duration_us)
            .bind(&identity.user_id)
            .bind(&identity.session_id)
            .bind(&identity.run_id)
            .bind(&identity.turn_chain_id)
            .bind(&identity.invocation_id)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
            crate::runs::TransactionalRunActionAdmission::AlreadyStarted { .. } => sqlx::query(
                "UPDATE tool_invocation_ledger
                 SET dispatch_lease_expires_at =
                         TIMESTAMPADD(MICROSECOND, ?, CURRENT_TIMESTAMP(6))
                 WHERE user_id = ? AND session_id = ? AND run_id = ?
                   AND turn_chain_id = ? AND invocation_id = ?
                   AND state = 'dispatched'
                   AND dispatch_certainty = 'dispatched'
                   AND attempt_count = 1
                   AND dispatch_owner = ?
                   AND dispatch_lease_expires_at >= CURRENT_TIMESTAMP(6)",
            )
            .bind(lease_duration_us)
            .bind(&identity.user_id)
            .bind(&identity.session_id)
            .bind(&identity.run_id)
            .bind(&identity.turn_chain_id)
            .bind(&identity.invocation_id)
            .bind(owner_id)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
            other => {
                if rollback(
                    tx,
                    "dispatch commit acknowledgement lost execution authority",
                )
                .await
                .is_ok()
                {
                    connection.release();
                }
                return Err(ToolInvocationLedgerStoreError::ActionAdmissionFailed {
                    identity: Box::new(identity.clone()),
                    reason: format!(
                        "dispatch commit acknowledgement was lost and current run authority is {other:?}: {original_commit_error}"
                    ),
                });
            }
        };
        let recovered = load_record_in_tx(&mut tx, identity).await?;
        let Some(recovered) = recovered.filter(|record| {
            updated == 1
                && dispatch_claim_shape_matches_after_db_lease_renewal(record, identity, owner_id)
        }) else {
            if rollback(tx, "dispatch commit acknowledgement recovery mismatch")
                .await
                .is_ok()
            {
                connection.release();
            }
            return Err(ToolInvocationLedgerStoreError::ActionAdmissionFailed {
                identity: Box::new(identity.clone()),
                reason: format!(
                    "dispatch commit acknowledgement was lost and exact live claim could not be recovered: {original_commit_error}"
                ),
            });
        };
        if let Err(recovery_error) = tx.commit().await {
            drop(connection);
            return Err(ToolInvocationLedgerStoreError::ActionAdmissionFailed {
                identity: Box::new(identity.clone()),
                reason: format!(
                    "dispatch commit acknowledgement recovery commit failed after {original_commit_error}: {recovery_error}"
                ),
            });
        }
        connection.release();
        Ok(recovered)
    }

    pub async fn renew_dispatch(
        &self,
        identity: &ToolInvocationIdentity,
        owner_id: &str,
        lease_duration_ms: u64,
    ) -> Result<(), ToolInvocationLedgerStoreError> {
        validate_lease_input(owner_id, lease_duration_ms)?;
        let lease_duration_us = lease_duration_us(lease_duration_ms)?;
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        let updated = sqlx::query(
            "UPDATE tool_invocation_ledger
             SET dispatch_lease_expires_at =
                     TIMESTAMPADD(MICROSECOND, ?, CURRENT_TIMESTAMP(6))
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND turn_chain_id = ? AND invocation_id = ?
               AND state = 'dispatched' AND dispatch_owner = ?
               AND dispatch_certainty = 'dispatched' AND attempt_count BETWEEN 1 AND 4294967295
               AND dispatch_lease_expires_at IS NOT NULL
               AND TIMESTAMPADD(MICROSECOND, ?, CURRENT_TIMESTAMP(6)) IS NOT NULL",
        )
        .bind(lease_duration_us)
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.invocation_id)
        .bind(owner_id)
        .bind(lease_duration_us)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if updated != 1 {
            let record = load_record_in_tx(&mut tx, identity).await?.ok_or_else(|| {
                ToolInvocationLedgerStoreError::NotFound {
                    identity: identity.clone(),
                }
            })?;
            ensure_dispatched_owner(identity, &record, owner_id)?;
            if record.attempt_count == 0 {
                return Err(ToolInvocationLedgerStoreError::InvalidAttemptCount(0));
            }
            return Err(ToolInvocationLedgerStoreError::DispatchLeaseRenewalFailed {
                identity: identity.clone(),
            });
        }
        tx.commit().await?;
        connection.release();
        Ok(())
    }

    /// Return the authoritative row after atomically converting an expired
    /// dispatch to `OutcomeUnknown`. A live lease or concurrent completion is
    /// returned unchanged and never overwritten.
    pub async fn reconcile_expired_dispatch(
        &self,
        identity: &ToolInvocationIdentity,
    ) -> Result<ToolInvocationRecord, ToolInvocationLedgerStoreError> {
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        sqlx::query(
            "UPDATE tool_invocation_ledger
             SET state = 'outcome_unknown', dispatch_certainty = 'unknown'
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND turn_chain_id = ? AND invocation_id = ?
               AND state = 'dispatched'
               AND dispatch_lease_expires_at <= CURRENT_TIMESTAMP(6)",
        )
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.invocation_id)
        .execute(&mut *tx)
        .await?;
        let record = load_record_in_tx(&mut tx, identity).await?.ok_or_else(|| {
            ToolInvocationLedgerStoreError::NotFound {
                identity: identity.clone(),
            }
        })?;
        tx.commit().await?;
        connection.release();
        Ok(record)
    }

    pub async fn mark_outcome_unknown(
        &self,
        identity: &ToolInvocationIdentity,
        owner_id: &str,
    ) -> Result<ToolInvocationRecord, ToolInvocationLedgerStoreError> {
        ToolInvocationDispatchLease::new(owner_id, 1)?;
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        let updated = sqlx::query(
            "UPDATE tool_invocation_ledger
             SET state = 'outcome_unknown', dispatch_certainty = 'unknown'
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND turn_chain_id = ? AND invocation_id = ?
               AND state = 'dispatched' AND dispatch_owner = ?",
        )
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.invocation_id)
        .bind(owner_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let record = load_record_in_tx(&mut tx, identity).await?.ok_or_else(|| {
            ToolInvocationLedgerStoreError::NotFound {
                identity: identity.clone(),
            }
        })?;
        if updated != 1 {
            if rollback(tx, "mark-outcome-unknown mismatch").await.is_ok() {
                connection.release();
            }
            ensure_dispatched_owner(identity, &record, owner_id)?;
            return Err(ToolInvocationLedgerStoreError::StateMismatch {
                identity: identity.clone(),
                expected: ToolInvocationState::Dispatched,
                actual: record.state,
            });
        }
        tx.commit().await?;
        connection.release();
        Ok(record)
    }

    /// Atomically persist an acknowledged terminal outcome with its state.
    /// A replay can observe either the pre-terminal state or the complete
    /// typed outcome, never a terminal marker without replay material.
    pub async fn compare_and_complete(
        &self,
        identity: &ToolInvocationIdentity,
        expected: ToolInvocationState,
        owner_id: Option<&str>,
        outcome: &ToolInvocationTerminalOutcome,
    ) -> Result<ToolInvocationRecord, ToolInvocationLedgerStoreError> {
        outcome.validate()?;
        let next = outcome.state();
        if !expected.can_transition_to(next) {
            return Err(ToolInvocationLedgerStoreError::IllegalTransition {
                from: expected,
                to: next,
            });
        }
        let outcome_json = serde_json::to_string(outcome).map_err(|source| {
            ToolInvocationLedgerStoreError::Serialization {
                field: "outcome_json",
                source,
            }
        })?;
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        let (owner_predicate, owner_id) = completion_owner(expected, owner_id, identity)?;
        // Lock by the full identity before evaluating mutable CAS predicates.
        // MatrixOne can miss the row lock when a stale composite-PK scan filters
        // out the current state/owner (matrixorigin/matrixone#31685). Keep these
        // predicates on the UPDATE, not the locking read. An absent read is not
        // authoritative either: the UPDATE may observe a newly committed row.
        sqlx::query(
            "SELECT state, dispatch_owner FROM tool_invocation_ledger
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND turn_chain_id = ? AND invocation_id = ? FOR UPDATE",
        )
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.invocation_id)
        .fetch_optional(&mut *tx)
        .await?;
        let query = format!(
            "UPDATE tool_invocation_ledger
             SET state = ?, dispatch_certainty = 'dispatched', outcome_json = ?,
                 completion_source_json = NULL
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND turn_chain_id = ? AND invocation_id = ? AND state = ?{owner_predicate}"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(state_label(next))
            .bind(outcome_json)
            .bind(&identity.user_id)
            .bind(&identity.session_id)
            .bind(&identity.run_id)
            .bind(&identity.turn_chain_id)
            .bind(&identity.invocation_id)
            .bind(state_label(expected));
        if let Some(owner_id) = owner_id {
            query = query.bind(owner_id);
        }
        let updated = query.execute(&mut *tx).await?.rows_affected();

        let record = load_record_in_tx(&mut tx, identity).await?;
        if updated != 1 {
            let mismatch = match record.as_ref() {
                Some(actual)
                    if expected == ToolInvocationState::Dispatched
                        && actual.state == ToolInvocationState::Dispatched
                        && owner_id.is_some_and(|owner_id| {
                            actual
                                .dispatch_lease
                                .as_ref()
                                .is_none_or(|lease| lease.owner_id != owner_id)
                        }) =>
                {
                    ToolInvocationLedgerStoreError::DispatchOwnerMismatch {
                        identity: identity.clone(),
                    }
                }
                Some(actual) => ToolInvocationLedgerStoreError::StateMismatch {
                    identity: identity.clone(),
                    expected,
                    actual: actual.state,
                },
                None => ToolInvocationLedgerStoreError::NotFound {
                    identity: identity.clone(),
                },
            };
            if rollback(tx, "compare-and-complete mismatch").await.is_ok() {
                connection.release();
            }
            return Err(mismatch);
        }
        let record = record.ok_or_else(|| ToolInvocationLedgerStoreError::NotFound {
            identity: identity.clone(),
        })?;
        tx.commit().await?;
        connection.release();
        Ok(record)
    }

    /// Complete a prepared invocation from a semantic read observation. This
    /// CAS deliberately leaves dispatch certainty as `not_dispatched` and the
    /// provider attempt count at zero.
    pub async fn complete_from_semantic_read_cache(
        &self,
        identity: &ToolInvocationIdentity,
        result: &ToolInvocationResultPayload,
        completion_source: &ToolInvocationCompletionSource,
    ) -> Result<ToolInvocationRecord, ToolInvocationLedgerStoreError> {
        result.validate()?;
        completion_source.validate()?;
        let outcome = ToolInvocationTerminalOutcome::Succeeded {
            result: result.clone(),
        };
        let outcome_json = serde_json::to_string(&outcome).map_err(|source| {
            ToolInvocationLedgerStoreError::Serialization {
                field: "outcome_json",
                source,
            }
        })?;
        let completion_source_json =
            serde_json::to_string(completion_source).map_err(|source| {
                ToolInvocationLedgerStoreError::Serialization {
                    field: "completion_source_json",
                    source,
                }
            })?;
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get()).await?;
        let mut tx = connection.begin().await?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE tool_invocation_ledger
             SET state = 'succeeded', dispatch_certainty = 'not_dispatched',
                 outcome_json = ?, completion_source_json = ?
             WHERE user_id = ? AND session_id = ? AND run_id = ?
               AND turn_chain_id = ? AND invocation_id = ?
               AND state = 'prepared' AND attempt_count = 0
               AND dispatch_owner IS NULL AND dispatch_lease_expires_at IS NULL
             RETURNING {TOOL_INVOCATION_RECORD_COLUMNS},
                       CAST(NULL AS UNSIGNED) AS dispatch_lease_expires_at_epoch_ms",
        )))
        .bind(outcome_json)
        .bind(completion_source_json)
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.turn_chain_id)
        .bind(&identity.invocation_id)
        .fetch_all(&mut *tx)
        .await?;
        let updated = rows.len();
        let record = match rows.first() {
            Some(row) => Some(decode_record(row, identity)?),
            None => load_record_in_tx(&mut tx, identity).await?,
        };
        if updated != 1 {
            let error = match record {
                Some(actual) => ToolInvocationLedgerStoreError::StateMismatch {
                    identity: identity.clone(),
                    expected: ToolInvocationState::Prepared,
                    actual: actual.state,
                },
                None => ToolInvocationLedgerStoreError::NotFound {
                    identity: identity.clone(),
                },
            };
            if rollback(tx, "semantic-cache-completion mismatch")
                .await
                .is_ok()
            {
                connection.release();
            }
            return Err(error);
        }
        let record = record.ok_or_else(|| ToolInvocationLedgerStoreError::NotFound {
            identity: identity.clone(),
        })?;
        tx.commit().await?;
        connection.release();
        Ok(record)
    }
}

/// Serialize new invocation admission and dispatch with terminal run
/// transitions. The run row is the durable closure boundary: existing
/// identities remain readable before this guard, but after the run becomes
/// terminal no identity can create or cross a fresh provider boundary.
async fn lock_executable_run(
    tx: &mut Transaction<'_, MySql>,
    identity: &ToolInvocationIdentity,
) -> Result<(), ToolInvocationLedgerStoreError> {
    let row = sqlx::query(
        "SELECT session_id, status FROM agent_runs
         WHERE user_id = ? AND run_id = ? FOR UPDATE",
    )
    .bind(&identity.user_id)
    .bind(&identity.run_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(ToolInvocationLedgerStoreError::RunNotFound {
            user_id: identity.user_id.clone(),
            run_id: identity.run_id.clone(),
        });
    };
    let session_id: String = row.try_get("session_id")?;
    if session_id != identity.session_id {
        return Err(ToolInvocationLedgerStoreError::RunSessionMismatch {
            run_id: identity.run_id.clone(),
            expected_session_id: identity.session_id.clone(),
            actual_session_id: session_id,
        });
    }
    let status: String = row.try_get("status")?;
    if status != astra_core::STATUS_RUNNING {
        return Err(ToolInvocationLedgerStoreError::RunNotExecutable {
            run_id: identity.run_id.clone(),
            status,
        });
    }
    Ok(())
}

async fn lock_terminal_run(
    tx: &mut Transaction<'_, MySql>,
    user_id: &str,
    session_id: &str,
    run_id: &str,
) -> Result<(String, Option<String>), ToolInvocationLedgerStoreError> {
    let row = sqlx::query(
        "SELECT session_id, status, tenant_id FROM agent_runs
         WHERE user_id = ? AND run_id = ? FOR UPDATE",
    )
    .bind(user_id)
    .bind(run_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(ToolInvocationLedgerStoreError::RunNotFound {
            user_id: user_id.to_string(),
            run_id: run_id.to_string(),
        });
    };
    let actual_session_id: String = row.try_get("session_id")?;
    if actual_session_id != session_id {
        return Err(ToolInvocationLedgerStoreError::RunSessionMismatch {
            run_id: run_id.to_string(),
            expected_session_id: session_id.to_string(),
            actual_session_id,
        });
    }
    let status: String = row.try_get("status")?;
    if !crate::runs::durable_run_status_is_terminal(&status) {
        return Err(ToolInvocationLedgerStoreError::RunNotTerminal {
            run_id: run_id.to_string(),
            status,
        });
    }
    Ok((status, row.try_get("tenant_id")?))
}

fn select_record_query(
    identity: &ToolInvocationIdentity,
) -> sqlx::query::Query<'_, MySql, sqlx::mysql::MySqlArguments> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {TOOL_INVOCATION_RECORD_COLUMNS},
                CAST(UNIX_TIMESTAMP(dispatch_lease_expires_at) * 1000 AS UNSIGNED)
                    AS dispatch_lease_expires_at_epoch_ms
         FROM tool_invocation_ledger
         WHERE user_id = ? AND session_id = ? AND run_id = ?
           AND turn_chain_id = ? AND invocation_id = ?",
    )))
    .bind(&identity.user_id)
    .bind(&identity.session_id)
    .bind(&identity.run_id)
    .bind(&identity.turn_chain_id)
    .bind(&identity.invocation_id)
}

async fn load_record_in_tx(
    tx: &mut Transaction<'_, MySql>,
    identity: &ToolInvocationIdentity,
) -> Result<Option<ToolInvocationRecord>, ToolInvocationLedgerStoreError> {
    let row = select_record_query(identity)
        .fetch_optional(&mut **tx)
        .await?;
    row.map(|row| decode_record(&row, identity)).transpose()
}

fn decode_record(
    row: &sqlx::mysql::MySqlRow,
    identity: &ToolInvocationIdentity,
) -> Result<ToolInvocationRecord, ToolInvocationLedgerStoreError> {
    let fingerprint_json: String = row.try_get("fingerprint_json")?;
    let fingerprint = serde_json::from_str(&fingerprint_json).map_err(|source| {
        ToolInvocationLedgerStoreError::InvalidStoredJson {
            field: "fingerprint_json",
            source,
        }
    })?;
    let decision_json: Option<String> = row.try_get("decision_json")?;
    let decision = serde_json::from_str(
        decision_json
            .as_deref()
            .ok_or(ToolInvocationLedgerStoreError::MissingDecision)?,
    )
    .map_err(|source| ToolInvocationLedgerStoreError::InvalidStoredJson {
        field: "decision_json",
        source,
    })?;
    let state_raw: String = row.try_get("state")?;
    let certainty_raw: String = row.try_get("dispatch_certainty")?;
    let attempt_count: u64 = row.try_get("attempt_count")?;
    let dispatch_owner: Option<String> = row.try_get("dispatch_owner")?;
    let dispatch_lease_expires_at_epoch_ms: Option<u64> =
        row.try_get("dispatch_lease_expires_at_epoch_ms")?;
    let outcome_json: Option<String> = row.try_get("outcome_json")?;
    let outcome = outcome_json
        .map(|value| {
            serde_json::from_str(&value).map_err(|source| {
                ToolInvocationLedgerStoreError::InvalidStoredJson {
                    field: "outcome_json",
                    source,
                }
            })
        })
        .transpose()?;
    let completion_source_json: Option<String> = row.try_get("completion_source_json")?;
    let completion_source = completion_source_json
        .map(|value| {
            serde_json::from_str(&value).map_err(|source| {
                ToolInvocationLedgerStoreError::InvalidStoredJson {
                    field: "completion_source_json",
                    source,
                }
            })
        })
        .transpose()?;
    if attempt_count > u64::from(u32::MAX) {
        return Err(ToolInvocationLedgerStoreError::InvalidAttemptCount(
            attempt_count,
        ));
    }
    let state = parse_state(&state_raw)?;
    let dispatch_certainty = parse_certainty(&certainty_raw)?;
    let dispatch_lease = match (dispatch_owner, dispatch_lease_expires_at_epoch_ms) {
        (Some(owner_id), Some(expires_at_epoch_ms)) => Some(ToolInvocationDispatchLease::new(
            owner_id,
            expires_at_epoch_ms,
        )?),
        (None, None) => None,
        _ => return Err(ToolInvocationLedgerStoreError::IncompleteDispatchLease),
    };
    let required = if completion_source.is_some() {
        DispatchCertainty::NotDispatched
    } else {
        state.required_dispatch_certainty()
    };
    if dispatch_certainty != required {
        return Err(ToolInvocationLedgerStoreError::CertaintyMismatch {
            state,
            expected: required,
            actual: dispatch_certainty,
        });
    }
    let record = ToolInvocationRecord {
        identity: identity.clone(),
        fingerprint,
        decision,
        state,
        dispatch_certainty,
        attempt_count: attempt_count as u32,
        dispatch_lease,
        outcome,
        completion_source,
    };
    record.validate()?;
    Ok(record)
}

/// Returns success only when the checkout is synchronized and safe to reuse.
/// Callers using `CancellationSafePoolConnection` must keep its close-on-drop
/// guard armed when this returns an error.
async fn rollback(tx: Transaction<'_, MySql>, context: &'static str) -> Result<(), sqlx::Error> {
    tx.rollback().await.map_err(|error| {
        tracing::warn!(context, %error, "tool invocation ledger rollback failed");
        error
    })
}

/// Validate immutable dispatch shape after the caller has renewed both the
/// run and tool leases under DB-clock predicates in the current transaction.
/// This helper alone is deliberately not a liveness check.
fn dispatch_claim_shape_matches_after_db_lease_renewal(
    record: &ToolInvocationRecord,
    identity: &ToolInvocationIdentity,
    owner_id: &str,
) -> bool {
    record.identity == *identity
        && record.state == ToolInvocationState::Dispatched
        && record.dispatch_certainty == DispatchCertainty::Dispatched
        && record.attempt_count == 1
        && record.outcome.is_none()
        && record.completion_source.is_none()
        && record
            .dispatch_lease
            .as_ref()
            .is_some_and(|lease| lease.owner_id == owner_id)
        && record.validate().is_ok()
}

fn validate_lease_input(
    owner_id: &str,
    lease_duration_ms: u64,
) -> Result<(), ToolInvocationLedgerStoreError> {
    ToolInvocationDispatchLease::new(owner_id, 1)?;
    if lease_duration_ms == 0 {
        return Err(ToolInvocationLedgerStoreError::InvalidLeaseDuration);
    }
    Ok(())
}

async fn validate_execution_binding_generation_in_tx(
    tx: &mut Transaction<'_, MySql>,
    identity: &ToolInvocationIdentity,
    expected_generation: Option<u64>,
) -> Result<(), ToolInvocationLedgerStoreError> {
    let Some(expected_generation) = expected_generation else {
        return Ok(());
    };
    let key = SessionKeyV1::owner_session(
        "server",
        &identity.user_id,
        &identity.session_id,
        DEFAULT_CONVERSATION_BRANCH_ID,
    );
    // This point read intentionally stays non-locking. Work permits parallel
    // independent tool calls within one Session, and an exclusive selection
    // row lock would serialize every dispatch in that fanout. A binding CAS
    // is already fenced by the active Session slot or the durable Prepared
    // invocation that precedes this claim; the exact generation is still
    // checked in the same transaction as Run action admission and dispatch.
    let row = sqlx::query(
        "SELECT generation, binding_json FROM session_execution_bindings \
         WHERE isolation_domain = ? AND owner_user_id = ? \
           AND session_id = ? AND branch_id = ?",
    )
    .bind(&key.isolation_domain)
    .bind(&key.owner_user_id)
    .bind(&key.session_id)
    .bind(&key.branch_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(ToolInvocationLedgerStoreError::ExecutionBindingFenced {
            expected: expected_generation,
            current: None,
        });
    };
    let raw_generation = row.try_get::<i64, _>("generation")?;
    let generation = u64::try_from(raw_generation).map_err(|_| {
        ToolInvocationLedgerStoreError::ExecutionBindingInvalid(
            "generation is outside the durable positive integer range".to_string(),
        )
    })?;
    let binding_json = row.try_get::<String, _>("binding_json")?;
    let binding: crate::SessionExecutionBindingV1 =
        serde_json::from_str(&binding_json).map_err(|error| {
            ToolInvocationLedgerStoreError::ExecutionBindingInvalid(error.to_string())
        })?;
    binding.validate().map_err(|error| {
        ToolInvocationLedgerStoreError::ExecutionBindingInvalid(error.to_string())
    })?;
    if generation != binding.generation {
        return Err(ToolInvocationLedgerStoreError::ExecutionBindingInvalid(
            "column generation disagrees with the durable binding payload".to_string(),
        ));
    }
    if generation != expected_generation {
        return Err(ToolInvocationLedgerStoreError::ExecutionBindingFenced {
            expected: expected_generation,
            current: Some(generation),
        });
    }
    if binding.state != crate::SessionExecutionBindingStateV1::Ready {
        return Err(ToolInvocationLedgerStoreError::ExecutionBindingNotReady(
            binding.state,
        ));
    }
    // The binding row and generation are the Session-scoped authority. The
    // physical workspace is deliberately not represented by a Session-wide
    // database claim; its executor serializes actual observations and writes
    // with the workspace mutation lease. Omitting the old claim lookup keeps
    // parallel tool dispatch on the database-only binding fence.
    Ok(())
}

fn tool_invocation_action_id(identity: &ToolInvocationIdentity) -> String {
    // `agent_run_events.idempotency_key` is bounded. Hash the full structured
    // identity rather than truncating provider call ids, which could alias two
    // effects and turn idempotency into accidental suppression.
    format!("tool_invocation:{}", identity.storage_key())
}

fn is_exact_nondispatch_rejection(
    record: &ToolInvocationRecord,
    outcome: &ToolInvocationTerminalOutcome,
    completion_source: &ToolInvocationCompletionSource,
) -> bool {
    record.state == ToolInvocationState::Rejected
        && record.dispatch_certainty == DispatchCertainty::NotDispatched
        && record.attempt_count == 0
        && record.dispatch_lease.is_none()
        && record.outcome.as_ref() == Some(outcome)
        && record.completion_source.as_ref() == Some(completion_source)
}

fn lease_duration_us(lease_duration_ms: u64) -> Result<i64, ToolInvocationLedgerStoreError> {
    lease_duration_ms
        .checked_mul(1_000)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or(ToolInvocationLedgerStoreError::LeaseDurationOverflow)
}

fn ensure_dispatched_owner(
    identity: &ToolInvocationIdentity,
    record: &ToolInvocationRecord,
    owner_id: &str,
) -> Result<(), ToolInvocationLedgerStoreError> {
    if record.state != ToolInvocationState::Dispatched {
        return Err(ToolInvocationLedgerStoreError::StateMismatch {
            identity: identity.clone(),
            expected: ToolInvocationState::Dispatched,
            actual: record.state,
        });
    }
    let lease = record
        .dispatch_lease
        .as_ref()
        .ok_or(ToolInvocationLedgerStoreError::IncompleteDispatchLease)?;
    if lease.owner_id != owner_id {
        return Err(ToolInvocationLedgerStoreError::DispatchOwnerMismatch {
            identity: identity.clone(),
        });
    }
    Ok(())
}

fn completion_owner<'a>(
    expected: ToolInvocationState,
    owner_id: Option<&'a str>,
    identity: &ToolInvocationIdentity,
) -> Result<(&'static str, Option<&'a str>), ToolInvocationLedgerStoreError> {
    if expected != ToolInvocationState::Dispatched {
        return Ok(("", None));
    }
    let owner_id =
        owner_id.ok_or_else(|| ToolInvocationLedgerStoreError::DispatchOwnerRequired {
            identity: identity.clone(),
        })?;
    ToolInvocationDispatchLease::new(owner_id, 1)?;
    Ok((" AND dispatch_owner = ?", Some(owner_id)))
}

fn state_label(state: ToolInvocationState) -> &'static str {
    match state {
        ToolInvocationState::Prepared => "prepared",
        ToolInvocationState::Dispatched => "dispatched",
        ToolInvocationState::Succeeded => "succeeded",
        ToolInvocationState::Failed => "failed",
        ToolInvocationState::Rejected => "rejected",
        ToolInvocationState::OutcomeUnknown => "outcome_unknown",
    }
}

fn parse_state(value: &str) -> Result<ToolInvocationState, ToolInvocationLedgerStoreError> {
    match value {
        "prepared" => Ok(ToolInvocationState::Prepared),
        "dispatched" => Ok(ToolInvocationState::Dispatched),
        "succeeded" => Ok(ToolInvocationState::Succeeded),
        "failed" => Ok(ToolInvocationState::Failed),
        "rejected" => Ok(ToolInvocationState::Rejected),
        "outcome_unknown" => Ok(ToolInvocationState::OutcomeUnknown),
        other => Err(ToolInvocationLedgerStoreError::InvalidState(
            other.to_string(),
        )),
    }
}

fn parse_certainty(value: &str) -> Result<DispatchCertainty, ToolInvocationLedgerStoreError> {
    match value {
        "not_dispatched" => Ok(DispatchCertainty::NotDispatched),
        "dispatched" => Ok(DispatchCertainty::Dispatched),
        "unknown" => Ok(DispatchCertainty::Unknown),
        other => Err(ToolInvocationLedgerStoreError::InvalidDispatchCertainty(
            other.to_string(),
        )),
    }
}

#[cfg(test)]
fn certainty_label(certainty: DispatchCertainty) -> &'static str {
    match certainty {
        DispatchCertainty::NotDispatched => "not_dispatched",
        DispatchCertainty::Dispatched => "dispatched",
        DispatchCertainty::Unknown => "unknown",
    }
}

#[derive(Debug, Error)]
pub enum ToolInvocationLedgerStoreError {
    #[error("tool invocation ledger database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("serialize tool invocation ledger {field}: {source}")]
    Serialization {
        field: &'static str,
        source: serde_json::Error,
    },
    #[error("invalid stored tool invocation ledger {field}: {source}")]
    InvalidStoredJson {
        field: &'static str,
        source: serde_json::Error,
    },
    #[error("tool invocation identity conflicts with its durable fingerprint: {identity:?}")]
    IdentityConflict {
        identity: Box<ToolInvocationIdentity>,
    },
    #[error("tool invocation run {run_id} was not found for user {user_id}")]
    RunNotFound { user_id: String, run_id: String },
    #[error(
        "tool invocation run {run_id} belongs to session {actual_session_id}, not {expected_session_id}"
    )]
    RunSessionMismatch {
        run_id: String,
        expected_session_id: String,
        actual_session_id: String,
    },
    #[error("tool invocation run {run_id} is not executable while status is {status}")]
    RunNotExecutable { run_id: String, status: String },
    #[error(
        "tool invocation run {run_id} owner generation changed: expected {expected_owner_generation}, actual {actual_owner_generation}"
    )]
    RunOwnerGenerationMismatch {
        run_id: String,
        expected_owner_generation: u64,
        actual_owner_generation: u64,
    },
    #[error(
        "tool invocation run {run_id} owner changed: expected {expected_owner_pod_id}, actual {actual_owner_pod_id:?}"
    )]
    RunOwnerMismatch {
        run_id: String,
        expected_owner_pod_id: String,
        actual_owner_pod_id: Option<String>,
    },
    #[error(
        "Session execution binding is fenced: expected generation {expected}, current generation {current:?}"
    )]
    ExecutionBindingFenced { expected: u64, current: Option<u64> },
    #[error("Session execution binding is not ready: {0:?}")]
    ExecutionBindingNotReady(crate::SessionExecutionBindingStateV1),
    #[error("stored Session execution binding is invalid: {0}")]
    ExecutionBindingInvalid(String),
    #[error("Session execution binding is occupied by active session execution state")]
    ExecutionBindingBusy,
    #[error(
        "tool invocation action was superseded by user intent at event {user_intent_event_index}: {identity:?}"
    )]
    ActionSuperseded {
        identity: Box<ToolInvocationIdentity>,
        user_intent_event_index: i64,
    },
    #[error(
        "tool invocation permission mode changed at event {permission_event_index}: {identity:?}"
    )]
    ActionPermissionModeChanged {
        identity: Box<ToolInvocationIdentity>,
        permission_event_index: i64,
    },
    #[error(
        "tool invocation action already has a durable admission at event {event_index}: {identity:?}"
    )]
    ActionAlreadyStarted {
        identity: Box<ToolInvocationIdentity>,
        event_index: i64,
    },
    #[error("tool invocation action admission failed for {identity:?}: {reason}")]
    ActionAdmissionFailed {
        identity: Box<ToolInvocationIdentity>,
        reason: String,
    },
    #[error("tool invocation run {run_id} is not terminal while status is {status}")]
    RunNotTerminal { run_id: String, status: String },
    #[error(
        "tool invocation run {run_id} still has {non_terminal_count} prepared or dispatched rows"
    )]
    RunNotQuiescent {
        run_id: String,
        non_terminal_count: u64,
    },
    #[error(
        "tool invocation identity key mismatch for {identity:?}: expected {expected}, actual {actual}"
    )]
    IdentityKeyMismatch {
        identity: Box<ToolInvocationIdentity>,
        expected: String,
        actual: String,
    },
    #[error("tool invocation archive chunk is {actual_bytes} bytes; maximum is {max_bytes}")]
    ArchiveChunkTooLarge {
        actual_bytes: usize,
        max_bytes: usize,
    },
    #[error("tool invocation compaction returned invalid row count {0}")]
    InvalidCompactionCount(i64),
    #[error("tool invocation compaction deleted {actual} records; expected {expected}")]
    CompactionDeleteMismatch { expected: usize, actual: u64 },
    #[error("invalid tool invocation archive artifact {artifact_id}: {source}")]
    InvalidArchive {
        artifact_id: String,
        source: serde_json::Error,
    },
    #[error("tool invocation archive artifact {artifact_id} has mismatched owner or run scope")]
    ArchiveScopeMismatch { artifact_id: String },
    #[error("tool invocation archive artifact {artifact_id} is unavailable with status {status:?}")]
    ArchiveUnavailable {
        artifact_id: String,
        status: Option<String>,
    },
    #[error("duplicate tool invocation archive identity for {identity:?}")]
    DuplicateArchiveIdentity { identity: ToolInvocationIdentity },
    #[error("tool invocation record is no longer retained for terminal run: {identity:?}")]
    TerminalRunRecordUnavailable { identity: ToolInvocationIdentity },
    #[error("tool invocation disappeared after prepare: {identity:?}")]
    MissingAfterPrepare { identity: ToolInvocationIdentity },
    #[error("stored tool invocation is missing its frozen decision")]
    MissingDecision,
    #[error("stored tool invocation has an incomplete dispatch lease")]
    IncompleteDispatchLease,
    #[error("tool invocation dispatch lease duration must be positive")]
    InvalidLeaseDuration,
    #[error("tool invocation dispatch lease duration exceeds database range")]
    LeaseDurationOverflow,
    #[error("dispatch lease was not renewed for invocation: {identity:?}")]
    DispatchLeaseRenewalFailed { identity: ToolInvocationIdentity },
    #[error("dispatch owner does not own invocation: {identity:?}")]
    DispatchOwnerMismatch { identity: ToolInvocationIdentity },
    #[error("dispatch owner is required to complete invocation: {identity:?}")]
    DispatchOwnerRequired { identity: ToolInvocationIdentity },
    #[error("tool invocation not found: {identity:?}")]
    NotFound { identity: ToolInvocationIdentity },
    #[error(
        "tool invocation state compare-and-set failed for {identity:?}: expected {expected:?}, actual {actual:?}"
    )]
    StateMismatch {
        identity: ToolInvocationIdentity,
        expected: ToolInvocationState,
        actual: ToolInvocationState,
    },
    #[error("illegal tool invocation transition: {from:?} -> {to:?}")]
    IllegalTransition {
        from: ToolInvocationState,
        to: ToolInvocationState,
    },
    #[error(
        "dispatch certainty {actual:?} is inconsistent with state {state:?}; expected {expected:?}"
    )]
    CertaintyMismatch {
        state: ToolInvocationState,
        expected: DispatchCertainty,
        actual: DispatchCertainty,
    },
    #[error("invalid stored tool invocation state '{0}'")]
    InvalidState(String),
    #[error("invalid stored tool invocation dispatch certainty '{0}'")]
    InvalidDispatchCertainty(String),
    #[error("invalid stored tool invocation attempt_count {0}")]
    InvalidAttemptCount(u64),
    #[error(transparent)]
    Contract(#[from] astra_turn_types::ToolInvocationContractError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_turn_types::DurableToolReference;
    use serde_json::json;

    fn dispatched_record(owner_id: &str) -> ToolInvocationRecord {
        let identity = ToolInvocationIdentity::new(
            "ack-user",
            "ack-session",
            "ack-run",
            "ack-turn",
            "ack-invocation",
        )
        .expect("identity");
        let decision =
            ToolInvocationDecision::new(&json!({"route": "server_local"})).expect("decision");
        let fingerprint = ToolInvocationFingerprint::new(
            DurableToolReference::built_in("bash", "registry-v1").expect("tool reference"),
            &json!({"command": "pwd"}),
            &decision.decision_id,
        )
        .expect("fingerprint");
        ToolInvocationRecord {
            identity,
            fingerprint,
            decision,
            state: ToolInvocationState::Dispatched,
            dispatch_certainty: DispatchCertainty::Dispatched,
            attempt_count: 1,
            dispatch_lease: Some(
                ToolInvocationDispatchLease::new(owner_id, u64::MAX).expect("dispatch lease"),
            ),
            outcome: None,
            completion_source: None,
        }
    }

    #[test]
    fn state_and_certainty_wire_labels_round_trip_exhaustively() {
        for state in [
            ToolInvocationState::Prepared,
            ToolInvocationState::Dispatched,
            ToolInvocationState::Succeeded,
            ToolInvocationState::Failed,
            ToolInvocationState::Rejected,
            ToolInvocationState::OutcomeUnknown,
        ] {
            assert_eq!(parse_state(state_label(state)).unwrap(), state);
        }
        for certainty in [
            DispatchCertainty::NotDispatched,
            DispatchCertainty::Dispatched,
            DispatchCertainty::Unknown,
        ] {
            assert_eq!(
                parse_certainty(certainty_label(certainty)).unwrap(),
                certainty
            );
        }
    }

    #[test]
    fn unknown_wire_labels_fail_loudly() {
        assert!(matches!(
            parse_state("success"),
            Err(ToolInvocationLedgerStoreError::InvalidState(_))
        ));
        assert!(matches!(
            parse_certainty("maybe"),
            Err(ToolInvocationLedgerStoreError::InvalidDispatchCertainty(_))
        ));
    }

    #[test]
    fn commit_ack_recovery_authorizes_only_the_exact_first_dispatch_owner() {
        let exact = dispatched_record("claim-owner");
        assert!(dispatch_claim_shape_matches_after_db_lease_renewal(
            &exact,
            &exact.identity,
            "claim-owner"
        ));

        let mut wrong_owner = exact.clone();
        wrong_owner.dispatch_lease =
            Some(ToolInvocationDispatchLease::new("another-owner", 1).expect("dispatch lease"));
        assert!(!dispatch_claim_shape_matches_after_db_lease_renewal(
            &wrong_owner,
            &exact.identity,
            "claim-owner"
        ));

        let mut retried = exact.clone();
        retried.attempt_count = 2;
        assert!(!dispatch_claim_shape_matches_after_db_lease_renewal(
            &retried,
            &exact.identity,
            "claim-owner"
        ));
    }
}
