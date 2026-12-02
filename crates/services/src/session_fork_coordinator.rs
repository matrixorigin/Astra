//! Durable O(1) session forks over immutable conversation history.
//!
//! Preparing a fork pins one exact parent manifest and records evidence for
//! every durable state dimension. Activating it installs only a shared-prefix
//! pointer plus a fresh child head. No historical segment, manifest node, run,
//! lease, approval, mailbox, or invocation authority is copied.

use std::{sync::Arc, time::Duration};

use astra_core::SharedPool;
use astra_turn_types::{
    ActorContextV1, ForkBasisDimensionV1, ForkDimensionDispositionV1, ForkDimensionEvidenceV1,
    ForkExcludedAuthorityV1, SESSION_FORK_MANIFEST_SCHEMA_VERSION, SESSION_FORK_REASON_MAX_BYTES,
    SessionCursorV1, SessionForkActivationV1, SessionForkManifestV1, SessionForkStateV1,
    SessionKeyV1,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use sqlx::{MySql, Row, Transaction};
use thiserror::Error;
use uuid::Uuid;

use crate::{
    AcquireWriterOutcome, CancellationSafePoolConnection, SessionContextCoordinator,
    SessionContextCoordinatorError,
};

const MAX_IDEMPOTENCY_BYTES: usize = 512;
const MAX_LIST_LIMIT: u32 = 200;
const MAX_WRITER_TTL: Duration = Duration::from_secs(15 * 60);
const MAX_ABORT_GRACE: Duration = Duration::from_secs(30 * 24 * 60 * 60);
const PROVIDER_PREPARE_TTL_SECONDS: i64 = 24 * 60 * 60;

#[derive(Debug, Error)]
pub enum SessionForkCoordinatorError {
    #[error("invalid session fork request: {0}")]
    Invalid(String),
    #[error("session fork was not found")]
    NotFound,
    #[error("session fork is outside the authorized provider scope")]
    Forbidden,
    #[error("session creation quota exceeded: {reason}")]
    QuotaDenied {
        limit: crate::resource_governor::ResourceLimitKind,
        reason: String,
    },
    #[error("session fork was aborted before activation")]
    Aborted,
    #[error("session fork cursor projection is not ready")]
    CursorNotReady,
    #[error("session fork cursor is no longer available")]
    CursorUnavailable,
    #[error("run does not support a canonical fork cursor")]
    CursorUnsupported,
    #[error("session fork conflicts with existing child state")]
    Conflict,
    #[error("session fork idempotency key was reused for a different request")]
    IdempotencyMismatch,
    #[error("session fork writer is held by another actor")]
    WriterConflict,
    #[error("session fork state requires repair: {0}")]
    NeedsRepair(String),
    #[error(transparent)]
    Coordinator(#[from] SessionContextCoordinatorError),
    #[error("session fork database operation {operation} failed: {source}")]
    Database {
        operation: &'static str,
        #[source]
        source: sqlx::Error,
    },
    #[error("session fork JSON for {entity} failed: {source}")]
    Json {
        entity: &'static str,
        #[source]
        source: serde_json::Error,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrepareSessionForkV1 {
    pub idempotency_key: String,
    pub parent_key: SessionKeyV1,
    pub child_key: SessionKeyV1,
    pub expected_parent_cursor: SessionCursorV1,
    pub dimensions: Vec<ForkDimensionEvidenceV1>,
    pub reason: String,
}

/// Activated context without a writer lease or execution authority.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionForkContinuationV1 {
    pub manifest: SessionForkManifestV1,
    pub child_head: astra_turn_types::SessionContextHeadV1,
}

#[derive(Clone)]
pub struct DatabaseSessionForkCoordinator {
    pool: SharedPool,
    context: Arc<dyn SessionContextCoordinator>,
    scope_encryptor: Option<Arc<crate::auth::FernetTokenEncryptor>>,
}

impl DatabaseSessionForkCoordinator {
    pub fn new(pool: SharedPool, context: Arc<dyn SessionContextCoordinator>) -> Self {
        Self {
            pool,
            context,
            scope_encryptor: None,
        }
    }

    pub fn with_scope_encryptor(
        mut self,
        encryptor: Arc<crate::auth::FernetTokenEncryptor>,
    ) -> Self {
        self.scope_encryptor = Some(encryptor);
        self
    }

    /// Resolve an exact root-run commit, never the Session's current head.
    pub async fn resolve_run_cursor(
        &self,
        key: &SessionKeyV1,
        run_id: &str,
        provider_scope: Option<&crate::runs::ProviderRunOwner>,
    ) -> Result<SessionCursorV1, SessionForkCoordinatorError> {
        validate_key_and_id(key, run_id)?;
        let run = sqlx::query(
            "SELECT parent_run_id, root_run_id, depth, status FROM agent_runs
             WHERE user_id = ? AND session_id = ? AND run_id = ?",
        )
        .bind(&key.owner_user_id)
        .bind(&key.session_id)
        .bind(run_id)
        .fetch_optional(self.pool.get())
        .await
        .map_err(|source| database_error("load_fork_source_run", source))?
        .ok_or(SessionForkCoordinatorError::NotFound)?;
        if let Some(required) = provider_scope {
            authorize_provider_fork_session(
                self.pool.get(),
                &key.owner_user_id,
                &key.session_id,
                Some(required),
                self.scope_encryptor.as_deref(),
                ProviderSessionScopeRequirement::BoundConversation,
            )
            .await?;
        }
        let parent: Option<String> = run
            .try_get("parent_run_id")
            .map_err(|source| database_error("decode_fork_source_parent", source))?;
        let root: String = run
            .try_get("root_run_id")
            .map_err(|source| database_error("decode_fork_source_root", source))?;
        let depth: i32 = run
            .try_get("depth")
            .map_err(|source| database_error("decode_fork_source_depth", source))?;
        let status: String = run
            .try_get("status")
            .map_err(|source| database_error("decode_fork_source_status", source))?;
        if parent.is_some() || root != run_id || depth != 0 {
            return Err(SessionForkCoordinatorError::CursorUnsupported);
        }
        if status != "completed" {
            return Err(if matches!(status.as_str(), "failed" | "cancelled") {
                SessionForkCoordinatorError::CursorUnsupported
            } else {
                SessionForkCoordinatorError::CursorNotReady
            });
        }
        let rows = sqlx::query(
        "SELECT DISTINCT canonical_completed_turn, canonical_conversation_seq, canonical_root_hash
             FROM session_transcript_items WHERE user_id = ? AND session_id = ? AND run_id = ? LIMIT 2",
    )
    .bind(&key.owner_user_id)
    .bind(&key.session_id)
    .bind(run_id)
    .fetch_all(self.pool.get())
    .await
    .map_err(|source| database_error("load_fork_source_commit", source))?;
        if rows.len() != 1 {
            return Err(
                if rows.is_empty() && self.context.load_head(key).await?.is_none() {
                    SessionForkCoordinatorError::CursorUnsupported
                } else {
                    SessionForkCoordinatorError::CursorNotReady
                },
            );
        }
        let row = &rows[0];
        let turn: Option<i64> = row
            .try_get("canonical_completed_turn")
            .map_err(|source| database_error("decode_fork_source_turn", source))?;
        let sequence: Option<i64> = row
            .try_get("canonical_conversation_seq")
            .map_err(|source| database_error("decode_fork_source_sequence", source))?;
        let root: Option<String> = row
            .try_get("canonical_root_hash")
            .map_err(|source| database_error("decode_fork_source_commit_root", source))?;
        let (Some(turn), Some(sequence), Some(root)) = (turn, sequence, root) else {
            return Err(if self.context.load_head(key).await?.is_none() {
                SessionForkCoordinatorError::CursorUnsupported
            } else {
                SessionForkCoordinatorError::CursorNotReady
            });
        };
        let row = sqlx::query(
            "SELECT manifest_json FROM conversation_manifest_nodes FORCE INDEX (uq_context_manifest_root)
             WHERE isolation_domain = ? AND owner_user_id = ? AND session_id = ?
               AND branch_id = ? AND manifest_root = ? AND reachable = 1",
        )
        .bind(&key.isolation_domain)
        .bind(&key.owner_user_id)
        .bind(&key.session_id)
        .bind(&key.branch_id)
        .bind(&root)
        .fetch_optional(self.pool.get())
        .await
        .map_err(|source| database_error("load_fork_source_manifest", source))?
        .ok_or(SessionForkCoordinatorError::CursorUnavailable)?;
        let node: astra_turn_types::ContextManifestNodeV1 =
            decode_json_row(&row, "manifest_json", "fork_source_manifest")?;
        node.validate()
            .map_err(|error| SessionForkCoordinatorError::NeedsRepair(error.to_string()))?;
        let cursor = node.cursor();
        if node.key != *key
            || cursor.canonical_root_hash != root
            || i64::from(cursor.completed_turn) != turn
            || i64::try_from(cursor.conversation_seq).ok() != Some(sequence)
        {
            return Err(SessionForkCoordinatorError::CursorUnavailable);
        }
        Ok(cursor)
    }

    /// The authenticated Session binding owns provider scope. Preparing the
    /// fork separately validates this exact canonical cursor under its write
    /// fence, so authorization does not depend on a delayed Run projection.
    pub async fn authorize_provider_cursor(
        &self,
        key: &SessionKeyV1,
        cursor: &SessionCursorV1,
        required: &crate::runs::ProviderRunOwner,
    ) -> Result<(), SessionForkCoordinatorError> {
        key.validate()
            .map_err(|error| SessionForkCoordinatorError::Invalid(error.to_string()))?;
        if !key.validates_cursor(cursor) {
            return Err(SessionForkCoordinatorError::Forbidden);
        }
        authorize_provider_fork_session(
            self.pool.get(),
            &key.owner_user_id,
            &key.session_id,
            Some(required),
            self.scope_encryptor.as_deref(),
            ProviderSessionScopeRequirement::BoundConversation,
        )
        .await
    }

    /// Activate immutable context only. Ordinary chat admits fresh Run-owned Context authority.
    pub async fn activate_for_continuation(
        &self,
        parent_key: &SessionKeyV1,
        fork_id: &str,
    ) -> Result<SessionForkContinuationV1, SessionForkCoordinatorError> {
        let stored = self.load(parent_key, fork_id).await?;
        self.activate_stored_fork(stored).await
    }

    async fn activate_stored_fork(
        &self,
        stored: SessionForkManifestV1,
    ) -> Result<SessionForkContinuationV1, SessionForkCoordinatorError> {
        if stored.state == SessionForkStateV1::Aborted {
            return Err(SessionForkCoordinatorError::Aborted);
        }
        let child_head = if stored.state == SessionForkStateV1::Prepared {
            match self.context.activate_fork(&stored).await {
                Ok(head) => head,
                Err(error) => {
                    if self.load(&stored.parent_key, &stored.fork_id).await?.state
                        == SessionForkStateV1::Aborted
                    {
                        return Err(SessionForkCoordinatorError::Aborted);
                    }
                    return Err(error.into());
                }
            }
        } else {
            self.context
                .load_head(&stored.child_key)
                .await?
                .ok_or_else(|| {
                    SessionForkCoordinatorError::NeedsRepair(
                        "active fork has no child context head".into(),
                    )
                })?
        };
        if child_head.key != stored.child_key
            || !stored.child_key.validates_cursor(&child_head.cursor)
        {
            return Err(SessionForkCoordinatorError::NeedsRepair(
                "active fork child head escaped its owner".into(),
            ));
        }
        let manifest = self.load(&stored.parent_key, &stored.fork_id).await?;
        if manifest.state != SessionForkStateV1::Active {
            return Err(SessionForkCoordinatorError::NeedsRepair(
                "fork activation did not durably transition to active".into(),
            ));
        }
        Ok(SessionForkContinuationV1 {
            manifest,
            child_head,
        })
    }

    pub async fn prepare(
        &self,
        request: &PrepareSessionForkV1,
    ) -> Result<SessionForkManifestV1, SessionForkCoordinatorError> {
        self.prepare_admitted(request, None, false).await
    }

    /// HTTP creation supplies only authenticated scope and uses the same
    /// durable quota reservation as ordinary Session creation.
    pub async fn prepare_admitted(
        &self,
        request: &PrepareSessionForkV1,
        provider_owner: Option<&crate::runs::ProviderRunOwner>,
        enforce_creation_quota: bool,
    ) -> Result<SessionForkManifestV1, SessionForkCoordinatorError> {
        validate_prepare_request(request)?;
        if let Some(owner) = provider_owner {
            self.authorize_provider_cursor(
                &request.parent_key,
                &request.expected_parent_cursor,
                owner,
            )
            .await?;
        }
        let request_hash = stable_hash(b"astra.prepare-session-fork.v1\0", request)?;
        let idempotency_hash = identity_hash("prepare", &request.idempotency_key);
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get())
            .await
            .map_err(|source| database_error("acquire_prepare_fork_connection", source))?;
        let mut tx = connection
            .begin()
            .await
            .map_err(|source| database_error("begin_prepare_fork", source))?;
        if let Err(error) = crate::session_context_coordinator::admit_session_lifecycle_writes(
            &mut tx,
            [&request.parent_key, &request.child_key],
        )
        .await
        {
            if let Some(row) = sqlx::query(
                "SELECT request_hash, manifest_json FROM session_forks
                 WHERE isolation_domain = ? AND owner_user_id = ?
                   AND parent_session_id = ? AND parent_branch_id = ? AND idempotency_hash = ?",
            )
            .bind(&request.parent_key.isolation_domain)
            .bind(&request.parent_key.owner_user_id)
            .bind(&request.parent_key.session_id)
            .bind(&request.parent_key.branch_id)
            .bind(&idempotency_hash)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|source| database_error("load_aborted_prepare_retry", source))?
            {
                verify_request_hash(&row, &request_hash)?;
                let manifest: SessionForkManifestV1 =
                    decode_json_row(&row, "manifest_json", "aborted_prepare_retry")?;
                validate_stored_manifest(&manifest, &request.parent_key)?;
                if manifest.state == SessionForkStateV1::Aborted
                    && manifest.provider_owner.as_ref() == provider_owner
                {
                    return Err(SessionForkCoordinatorError::Aborted);
                }
            }
            return Err(error.into());
        }

        if let Some(row) = sqlx::query(
            "SELECT request_hash, manifest_json FROM session_forks
             WHERE isolation_domain = ? AND owner_user_id = ?
               AND parent_session_id = ? AND parent_branch_id = ?
               AND idempotency_hash = ? FOR UPDATE",
        )
        .bind(&request.parent_key.isolation_domain)
        .bind(&request.parent_key.owner_user_id)
        .bind(&request.parent_key.session_id)
        .bind(&request.parent_key.branch_id)
        .bind(&idempotency_hash)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|source| database_error("load_prepare_retry", source))?
        {
            verify_request_hash(&row, &request_hash)?;
            let manifest = decode_json_row(&row, "manifest_json", "fork_manifest")?;
            validate_stored_manifest(&manifest, &request.parent_key)?;
            if manifest.provider_owner.as_ref() != provider_owner {
                return Err(SessionForkCoordinatorError::Forbidden);
            }
            if manifest.state == SessionForkStateV1::Aborted {
                return Err(SessionForkCoordinatorError::Aborted);
            }
            tx.commit()
                .await
                .map_err(|source| database_error("commit_prepare_retry", source))?;
            connection.release();
            return Ok(manifest);
        }

        let parent_head = lock_parent_head(&mut tx, request).await?;
        ensure_child_is_empty(&mut tx, &request.child_key).await?;
        if enforce_creation_quota {
            let quota =
                crate::resource_governor::DatabaseResourceGovernor::reserve_session_creation(
                    &mut tx,
                    &request.parent_key.owner_user_id,
                )
                .await
                .map_err(|source| database_error("reserve_fork_creation_quota", source))?;
            if let crate::resource_governor::LimitCheck::Denied { limit, reason } = quota {
                return Err(SessionForkCoordinatorError::QuotaDenied { limit, reason });
            }
        }
        let now = database_now_ms(&mut tx).await?;
        let manifest = SessionForkManifestV1 {
            schema_version: SESSION_FORK_MANIFEST_SCHEMA_VERSION,
            fork_id: Uuid::new_v4().to_string(),
            parent_key: request.parent_key.clone(),
            child_key: request.child_key.clone(),
            parent_head,
            provider_owner: provider_owner.cloned(),
            dimensions: request.dimensions.clone(),
            excluded_authority: vec![
                ForkExcludedAuthorityV1::Run,
                ForkExcludedAuthorityV1::WriterLease,
                ForkExcludedAuthorityV1::Approval,
                ForkExcludedAuthorityV1::Mailbox,
                ForkExcludedAuthorityV1::Invocation,
            ],
            prepare_reason: request.reason.clone(),
            state: SessionForkStateV1::Prepared,
            created_at_unix_ms: now,
            activated_at_unix_ms: None,
            status_detail: None,
        };
        manifest
            .validate()
            .map_err(|error| SessionForkCoordinatorError::Invalid(error.to_string()))?;
        insert_fork_child_session(&mut tx, &manifest, self.scope_encryptor.as_deref()).await?;

        sqlx::query(
            "INSERT INTO session_forks
             (isolation_domain, owner_user_id, fork_id,
              parent_session_id, parent_branch_id, child_session_id, child_branch_id,
              idempotency_hash, request_hash, state, manifest_json)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'prepared', ?)",
        )
        .bind(&manifest.parent_key.isolation_domain)
        .bind(&manifest.parent_key.owner_user_id)
        .bind(&manifest.fork_id)
        .bind(&manifest.parent_key.session_id)
        .bind(&manifest.parent_key.branch_id)
        .bind(&manifest.child_key.session_id)
        .bind(&manifest.child_key.branch_id)
        .bind(&idempotency_hash)
        .bind(&request_hash)
        .bind(to_json("fork_manifest", &manifest)?)
        .execute(&mut *tx)
        .await
        .map_err(|source| database_error("insert_prepared_fork", source))?;
        sqlx::query(
            "INSERT INTO conversation_manifest_pins
             (isolation_domain, owner_user_id, pin_id, parent_session_id,
              parent_branch_id, manifest_root, pin_state, grace_expires_at_ms)
             VALUES (?, ?, ?, ?, ?, ?, 'prepared', ?)",
        )
        .bind(&manifest.parent_key.isolation_domain)
        .bind(&manifest.parent_key.owner_user_id)
        .bind(&manifest.fork_id)
        .bind(&manifest.parent_key.session_id)
        .bind(&manifest.parent_key.branch_id)
        .bind(&manifest.parent_head.latest_manifest_root)
        .bind(provider_owner.map(|_| now + PROVIDER_PREPARE_TTL_SECONDS * 1000))
        .execute(&mut *tx)
        .await
        .map_err(|source| database_error("pin_prepared_fork", source))?;
        tx.commit()
            .await
            .map_err(|source| database_error("commit_prepare_fork", source))?;
        connection.release();
        Ok(manifest)
    }

    pub async fn activate(
        &self,
        parent_key: &SessionKeyV1,
        fork_id: &str,
        actor: &ActorContextV1,
        writer_ttl: Duration,
    ) -> Result<SessionForkActivationV1, SessionForkCoordinatorError> {
        validate_key_and_id(parent_key, fork_id)?;
        validate_duration(writer_ttl, MAX_WRITER_TTL, "writer TTL")?;
        let stored = self.load(parent_key, fork_id).await?;
        actor
            .validate_for(&stored.child_key)
            .map_err(|error| SessionForkCoordinatorError::Invalid(error.to_string()))?;
        let continuation = self.activate_stored_fork(stored).await?;
        let stored = continuation.manifest;
        let child_head = continuation.child_head;
        let writer_idempotency = identity_hash(
            "activate-writer",
            &format!("{}\0{}", stored.fork_id, actor.actor_id),
        );
        let writer_lease = match self
            .context
            .acquire_writer(
                &stored.child_key,
                Some(&child_head.cursor),
                actor,
                writer_ttl,
                &writer_idempotency,
            )
            .await?
        {
            AcquireWriterOutcome::Acquired(lease)
            | AcquireWriterOutcome::AlreadyAcquired(lease) => lease,
            AcquireWriterOutcome::Conflict { .. } => {
                return Err(SessionForkCoordinatorError::WriterConflict);
            }
        };
        let manifest = self.load(parent_key, fork_id).await?;
        if manifest.state != SessionForkStateV1::Active {
            return Err(SessionForkCoordinatorError::NeedsRepair(
                "fork activation did not durably transition to active".into(),
            ));
        }
        let activation = SessionForkActivationV1 {
            manifest,
            child_head,
            writer_lease,
        };
        activation
            .validate()
            .map_err(|error| SessionForkCoordinatorError::NeedsRepair(error.to_string()))?;
        Ok(activation)
    }

    pub async fn abort(
        &self,
        parent_key: &SessionKeyV1,
        fork_id: &str,
        grace: Duration,
        detail: &str,
    ) -> Result<SessionForkManifestV1, SessionForkCoordinatorError> {
        validate_key_and_id(parent_key, fork_id)?;
        validate_duration(grace, MAX_ABORT_GRACE, "retention grace")?;
        validate_text("abort detail", detail, SESSION_FORK_REASON_MAX_BYTES)?;
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get())
            .await
            .map_err(|source| database_error("acquire_abort_fork", source))?;
        let mut tx = connection
            .begin()
            .await
            .map_err(|source| database_error("begin_abort_fork", source))?;
        let child_row = sqlx::query(
            "SELECT child_session_id, child_branch_id FROM session_forks
             WHERE isolation_domain = ? AND owner_user_id = ? AND fork_id = ?",
        )
        .bind(&parent_key.isolation_domain)
        .bind(&parent_key.owner_user_id)
        .bind(fork_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|source| database_error("load_abort_fork_participants", source))?
        .ok_or(SessionForkCoordinatorError::NotFound)?;
        let child_session_id: String = child_row
            .try_get("child_session_id")
            .map_err(|source| database_error("decode_abort_fork_child_session", source))?;
        let child_branch_id: String = child_row
            .try_get("child_branch_id")
            .map_err(|source| database_error("decode_abort_fork_child_branch", source))?;
        let child_key = SessionKeyV1::owner_session(
            parent_key.isolation_domain.clone(),
            parent_key.owner_user_id.clone(),
            child_session_id,
            child_branch_id,
        );
        // Cancellation needs the same lock order as activation, but can replay
        // after its own child deletion fence and after parent deletion.
        let mut keys = [parent_key, &child_key];
        keys.sort_unstable_by_key(|key| {
            (&key.owner_user_id, &key.session_id, &key.isolation_domain)
        });
        let mut child_writable = false;
        for key in keys {
            let state = crate::storage::lock_agent_session_write_fence_state(
                &mut tx,
                &key.session_id,
                &key.owner_user_id,
            )
            .await
            .map_err(|source| database_error("lock_abort_lifecycle_fence", source))?;
            if key == &child_key {
                child_writable = state == crate::storage::AgentSessionWriteFenceState::Writable;
            }
        }
        let row = lock_fork(&mut tx, parent_key, fork_id).await?;
        let mut manifest: SessionForkManifestV1 =
            decode_json_row(&row, "manifest_json", "fork_manifest")?;
        validate_stored_manifest(&manifest, parent_key)?;
        if manifest.state == SessionForkStateV1::Aborted {
            tx.commit()
                .await
                .map_err(|source| database_error("commit_abort_retry", source))?;
            connection.release();
            return Ok(manifest);
        }
        if manifest.state != SessionForkStateV1::Prepared {
            return Err(SessionForkCoordinatorError::Conflict);
        }
        if !child_writable {
            return Err(SessionForkCoordinatorError::Conflict);
        }
        if manifest.provider_owner.is_some() {
            let used: bool = sqlx::query_scalar(
                "SELECT (EXISTS (SELECT 1 FROM agent_runs WHERE user_id = ? AND session_id = ?))
                     OR (EXISTS (SELECT 1 FROM session_context_heads
                        WHERE isolation_domain = ? AND owner_user_id = ? AND session_id = ? AND branch_id = ?
                          AND (head_json IS NOT NULL OR fork_base_json IS NOT NULL
                               OR active_writer_json IS NOT NULL OR active_reservation_json IS NOT NULL)))",
            ).bind(&child_key.owner_user_id).bind(&child_key.session_id)
                .bind(&child_key.isolation_domain).bind(&child_key.owner_user_id)
                .bind(&child_key.session_id).bind(&child_key.branch_id)
                .fetch_one(&mut *tx).await.map_err(|source| database_error("check_cancelled_child_unused", source))?;
            if used {
                return Err(SessionForkCoordinatorError::Conflict);
            }
            crate::session_lifecycle::mark_session_deleting_tx(
                &mut tx,
                &child_key.session_id,
                &child_key.owner_user_id,
            )
            .await
            .map_err(SessionForkCoordinatorError::NeedsRepair)?;
        }
        let now = database_now_ms(&mut tx).await?;
        let grace_expires_at_ms = checked_expiry(now, grace)?;
        manifest.state = SessionForkStateV1::Aborted;
        manifest.status_detail = Some(detail.to_owned());
        manifest
            .validate()
            .map_err(|error| SessionForkCoordinatorError::NeedsRepair(error.to_string()))?;
        sqlx::query(
            "UPDATE session_forks
             SET state = 'aborted', manifest_json = ?, updated_at = NOW(6)
             WHERE isolation_domain = ? AND owner_user_id = ? AND fork_id = ?
               AND state = 'prepared'",
        )
        .bind(to_json("aborted_fork", &manifest)?)
        .bind(&parent_key.isolation_domain)
        .bind(&parent_key.owner_user_id)
        .bind(fork_id)
        .execute(&mut *tx)
        .await
        .map_err(|source| database_error("abort_fork", source))?;
        sqlx::query(
            "UPDATE conversation_manifest_pins
             SET pin_state = 'grace', grace_expires_at_ms = ?, updated_at = NOW(6)
             WHERE isolation_domain = ? AND owner_user_id = ? AND pin_id = ?
               AND pin_state = 'prepared'",
        )
        .bind(grace_expires_at_ms)
        .bind(&parent_key.isolation_domain)
        .bind(&parent_key.owner_user_id)
        .bind(fork_id)
        .execute(&mut *tx)
        .await
        .map_err(|source| database_error("grace_aborted_fork_pin", source))?;
        tx.commit()
            .await
            .map_err(|source| database_error("commit_abort_fork", source))?;
        connection.release();
        Ok(manifest)
    }

    pub async fn load(
        &self,
        parent_key: &SessionKeyV1,
        fork_id: &str,
    ) -> Result<SessionForkManifestV1, SessionForkCoordinatorError> {
        validate_key_and_id(parent_key, fork_id)?;
        let row = sqlx::query(
            "SELECT manifest_json FROM session_forks
             WHERE isolation_domain = ? AND owner_user_id = ? AND fork_id = ?
               AND parent_session_id = ? AND parent_branch_id = ?",
        )
        .bind(&parent_key.isolation_domain)
        .bind(&parent_key.owner_user_id)
        .bind(fork_id)
        .bind(&parent_key.session_id)
        .bind(&parent_key.branch_id)
        .fetch_optional(self.pool.get())
        .await
        .map_err(|source| database_error("load_fork", source))?
        .ok_or(SessionForkCoordinatorError::NotFound)?;
        let manifest = decode_json_row(&row, "manifest_json", "fork_manifest")?;
        validate_stored_manifest(&manifest, parent_key)?;
        Ok(manifest)
    }

    pub async fn list(
        &self,
        parent_key: &SessionKeyV1,
        limit: u32,
    ) -> Result<Vec<SessionForkManifestV1>, SessionForkCoordinatorError> {
        parent_key
            .validate()
            .map_err(|error| SessionForkCoordinatorError::Invalid(error.to_string()))?;
        if limit == 0 || limit > MAX_LIST_LIMIT {
            return Err(SessionForkCoordinatorError::Invalid(format!(
                "list limit must be between 1 and {MAX_LIST_LIMIT}"
            )));
        }
        let rows = sqlx::query(
            "SELECT manifest_json FROM session_forks
             WHERE isolation_domain = ? AND owner_user_id = ?
               AND parent_session_id = ? AND parent_branch_id = ?
             ORDER BY created_at DESC, fork_id DESC LIMIT ?",
        )
        .bind(&parent_key.isolation_domain)
        .bind(&parent_key.owner_user_id)
        .bind(&parent_key.session_id)
        .bind(&parent_key.branch_id)
        .bind(i64::from(limit))
        .fetch_all(self.pool.get())
        .await
        .map_err(|source| database_error("list_forks", source))?;
        rows.iter()
            .map(|row| {
                let manifest = decode_json_row(row, "manifest_json", "fork_manifest")?;
                validate_stored_manifest(&manifest, parent_key)?;
                Ok(manifest)
            })
            .collect()
    }

    /// Release only expired grace pins. Immutable objects remain eligible for
    /// a separate reachability GC; request paths never scan or delete history.
    pub async fn release_expired_grace_pins(
        &self,
        limit: u32,
    ) -> Result<u64, SessionForkCoordinatorError> {
        if limit == 0 || limit > 10_000 {
            return Err(SessionForkCoordinatorError::Invalid(
                "cleanup limit must be between 1 and 10000".into(),
            ));
        }
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get())
            .await
            .map_err(|source| database_error("acquire_release_fork_pins", source))?;
        let mut tx = connection
            .begin()
            .await
            .map_err(|source| database_error("begin_release_fork_pins", source))?;
        let now = database_now_ms(&mut tx).await?;
        let result = sqlx::query(
            "DELETE FROM conversation_manifest_pins
             WHERE pin_state = 'grace' AND grace_expires_at_ms <= ?
             ORDER BY grace_expires_at_ms ASC LIMIT ?",
        )
        .bind(now)
        .bind(i64::from(limit))
        .execute(&mut *tx)
        .await
        .map_err(|source| database_error("release_expired_fork_pins", source))?;
        tx.commit()
            .await
            .map_err(|source| database_error("commit_release_fork_pins", source))?;
        connection.release();
        Ok(result.rows_affected())
    }

    /// A lost provider prepare has a bounded retry window. Reuse the ordinary
    /// Prepared -> Aborted transition and durable Session delete intent.
    pub async fn abort_expired_provider_prepares(
        &self,
        limit: u32,
    ) -> Result<u64, SessionForkCoordinatorError> {
        if limit == 0 || limit > 10_000 {
            return Err(SessionForkCoordinatorError::Invalid(
                "cleanup limit must be between 1 and 10000".into(),
            ));
        }
        let rows = sqlx::query(
            "SELECT forks.manifest_json FROM conversation_manifest_pins pins
             FORCE INDEX (idx_manifest_pins_grace)
             JOIN session_forks forks ON forks.isolation_domain = pins.isolation_domain
                 AND forks.owner_user_id = pins.owner_user_id AND forks.fork_id = pins.pin_id
             WHERE pins.pin_state = 'prepared'
               AND pins.grace_expires_at_ms <= CAST(UNIX_TIMESTAMP(NOW(6)) * 1000 AS SIGNED)
             ORDER BY pins.grace_expires_at_ms ASC LIMIT ?",
        )
        .bind(i64::from(limit))
        .fetch_all(self.pool.get())
        .await
        .map_err(|source| database_error("load_expired_provider_prepares", source))?;
        let mut aborted = 0;
        for row in rows {
            let manifest: SessionForkManifestV1 =
                decode_json_row(&row, "manifest_json", "expired_provider_prepare")?;
            if manifest.provider_owner.is_none() {
                continue;
            }
            match self
                .abort(
                    &manifest.parent_key,
                    &manifest.fork_id,
                    Duration::from_secs(1),
                    "provider prepare expired",
                )
                .await
            {
                Ok(_) => aborted += 1,
                Err(
                    SessionForkCoordinatorError::Conflict | SessionForkCoordinatorError::NotFound,
                ) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(aborted)
    }

    /// Collect manifest records whose owning session was deleted after every
    /// fork retention pin was released. Node-local payloads are deleted with
    /// their manifest row, without JSON scans or per-segment refcount fanout.
    pub async fn collect_unpinned_orphan_manifests(
        &self,
        limit: u32,
    ) -> Result<u64, SessionForkCoordinatorError> {
        if limit == 0 || limit > 10_000 {
            return Err(SessionForkCoordinatorError::Invalid(
                "cleanup limit must be between 1 and 10000".into(),
            ));
        }
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get())
            .await
            .map_err(|source| database_error("acquire_collect_orphan_manifests", source))?;
        let mut tx = connection
            .begin()
            .await
            .map_err(|source| database_error("begin_collect_orphan_manifests", source))?;
        let now = database_now_ms(&mut tx).await?;
        let result = sqlx::query(
            "DELETE FROM conversation_manifest_nodes
             WHERE NOT EXISTS (
                       SELECT 1 FROM session_context_heads
                       WHERE session_context_heads.isolation_domain =
                                 conversation_manifest_nodes.isolation_domain
                         AND session_context_heads.owner_user_id =
                                 conversation_manifest_nodes.owner_user_id
                         AND session_context_heads.session_id =
                                 conversation_manifest_nodes.session_id
                         AND session_context_heads.branch_id =
                                 conversation_manifest_nodes.branch_id
                   )
               AND NOT EXISTS (
                       SELECT 1 FROM conversation_manifest_pins
                       WHERE conversation_manifest_pins.isolation_domain =
                                 conversation_manifest_nodes.isolation_domain
                         AND conversation_manifest_pins.owner_user_id =
                                 conversation_manifest_nodes.owner_user_id
                         AND conversation_manifest_pins.parent_session_id =
                                 conversation_manifest_nodes.session_id
                         AND conversation_manifest_pins.parent_branch_id =
                                 conversation_manifest_nodes.branch_id
                         AND (
                             conversation_manifest_pins.pin_state IN ('prepared', 'active')
                             OR (
                                 conversation_manifest_pins.pin_state = 'grace'
                                 AND conversation_manifest_pins.grace_expires_at_ms > ?
                             )
                         )
                   )
             ORDER BY created_at ASC LIMIT ?",
        )
        .bind(now)
        .bind(i64::from(limit))
        .execute(&mut *tx)
        .await
        .map_err(|source| database_error("collect_orphan_manifests", source))?;
        tx.commit()
            .await
            .map_err(|source| database_error("commit_collect_orphan_manifests", source))?;
        connection.release();
        Ok(result.rows_affected())
    }

    /// Remove fork metadata bottom-up after its child session is deleted.
    ///
    /// An ancestor pin is deliberately retained while a live descendant fork
    /// still references that lineage. Repeated bounded passes eventually
    /// release a deleted chain without ever breaking an active descendant.
    pub async fn collect_orphaned_fork_records(
        &self,
        limit: u32,
    ) -> Result<u64, SessionForkCoordinatorError> {
        if limit == 0 || limit > 10_000 {
            return Err(SessionForkCoordinatorError::Invalid(
                "cleanup limit must be between 1 and 10000".into(),
            ));
        }
        let mut connection = CancellationSafePoolConnection::acquire(self.pool.get())
            .await
            .map_err(|source| database_error("acquire_collect_orphan_forks", source))?;
        let mut tx = connection
            .begin()
            .await
            .map_err(|source| database_error("begin_collect_orphan_forks", source))?;
        let rows = sqlx::query(
            "SELECT isolation_domain, owner_user_id, fork_id
             FROM session_forks
             WHERE NOT EXISTS (
                       SELECT 1 FROM agent_sessions
                       WHERE agent_sessions.user_id = session_forks.owner_user_id
                         AND agent_sessions.session_id = session_forks.child_session_id
                   )
               AND (session_forks.state <> 'aborted'
                    OR JSON_EXTRACT(session_forks.manifest_json, '$.provider_owner') IS NULL
                    OR NOT EXISTS (
                       SELECT 1 FROM agent_sessions parent
                       WHERE parent.user_id = session_forks.owner_user_id
                         AND parent.session_id = session_forks.parent_session_id
                   ))
               AND NOT EXISTS (
                       SELECT 1 FROM session_forks descendants
                       WHERE descendants.isolation_domain =
                                 session_forks.isolation_domain
                         AND descendants.owner_user_id = session_forks.owner_user_id
                         AND descendants.parent_session_id =
                                 session_forks.child_session_id
                         AND descendants.parent_branch_id =
                                 session_forks.child_branch_id
                         AND descendants.state IN ('prepared', 'active')
                   )
             ORDER BY updated_at ASC, fork_id ASC LIMIT ? FOR UPDATE",
        )
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(|source| database_error("load_orphan_forks", source))?;
        for row in &rows {
            let isolation_domain = row
                .try_get::<String, _>("isolation_domain")
                .map_err(|source| database_error("decode_orphan_fork", source))?;
            let owner_user_id = row
                .try_get::<String, _>("owner_user_id")
                .map_err(|source| database_error("decode_orphan_fork", source))?;
            let fork_id = row
                .try_get::<String, _>("fork_id")
                .map_err(|source| database_error("decode_orphan_fork", source))?;
            for (operation, sql) in [
                (
                    "delete_orphan_fork_pin",
                    "DELETE FROM conversation_manifest_pins
                     WHERE isolation_domain = ? AND owner_user_id = ? AND pin_id = ?",
                ),
                (
                    "delete_orphan_fork",
                    "DELETE FROM session_forks
                     WHERE isolation_domain = ? AND owner_user_id = ? AND fork_id = ?",
                ),
            ] {
                sqlx::query(sql)
                    .bind(&isolation_domain)
                    .bind(&owner_user_id)
                    .bind(&fork_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(|source| database_error(operation, source))?;
            }
        }
        tx.commit()
            .await
            .map_err(|source| database_error("commit_collect_orphan_forks", source))?;
        connection.release();
        u64::try_from(rows.len())
            .map_err(|_| SessionForkCoordinatorError::Invalid("cleanup count overflow".into()))
    }
}

fn validate_prepare_request(
    request: &PrepareSessionForkV1,
) -> Result<(), SessionForkCoordinatorError> {
    request
        .parent_key
        .validate()
        .map_err(|error| SessionForkCoordinatorError::Invalid(error.to_string()))?;
    request
        .child_key
        .validate()
        .map_err(|error| SessionForkCoordinatorError::Invalid(error.to_string()))?;
    validate_text(
        "idempotency key",
        &request.idempotency_key,
        MAX_IDEMPOTENCY_BYTES,
    )?;
    validate_text("reason", &request.reason, SESSION_FORK_REASON_MAX_BYTES)?;
    if request.parent_key.isolation_domain != request.child_key.isolation_domain
        || request.parent_key.owner_user_id != request.child_key.owner_user_id
        || request.parent_key == request.child_key
        || request.parent_key.session_id.len() > 64
        || request.child_key.session_id.len() > 64
        || !request
            .parent_key
            .validates_cursor(&request.expected_parent_cursor)
    {
        return Err(SessionForkCoordinatorError::Invalid(
            "parent, child, and expected cursor coordinates do not match".into(),
        ));
    }
    let conversation = request
        .dimensions
        .iter()
        .find(|evidence| evidence.dimension == ForkBasisDimensionV1::Conversation)
        .ok_or_else(|| {
            SessionForkCoordinatorError::Invalid("conversation fork evidence is missing".into())
        })?;
    if conversation.disposition != ForkDimensionDispositionV1::SharedPrefix
        || conversation.source_cursor.as_ref() != Some(&request.expected_parent_cursor)
        || conversation.evidence_digest.as_deref()
            != Some(request.expected_parent_cursor.canonical_root_hash.as_str())
    {
        return Err(SessionForkCoordinatorError::Invalid(
            "conversation evidence must bind the exact shared parent prefix".into(),
        ));
    }
    for evidence in &request.dimensions {
        if evidence
            .source_cursor
            .as_ref()
            .is_some_and(|cursor| cursor != &request.expected_parent_cursor)
            || (evidence.disposition != ForkDimensionDispositionV1::Gap
                && evidence.evidence_digest.is_none())
        {
            return Err(SessionForkCoordinatorError::Invalid(
                "fork dimension evidence is not bound to the expected parent cursor".into(),
            ));
        }
    }
    Ok(())
}

pub fn authorize_manifest_provider(
    manifest: &SessionForkManifestV1,
    required: &crate::runs::ProviderRunOwner,
) -> Result<(), SessionForkCoordinatorError> {
    if manifest.provider_owner.as_ref() == Some(required) {
        Ok(())
    } else {
        Err(SessionForkCoordinatorError::Forbidden)
    }
}

pub(crate) fn legacy_moi_session_namespace(user_id: &str) -> bool {
    user_id.starts_with("external_authorized:moi:")
}

fn provider_session_namespace(user_id: &str) -> bool {
    user_id.starts_with("provider_authorized:") || legacy_moi_session_namespace(user_id)
}

fn verified_memory_owner(
    row: &sqlx::mysql::MySqlRow,
    user_id: &str,
    session_id: &str,
    encryptor: &crate::auth::FernetTokenEncryptor,
) -> Result<Option<crate::runs::ProviderRunOwner>, SessionForkCoordinatorError> {
    let proof: Option<String> = row
        .try_get("memory_proof")
        .map_err(|source| database_error("decode_memory_session_scope", source))?;
    let Some(proof) = proof else { return Ok(None) };
    let raw_owner: Option<String> = row
        .try_get("scope_owner")
        .map_err(|source| database_error("decode_memory_session_scope", source))?;
    let Some(raw_owner) = raw_owner else {
        return Ok(None);
    };
    let owner: crate::runs::ProviderRunOwner =
        serde_json::from_str(&raw_owner).map_err(|_| SessionForkCoordinatorError::Forbidden)?;
    if !encryptor.verify_provider_memory_scope(
        user_id,
        session_id,
        &owner.provider_id,
        &owner.provider_scope_id,
        &proof,
    ) {
        return Err(SessionForkCoordinatorError::Forbidden);
    }
    Ok(Some(owner))
}

// Both the recovered worker and interactive admission must verify the same
// retained owner and memory proof. Only the latter also has a caller to match.
const MEMORY_OWNER_PROJECTION: &str = "CAST(JSON_EXTRACT(s.`metadata`, '$.__astra_provider_scope_owner_v1') AS CHAR) AS scope_owner,
    JSON_UNQUOTE(JSON_EXTRACT(s.`metadata`, '$.__astra_provider_memory_scope_proof_v1')) AS memory_proof";

pub async fn authorize_existing_provider_memory_session(
    executor: impl sqlx::Executor<'_, Database = MySql>,
    user_id: &str,
    session_id: &str,
    owner: &crate::runs::ProviderRunOwner,
    encryptor: &crate::auth::FernetTokenEncryptor,
) -> Result<(), SessionForkCoordinatorError> {
    let mut query = sqlx::QueryBuilder::<MySql>::new("SELECT ");
    push_provider_session_scope(&mut query, user_id, session_id);
    query
        .push(", ")
        .push(MEMORY_OWNER_PROJECTION)
        .push(" FROM agent_sessions s WHERE s.user_id = ")
        .push_bind(user_id)
        .push(" AND s.session_id = ")
        .push_bind(session_id)
        .push(" AND s.delete_requested_at IS NULL AND s.status <> 'deleting'");
    let row = query
        .build()
        .fetch_optional(executor)
        .await
        .map_err(|source| database_error("load_memory_session_scope", source))?
        .ok_or(SessionForkCoordinatorError::NotFound)?;
    let facts = ProviderSessionScopeFacts::from_row(&row, user_id, session_id)
        .map_err(|source| database_error("decode_memory_session_scope", source))?;
    facts.authorize(
        Some(owner),
        Some(encryptor),
        ProviderSessionScopeRequirement::BoundConversation,
    )?;
    if verified_memory_owner(&row, user_id, session_id, encryptor)?.as_ref() != Some(owner) {
        return Err(SessionForkCoordinatorError::Forbidden);
    }
    Ok(())
}

/// Read the immutable provider binding used by memory recovery and tools.
/// This is identity evidence only; every memory operation still resolves IAM.
pub(crate) async fn retained_provider_session_owner<'e, E>(
    executor: E,
    user_id: &str,
    session_id: &str,
    encryptor: &crate::auth::FernetTokenEncryptor,
) -> Result<Option<crate::runs::ProviderRunOwner>, SessionForkCoordinatorError>
where
    E: sqlx::Executor<'e, Database = MySql>,
{
    let key = SessionKeyV1::owner_session("server", user_id, session_id, "main");
    let mut query = sqlx::QueryBuilder::<MySql>::new("SELECT ");
    query.push(MEMORY_OWNER_PROJECTION)
        .push(", CAST(f.manifest_json AS CHAR) AS scope_manifest FROM agent_sessions s LEFT JOIN session_forks f ON f.isolation_domain = ")
        .push_bind(&key.isolation_domain)
        .push(" AND f.owner_user_id = s.user_id AND f.child_session_id = s.session_id AND f.child_branch_id = ")
        .push_bind(&key.branch_id)
        .push(" WHERE s.user_id = ").push_bind(user_id)
        .push(" AND s.session_id = ").push_bind(session_id)
        .push(" AND s.delete_requested_at IS NULL AND s.status <> 'deleting'");
    let row = query
        .build()
        .fetch_optional(executor)
        .await
        .map_err(|source| database_error("load_memory_session_scope", source))?;
    let Some(row) = row else { return Ok(None) };
    let Some(owner) = verified_memory_owner(&row, user_id, session_id, encryptor)? else {
        return Ok(None);
    };
    let raw_manifest: Option<String> = row
        .try_get("scope_manifest")
        .map_err(|source| database_error("decode_memory_session_scope", source))?;
    if let Some(raw) = raw_manifest {
        let manifest: SessionForkManifestV1 =
            serde_json::from_str(&raw).map_err(|_| SessionForkCoordinatorError::Forbidden)?;
        validate_stored_manifest(&manifest, &manifest.parent_key)?;
        if manifest.child_key != key
            || manifest.state != SessionForkStateV1::Active
            || manifest.provider_owner.as_ref() != Some(&owner)
        {
            return Err(SessionForkCoordinatorError::Forbidden);
        }
    }
    Ok(Some(owner))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderSessionScopeRequirement {
    ExistingConversation,
    BoundConversation,
}

/// Common Run admission, including replay. Forks use their retained manifest;
/// new provider Sessions use their server-authenticated scope proof. Existing
/// unbound ordinary conversations retain their previous chat contract, but
/// cannot become a source for a new provider fork.
pub async fn authorize_provider_fork_session<'e, E>(
    executor: E,
    user_id: &str,
    session_id: &str,
    required: Option<&crate::runs::ProviderRunOwner>,
    encryptor: Option<&crate::auth::FernetTokenEncryptor>,
    requirement: ProviderSessionScopeRequirement,
) -> Result<(), SessionForkCoordinatorError>
where
    E: sqlx::Executor<'e, Database = MySql>,
{
    authorize_provider_session_scope(
        executor,
        user_id,
        session_id,
        required,
        encryptor,
        requirement,
        false,
    )
    .await
}

pub async fn authorize_existing_provider_session(
    executor: impl sqlx::Executor<'_, Database = MySql>,
    user_id: &str,
    session_id: &str,
    owner: &crate::runs::ProviderRunOwner,
    encryptor: Option<&crate::auth::FernetTokenEncryptor>,
) -> Result<(), SessionForkCoordinatorError> {
    authorize_provider_session_scope(
        executor,
        user_id,
        session_id,
        Some(owner),
        encryptor,
        ProviderSessionScopeRequirement::BoundConversation,
        true,
    )
    .await
}

async fn authorize_provider_session_scope(
    executor: impl sqlx::Executor<'_, Database = MySql>,
    user_id: &str,
    session_id: &str,
    required: Option<&crate::runs::ProviderRunOwner>,
    encryptor: Option<&crate::auth::FernetTokenEncryptor>,
    requirement: ProviderSessionScopeRequirement,
    require_existing_session: bool,
) -> Result<(), SessionForkCoordinatorError> {
    // Local identities cannot address request-signed provider Sessions. Their
    // ordinary admission already validates Session ownership and lifecycle.
    if required.is_none() && !provider_session_namespace(user_id) {
        return Ok(());
    }
    let mut query = sqlx::QueryBuilder::<MySql>::new("SELECT ");
    push_provider_session_scope(&mut query, user_id, session_id);
    query
        .push(" FROM agent_sessions WHERE user_id = ")
        .push_bind(user_id)
        .push(" AND session_id = ")
        .push_bind(session_id)
        .push(" AND (NOT ")
        .push_bind(require_existing_session)
        .push(" OR delete_requested_at IS NULL)");
    let row = query
        .build()
        .fetch_optional(executor)
        .await
        .map_err(|source| database_error("load_provider_session_scope", source))?;
    let Some(row) = row else {
        if require_existing_session {
            return Err(SessionForkCoordinatorError::NotFound);
        }
        if legacy_moi_session_namespace(user_id) {
            return Ok(());
        }
        return if required.is_some() || provider_session_namespace(user_id) {
            Err(SessionForkCoordinatorError::Forbidden)
        } else {
            Ok(())
        };
    };
    let facts = ProviderSessionScopeFacts::from_row(&row, user_id, session_id)
        .map_err(|source| database_error("decode_provider_session_scope", source))?;
    facts.authorize(required, encryptor, requirement)
}

/// Project the same authority evidence into the owned Session read and its
/// transaction-locked reread. The manifest lookup uses the exact fork key.
pub(crate) fn push_provider_session_scope(
    query: &mut sqlx::QueryBuilder<MySql>,
    user_id: &str,
    session_id: &str,
) {
    query.push("JSON_EXTRACT(`metadata`, '$.__astra_provider_scope_proof_v1') IS NOT NULL AS has_scope_binding,
                JSON_EXTRACT(`metadata`, '$.__astra_provider_memory_scope_proof_v1') IS NOT NULL AS has_memory_scope_binding,
                JSON_EXTRACT(`metadata`, '$.fork_id') IS NOT NULL AS has_fork_metadata,
                CASE WHEN OCTET_LENGTH(JSON_UNQUOTE(JSON_EXTRACT(`metadata`, '$.__astra_provider_scope_proof_v1'))) = 43
                     THEN JSON_UNQUOTE(JSON_EXTRACT(`metadata`, '$.__astra_provider_scope_proof_v1'))
                     ELSE NULL END AS scope_proof, ");
    let legacy = legacy_moi_session_namespace(user_id);
    if legacy {
        query.push("CASE WHEN JSON_EXTRACT(`metadata`, '$.__astra_provider_memory_scope_proof_v1') IS NOT NULL THEN ");
    }
    query
        .push(
            "(SELECT CAST(f.manifest_json AS CHAR) FROM session_forks f
                 WHERE f.isolation_domain = 'server' AND f.owner_user_id = ",
        )
        .push_bind(user_id.to_owned())
        .push(" AND f.child_session_id = ")
        .push_bind(session_id.to_owned())
        .push(" AND f.child_branch_id = 'main')");
    if legacy {
        query.push(" END");
    }
    query.push(" AS scope_manifest");
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ProviderSessionScopeFacts {
    user_id: String,
    session_id: String,
    has_memory_scope_binding: bool,
    has_scope_binding: bool,
    has_fork_metadata: bool,
    scope_proof: Option<String>,
    scope_manifest: Option<String>,
}

impl ProviderSessionScopeFacts {
    pub(crate) fn from_row(
        row: &sqlx::mysql::MySqlRow,
        user_id: &str,
        session_id: &str,
    ) -> Result<Self, sqlx::Error> {
        Ok(Self {
            user_id: user_id.to_owned(),
            session_id: session_id.to_owned(),
            has_memory_scope_binding: row.try_get("has_memory_scope_binding")?,
            has_scope_binding: row.try_get("has_scope_binding")?,
            has_fork_metadata: row.try_get("has_fork_metadata")?,
            scope_proof: row.try_get("scope_proof")?,
            scope_manifest: row.try_get("scope_manifest")?,
        })
    }

    pub(crate) fn belongs_to(&self, user_id: &str, session_id: &str) -> bool {
        self.user_id == user_id && self.session_id == session_id
    }

    pub(crate) fn authorize(
        &self,
        required: Option<&crate::runs::ProviderRunOwner>,
        encryptor: Option<&crate::auth::FernetTokenEncryptor>,
        requirement: ProviderSessionScopeRequirement,
    ) -> Result<(), SessionForkCoordinatorError> {
        let user_id = self.user_id.as_str();
        let session_id = self.session_id.as_str();
        if legacy_moi_session_namespace(user_id) && !self.has_memory_scope_binding {
            return Ok(());
        }
        let Some(raw_manifest) = self.scope_manifest.as_deref() else {
            let Some(owner) = required else {
                return if provider_session_namespace(user_id) {
                    Err(SessionForkCoordinatorError::Forbidden)
                } else {
                    Ok(())
                };
            };
            if !self.has_scope_binding
                && !self.has_fork_metadata
                && !self.has_memory_scope_binding
                && requirement == ProviderSessionScopeRequirement::ExistingConversation
            {
                return Ok(());
            }
            return if self.scope_proof.as_deref().zip(encryptor).is_some_and(
                |(proof, encryptor)| {
                    encryptor.verify_provider_session_scope(
                        user_id,
                        session_id,
                        &owner.provider_id,
                        &owner.provider_scope_id,
                        proof,
                    )
                },
            ) {
                Ok(())
            } else {
                Err(SessionForkCoordinatorError::Forbidden)
            };
        };
        let manifest: SessionForkManifestV1 = serde_json::from_str(raw_manifest)
            .map_err(|error| SessionForkCoordinatorError::NeedsRepair(error.to_string()))?;
        validate_stored_manifest(&manifest, &manifest.parent_key)?;
        if manifest.child_key != SessionKeyV1::owner_session("server", user_id, session_id, "main")
        {
            return Err(SessionForkCoordinatorError::Forbidden);
        }
        if let Some(owner) = manifest.provider_owner.as_ref() {
            if required != Some(owner) || manifest.state != SessionForkStateV1::Active {
                return Err(SessionForkCoordinatorError::Forbidden);
            }
        } else if required.is_some() || provider_session_namespace(user_id) {
            // A provider fork without retained scope cannot be claimed by the
            // first request, regardless of which provider credential was used.
            return Err(SessionForkCoordinatorError::Forbidden);
        }
        Ok(())
    }
}

async fn insert_fork_child_session(
    tx: &mut Transaction<'_, MySql>,
    manifest: &SessionForkManifestV1,
    encryptor: Option<&crate::auth::FernetTokenEncryptor>,
) -> Result<(), SessionForkCoordinatorError> {
    let mut metadata = serde_json::json!({
        "fork_id": manifest.fork_id,
        "fork_parent_session_id": manifest.parent_key.session_id,
        "fork_parent_branch_id": manifest.parent_key.branch_id,
        "fork_parent_manifest_root": manifest.parent_head.latest_manifest_root,
    });
    if let (Some(required), Some(encryptor)) = (manifest.provider_owner.as_ref(), encryptor)
        && let Some(owner) = retained_provider_session_owner(
            &mut **tx,
            &manifest.parent_key.owner_user_id,
            &manifest.parent_key.session_id,
            encryptor,
        )
        .await?
    {
        if &owner != required {
            return Err(SessionForkCoordinatorError::Forbidden);
        }
        // Retain identity only after proving the parent's workspace boundary.
        // Legacy manifests alone cannot authorize historical memory extraction.
        metadata[crate::auth::session::PROVIDER_SCOPE_OWNER_KEY] =
            serde_json::to_value(&owner).map_err(|_| SessionForkCoordinatorError::Forbidden)?;
        metadata[crate::auth::session::PROVIDER_SCOPE_PROOF_KEY] =
            serde_json::Value::String(encryptor.sign_provider_session_scope(
                &manifest.child_key.owner_user_id,
                &manifest.child_key.session_id,
                &owner.provider_id,
                &owner.provider_scope_id,
            ));
        metadata[crate::auth::session::PROVIDER_MEMORY_SCOPE_PROOF_KEY] =
            serde_json::Value::String(encryptor.sign_provider_memory_scope(
                &manifest.child_key.owner_user_id,
                &manifest.child_key.session_id,
                &owner.provider_id,
                &owner.provider_scope_id,
            ));
    }
    let result = sqlx::query(
        "INSERT IGNORE INTO agent_sessions
         (session_id, user_id, agent_id, title, status, event_count, metadata,
          project_id, project_retention_policy, config_version_id,
          created_at, updated_at, last_active_at)
         SELECT ?, user_id, agent_id, CONCAT(COALESCE(title, 'Session'), ' (fork)'),
                'active', 0, ?, project_id, project_retention_policy, config_version_id,
                NOW(6), NOW(6), NOW(6)
         FROM agent_sessions
         WHERE user_id = ? AND session_id = ?",
    )
    .bind(&manifest.child_key.session_id)
    .bind(to_json("fork_session_metadata", &metadata)?)
    .bind(&manifest.parent_key.owner_user_id)
    .bind(&manifest.parent_key.session_id)
    .execute(&mut **tx)
    .await
    .map_err(|source| database_error("insert_fork_child_session", source))?;
    if result.rows_affected() != 1 {
        return Err(SessionForkCoordinatorError::Conflict);
    }
    Ok(())
}

async fn lock_parent_head(
    tx: &mut Transaction<'_, MySql>,
    request: &PrepareSessionForkV1,
) -> Result<astra_turn_types::SessionContextHeadV1, SessionForkCoordinatorError> {
    let row = sqlx::query(
        "SELECT head_json FROM session_context_heads
         WHERE isolation_domain = ? AND owner_user_id = ?
           AND session_id = ? AND branch_id = ? FOR UPDATE",
    )
    .bind(&request.parent_key.isolation_domain)
    .bind(&request.parent_key.owner_user_id)
    .bind(&request.parent_key.session_id)
    .bind(&request.parent_key.branch_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|source| database_error("lock_fork_parent_head", source))?
    .ok_or(SessionForkCoordinatorError::NotFound)?;
    let current_head: astra_turn_types::SessionContextHeadV1 =
        decode_json_row(&row, "head_json", "parent_head")?;
    if current_head.key != request.parent_key {
        return Err(SessionForkCoordinatorError::NeedsRepair(
            "parent context head escaped its owner scope".into(),
        ));
    }
    if current_head.cursor == request.expected_parent_cursor {
        return Ok(current_head);
    }
    let retained = sqlx::query(
        "SELECT manifest_json, total_canonical_bytes, total_message_count
         FROM conversation_manifest_nodes
         WHERE isolation_domain = ? AND owner_user_id = ?
           AND session_id = ? AND branch_id = ?
           AND compaction_generation = ? AND conversation_seq = ? AND manifest_root = ?
           AND reachable = 1 FOR UPDATE",
    )
    .bind(&request.parent_key.isolation_domain)
    .bind(&request.parent_key.owner_user_id)
    .bind(&request.parent_key.session_id)
    .bind(&request.parent_key.branch_id)
    .bind(
        i64::try_from(request.expected_parent_cursor.compaction_generation).map_err(|_| {
            SessionForkCoordinatorError::Invalid(
                "fork generation exceeds durable integer range".into(),
            )
        })?,
    )
    .bind(
        i64::try_from(request.expected_parent_cursor.conversation_seq).map_err(|_| {
            SessionForkCoordinatorError::Invalid(
                "fork sequence exceeds durable integer range".into(),
            )
        })?,
    )
    .bind(&request.expected_parent_cursor.canonical_root_hash)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|source| database_error("lock_retained_fork_parent", source))?
    .ok_or(SessionForkCoordinatorError::Conflict)?;
    let node: astra_turn_types::ContextManifestNodeV1 =
        decode_json_row(&retained, "manifest_json", "retained_parent_manifest")?;
    node.validate()
        .map_err(|error| SessionForkCoordinatorError::NeedsRepair(error.to_string()))?;
    if node.key != request.parent_key || node.cursor() != request.expected_parent_cursor {
        return Err(SessionForkCoordinatorError::Conflict);
    }
    let total_canonical_bytes =
        database_u64(&retained, "total_canonical_bytes", "retained parent bytes")?;
    let total_message_count =
        database_u64(&retained, "total_message_count", "retained parent messages")?;
    Ok(astra_turn_types::SessionContextHeadV1 {
        schema_version: astra_turn_types::SESSION_COORDINATION_SCHEMA_VERSION,
        key: request.parent_key.clone(),
        cursor: request.expected_parent_cursor.clone(),
        latest_manifest_root: request.expected_parent_cursor.canonical_root_hash.clone(),
        total_canonical_bytes,
        total_message_count,
        writer_epoch: current_head.writer_epoch,
    })
}

async fn ensure_child_is_empty(
    tx: &mut Transaction<'_, MySql>,
    child_key: &SessionKeyV1,
) -> Result<(), SessionForkCoordinatorError> {
    let context_row = sqlx::query(
        "SELECT head_json, fork_base_json, active_writer_json, active_reservation_json
         FROM session_context_heads
         WHERE isolation_domain = ? AND owner_user_id = ?
           AND session_id = ? AND branch_id = ? FOR UPDATE",
    )
    .bind(&child_key.isolation_domain)
    .bind(&child_key.owner_user_id)
    .bind(&child_key.session_id)
    .bind(&child_key.branch_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|source| database_error("lock_fork_child_head", source))?;
    if context_row.is_some_and(|row| {
        [
            "head_json",
            "fork_base_json",
            "active_writer_json",
            "active_reservation_json",
        ]
        .into_iter()
        .any(|column| {
            row.try_get::<Option<String>, _>(column)
                .ok()
                .flatten()
                .is_some()
        })
    }) {
        return Err(SessionForkCoordinatorError::Conflict);
    }
    let existing = sqlx::query(
        "SELECT fork_id FROM session_forks
         WHERE isolation_domain = ? AND owner_user_id = ?
           AND child_session_id = ? AND child_branch_id = ? FOR UPDATE",
    )
    .bind(&child_key.isolation_domain)
    .bind(&child_key.owner_user_id)
    .bind(&child_key.session_id)
    .bind(&child_key.branch_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|source| database_error("lock_existing_child_fork", source))?;
    if existing.is_some() {
        return Err(SessionForkCoordinatorError::Conflict);
    }
    Ok(())
}

async fn lock_fork(
    tx: &mut Transaction<'_, MySql>,
    parent_key: &SessionKeyV1,
    fork_id: &str,
) -> Result<sqlx::mysql::MySqlRow, SessionForkCoordinatorError> {
    sqlx::query(
        "SELECT manifest_json FROM session_forks
         WHERE isolation_domain = ? AND owner_user_id = ? AND fork_id = ?
           AND parent_session_id = ? AND parent_branch_id = ? FOR UPDATE",
    )
    .bind(&parent_key.isolation_domain)
    .bind(&parent_key.owner_user_id)
    .bind(fork_id)
    .bind(&parent_key.session_id)
    .bind(&parent_key.branch_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|source| database_error("lock_fork", source))?
    .ok_or(SessionForkCoordinatorError::NotFound)
}

fn validate_key_and_id(
    key: &SessionKeyV1,
    fork_id: &str,
) -> Result<(), SessionForkCoordinatorError> {
    key.validate()
        .map_err(|error| SessionForkCoordinatorError::Invalid(error.to_string()))?;
    validate_text("fork id", fork_id, 128)
}

fn validate_stored_manifest(
    manifest: &SessionForkManifestV1,
    parent_key: &SessionKeyV1,
) -> Result<(), SessionForkCoordinatorError> {
    manifest
        .validate()
        .map_err(|error| SessionForkCoordinatorError::NeedsRepair(error.to_string()))?;
    if &manifest.parent_key != parent_key {
        return Err(SessionForkCoordinatorError::NeedsRepair(
            "stored fork parent key does not match lookup scope".into(),
        ));
    }
    Ok(())
}

fn validate_text(
    field: &str,
    value: &str,
    maximum: usize,
) -> Result<(), SessionForkCoordinatorError> {
    if value.trim().is_empty() || value.len() > maximum || value.chars().any(char::is_control) {
        Err(SessionForkCoordinatorError::Invalid(format!(
            "{field} is invalid"
        )))
    } else {
        Ok(())
    }
}

fn validate_duration(
    duration: Duration,
    maximum: Duration,
    field: &str,
) -> Result<(), SessionForkCoordinatorError> {
    if duration.is_zero() || duration > maximum {
        Err(SessionForkCoordinatorError::Invalid(format!(
            "{field} is outside the supported range"
        )))
    } else {
        Ok(())
    }
}

fn checked_expiry(now: i64, duration: Duration) -> Result<i64, SessionForkCoordinatorError> {
    let millis = i64::try_from(duration.as_millis())
        .map_err(|_| SessionForkCoordinatorError::Invalid("duration exceeds i64".into()))?;
    now.checked_add(millis)
        .ok_or_else(|| SessionForkCoordinatorError::Invalid("deadline overflow".into()))
}

async fn database_now_ms(
    tx: &mut Transaction<'_, MySql>,
) -> Result<i64, SessionForkCoordinatorError> {
    crate::db_row::database_now_unix_ms(tx)
        .await
        .map_err(|source| database_error("load_fork_time", source))
}

fn stable_hash<T: Serialize>(
    domain: &[u8],
    value: &T,
) -> Result<String, SessionForkCoordinatorError> {
    let mut digest = Sha256::new();
    digest.update(domain);
    let bytes = serde_json::to_vec(value).map_err(|source| SessionForkCoordinatorError::Json {
        entity: "request_hash",
        source,
    })?;
    digest.update((bytes.len() as u64).to_be_bytes());
    digest.update(bytes);
    Ok(format!("{:x}", digest.finalize()))
}

fn identity_hash(operation: &str, value: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"astra.session-fork-idempotency.v1\0");
    digest.update((operation.len() as u64).to_be_bytes());
    digest.update(operation.as_bytes());
    digest.update((value.len() as u64).to_be_bytes());
    digest.update(value.as_bytes());
    format!("{:x}", digest.finalize())
}

fn verify_request_hash(
    row: &sqlx::mysql::MySqlRow,
    expected: &str,
) -> Result<(), SessionForkCoordinatorError> {
    let stored: String = row
        .try_get("request_hash")
        .map_err(|source| database_error("decode_request_hash", source))?;
    if stored != expected {
        return Err(SessionForkCoordinatorError::IdempotencyMismatch);
    }
    Ok(())
}

fn decode_json_row<T: DeserializeOwned>(
    row: &sqlx::mysql::MySqlRow,
    column: &'static str,
    entity: &'static str,
) -> Result<T, SessionForkCoordinatorError> {
    let json: Option<String> = row
        .try_get(column)
        .map_err(|source| database_error("decode_fork_row", source))?;
    let json = json.ok_or_else(|| {
        SessionForkCoordinatorError::NeedsRepair(format!("{entity} JSON is missing"))
    })?;
    serde_json::from_str(&json)
        .map_err(|source| SessionForkCoordinatorError::Json { entity, source })
}

fn to_json<T: Serialize>(
    entity: &'static str,
    value: &T,
) -> Result<String, SessionForkCoordinatorError> {
    serde_json::to_string(value)
        .map_err(|source| SessionForkCoordinatorError::Json { entity, source })
}

fn database_u64(
    row: &sqlx::mysql::MySqlRow,
    column: &'static str,
    field: &str,
) -> Result<u64, SessionForkCoordinatorError> {
    let value = row
        .try_get::<i64, _>(column)
        .map_err(|source| database_error("decode_fork_integer", source))?;
    u64::try_from(value)
        .map_err(|_| SessionForkCoordinatorError::NeedsRepair(format!("{field} is negative")))
}

fn database_error(operation: &'static str, source: sqlx::Error) -> SessionForkCoordinatorError {
    SessionForkCoordinatorError::Database { operation, source }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use astra_turn_types::{
        ActorKindV1, AuthorityEpochsV1, CANONICAL_TURN_DELTA_SCHEMA_VERSION, CanonicalTurnDeltaV1,
        CoordinatorMutationV1, SessionSurfaceV1,
    };
    use serde_json::json;
    use tokio::sync::OnceCell;

    use super::*;
    use crate::{DatabaseSessionContextCoordinator, ReserveTurnOutcome, SessionContextCoordinator};

    #[test]
    fn partial_memory_binding_cannot_use_legacy_chat_admission() {
        let mut facts = ProviderSessionScopeFacts {
            user_id: "external_authorized:moi:example".into(),
            session_id: "session".into(),
            has_memory_scope_binding: false,
            has_scope_binding: false,
            has_fork_metadata: false,
            scope_proof: None,
            scope_manifest: None,
        };
        let owner = crate::runs::ProviderRunOwner {
            provider_id: "moi".into(),
            provider_scope_id: "workspace".into(),
        };
        let requirement = ProviderSessionScopeRequirement::ExistingConversation;
        assert!(facts.authorize(Some(&owner), None, requirement).is_ok());
        facts.has_memory_scope_binding = true;
        assert!(matches!(
            facts.authorize(Some(&owner), None, requirement),
            Err(SessionForkCoordinatorError::Forbidden)
        ));
    }

    static FORK_SCHEMA: OnceCell<()> = OnceCell::const_new();

    async fn setup_fork_db_it() -> SharedPool {
        assert_eq!(
            std::env::var("ASTRA_TEST_DB_IT").as_deref(),
            Ok("1"),
            "set ASTRA_TEST_DB_IT=1 for ignored integration tests"
        );
        let settings = astra_core::MatrixOneSettings::from_env();
        FORK_SCHEMA
            .get_or_init(|| async {
                let catalog = std::env::var("ASTRA_DATABASE_BOOTSTRAP_CATALOG")
                    .unwrap_or_else(|_| "mysql".to_owned());
                crate::storage::ensure_core_schema(&settings, &catalog)
                    .await
                    .expect("ensure core schema");
            })
            .await;
        SharedPool::new(&settings).await.expect("shared pool")
    }

    fn actor(owner: &str, identity: &str) -> ActorContextV1 {
        ActorContextV1::owner_user(
            owner,
            identity,
            ActorKindV1::Cli,
            SessionSurfaceV1::Cli,
            Some(format!("device-{identity}")),
            AuthorityEpochsV1::default(),
        )
    }

    fn dimensions(cursor: &SessionCursorV1) -> Vec<ForkDimensionEvidenceV1> {
        [
            ForkBasisDimensionV1::Conversation,
            ForkBasisDimensionV1::TaskBoard,
            ForkBasisDimensionV1::Checkpoint,
            ForkBasisDimensionV1::Workspace,
            ForkBasisDimensionV1::Artifacts,
        ]
        .into_iter()
        .map(|dimension| {
            let conversation = dimension == ForkBasisDimensionV1::Conversation;
            ForkDimensionEvidenceV1 {
                dimension,
                disposition: if conversation {
                    ForkDimensionDispositionV1::SharedPrefix
                } else {
                    ForkDimensionDispositionV1::Gap
                },
                source_cursor: conversation.then(|| cursor.clone()),
                evidence_digest: conversation.then(|| cursor.canonical_root_hash.clone()),
                detail: (!conversation).then(|| "not present in the fixture".into()),
            }
        })
        .collect()
    }

    fn delta(turn: u32) -> CanonicalTurnDeltaV1 {
        CanonicalTurnDeltaV1 {
            schema_version: CANONICAL_TURN_DELTA_SCHEMA_VERSION,
            completed_turn: turn,
            journal_event_seq: u64::from(turn),
            conversation_seq: u64::from(turn),
            compaction_generation: 0,
            config_version_id: None,
            mode: astra_turn_types::CanonicalDeltaModeV1::Append,
            logical_segments: vec![vec![
                json!({"role":"user","content":format!("question-{turn}")}),
                json!({"role":"assistant","content":format!("answer-{turn}")}),
            ]],
        }
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn durable_fork_is_atomic_owner_isolated_and_does_not_copy_history() {
        let pool = setup_fork_db_it().await;
        let suffix = Uuid::new_v4().simple().to_string();
        let owner = format!("fork-owner-{suffix}");
        let parent_key =
            SessionKeyV1::owner_session("fork-it", &owner, format!("parent-{suffix}"), "main");
        let child_key =
            SessionKeyV1::owner_session("fork-it", &owner, format!("child-{suffix}"), "main");
        sqlx::query(
            "INSERT INTO agent_sessions
             (session_id, user_id, title, status, event_count, metadata)
             VALUES (?, ?, 'fork integration parent', 'active', 0, '{}')",
        )
        .bind(&parent_key.session_id)
        .bind(&owner)
        .execute(pool.get())
        .await
        .expect("insert parent session");

        let context: Arc<dyn SessionContextCoordinator> =
            Arc::new(DatabaseSessionContextCoordinator::new(pool.clone()));
        let service = DatabaseSessionForkCoordinator::new(pool.clone(), context.clone());
        let parent_actor = actor(&owner, "parent");
        let parent_lease = match context
            .acquire_writer(
                &parent_key,
                None,
                &parent_actor,
                Duration::from_secs(60),
                "parent-writer",
            )
            .await
            .expect("acquire parent")
        {
            AcquireWriterOutcome::Acquired(lease) => lease,
            other => panic!("unexpected parent acquire {other:?}"),
        };
        let mut cursor = None;
        let mut retained_fork_cursor = None;
        for turn in 1..=3 {
            let reservation = match context
                .reserve_turn(
                    &parent_lease,
                    cursor.as_ref(),
                    Duration::from_secs(30),
                    &format!("parent-reserve-{turn}"),
                    None,
                )
                .await
                .expect("reserve parent")
            {
                ReserveTurnOutcome::Reserved(reservation) => reservation,
                other => panic!("unexpected parent reservation {other:?}"),
            };
            cursor = Some(
                match context
                    .commit_turn(&reservation, delta(turn), &format!("parent-commit-{turn}"))
                    .await
                    .expect("commit parent")
                {
                    CoordinatorMutationV1::Applied { cursor } => cursor,
                    other => panic!("unexpected parent commit {other:?}"),
                },
            );
            if turn == 2 {
                retained_fork_cursor = cursor.clone();
            }
        }
        let current_parent_cursor = cursor.expect("parent cursor");
        let fork_cursor = retained_fork_cursor.expect("retained fork cursor");
        let request = PrepareSessionForkV1 {
            idempotency_key: "prepare-exact".into(),
            parent_key: parent_key.clone(),
            child_key: child_key.clone(),
            expected_parent_cursor: fork_cursor.clone(),
            dimensions: dimensions(&fork_cursor),
            reason: "integration fork".into(),
        };
        let mut cancelled_request = request.clone();
        cancelled_request.idempotency_key = "prepare-then-abort".into();
        cancelled_request.child_key = SessionKeyV1::owner_session(
            "fork-it",
            &owner,
            format!("aborted-child-{suffix}"),
            "main",
        );
        cancelled_request.reason = "inspect the original history".into();
        let cancelled = service
            .prepare(&cancelled_request)
            .await
            .expect("prepare cancellable fork");
        let aborted = service
            .abort(
                &parent_key,
                &cancelled.fork_id,
                Duration::from_secs(60),
                "user cancelled",
            )
            .await
            .expect("abort fork");
        assert_eq!(aborted.prepare_reason, cancelled_request.reason);
        assert_eq!(aborted.status_detail.as_deref(), Some("user cancelled"));
        assert_eq!(
            service.load(&parent_key, &cancelled.fork_id).await.unwrap(),
            aborted
        );
        assert_eq!(
            service
                .abort(
                    &parent_key,
                    &cancelled.fork_id,
                    Duration::from_secs(60),
                    "ignored retry"
                )
                .await
                .unwrap(),
            aborted
        );
        crate::session_lifecycle::hard_delete_session(
            pool.get(),
            &cancelled_request.child_key.session_id,
            &owner,
            None,
        )
        .await
        .expect("delete aborted child");

        let prepared = service.prepare(&request).await.expect("prepare fork");
        assert_eq!(prepared.prepare_reason, request.reason);
        assert!(prepared.status_detail.is_none());
        assert_eq!(
            service.prepare(&request).await.expect("retry prepare"),
            prepared
        );
        assert!(
            context
                .load_head(&child_key)
                .await
                .expect("load prepared child")
                .is_none(),
            "a prepared/partial fork must not expose an activatable child head"
        );
        let child_manifest_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_manifest_nodes
             WHERE isolation_domain = ? AND owner_user_id = ?
               AND session_id = ? AND branch_id = ?",
        )
        .bind(&child_key.isolation_domain)
        .bind(&child_key.owner_user_id)
        .bind(&child_key.session_id)
        .bind(&child_key.branch_id)
        .fetch_one(pool.get())
        .await
        .expect("count prepared child manifests");
        assert_eq!(child_manifest_count, 0);

        let activation = service
            .activate(
                &parent_key,
                &prepared.fork_id,
                &actor(&owner, "child"),
                Duration::from_secs(60),
            )
            .await
            .expect("activate fork");
        assert_eq!(activation.manifest.state, SessionForkStateV1::Active);
        assert_eq!(activation.manifest.prepare_reason, request.reason);
        assert!(activation.manifest.status_detail.is_none());
        let copied_transcript: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM session_transcript_items WHERE user_id = ? AND session_id = ?",
        )
        .bind(&owner)
        .bind(&child_key.session_id)
        .fetch_one(pool.get())
        .await
        .expect("read child transcript");
        assert_eq!(
            copied_transcript, 0,
            "baseline must not copy parent transcript rows"
        );
        let child_manifest_count_after: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_manifest_nodes
             WHERE isolation_domain = ? AND owner_user_id = ?
               AND session_id = ? AND branch_id = ?",
        )
        .bind(&child_key.isolation_domain)
        .bind(&child_key.owner_user_id)
        .bind(&child_key.session_id)
        .bind(&child_key.branch_id)
        .fetch_one(pool.get())
        .await
        .expect("count active child manifests");
        assert_eq!(
            child_manifest_count_after, 0,
            "activation must be O(1) metadata, not an O(history) copy"
        );
        let cold = context
            .load_manifest_delta(&child_key, None)
            .await
            .expect("load child prefix");
        assert_eq!(cold.shared_prefix, Some(prepared.shared_prefix()));
        assert!(cold.missing_nodes.is_empty());
        let pin_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_manifest_pins
             WHERE isolation_domain = ? AND owner_user_id = ?
               AND pin_id = ? AND pin_state = 'active'",
        )
        .bind(&parent_key.isolation_domain)
        .bind(&owner)
        .bind(&prepared.fork_id)
        .fetch_one(pool.get())
        .await
        .expect("count active retention pin");
        assert_eq!(pin_count, 1);

        let grandchild_key =
            SessionKeyV1::owner_session("fork-it", &owner, format!("grandchild-{suffix}"), "main");
        let nested = service
            .prepare(&PrepareSessionForkV1 {
                idempotency_key: "nested-before-append".into(),
                parent_key: child_key.clone(),
                child_key: grandchild_key.clone(),
                expected_parent_cursor: activation.child_head.cursor.clone(),
                dimensions: dimensions(&activation.child_head.cursor),
                reason: "capture an inherited head without copying its body".into(),
            })
            .await
            .expect("prepare nested inherited head");
        let nested = service
            .activate(
                &child_key,
                &nested.fork_id,
                &actor(&owner, "grandchild"),
                Duration::from_secs(60),
            )
            .await
            .expect("activate nested inherited head");

        let child_reservation = match context
            .reserve_turn(
                &activation.writer_lease,
                Some(&activation.child_head.cursor),
                Duration::from_secs(30),
                "child-reserve-3",
                None,
            )
            .await
            .expect("reserve child")
        {
            ReserveTurnOutcome::Reserved(reservation) => reservation,
            other => panic!("unexpected child reservation {other:?}"),
        };
        let child_cursor = match context
            .commit_turn(&child_reservation, delta(3), "child-commit-3")
            .await
            .expect("commit child")
        {
            CoordinatorMutationV1::Applied { cursor } => cursor,
            other => panic!("unexpected child commit {other:?}"),
        };
        let parent_reservation = match context
            .reserve_turn(
                &parent_lease,
                Some(&current_parent_cursor),
                Duration::from_secs(30),
                "parent-reserve-4",
                None,
            )
            .await
            .expect("reserve parent after fork")
        {
            ReserveTurnOutcome::Reserved(reservation) => reservation,
            other => panic!("unexpected parent reservation after fork {other:?}"),
        };
        let parent_cursor = match context
            .commit_turn(&parent_reservation, delta(4), "parent-commit-4")
            .await
            .expect("commit parent after fork")
        {
            CoordinatorMutationV1::Applied { cursor } => cursor,
            other => panic!("unexpected parent commit after fork {other:?}"),
        };
        assert_ne!(
            child_cursor.canonical_root_hash,
            parent_cursor.canonical_root_hash
        );
        let child_materialized = context
            .materialize(
                &context
                    .load_head(&child_key)
                    .await
                    .expect("load child head")
                    .expect("child head"),
            )
            .await
            .expect("materialize child");
        let parent_materialized = context
            .materialize(
                &context
                    .load_head(&parent_key)
                    .await
                    .expect("load parent head")
                    .expect("parent head"),
            )
            .await
            .expect("materialize parent");
        assert_eq!(child_materialized.messages.len(), 6);
        assert_eq!(parent_materialized.messages.len(), 8);

        let appended_grandchild_key = SessionKeyV1::owner_session(
            "fork-it",
            &owner,
            format!("appended-grandchild-{suffix}"),
            "main",
        );
        let appended_nested = service
            .prepare(&PrepareSessionForkV1 {
                idempotency_key: "nested-after-append".into(),
                parent_key: child_key.clone(),
                child_key: appended_grandchild_key.clone(),
                expected_parent_cursor: child_cursor.clone(),
                dimensions: dimensions(&child_cursor),
                reason: "capture both inherited and child-local nodes".into(),
            })
            .await
            .expect("prepare nested appended head");
        let appended_nested = service
            .activate(
                &child_key,
                &appended_nested.fork_id,
                &actor(&owner, "appended-grandchild"),
                Duration::from_secs(60),
            )
            .await
            .expect("activate nested appended head");
        let prefix_content = context
            .load_manifest_content(&parent_key, &fork_cursor.canonical_root_hash)
            .await
            .expect("load original body");
        let future_root: String = sqlx::query_scalar(
            "SELECT manifest_root FROM conversation_manifest_nodes
             WHERE owner_user_id = ? AND session_id = ? AND conversation_seq = 3",
        )
        .bind(&owner)
        .bind(&parent_key.session_id)
        .fetch_one(pool.get())
        .await
        .unwrap();
        sqlx::query(
            "UPDATE conversation_manifest_nodes SET content_json = 'corrupt outside captured prefix'
             WHERE owner_user_id = ? AND session_id = ? AND manifest_root = ?",
        ).bind(&owner).bind(&parent_key.session_id).bind(&future_root)
            .execute(pool.get()).await.unwrap();
        for (head, expected_count) in [(&nested.child_head, 4), (&appended_nested.child_head, 6)] {
            assert_eq!(
                context
                    .load_manifest_content(&head.key, &fork_cursor.canonical_root_hash)
                    .await
                    .expect("nested locator reads ancestor body"),
                prefix_content
            );
            assert!(matches!(
                context.load_manifest_content(&head.key, &future_root).await,
                Err(crate::SessionContextCoordinatorError::SegmentNotFound)
            ));
            assert_eq!(
                context
                    .materialize(head)
                    .await
                    .expect("materialize nested fork")
                    .messages
                    .len(),
                expected_count
            );
        }
        assert_eq!(
            context
                .load_manifest_content(&appended_grandchild_key, &child_cursor.canonical_root_hash,)
                .await
                .expect("load intermediate parent's body")
                .len(),
            1
        );

        // Deleting both ancestors must retain their existing fork records and
        // pins while live descendants still depend on their captured prefix.
        context.release_writer(&parent_lease).await.unwrap();
        context
            .release_writer(&activation.writer_lease)
            .await
            .unwrap();
        crate::session_lifecycle::hard_delete_session(
            pool.get(),
            &parent_key.session_id,
            &owner,
            None,
        )
        .await
        .unwrap();
        crate::session_lifecycle::hard_delete_session(
            pool.get(),
            &child_key.session_id,
            &owner,
            None,
        )
        .await
        .unwrap();
        service.collect_orphaned_fork_records(100).await.unwrap();
        service
            .collect_unpinned_orphan_manifests(100)
            .await
            .unwrap();
        for (head, expected_count) in [(&nested.child_head, 4), (&appended_nested.child_head, 6)] {
            assert_eq!(
                context
                    .load_manifest_content(&head.key, &fork_cursor.canonical_root_hash)
                    .await
                    .expect("retained nested body after ancestor deletion"),
                prefix_content
            );
            assert_eq!(
                context
                    .materialize(head)
                    .await
                    .expect("retained nested materialization")
                    .messages
                    .len(),
                expected_count
            );
        }

        let other_owner_key = SessionKeyV1::owner_session(
            "fork-it",
            format!("other-{suffix}"),
            &parent_key.session_id,
            "main",
        );
        assert!(matches!(
            service.load(&other_owner_key, &prepared.fork_id).await,
            Err(SessionForkCoordinatorError::NotFound)
        ));
        context.release_writer(&nested.writer_lease).await.unwrap();
        context
            .release_writer(&appended_nested.writer_lease)
            .await
            .unwrap();
        for key in [&grandchild_key, &appended_grandchild_key] {
            crate::session_lifecycle::hard_delete_session(
                pool.get(),
                &key.session_id,
                &owner,
                None,
            )
            .await
            .unwrap();
        }
        service.collect_orphaned_fork_records(100).await.unwrap();
        service
            .collect_unpinned_orphan_manifests(100)
            .await
            .unwrap();
        for table in [
            "session_forks",
            "conversation_manifest_pins",
            "conversation_manifest_nodes",
        ] {
            let sql = format!("SELECT COUNT(*) FROM {table} WHERE owner_user_id = ?");
            let remaining: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .bind(&owner)
                .fetch_one(pool.get())
                .await
                .unwrap();
            assert_eq!(
                remaining, 0,
                "deleted fork lineage must be collectible: {table}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
    async fn million_token_scale_fork_stays_constant_size() {
        let pool = setup_fork_db_it().await;
        let suffix = Uuid::new_v4().simple().to_string();
        let owner = format!("fork-scale-owner-{suffix}");
        let parent_key =
            SessionKeyV1::owner_session("fork-it", &owner, format!("parent-{suffix}"), "main");
        let child_key =
            SessionKeyV1::owner_session("fork-it", &owner, format!("child-{suffix}"), "main");
        sqlx::query(
            "INSERT INTO agent_sessions
             (session_id, user_id, title, status, event_count, metadata)
             VALUES (?, ?, 'large-prefix fork parent', 'active', 0, '{}')",
        )
        .bind(&parent_key.session_id)
        .bind(&owner)
        .execute(pool.get())
        .await
        .expect("insert large-prefix parent session");

        let context: Arc<dyn SessionContextCoordinator> =
            Arc::new(DatabaseSessionContextCoordinator::new(pool.clone()));
        let service = DatabaseSessionForkCoordinator::new(pool.clone(), context.clone());
        let parent_lease = match context
            .acquire_writer(
                &parent_key,
                None,
                &actor(&owner, "large-parent"),
                Duration::from_secs(60),
                "large-parent-writer",
            )
            .await
            .expect("acquire large-prefix parent")
        {
            AcquireWriterOutcome::Acquired(lease) => lease,
            other => panic!("unexpected large-prefix parent acquire {other:?}"),
        };
        let reservation = match context
            .reserve_turn(
                &parent_lease,
                None,
                Duration::from_secs(60),
                "large-parent-reservation",
                None,
            )
            .await
            .expect("reserve large-prefix turn")
        {
            ReserveTurnOutcome::Reserved(reservation) => reservation,
            other => panic!("unexpected large-prefix reservation {other:?}"),
        };
        let large_content = "中文🙂".repeat(630_000);
        let cursor = match context
            .commit_turn(
                &reservation,
                CanonicalTurnDeltaV1 {
                    schema_version: CANONICAL_TURN_DELTA_SCHEMA_VERSION,
                    completed_turn: 1,
                    journal_event_seq: 1,
                    conversation_seq: 1,
                    compaction_generation: 0,
                    config_version_id: None,
                    mode: astra_turn_types::CanonicalDeltaModeV1::Append,
                    logical_segments: vec![vec![json!({
                        "role": "user",
                        "content": large_content,
                    })]],
                },
                "large-parent-commit",
            )
            .await
            .expect("commit large-prefix turn")
        {
            CoordinatorMutationV1::Applied { cursor } => cursor,
            other => panic!("unexpected large-prefix commit {other:?}"),
        };
        let nodes_before: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_manifest_nodes WHERE owner_user_id = ?",
        )
        .bind(&owner)
        .fetch_one(pool.get())
        .await
        .expect("count large-prefix nodes before fork");
        let request = PrepareSessionForkV1 {
            idempotency_key: "large-prefix-prepare".into(),
            parent_key: parent_key.clone(),
            child_key: child_key.clone(),
            expected_parent_cursor: cursor.clone(),
            dimensions: dimensions(&cursor),
            reason: "prove constant-size large-prefix fork".into(),
        };
        let prepared = service.prepare(&request).await.expect("prepare large fork");
        let activation = service
            .activate(
                &parent_key,
                &prepared.fork_id,
                &actor(&owner, "large-child"),
                Duration::from_secs(60),
            )
            .await
            .expect("activate large fork");
        let nodes_after: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_manifest_nodes WHERE owner_user_id = ?",
        )
        .bind(&owner)
        .fetch_one(pool.get())
        .await
        .expect("count large-prefix nodes after fork");
        let manifest_bytes: i64 = sqlx::query_scalar(
            "SELECT OCTET_LENGTH(manifest_json) FROM session_forks
             WHERE isolation_domain = ? AND owner_user_id = ? AND fork_id = ?",
        )
        .bind(&parent_key.isolation_domain)
        .bind(&owner)
        .bind(&prepared.fork_id)
        .fetch_one(pool.get())
        .await
        .expect("measure fork manifest");
        let child_manifest_nodes: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_manifest_nodes
             WHERE isolation_domain = ? AND owner_user_id = ? AND session_id = ?",
        )
        .bind(&child_key.isolation_domain)
        .bind(&owner)
        .bind(&child_key.session_id)
        .fetch_one(pool.get())
        .await
        .expect("count child manifest nodes");

        let restored = context
            .materialize(&activation.child_head)
            .await
            .expect("materialize large shared Unicode prefix");
        let restored_text = restored.messages[0]["content"].as_str().unwrap();
        assert_eq!(restored_text.len(), 6_300_000);
        assert_eq!(restored_text, large_content);
        let located = context
            .load_manifest_content(&child_key, &cursor.canonical_root_hash)
            .await
            .expect("locate full large Unicode body");
        assert_eq!(
            located[0].messages[0]["content"].as_str().unwrap(),
            large_content
        );

        context
            .release_writer(&activation.writer_lease)
            .await
            .expect("release child writer");
        context
            .release_writer(&parent_lease)
            .await
            .expect("release parent writer");
        crate::session_lifecycle::hard_delete_session(
            pool.get(),
            &child_key.session_id,
            &owner,
            None,
        )
        .await
        .expect("delete scale-test child session");
        crate::session_lifecycle::hard_delete_session(
            pool.get(),
            &parent_key.session_id,
            &owner,
            None,
        )
        .await
        .expect("delete scale-test parent session");

        assert_eq!(nodes_before, 1);
        assert_eq!(
            nodes_after, nodes_before,
            "forking a large prefix must not duplicate node content"
        );
        assert_eq!(
            child_manifest_nodes, 0,
            "the child must retain only a shared-prefix pointer"
        );
        assert!(
            manifest_bytes < 256 * 1024,
            "fork metadata exceeded 256 KiB: {manifest_bytes} bytes"
        );
    }
}
