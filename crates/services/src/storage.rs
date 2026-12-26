use crate::TransactionConnection;
use crate::auth::DatabaseUserRecord;
use crate::auth::session::SessionRecord;
use astra_core::{
    ErrorResponse, MatrixOneSettings, connect_matrixone, internal_error, release_global_connections,
};
use axum::{Json, http::StatusCode};
use sha2::Digest;
use sqlx::{Executor, MySql, QueryBuilder, Row, query, query_scalar};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::OnceLock;
use uuid::Uuid;

const CAUSAL_EDGE_KIND: &str = "causal";
const EDGE_PENDING_DISPATCH_IDENTITY_COLUMNS: &[&str] = &[
    "session_id",
    "run_id",
    "turn_chain_id",
    "request_id",
    "user_id",
];
const TOOL_INVOCATION_LEDGER_REQUIRED_COLUMNS: &[&str] = &["identity_key"];
const TOOL_INVOCATION_LEDGER_REQUIRED_VARCHAR_WIDTHS: &[(&str, u64)] = &[("identity_key", 71)];

/// Sole owner of a short-lived MatrixOne bootstrap pool.
///
/// MatrixOne does not complete SQLx's MySQL shutdown handshake. Teardown
/// therefore waits for every checked-out connection to return, detaches each
/// socket from SQLx, drops it synchronously, and only then returns the global
/// connection reservation. Keeping this type private prevents bootstrap code
/// from cloning the pool beyond that ownership boundary.
struct BootstrapPool {
    pool: sqlx::Pool<MySql>,
    max_connections: u64,
    released: bool,
}

impl BootstrapPool {
    fn new(pool: sqlx::Pool<MySql>, max_connections: u64) -> Self {
        Self {
            pool,
            max_connections,
            released: false,
        }
    }

    fn pool(&self) -> &sqlx::Pool<MySql> {
        &self.pool
    }

    async fn release(mut self) -> Result<(), sqlx::Error> {
        while self.pool.size() > 0 {
            let connection = self.pool.acquire().await?;
            drop(connection.detach());
        }
        release_global_connections(self.max_connections);
        self.released = true;
        Ok(())
    }
}

impl Drop for BootstrapPool {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        if self.pool.size() == 0 {
            release_global_connections(self.max_connections);
            self.released = true;
        } else {
            tracing::error!(
                target: "astra_services::storage",
                live_connections = self.pool.size(),
                reserved_connections = self.max_connections,
                "bootstrap pool dropped with live connections; retaining global quota reservation"
            );
        }
    }
}

fn finish_bootstrap_operation<T>(
    operation: Result<T, sqlx::Error>,
    release: Result<(), sqlx::Error>,
) -> Result<T, sqlx::Error> {
    match (operation, release) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(error)) => Err(error),
        (Err(operation_error), Err(release_error)) => Err(sqlx::Error::Protocol(format!(
            "bootstrap operation failed: {operation_error}; pool teardown also failed: {release_error}"
        ))),
    }
}

/// Standard column width for `agent_id` across all tables.
/// All `agent_id`, `edge_agent_id`, `holder_agent_id`, and `parent_agent_id`
/// columns MUST use this width for consistency and join compatibility.
pub const AGENT_ID_LEN: usize = 255;
/// Width for application event identifiers and references.
///
/// Journal ingestion uses `evt-` plus a full SHA-256 digest (68 chars), and
/// several runtime paths use UUID-like event ids. Keep the schema wider than
/// the current longest generated id so evidence/trace writes do not fail after
/// the run has already started.
pub const AGENT_EVENT_ID_LEN: usize = 128;
static CORE_SCHEMA_INIT_LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
const CORE_SCHEMA_CONTRACT_COMPONENT: &str = "astra-core";
/// Operator guidance for a schema mismatch found at startup. Validation can
/// run after migrations committed, so recreating the database would discard
/// sessions and recoverable state.
const SCHEMA_RECOVERY_GUIDANCE: &str = "keep the database: inspect its schema and the \
    astra_schema_migrations ledger, then follow \"Upgrade the database in place\" in \
    docs/guides/releasing.md";
pub const CORE_SCHEMA_CONTRACT_VERSION: &str = "2026-12-16-v141";

/// Serialize text for durable storage without buffering beyond its byte budget.
pub(crate) fn encode_bounded_json<T: serde::Serialize>(
    value: &T,
    budget: usize,
) -> Result<String, serde_json::Error> {
    struct BoundedJson {
        bytes: Vec<u8>,
        budget: usize,
    }
    impl std::io::Write for BoundedJson {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.budget.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::from(std::io::ErrorKind::FileTooLarge));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut output = BoundedJson {
        bytes: Vec::new(),
        budget,
    };
    serde_json::to_writer(&mut output, value)?;
    String::from_utf8(output.bytes).map_err(|error| {
        serde_json::Error::io(std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    })
}
const USER_LLM_MODELS_CREATE_SQL: &str = "CREATE TABLE IF NOT EXISTS user_llm_models (
            model_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            model_alias VARCHAR(100) NOT NULL,
            model_name VARCHAR(255) NOT NULL,
            provider VARCHAR(50) NOT NULL,
            inference_protocol VARCHAR(32) NULL,
            responses_reasoning_history VARCHAR(16) NULL,
            api_key_encrypted TEXT NULL,
            connection_id VARCHAR(64) NULL,
            base_url VARCHAR(500) NOT NULL,
            context_window INT NOT NULL,
            thinking_probe_json JSON NULL,
            is_default SMALLINT NOT NULL DEFAULT 0,
            is_active SMALLINT NOT NULL DEFAULT 1,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, model_id),
            UNIQUE KEY uq_user_llm_models_alias (user_id, model_alias),
            CONSTRAINT chk_user_llm_models_context_window CHECK (context_window > 0),
            INDEX idx_user_llm_models_catalog (user_id, is_active, provider, model_alias, model_id),
            INDEX idx_user_llm_models_default (user_id, is_default, is_active)
        )";
const CORE_SCHEMA_CONTRACT_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS astra_schema_contracts (
    component VARCHAR(64) NOT NULL PRIMARY KEY,
    contract_version VARCHAR(64) NULL,
    table_manifest_json LONGTEXT NULL,
    completed_at DATETIME(6) NULL,
    bootstrap_holder_id VARCHAR(64) NULL,
    bootstrap_expires_at DATETIME(6) NULL
)";
const AGENT_RUNS_TABLE: &str = "agent_runs";
const AGENT_RUNS_CREATE_SQL: &str = "CREATE TABLE IF NOT EXISTS agent_runs (
    run_id VARCHAR(64) NOT NULL,
    user_id VARCHAR(128) NOT NULL,
    session_id VARCHAR(64) NOT NULL,
    tenant_id VARCHAR(36) NULL,
    parent_run_id VARCHAR(64) NULL,
    root_run_id VARCHAR(64) NOT NULL,
    ancestor_path VARCHAR(2048) NOT NULL,
    depth INT NOT NULL DEFAULT 0,
    delegation_id VARCHAR(64) NULL,
    agent_id VARCHAR(255) NULL,
    retry_of VARCHAR(64) NULL,
    retry_scope VARCHAR(16) NOT NULL DEFAULT 'node',
    status VARCHAR(32) NOT NULL,
    execution_mode VARCHAR(32) NOT NULL DEFAULT 'web_agent',
    trigger_type VARCHAR(64) NULL,
    trigger_event_id VARCHAR(128) NULL,
    waiting_for VARCHAR(64) NULL,
    owner_pod_id VARCHAR(128) NULL,
    owner_lease_expires_at DATETIME(6) NULL,
    cancellation_requested_at DATETIME(6) NULL,
    run_generation BIGINT NOT NULL DEFAULT 0,
    last_event_idx BIGINT NOT NULL DEFAULT -1,
    last_guidance_event_idx BIGINT NOT NULL DEFAULT -1,
    checkpoint_version VARCHAR(32) NULL,
    current_checkpoint_id VARCHAR(64) NULL,
    current_checkpoint_hash CHAR(64) NULL,
    error_code VARCHAR(128) NULL,
    error_message TEXT NULL,
    total_prompt_tokens BIGINT NOT NULL DEFAULT 0,
    total_completion_tokens BIGINT NOT NULL DEFAULT 0,
    total_tool_calls BIGINT NOT NULL DEFAULT 0,
    request_id VARCHAR(64) NULL,
    trace_id VARCHAR(64) NULL,
    agent_binding_id VARCHAR(64) NULL,
    agent_binding_name VARCHAR(255) NULL,
    agent_binding_schema_version VARCHAR(32) NULL,
    model_offering_id VARCHAR(64) NULL,
    resolved_model_name VARCHAR(255) NULL,
    runtime_profile VARCHAR(64) NULL,
    start_request_fingerprint VARCHAR(64) NULL,
    opening_hash VARCHAR(64) NULL,
    context_admission_hash VARCHAR(64) NULL,
    context_recovery_scope VARCHAR(96) NULL,
    context_recovery_bytes BIGINT NULL,
    context_input_bytes BIGINT NULL,
    terminal_receipt_json LONGTEXT NULL,
    terminal_at DATETIME(6) NULL,
    work_id VARCHAR(64) NULL,
    work_branch_id VARCHAR(64) NULL,
    work_graph_revision BIGINT NULL,
    work_item_id VARCHAR(64) NULL,
    work_item_revision BIGINT NULL,
    work_item_attempt_id VARCHAR(64) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT chk_agent_runs_current_checkpoint CHECK (
        (checkpoint_version IS NULL AND current_checkpoint_id IS NULL AND current_checkpoint_hash IS NULL)
        OR (checkpoint_version IS NOT NULL AND current_checkpoint_id IS NOT NULL AND current_checkpoint_hash IS NOT NULL)
    ),
    CONSTRAINT chk_agent_runs_retry_scope CHECK (retry_scope IN ('node', 'subtree', 'siblings')),
    CONSTRAINT chk_agent_runs_work_binding CHECK (
        (work_id IS NULL AND work_branch_id IS NULL AND work_graph_revision IS NULL)
        OR
        (work_id IS NOT NULL AND work_branch_id IS NOT NULL AND work_graph_revision > 0)
    ),
    CONSTRAINT chk_agent_runs_work_item_binding CHECK (
        (work_item_id IS NULL AND work_item_revision IS NULL AND work_item_attempt_id IS NULL)
        OR
        (work_id IS NOT NULL AND work_item_id IS NOT NULL
         AND work_item_revision > 0 AND work_item_attempt_id IS NOT NULL)
    ),
    UNIQUE KEY uq_agent_runs_owner_run (user_id, run_id),
    UNIQUE KEY uq_agent_runs_run_id (run_id),
    INDEX idx_agent_runs_user_updated_run (user_id, updated_at, run_id),
    INDEX idx_agent_runs_user_session_status_updated (user_id, session_id, status, updated_at),
    INDEX idx_agent_runs_owner_root_depth (user_id, root_run_id, depth, created_at),
    INDEX idx_agent_runs_owner_parent_status_updated (user_id, parent_run_id, status, updated_at),
    INDEX idx_agent_runs_owner_retry_of (user_id, retry_of),
    INDEX idx_agent_runs_owner_lease (owner_pod_id, owner_lease_expires_at),
    INDEX idx_agent_runs_session_lease (user_id, session_id, owner_lease_expires_at),
    INDEX idx_agent_runs_context_recovery (user_id, session_id, context_recovery_scope, created_at, run_id),
    INDEX idx_agent_runs_session_activity (user_id, session_id, status, waiting_for),
    INDEX idx_agent_runs_owner_work_branch_created (
        user_id, work_id, work_branch_id, created_at, run_id
    ),
    INDEX idx_agent_runs_owner_work_item_root_latest (
        user_id, work_id, work_branch_id, work_item_id, work_item_revision,
        parent_run_id, created_at, run_id
    )
) CLUSTER BY (tenant_id, created_at)";
const AGENT_RUNS_RUNTIME_AUTHORITY_COLUMNS: &[&str] = &[
    "model_offering_id",
    "resolved_model_name",
    "start_request_fingerprint",
    "opening_hash",
    "context_admission_hash",
    "context_recovery_scope",
    "context_recovery_bytes",
    "context_input_bytes",
    "terminal_receipt_json",
    "terminal_at",
];
const AGENT_RUNS_WORK_BINDING_COLUMNS: &[&str] =
    &["work_id", "work_branch_id", "work_graph_revision"];
const AGENT_RUNS_WORK_ITEM_BINDING_COLUMNS: &[&str] =
    &["work_item_id", "work_item_revision", "work_item_attempt_id"];
const AGENT_RUNS_PRESERVED_COLUMNS: &[&str] = &[
    "run_id",
    "user_id",
    "session_id",
    "tenant_id",
    "parent_run_id",
    "root_run_id",
    "ancestor_path",
    "depth",
    "delegation_id",
    "agent_id",
    "retry_of",
    "retry_scope",
    "status",
    "execution_mode",
    "trigger_type",
    "trigger_event_id",
    "waiting_for",
    "owner_pod_id",
    "owner_lease_expires_at",
    "cancellation_requested_at",
    "run_generation",
    "last_event_idx",
    "last_guidance_event_idx",
    "checkpoint_version",
    "current_checkpoint_id",
    "current_checkpoint_hash",
    "error_code",
    "error_message",
    "total_prompt_tokens",
    "total_completion_tokens",
    "total_tool_calls",
    "request_id",
    "trace_id",
    "agent_binding_id",
    "agent_binding_name",
    "agent_binding_schema_version",
    "runtime_profile",
    "created_at",
    "updated_at",
];
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CoreSchemaTableSpec {
    pub name: String,
    pub owner: String,
    pub ddl_sha256: String,
}

#[derive(Default)]
struct CoreSchemaAuthority {
    statements: Vec<sqlx::SqlStr>,
    tables: BTreeMap<String, CoreSchemaTableSpec>,
}

impl CoreSchemaAuthority {
    fn declare(
        &mut self,
        owner: &str,
        name: &str,
        ddl: impl sqlx::SqlSafeStr,
    ) -> Result<(), sqlx::Error> {
        let ddl = ddl.into_sql_str();
        self.record(owner, name, ddl.as_str())?;
        self.statements.push(ddl);
        Ok(())
    }

    fn record(&mut self, owner: &str, name: &str, ddl: &str) -> Result<(), sqlx::Error> {
        let spec = CoreSchemaTableSpec {
            name: name.to_owned(),
            owner: owner.to_owned(),
            ddl_sha256: format!("{:x}", sha2::Sha256::digest(ddl.trim().as_bytes())),
        };
        if self.tables.insert(name.to_owned(), spec).is_some() {
            return Err(sqlx::Error::Protocol(format!(
                "multiple lifecycle producers for table {name}"
            )));
        }
        Ok(())
    }
}

pub(crate) fn rows_affected_to_i64(rows: u64, context: &str) -> Result<i64, sqlx::Error> {
    i64::try_from(rows).map_err(|_| {
        sqlx::Error::Protocol(format!("{context}: rows_affected {rows} exceeds i64::MAX"))
    })
}

const AGENT_EVENTS_OWNER_SESSION_TURN_INDEX_DECL: &str =
    "INDEX idx_agent_events_owner_session_turn (user_id, session_id, turn_seq)";

fn agent_events_create_sql() -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS agent_events (
            event_id VARCHAR({AGENT_EVENT_ID_LEN}) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            tenant_id VARCHAR(36) NULL,
            agent_id VARCHAR(255) NULL,
            agent_version VARCHAR(32) NULL,
            event_type VARCHAR(64) NOT NULL,
            content LONGTEXT NULL,
            parent_event_id VARCHAR({AGENT_EVENT_ID_LEN}) NULL,
            causal_chain_id VARCHAR({AGENT_EVENT_ID_LEN}) NULL,
            run_id VARCHAR(64) NULL,
            parent_run_id VARCHAR(64) NULL,
            turn_id VARCHAR(64) NULL,
            turn_seq BIGINT NULL,
            round_index BIGINT NULL,
            tool_call_id VARCHAR(128) NULL,
            parent_agent_id VARCHAR(255) NULL,
            trace_kind VARCHAR(64) NULL,
            token_usage JSON NULL,
            llm_model_used VARCHAR(128) NULL,
            llm_params JSON NULL,
            metadata JSON NULL,
            skill_name VARCHAR(255) NULL,
            skill_version VARCHAR(64) NULL,
            reasoning_content LONGTEXT NULL,
            token_input  BIGINT NULL,
            token_output BIGINT NULL,
            token_total  BIGINT NULL,
            meta_tool_name VARCHAR(255) NULL,
            meta_duration_ms INT NULL,
            user_feedback_score BIGINT NULL,
            payload_hash VARCHAR(80) NOT NULL,
            ingestion_write_id VARCHAR(64) NOT NULL,
            server_received_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            UNIQUE KEY uq_agent_events_owner_event (user_id, event_id),
            INDEX idx_agent_events_owner_session_created (user_id, session_id, created_at),
            INDEX idx_agent_events_owner_session_type_created (user_id, session_id, event_type, created_at),
            INDEX idx_agent_events_owner_session_model_created (user_id, session_id, llm_model_used, created_at DESC),
            INDEX idx_agent_events_owner_session_parent (user_id, session_id, parent_event_id),
            {AGENT_EVENTS_OWNER_SESSION_TURN_INDEX_DECL},
            INDEX idx_agent_events_user_created (user_id, created_at),
            INDEX idx_agent_events_owner_causal_chain_created (user_id, causal_chain_id, created_at, event_id),
            INDEX idx_agent_events_skill_created (skill_name, created_at),
            INDEX idx_agent_events_created_at (created_at),
            INDEX idx_agent_events_tool_name (meta_tool_name),
            INDEX idx_agent_events_trace (user_id, session_id, turn_id, created_at),
            INDEX idx_agent_events_run (user_id, session_id, run_id, created_at),
            INDEX idx_agent_events_parent_run (user_id, session_id, parent_run_id, created_at),
            INDEX idx_agent_events_tool_call (user_id, session_id, tool_call_id)
        ) CLUSTER BY (tenant_id, created_at)"
    )
}

struct CoreSchemaDatabaseLease {
    pool: sqlx::Pool<MySql>,
    holder_id: String,
    stop_heartbeat: Option<tokio::sync::oneshot::Sender<()>>,
    heartbeat: Option<tokio::task::JoinHandle<()>>,
}

impl CoreSchemaDatabaseLease {
    async fn acquire(pool: &sqlx::Pool<MySql>) -> Result<Self, sqlx::Error> {
        query(CORE_SCHEMA_CONTRACT_TABLE_SQL).execute(pool).await?;
        let holder_id = Uuid::new_v4().to_string();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        loop {
            query(
                "INSERT INTO astra_schema_contracts
                    (component, bootstrap_holder_id, bootstrap_expires_at)
                 VALUES (?, ?, DATE_ADD(NOW(6), INTERVAL 30 SECOND))
                 ON DUPLICATE KEY UPDATE
                   bootstrap_holder_id = IF(bootstrap_expires_at IS NULL OR bootstrap_expires_at <= NOW(6),
                                            VALUES(bootstrap_holder_id), bootstrap_holder_id),
                   bootstrap_expires_at = IF(bootstrap_expires_at IS NULL OR bootstrap_expires_at <= NOW(6),
                                             VALUES(bootstrap_expires_at), bootstrap_expires_at)",
            )
            .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
            .bind(&holder_id)
            .execute(pool)
            .await?;
            if Self::owns_lease(pool, &holder_id).await? {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(sqlx::Error::Protocol(
                    "timed out waiting for the current core schema bootstrap lease".to_string(),
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }

        let heartbeat_pool = pool.clone();
        let heartbeat_holder = holder_id.clone();
        let (stop_heartbeat, mut stop_rx) = tokio::sync::oneshot::channel();
        let heartbeat = tokio::spawn(async move {
            // The database grants 30 seconds per renewal. A failed attempt
            // keeps retrying within that term; authority ends only when the
            // database denies ownership or the term has certainly passed.
            const LEASE_TERM: std::time::Duration = std::time::Duration::from_secs(30);
            let mut renewed_at = tokio::time::Instant::now();
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
                        let attempted_at = tokio::time::Instant::now();
                        let renewal = query(
                            "UPDATE astra_schema_contracts
                             SET bootstrap_expires_at = DATE_ADD(NOW(6), INTERVAL 30 SECOND)
                             WHERE component = ? AND bootstrap_holder_id = ?
                               AND bootstrap_expires_at > NOW(6)",
                        )
                        .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
                        .bind(&heartbeat_holder)
                        .execute(&heartbeat_pool)
                        .await;
                        let outcome = match renewal {
                            Ok(_) => Self::owns_lease(&heartbeat_pool, &heartbeat_holder).await,
                            Err(error) => Err(error),
                        };
                        match outcome {
                            Ok(true) => renewed_at = attempted_at,
                            Ok(false) => {
                                tracing::error!(
                                    holder_id = %heartbeat_holder,
                                    "core schema bootstrap lease was lost before completion"
                                );
                                break;
                            }
                            Err(error) if renewed_at.elapsed() < LEASE_TERM => {
                                tracing::warn!(
                                    holder_id = %heartbeat_holder,
                                    error = %error,
                                    "core schema bootstrap lease renewal failed; retrying within its term"
                                );
                            }
                            Err(error) => {
                                tracing::error!(
                                    holder_id = %heartbeat_holder,
                                    error = %error,
                                    "core schema bootstrap lease renewal failed for a whole term"
                                );
                                break;
                            }
                        }
                    }
                }
            }
        });
        Ok(Self {
            pool: pool.clone(),
            holder_id,
            stop_heartbeat: Some(stop_heartbeat),
            heartbeat: Some(heartbeat),
        })
    }

    fn holder_id(&self) -> &str {
        &self.holder_id
    }

    async fn owns_lease(pool: &sqlx::Pool<MySql>, holder: &str) -> Result<bool, sqlx::Error> {
        Ok(query(
            "SELECT 1 FROM astra_schema_contracts WHERE component = ?
             AND bootstrap_holder_id = ? AND bootstrap_expires_at > NOW(6)",
        )
        .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
        .bind(holder)
        .fetch_optional(pool)
        .await?
        .is_some())
    }

    async fn owns_lease_with_margin(
        pool: &sqlx::Pool<MySql>,
        holder: &str,
        min_remaining_secs: u64,
    ) -> Result<bool, sqlx::Error> {
        Ok(query(
            "SELECT 1 FROM astra_schema_contracts WHERE component = ?
             AND bootstrap_holder_id = ?
             AND bootstrap_expires_at > DATE_ADD(NOW(6), INTERVAL ? SECOND)",
        )
        .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
        .bind(holder)
        .bind(min_remaining_secs)
        .fetch_optional(pool)
        .await?
        .is_some())
    }

    // Confirm the heartbeat task is still running, renew the lease for a fresh
    // 30-second term, and require at least 15 seconds of remaining TTL before
    // dispatching another DDL/DML statement. A statement already dispatched may
    // still commit; never cancel it and assume rollback — the next holder probes
    // the live catalog before replay.
    async fn ensure_owned(&self) -> Result<(), sqlx::Error> {
        if !self
            .heartbeat
            .as_ref()
            .is_some_and(|task| !task.is_finished())
        {
            return Err(sqlx::Error::Protocol(
                "core schema bootstrap lost its lease".into(),
            ));
        }
        query(
            "UPDATE astra_schema_contracts
             SET bootstrap_expires_at = DATE_ADD(NOW(6), INTERVAL 30 SECOND)
             WHERE component = ? AND bootstrap_holder_id = ?
               AND bootstrap_expires_at > NOW(6)",
        )
        .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
        .bind(&self.holder_id)
        .execute(&self.pool)
        .await?;
        if Self::owns_lease_with_margin(&self.pool, &self.holder_id, 15).await? {
            return Ok(());
        }
        Err(sqlx::Error::Protocol(
            "core schema bootstrap lost its lease".into(),
        ))
    }

    async fn release(mut self) -> Result<(), sqlx::Error> {
        if let Some(stop_heartbeat) = self.stop_heartbeat.take() {
            let _ = stop_heartbeat.send(());
        }
        if let Some(heartbeat) = self.heartbeat.take() {
            heartbeat.await.map_err(|error| {
                sqlx::Error::Protocol(format!(
                    "core schema bootstrap lease heartbeat task failed: {error}"
                ))
            })?;
        }
        query(
            "UPDATE astra_schema_contracts
             SET bootstrap_holder_id = NULL, bootstrap_expires_at = NULL
             WHERE component = ? AND bootstrap_holder_id = ?",
        )
        .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
        .bind(&self.holder_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

impl Drop for CoreSchemaDatabaseLease {
    fn drop(&mut self) {
        if let Some(stop_heartbeat) = self.stop_heartbeat.take() {
            let _ = stop_heartbeat.send(());
        }
        if let Some(heartbeat) = self.heartbeat.take() {
            heartbeat.abort();
        }
    }
}

async fn persisted_core_schema_contract(
    pool: &sqlx::Pool<MySql>,
) -> Result<Option<String>, sqlx::Error> {
    Ok(sqlx::query_scalar::<_, Option<String>>(
        "SELECT contract_version FROM astra_schema_contracts WHERE component = ?",
    )
    .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
    .fetch_optional(pool)
    .await?
    .flatten())
}

/// Operator opt-in for migrations that rewrite tables. Set to `allow` only on
/// a single Server after every other writer of the database has stopped.
pub const QUIESCE_MIGRATIONS_ENV: &str = "ASTRA_SCHEMA_QUIESCE_MIGRATIONS";

const CORE_SCHEMA_MIGRATIONS_TABLE_SQL: &str =
    "CREATE TABLE IF NOT EXISTS astra_schema_migrations (
    component VARCHAR(64) NOT NULL,
    version VARCHAR(64) NOT NULL,
    checksum CHAR(64) NOT NULL,
    mode VARCHAR(16) NOT NULL,
    applied_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (component, version)
)";

/// Optional test-only hook points during migration execution to simulate
/// lease takeover between steps or immediately before a guarded ledger write.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationTestHookPoint {
    AfterStep {
        migration_index: usize,
        step_index: usize,
    },
    BeforeLedgerInsert {
        migration_index: usize,
    },
}

#[doc(hidden)]
pub type MigrationTestHook<'a> = Box<
    dyn FnMut(
            MigrationTestHookPoint,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), sqlx::Error>> + Send>,
        > + Send
        + 'a,
>;

fn matches_matrixone_column_type(
    expected: crate::schema_migration::ExpectedColumnType,
    data_type: &str,
    column_type: &str,
    char_max_len: Option<i64>,
    numeric_precision: Option<i64>,
    numeric_scale: Option<i64>,
    datetime_precision: Option<i64>,
) -> bool {
    use crate::schema_migration::ExpectedColumnType;

    let col_compact = column_type
        .chars()
        .filter(|c| !c.is_ascii_whitespace())
        .collect::<String>();
    match expected {
        ExpectedColumnType::Varchar(width) => {
            data_type.eq_ignore_ascii_case("varchar")
                && (char_max_len == Some(width as i64)
                    || col_compact.eq_ignore_ascii_case(&format!("varchar({width})")))
        }
        ExpectedColumnType::Char(width) => {
            data_type.eq_ignore_ascii_case("char")
                && (char_max_len == Some(width as i64)
                    || col_compact.eq_ignore_ascii_case(&format!("char({width})")))
        }
        ExpectedColumnType::Decimal { precision, scale } => {
            data_type.eq_ignore_ascii_case("decimal")
                && ((numeric_precision == Some(precision as i64)
                    && numeric_scale == Some(scale as i64))
                    || col_compact.eq_ignore_ascii_case(&format!("decimal({precision},{scale})")))
        }
        ExpectedColumnType::Datetime(scale) => {
            data_type.eq_ignore_ascii_case("datetime")
                && (datetime_precision == Some(scale as i64)
                    || col_compact.eq_ignore_ascii_case(&format!("datetime({scale})")))
        }
        ExpectedColumnType::Timestamp(scale) => {
            data_type.eq_ignore_ascii_case("timestamp")
                && (datetime_precision == Some(scale as i64)
                    || col_compact.eq_ignore_ascii_case(&format!("timestamp({scale})")))
        }
        ExpectedColumnType::Text(kind) => {
            (data_type.eq_ignore_ascii_case("text") || data_type.eq_ignore_ascii_case(kind))
                && (column_type.eq_ignore_ascii_case(kind)
                    || col_compact.eq_ignore_ascii_case("text(0)")
                    || column_type.eq_ignore_ascii_case("text"))
        }
        ExpectedColumnType::Bool => {
            data_type.eq_ignore_ascii_case("bool")
                || data_type.eq_ignore_ascii_case("boolean")
                || col_compact.eq_ignore_ascii_case("tinyint(1)")
        }
        ExpectedColumnType::Integer(kind) => {
            let normalized_data = data_type.split_whitespace().collect::<Vec<_>>().join(" ");
            match kind {
                "INT" => {
                    normalized_data.eq_ignore_ascii_case("INT")
                        || normalized_data.eq_ignore_ascii_case("INTEGER")
                }
                "INT UNSIGNED" => {
                    normalized_data.eq_ignore_ascii_case("INT UNSIGNED")
                        || normalized_data.eq_ignore_ascii_case("INTEGER UNSIGNED")
                }
                other => normalized_data.eq_ignore_ascii_case(other),
            }
        }
        ExpectedColumnType::Simple(kind) => data_type.eq_ignore_ascii_case(kind),
    }
}

// Compare the complete declaration, allowing only known SHOW CREATE
// spellings in the column type position. MatrixOne 4.2.9 also prints
// LONGTEXT as text, but only its unbounded TEXT(0) is interchangeable.
// A modern text column is limited to 65535 bytes and must fail this check.
fn migration_table_matches(actual: &str, expected: &str, legacy_text: &[String]) -> bool {
    fn column(line: &str) -> Option<(&str, &str, &str)> {
        let (name, rest) = line.strip_prefix("  `")?.split_once("` ")?;
        let end = rest.find([' ', ',']).unwrap_or(rest.len());
        Some((name, &rest[..end], &rest[end..]))
    }
    let mut lines = actual.split('\n');
    for expected_line in expected.split('\n') {
        let Some(line) = lines.next() else {
            return false;
        };
        if line == expected_line {
            continue;
        }
        let (Some((name, ty, suffix)), Some((want_name, want_ty, want_suffix))) =
            (column(line), column(expected_line))
        else {
            return false;
        };
        if name != want_name || suffix != want_suffix {
            return false;
        }
        match (ty, want_ty) {
            ("bool", "boolean") | ("boolean", "bool") => {}
            ("text", "longtext") if legacy_text.iter().any(|col| col == name) => {}
            _ => return false,
        }
    }
    lines.next().is_none()
}

async fn apply_core_schema_migration_step(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    lease: &CoreSchemaDatabaseLease,
    step: crate::schema_migration::MigrationStep,
) -> Result<(), sqlx::Error> {
    use crate::schema_migration::MigrationStep;

    // Each statement runs on its own autocommit statement. MatrixOne executes
    // column changes as COPY ALTER, and a later statement in the same
    // transaction can still resolve the replaced table by its old name.
    match step {
        MigrationStep::CreateTable { table, definition } => {
            validate_schema_identifier(table, "matrixone table")?;
            // MatrixOne normalizes the table body. Use that same representation
            // for creation and verification, including defaults and constraints.
            let declaration = format!("`{table}` (\n  {}\n)", definition.join(",\n  "));
            lease.ensure_owned().await?;
            query(sqlx::AssertSqlSafe(format!(
                "CREATE TABLE IF NOT EXISTS {declaration}"
            )))
            .execute(pool)
            .await?;
            let actual: String = query(sqlx::AssertSqlSafe(format!("SHOW CREATE TABLE `{table}`")))
                .fetch_one(pool)
                .await?
                .try_get(1)?;
            let expected = format!("CREATE TABLE {declaration}");
            let legacy_text = if actual.trim() != expected && expected.contains("` longtext ") {
                sqlx::query_scalar::<_, String>(
                    "SELECT COLUMN_NAME FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND LOWER(COLUMN_TYPE) = 'text(0)'
                       AND CHARACTER_MAXIMUM_LENGTH = 0",
                )
                .bind(database)
                .bind(table)
                .fetch_all(pool)
                .await?
            } else {
                Vec::new()
            };
            if !migration_table_matches(actual.trim(), &expected, &legacy_text) {
                return Err(sqlx::Error::Protocol(format!(
                    "incompatible migration table {table}: compare SHOW CREATE TABLE with the introducing migration"
                )));
            }
        }
        MigrationStep::AddColumn {
            table,
            column,
            sql_type,
            nullable,
        } => {
            validate_schema_identifier(table, "matrixone table")?;
            validate_schema_identifier(column, "matrixone column")?;
            let expected_type = crate::schema_migration::parse_add_column_sql_type(sql_type)
                .map_err(sqlx::Error::Protocol)?;
            let shape = || {
                query(
                    "SELECT DATA_TYPE, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH,
                            NUMERIC_PRECISION, NUMERIC_SCALE, DATETIME_PRECISION,
                            IS_NULLABLE, COLUMN_DEFAULT
                     FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND LOWER(COLUMN_NAME) = LOWER(?)",
                )
                .bind(database)
                .bind(table)
                .bind(column)
            };
            let row = match shape().fetch_optional(pool).await? {
                Some(row) => row,
                None => {
                    lease.ensure_owned().await?;
                    let nullability = if nullable { "NULL" } else { "NOT NULL" };
                    query(sqlx::AssertSqlSafe(format!(
                        "ALTER TABLE `{table}` ADD COLUMN `{column}` {sql_type} {nullability}"
                    )))
                    .execute(pool)
                    .await?;
                    shape().fetch_one(pool).await?
                }
            };
            let data_type: String = row.try_get("DATA_TYPE")?;
            let column_type: String = row.try_get("COLUMN_TYPE")?;
            let char_max_len: Option<i64> = row.try_get("CHARACTER_MAXIMUM_LENGTH")?;
            let numeric_precision: Option<i64> = row.try_get("NUMERIC_PRECISION")?;
            let numeric_scale: Option<i64> = row.try_get("NUMERIC_SCALE")?;
            let datetime_precision: Option<i64> = row.try_get("DATETIME_PRECISION")?;
            let allows_null: String = row.try_get("IS_NULLABLE")?;
            let default_value: Option<String> = row.try_get("COLUMN_DEFAULT")?;
            let has_non_null_default = default_value
                .as_deref()
                .is_some_and(|raw| !(nullable && raw.trim().eq_ignore_ascii_case("null")));
            if !matches_matrixone_column_type(
                expected_type,
                &data_type,
                &column_type,
                char_max_len,
                numeric_precision,
                numeric_scale,
                datetime_precision,
            ) || !allows_null.eq_ignore_ascii_case(if nullable { "YES" } else { "NO" })
                || has_non_null_default
            {
                return Err(sqlx::Error::Protocol(format!(
                    "incompatible migration column {table}.{column}: expected {sql_type} nullable={nullable} without a default, found DATA_TYPE={data_type} COLUMN_TYPE={column_type} IS_NULLABLE={allows_null} COLUMN_DEFAULT={default_value:?}"
                )));
            }
        }
        MigrationStep::DropColumn { table, column } => {
            validate_schema_identifier(column, "matrixone column")?;
            // The catalog may spell a column differently from the step;
            // MatrixOne resolves identifiers case-insensitively.
            let present = || async {
                Ok::<_, sqlx::Error>(
                    existing_table_columns(pool, database, table)
                        .await?
                        .iter()
                        .any(|existing| existing.eq_ignore_ascii_case(column)),
                )
            };
            if present().await? {
                lease.ensure_owned().await?;
                query(sqlx::AssertSqlSafe(format!(
                    "ALTER TABLE `{table}` DROP COLUMN `{column}`"
                )))
                .execute(pool)
                .await?;
            }
            if present().await? {
                return Err(sqlx::Error::Protocol(format!(
                    "migration column {table}.{column} is still present after its drop"
                )));
            }
        }
        MigrationStep::AddIndex {
            table,
            index,
            columns,
        } => {
            let columns = columns.split(',').map(str::trim).collect::<Vec<_>>();
            for column in &columns {
                validate_schema_identifier(column, "matrixone index column")?;
            }
            let mut actual = existing_index(pool, database, table, index).await?;
            if actual.is_none() {
                lease.ensure_owned().await?;
                query(sqlx::AssertSqlSafe(format!(
                    "ALTER TABLE `{table}` ADD INDEX `{index}` (`{}`)",
                    columns.join("`, `")
                )))
                .execute(pool)
                .await?;
                actual = existing_index(pool, database, table, index).await?;
            }
            if !actual
                .as_ref()
                .is_some_and(|shape| shape.non_unique && shape.columns == columns)
            {
                return Err(sqlx::Error::Protocol(format!(
                    "incompatible migration index {table}.{index}: expected non-unique {columns:?}, found {actual:?}"
                )));
            }
        }
        MigrationStep::DropTable { table } => {
            validate_schema_identifier(table, "matrixone table")?;
            lease.ensure_owned().await?;
            query(sqlx::AssertSqlSafe(format!(
                "DROP TABLE IF EXISTS `{table}`"
            )))
            .execute(pool)
            .await?;
            if table_exists(pool, database, table).await? {
                return Err(sqlx::Error::Protocol(format!(
                    "migration table {table} is still present after its drop"
                )));
            }
        }
        MigrationStep::Backfill {
            table,
            column,
            value,
            predicate,
        } => {
            validate_schema_identifier(table, "matrixone table")?;
            validate_schema_identifier(column, "matrixone column")?;
            lease.ensure_owned().await?;
            query(sqlx::AssertSqlSafe(format!(
                "UPDATE `{table}` SET `{column}` = ? WHERE (`{column}` IS NULL OR `{column}` <> ?) AND ({predicate})"
            )))
            .bind(value)
            .bind(value)
            .execute(pool)
            .await?;
        }
    }
    Ok(())
}

async fn verified_migration_versions(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    chain: crate::schema_migration::MigrationChain<'_>,
) -> Result<HashSet<String>, sqlx::Error> {
    // Fresh installs do not need a migration ledger.
    if !table_exists(pool, database, "astra_schema_migrations").await? {
        return Ok(HashSet::new());
    }
    let rows = sqlx::query_as::<_, (String, String)>(
        "SELECT version, checksum FROM astra_schema_migrations WHERE component = ?",
    )
    .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
    .fetch_all(pool)
    .await?;
    chain.verify_ledger(&rows).map_err(sqlx::Error::Protocol)?;
    Ok(rows.into_iter().map(|(version, _)| version).collect())
}

/// The ledger records progress only. Keep the published contract and manifest
/// together until the canonical declarations and final shape have passed.
async fn apply_core_schema_migrations(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    lease: &CoreSchemaDatabaseLease,
    pending: &[crate::schema_migration::CoreSchemaMigration],
    allow_quiesce: bool,
    mut hook: Option<&mut MigrationTestHook<'_>>,
) -> Result<(), sqlx::Error> {
    if pending.is_empty() {
        return Ok(());
    }
    let quiesce = crate::schema_migration::quiesce_versions(pending);
    if !quiesce.is_empty() && !allow_quiesce {
        return Err(sqlx::Error::Protocol(format!(
            "core schema migrations {} require every Astra Server writer of this \
             database stopped. Stop the other replicas, back up the database, then start one \
             Server with {QUIESCE_MIGRATIONS_ENV}=allow",
            quiesce.join(", ")
        )));
    }
    lease.ensure_owned().await?;
    query(CORE_SCHEMA_MIGRATIONS_TABLE_SQL)
        .execute(pool)
        .await?;
    for (migration_index, migration) in pending.iter().enumerate() {
        tracing::info!(
            version = migration.version,
            mode = migration.mode.as_str(),
            steps = migration.steps.len(),
            "applying core schema migration"
        );
        for (step_index, step) in migration.steps.iter().enumerate() {
            apply_core_schema_migration_step(pool, database, lease, *step).await?;
            if let Some(callback) = hook.as_deref_mut() {
                callback(MigrationTestHookPoint::AfterStep {
                    migration_index,
                    step_index,
                })
                .await?;
            }
        }
        lease.ensure_owned().await?;
        if let Some(callback) = hook.as_deref_mut() {
            callback(MigrationTestHookPoint::BeforeLedgerInsert { migration_index }).await?;
        }
        let progressed = query(
            "INSERT INTO astra_schema_migrations (component, version, checksum, mode)
             SELECT component, ?, ?, ? FROM astra_schema_contracts
             WHERE component = ? AND bootstrap_holder_id = ? AND bootstrap_expires_at > NOW(6)",
        )
        .bind(migration.version)
        .bind(migration.checksum())
        .bind(migration.mode.as_str())
        .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
        .bind(lease.holder_id())
        .execute(pool)
        .await?;
        if progressed.rows_affected() != 1 {
            return Err(sqlx::Error::Protocol(format!(
                "core schema bootstrap lost its lease after migration {}",
                migration.version
            )));
        }
        tracing::info!(version = migration.version, "core schema migration applied");
    }
    Ok(())
}

pub async fn load_core_schema_table_contracts(
    pool: &sqlx::Pool<MySql>,
) -> Result<Vec<CoreSchemaTableSpec>, sqlx::Error> {
    schema_table_contracts_for(pool, CORE_SCHEMA_CONTRACT_VERSION).await
}

async fn schema_table_contracts_for(
    pool: &sqlx::Pool<MySql>,
    version: &str,
) -> Result<Vec<CoreSchemaTableSpec>, sqlx::Error> {
    let manifest = sqlx::query_scalar::<_, Option<String>>(
        "SELECT table_manifest_json FROM astra_schema_contracts
         WHERE component = ? AND contract_version = ?",
    )
    .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
    .bind(version)
    .fetch_optional(pool)
    .await?
    .flatten();
    manifest.map_or_else(
        || Ok(Vec::new()),
        |json| {
            serde_json::from_str(&json).map_err(|error| {
                sqlx::Error::Protocol(format!("invalid core schema table manifest: {error}"))
            })
        },
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CoreSchemaCatalogState {
    Ready,
    Missing(Vec<String>),
    Invalid(String),
}

async fn inspect_core_schema_catalog(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    contracts: &[CoreSchemaTableSpec],
    version: &str,
) -> Result<CoreSchemaCatalogState, sqlx::Error> {
    let rows = query("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?")
        .bind(database)
        .fetch_all(pool)
        .await?;
    let existing = rows
        .into_iter()
        .map(|row| row.try_get::<String, _>("TABLE_NAME"))
        .collect::<Result<BTreeSet<_>, _>>()?;
    if contracts.is_empty() {
        return Ok(CoreSchemaCatalogState::Invalid(
            "core schema table authority is empty for the published contract".to_string(),
        ));
    }
    if version == CORE_SCHEMA_CONTRACT_VERSION {
        let mut expected = core_schema_declarations()?.tables;
        for table in contracts {
            if expected.remove(&table.name).as_ref() != Some(table) {
                return Ok(CoreSchemaCatalogState::Invalid(format!(
                    "invalid {} schema declaration for {version}",
                    table.name
                )));
            }
        }
        if let Some(name) = expected.keys().next() {
            return Ok(CoreSchemaCatalogState::Invalid(format!(
                "missing {name} schema declaration for {version}"
            )));
        }
    }
    let mut table_names = BTreeSet::new();
    let malformed = contracts
        .iter()
        .filter(|table| {
            table.name.trim().is_empty()
                || table.owner.trim().is_empty()
                || table.ddl_sha256.len() != 64
                || !table_names.insert(&table.name)
        })
        .map(|table| table.name.clone())
        .collect::<Vec<_>>();
    if !malformed.is_empty() {
        return Ok(CoreSchemaCatalogState::Invalid(format!(
            "core schema table authority contains malformed claims: {}",
            malformed.join(", ")
        )));
    }
    let missing = contracts
        .iter()
        .filter(|table| !existing.contains(&table.name))
        .map(|table| format!("{} (owner={})", table.name, table.owner))
        .collect::<Vec<_>>();
    if missing.is_empty() {
        Ok(CoreSchemaCatalogState::Ready)
    } else {
        Ok(CoreSchemaCatalogState::Missing(missing))
    }
}

async fn verify_core_schema_catalog(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    contracts: &[CoreSchemaTableSpec],
    version: &str,
) -> Result<(), sqlx::Error> {
    match inspect_core_schema_catalog(pool, database, contracts, version).await? {
        CoreSchemaCatalogState::Ready => Ok(()),
        CoreSchemaCatalogState::Missing(missing) => Err(sqlx::Error::Protocol(format!(
            "core schema catalog is incomplete for {version}: missing {}",
            missing.join(", ")
        ))),
        CoreSchemaCatalogState::Invalid(message) => Err(sqlx::Error::Protocol(message)),
    }
}

async fn publish_core_schema_contract(
    pool: &sqlx::Pool<MySql>,
    holder_id: &str,
    declarations: &[CoreSchemaTableSpec],
) -> Result<(), sqlx::Error> {
    let manifest = serde_json::to_string(declarations).map_err(|error| {
        sqlx::Error::Protocol(format!(
            "failed to encode core schema table manifest: {error}"
        ))
    })?;
    let result = query(
        "UPDATE astra_schema_contracts
         SET contract_version = ?, table_manifest_json = ?, completed_at = NOW(6)
         WHERE component = ? AND bootstrap_holder_id = ? AND bootstrap_expires_at > NOW(6)",
    )
    .bind(CORE_SCHEMA_CONTRACT_VERSION)
    .bind(manifest)
    .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
    .bind(holder_id)
    .execute(pool)
    .await?;
    if result.rows_affected() != 1 {
        return Err(sqlx::Error::Protocol(
            "core schema bootstrap lost its lease before publishing completion".to_string(),
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CoreSchemaVisibility {
    Visible,
    Lag(String),
}

async fn verify_core_schema_visible(
    pool: &sqlx::Pool<MySql>,
    database: &str,
) -> Result<CoreSchemaVisibility, sqlx::Error> {
    let persisted = sqlx::query_scalar::<_, Option<String>>(
        "SELECT contract_version FROM astra_schema_contracts WHERE component = ?",
    )
    .bind(CORE_SCHEMA_CONTRACT_COMPONENT)
    .fetch_optional(pool)
    .await?
    .flatten();
    if persisted.as_deref() != Some(CORE_SCHEMA_CONTRACT_VERSION) {
        return Ok(CoreSchemaVisibility::Lag(
            "core schema completion marker is not visible on a fresh connection".to_string(),
        ));
    }
    // The published table authority is the readiness boundary. A fixed probe
    // list inevitably drifts whenever a new runtime table is added and can
    // report ready while a fresh connection still cannot see that table.
    let manifest = load_core_schema_table_contracts(pool).await?;
    match inspect_core_schema_catalog(pool, database, &manifest, CORE_SCHEMA_CONTRACT_VERSION)
        .await?
    {
        CoreSchemaCatalogState::Ready => Ok(CoreSchemaVisibility::Visible),
        CoreSchemaCatalogState::Missing(missing) => Ok(CoreSchemaVisibility::Lag(format!(
            "canonical tables are not visible: {}",
            missing.join(", ")
        ))),
        CoreSchemaCatalogState::Invalid(message) => Err(sqlx::Error::Protocol(message)),
    }
}

async fn wait_for_core_schema_visibility(
    settings: &MatrixOneSettings,
    fresh_database_bootstrap: bool,
) -> Result<(), sqlx::Error> {
    let mut verify_settings = settings.clone();
    verify_settings.db_pool_max_connections = 1;
    verify_settings.db_pool_min_connections = 0;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let connect_verify_pool = if fresh_database_bootstrap {
            connect_newly_created_matrixone_database(&verify_settings).await
        } else {
            connect_matrixone(&verify_settings).await
        };
        let verify_pool = BootstrapPool::new(connect_verify_pool?, 1);
        let visibility_result =
            verify_core_schema_visible(verify_pool.pool(), &settings.database).await;
        let visibility_result =
            finish_bootstrap_operation(visibility_result, verify_pool.release().await);
        match visibility_result {
            Ok(CoreSchemaVisibility::Visible) => return Ok(()),
            Ok(CoreSchemaVisibility::Lag(_)) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Ok(CoreSchemaVisibility::Lag(reason)) => {
                return Err(sqlx::Error::Protocol(format!(
                    "core schema contract was published but remained invisible to fresh connections: {reason}"
                )));
            }
            Err(error) => return Err(error),
        }
    }
}

fn unique_event_ids(event_ids: &[String]) -> Vec<&str> {
    let mut seen = HashSet::new();
    event_ids
        .iter()
        .map(String::as_str)
        .filter(|event_id| !event_id.trim().is_empty() && seen.insert(*event_id))
        .collect()
}

pub fn normalized_parent_event_ids(
    primary_parent_event_id: Option<&str>,
    parent_event_ids: Option<&[String]>,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    if let Some(primary_parent_event_id) = primary_parent_event_id.map(str::trim)
        && !primary_parent_event_id.is_empty()
        && seen.insert(primary_parent_event_id.to_string())
    {
        out.push(primary_parent_event_id.to_string());
    }

    if let Some(parent_event_ids) = parent_event_ids {
        for parent_event_id in parent_event_ids {
            let parent_event_id = parent_event_id.trim();
            if parent_event_id.is_empty() {
                continue;
            }
            if seen.insert(parent_event_id.to_string()) {
                out.push(parent_event_id.to_string());
            }
        }
    }

    out
}

pub async fn agent_session_exists_for_user<'e, E>(
    executor: E,
    session_id: &str,
    user_id: &str,
) -> Result<bool, sqlx::Error>
where
    E: Executor<'e, Database = MySql>,
{
    let row =
        query("SELECT 1 AS owned FROM agent_sessions WHERE session_id = ? AND user_id = ? LIMIT 1")
            .bind(session_id)
            .bind(user_id)
            .fetch_optional(executor)
            .await?;
    Ok(row.is_some())
}

/// Facts established while admitting a session-scoped write.
///
/// These values are valid only for the immediate mutation in the surrounding
/// transaction, before that transaction mutates the admitted session row.
/// They are deliberately not a process-wide cache: the row lock held by the
/// admission transaction is what makes the snapshot safe to reuse.
#[derive(Debug, PartialEq, Eq)]
pub struct SessionWriteAdmissionFacts {
    pub(crate) user_id: String,
    pub(crate) session_id: String,
    pub(crate) last_event_id: Option<String>,
    tenant_id: Option<String>,
}

impl SessionWriteAdmissionFacts {
    pub fn tenant_id(&self) -> Option<&str> {
        self.tenant_id.as_deref()
    }
}

/// 一批事件共用一次 Run 归属读取。Run ID 全局唯一，不能用事件提供的 ID
/// 给会话分配租户，只能用它核对已经锁定的会话。
pub struct EventRunTenants {
    runs: HashMap<String, (String, String, Option<String>)>,
}

impl EventRunTenants {
    pub async fn load<'a>(
        tx: &mut sqlx::Transaction<'_, MySql>,
        run_ids: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self, sqlx::Error> {
        let ids = run_ids.into_iter().collect::<BTreeSet<_>>();
        let mut runs = HashMap::with_capacity(ids.len());
        if !ids.is_empty() {
            let mut query = QueryBuilder::<MySql>::new(
                "SELECT run_id, user_id, session_id, tenant_id FROM agent_runs WHERE run_id IN (",
            );
            let mut values = query.separated(", ");
            for id in ids {
                values.push_bind(id);
            }
            query.push(")");
            for row in query.build().fetch_all(&mut **tx).await? {
                runs.insert(
                    row.try_get("run_id")?,
                    (
                        row.try_get("user_id")?,
                        row.try_get("session_id")?,
                        row.try_get("tenant_id")?,
                    ),
                );
            }
        }
        Ok(Self { runs })
    }

    pub fn matches(&self, session: &SessionWriteAdmissionFacts, run_id: Option<&str>) -> bool {
        let Some(id) = run_id else { return true };
        let Some((user, session_id, tenant)) = self.runs.get(id) else {
            // 原生 CLI 日志可携带仅本地存在的 Run ID，这类事件始终没有分享归属。
            return session.tenant_id.is_none();
        };
        user == &session.user_id
            && session_id == &session.session_id
            && tenant == &session.tenant_id
    }
}

/// Transaction-local identity and status protected by lifecycle -> Session
/// admission. Actual Runs and invocation custody own execution occupancy.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SessionExecutionAdmissionFacts {
    user_id: String,
    session_id: String,
}

impl SessionExecutionAdmissionFacts {
    pub(crate) fn belongs_to(&self, user_id: &str, session_id: &str) -> bool {
        self.user_id == user_id && self.session_id == session_id
    }
}

/// Admit one transaction that will append owner-scoped session child rows.
///
/// Existing sessions are locked before any child insert and deleting
/// identities fail closed. Callers that support offline/lazy roots may create
/// a missing parent, but only through the lifecycle-fence-gated canonical
/// upsert. The lock is held until the caller commits or rolls back.
pub async fn admit_session_event_write<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
    allow_lazy_create: bool,
) -> Result<(), sqlx::Error>
where
    T: TransactionConnection,
{
    admit_session_event_write_with_facts(tx, session_id, user_id, allow_lazy_create)
        .await
        .map(|_| ())
}

/// Lock the lifecycle fence and the current Session row in their canonical order.
async fn lock_session_write_row<T: TransactionConnection>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
    include_scope: bool,
) -> Result<Option<sqlx::mysql::MySqlRow>, sqlx::Error> {
    // The durable lifecycle fence is the first and shared lock for every
    // session-child write. A completed or pending delete is an authoritative
    // admission rejection, while storage and consistency failures retain
    // their original error identity.
    match lock_agent_session_write_fence(tx, session_id, user_id).await {
        Ok(()) => {}
        Err(sqlx::Error::Protocol(message))
            if message == "session has a durable deletion fence" =>
        {
            return Err(sqlx::Error::RowNotFound);
        }
        Err(error) => return Err(error),
    }
    let mut query =
        sqlx::QueryBuilder::<MySql>::new("SELECT user_id, session_id, status, last_event_id");
    if include_scope {
        query.push(", ");
        crate::session_fork_coordinator::push_provider_session_scope(
            &mut query, user_id, session_id,
        );
    } else {
        query.push(", tenant_id");
    }
    query
        .push(" FROM agent_sessions WHERE user_id = ")
        .push_bind(user_id)
        .push(" AND session_id = ")
        .push_bind(session_id)
        .push(" LIMIT 1 FOR UPDATE");
    let row = query.build().fetch_optional(&mut **tx).await?;
    if let Some(row) = &row
        && row.try_get::<String, _>("status")? == "deleting"
    {
        return Err(sqlx::Error::RowNotFound);
    }
    Ok(row)
}

/// Admit a session-child write and return the locked session status.
///
/// The unit-returning wrapper above remains the default for callers that do
/// not need the fact. Transaction boundaries that immediately inspect the
/// same row should use this variant to avoid a duplicate `FOR UPDATE` read.
pub async fn admit_session_event_write_with_facts<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
    allow_lazy_create: bool,
) -> Result<SessionWriteAdmissionFacts, sqlx::Error>
where
    T: TransactionConnection,
{
    if let Some(row) = lock_session_write_row(tx, session_id, user_id, false).await? {
        return Ok(SessionWriteAdmissionFacts {
            user_id: row.try_get("user_id")?,
            session_id: row.try_get("session_id")?,
            last_event_id: row.try_get("last_event_id")?,
            tenant_id: row.try_get("tenant_id")?,
        });
    }
    if !allow_lazy_create {
        return Err(sqlx::Error::RowNotFound);
    }
    match upsert_admitted_session_event_count(tx, session_id, user_id, 0, None).await {
        Ok(()) | Err(sqlx::Error::RowNotFound) => {}
        Err(error) => return Err(error),
    }
    let created = sqlx::query(
        "SELECT user_id, session_id, last_event_id, tenant_id FROM agent_sessions
         WHERE user_id = ? AND session_id = ? AND status <> 'deleting'
         LIMIT 1 FOR UPDATE",
    )
    .bind(user_id)
    .bind(session_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(row) = created {
        Ok(SessionWriteAdmissionFacts {
            user_id: row.try_get("user_id")?,
            session_id: row.try_get("session_id")?,
            last_event_id: row.try_get("last_event_id")?,
            tenant_id: row.try_get("tenant_id")?,
        })
    } else {
        Err(sqlx::Error::RowNotFound)
    }
}

/// Establish the only supported lock order for a transaction that mutates a
/// run and any session-scoped execution authority derived from it.
///
/// The caller supplies the session identity it already owns. We first fence
/// the active, non-deleted session, then may the caller lock or mutate Run rows. Sessions without an active run
/// still use this fence, so run creation cannot race an idle handoff check.
pub async fn admit_session_execution_write<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
) -> Result<(), sqlx::Error>
where
    T: TransactionConnection,
{
    admit_session_execution_write_with_facts(tx, session_id, user_id)
        .await
        .map(|_| ())
}

/// Establish lifecycle and owned Session admission once. Ordinary mutations
/// do not rediscover occupancy; independent creation checks actual owners.
pub(crate) async fn admit_session_execution_write_with_facts<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
) -> Result<SessionExecutionAdmissionFacts, sqlx::Error>
where
    T: TransactionConnection,
{
    admit_session_event_write(tx, session_id, user_id, false).await?;

    Ok(SessionExecutionAdmissionFacts {
        user_id: user_id.to_string(),
        session_id: session_id.to_string(),
    })
}

/// A standalone Context root need not have a Server display Session. Lock an
/// existing display row when present, preserving the same deletion/Session order;
/// absence never becomes an active-Session proof usable to create a Run.
pub(crate) async fn admit_context_execution_write_with_facts<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
) -> Result<SessionExecutionAdmissionFacts, sqlx::Error>
where
    T: TransactionConnection,
{
    match lock_agent_session_write_fence_state(tx, session_id, user_id).await? {
        AgentSessionWriteFenceState::Writable => {}
        AgentSessionWriteFenceState::PendingDelete
        | AgentSessionWriteFenceState::CompletedDelete => return Err(sqlx::Error::RowNotFound),
        AgentSessionWriteFenceState::Missing => {
            return Err(sqlx::Error::Protocol(
                "session lifecycle fence disappeared before it could be locked".into(),
            ));
        }
    }
    let status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM agent_sessions WHERE user_id = ? AND session_id = ? LIMIT 1 FOR UPDATE",
    )
    .bind(user_id)
    .bind(session_id)
    .fetch_optional(&mut **tx)
    .await?;
    if status.as_deref() == Some("deleting") {
        return Err(sqlx::Error::RowNotFound);
    }
    Ok(SessionExecutionAdmissionFacts {
        user_id: user_id.to_string(),
        session_id: session_id.to_string(),
    })
}

/// Read the actual execution owners for one explicit user/Session. Each inner
/// query must bind its own scope: MatrixOne may otherwise apply LIMIT before
/// decorrelating an EXISTS, letting another Session hide this one's owner.
/// Callers retain the lifecycle/Session fence and current-read locks.
fn push_session_active_runs(
    query: &mut sqlx::QueryBuilder<MySql>,
    user_id: &str,
    session_id: &str,
    except_run_id: Option<&str>,
) {
    query.push("CAST((EXISTS (SELECT 1 FROM agent_runs activity WHERE activity.user_id = ")
        .push_bind(user_id).push(" AND activity.session_id = ").push_bind(session_id)
        .push(" AND (activity.status IN ('running', 'waiting') OR (activity.status = 'paused' AND activity.waiting_for IS NOT NULL))");
    if let Some(run_id) = except_run_id {
        query.push(" AND activity.run_id <> ").push_bind(run_id);
    }
    query.push(" LIMIT 1 FOR UPDATE) OR EXISTS (SELECT 1 FROM agent_runs executor WHERE executor.user_id = ")
        .push_bind(user_id).push(" AND executor.session_id = ").push_bind(session_id)
        .push(" AND executor.owner_lease_expires_at >= NOW(6) AND executor.owner_pod_id IS NOT NULL");
    if let Some(run_id) = except_run_id {
        query.push(" AND executor.run_id <> ").push_bind(run_id);
    }
    query.push(" LIMIT 1 FOR UPDATE)) AS SIGNED) AS execution_active");
}

fn push_session_execution_activity(
    query: &mut sqlx::QueryBuilder<MySql>,
    user_id: &str,
    session_id: &str,
    except_run_id: Option<&str>,
) {
    push_session_active_runs(query, user_id, session_id, except_run_id);
    query
        .push(
            ", CAST(EXISTS (SELECT 1 FROM tool_invocation_ledger custody WHERE custody.user_id = ",
        )
        .push_bind(user_id)
        .push(" AND custody.session_id = ")
        .push_bind(session_id)
        .push(" AND custody.state IN ('prepared', 'dispatched', 'outcome_unknown')");
    if let Some(run_id) = except_run_id {
        query.push(" AND custody.run_id <> ").push_bind(run_id);
    }
    query.push(" LIMIT 1 FOR UPDATE) AS SIGNED) AS execution_debt");
}

#[derive(Debug)]
pub(crate) struct SessionExecutionActivity {
    pub(crate) active_run: bool,
    pub(crate) unresolved_invocations: bool,
}

impl SessionExecutionActivity {
    pub(crate) fn is_idle(&self) -> bool {
        !self.active_run && !self.unresolved_invocations
    }

    fn from_row(row: &sqlx::mysql::MySqlRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            active_run: row.try_get::<i64, _>("execution_active")? != 0,
            unresolved_invocations: row.try_get::<i64, _>("execution_debt")? != 0,
        })
    }
}

pub(crate) enum RunSessionAdmission {
    Active(
        Option<bool>,
        Option<crate::session_fork_coordinator::ProviderSessionScopeFacts>,
    ),
    Busy,
    Inactive,
}

impl RunSessionAdmission {
    fn from_locked_row(
        row: &sqlx::mysql::MySqlRow,
        user_id: &str,
        session_id: &str,
        include_scope: bool,
        capture: Option<bool>,
    ) -> Result<Self, sqlx::Error> {
        let scope = include_scope
            .then(|| {
                crate::session_fork_coordinator::ProviderSessionScopeFacts::from_row(
                    row, user_id, session_id,
                )
            })
            .transpose()?;
        Ok(Self::Active(capture, scope))
    }
}

/// Child and retry Runs share the event-write fence, but also need the
/// provider binding for admission. Neither path may lazily create a Session.
pub(crate) async fn admit_dependent_run_creation<T: TransactionConnection>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
) -> Result<RunSessionAdmission, sqlx::Error> {
    let include_scope = crate::session_fork_coordinator::provider_session_namespace(user_id);
    let row = lock_session_write_row(tx, session_id, user_id, include_scope)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;
    RunSessionAdmission::from_locked_row(&row, user_id, session_id, include_scope, None)
}

/// Check occupancy and capture options in the existing locked Session read.
/// Excluding this Run key still permits unique-key replay without granting a
/// duplicate execution.
pub(crate) async fn admit_independent_run_creation<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
    run_id: &str,
) -> Result<RunSessionAdmission, sqlx::Error>
where
    T: TransactionConnection,
{
    lock_agent_session_write_fence(tx, session_id, user_id)
        .await
        .map_err(|error| match error {
            sqlx::Error::Protocol(message) if message == "session has a durable deletion fence" => {
                sqlx::Error::RowNotFound
            }
            error => error,
        })?;
    let mut query = sqlx::QueryBuilder::<MySql>::new(
        "SELECT session.status, CAST(CASE \
         WHEN JSON_TYPE(session.metadata) = 'OBJECT' \
          AND JSON_TYPE(JSON_EXTRACT(session.metadata, '$.full_llm_capture')) = 'BOOLEAN' \
         THEN CASE JSON_UNQUOTE(JSON_EXTRACT(session.metadata, '$.full_llm_capture')) \
          WHEN 'true' THEN 1 WHEN 'false' THEN 0 ELSE -1 END \
         ELSE NULL END AS SIGNED) AS full_llm_capture_override, ",
    );
    let include_scope = crate::session_fork_coordinator::provider_session_namespace(user_id);
    if include_scope {
        crate::session_fork_coordinator::push_provider_session_scope(
            &mut query, user_id, session_id,
        );
        query.push(", ");
    }
    push_session_active_runs(&mut query, user_id, session_id, Some(run_id));
    query
        .push(" FROM agent_sessions session WHERE session.user_id = ")
        .push_bind(user_id)
        .push(" AND session.session_id = ")
        .push_bind(session_id)
        .push(" LIMIT 1 FOR UPDATE");
    let row = query
        .build()
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;
    let status: String = row.try_get("status")?;
    match status.as_str() {
        "active" => {}
        "ended" | "closed" | astra_core::STATUS_CANCELLED | astra_core::STATUS_PAUSED => {
            return Ok(RunSessionAdmission::Inactive);
        }
        _ => return Err(sqlx::Error::RowNotFound),
    }
    if row.try_get::<i64, _>("execution_active")? != 0 {
        return Ok(RunSessionAdmission::Busy);
    }
    let capture = match row.try_get::<Option<i64>, _>("full_llm_capture_override")? {
        None => None,
        Some(0) => Some(false),
        Some(1) => Some(true),
        Some(_) => {
            return Err(sqlx::Error::Protocol(
                "invalid session capture override".into(),
            ));
        }
    };
    RunSessionAdmission::from_locked_row(&row, user_id, session_id, include_scope, capture)
}

/// Read live Run owners under an existing Session fence. Old unknown tool
/// outcomes remain in their invocation ledger, but are not live Run owners.
pub(crate) async fn session_has_active_run<T>(
    tx: &mut T,
    user_id: &str,
    session_id: &str,
    except_run_id: Option<&str>,
) -> Result<bool, sqlx::Error>
where
    T: TransactionConnection,
{
    let mut query = sqlx::QueryBuilder::<MySql>::new("SELECT ");
    push_session_active_runs(&mut query, user_id, session_id, except_run_id);
    let row = query.build().fetch_one(&mut **tx).await?;
    Ok(row.try_get::<i64, _>("execution_active")? != 0)
}

/// Read actual Run/lease/effect custody under an already held Session fence.
/// Resume may exclude its exact Run only after checkpoint/custody validation.
pub(crate) async fn session_execution_activity<T>(
    tx: &mut T,
    user_id: &str,
    session_id: &str,
    except_run_id: Option<&str>,
) -> Result<SessionExecutionActivity, sqlx::Error>
where
    T: TransactionConnection,
{
    let mut query = sqlx::QueryBuilder::<MySql>::new("SELECT ");
    push_session_execution_activity(&mut query, user_id, session_id, except_run_id);
    let row = query.build().fetch_one(&mut **tx).await?;
    SessionExecutionActivity::from_row(&row)
}

/// Admit a Session and require an exact run when the caller has no
/// authoritative run lookup of its own. Callers that read the run should use
/// session/execution admission followed by that locking read, not both.
pub async fn admit_session_scoped_run_write<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
    run_id: &str,
) -> Result<(), sqlx::Error>
where
    T: TransactionConnection,
{
    admit_session_execution_write(tx, session_id, user_id).await?;
    let run_exists: Option<i32> = query_scalar(
        "SELECT 1 FROM agent_runs
         WHERE user_id = ? AND session_id = ? AND run_id = ? LIMIT 1 FOR UPDATE",
    )
    .bind(user_id)
    .bind(session_id)
    .bind(run_id)
    .fetch_optional(&mut **tx)
    .await?;
    if run_exists.is_none() {
        return Err(sqlx::Error::RowNotFound);
    }
    Ok(())
}

pub async fn agent_event_exists_for_user_session<'e, E>(
    executor: E,
    event_id: &str,
    session_id: &str,
    user_id: &str,
) -> Result<bool, sqlx::Error>
where
    E: Executor<'e, Database = MySql>,
{
    let row = query(
        "SELECT 1 AS owned FROM agent_events \
         WHERE event_id = ? AND session_id = ? AND user_id = ? LIMIT 1",
    )
    .bind(event_id)
    .bind(session_id)
    .bind(user_id)
    .fetch_optional(executor)
    .await?;
    Ok(row.is_some())
}

pub async fn bump_agent_session_event_count<'e, E>(
    executor: E,
    session_id: &str,
    user_id: &str,
    delta: i64,
    last_event_id: Option<&str>,
) -> Result<(), sqlx::Error>
where
    E: Executor<'e, Database = MySql>,
{
    let result = if delta >= 0 {
        query(
            "UPDATE agent_sessions \
             SET event_count = event_count + ?, \
                 updated_at = IF(last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), updated_at), \
                 last_active_at = IF(last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), last_active_at), \
                 last_event_id = COALESCE(?, last_event_id) \
             WHERE session_id = ? AND user_id = ?",
        )
        .bind(delta)
        .bind(last_event_id)
        .bind(session_id)
        .bind(user_id)
        .execute(executor)
        .await?
    } else {
        let decrement = delta.saturating_abs();
        query(
            "UPDATE agent_sessions \
             SET event_count = CASE \
                     WHEN event_count >= ? THEN event_count - ? \
                     ELSE 0 \
                 END, \
                 updated_at = IF(last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), updated_at), \
                 last_active_at = IF(last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), last_active_at), \
                 last_event_id = COALESCE(?, last_event_id) \
             WHERE session_id = ? AND user_id = ?",
        )
        .bind(decrement)
        .bind(decrement)
        .bind(last_event_id)
        .bind(session_id)
        .bind(user_id)
        .execute(executor)
        .await?
    };
    if result.rows_affected() == 0 {
        return Err(sqlx::Error::RowNotFound);
    }
    Ok(())
}

/// Apply only newly captured ingestion effects to already admitted session rows.
/// Keys must be the stored identities returned by session admission, with one
/// entry per row. The surrounding transaction owns their lifecycle fences.
pub(crate) async fn apply_ingestion_session_effects(
    tx: &mut sqlx::Transaction<'_, MySql>,
    deltas: &std::collections::BTreeMap<(String, String), (i64, bool)>,
) -> Result<(), sqlx::Error> {
    if deltas.is_empty() {
        return Ok(());
    }
    if let Some(((user_id, session_id), (delta, false))) = deltas.first_key_value()
        && deltas.len() == 1
    {
        return bump_agent_session_event_count(&mut **tx, session_id, user_id, *delta, None).await;
    }
    let mut builder = QueryBuilder::<MySql>::new("UPDATE agent_sessions AS s JOIN (");
    for (index, ((user_id, session_id), (delta, ended))) in deltas.iter().enumerate() {
        if index > 0 {
            builder.push(" UNION ALL ");
        }
        builder
            .push("SELECT ")
            .push_bind(user_id)
            .push(" AS user_id, ")
            .push_bind(session_id)
            .push(" AS session_id, ")
            .push_bind(*delta)
            .push(" AS delta, ")
            .push_bind(*ended)
            .push(" AS ended");
    }
    builder.push(
        ") AS d ON s.user_id = d.user_id AND s.session_id = d.session_id \
         SET s.event_count = s.event_count + d.delta, \
         s.updated_at = IF(s.last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), s.updated_at), \
         s.last_active_at = IF(s.last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), s.last_active_at), \
         s.ended_at = IF(d.ended AND s.status NOT IN ('ended', 'deleting'), NOW(), s.ended_at), \
         s.status = IF(d.ended AND s.status NOT IN ('ended', 'deleting'), 'ended', s.status) WHERE ",
    );
    let mut candidates = builder.separated(" OR ");
    for (user_id, session_id) in deltas.keys() {
        candidates
            .push("(s.user_id = ")
            .push_bind_unseparated(user_id)
            .push_unseparated(" AND s.session_id = ")
            .push_bind_unseparated(session_id)
            .push_unseparated(")");
    }
    let result = builder.build().execute(&mut **tx).await?;
    if usize::try_from(result.rows_affected()).ok() != Some(deltas.len()) {
        return Err(sqlx::Error::Protocol(
            "ingestion effects did not update every admitted session".into(),
        ));
    }
    Ok(())
}

const ADD_AGENT_SESSION_EVENT_COUNT_OR_CREATE_SQL: &str = "INSERT INTO agent_sessions \
         (session_id, user_id, status, event_count, last_event_id, created_at, updated_at, last_active_at) \
         VALUES (?, ?, 'active', ?, ?, NOW(6), NOW(6), NOW(6)) \
         ON DUPLICATE KEY UPDATE \
         event_count = event_count + VALUES(event_count), \
         last_event_id = COALESCE(VALUES(last_event_id), last_event_id), \
         updated_at = IF(last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), updated_at), \
         last_active_at = IF(last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), last_active_at)";

/// The state observed after locking a durable session lifecycle fence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentSessionWriteFenceState {
    Writable,
    PendingDelete,
    CompletedDelete,
    Missing,
}

/// Lock an existing durable lifecycle fence without creating one.
///
/// Maintenance uses this form to serialize with session-bound writers while
/// retaining the distinction between a delete still owned by reconciliation
/// and a completed durable deletion fence.
pub async fn lock_existing_agent_session_write_fence<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
) -> Result<AgentSessionWriteFenceState, sqlx::Error>
where
    T: TransactionConnection,
{
    let row = query(
        "SELECT delete_requested_at, database_deleted_at \
         FROM agent_session_lifecycle_fences \
         WHERE user_id = ? AND session_id = ? FOR UPDATE",
    )
    .bind(user_id)
    .bind(session_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(AgentSessionWriteFenceState::Missing);
    };
    let delete_requested_at: Option<chrono::NaiveDateTime> = row.try_get("delete_requested_at")?;
    let database_deleted_at: Option<chrono::NaiveDateTime> = row.try_get("database_deleted_at")?;
    Ok(match (delete_requested_at, database_deleted_at) {
        (None, None) => AgentSessionWriteFenceState::Writable,
        (Some(_), None) => AgentSessionWriteFenceState::PendingDelete,
        (_, Some(_)) => AgentSessionWriteFenceState::CompletedDelete,
    })
}

/// Acquire the durable lifecycle fence for one session-bound write.
///
/// The fence row is created before the session root and survives hard delete.
/// Every session-bound write must call this in the same transaction. A delete
/// request locks the same row before removing data, so an already-queued
/// writer either commits before the delete or observes the completed fence and rolls
/// its whole transaction back.
pub async fn lock_agent_session_write_fence<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
) -> Result<(), sqlx::Error>
where
    T: TransactionConnection,
{
    match lock_agent_session_write_fence_state(tx, session_id, user_id).await? {
        AgentSessionWriteFenceState::Writable => Ok(()),
        AgentSessionWriteFenceState::PendingDelete
        | AgentSessionWriteFenceState::CompletedDelete => Err(sqlx::Error::Protocol(
            "session has a durable deletion fence".into(),
        )),
        AgentSessionWriteFenceState::Missing => Err(sqlx::Error::Protocol(
            "session lifecycle fence disappeared before it could be locked".into(),
        )),
    }
}

/// Lock the durable lifecycle fence and retain the state for callers that
/// need to distinguish an ordinary writable session from deletion admission.
/// The insert-and-lock sequence is the same as
/// [`lock_agent_session_write_fence`]; exposing the typed state keeps callers
/// from matching storage error strings.
pub async fn lock_agent_session_write_fence_state<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
) -> Result<AgentSessionWriteFenceState, sqlx::Error>
where
    T: TransactionConnection,
{
    Ok(acquire_agent_session_write_fence(tx, session_id, user_id)
        .await?
        .0)
}

/// Return the locked state and whether this transaction inserted the fence.
/// Session creation uses the insertion fact to skip looking up an existing receipt
/// on the first write.
pub(crate) async fn acquire_agent_session_write_fence<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
) -> Result<(AgentSessionWriteFenceState, bool), sqlx::Error>
where
    T: TransactionConnection,
{
    // Session creation establishes the fence before normal child
    // writes. Fast-path the common case so every manifest/event write does not
    // pay an INSERT IGNORE round trip. If this transaction inserted the fence,
    // the inserted row is already write-locked until commit and its nullable
    // deletion fields are known to be clear. Only the duplicate-key path needs
    // a second read to inspect a fence owned by an earlier transaction.
    let state = lock_existing_agent_session_write_fence(tx, session_id, user_id).await?;
    if state != AgentSessionWriteFenceState::Missing {
        return Ok((state, false));
    }
    let result = query(
        "INSERT IGNORE INTO agent_session_lifecycle_fences \
         (session_id, user_id, created_at, updated_at) \
         VALUES (?, ?, NOW(6), NOW(6))",
    )
    .bind(session_id)
    .bind(user_id)
    .execute(&mut **tx)
    .await?;
    if result.rows_affected() > 0 {
        return Ok((AgentSessionWriteFenceState::Writable, true));
    }
    Ok((
        lock_existing_agent_session_write_fence(tx, session_id, user_id).await?,
        false,
    ))
}

pub async fn add_agent_session_event_count_or_create<T>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
    delta: i64,
    last_event_id: Option<&str>,
) -> Result<(), sqlx::Error>
where
    T: TransactionConnection,
{
    if delta < 0 {
        return Err(sqlx::Error::Protocol(
            "add_agent_session_event_count_or_create requires a non-negative delta".into(),
        ));
    }

    lock_agent_session_write_fence(tx, session_id, user_id).await?;

    upsert_admitted_session_event_count(tx, session_id, user_id, delta, last_event_id).await
}

async fn upsert_admitted_session_event_count<T: TransactionConnection>(
    tx: &mut T,
    session_id: &str,
    user_id: &str,
    delta: i64,
    last_event_id: Option<&str>,
) -> Result<(), sqlx::Error> {
    let result = query(ADD_AGENT_SESSION_EVENT_COUNT_OR_CREATE_SQL)
        .bind(session_id)
        .bind(user_id)
        .bind(delta)
        .bind(last_event_id)
        .execute(&mut **tx)
        .await?;
    if result.rows_affected() == 0 {
        return Err(sqlx::Error::RowNotFound);
    }
    Ok(())
}

pub async fn touch_agent_session_activity<'e, E>(
    executor: E,
    session_id: &str,
    user_id: &str,
    last_event_id: Option<&str>,
) -> Result<(), sqlx::Error>
where
    E: Executor<'e, Database = MySql> + Copy,
{
    let result = query(
        "UPDATE agent_sessions \
         SET updated_at = IF(last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), updated_at), \
             last_active_at = IF(last_active_at < DATE_SUB(NOW(6), INTERVAL 1 SECOND), NOW(6), last_active_at), \
             last_event_id = COALESCE(?, last_event_id) \
         WHERE session_id = ? AND user_id = ?",
    )
    .bind(last_event_id)
    .bind(session_id)
    .bind(user_id)
    .execute(executor)
    .await?;
    if result.rows_affected() == 0 {
        let exists = agent_session_exists_for_user(executor, session_id, user_id).await?;
        if !exists {
            return Err(sqlx::Error::RowNotFound);
        }
    }
    Ok(())
}

pub struct AgentEventEdgeInsert<'a> {
    pub user_id: &'a str,
    pub session_id: &'a str,
    pub child_event_id: &'a str,
    pub primary_parent_event_id: Option<&'a str>,
    pub parent_event_ids: &'a [String],
}

pub async fn insert_agent_event_edges_batch<T>(
    tx: &mut T,
    edges: &[AgentEventEdgeInsert<'_>],
) -> Result<(), sqlx::Error>
where
    T: TransactionConnection,
{
    let normalized = edges
        .iter()
        .flat_map(|edge| {
            normalized_parent_event_ids(edge.primary_parent_event_id, Some(edge.parent_event_ids))
                .into_iter()
                .enumerate()
                .map(move |(index, parent_event_id)| (edge, index, parent_event_id))
        })
        .collect::<Vec<_>>();
    if normalized.is_empty() {
        return Ok(());
    }

    // Event/byte limits do not bound the number of normalized parent edges.
    // MySQL allows 65,535 parameters; every edge binds six columns.
    const BINDS_PER_EDGE: usize = 6;
    const EDGES_PER_STATEMENT: usize = 65_535 / BINDS_PER_EDGE;
    for chunk in normalized.chunks(EDGES_PER_STATEMENT) {
        let mut builder = QueryBuilder::<MySql>::new(
            "INSERT INTO agent_event_edges \
         (user_id, session_id, child_event_id, parent_event_id, relation_kind, parent_order) ",
        );
        builder.push_values(chunk, |mut row, (edge, index, parent_event_id)| {
            row.push_bind(edge.user_id)
                .push_bind(edge.session_id)
                .push_bind(edge.child_event_id)
                .push_bind(parent_event_id)
                .push_bind(CAUSAL_EDGE_KIND)
                .push_bind(i32::try_from(*index).unwrap_or(i32::MAX));
        });
        builder.push(
            " ON DUPLICATE KEY UPDATE \
         session_id = VALUES(session_id), \
         parent_order = VALUES(parent_order)",
        );
        builder.build().execute(&mut **tx).await?;
    }
    Ok(())
}

pub async fn insert_agent_event_edges<T>(
    tx: &mut T,
    user_id: &str,
    session_id: &str,
    child_event_id: &str,
    primary_parent_event_id: Option<&str>,
    parent_event_ids: &[String],
) -> Result<(), sqlx::Error>
where
    T: TransactionConnection,
{
    insert_agent_event_edges_batch(
        tx,
        &[AgentEventEdgeInsert {
            user_id,
            session_id,
            child_event_id,
            primary_parent_event_id,
            parent_event_ids,
        }],
    )
    .await
}

pub async fn load_agent_event_parent_ids<'e, E>(
    executor: E,
    user_id: &str,
    event_ids: &[String],
) -> Result<HashMap<String, Vec<String>>, sqlx::Error>
where
    E: sqlx::Executor<'e, Database = MySql>,
{
    let mut out = HashMap::new();
    let event_ids = unique_event_ids(event_ids);
    if event_ids.is_empty() {
        return Ok(out);
    }

    let mut builder = QueryBuilder::<MySql>::new(
        "SELECT child_event_id, parent_event_id \
         FROM agent_event_edges WHERE user_id = ",
    );
    builder.push_bind(user_id);
    builder.push(" AND relation_kind = ");
    builder.push_bind(CAUSAL_EDGE_KIND);
    builder.push(" AND child_event_id IN (");
    let mut separated = builder.separated(", ");
    for event_id in &event_ids {
        separated.push_bind(*event_id);
    }
    separated.push_unseparated(")");
    builder.push(" ORDER BY child_event_id ASC, parent_order ASC, parent_event_id ASC");

    let rows = builder.build().fetch_all(executor).await?;
    for row in rows {
        let child_event_id: String = row.try_get("child_event_id")?;
        let parent_event_id: String = row.try_get("parent_event_id")?;
        out.entry(child_event_id).or_default().push(parent_event_id);
    }
    Ok(out)
}

/// When `ASTRA_AUTO_CREATE_DATABASE=1`, connect to `bootstrap_catalog` and
/// run `CREATE DATABASE IF NOT EXISTS` for [`MatrixOneSettings::database`] before normal DDL.
async fn ensure_matrixone_database_exists(
    settings: &MatrixOneSettings,
    bootstrap_catalog: &str,
) -> Result<(), sqlx::Error> {
    use std::error::Error;

    crate::snapshot_sql::validate_sql_identifier(&settings.database, "matrixone database")
        .map_err(|e| {
            sqlx::Error::Configuration(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                e,
            )) as Box<dyn Error + Send + Sync>)
        })?;
    crate::snapshot_sql::validate_sql_identifier(bootstrap_catalog, "matrixone bootstrap catalog")
        .map_err(|e| {
            sqlx::Error::Configuration(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                e,
            )) as Box<dyn Error + Send + Sync>)
        })?;
    let mut admin_settings = settings.clone();
    admin_settings.database = bootstrap_catalog.to_string();
    admin_settings.db_pool_max_connections = 1;
    admin_settings.db_pool_min_connections = 0;
    let admin_pool = BootstrapPool::new(connect_matrixone(&admin_settings).await?, 1);
    let ddl = format!(
        "CREATE DATABASE IF NOT EXISTS {}",
        crate::snapshot_sql::quote_mysql_identifier(&settings.database)
    );
    let create_result = query(sqlx::AssertSqlSafe(ddl))
        .execute(admin_pool.pool())
        .await
        .map(|_| ());
    finish_bootstrap_operation(create_result, admin_pool.release().await)
}

const FRESH_DATABASE_VISIBILITY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const FRESH_DATABASE_VISIBILITY_RETRY_INTERVAL: std::time::Duration =
    std::time::Duration::from_millis(100);

/// MatrixOne can acknowledge `CREATE DATABASE` before a subsequent new
/// connection can select that database.  Restrict recovery to this exact
/// vendor error: a fresh-database bootstrap must not turn unrelated startup
/// failures into retries.
fn is_fresh_database_visibility_error(error: &sqlx::Error) -> bool {
    let sqlx::Error::Database(database) = error else {
        return false;
    };
    database
        .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
        .is_some_and(|error| is_fresh_database_visibility_error_code(error.number()))
}

fn is_fresh_database_visibility_error_code(number: u16) -> bool {
    number == 1049
}

/// Connect to the target database after this process has just created it.
///
/// This is deliberately separate from ordinary connection setup: retrying is
/// valid only for the bounded metadata-visibility window after an explicit
/// auto-create request.  Returning the last exact error preserves operator
/// diagnostics if MatrixOne does not converge in time.
async fn connect_newly_created_matrixone_database(
    settings: &MatrixOneSettings,
) -> Result<sqlx::Pool<MySql>, sqlx::Error> {
    let deadline = tokio::time::Instant::now() + FRESH_DATABASE_VISIBILITY_TIMEOUT;
    loop {
        match connect_matrixone(settings).await {
            Ok(pool) => {
                // SQLx can construct a pool before it has selected the target
                // catalog. Force one bounded operation here so MatrixOne's
                // post-CREATE 1049 is handled by this fresh-only recovery
                // path rather than escaping later from schema bootstrap.
                let ready = sqlx::query_scalar::<_, i64>("SELECT 1")
                    .fetch_one(&pool)
                    .await
                    .map(|_| ());
                match ready {
                    Ok(()) => return Ok(pool),
                    Err(error) => {
                        let bootstrap_pool =
                            BootstrapPool::new(pool, settings.db_pool_max_connections as u64);
                        let error = finish_bootstrap_operation::<()>(
                            Err(error),
                            bootstrap_pool.release().await,
                        )
                        .expect_err("failed fresh database probe must remain an error");
                        if is_fresh_database_visibility_error(&error)
                            && tokio::time::Instant::now() < deadline
                        {
                            tokio::time::sleep(FRESH_DATABASE_VISIBILITY_RETRY_INTERVAL).await;
                            continue;
                        }
                        return Err(error);
                    }
                }
            }
            Err(error)
                if is_fresh_database_visibility_error(&error)
                    && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(FRESH_DATABASE_VISIBILITY_RETRY_INTERVAL).await;
            }
            Err(error) => return Err(error),
        }
    }
}

fn validate_schema_identifier(raw: &str, kind: &str) -> Result<(), sqlx::Error> {
    use std::error::Error;

    crate::snapshot_sql::validate_sql_identifier(raw, kind).map_err(|e| {
        sqlx::Error::Configuration(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            e,
        )) as Box<dyn Error + Send + Sync>)
    })
}

fn validate_edge_pending_dispatch_text_storage(
    column: &str,
    data_type: &str,
    nullable: bool,
    expected_nullable: bool,
) -> Result<(), sqlx::Error> {
    // MatrixOne reports declared LONGTEXT as TEXT.
    if nullable == expected_nullable
        && (data_type.eq_ignore_ascii_case("longtext") || data_type.eq_ignore_ascii_case("text"))
    {
        return Ok(());
    }
    Err(sqlx::Error::Protocol(format!(
        "edge_pending_dispatch.{column} requires lossless text storage (nullable={expected_nullable}), found {data_type} (nullable={nullable}); {SCHEMA_RECOVERY_GUIDANCE}"
    )))
}

/// Verify custody metadata and lossless request/result storage before readiness.
async fn ensure_edge_pending_dispatch_storage(
    pool: &sqlx::Pool<MySql>,
    database: &str,
) -> Result<(), sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    let rows = query(
        "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, CHARACTER_MAXIMUM_LENGTH \
         FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'edge_pending_dispatch' \
           AND COLUMN_NAME IN ('run_owner_user_id', 'tool_name', 'payload_digest', 'payload_json', 'result_json')",
    )
    .bind(database)
    .fetch_all(pool)
    .await?;
    for (column, expected_nullable, bounded_text) in [
        ("run_owner_user_id", false, Some(("varchar", 128))),
        ("tool_name", true, Some(("varchar", 255))),
        ("payload_digest", false, Some(("char", 64))),
        ("payload_json", true, None),
        ("result_json", true, None),
    ] {
        let row = rows
            .iter()
            .find(|row| {
                row.try_get::<String, _>("COLUMN_NAME")
                    .is_ok_and(|name| name.eq_ignore_ascii_case(column))
            })
            .ok_or_else(|| {
                sqlx::Error::Protocol(format!(
                    "edge_pending_dispatch.{column} is missing after table creation"
                ))
            })?;
        let data_type: String = row.try_get("DATA_TYPE")?;
        let nullable = match row.try_get::<String, _>("IS_NULLABLE")?.as_str() {
            "YES" => true,
            "NO" => false,
            value => {
                return Err(sqlx::Error::Protocol(format!(
                    "edge_pending_dispatch.{column} has invalid IS_NULLABLE value {value}"
                )));
            }
        };
        if let Some((expected_type, expected_width)) = bounded_text {
            let width = row.try_get::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")?;
            if !data_type.eq_ignore_ascii_case(expected_type)
                || nullable != expected_nullable
                || width != Some(expected_width)
            {
                return Err(sqlx::Error::Protocol(format!(
                    "edge_pending_dispatch.{column} requires {expected_type}({expected_width}) (nullable={expected_nullable}); {SCHEMA_RECOVERY_GUIDANCE}"
                )));
            }
        } else {
            validate_edge_pending_dispatch_text_storage(
                column,
                &data_type,
                nullable,
                expected_nullable,
            )?;
        }
    }
    Ok(())
}

async fn existing_table_columns(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    table: &str,
) -> Result<BTreeSet<String>, sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    validate_schema_identifier(table, "matrixone table")?;
    query(
        "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
    )
    .bind(database)
    .bind(table)
    .fetch_all(pool)
    .await?
    .into_iter()
    .map(|row| row.try_get::<String, _>("COLUMN_NAME"))
    .collect::<Result<BTreeSet<_>, _>>()
}

async fn table_exists(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    table: &str,
) -> Result<bool, sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    validate_schema_identifier(table, "matrixone table")?;
    query(
        "SELECT 1 FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? LIMIT 1",
    )
    .bind(database)
    .bind(table)
    .fetch_optional(pool)
    .await
    .map(|row| row.is_some())
}

fn agent_runs_canonical_columns() -> BTreeSet<String> {
    AGENT_RUNS_PRESERVED_COLUMNS
        .iter()
        .chain(AGENT_RUNS_RUNTIME_AUTHORITY_COLUMNS)
        .chain(AGENT_RUNS_WORK_BINDING_COLUMNS)
        .chain(AGENT_RUNS_WORK_ITEM_BINDING_COLUMNS)
        .map(|column| (*column).to_string())
        .collect()
}

async fn verify_work_canonical_schema(
    pool: &sqlx::Pool<MySql>,
    database: &str,
) -> Result<(), sqlx::Error> {
    if table_exists(pool, database, "work_item_attempt_settlements").await? {
        return Err(sqlx::Error::Protocol(format!(
            "obsolete table work_item_attempt_settlements is not accepted by the canonical Work schema; {SCHEMA_RECOVERY_GUIDANCE}"
        )));
    }

    let required_columns: &[(&str, &[&str])] = &[
        ("works", &["goal_text", "last_graph_revision"]),
        ("work_item_revisions", &["parent_revision"]),
        ("work_establishment_operations", &["mutation_triggers_json"]),
        (
            "work_item_attempts",
            &["terminal_graph_revision", "terminal_control_epoch"],
        ),
        (
            "work_branches",
            &[
                "deletion_operation_id",
                "deletion_requested_at",
                "subject_record_revision",
                "subject_branch_revision",
                "subject_graph_revision",
                "subject_ref",
                "subject_revision",
                "subject_source_ref",
                "subject_created_at",
                "subject_updated_at",
            ],
        ),
        ("work_events", &["payload_hash"]),
        (
            "work_branch_control_operations",
            &[
                "forced_authorization_id",
                "handoff_id",
                "executor_token",
                "executor_lease_until",
            ],
        ),
        (
            "work_branch_creation_operations",
            &[
                "session_fork_id",
                "executor_token",
                "executor_lease_expires_at",
            ],
        ),
        ("work_graph_revisions", &["item_count", "edge_count"]),
    ];
    let mut mismatches = Vec::new();
    for &(table, required) in required_columns {
        let observed = existing_table_columns(pool, database, table).await?;
        let missing = required
            .iter()
            .filter(|column| !observed.contains(**column))
            .copied()
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            mismatches.push(format!("{table} missing ({})", missing.join(", ")));
        }
    }

    let required_indexes: &[(&str, &str, &[&str])] = &[
        (
            "work_branches",
            "idx_work_branches_owner_archive",
            &["owner_id", "work_id", "archived_at", "branch_id"],
        ),
        (
            "work_branches",
            "idx_work_branches_deletion",
            &["owner_id", "deletion_operation_id", "deletion_requested_at"],
        ),
        (
            "work_branch_control_operations",
            "idx_work_branch_control_pending",
            &["operation_state", "created_at", "operation_id"],
        ),
        (
            "works",
            "idx_works_owner_created",
            &["owner_id", "created_at", "work_id"],
        ),
        (
            "work_graph_revisions",
            "idx_work_graph_revision_patch_ref",
            &["owner_id", "work_id", "patch_ref", "revision"],
        ),
        (
            "work_item_attempts",
            "uq_work_attempt_terminal_graph",
            &[
                "owner_id",
                "work_id",
                "branch_id",
                "terminal_graph_revision",
            ],
        ),
    ];
    for &(table, index, expected) in required_indexes {
        let observed = existing_index(pool, database, table, index)
            .await?
            .map(|index| index.columns)
            .unwrap_or_default();
        if !observed
            .iter()
            .map(String::as_str)
            .eq(expected.iter().copied())
        {
            mismatches.push(format!(
                "{table}.{index}=({}), expected ({})",
                observed.join(", "),
                expected.join(", ")
            ));
        }
    }

    if mismatches.is_empty() {
        return Ok(());
    }
    Err(sqlx::Error::Protocol(format!(
        "Work tables do not match the canonical schema: {}; {SCHEMA_RECOVERY_GUIDANCE}",
        mismatches.join("; ")
    )))
}

async fn verify_agent_runs_canonical_schema(
    pool: &sqlx::Pool<MySql>,
    database: &str,
) -> Result<(), sqlx::Error> {
    let observed_columns = existing_table_columns(pool, database, AGENT_RUNS_TABLE)
        .await?
        .into_iter()
        .filter(|column| !column.starts_with("__mo_"))
        .collect::<BTreeSet<_>>();
    let expected_columns = agent_runs_canonical_columns();
    let missing_columns = expected_columns
        .difference(&observed_columns)
        .cloned()
        .collect::<Vec<_>>();
    let unexpected_columns = observed_columns
        .difference(&expected_columns)
        .cloned()
        .collect::<Vec<_>>();

    let expected_indexes: &[(&str, &[&str])] = &[
        ("uq_agent_runs_owner_run", &["user_id", "run_id"]),
        (
            "idx_agent_runs_context_recovery",
            &[
                "user_id",
                "session_id",
                "context_recovery_scope",
                "created_at",
                "run_id",
            ],
        ),
        ("uq_agent_runs_run_id", &["run_id"]),
        (
            "idx_agent_runs_user_updated_run",
            &["user_id", "updated_at", "run_id"],
        ),
        (
            "idx_agent_runs_user_session_status_updated",
            &["user_id", "session_id", "status", "updated_at"],
        ),
        (
            "idx_agent_runs_owner_root_depth",
            &["user_id", "root_run_id", "depth", "created_at"],
        ),
        (
            "idx_agent_runs_owner_parent_status_updated",
            &["user_id", "parent_run_id", "status", "updated_at"],
        ),
        ("idx_agent_runs_owner_retry_of", &["user_id", "retry_of"]),
        (
            "idx_agent_runs_owner_lease",
            &["owner_pod_id", "owner_lease_expires_at"],
        ),
        (
            "idx_agent_runs_session_activity",
            &["user_id", "session_id", "status", "waiting_for"],
        ),
        (
            "idx_agent_runs_session_lease",
            &["user_id", "session_id", "owner_lease_expires_at"],
        ),
        (
            "idx_agent_runs_owner_work_branch_created",
            &[
                "user_id",
                "work_id",
                "work_branch_id",
                "created_at",
                "run_id",
            ],
        ),
        (
            "idx_agent_runs_owner_work_item_root_latest",
            &[
                "user_id",
                "work_id",
                "work_branch_id",
                "work_item_id",
                "work_item_revision",
                "parent_run_id",
                "created_at",
                "run_id",
            ],
        ),
    ];
    let mut index_mismatches = Vec::new();
    for &(name, expected_columns) in expected_indexes {
        let observed = existing_index(pool, database, AGENT_RUNS_TABLE, name)
            .await?
            .map(|index| index.columns)
            .unwrap_or_default();
        if !observed
            .iter()
            .map(String::as_str)
            .eq(expected_columns.iter().copied())
        {
            index_mismatches.push(format!(
                "{name}=({}), expected ({})",
                observed.join(", "),
                expected_columns.join(", ")
            ));
        }
    }

    let observed_index_names = query(
        "SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
    )
    .bind(database)
    .bind(AGENT_RUNS_TABLE)
    .fetch_all(pool)
    .await?
    .into_iter()
    .map(|row| row.try_get::<String, _>("INDEX_NAME"))
    .collect::<Result<BTreeSet<_>, _>>()?;
    let expected_index_names = expected_indexes
        .iter()
        .map(|(name, _)| (*name).to_string())
        .collect::<BTreeSet<_>>();
    let unexpected_indexes = observed_index_names
        .difference(&expected_index_names)
        .cloned()
        .collect::<Vec<_>>();

    if missing_columns.is_empty()
        && unexpected_columns.is_empty()
        && index_mismatches.is_empty()
        && unexpected_indexes.is_empty()
    {
        return Ok(());
    }
    Err(sqlx::Error::Protocol(format!(
        "agent_runs does not match the canonical runtime schema (missing columns: {}; unexpected columns: {}; index mismatches: {}; unexpected indexes: {}); {SCHEMA_RECOVERY_GUIDANCE}",
        missing_columns.join(", "),
        unexpected_columns.join(", "),
        index_mismatches.join("; "),
        unexpected_indexes.join(", ")
    )))
}

async fn fail_if_obsolete_shape(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    table: &str,
    required_columns: &[&str],
    obsolete_columns: &[&str],
    obsolete_indexes: &[&str],
) -> Result<(), sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    validate_schema_identifier(table, "matrixone table")?;
    for column in required_columns {
        validate_schema_identifier(column, "matrixone column")?;
    }
    for column in obsolete_columns {
        validate_schema_identifier(column, "matrixone column")?;
    }
    for index in obsolete_indexes {
        validate_schema_identifier(index, "matrixone index")?;
    }

    let columns = existing_table_columns(pool, database, table).await?;
    if columns.is_empty() {
        return Ok(());
    }

    let index_rows = query(
        "SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
    )
    .bind(database)
    .bind(table)
    .fetch_all(pool)
    .await?;
    let indexes = index_rows
        .into_iter()
        .map(|row| row.try_get::<String, _>("INDEX_NAME"))
        .collect::<Result<BTreeSet<_>, _>>()?;

    let mut reasons = Vec::new();
    for column in required_columns {
        if !columns.contains(*column) {
            reasons.push(format!("missing column {column}"));
        }
    }
    for column in obsolete_columns {
        if columns.contains(*column) {
            reasons.push(format!("obsolete column {column}"));
        }
    }
    for index in obsolete_indexes {
        if indexes.contains(*index) {
            reasons.push(format!("obsolete index {index}"));
        }
    }
    if reasons.is_empty() {
        return Ok(());
    }

    Err(sqlx::Error::Protocol(format!(
        "obsolete core schema table {table} is unsupported: {}; {SCHEMA_RECOVERY_GUIDANCE}",
        reasons.join(", ")
    )))
}

async fn fail_if_required_columns_missing_or_nullable(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    table: &str,
    required_not_null_columns: &[&str],
) -> Result<(), sqlx::Error> {
    let requirements = required_not_null_columns
        .iter()
        .map(|column| (*column, ColumnNullability::NotNull))
        .collect::<Vec<_>>();
    fail_if_required_column_nullability_mismatches(pool, database, table, &requirements).await
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedColumnShape {
    data_type: String,
    character_maximum_length: Option<i64>,
    nullable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedIndexShape {
    columns: Vec<String>,
    non_unique: bool,
}

fn inference_provider_attempt_schema_mismatches(
    columns: &BTreeMap<String, ObservedColumnShape>,
    indexes: &BTreeMap<String, ObservedIndexShape>,
) -> Vec<String> {
    let mut reasons = Vec::new();
    for (name, expected_type, expected_width) in [
        ("admission_token", "char", Some(32_i64)),
        ("provider_protocol", "varchar", Some(32_i64)),
        ("provider_wire_hash", "char", Some(64_i64)),
        ("provider_wire_bytes", "bigint", None),
        ("usage_status", "varchar", Some(32_i64)),
    ] {
        let Some(column) = columns.get(name) else {
            reasons.push(format!("missing NOT NULL column {name}"));
            continue;
        };
        if column.nullable {
            reasons.push(format!("nullable column {name}"));
        }
        if !column.data_type.eq_ignore_ascii_case(expected_type) {
            reasons.push(format!(
                "column {name} has type {}, expected {expected_type}",
                column.data_type
            ));
        }
        if let Some(expected_width) = expected_width
            && column.character_maximum_length != Some(expected_width)
        {
            reasons.push(format!(
                "column {name} has width {:?}, expected {expected_width}",
                column.character_maximum_length
            ));
        }
    }

    match columns.get("context_expired_at") {
        Some(column) if column.nullable && column.data_type.eq_ignore_ascii_case("datetime") => {}
        Some(column) if !column.nullable => {
            reasons.push("non-nullable column context_expired_at".to_string());
        }
        Some(column) => reasons.push(format!(
            "column context_expired_at has type {}, expected datetime",
            column.data_type
        )),
        None => reasons.push("missing nullable column context_expired_at".to_string()),
    }

    for (name, expected_columns) in [
        ("PRIMARY", &["user_id", "attempt_id"][..]),
        (
            "uq_inference_provider_attempt",
            &["user_id", "invocation_id", "attempt_index"][..],
        ),
    ] {
        let Some(index) = indexes.get(name) else {
            reasons.push(format!("missing unique constraint {name}"));
            continue;
        };
        if index.non_unique {
            reasons.push(format!("constraint {name} is not unique"));
        }
        if !index
            .columns
            .iter()
            .map(String::as_str)
            .eq(expected_columns.iter().copied())
        {
            reasons.push(format!(
                "constraint {name} has columns ({}), expected ({})",
                index.columns.join(", "),
                expected_columns.join(", ")
            ));
        }
    }
    reasons
}

fn inference_invocation_schema_mismatches(
    columns: &BTreeMap<String, ObservedColumnShape>,
) -> Vec<String> {
    let mut reasons = Vec::new();
    if columns.contains_key("route_id") {
        reasons.push("obsolete column route_id".to_string());
    }
    for (name, expected_type, expected_width) in [
        ("admission_token", "char", Some(32_i64)),
        ("owner_token", "char", Some(32_i64)),
        ("owner_generation", "bigint", None),
        ("owner_lease_expires_at", "datetime", None),
        ("usage_status", "varchar", Some(32_i64)),
        ("provider_delivery_state", "varchar", Some(32_i64)),
    ] {
        let Some(column) = columns.get(name) else {
            reasons.push(format!("missing NOT NULL column {name}"));
            continue;
        };
        if column.nullable {
            reasons.push(format!("nullable column {name}"));
        }
        if !column.data_type.eq_ignore_ascii_case(expected_type) {
            reasons.push(format!(
                "column {name} has type {}, expected {expected_type}",
                column.data_type
            ));
        }
        if let Some(expected_width) = expected_width
            && column.character_maximum_length != Some(expected_width)
        {
            reasons.push(format!(
                "column {name} has width {:?}, expected {expected_width}",
                column.character_maximum_length
            ));
        }
    }
    reasons
}

async fn verify_inference_invocation_schema_contract(
    pool: &sqlx::Pool<MySql>,
    database: &str,
) -> Result<(), sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    let table = "inference_invocations";
    let rows = query(
        "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE
         FROM information_schema.COLUMNS
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
           AND COLUMN_NAME IN ('admission_token', 'owner_token', 'owner_generation',
                               'owner_lease_expires_at', 'usage_status',
                               'provider_delivery_state', 'route_id')",
    )
    .bind(database)
    .bind(table)
    .fetch_all(pool)
    .await?;
    let mut columns = BTreeMap::new();
    for row in rows {
        let name: String = row.try_get("COLUMN_NAME")?;
        let nullable = match row.try_get::<String, _>("IS_NULLABLE")?.as_str() {
            "YES" => true,
            "NO" => false,
            value => {
                return Err(sqlx::Error::Protocol(format!(
                    "schema column {table}.{name} has invalid IS_NULLABLE value {value}"
                )));
            }
        };
        columns.insert(
            name,
            ObservedColumnShape {
                data_type: row.try_get("DATA_TYPE")?,
                character_maximum_length: row.try_get("CHARACTER_MAXIMUM_LENGTH")?,
                nullable,
            },
        );
    }
    let reasons = inference_invocation_schema_mismatches(&columns);
    if reasons.is_empty() {
        return Ok(());
    }
    Err(sqlx::Error::Protocol(format!(
        "obsolete core schema table {table} is unsupported: {}; {SCHEMA_RECOVERY_GUIDANCE}",
        reasons.join(", ")
    )))
}

async fn verify_inference_provider_attempt_schema_contract(
    pool: &sqlx::Pool<MySql>,
    database: &str,
) -> Result<(), sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    let table = "inference_provider_attempts";
    let column_rows = query(
        "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE
         FROM information_schema.COLUMNS
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
    )
    .bind(database)
    .bind(table)
    .fetch_all(pool)
    .await?;
    let mut columns = BTreeMap::new();
    for row in column_rows {
        let name: String = row.try_get("COLUMN_NAME")?;
        let nullable = match row.try_get::<String, _>("IS_NULLABLE")?.as_str() {
            "YES" => true,
            "NO" => false,
            value => {
                return Err(sqlx::Error::Protocol(format!(
                    "schema column {table}.{name} has invalid IS_NULLABLE value {value}"
                )));
            }
        };
        columns.insert(
            name,
            ObservedColumnShape {
                data_type: row.try_get("DATA_TYPE")?,
                character_maximum_length: row.try_get("CHARACTER_MAXIMUM_LENGTH")?,
                nullable,
            },
        );
    }

    let index_rows = query(
        "SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME
         FROM information_schema.STATISTICS
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
           AND INDEX_NAME IN ('PRIMARY', 'uq_inference_provider_attempt')
         ORDER BY INDEX_NAME, SEQ_IN_INDEX",
    )
    .bind(database)
    .bind(table)
    .fetch_all(pool)
    .await?;
    let indexes = observed_indexes(table, index_rows)?;
    let reasons = inference_provider_attempt_schema_mismatches(&columns, &indexes);
    if reasons.is_empty() {
        return Ok(());
    }
    Err(sqlx::Error::Protocol(format!(
        "obsolete core schema table {table} is unsupported: {}; {SCHEMA_RECOVERY_GUIDANCE}",
        reasons.join(", ")
    )))
}

async fn fail_if_required_columns_missing_or_not_nullable(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    table: &str,
    required_nullable_columns: &[&str],
) -> Result<(), sqlx::Error> {
    let requirements = required_nullable_columns
        .iter()
        .map(|column| (*column, ColumnNullability::Nullable))
        .collect::<Vec<_>>();
    fail_if_required_column_nullability_mismatches(pool, database, table, &requirements).await
}

#[derive(Clone, Copy)]
enum ColumnNullability {
    NotNull,
    Nullable,
}

async fn fail_if_required_column_nullability_mismatches(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    table: &str,
    requirements: &[(&str, ColumnNullability)],
) -> Result<(), sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    validate_schema_identifier(table, "matrixone table")?;
    for (column, _) in requirements {
        validate_schema_identifier(column, "matrixone column")?;
    }

    let rows = query(
        "SELECT COLUMN_NAME, IS_NULLABLE FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
    )
    .bind(database)
    .bind(table)
    .fetch_all(pool)
    .await?;
    if rows.is_empty() {
        return Ok(());
    }

    let mut columns = BTreeMap::new();
    for row in rows {
        let column: String = row.try_get("COLUMN_NAME")?;
        let is_nullable: String = row.try_get("IS_NULLABLE")?;
        columns.insert(column, is_nullable == "YES");
    }
    let mut reasons = Vec::new();
    for (column, required) in requirements {
        match (columns.get(*column), required) {
            (None, ColumnNullability::NotNull) => {
                reasons.push(format!("missing NOT NULL column {column}"));
            }
            (None, ColumnNullability::Nullable) => {
                reasons.push(format!("missing nullable column {column}"));
            }
            (Some(true), ColumnNullability::NotNull) => {
                reasons.push(format!("nullable owner column {column}"));
            }
            (Some(false), ColumnNullability::Nullable) => {
                reasons.push(format!("non-nullable column {column}"));
            }
            (Some(false), ColumnNullability::NotNull)
            | (Some(true), ColumnNullability::Nullable) => {}
        }
    }
    if reasons.is_empty() {
        return Ok(());
    }
    Err(sqlx::Error::Protocol(format!(
        "obsolete core schema table {table} is unsupported: {}; {SCHEMA_RECOVERY_GUIDANCE}",
        reasons.join(", ")
    )))
}

async fn fail_if_varchar_columns_shorter_than(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    table: &str,
    required_widths: &[(&str, u64)],
) -> Result<(), sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    validate_schema_identifier(table, "matrixone table")?;
    for (column, _) in required_widths {
        validate_schema_identifier(column, "matrixone column")?;
    }

    let rows = query(
        "SELECT COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
    )
    .bind(database)
    .bind(table)
    .fetch_all(pool)
    .await?;
    if rows.is_empty() {
        return Ok(());
    }

    let required_widths = required_widths.iter().copied().collect::<HashMap<_, _>>();
    let mut reasons = Vec::new();
    for row in rows {
        let column: String = row.try_get("COLUMN_NAME")?;
        let Some(required_width) = required_widths.get(column.as_str()).copied() else {
            continue;
        };
        match row.try_get::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")? {
            Some(actual_width) if actual_width < 0 => reasons.push(format!(
                "column {column} has invalid negative width {actual_width}"
            )),
            Some(actual_width) => {
                let actual_width = u64::try_from(actual_width).map_err(|_| {
                    sqlx::Error::Protocol(format!(
                        "column {column} width {actual_width} cannot be represented as u64"
                    ))
                })?;
                if actual_width < required_width {
                    reasons.push(format!(
                        "column {column} width {actual_width} below {required_width}"
                    ));
                }
            }
            None => reasons.push(format!("column {column} is not a bounded varchar")),
        }
    }

    if reasons.is_empty() {
        return Ok(());
    }

    Err(sqlx::Error::Protocol(format!(
        "obsolete core schema table {table} is unsupported: {}; {SCHEMA_RECOVERY_GUIDANCE}",
        reasons.join(", ")
    )))
}

fn observed_indexes(
    table: &str,
    index_rows: Vec<sqlx::mysql::MySqlRow>,
) -> Result<BTreeMap<String, ObservedIndexShape>, sqlx::Error> {
    let mut indexes = BTreeMap::<String, ObservedIndexShape>::new();
    for row in index_rows {
        let name: String = row.try_get("INDEX_NAME")?;
        let non_unique = match row.try_get::<i64, _>("NON_UNIQUE")? {
            0 => false,
            1 => true,
            value => {
                return Err(sqlx::Error::Protocol(format!(
                    "schema constraint {table}.{name} has invalid NON_UNIQUE value {value}"
                )));
            }
        };
        let column: String = row.try_get("COLUMN_NAME")?;
        let index = indexes
            .entry(name.clone())
            .or_insert_with(|| ObservedIndexShape {
                columns: Vec::new(),
                non_unique,
            });
        if index.non_unique != non_unique {
            return Err(sqlx::Error::Protocol(format!(
                "schema constraint {table}.{name} reports inconsistent uniqueness"
            )));
        }
        index.columns.push(column);
    }

    Ok(indexes)
}

async fn existing_index(
    pool: &sqlx::Pool<MySql>,
    database: &str,
    table: &str,
    index: &str,
) -> Result<Option<ObservedIndexShape>, sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    validate_schema_identifier(table, "matrixone table")?;
    validate_schema_identifier(index, "matrixone index")?;

    let rows = query(
        "SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = ? \
         ORDER BY SEQ_IN_INDEX",
    )
    .bind(database)
    .bind(table)
    .bind(index)
    .fetch_all(pool)
    .await?;
    Ok(observed_indexes(table, rows)?.remove(index))
}

fn ensure_index_shape(
    indexes: &BTreeMap<(String, String), Vec<String>>,
    table: &str,
    index: &str,
    expected_columns: &[&str],
) -> Result<(), sqlx::Error> {
    for column in expected_columns {
        validate_schema_identifier(column, "matrixone column")?;
    }
    validate_schema_identifier(table, "matrixone table")?;
    validate_schema_identifier(index, "matrixone index")?;
    let existing = indexes
        .get(&(table.to_string(), index.to_string()))
        .map(Vec::as_slice)
        .unwrap_or_default();
    if existing
        .iter()
        .map(String::as_str)
        .eq(expected_columns.iter().copied())
    {
        return Ok(());
    }
    Err(sqlx::Error::Protocol(format!(
        "index shape mismatch for {table}.{index}: existing ({}) != expected ({}); {SCHEMA_RECOVERY_GUIDANCE}",
        existing.join(", "),
        expected_columns.join(", ")
    )))
}

fn parse_quiesce_migrations_opt_in(
    value: Result<String, std::env::VarError>,
) -> Result<bool, sqlx::Error> {
    match value {
        Ok(raw) if raw == "allow" => Ok(true),
        Ok(raw) => Err(sqlx::Error::Configuration(
            format!("{QUIESCE_MIGRATIONS_ENV} must be unset or `allow`, got `{raw}`").into(),
        )),
        Err(std::env::VarError::NotPresent) => Ok(false),
        Err(std::env::VarError::NotUnicode(_)) => Err(sqlx::Error::Configuration(
            format!("{QUIESCE_MIGRATIONS_ENV} must be unset or valid UTF-8 `allow`").into(),
        )),
    }
}

pub async fn ensure_core_schema(
    settings: &MatrixOneSettings,
    bootstrap_catalog: &str,
) -> Result<(), sqlx::Error> {
    let allow_quiesce = parse_quiesce_migrations_opt_in(std::env::var(QUIESCE_MIGRATIONS_ENV))?;
    ensure_core_schema_with_migrations(
        settings,
        bootstrap_catalog,
        crate::schema_migration::core_schema_chain(),
        allow_quiesce,
    )
    .await
}

/// Bootstrap a fresh database or upgrade an existing one through `chain`.
/// [`ensure_core_schema`] passes the shipped chain; tests pass their own to
/// exercise upgrades before a real migration exists.
#[doc(hidden)]
pub async fn ensure_core_schema_with_migrations(
    settings: &MatrixOneSettings,
    bootstrap_catalog: &str,
    chain: crate::schema_migration::MigrationChain<'_>,
    allow_quiesce: bool,
) -> Result<(), sqlx::Error> {
    ensure_core_schema_with_migrations_and_hook(
        settings,
        bootstrap_catalog,
        chain,
        allow_quiesce,
        None,
    )
    .await
}

/// Same as [`ensure_core_schema_with_migrations`], with an optional test hook
/// invoked at step/ledger boundaries.
#[doc(hidden)]
pub async fn ensure_core_schema_with_migrations_and_hook(
    settings: &MatrixOneSettings,
    bootstrap_catalog: &str,
    chain: crate::schema_migration::MigrationChain<'_>,
    allow_quiesce: bool,
    hook: Option<MigrationTestHook<'_>>,
) -> Result<(), sqlx::Error> {
    chain.validate().map_err(sqlx::Error::Protocol)?;
    if chain.target() != CORE_SCHEMA_CONTRACT_VERSION {
        return Err(sqlx::Error::Protocol(format!(
            "core schema migration chain ends at {}, but this binary publishes {CORE_SCHEMA_CONTRACT_VERSION}",
            chain.target()
        )));
    }
    // Tests and startup paths can race on schema bootstrap inside the same process.
    // Serialize schema setup so version markers and DDL stay idempotent.
    let _init_guard = CORE_SCHEMA_INIT_LOCK
        .get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await;

    let auto_create_database = std::env::var("ASTRA_AUTO_CREATE_DATABASE")
        .map(|v| v == "1")
        .unwrap_or(false);
    if auto_create_database {
        ensure_matrixone_database_exists(settings, bootstrap_catalog).await?;
    }
    let mut schema_settings = settings.clone();
    schema_settings.db_pool_max_connections = 1;
    schema_settings.db_pool_min_connections = 0;
    let connect_schema_pool = if auto_create_database {
        connect_newly_created_matrixone_database(&schema_settings).await
    } else {
        connect_matrixone(&schema_settings).await
    };
    let pool = BootstrapPool::new(connect_schema_pool?, 1);
    let connect_lease_pool = if auto_create_database {
        connect_newly_created_matrixone_database(&schema_settings).await
    } else {
        connect_matrixone(&schema_settings).await
    };
    let lease_pool = match connect_lease_pool {
        Ok(lease_pool) => BootstrapPool::new(lease_pool, 1),
        Err(error) => {
            return finish_bootstrap_operation(Err(error), pool.release().await);
        }
    };
    let database_lease = match CoreSchemaDatabaseLease::acquire(lease_pool.pool()).await {
        Ok(lease) => lease,
        Err(error) => {
            let lease_release = lease_pool.release().await;
            let pool_release = pool.release().await;
            return finish_bootstrap_operation(
                finish_bootstrap_operation(Err(error), lease_release),
                pool_release,
            );
        }
    };
    let mut hook = hook;
    let schema_result = ensure_core_schema_while_leased(
        settings,
        pool.pool().clone(),
        &database_lease,
        chain,
        allow_quiesce,
        hook.as_mut(),
    )
    .await;
    let release_result = database_lease.release().await;
    let lease_pool_release = lease_pool.release().await;
    let pool_release = pool.release().await;
    let bootstrap_result = match (schema_result, release_result) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(schema_error), Ok(())) => Err(schema_error),
        (Ok(()), Err(release_error)) => Err(release_error),
        (Err(schema_error), Err(release_error)) => Err(sqlx::Error::Protocol(format!(
            "core schema bootstrap failed: {schema_error}; bootstrap lease release also failed: {release_error}"
        ))),
    };
    let bootstrap_result = finish_bootstrap_operation(bootstrap_result, lease_pool_release);
    let bootstrap_result = finish_bootstrap_operation(bootstrap_result, pool_release);
    match bootstrap_result {
        Ok(()) => wait_for_core_schema_visibility(settings, auto_create_database).await,
        Err(error) => Err(error),
    }
}

async fn ensure_core_schema_while_leased(
    settings: &MatrixOneSettings,
    pool: sqlx::Pool<MySql>,
    lease: &CoreSchemaDatabaseLease,
    chain: crate::schema_migration::MigrationChain<'_>,
    allow_quiesce: bool,
    hook: Option<&mut MigrationTestHook<'_>>,
) -> Result<(), sqlx::Error> {
    use crate::schema_migration::SchemaPlan;

    let persisted = persisted_core_schema_contract(&pool).await?;
    let plan = chain
        .plan(persisted.as_deref())
        .map_err(sqlx::Error::Protocol)?;
    let applied = verified_migration_versions(&pool, &settings.database, chain).await?;
    chain
        .verify_published_history(plan, &applied)
        .map_err(sqlx::Error::Protocol)?;
    if let SchemaPlan::Current = plan {
        let manifest = load_core_schema_table_contracts(&pool).await?;
        verify_core_schema_catalog(
            &pool,
            &settings.database,
            &manifest,
            CORE_SCHEMA_CONTRACT_VERSION,
        )
        .await?;
        return verify_core_schema_shape(&pool, &settings.database).await;
    }
    let schema = core_schema_declarations()?;
    if let SchemaPlan::Upgrade(pending) = plan {
        let version = persisted
            .as_deref()
            .ok_or_else(|| sqlx::Error::Protocol("missing upgrade source version".into()))?;
        let mut manifest = schema_table_contracts_for(&pool, version).await?;
        // Validate the whole ordered plan before the first mutation: every
        // step must target a table the source contract owns or an earlier
        // step introduced, and must not reach one that an earlier step retired.
        // A retired table may already be gone after an interrupted upgrade,
        // even when its ledger row has not yet been committed.
        let source_tables = manifest
            .iter()
            .map(|spec| spec.name.clone())
            .collect::<BTreeSet<_>>();
        let active_tables = schema.tables.keys().cloned().collect::<BTreeSet<_>>();
        let retired = crate::schema_migration::MigrationChain::validate_upgrade_ownership(
            pending,
            &source_tables,
            &active_tables,
        )
        .map_err(sqlx::Error::Protocol)?;
        manifest.retain(|spec| !retired.contains(&spec.name));
        verify_core_schema_catalog(&pool, &settings.database, &manifest, version).await?;
        apply_core_schema_migrations(
            &pool,
            &settings.database,
            lease,
            crate::schema_migration::remaining_migrations(pending, &applied)
                .map_err(sqlx::Error::Protocol)?,
            allow_quiesce,
            hook,
        )
        .await?;
    }

    for ddl in schema.statements {
        lease.ensure_owned().await?;
        query(ddl).execute(&pool).await?;
    }
    let owner_column_rows = query(
        "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH \
         FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'agent_bindings' \
           AND COLUMN_NAME IN ('owner_user_id', 'principal_scope_id')",
    )
    .bind(&settings.database)
    .fetch_all(&pool)
    .await?;
    let mut owner_column_shapes = BTreeMap::new();
    for row in owner_column_rows {
        owner_column_shapes.insert(
            row.try_get::<String, _>("COLUMN_NAME")?,
            (
                row.try_get::<String, _>("DATA_TYPE")?,
                row.try_get::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")?,
            ),
        );
    }
    for (column, expected_width) in [("owner_user_id", 128_i64), ("principal_scope_id", 64_i64)] {
        match owner_column_shapes.get(column) {
            Some((data_type, Some(width)))
                if data_type.eq_ignore_ascii_case("varchar") && *width == expected_width => {}
            actual => {
                return Err(sqlx::Error::Protocol(format!(
                    "obsolete agent_bindings.{column} shape {actual:?}; expected VARCHAR({expected_width}) NOT NULL; {SCHEMA_RECOVERY_GUIDANCE}"
                )));
            }
        }
    }
    let obsolete_index = query(
        "SELECT INDEX_NAME FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'agent_bindings' \
           AND INDEX_NAME IN ('uq_agent_bindings_name', \
                              'uq_agent_bindings_idempotency_key', \
                              'idx_agent_bindings_status_created') \
         LIMIT 1",
    )
    .bind(&settings.database)
    .fetch_optional(&pool)
    .await?;
    if let Some(row) = obsolete_index {
        let index_name: String = row.try_get("INDEX_NAME")?;
        return Err(sqlx::Error::Protocol(format!(
            "obsolete unscoped agent_bindings index {index_name} is unsupported; {SCHEMA_RECOVERY_GUIDANCE}"
        )));
    }

    verify_core_schema_shape(&pool, &settings.database).await?;
    let declarations = schema.tables.into_values().collect::<Vec<_>>();
    verify_core_schema_catalog(
        &pool,
        &settings.database,
        &declarations,
        CORE_SCHEMA_CONTRACT_VERSION,
    )
    .await?;
    lease.ensure_owned().await?;
    publish_core_schema_contract(&pool, lease.holder_id(), &declarations).await?;
    Ok(())
}

// Resolve the exact DDL before any migration can remove a table. The lease
// has already created the contract table, so only record its declaration.
fn core_schema_declarations() -> Result<CoreSchemaAuthority, sqlx::Error> {
    let mut schema = CoreSchemaAuthority::default();
    schema.record(
        "storage",
        "astra_schema_contracts",
        CORE_SCHEMA_CONTRACT_TABLE_SQL,
    )?;

    // Auth
    schema.declare(
        "storage",
        "auth_users",
        "CREATE TABLE IF NOT EXISTS auth_users (
            user_id VARCHAR(128) PRIMARY KEY,
            username VARCHAR(128) NOT NULL UNIQUE,
            email VARCHAR(255) NOT NULL UNIQUE,
            password_hash VARCHAR(255) NOT NULL,
            display_name VARCHAR(100) NULL,
            is_active SMALLINT NOT NULL DEFAULT 1,
            is_admin SMALLINT NOT NULL DEFAULT 0,
            has_user_role SMALLINT NOT NULL DEFAULT 0,
            INDEX idx_auth_users_admin (is_admin),
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            last_login_at DATETIME(6) NULL
        )",
    )?;
    schema.declare(
        "storage",
        "auth_refresh_tokens",
        "CREATE TABLE IF NOT EXISTS auth_refresh_tokens (
            session_id VARCHAR(64) PRIMARY KEY,
            user_id VARCHAR(128) NOT NULL,
            token_hash VARCHAR(255) NOT NULL,
            browser_handle_hash VARCHAR(64) NULL,
            browser_ciphertext TEXT NULL,
            expires_at DATETIME(6) NOT NULL,
            is_revoked SMALLINT NOT NULL DEFAULT 0,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            INDEX idx_auth_refresh_tokens_user_expires (user_id, expires_at),
            INDEX idx_auth_refresh_tokens_expires_at (expires_at)
        )",
    )?;

    schema.declare(
        "storage",
        "auth_reauthentication_proofs",
        "CREATE TABLE IF NOT EXISTS auth_reauthentication_proofs (
            proof_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            purpose VARCHAR(32) NOT NULL,
            proof_hash CHAR(64) NOT NULL,
            expires_at DATETIME(6) NOT NULL,
            consumed_at DATETIME(6) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, proof_id),
            UNIQUE KEY uq_auth_reauthentication_proof_hash (proof_hash),
            INDEX idx_auth_reauthentication_user_expiry (user_id, expires_at),
            INDEX idx_auth_reauthentication_expiry (expires_at, consumed_at)
        )",
    )?;

    schema.declare(
        "storage",
        "auth_tokens",
        "CREATE TABLE IF NOT EXISTS auth_tokens (
            token_id VARCHAR(64) PRIMARY KEY,
            type VARCHAR(50) NOT NULL,
            provider VARCHAR(50) NOT NULL,
            encrypted_value TEXT NULL,
            secret_ref VARCHAR(255) NULL,
            is_active SMALLINT NOT NULL DEFAULT 1,
            scope_user_id VARCHAR(128) NULL,
            scope_repo VARCHAR(255) NULL,
            metadata JSON NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            INDEX idx_auth_tokens_active (is_active),
            INDEX idx_auth_tokens_scope_user (scope_user_id),
            INDEX idx_auth_tokens_scope_repo (scope_repo)
        )",
    )?;

    schema.declare("storage",
        "auth_external_identities",
        "CREATE TABLE IF NOT EXISTS auth_external_identities (
            provider_id VARCHAR(128) NOT NULL,
            external_subject VARCHAR(255) NOT NULL,
            astra_user_id VARCHAR(128) NOT NULL,
            username VARCHAR(255) NULL,
            email VARCHAR(255) NULL,
            display_name VARCHAR(255) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (provider_id, external_subject),
            INDEX idx_external_identity_user (astra_user_id, provider_id, external_subject, updated_at)
        )",
    )?;

    schema.declare("storage", "auth_provider_request_replay",
        "CREATE TABLE IF NOT EXISTS auth_provider_request_replay (
            provider VARCHAR(64) NOT NULL,
            request_authorization_id VARCHAR(512) NOT NULL,
            external_subject VARCHAR(255) NOT NULL,
            request_id VARCHAR(255) NOT NULL,
            expires_at_unix BIGINT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (provider, request_authorization_id),
            INDEX idx_auth_provider_request_replay_expires (expires_at_unix, provider, request_authorization_id),
            INDEX idx_auth_provider_request_replay_request (provider, request_id)
        )",
    )?;

    schema.declare("storage", "auth_audit_logs",
        "CREATE TABLE IF NOT EXISTS auth_audit_logs (
            log_id VARCHAR(64) PRIMARY KEY,
            user_id VARCHAR(128) NOT NULL,
            action VARCHAR(50) NOT NULL,
            resource_type VARCHAR(50) NULL,
            resource_id VARCHAR(64) NULL,
            details JSON NULL,
            ip_address VARCHAR(45) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            INDEX idx_auth_audit_logs_user_created (user_id, created_at),
            INDEX idx_auth_audit_logs_user_resource_created (user_id, resource_type, resource_id, created_at)
        )",
    )?;

    // Sessions / events core
    schema.declare(
        "storage",
        "agent_sessions",
        "CREATE TABLE IF NOT EXISTS agent_sessions (
            session_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            tenant_id VARCHAR(36) NULL,
            agent_id VARCHAR(255) NULL,
            title VARCHAR(255) NULL,
            status VARCHAR(20) NOT NULL DEFAULT 'active',
            event_count BIGINT NOT NULL DEFAULT 0,
            last_event_id VARCHAR(128) NULL,
            summary_status VARCHAR(20) NULL,
            summary_job_id VARCHAR(64) NULL,
            vector_db_snapshot_id VARCHAR(64) NULL,
            metadata JSON NULL,
            project_id VARCHAR(128) NULL,
            provider_creation_hash CHAR(64) NULL,
            project_retention_policy VARCHAR(32) NOT NULL DEFAULT 'session',
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            ended_at DATETIME(6) NULL,
            delete_requested_at DATETIME(6) NULL,
            last_active_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            active_plan_id VARCHAR(64) NULL,
            config_version_id VARCHAR(24) NULL,
            PRIMARY KEY (user_id, session_id),
            INDEX idx_agent_sessions_user_status_updated (user_id, status, updated_at),
            INDEX idx_agent_sessions_delete_requested_owner
                (delete_requested_at, user_id, session_id),
            INDEX idx_agent_sessions_user_last_active (user_id, last_active_at),
            INDEX idx_agent_sessions_agent_status (agent_id, status),
            INDEX idx_agent_sessions_active_plan_id (user_id, active_plan_id),
            INDEX idx_agent_sessions_config_version (config_version_id),
            INDEX idx_sessions_project (user_id, project_id, updated_at)
        )",
    )?;

    schema.declare(
        "storage",
        "agent_session_lifecycle_fences",
        "CREATE TABLE IF NOT EXISTS agent_session_lifecycle_fences (
            session_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            delete_requested_at DATETIME(6) NULL,
            database_deleted_at DATETIME(6) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, session_id),
            INDEX idx_agent_session_fences_pending_delete
                (database_deleted_at, delete_requested_at, user_id, session_id)
        )",
    )?;

    // Work is the canonical product root. Bootstrap creates the current
    // schema; an older shape is rejected below instead of being rewritten.
    for &(table_name, ddl) in crate::work::WORK_SCHEMA_TABLES {
        schema.declare("work", table_name, ddl)?;
    }
    schema.declare(
        "storage",
        "agent_events",
        sqlx::AssertSqlSafe(agent_events_create_sql()),
    )?;
    for (table_name, ddl) in [
        (
            "workspace_records",
            crate::workspace_records::WORKSPACE_RECORDS_CREATE_SQL,
        ),
        (
            "workspace_cleanup_debts",
            crate::workspace_records::WORKSPACE_CLEANUP_DEBTS_CREATE_SQL,
        ),
    ] {
        schema.declare("workspace_records", table_name, ddl)?;
    }

    // ── Durable web-agent run state (Phase 1 / G15 + G19) ────────────────
    schema.declare("storage", "agent_runs", AGENT_RUNS_CREATE_SQL)?;

    schema.declare(
        "storage",
        "agent_run_openings",
        "CREATE TABLE IF NOT EXISTS agent_run_openings (
        user_id VARCHAR(128) NOT NULL,
        run_id VARCHAR(64) NOT NULL,
        session_id VARCHAR(64) NOT NULL,
        opening_events_json LONGTEXT NULL,
        opening_context_json LONGTEXT NULL,
        admitted_model_name LONGTEXT NULL,
        PRIMARY KEY (user_id, run_id),
        INDEX idx_run_openings_owner_session_run (user_id, session_id, run_id)
    )",
    )?;

    schema.declare(
        "storage",
        "session_context_heads",
        "CREATE TABLE IF NOT EXISTS session_context_heads (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            branch_id VARCHAR(128) NOT NULL,
            head_json LONGTEXT NULL,
            canonical_root_hash CHAR(64) NULL,
            latest_manifest_root CHAR(64) NULL,
            total_canonical_bytes BIGINT NOT NULL DEFAULT 0,
            total_message_count BIGINT NOT NULL DEFAULT 0,
            completed_turn BIGINT NOT NULL DEFAULT 0,
            journal_event_seq BIGINT NOT NULL DEFAULT 0,
            conversation_seq BIGINT NOT NULL DEFAULT 0,
            projection_schema INT NOT NULL DEFAULT 0,
            compaction_generation BIGINT NOT NULL DEFAULT 0,
            writer_epoch BIGINT NOT NULL DEFAULT 0,
            authorization_epoch BIGINT NOT NULL DEFAULT 0,
            device_trust_epoch BIGINT NOT NULL DEFAULT 0,
            permission_epoch BIGINT NOT NULL DEFAULT 0,
            active_writer_json LONGTEXT NULL,
            active_writer_expires_at_ms BIGINT NULL,
            active_reservation_json LONGTEXT NULL,
            active_reservation_expires_at_ms BIGINT NULL,
            last_commit_json LONGTEXT NULL,
            fork_base_json LONGTEXT NULL,
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, session_id, branch_id),
            INDEX idx_session_context_heads_owner_session (owner_user_id, session_id, branch_id),
            INDEX idx_session_context_heads_writer_expiry (active_writer_expires_at_ms)
        )",
    )?;

    schema.declare(
        "storage",
        "session_execution_bindings",
        "CREATE TABLE IF NOT EXISTS session_execution_bindings (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            branch_id VARCHAR(128) NOT NULL,
            generation BIGINT NOT NULL,
            binding_json LONGTEXT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, session_id, branch_id),
            INDEX idx_session_execution_bindings_owner_session
                (owner_user_id, session_id, branch_id),
            CONSTRAINT chk_session_execution_binding_generation CHECK (generation > 0)
        )",
    )?;

    schema.declare("storage",
        "session_execution_switches",
        "CREATE TABLE IF NOT EXISTS session_execution_switches (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            branch_id VARCHAR(128) NOT NULL,
            operation_id VARCHAR(128) NOT NULL,
            request_id VARCHAR(512) NOT NULL,
            request_hash CHAR(64) NOT NULL,
            state VARCHAR(32) NOT NULL,
            expected_generation BIGINT NOT NULL,
            switching_generation BIGINT NOT NULL,
            completed_generation BIGINT NULL,
            record_json LONGTEXT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, session_id, branch_id, operation_id),
            UNIQUE KEY uq_session_execution_switch_request
                (isolation_domain, owner_user_id, session_id, branch_id, request_id),
            INDEX idx_session_execution_switches_owner_session
                (owner_user_id, session_id, branch_id, updated_at),
            CONSTRAINT chk_session_execution_switch_expected_generation CHECK (expected_generation > 0),
            CONSTRAINT chk_session_execution_switch_switching_generation CHECK (switching_generation > 0)
        )",
    )?;

    schema.declare("storage",
        "session_forks",
        "CREATE TABLE IF NOT EXISTS session_forks (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            fork_id VARCHAR(128) NOT NULL,
            parent_session_id VARCHAR(128) NOT NULL,
            parent_branch_id VARCHAR(128) NOT NULL,
            child_session_id VARCHAR(128) NOT NULL,
            child_branch_id VARCHAR(128) NOT NULL,
            idempotency_hash CHAR(64) NOT NULL,
            request_hash CHAR(64) NOT NULL,
            state VARCHAR(32) NOT NULL,
            manifest_json LONGTEXT NOT NULL,
            activated_at_ms BIGINT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, fork_id),
            UNIQUE KEY uq_session_forks_child
                (isolation_domain, owner_user_id, child_session_id, child_branch_id),
            UNIQUE KEY uq_session_forks_parent_idempotency
                (isolation_domain, owner_user_id, parent_session_id, parent_branch_id, idempotency_hash),
            INDEX idx_session_forks_parent_state
                (isolation_domain, owner_user_id, parent_session_id, parent_branch_id, state),
            INDEX idx_session_forks_child_state
                (isolation_domain, owner_user_id, child_session_id, child_branch_id, state)
        )",
    )?;

    schema.declare(
        "storage",
        "conversation_manifest_pins",
        "CREATE TABLE IF NOT EXISTS conversation_manifest_pins (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            pin_id VARCHAR(128) NOT NULL,
            parent_session_id VARCHAR(128) NOT NULL,
            parent_branch_id VARCHAR(128) NOT NULL,
            manifest_root CHAR(64) NOT NULL,
            pin_state VARCHAR(32) NOT NULL,
            grace_expires_at_ms BIGINT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, pin_id),
            INDEX idx_manifest_pins_parent
                (isolation_domain, owner_user_id, parent_session_id, parent_branch_id, pin_state),
            INDEX idx_manifest_pins_grace
                (pin_state, grace_expires_at_ms)
        )",
    )?;

    schema.declare("storage",
        "conversation_manifest_nodes",
        "CREATE TABLE IF NOT EXISTS conversation_manifest_nodes (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            branch_id VARCHAR(128) NOT NULL,
            manifest_root CHAR(64) NOT NULL,
            parent_manifest_root CHAR(64) NULL,
            completed_turn BIGINT NOT NULL,
            conversation_seq BIGINT NOT NULL,
            compaction_generation BIGINT NOT NULL DEFAULT 0,
            canonical_segment_bytes BIGINT NOT NULL,
            total_canonical_bytes BIGINT NOT NULL,
            total_message_count BIGINT NOT NULL,
            reachable TINYINT NOT NULL DEFAULT 1,
            manifest_json LONGTEXT NOT NULL,
            content_json LONGTEXT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, session_id, branch_id, compaction_generation, conversation_seq),
            UNIQUE KEY uq_context_manifest_root (manifest_root)
        )",
    )?;

    schema.declare("storage",
        "session_context_operation_receipts",
        "CREATE TABLE IF NOT EXISTS session_context_operation_receipts (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            branch_id VARCHAR(128) NOT NULL,
            operation_kind VARCHAR(32) NOT NULL,
            idempotency_hash CHAR(64) NOT NULL,
            request_hash CHAR(64) NOT NULL,
            receipt_json LONGTEXT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, session_id, branch_id, operation_kind, idempotency_hash),
            INDEX idx_session_context_receipts_created (created_at)
        )",
    )?;

    schema.declare(
        "storage",
        "session_context_authority_events",
        "CREATE TABLE IF NOT EXISTS session_context_authority_events (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            event_id CHAR(36) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            branch_id VARCHAR(128) NOT NULL,
            operation_kind VARCHAR(32) NOT NULL,
            outcome VARCHAR(32) NOT NULL,
            writer_epoch BIGINT NOT NULL,
            actor_id VARCHAR(512) NULL,
            device_id VARCHAR(512) NULL,
            lease_id CHAR(36) NULL,
            reservation_id CHAR(36) NULL,
            expected_root CHAR(64) NULL,
            observed_root CHAR(64) NULL,
            authorization_epoch BIGINT NOT NULL,
            device_trust_epoch BIGINT NOT NULL,
            permission_epoch BIGINT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, event_id),
            INDEX idx_context_authority_session_created
                (isolation_domain, owner_user_id, session_id, branch_id, created_at),
            INDEX idx_context_authority_outcome_created
                (operation_kind, outcome, created_at)
        )",
    )?;

    schema.declare(
        "storage",
        "session_handoff_slots",
        "CREATE TABLE IF NOT EXISTS session_handoff_slots (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            branch_id VARCHAR(128) NOT NULL,
            active_handoff_id CHAR(36) NULL,
            next_attachment_epoch BIGINT NOT NULL DEFAULT 0,
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, session_id, branch_id)
        )",
    )?;

    schema.declare(
        "storage",
        "session_attachments",
        "CREATE TABLE IF NOT EXISTS session_attachments (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            branch_id VARCHAR(128) NOT NULL,
            attachment_id CHAR(36) NOT NULL,
            attachment_epoch BIGINT NOT NULL,
            idempotency_hash CHAR(64) NOT NULL,
            request_hash CHAR(64) NOT NULL,
            actor_id VARCHAR(512) NOT NULL,
            mode VARCHAR(32) NOT NULL,
            placement VARCHAR(32) NOT NULL,
            observed_manifest_root CHAR(64) NULL,
            attachment_json LONGTEXT NOT NULL,
            expires_at_ms BIGINT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, session_id, branch_id, attachment_id),
            UNIQUE KEY uq_session_attachment_epoch
                (isolation_domain, owner_user_id, session_id, branch_id, attachment_epoch),
            UNIQUE KEY uq_session_attachment_idempotency
                (isolation_domain, owner_user_id, session_id, branch_id, idempotency_hash),
            INDEX idx_session_attachments_expiry (expires_at_ms)
        )",
    )?;

    schema.declare(
        "storage",
        "session_handoffs",
        "CREATE TABLE IF NOT EXISTS session_handoffs (
            isolation_domain VARCHAR(128) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            branch_id VARCHAR(128) NOT NULL,
            handoff_id CHAR(36) NOT NULL,
            idempotency_hash CHAR(64) NOT NULL,
            request_hash CHAR(64) NOT NULL,
            state VARCHAR(32) NOT NULL,
            mode VARCHAR(32) NOT NULL,
            transition_seq BIGINT NOT NULL,
            deadline_ms BIGINT NOT NULL,
            record_json LONGTEXT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (isolation_domain, owner_user_id, session_id, branch_id, handoff_id),
            UNIQUE KEY uq_session_handoff_idempotency
                (isolation_domain, owner_user_id, session_id, branch_id, idempotency_hash),
            INDEX idx_session_handoffs_state_deadline (state, deadline_ms)
        )",
    )?;

    // Replay seeks by owner, Run and event index. MatrixOne 4.2.8 can scan
    // historical rows for the same range on a composite secondary index.
    // Recheck actual scan rows before changing this key on a newer release.
    // https://github.com/matrixorigin/matrixone/issues/32209
    schema.declare("storage", "agent_run_events",
        "CREATE TABLE IF NOT EXISTS agent_run_events (
            id VARCHAR(64) NOT NULL,
            run_id VARCHAR(64) NOT NULL,
            event_idx BIGINT NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            event_type VARCHAR(64) NOT NULL,
            event_id VARCHAR(128) NOT NULL,
            invocation_supersession_scope_key VARCHAR(64) NULL,
            agent_id VARCHAR(255) NULL,
            subject_run_id VARCHAR(64) NULL,
            interaction_request_id VARCHAR(128) NULL,
            idempotency_key VARCHAR(128) NULL,
            event_hash VARCHAR(64) NOT NULL,
            producer_pod_id VARCHAR(128) NULL,
            payload_json LONGTEXT NOT NULL,
            request_id VARCHAR(64) NULL,
            trace_id VARCHAR(64) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, run_id, event_idx),
            UNIQUE KEY uq_run_event_owner_id (user_id, id),
            UNIQUE KEY uq_run_event_idempotency (user_id, run_id, idempotency_key),
            INDEX idx_agent_run_events_control_type_idx (user_id, run_id, event_type, event_idx),
            INDEX idx_agent_run_events_invocation_control (invocation_supersession_scope_key),
            INDEX idx_agent_run_events_owner_session_run_idx (user_id, session_id, run_id, event_idx),
            INDEX idx_agent_run_events_owner_session_subject (user_id, session_id, event_type, subject_run_id, event_idx),
            INDEX idx_agent_run_events_interaction (user_id, run_id, interaction_request_id, event_type, event_idx),
            INDEX idx_agent_run_events_user_created (user_id, created_at)
        )",
    )?;

    schema.declare("storage", "run_checkpoints",
        "CREATE TABLE IF NOT EXISTS run_checkpoints (
            checkpoint_id VARCHAR(64) NOT NULL,
            run_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            node_seq BIGINT NOT NULL DEFAULT 0,
            checkpoint_kind VARCHAR(32) NOT NULL,
            checkpoint_version VARCHAR(32) NOT NULL,
            idempotency_key VARCHAR(191) NOT NULL,
            checkpoint_json LONGTEXT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, checkpoint_id),
            UNIQUE KEY uniq_run_checkpoint_idem (user_id, run_id, checkpoint_kind, idempotency_key),
            INDEX idx_run_checkpoints_user_run_created (user_id, run_id, created_at),
            INDEX idx_run_checkpoints_session_kind_created (user_id, session_id, checkpoint_kind, created_at)
        )",
    )?;

    // `tool_exactly_once_results` is retired and is not a runtime authority.
    // Startup deliberately leaves any historical table untouched: removing
    // side-effect evidence is an explicit administrative lifecycle action,
    // not schema bootstrap. No compatibility read or migration is performed.

    schema.declare(
        "storage",
        "tool_invocation_ledger",
        "CREATE TABLE IF NOT EXISTS tool_invocation_ledger (
            user_id             VARCHAR(128) NOT NULL,
            session_id          VARCHAR(128) NOT NULL,
            run_id              VARCHAR(128) NOT NULL,
            turn_chain_id       VARCHAR(128) NOT NULL,
            invocation_id       VARCHAR(128) NOT NULL,
            identity_key        VARCHAR(71) NOT NULL,
            fingerprint_json    JSON NOT NULL,
            decision_json       JSON NOT NULL,
            state               VARCHAR(32) NOT NULL,
            dispatch_certainty  VARCHAR(32) NOT NULL,
            attempt_count       BIGINT UNSIGNED NOT NULL DEFAULT 0,
            dispatch_owner      VARCHAR(64) NULL,
            dispatch_lease_expires_at DATETIME(6) NULL,
            outcome_json        JSON NULL,
            completion_source_json JSON NULL,
            PRIMARY KEY (user_id, session_id, run_id, turn_chain_id, invocation_id),
            INDEX idx_tool_invocation_run_compaction
                (user_id, session_id, run_id, state, identity_key),
            INDEX idx_tool_invocation_session_state
                (user_id, session_id, state, identity_key)
        )",
    )?;

    schema.declare(
        "storage",
        "tool_invocation_archive_chunks",
        "CREATE TABLE IF NOT EXISTS tool_invocation_archive_chunks (
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            run_id VARCHAR(64) NOT NULL,
            chunk_index BIGINT UNSIGNED NOT NULL,
            artifact_id VARCHAR(64) NOT NULL,
            first_identity_key VARCHAR(71) NOT NULL,
            last_identity_key VARCHAR(71) NOT NULL,
            record_count BIGINT UNSIGNED NOT NULL,
            encoded_bytes BIGINT UNSIGNED NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, session_id, run_id, chunk_index),
            UNIQUE KEY uq_tool_invocation_archive_artifact
                (user_id, session_id, artifact_id),
            INDEX idx_tool_invocation_archive_lookup
                (user_id, session_id, run_id, first_identity_key, last_identity_key)
        )",
    )?;

    // ── Web transcript hydration + device lease state (Phase 2 / G13+G19+G25) ──
    schema.declare("storage",
        "session_transcript_items",
        "CREATE TABLE IF NOT EXISTS session_transcript_items (
            session_id VARCHAR(64) NOT NULL,
            item_seq BIGINT NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            run_id VARCHAR(64) NULL,
            role VARCHAR(32) NOT NULL,
            content LONGTEXT NOT NULL,
            payload_json LONGTEXT NULL,
            source_event_id VARCHAR(128) NULL,
            content_hash VARCHAR(128) NOT NULL,
            canonical_completed_turn BIGINT NULL,
            canonical_conversation_seq BIGINT NULL,
            canonical_root_hash VARCHAR(64) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, session_id, item_seq),
            INDEX idx_transcript_owner_run (user_id, run_id),
            UNIQUE KEY uq_transcript_owner_session_source_event (user_id, session_id, source_event_id),
            INDEX idx_transcript_owner_session_commit_item
                (user_id, session_id, canonical_completed_turn, item_seq)
        )",
    )?;

    schema.declare(
        "storage",
        "session_device_leases",
        "CREATE TABLE IF NOT EXISTS session_device_leases (
            lease_id VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            device_id VARCHAR(128) NOT NULL,
            device_fingerprint VARCHAR(128) NOT NULL,
            device_key_hash CHAR(64) NOT NULL,
            trust_level VARCHAR(32) NOT NULL DEFAULT 'new_device',
            status VARCHAR(32) NOT NULL DEFAULT 'active',
            last_monotonic_id BIGINT NOT NULL DEFAULT 0,
            expires_at DATETIME(6) NOT NULL,
            revoked_at DATETIME(6) NULL,
            request_id VARCHAR(128) NULL,
            trace_id VARCHAR(128) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, lease_id),
            UNIQUE KEY uq_session_device (user_id, session_id, device_id),
            INDEX idx_device_leases_user_session (user_id, session_id, status, updated_at),
            INDEX idx_device_leases_fingerprint (user_id, device_fingerprint, status),
            INDEX idx_device_leases_expiry (status, expires_at)
        )",
    )?;

    schema.declare(
        "storage",
        "session_device_challenges",
        "CREATE TABLE IF NOT EXISTS session_device_challenges (
            challenge_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            device_id VARCHAR(128) NOT NULL,
            device_fingerprint VARCHAR(128) NOT NULL,
            purpose VARCHAR(32) NOT NULL,
            challenge_digest CHAR(64) NOT NULL,
            expires_at DATETIME(6) NOT NULL,
            consumed_at DATETIME(6) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, challenge_id),
            INDEX idx_device_challenges_owner_device
                (user_id, session_id, device_id, created_at),
            INDEX idx_device_challenges_expiry (expires_at, consumed_at)
        )",
    )?;
    // ── Sweeper leader election (prevents duplicate background work in
    // multi-pod deployments). One row per sweeper type; pods CAS-update
    // the lease every TTL/2 seconds. Only the lease holder runs work.
    // Table created idempotently via IF NOT EXISTS — no DROP, no data loss.
    schema.declare(
        "storage",
        "sweeper_leases",
        "CREATE TABLE IF NOT EXISTS sweeper_leases (
            sweeper_name VARCHAR(128) PRIMARY KEY,
            owner_pod_id VARCHAR(256) NOT NULL,
            expires_at DATETIME(6) NOT NULL,
            version INT UNSIGNED NOT NULL DEFAULT 0,
            cursor_updated_at DATETIME(6) NOT NULL DEFAULT '1970-01-01 00:00:00.000000',
            cursor_user_id VARCHAR(128) NOT NULL DEFAULT '',
            cursor_run_id VARCHAR(64) NOT NULL DEFAULT '',
            scan_generation BIGINT UNSIGNED NOT NULL DEFAULT 0,
            compaction_updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        )",
    )?;

    // ── State projection v1 (Phase 4 / G2+G4+G5+G6+G14+G16+G20) ────────

    schema.declare(
        "storage",
        "agent_event_edges",
        "CREATE TABLE IF NOT EXISTS agent_event_edges (
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            child_event_id VARCHAR(128) NOT NULL,
            parent_event_id VARCHAR(128) NOT NULL,
            relation_kind VARCHAR(32) NOT NULL DEFAULT 'causal',
            parent_order INT NOT NULL DEFAULT 0,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, child_event_id, parent_event_id, relation_kind),
            INDEX idx_agent_event_edges_owner_session_child (user_id, session_id, child_event_id),
            INDEX idx_agent_event_edges_owner_child (user_id, child_event_id, parent_order),
            INDEX idx_agent_event_edges_owner_parent (user_id, parent_event_id, parent_order)
        )",
    )?;

    schema.declare(
        "storage",
        "infra_llm_models",
        "CREATE TABLE IF NOT EXISTS infra_llm_models (
            model_id VARCHAR(64) PRIMARY KEY,
            model_name VARCHAR(100) NOT NULL UNIQUE,
            provider VARCHAR(50) NOT NULL,
            api_key_encrypted TEXT NULL,
            base_url VARCHAR(500) NULL,
            description TEXT NULL,
            is_active SMALLINT NOT NULL DEFAULT 1,
            context_window INT NOT NULL,
            max_completion_tokens INT NULL,
            input_modalities JSON NOT NULL,
            output_modalities JSON NOT NULL,
            supported_parameters JSON NOT NULL,
            pricing JSON NOT NULL,
            architecture VARCHAR(100) NULL,
            tags JSON NOT NULL,
            quirks JSON NOT NULL,
            thinking_probe_json JSON NULL,
            created_by VARCHAR(128) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            CONSTRAINT chk_infra_llm_models_context_window CHECK (context_window > 0),
            INDEX idx_infra_llm_models_active_provider_name (is_active, provider, model_name)
        )",
    )?;

    schema.declare("storage", "user_llm_models", USER_LLM_MODELS_CREATE_SQL)?;

    schema.declare(
        "storage",
        "user_llm_connections",
        crate::chatgpt::CONNECTIONS_TABLE_SQL,
    )?;
    schema.declare(
        "storage",
        "user_llm_authorizations",
        crate::chatgpt::AUTHORIZATIONS_TABLE_SQL,
    )?;

    // The invocation row freezes its admitted route and price. Each physical
    // delivery attempt commits before provider I/O and references this row.
    schema.declare("storage", "inference_invocations",
        "CREATE TABLE IF NOT EXISTS inference_invocations (
            invocation_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            scope_kind VARCHAR(16) NOT NULL,
            run_id VARCHAR(64) NULL,
            admission_token CHAR(32) NOT NULL,
            owner_token CHAR(32) NOT NULL,
            owner_generation BIGINT NOT NULL,
            owner_lease_expires_at DATETIME(6) NOT NULL,
            turn_index BIGINT NOT NULL,
            round_index BIGINT NOT NULL,
            operation_id VARCHAR(64) NOT NULL,
            logical_attempt BIGINT NOT NULL,
            purpose VARCHAR(64) NOT NULL,
            offering_id VARCHAR(64) NOT NULL,
            resolved_model_name VARCHAR(255) NOT NULL,
            upstream_model_name VARCHAR(255) NOT NULL,
            provider VARCHAR(64) NOT NULL,
            execution_placement VARCHAR(32) NOT NULL,
            access_kind VARCHAR(32) NOT NULL,
            price_snapshot_json JSON NULL,
            status VARCHAR(32) NOT NULL,
            terminal_fingerprint CHAR(64) NULL,
            usage_status VARCHAR(32) NOT NULL,
            provider_delivery_state VARCHAR(32) NOT NULL,
            input_tokens BIGINT NOT NULL DEFAULT 0,
            output_tokens BIGINT NOT NULL DEFAULT 0,
            cache_read_tokens BIGINT NOT NULL DEFAULT 0,
            cache_creation_tokens BIGINT NOT NULL DEFAULT 0,
            provider_response_id VARCHAR(255) NULL,
            error_kind VARCHAR(64) NULL,
            error_message TEXT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            terminal_at DATETIME(6) NULL,
            PRIMARY KEY (user_id, invocation_id),
            CONSTRAINT chk_inference_invocations_scope_kind
                CHECK (scope_kind IN ('run', 'session')),
            CONSTRAINT chk_inference_invocations_scope_owner
                CHECK ((scope_kind = 'run' AND run_id IS NOT NULL)
                    OR (scope_kind = 'session' AND run_id IS NULL)),
            CONSTRAINT chk_inference_invocations_status
                CHECK (status IN ('admitted', 'succeeded', 'failed', 'cancelled', 'delivery_unknown')),
            CONSTRAINT chk_inference_invocations_usage_status
                CHECK (usage_status IN ('provider_exact', 'provider_partial', 'unavailable')),
            CONSTRAINT chk_inference_invocations_delivery_state
                CHECK (provider_delivery_state IN ('unknown', 'pre_delivery', 'delivery_authorized')),
            INDEX idx_inference_invocations_owner_session_created (user_id, session_id, created_at, invocation_id),
            INDEX idx_inference_invocations_owner_turn (user_id, session_id, turn_index, purpose, invocation_id),
            INDEX idx_inference_invocations_owner_run_created (user_id, run_id, created_at, invocation_id),
            INDEX idx_inference_invocations_logical_cursor
                (user_id, scope_kind, session_id, run_id,
                 turn_index, round_index, operation_id, purpose, logical_attempt),
            INDEX idx_inference_invocations_owner_lease
                (owner_lease_expires_at, user_id, invocation_id)
        )",
    )?;

    schema.declare("storage", "inference_provider_attempts",
        "CREATE TABLE IF NOT EXISTS inference_provider_attempts (
            attempt_id VARCHAR(64) NOT NULL,
            invocation_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            run_id VARCHAR(64) NULL,
            attempt_index BIGINT NOT NULL,
            provider VARCHAR(64) NOT NULL,
            admission_token CHAR(32) NOT NULL,
            provider_protocol VARCHAR(32) NOT NULL,
            provider_wire_hash CHAR(64) NOT NULL,
            provider_wire_bytes BIGINT NOT NULL,
            status VARCHAR(32) NOT NULL,
            terminal_fingerprint CHAR(64) NULL,
            usage_status VARCHAR(32) NOT NULL,
            input_tokens BIGINT NOT NULL DEFAULT 0,
            output_tokens BIGINT NOT NULL DEFAULT 0,
            cache_read_tokens BIGINT NOT NULL DEFAULT 0,
            cache_creation_tokens BIGINT NOT NULL DEFAULT 0,
            provider_response_id VARCHAR(255) NULL,
            error_kind VARCHAR(64) NULL,
            error_message TEXT NULL,
            started_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            terminal_at DATETIME(6) NULL,
            context_expired_at DATETIME(6) NULL,
            runner_id VARCHAR(64) NULL,
            runner_journal_id VARCHAR(64) NULL,
            runner_grant_json TEXT NULL,
            runner_grant_expires_at DATETIME(6) NULL,
            runner_deadline_at DATETIME(6) NULL,
            runner_capacity_retired_at DATETIME(6) NULL,
            runner_capacity_retired_by_boot VARCHAR(64) NULL,
            runner_cancel_requested_at DATETIME(6) NULL,
            runner_response_artifact_id VARCHAR(64) NULL,
            runner_response_hash CHAR(64) NULL,
            runner_response_bytes BIGINT NULL,
            runner_terminal_hash CHAR(64) NULL,
            runner_terminal_conflict BOOLEAN NOT NULL DEFAULT FALSE,
            runner_dispatch_claim_token VARCHAR(64) NULL,
            runner_dispatch_claim_expires_at DATETIME(6) NULL,
            runner_admission_rejection TEXT NULL,
            runner_local_fence_at DATETIME(6) NULL,
            runner_provider_started_at DATETIME(6) NULL,
            runner_execution_observed_at DATETIME(6) NULL,
            runner_execution_edge_id VARCHAR(128) NULL,
            runner_no_start_evidence VARCHAR(32) NULL,
            runner_recovery_owner VARCHAR(64) GENERATED ALWAYS AS (
                IF(runner_id IS NOT NULL AND status = 'started' AND runner_terminal_hash IS NULL
                   AND runner_capacity_retired_at IS NULL, runner_id, NULL)
            ) STORED,
            PRIMARY KEY (user_id, attempt_id),
            CONSTRAINT chk_inference_provider_attempts_status
                CHECK (status IN ('started', 'succeeded', 'failed', 'cancelled', 'delivery_unknown')),
            CONSTRAINT chk_inference_provider_attempts_usage_status
                CHECK (usage_status IN ('provider_exact', 'provider_partial', 'unavailable')),
            CONSTRAINT chk_inference_provider_attempts_wire
                CHECK (provider_protocol IN ('openai_compatible', 'anthropic_messages', 'bedrock_converse', 'typesafe_systemone')
                    AND provider_wire_bytes > 0),
            UNIQUE KEY uq_inference_provider_attempt (user_id, invocation_id, attempt_index),
            INDEX idx_inference_attempts_owner_session_started (user_id, session_id, started_at, attempt_id),
            INDEX idx_inference_runner_recovery (runner_id, status, runner_grant_expires_at, user_id, attempt_id),
            INDEX idx_inference_runner_recovery_page (runner_recovery_owner),
            INDEX idx_inference_attempts_owner_run_started (user_id, run_id, started_at, attempt_id)
        )",
    )?;

    schema.declare(
        "storage",
        "model_request_context_events",
        "CREATE TABLE IF NOT EXISTS model_request_context_events (
            event_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            attempt_id VARCHAR(64) NOT NULL,
            invocation_id VARCHAR(64) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            run_id VARCHAR(64) NULL,
            event_stage VARCHAR(16) NOT NULL,
            terminal_status VARCHAR(32) NULL,
            event_json LONGTEXT NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, event_id),
            CONSTRAINT chk_model_request_context_stage
                CHECK (event_stage IN ('accepted', 'terminal')),
            CONSTRAINT chk_model_request_context_terminal
                CHECK ((event_stage = 'accepted' AND terminal_status IS NULL)
                    OR (event_stage = 'terminal' AND terminal_status IN
                        ('succeeded', 'failed', 'cancelled', 'delivery_unknown'))),
            UNIQUE KEY uq_model_request_context_attempt_stage
                (user_id, attempt_id, event_stage),
            INDEX idx_model_request_context_owner_session_created
                (user_id, session_id, created_at, event_id),
            INDEX idx_model_request_context_created_event
                (created_at, event_id)
        )",
    )?;

    // A settlement debt is written by the logical lifecycle owner, or by a
    // successful provider attempt (which is itself a final fact). It is the
    // only recovery input: a failed physical attempt may still be retried and
    // therefore must never be inferred as a failed logical invocation.
    schema.declare("storage",
        "inference_invocation_settlement_debts",
        "CREATE TABLE IF NOT EXISTS inference_invocation_settlement_debts (
            user_id VARCHAR(128) NOT NULL,
            invocation_id VARCHAR(64) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            terminal_status VARCHAR(32) NOT NULL,
            terminal_fingerprint CHAR(64) NOT NULL,
            usage_status VARCHAR(32) NOT NULL DEFAULT 'unavailable',
            input_tokens BIGINT NOT NULL DEFAULT 0,
            output_tokens BIGINT NOT NULL DEFAULT 0,
            cache_read_tokens BIGINT NOT NULL DEFAULT 0,
            cache_creation_tokens BIGINT NOT NULL DEFAULT 0,
            provider_response_id VARCHAR(255) NULL,
            error_kind VARCHAR(64) NULL,
            error_message TEXT NULL,
            provider_attempt_id VARCHAR(64) NULL,
            provider_delivery_state VARCHAR(32) NOT NULL DEFAULT 'unknown',
            reconciliation_status VARCHAR(16) NOT NULL DEFAULT 'pending',
            quarantine_reason VARCHAR(255) NULL,
            next_retry_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, invocation_id),
            INDEX idx_inference_settlement_owner_session_created
                (user_id, session_id, created_at, invocation_id),
            INDEX idx_inference_settlement_recovery_ready
                (reconciliation_status, next_retry_at, user_id, invocation_id),
            CONSTRAINT chk_inference_invocation_settlement_debts_status
                CHECK (terminal_status IN ('succeeded', 'failed', 'cancelled', 'delivery_unknown')),
            CONSTRAINT chk_inference_invocation_settlement_debts_usage_status
                CHECK (usage_status IN ('provider_exact', 'provider_partial', 'unavailable')),
            CONSTRAINT chk_inference_invocation_settlement_debts_delivery_state
                CHECK (provider_delivery_state IN ('unknown', 'pre_delivery', 'delivery_authorized')),
            CONSTRAINT chk_inference_invocation_settlement_debts_reconciliation_status
                CHECK (reconciliation_status IN ('pending', 'quarantined'))
        )",
    )?;

    // Server-wide admin config KV store. Holds settings that the admin explicitly manages
    // via `astra admin config set/get/unset` (first key: `reasoning_offering_id`).
    schema.declare(
        "storage",
        "admin_config",
        "CREATE TABLE IF NOT EXISTS admin_config (
            config_key VARCHAR(100) PRIMARY KEY,
            config_value TEXT NOT NULL,
            updated_by VARCHAR(128) NULL,
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        )",
    )?;

    schema.declare(
        "storage",
        "user_preferences",
        "CREATE TABLE IF NOT EXISTS user_preferences (
            pref_id VARCHAR(64) PRIMARY KEY,
            user_id VARCHAR(128) NOT NULL,
            pref_key VARCHAR(100) NOT NULL,
            pref_value LONGTEXT NOT NULL,
            version INT NOT NULL DEFAULT 1,
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            UNIQUE KEY idx_prefs_user_key (user_id, pref_key)
        )",
    )?;

    // Skills registry — master catalog for database-backed skills.
    //
    // Important visibility contract:
    // - Local filesystem skills discovered by the CLI stay local to the CLI.
    // - Web/runtime skills must live in this table.
    // - Query paths expose only `created_by = current_user OR is_public = 1`.
    //
    // The paired visibility indexes below support that union without forcing
    // MatrixOne to scan every active skill when a user has many private skills
    // and the public catalog is also large.
    schema.declare("storage", "skills_registry",
        "CREATE TABLE IF NOT EXISTS skills_registry (
            skill_id VARCHAR(64) PRIMARY KEY,
            skill_name VARCHAR(255) NOT NULL,
            version VARCHAR(64) NOT NULL,
            description TEXT NULL,
            skill_definition JSON NULL,
            dependencies JSON NULL,
            manifest JSON NULL,
            publisher_id VARCHAR(255) NULL,
            publisher_verified SMALLINT NOT NULL DEFAULT 0,
            trust_tier VARCHAR(32) NULL,
            min_runtime_version VARCHAR(50) NULL,
            compatibility_platforms JSON NULL,
            category VARCHAR(64) NULL,
            priority INT NULL,
            is_active SMALLINT NOT NULL DEFAULT 1,
            status VARCHAR(20) NOT NULL DEFAULT 'active',
            source VARCHAR(50) NOT NULL DEFAULT 'user',
            is_public SMALLINT NOT NULL DEFAULT 0,
            created_by VARCHAR(128) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            UNIQUE KEY uq_skill_name_version (skill_name, version),
            INDEX idx_skill_active_name (is_active, status, skill_name),
            INDEX idx_skill_active_created_at (is_active, created_at),
            INDEX idx_skill_visible_owner (is_active, created_by, created_at),
            INDEX idx_skill_visible_public (is_active, is_public, created_at),
            INDEX idx_skill_visible_name_owner (is_active, skill_name, created_by, is_public, created_at),
            INDEX idx_skill_source_name (source, skill_name),
            INDEX idx_skill_active_name_ver (is_active, skill_name, version)
        )",
    )?;

    schema.declare(
        "storage",
        "edge_agent_registry",
        "CREATE TABLE IF NOT EXISTS edge_agent_registry (
            user_id VARCHAR(128) NOT NULL,
            registry_id VARCHAR(64) NOT NULL,
            edge_agent_id VARCHAR(255) NOT NULL,
            edge_id VARCHAR(128) NOT NULL,
            hostname VARCHAR(255) NULL,
            worktree_path VARCHAR(512) NULL,
            materialization_id VARCHAR(128) NULL,
            capabilities_json TEXT NULL,
            workspace_id VARCHAR(512) NULL,
            registration_claim_id VARCHAR(64) NULL,
            registration_claim_expires_at DATETIME(6) NULL,
            registration_state TINYINT NOT NULL DEFAULT 1,
            registration_previous_edge_id VARCHAR(128) NULL,
            inference_journal_id VARCHAR(64) NULL,
            inference_boot_nonce VARCHAR(64) NULL,
            inference_edge_id VARCHAR(128) NULL,
            inference_pool_id VARCHAR(128) NULL,
            inference_publication_revision BIGINT NOT NULL DEFAULT 0,
            registered_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            last_heartbeat_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, registry_id),
            UNIQUE KEY uq_edge_registry_user_agent (user_id, edge_agent_id),
            INDEX idx_inference_pool_runner (inference_pool_id, edge_agent_id, user_id),
            INDEX idx_edge_registry_agent_workspace (edge_agent_id, workspace_id),
            INDEX idx_edge_registry_user_workspace_agent (user_id, workspace_id, edge_agent_id)
        )",
    )?;

    schema.declare(
        "storage",
        "runner_model_binding_publications",
        "CREATE TABLE IF NOT EXISTS runner_model_binding_publications (
            user_id VARCHAR(128) NOT NULL,
            runner_id VARCHAR(64) NOT NULL,
            journal_id VARCHAR(64) NOT NULL,
            publication_revision BIGINT NOT NULL,
            operation_id VARCHAR(64) NOT NULL,
            operation_hash CHAR(64) NOT NULL,
            binding_id VARCHAR(64) NOT NULL,
            offering_id VARCHAR(64) NOT NULL,
            binding_revision BIGINT NOT NULL,
            profile_revision BIGINT NOT NULL,
            enabled BOOLEAN NOT NULL,
            definition_json TEXT NULL,
            PRIMARY KEY (user_id, runner_id, journal_id, binding_id),
            UNIQUE KEY uq_runner_binding_operation (user_id, runner_id, journal_id, operation_id),
            INDEX idx_runner_binding_offering (user_id, offering_id)
        )",
    )?;

    schema.declare("storage", "edge_pending_dispatch",
        "CREATE TABLE IF NOT EXISTS edge_pending_dispatch (
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            run_id VARCHAR(128) NOT NULL,
            turn_chain_id VARCHAR(128) NOT NULL,
            edge_agent_id VARCHAR(255) NOT NULL,
            request_id VARCHAR(128) NOT NULL,
            run_owner_user_id VARCHAR(128) NOT NULL,
            tool_name VARCHAR(255) NULL,
            payload_digest CHAR(64) NOT NULL,
            payload_json LONGTEXT NULL,
            result_json LONGTEXT NULL,
            status VARCHAR(16) NOT NULL DEFAULT 'pending',
            pod_id VARCHAR(128) NULL,
            dispatched_at DATETIME(6) NULL,
            completed_at DATETIME(6) NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (session_id, run_id, turn_chain_id, request_id, user_id),
            INDEX idx_edge_dispatch_status_user (status, user_id, edge_agent_id, created_at, session_id, run_id, turn_chain_id, request_id),
            INDEX idx_edge_dispatch_created (created_at)
        )",
    )?;

    schema.declare("storage",
        "agent_bindings",
        "CREATE TABLE IF NOT EXISTS agent_bindings (
            id VARCHAR(64) PRIMARY KEY,
            owner_user_id VARCHAR(128) NOT NULL,
            principal_scope_id VARCHAR(64) NOT NULL,
            binding_name VARCHAR(255) NOT NULL,
            idempotency_key VARCHAR(255) NOT NULL,
            status VARCHAR(32) NOT NULL DEFAULT 'active',
            agent_md LONGTEXT NOT NULL,
            metadata_json LONGTEXT NULL,
            binding_schema_version VARCHAR(32) NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            disabled_at DATETIME(6) NULL,
            UNIQUE KEY uq_agent_bindings_owner_scope_name (owner_user_id, principal_scope_id, binding_name),
            UNIQUE KEY uq_agent_bindings_owner_scope_idempotency (owner_user_id, principal_scope_id, idempotency_key),
            INDEX idx_agent_bindings_owner_scope_status_created (owner_user_id, principal_scope_id, status, created_at)
        )",
    )?;

    schema.declare(
        "storage",
        "mcp_servers",
        "CREATE TABLE IF NOT EXISTS mcp_servers (
            id VARCHAR(64) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            name VARCHAR(128) NOT NULL,
            description TEXT NULL,
            transport VARCHAR(32) NOT NULL,
            url TEXT NOT NULL,
            is_active SMALLINT NOT NULL DEFAULT 1,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (owner_user_id, id),
            UNIQUE KEY uq_mcp_servers_owner_name (owner_user_id, name),
            INDEX idx_mcp_servers_owner_active (owner_user_id, is_active, updated_at)
        )",
    )?;

    schema.declare(
        "storage",
        "mcp_bindings",
        "CREATE TABLE IF NOT EXISTS mcp_bindings (
            id VARCHAR(64) NOT NULL,
            owner_user_id VARCHAR(128) NOT NULL,
            mcp_id VARCHAR(64) NOT NULL,
            key_hash VARCHAR(128) NOT NULL,
            key_value_encrypted TEXT NOT NULL,
            comment TEXT NULL,
            is_active SMALLINT NOT NULL DEFAULT 1,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (owner_user_id, id),
            UNIQUE KEY uq_mcp_bindings_owner_mcp_key (owner_user_id, mcp_id, key_hash),
            INDEX idx_mcp_bindings_owner_active (owner_user_id, is_active, updated_at),
            INDEX idx_mcp_bindings_owner_mcp (owner_user_id, mcp_id)
        )",
    )?;

    // ── Plans: cloud-authoritative plan state (user-owned, session-linked) ──
    // `subtask_count` is denormalized so list endpoints don't need to parse
    // `plan_json` just to render a card. Maintained by `PlanRepository::save`.
    schema.declare(
        "storage",
        "plans",
        "CREATE TABLE IF NOT EXISTS plans (
            user_id       VARCHAR(128) NOT NULL,
            plan_id       VARCHAR(64) NOT NULL,
            session_id    VARCHAR(64) NULL,
            goal          TEXT NOT NULL,
            phase         VARCHAR(32) NOT NULL,
            version       BIGINT NOT NULL DEFAULT 0,
            plan_json     LONGTEXT NOT NULL,
            plan_md       LONGTEXT NULL,
            progress_pct  INT NOT NULL DEFAULT 0,
            subtask_count INT NOT NULL DEFAULT 0,
            created_by    VARCHAR(128) NULL,
            created_at    DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at    DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            PRIMARY KEY (user_id, plan_id),
            INDEX idx_plans_user_updated (user_id, updated_at DESC),
            INDEX idx_plans_owner_session_updated (user_id, session_id, updated_at DESC),
            INDEX idx_plans_user_phase (user_id, phase)
        )",
    )?;

    schema.declare("storage", "session_artifacts",
        "CREATE TABLE IF NOT EXISTS session_artifacts (
            artifact_id VARCHAR(64) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            project_id VARCHAR(128) NULL,
            owner_run_id VARCHAR(128) NULL,
            owner_delegation_id VARCHAR(128) NULL,
            root_run_id VARCHAR(128) NULL,
            artifact_kind VARCHAR(64) NOT NULL,
            source VARCHAR(64) NULL,
            turn INT NULL,
            round INT NULL,
            content_json LONGTEXT NOT NULL,
            metadata JSON NULL,
            access_scope VARCHAR(32) NOT NULL DEFAULT 'delegation',
            retention_policy VARCHAR(32) NOT NULL DEFAULT 'default',
            retention_until DATETIME(6) NULL,
            status VARCHAR(32) NOT NULL DEFAULT 'active',
            normalize_version VARCHAR(16) NULL,
            cold_storage_ref VARCHAR(255) NULL,
            derived_from_artifact_id VARCHAR(128) NULL,
            referenced_by_citation_count INT NOT NULL DEFAULT 0,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            CONSTRAINT chk_session_artifacts_access_scope CHECK (access_scope IN ('private', 'delegation', 'delegation_direct', 'same_root_tree', 'user')),
            CONSTRAINT chk_session_artifacts_retention_policy CHECK (retention_policy IN ('default', 'permanent', 'project_long_term')),
            CONSTRAINT chk_session_artifacts_status CHECK (status IN ('active', 'expiring', 'expired')),
            PRIMARY KEY (user_id, session_id, artifact_id),
            INDEX idx_session_artifacts_owner_kind_order (user_id, session_id, artifact_kind, created_at, artifact_id),
            INDEX idx_session_artifacts_owner_session_order (user_id, session_id, created_at, artifact_id),
            INDEX idx_session_artifacts_owner_source_order (user_id, session_id, source, created_at, artifact_id),
            INDEX idx_session_artifacts_owner_created (user_id, created_at, session_id, artifact_id),
            INDEX idx_artifacts_root_scope (user_id, root_run_id, access_scope, status, updated_at, artifact_id),
            INDEX idx_artifacts_owner_run (user_id, owner_run_id, status, updated_at, artifact_id),
            INDEX idx_artifacts_retention (status, retention_until, retention_policy, user_id, session_id, artifact_id),
            INDEX idx_artifacts_project (user_id, project_id, status, retention_until, artifact_id),
            INDEX idx_artifacts_derived (user_id, session_id, derived_from_artifact_id)
        )",
    )?;

    schema.declare("storage",
        "session_artifact_references",
        "CREATE TABLE IF NOT EXISTS session_artifact_references (
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(64) NOT NULL,
            artifact_id VARCHAR(64) NOT NULL,
            reference_kind VARCHAR(32) NOT NULL,
            reference_id VARCHAR(128) NOT NULL,
            created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            CONSTRAINT chk_artifact_reference_kind CHECK (
                reference_kind IN ('invocation_ledger', 'manifest', 'citation', 'session_transcript')
            ),
            PRIMARY KEY (user_id, session_id, artifact_id, reference_kind, reference_id),
            INDEX idx_artifact_references_owner_reference
                (user_id, session_id, reference_kind, reference_id, artifact_id)
        )",
    )?;

    // ─── Skill management tables ─────────────────────────────────────────────────

    schema.declare("storage", "skill_installations",
        "CREATE TABLE IF NOT EXISTS skill_installations (
            installation_id  VARCHAR(36) PRIMARY KEY,
            user_id          VARCHAR(128) NOT NULL,
            skill_name       VARCHAR(128) NOT NULL,
            skill_version    VARCHAR(32) NOT NULL,
            status           VARCHAR(32) NOT NULL DEFAULT 'active',
            previous_version VARCHAR(32),
            installed_at     DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            updated_at       DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
            UNIQUE INDEX idx_si_user_skill (user_id, skill_name),
            INDEX idx_si_status (status)
        )",
    )?;

    Ok(schema)
}

fn verify_trace_clustering(table: &str, ddl: &str) -> Result<(), sqlx::Error> {
    // MatrixOne 在 SHOW CREATE TABLE 中返回有序聚簇键，STATISTICS 只包含逻辑索引。
    let normalized = ddl
        .trim_end()
        .replace(['`', ' ', '\n', '\t', '\r'], "")
        .to_ascii_lowercase();
    if !normalized.ends_with("clusterby(tenant_id,created_at)") {
        return Err(sqlx::Error::Protocol(format!(
            "{table} requires CLUSTER BY (tenant_id, created_at); {SCHEMA_RECOVERY_GUIDANCE}"
        )));
    }
    Ok(())
}

async fn verify_core_schema_shape(
    pool: &sqlx::Pool<MySql>,
    database: &str,
) -> Result<(), sqlx::Error> {
    validate_schema_identifier(database, "matrixone database")?;
    // CREATE IF NOT EXISTS does not validate existing tables. Reject missing
    // runtime fields without restoring the historical ALTER/repair path.
    let columns = query(
        "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, IS_NULLABLE, CHARACTER_MAXIMUM_LENGTH
         FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ?",
    )
    .bind(database)
    .fetch_all(pool)
    .await?
    .into_iter()
    .map(|row| {
        let table: String = row.try_get("TABLE_NAME")?;
        let column: String = row.try_get("COLUMN_NAME")?;
        if matches!(
            table.as_str(),
            "agent_sessions" | "agent_runs" | "agent_events"
        ) {
            if column == "tenant_id"
                && (!row
                    .try_get::<String, _>("DATA_TYPE")?
                    .eq_ignore_ascii_case("varchar")
                    || row.try_get::<String, _>("IS_NULLABLE")? != "YES"
                    || row.try_get::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")? != Some(36))
            {
                return Err(sqlx::Error::Protocol(format!(
                    "{table}.tenant_id must be nullable VARCHAR(36)"
                )));
            }
            if (matches!(column.as_str(), "user_id" | "session_id")
                || (table == "agent_runs" && column == "run_id")
                || (table == "agent_events" && column == "event_id"))
                && row.try_get::<String, _>("IS_NULLABLE")? != "NO"
            {
                return Err(sqlx::Error::Protocol(format!(
                    "{table}.{column} must be NOT NULL"
                )));
            }
        }
        if table == "user_llm_models"
            && matches!(column.as_str(), "api_key_encrypted" | "connection_id")
        {
            let connection = column == "connection_id";
            if !row
                .try_get::<String, _>("DATA_TYPE")?
                .eq_ignore_ascii_case(if connection { "varchar" } else { "text" })
                || row.try_get::<String, _>("IS_NULLABLE")? != "YES"
                || (connection
                    && row.try_get::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")? != Some(64))
            {
                return Err(sqlx::Error::Protocol(format!(
                    "invalid user_llm_models.{column} shape"
                )));
            }
        }
        if table == "user_llm_models"
            && matches!(
                column.as_str(),
                "inference_protocol" | "responses_reasoning_history"
            )
            && (!row
                .try_get::<String, _>("DATA_TYPE")?
                .eq_ignore_ascii_case("varchar")
                || row.try_get::<String, _>("IS_NULLABLE")? != "YES"
                || row.try_get::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")?
                    != Some(if column == "inference_protocol" {
                        32
                    } else {
                        16
                    }))
        {
            return Err(sqlx::Error::Protocol(format!(
                "invalid user_llm_models.{column} shape"
            )));
        }
        if table == "agent_run_events"
            && column == "invocation_supersession_scope_key"
            && (!row
                .try_get::<String, _>("DATA_TYPE")?
                .eq_ignore_ascii_case("varchar")
                || row.try_get::<String, _>("IS_NULLABLE")? != "YES"
                || row.try_get::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")? != Some(64))
        {
            return Err(sqlx::Error::Protocol(
                "agent_run_events.invocation_supersession_scope_key must be nullable VARCHAR(64)"
                    .into(),
            ));
        }
        if table == "auth_refresh_tokens"
            && column == "session_id"
            && (!row
                .try_get::<String, _>("DATA_TYPE")?
                .eq_ignore_ascii_case("varchar")
                || row.try_get::<String, _>("IS_NULLABLE")? != "NO"
                || row.try_get::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")? != Some(64))
        {
            return Err(sqlx::Error::Protocol(
                "invalid auth_refresh_tokens.session_id shape".into(),
            ));
        }
        if table == "auth_refresh_tokens"
            && matches!(
                column.as_str(),
                "browser_handle_hash" | "browser_ciphertext"
            )
        {
            let kind = if column == "browser_handle_hash" {
                "varchar"
            } else {
                "text"
            };
            if !row
                .try_get::<String, _>("DATA_TYPE")?
                .eq_ignore_ascii_case(kind)
                || row.try_get::<String, _>("IS_NULLABLE")? != "YES"
                || (column == "browser_handle_hash"
                    && row.try_get::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")? != Some(64))
            {
                return Err(sqlx::Error::Protocol(format!(
                    "invalid auth_refresh_tokens.{column} shape"
                )));
            }
        }
        Ok((table, column))
    })
    .collect::<Result<BTreeSet<_>, sqlx::Error>>()?;
    for (table, required) in [
        (
            "auth_refresh_tokens",
            &["session_id", "browser_handle_hash", "browser_ciphertext"][..],
        ),
        (
            "agent_sessions",
            &[
                "tenant_id",
                "delete_requested_at",
                "provider_creation_hash",
                "project_id",
                "project_retention_policy",
            ][..],
        ),
        ("agent_events", &["tenant_id", "session_id"][..]),
        ("agent_runs", &["tenant_id"][..]),
        ("session_context_heads", &["fork_base_json"][..]),
        (
            "conversation_manifest_nodes",
            &[
                "content_json",
                "total_canonical_bytes",
                "total_message_count",
                "reachable",
                "compaction_generation",
            ][..],
        ),
        (
            "agent_run_events",
            &[
                "subject_run_id",
                "interaction_request_id",
                "invocation_supersession_scope_key",
            ][..],
        ),
        (
            "tool_invocation_ledger",
            &[
                "decision_json",
                "dispatch_owner",
                "dispatch_lease_expires_at",
                "outcome_json",
                "completion_source_json",
            ][..],
        ),
        (
            "session_transcript_items",
            &[
                "payload_json",
                "canonical_completed_turn",
                "canonical_conversation_seq",
                "canonical_root_hash",
            ][..],
        ),
        ("inference_provider_attempts", &["context_expired_at"][..]),
        (
            "inference_invocation_settlement_debts",
            &[
                "session_id",
                "provider_attempt_id",
                "usage_status",
                "provider_delivery_state",
                "reconciliation_status",
                "quarantine_reason",
                "next_retry_at",
            ][..],
        ),
        (
            "edge_agent_registry",
            &[
                "workspace_id",
                "materialization_id",
                "registration_state",
                "registration_previous_edge_id",
                "registration_claim_id",
                "registration_claim_expires_at",
            ][..],
        ),
        ("infra_llm_models", &["thinking_probe_json"][..]),
        (
            "user_llm_models",
            &[
                "thinking_probe_json",
                "api_key_encrypted",
                "responses_reasoning_history",
                "connection_id",
                "inference_protocol",
            ][..],
        ),
    ] {
        for column in required {
            if !columns.contains(&(table.to_owned(), (*column).to_owned())) {
                return Err(sqlx::Error::Protocol(format!(
                    "core schema is incomplete: missing {table}.{column}; {SCHEMA_RECOVERY_GUIDANCE}"
                )));
            }
        }
    }
    let mut indexes: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    for row in query(
        "SELECT TABLE_NAME, INDEX_NAME, COLUMN_NAME, NON_UNIQUE FROM information_schema.STATISTICS
         WHERE TABLE_SCHEMA = ? ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX",
    )
    .bind(database)
    .fetch_all(pool)
    .await?
    {
        let table: String = row.try_get("TABLE_NAME")?;
        let index: String = row.try_get("INDEX_NAME")?;
        if matches!(
            (table.as_str(), index.as_str()),
            (
                "agent_runs",
                "uq_agent_runs_run_id" | "uq_agent_runs_owner_run"
            ) | ("agent_events", "uq_agent_events_owner_event")
        ) && row.try_get::<i64, _>("NON_UNIQUE")? != 0
        {
            return Err(sqlx::Error::Protocol(format!(
                "{table}.{index} must be unique"
            )));
        }
        if table == "auth_refresh_tokens"
            && matches!(
                index.as_str(),
                "idx_auth_refresh_tokens_user_expires" | "idx_auth_refresh_tokens_expires_at"
            )
            && row.try_get::<i64, _>("NON_UNIQUE")? != 1
        {
            return Err(sqlx::Error::Protocol(format!(
                "auth_refresh_tokens.{index} must be non-unique; {SCHEMA_RECOVERY_GUIDANCE}"
            )));
        }
        if table == "session_transcript_items"
            && index == "uq_transcript_owner_session_source_event"
            && row.try_get::<i64, _>("NON_UNIQUE")? != 0
        {
            return Err(sqlx::Error::Protocol(format!(
                "transcript source identity requires a unique owner/session/source constraint; {SCHEMA_RECOVERY_GUIDANCE}"
            )));
        }
        if table == "conversation_manifest_nodes"
            && index == "uq_context_manifest_root"
            && row.try_get::<i64, _>("NON_UNIQUE")? != 0
        {
            return Err(sqlx::Error::Protocol(format!(
                "conversation_manifest_nodes.uq_context_manifest_root must be unique; {SCHEMA_RECOVERY_GUIDANCE}"
            )));
        }
        if table == "agent_run_events"
            && index == "uq_run_event_owner_id"
            && row.try_get::<i64, _>("NON_UNIQUE")? != 0
        {
            return Err(sqlx::Error::Protocol(format!(
                "Run event row identity requires a unique owner/id constraint; {SCHEMA_RECOVERY_GUIDANCE}"
            )));
        }
        indexes
            .entry((table, index))
            .or_default()
            .push(row.try_get("COLUMN_NAME")?);
    }

    for obsolete in [
        "uq_auth_refresh_browser_handle",
        "uq_auth_refresh_tokens_hash",
        "idx_auth_refresh_tokens_session",
    ] {
        if indexes.contains_key(&("auth_refresh_tokens".to_owned(), obsolete.to_owned())) {
            return Err(sqlx::Error::Protocol(format!(
                "obsolete auth_refresh_tokens.{obsolete} index; {SCHEMA_RECOVERY_GUIDANCE}"
            )));
        }
    }

    // Cover canonical provider ownership and browser existence checks, including
    // issuer ordering, so an absent identity never requires a base-table scan.
    ensure_index_shape(
        &indexes,
        "auth_external_identities",
        "idx_external_identity_user",
        &[
            "astra_user_id",
            "provider_id",
            "external_subject",
            "updated_at",
        ],
    )?;

    ensure_index_shape(&indexes, "auth_refresh_tokens", "PRIMARY", &["session_id"])?;
    ensure_index_shape(
        &indexes,
        "auth_refresh_tokens",
        "idx_auth_refresh_tokens_user_expires",
        &["user_id", "expires_at"],
    )?;

    ensure_index_shape(
        &indexes,
        "auth_refresh_tokens",
        "idx_auth_refresh_tokens_expires_at",
        &["expires_at"],
    )?;

    if columns.contains(&("auth_refresh_tokens".to_owned(), "token_id".to_owned())) {
        return Err(sqlx::Error::Protocol(format!(
            "obsolete auth_refresh_tokens.token_id column; {SCHEMA_RECOVERY_GUIDANCE}"
        )));
    }

    fail_if_required_columns_missing_or_nullable(
        pool,
        database,
        "auth_users",
        &[
            "user_id",
            "username",
            "email",
            "password_hash",
            "is_active",
            "is_admin",
            "has_user_role",
            "created_at",
        ],
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "auth_users",
        "idx_auth_users_admin",
        &["is_admin"],
    )?;
    ensure_index_shape(
        &indexes,
        "agent_sessions",
        "idx_agent_sessions_delete_requested_owner",
        &["delete_requested_at", "user_id", "session_id"],
    )?;
    ensure_index_shape(
        &indexes,
        "agent_session_lifecycle_fences",
        "PRIMARY",
        &["user_id", "session_id"],
    )?;
    ensure_index_shape(
        &indexes,
        "agent_session_lifecycle_fences",
        "idx_agent_session_fences_pending_delete",
        &[
            "database_deleted_at",
            "delete_requested_at",
            "user_id",
            "session_id",
        ],
    )?;
    ensure_index_shape(
        &indexes,
        "agent_sessions",
        "PRIMARY",
        &["user_id", "session_id"],
    )?;
    fail_if_varchar_columns_shorter_than(
        pool,
        database,
        "agent_sessions",
        &[("last_event_id", AGENT_EVENT_ID_LEN as u64)],
    )
    .await?;
    verify_work_canonical_schema(pool, database).await?;
    fail_if_required_columns_missing_or_nullable(
        pool,
        database,
        "agent_events",
        &["payload_hash", "ingestion_write_id", "server_received_at"],
    )
    .await?;
    fail_if_obsolete_shape(
        pool,
        database,
        "agent_events",
        &[
            "user_id",
            "event_id",
            "payload_hash",
            "ingestion_write_id",
            "server_received_at",
        ],
        &[],
        &[],
    )
    .await?;
    fail_if_varchar_columns_shorter_than(
        pool,
        database,
        "agent_events",
        &[
            ("event_id", AGENT_EVENT_ID_LEN as u64),
            ("parent_event_id", AGENT_EVENT_ID_LEN as u64),
            ("causal_chain_id", AGENT_EVENT_ID_LEN as u64),
            ("payload_hash", 80),
            ("ingestion_write_id", 64),
        ],
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "agent_events",
        "uq_agent_events_owner_event",
        &["user_id", "event_id"],
    )?;
    for (index, expected_columns) in [
        (
            "idx_agent_events_owner_session_created",
            &["user_id", "session_id", "created_at"][..],
        ),
        (
            "idx_agent_events_owner_session_type_created",
            &["user_id", "session_id", "event_type", "created_at"][..],
        ),
        (
            "idx_agent_events_owner_session_model_created",
            &["user_id", "session_id", "llm_model_used", "created_at"][..],
        ),
        (
            "idx_agent_events_owner_session_parent",
            &["user_id", "session_id", "parent_event_id"][..],
        ),
        (
            "idx_agent_events_owner_causal_chain_created",
            &["user_id", "causal_chain_id", "created_at", "event_id"][..],
        ),
        (
            "idx_agent_events_trace",
            &["user_id", "session_id", "turn_id", "created_at"][..],
        ),
        (
            "idx_agent_events_run",
            &["user_id", "session_id", "run_id", "created_at"][..],
        ),
        (
            "idx_agent_events_parent_run",
            &["user_id", "session_id", "parent_run_id", "created_at"][..],
        ),
        (
            "idx_agent_events_tool_call",
            &["user_id", "session_id", "tool_call_id"][..],
        ),
        (
            "idx_agent_events_owner_session_turn",
            &["user_id", "session_id", "turn_seq"][..],
        ),
    ] {
        ensure_index_shape(&indexes, "agent_events", index, expected_columns)?;
    }
    crate::workspace_records::verify_workspace_record_tables(pool).await?;
    for (table, statement) in [
        ("agent_events", "SHOW CREATE TABLE agent_events"),
        ("agent_runs", "SHOW CREATE TABLE agent_runs"),
    ] {
        let row = query(statement).fetch_one(pool).await?;
        verify_trace_clustering(table, &row.try_get::<String, _>(1)?)?;
    }
    verify_agent_runs_canonical_schema(pool, database).await?;
    fail_if_required_columns_missing_or_nullable(
        pool,
        database,
        "agent_run_openings",
        &["user_id", "run_id", "session_id"],
    )
    .await?;
    fail_if_required_columns_missing_or_not_nullable(
        pool,
        database,
        "agent_run_openings",
        &[
            "opening_events_json",
            "opening_context_json",
            "admitted_model_name",
        ],
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "agent_run_openings",
        "PRIMARY",
        &["user_id", "run_id"],
    )?;
    ensure_index_shape(
        &indexes,
        "agent_run_openings",
        "idx_run_openings_owner_session_run",
        &["user_id", "session_id", "run_id"],
    )?;

    fail_if_varchar_columns_shorter_than(
        pool,
        database,
        "agent_runs",
        &[("trigger_event_id", AGENT_EVENT_ID_LEN as u64)],
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "conversation_manifest_nodes",
        "PRIMARY",
        &[
            "isolation_domain",
            "owner_user_id",
            "session_id",
            "branch_id",
            "compaction_generation",
            "conversation_seq",
        ],
    )?;
    ensure_index_shape(
        &indexes,
        "conversation_manifest_nodes",
        "uq_context_manifest_root",
        &["manifest_root"],
    )?;
    for (index, expected_columns) in [
        ("PRIMARY", &["user_id", "run_id", "event_idx"][..]),
        ("uq_run_event_owner_id", &["user_id", "id"][..]),
        (
            "uq_run_event_idempotency",
            &["user_id", "run_id", "idempotency_key"][..],
        ),
        (
            "idx_agent_run_events_control_type_idx",
            &["user_id", "run_id", "event_type", "event_idx"][..],
        ),
        (
            "idx_agent_run_events_invocation_control",
            &["invocation_supersession_scope_key"][..],
        ),
        (
            "idx_agent_run_events_owner_session_run_idx",
            &["user_id", "session_id", "run_id", "event_idx"][..],
        ),
        (
            "idx_agent_run_events_owner_session_subject",
            &[
                "user_id",
                "session_id",
                "event_type",
                "subject_run_id",
                "event_idx",
            ][..],
        ),
        (
            "idx_agent_run_events_interaction",
            &[
                "user_id",
                "run_id",
                "interaction_request_id",
                "event_type",
                "event_idx",
            ][..],
        ),
    ] {
        ensure_index_shape(&indexes, "agent_run_events", index, expected_columns)?;
    }
    ensure_index_shape(
        &indexes,
        "run_checkpoints",
        "PRIMARY",
        &["user_id", "checkpoint_id"],
    )?;
    ensure_index_shape(
        &indexes,
        "run_checkpoints",
        "uniq_run_checkpoint_idem",
        &["user_id", "run_id", "checkpoint_kind", "idempotency_key"],
    )?;
    ensure_index_shape(
        &indexes,
        "run_checkpoints",
        "idx_run_checkpoints_user_run_created",
        &["user_id", "run_id", "created_at"],
    )?;
    ensure_index_shape(
        &indexes,
        "run_checkpoints",
        "idx_run_checkpoints_session_kind_created",
        &["user_id", "session_id", "checkpoint_kind", "created_at"],
    )?;

    fail_if_required_columns_missing_or_nullable(
        pool,
        database,
        "tool_invocation_ledger",
        TOOL_INVOCATION_LEDGER_REQUIRED_COLUMNS,
    )
    .await?;
    fail_if_varchar_columns_shorter_than(
        pool,
        database,
        "tool_invocation_ledger",
        TOOL_INVOCATION_LEDGER_REQUIRED_VARCHAR_WIDTHS,
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "tool_invocation_ledger",
        "idx_tool_invocation_run_compaction",
        &["user_id", "session_id", "run_id", "state", "identity_key"],
    )?;
    ensure_index_shape(
        &indexes,
        "tool_invocation_ledger",
        "idx_tool_invocation_session_state",
        &["user_id", "session_id", "state", "identity_key"],
    )?;
    ensure_index_shape(
        &indexes,
        "tool_invocation_archive_chunks",
        "PRIMARY",
        &["user_id", "session_id", "run_id", "chunk_index"],
    )?;
    ensure_index_shape(
        &indexes,
        "tool_invocation_archive_chunks",
        "idx_tool_invocation_archive_lookup",
        &[
            "user_id",
            "session_id",
            "run_id",
            "first_identity_key",
            "last_identity_key",
        ],
    )?;
    ensure_index_shape(
        &indexes,
        "session_transcript_items",
        "PRIMARY",
        &["user_id", "session_id", "item_seq"],
    )?;
    ensure_index_shape(
        &indexes,
        "session_transcript_items",
        "idx_transcript_owner_run",
        &["user_id", "run_id"],
    )?;
    ensure_index_shape(
        &indexes,
        "session_transcript_items",
        "idx_transcript_owner_session_commit_item",
        &[
            "user_id",
            "session_id",
            "canonical_completed_turn",
            "item_seq",
        ],
    )?;
    ensure_index_shape(
        &indexes,
        "session_transcript_items",
        "uq_transcript_owner_session_source_event",
        &["user_id", "session_id", "source_event_id"],
    )?;
    fail_if_obsolete_shape(
        pool,
        database,
        "session_device_leases",
        &[
            "lease_id",
            "user_id",
            "session_id",
            "device_id",
            "device_fingerprint",
            "device_key_hash",
            "trust_level",
            "status",
            "last_monotonic_id",
            "expires_at",
        ],
        &[],
        &[],
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "session_device_leases",
        "PRIMARY",
        &["user_id", "lease_id"],
    )?;
    fail_if_obsolete_shape(
        pool,
        database,
        "agent_event_edges",
        &[
            "user_id",
            "session_id",
            "child_event_id",
            "parent_event_id",
            "relation_kind",
            "parent_order",
        ],
        &[],
        &[
            "idx_agent_event_edges_child",
            "idx_agent_event_edges_parent",
        ],
    )
    .await?;
    fail_if_required_columns_missing_or_nullable(
        pool,
        database,
        "agent_event_edges",
        &["user_id", "session_id"],
    )
    .await?;
    fail_if_varchar_columns_shorter_than(
        pool,
        database,
        "agent_event_edges",
        &[
            ("child_event_id", AGENT_EVENT_ID_LEN as u64),
            ("parent_event_id", AGENT_EVENT_ID_LEN as u64),
        ],
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "inference_invocations",
        "idx_inference_invocations_logical_cursor",
        &[
            "user_id",
            "scope_kind",
            "session_id",
            "run_id",
            "turn_index",
            "round_index",
            "operation_id",
            "purpose",
            "logical_attempt",
        ],
    )?;
    ensure_index_shape(
        &indexes,
        "inference_invocations",
        "idx_inference_invocations_owner_lease",
        &["owner_lease_expires_at", "user_id", "invocation_id"],
    )?;
    ensure_index_shape(
        &indexes,
        "model_request_context_events",
        "idx_model_request_context_created_event",
        &["created_at", "event_id"],
    )?;
    for (index, columns) in [
        (
            "idx_inference_settlement_owner_session_created",
            &["user_id", "session_id", "created_at", "invocation_id"][..],
        ),
        (
            "idx_inference_settlement_recovery_ready",
            &[
                "reconciliation_status",
                "next_retry_at",
                "user_id",
                "invocation_id",
            ],
        ),
    ] {
        ensure_index_shape(
            &indexes,
            "inference_invocation_settlement_debts",
            index,
            columns,
        )?;
    }
    fail_if_required_columns_missing_or_nullable(
        pool,
        database,
        "inference_invocation_settlement_debts",
        &[
            "usage_status",
            "provider_delivery_state",
            "reconciliation_status",
            "next_retry_at",
        ],
    )
    .await?;
    fail_if_required_columns_missing_or_nullable(
        pool,
        database,
        "inference_invocations",
        &[
            "scope_kind",
            "operation_id",
            "offering_id",
            "resolved_model_name",
            "upstream_model_name",
            "provider",
            "execution_placement",
            "access_kind",
        ],
    )
    .await?;
    verify_inference_invocation_schema_contract(pool, database).await?;
    verify_inference_provider_attempt_schema_contract(pool, database).await?;
    for (table, nullable_columns) in [
        (
            "inference_invocations",
            &["run_id", "price_snapshot_json"][..],
        ),
        ("inference_provider_attempts", &["run_id"][..]),
        (
            "inference_invocation_settlement_debts",
            &["provider_attempt_id", "quarantine_reason"][..],
        ),
    ] {
        fail_if_required_columns_missing_or_not_nullable(pool, database, table, nullable_columns)
            .await?;
    }
    ensure_index_shape(
        &indexes,
        "skills_registry",
        "idx_skill_active_name_ver",
        &["is_active", "skill_name", "version"],
    )?;
    ensure_index_shape(
        &indexes,
        "edge_agent_registry",
        "PRIMARY",
        &["user_id", "registry_id"],
    )?;
    ensure_edge_pending_dispatch_storage(pool, database).await?;
    fail_if_obsolete_shape(
        pool,
        database,
        "edge_pending_dispatch",
        EDGE_PENDING_DISPATCH_IDENTITY_COLUMNS,
        &["dispatch_id"],
        &["uq_edge_dispatch_owner_request"],
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "edge_pending_dispatch",
        "PRIMARY",
        EDGE_PENDING_DISPATCH_IDENTITY_COLUMNS,
    )?;
    ensure_index_shape(
        &indexes,
        "edge_pending_dispatch",
        "idx_edge_dispatch_status_user",
        &[
            "status",
            "user_id",
            "edge_agent_id",
            "created_at",
            "session_id",
            "run_id",
            "turn_chain_id",
            "request_id",
        ],
    )?;
    fail_if_required_column_nullability_mismatches(
        pool,
        database,
        "agent_bindings",
        &[
            ("owner_user_id", ColumnNullability::NotNull),
            ("principal_scope_id", ColumnNullability::NotNull),
        ],
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "agent_bindings",
        "uq_agent_bindings_owner_scope_name",
        &["owner_user_id", "principal_scope_id", "binding_name"],
    )?;
    ensure_index_shape(
        &indexes,
        "agent_bindings",
        "uq_agent_bindings_owner_scope_idempotency",
        &["owner_user_id", "principal_scope_id", "idempotency_key"],
    )?;
    ensure_index_shape(
        &indexes,
        "agent_bindings",
        "idx_agent_bindings_owner_scope_status_created",
        &[
            "owner_user_id",
            "principal_scope_id",
            "status",
            "created_at",
        ],
    )?;
    fail_if_varchar_columns_shorter_than(pool, database, "mcp_servers", &[("id", 64)]).await?;
    ensure_index_shape(&indexes, "mcp_servers", "PRIMARY", &["owner_user_id", "id"])?;
    ensure_index_shape(
        &indexes,
        "mcp_servers",
        "uq_mcp_servers_owner_name",
        &["owner_user_id", "name"],
    )?;
    ensure_index_shape(
        &indexes,
        "mcp_servers",
        "idx_mcp_servers_owner_active",
        &["owner_user_id", "is_active", "updated_at"],
    )?;
    fail_if_varchar_columns_shorter_than(
        pool,
        database,
        "mcp_bindings",
        &[("id", 64), ("mcp_id", 64)],
    )
    .await?;
    ensure_index_shape(
        &indexes,
        "mcp_bindings",
        "PRIMARY",
        &["owner_user_id", "id"],
    )?;
    ensure_index_shape(
        &indexes,
        "mcp_bindings",
        "uq_mcp_bindings_owner_mcp_key",
        &["owner_user_id", "mcp_id", "key_hash"],
    )?;
    ensure_index_shape(
        &indexes,
        "mcp_bindings",
        "idx_mcp_bindings_owner_active",
        &["owner_user_id", "is_active", "updated_at"],
    )?;
    ensure_index_shape(
        &indexes,
        "mcp_bindings",
        "idx_mcp_bindings_owner_mcp",
        &["owner_user_id", "mcp_id"],
    )?;
    ensure_index_shape(&indexes, "plans", "PRIMARY", &["user_id", "plan_id"])?;
    ensure_index_shape(
        &indexes,
        "plans",
        "idx_plans_owner_session_updated",
        &["user_id", "session_id", "updated_at"],
    )?;
    ensure_index_shape(
        &indexes,
        "session_artifacts",
        "PRIMARY",
        &["user_id", "session_id", "artifact_id"],
    )?;
    for (index, expected_columns) in [
        (
            "idx_session_artifacts_owner_kind_order",
            &[
                "user_id",
                "session_id",
                "artifact_kind",
                "created_at",
                "artifact_id",
            ][..],
        ),
        (
            "idx_session_artifacts_owner_session_order",
            &["user_id", "session_id", "created_at", "artifact_id"][..],
        ),
        (
            "idx_session_artifacts_owner_source_order",
            &[
                "user_id",
                "session_id",
                "source",
                "created_at",
                "artifact_id",
            ][..],
        ),
        (
            "idx_artifacts_root_scope",
            &[
                "user_id",
                "root_run_id",
                "access_scope",
                "status",
                "updated_at",
                "artifact_id",
            ][..],
        ),
    ] {
        ensure_index_shape(&indexes, "session_artifacts", index, expected_columns)?;
    }
    ensure_index_shape(
        &indexes,
        "session_artifacts",
        "idx_artifacts_retention",
        &[
            "status",
            "retention_until",
            "retention_policy",
            "user_id",
            "session_id",
            "artifact_id",
        ],
    )?;
    ensure_index_shape(
        &indexes,
        "session_artifact_references",
        "PRIMARY",
        &[
            "user_id",
            "session_id",
            "artifact_id",
            "reference_kind",
            "reference_id",
        ],
    )?;
    ensure_index_shape(
        &indexes,
        "session_artifact_references",
        "idx_artifact_references_owner_reference",
        &[
            "user_id",
            "session_id",
            "reference_kind",
            "reference_id",
            "artifact_id",
        ],
    )?;
    fail_if_obsolete_shape(
        pool,
        database,
        "skill_installations",
        &[
            "installation_id",
            "user_id",
            "skill_name",
            "skill_version",
            "status",
            "installed_at",
            "updated_at",
        ],
        &[
            "scope",
            "session_id",
            "workspace_id",
            "auto_activate_on_topic_match",
        ],
        &["idx_si_scope_target", "idx_si_auto_activate"],
    )
    .await?;
    Ok(())
}

trait DatabaseUserRow {
    fn string_column(&self, column: &'static str) -> Result<String, sqlx::Error>;
    fn optional_string_column(&self, column: &'static str) -> Result<Option<String>, sqlx::Error>;
    fn i16_column(&self, column: &'static str) -> Result<i16, sqlx::Error>;
}

impl DatabaseUserRow for sqlx::mysql::MySqlRow {
    fn string_column(&self, column: &'static str) -> Result<String, sqlx::Error> {
        self.try_get(column)
    }

    fn optional_string_column(&self, column: &'static str) -> Result<Option<String>, sqlx::Error> {
        self.try_get(column)
    }

    fn i16_column(&self, column: &'static str) -> Result<i16, sqlx::Error> {
        self.try_get(column)
    }
}

fn decode_database_user_row(row: &impl DatabaseUserRow) -> Result<DatabaseUserRecord, sqlx::Error> {
    Ok(DatabaseUserRecord {
        user_id: row.string_column("user_id")?,
        username: row.string_column("username")?,
        email: row.string_column("email")?,
        password_hash: row.string_column("password_hash")?,
        display_name: row.optional_string_column("display_name")?,
        is_active: row.i16_column("is_active")? != 0,
    })
}

pub fn database_user_from_row(
    row: sqlx::mysql::MySqlRow,
) -> Result<DatabaseUserRecord, sqlx::Error> {
    decode_database_user_row(&row)
}

pub fn session_record_from_row(
    row: sqlx::mysql::MySqlRow,
) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
    let metadata_json: String = row.try_get("metadata_json").map_err(internal_error)?;
    let metadata =
        serde_json::from_str::<serde_json::Value>(&metadata_json).map_err(internal_error)?;
    let metadata = match metadata {
        serde_json::Value::Object(map) => map,
        serde_json::Value::Null => serde_json::Map::new(),
        _ => {
            return Err(internal_error(
                "session metadata must deserialize to a JSON object",
            ));
        }
    };

    Ok(SessionRecord {
        session_id: row.try_get("session_id").map_err(internal_error)?,
        user_id: row.try_get("user_id").map_err(internal_error)?,
        agent_id: row.try_get("agent_id").map_err(internal_error)?,
        title: row.try_get("title").map_err(internal_error)?,
        metadata,
        status: row.try_get("status").map_err(internal_error)?,
        event_count: row.try_get("event_count").map_err(internal_error)?,
        created_at: row.try_get("created_at").map_err(internal_error)?,
        updated_at: row.try_get("updated_at").map_err(internal_error)?,
        ended_at: row.try_get("ended_at").map_err(internal_error)?,
    })
}

pub async fn log_session_audit(
    pool: &sqlx::Pool<MySql>,
    user_id: &str,
    action: &str,
    session_id: &str,
    details: serde_json::Value,
) {
    if let Err(e) = query(
        "INSERT INTO auth_audit_logs \
         (log_id, user_id, action, resource_type, resource_id, details, created_at) \
         VALUES (?, ?, ?, 'session', ?, ?, NOW())",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(user_id)
    .bind(action)
    .bind(session_id)
    .bind(details.to_string())
    .execute(pool)
    .await
    {
        tracing::warn!(
            target: "astra_services::storage",
            user_id = %user_id,
            action = %action,
            session_id = %session_id,
            error = %e,
            "failed to write auth audit log"
        );
    }
}

// ─── Expired Data Cleanup ────────────────────────────────────────────────────

/// Result of a single table cleanup operation.
#[derive(Debug, Clone)]
pub struct CleanupResult {
    pub table: &'static str,
    pub rows_deleted: u64,
}

/// Configuration for expiry policies of authentication and operational data.
pub struct RetentionPolicy {
    /// Minimum days to retain refresh tokens after expiry (default: 7).
    pub refresh_token_days: u32,
    /// Max age in days for inactive auth tokens (default: 30)
    pub auth_token_days: u32,
    /// Max age in days for audit logs (default: 90)
    pub audit_log_days: u32,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            refresh_token_days: 7,
            auth_token_days: 30,
            audit_log_days: 90,
        }
    }
}

/// Remove one bounded batch of credentials owned by inactive or deleted accounts.
pub async fn cleanup_inactive_memoria_credentials(pool: &sqlx::MySqlPool) -> Result<u64, String> {
    sqlx::query("DELETE FROM auth_tokens WHERE type = 'memoria_connection' AND provider = 'memoria' AND NOT EXISTS (SELECT 1 FROM auth_users WHERE user_id = auth_tokens.scope_user_id AND is_active = 1) ORDER BY created_at ASC, token_id ASC LIMIT 100")
        .execute(pool).await.map(|result| result.rows_affected())
        .map_err(|error| format!("cleanup inactive Memoria credentials: {error}"))
}

const AUTH_REFRESH_TOKEN_BATCH_LIMIT: u32 = 1000;

/// Result of a refresh retention batch, including evidence of an invalid index result.
pub struct RefreshCleanupBatch {
    pub selected: usize,
    pub invalid: usize,
    pub deleted: u64,
    pub cutoff: chrono::NaiveDateTime,
}

/// Whether a batch warrants another pass, a retry, or no immediate work.
#[derive(Debug, PartialEq, Eq)]
pub enum RefreshCleanupStatus {
    More,
    Retry,
    Idle,
}

impl RefreshCleanupBatch {
    pub fn status(&self) -> RefreshCleanupStatus {
        if self.invalid > 0 || (self.selected > 0 && self.deleted == 0) {
            RefreshCleanupStatus::Retry
        } else if self.selected >= AUTH_REFRESH_TOKEN_BATCH_LIMIT as usize {
            RefreshCleanupStatus::More
        } else {
            RefreshCleanupStatus::Idle
        }
    }
}

/// Remove one batch of expired refresh sessions. This runs off the request path.
pub async fn cleanup_refresh_session_batch(
    pool: &sqlx::MySqlPool,
    policy: &RetentionPolicy,
    round_cutoff: Option<chrono::NaiveDateTime>,
) -> Result<RefreshCleanupBatch, String> {
    let retention = chrono::Duration::try_days(i64::from(policy.refresh_token_days))
        .ok_or_else(|| "invalid refresh retention duration".to_string())?;
    let app_cutoff = chrono::Utc::now()
        .naive_utc()
        .checked_sub_signed(retention)
        .ok_or_else(|| "refresh retention cutoff out of range".to_string())?;
    let cutoff = match round_cutoff {
        Some(cutoff) => cutoff.min(app_cutoff),
        None => {
            let database_now: chrono::NaiveDateTime = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
                .fetch_one(pool)
                .await
                .map_err(|error| format!("read refresh cleanup time: {error}"))?;
            database_now
                .checked_sub_signed(retention)
                .ok_or_else(|| "refresh retention cutoff out of range".to_string())?
                .min(app_cutoff)
        }
    };

    // MatrixOne 4.2.5 can return future rows when NOW()/DATE_SUB() is used
    // directly as an index range bound. Bind a concrete DATETIME instead.
    let candidates: Vec<(String, chrono::NaiveDateTime)> = sqlx::query_as(
        "SELECT session_id, expires_at FROM auth_refresh_tokens FORCE INDEX (idx_auth_refresh_tokens_expires_at) WHERE expires_at < ? LIMIT ?",
    )
    .bind(cutoff)
    .bind(AUTH_REFRESH_TOKEN_BATCH_LIMIT)
    .fetch_all(pool)
    .await
    .map_err(|error| format!("select refresh cleanup candidates: {error}"))?;
    let selected = candidates.len();
    let ids: std::collections::BTreeSet<_> = candidates
        .into_iter()
        .filter_map(|(id, expiry)| (expiry < cutoff).then_some(id))
        .collect();
    let invalid = selected - ids.len();
    if ids.is_empty() {
        return Ok(RefreshCleanupBatch {
            selected,
            invalid,
            deleted: 0,
            cutoff,
        });
    }

    let deleted = delete_expired_refresh_candidates(pool, ids, cutoff, policy.refresh_token_days)
        .await
        .map_err(|error| format!("delete expired refresh sessions: {error}"))?;
    Ok(RefreshCleanupBatch {
        selected,
        invalid,
        deleted,
        cutoff,
    })
}

async fn delete_expired_refresh_candidates(
    pool: &sqlx::MySqlPool,
    ids: std::collections::BTreeSet<String>,
    cutoff: chrono::NaiveDateTime,
    retention_days: u32,
) -> Result<u64, sqlx::Error> {
    let mut deletion =
        QueryBuilder::<MySql>::new("DELETE FROM auth_refresh_tokens WHERE session_id IN (");
    let mut values = deletion.separated(", ");
    for id in ids {
        values.push_bind(id);
    }
    deletion
        .push(") AND expires_at < ")
        .push_bind(cutoff)
        .push(" AND expires_at < DATE_SUB(UTC_TIMESTAMP(6), INTERVAL ")
        .push_bind(retention_days)
        .push(" DAY)");
    Ok(deletion.build().execute(pool).await?.rows_affected())
}

/// Purge expired authentication and operational records with TTL/expiry semantics.
///
/// Returns per-table deletion counts for one bounded sweep. A failure can
/// follow committed batches; callers may retry. A zero count reflects only the
/// candidates returned by the database, not proof that an index omitted none.
pub async fn cleanup_expired_data(
    pool: &sqlx::Pool<MySql>,
    policy: &RetentionPolicy,
) -> Result<Vec<CleanupResult>, String> {
    const AUTH_PROOF_BATCH_LIMIT: u32 = 1000;
    const DEVICE_CHALLENGE_BATCH_LIMIT: u32 = 1000;
    const AUTH_TOKEN_BATCH_LIMIT: u32 = 1000;
    const AUTH_PROVIDER_REQUEST_REPLAY_BATCH_LIMIT: u32 = 1000;
    const AUTH_AUDIT_LOG_BATCH_LIMIT: u32 = 1000;
    let mut results = Vec::new();

    let refresh_error = match cleanup_refresh_session_batch(pool, policy, None).await {
        Ok(batch) => {
            results.push(CleanupResult {
                table: "auth_refresh_tokens",
                rows_deleted: batch.deleted,
            });
            if batch.status() == RefreshCleanupStatus::Retry {
                tracing::warn!(
                    selected = batch.selected,
                    invalid = batch.invalid,
                    deleted = batch.deleted,
                    "refresh retention made incomplete progress"
                );
                Some("refresh retention made incomplete progress; retry cleanup".to_owned())
            } else {
                None
            }
        }
        Err(error) => {
            tracing::warn!(%error, "refresh retention batch failed");
            Some(error)
        }
    };

    let deleted = sqlx::query(
        "DELETE FROM auth_reauthentication_proofs
         WHERE expires_at < NOW(6) OR consumed_at IS NOT NULL
         ORDER BY created_at ASC, proof_id ASC
         LIMIT ?",
    )
    .bind(AUTH_PROOF_BATCH_LIMIT)
    .execute(pool)
    .await
    .map(|result| result.rows_affected())
    .map_err(|error| format!("cleanup auth_reauthentication_proofs: {error}"))?;
    results.push(CleanupResult {
        table: "auth_reauthentication_proofs",
        rows_deleted: deleted,
    });

    let deleted = sqlx::query(
        "DELETE FROM session_device_challenges
         WHERE expires_at < NOW(6) OR consumed_at IS NOT NULL
         ORDER BY created_at ASC, challenge_id ASC
         LIMIT ?",
    )
    .bind(DEVICE_CHALLENGE_BATCH_LIMIT)
    .execute(pool)
    .await
    .map(|result| result.rows_affected())
    .map_err(|error| format!("cleanup session_device_challenges: {error}"))?;
    results.push(CleanupResult {
        table: "session_device_challenges",
        rows_deleted: deleted,
    });

    // 2. Inactive auth tokens, plus credentials whose account was removed or
    // deactivated. Scoped resolvers already deny these before cleanup runs.
    let orphaned_memoria = cleanup_inactive_memoria_credentials(pool).await?;
    let deleted = sqlx::query(
        "DELETE FROM auth_tokens \
         WHERE is_active = 0 \
           AND created_at < DATE_SUB(NOW(6), INTERVAL ? DAY) \
         ORDER BY created_at ASC, token_id ASC \
         LIMIT ?",
    )
    .bind(policy.auth_token_days)
    .bind(AUTH_TOKEN_BATCH_LIMIT)
    .execute(pool)
    .await
    .map(|r| r.rows_affected() + orphaned_memoria)
    .map_err(|e| format!("cleanup auth_tokens: {e}"))?;
    results.push(CleanupResult {
        table: "auth_tokens",
        rows_deleted: deleted,
    });

    // 3. Expired provider request replay guards. These are replay-prevention
    // facts, not audit facts: after the capability token expiry passes, the
    // row only consumes index space and can no longer authorize anything.
    let deleted = sqlx::query(
        "DELETE FROM auth_provider_request_replay \
         WHERE expires_at_unix < UNIX_TIMESTAMP() \
         ORDER BY expires_at_unix ASC, provider ASC, request_authorization_id ASC \
         LIMIT ?",
    )
    .bind(AUTH_PROVIDER_REQUEST_REPLAY_BATCH_LIMIT)
    .execute(pool)
    .await
    .map(|r| r.rows_affected())
    .map_err(|e| format!("cleanup auth_provider_request_replay: {e}"))?;
    results.push(CleanupResult {
        table: "auth_provider_request_replay",
        rows_deleted: deleted,
    });

    // 4. Old audit logs
    let deleted = sqlx::query(
        "DELETE FROM auth_audit_logs \
         WHERE created_at < DATE_SUB(NOW(6), INTERVAL ? DAY) \
         ORDER BY created_at ASC, log_id ASC \
         LIMIT ?",
    )
    .bind(policy.audit_log_days)
    .bind(AUTH_AUDIT_LOG_BATCH_LIMIT)
    .execute(pool)
    .await
    .map(|r| r.rows_affected())
    .map_err(|e| format!("cleanup auth_audit_logs: {e}"))?;
    results.push(CleanupResult {
        table: "auth_audit_logs",
        rows_deleted: deleted,
    });

    if let Some(error) = refresh_error {
        return Err(error);
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_table_longtext_requires_legacy_unbounded_column_evidence() {
        let wide = "CREATE TABLE `t` (\n  `body` longtext DEFAULT NULL\n)";
        let text = wide.replace("longtext", "text");
        assert!(migration_table_matches(wide, wide, &[]));
        assert!(!migration_table_matches(&text, wide, &[]));
        assert!(!migration_table_matches(&text, wide, &["other".into()]));
        assert!(migration_table_matches(&text, wide, &["body".into()]));
        assert!(!migration_table_matches(wide, &text, &["body".into()]));
    }

    #[test]
    fn migration_table_boolean_spelling_preserves_every_other_clause() {
        let old = "CREATE TABLE `t` (\n  `flag` bool NOT NULL,\n  `label` varchar(32) DEFAULT 'bool',\n  KEY `flag` (`flag`)\n)";
        let new = old.replace("`flag` bool ", "`flag` boolean ");
        assert!(migration_table_matches(old, &new, &[]));
        assert!(migration_table_matches(&new, old, &[]));
        for drift in [
            new.replace("'bool'", "'boolean'"),
            new.replace("NOT NULL", "DEFAULT NULL"),
            new.replace("boolean", "booleanx"),
            new.replace("KEY", "UNIQUE KEY"),
            new.replace("`flag`", "`other`"),
            format!("{new} extra"),
        ] {
            assert!(!migration_table_matches(&drift, old, &[]), "{drift}");
        }
    }

    #[tokio::test]
    #[ignore = "requires ASTRA_TEST_DB_IT=1 and an isolated MatrixOne catalog"]
    async fn runner_terminal_run_admission_loads_scope_under_the_session_lock() {
        assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
        let settings = MatrixOneSettings::from_env();
        ensure_core_schema(&settings, "mysql").await.unwrap();
        let pool = connect_matrixone(&settings).await.unwrap();
        let session = uuid::Uuid::new_v4().to_string();
        let owner = crate::auth::runner_terminal_owner_id("moi-runner-terminal-v1.synthetic");
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("INSERT INTO agent_sessions (session_id, user_id, title, status, event_count, created_at, updated_at, last_active_at, `metadata`) VALUES (?, ?, 'test', 'active', 0, NOW(), NOW(), NOW(), '{}')")
            .bind(&session).bind(&owner).execute(&mut *tx).await.unwrap();
        for admission in [
            admit_independent_run_creation(&mut tx, &session, &owner, "test-run")
                .await
                .unwrap(),
            admit_dependent_run_creation(&mut tx, &session, &owner)
                .await
                .unwrap(),
        ] {
            assert!(
                matches!(admission, RunSessionAdmission::Active(_, Some(scope)) if scope.belongs_to(&owner, &session))
            );
        }
        tx.rollback().await.unwrap();
    }

    #[test]
    fn refresh_cleanup_distinguishes_more_work_from_stalled_or_invalid_results() {
        let cutoff = chrono::Utc::now().naive_utc();
        for (selected, invalid, deleted, expected) in [
            (0, 0, 0, RefreshCleanupStatus::Idle),
            (12, 0, 12, RefreshCleanupStatus::Idle),
            (1000, 0, 999, RefreshCleanupStatus::More),
            (1000, 0, 0, RefreshCleanupStatus::Retry),
            (1000, 1, 999, RefreshCleanupStatus::Retry),
            (1, 1, 0, RefreshCleanupStatus::Retry),
        ] {
            assert_eq!(
                RefreshCleanupBatch {
                    selected,
                    invalid,
                    deleted,
                    cutoff
                }
                .status(),
                expected
            );
        }
    }

    #[tokio::test]
    #[ignore = "requires ASTRA_TEST_DB_IT=1 and an isolated MatrixOne catalog"]
    async fn refresh_cleanup_rechecks_retention_for_every_selected_key() {
        assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
        let settings = MatrixOneSettings::from_env();
        ensure_core_schema(&settings, "mysql").await.unwrap();
        let pool = connect_matrixone(&settings).await.unwrap();
        let now: chrono::NaiveDateTime = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
            .fetch_one(&pool)
            .await
            .unwrap();
        // Simulate a previously captured cutoff from a faster clock: only the
        // database-time retention recheck can reject the other three IDs.
        let cutoff = now + chrono::Duration::days(30);
        let ids: Vec<String> = (0..4).map(|_| uuid::Uuid::new_v4().to_string()).collect();
        for (id, expiry) in ids.iter().zip([
            now - chrono::Duration::days(8),
            now - chrono::Duration::days(1),
            now + chrono::Duration::days(1),
            now - chrono::Duration::days(8),
        ]) {
            sqlx::query("INSERT INTO auth_refresh_tokens (session_id,user_id,token_hash,expires_at) VALUES (?, ?, ?, ?)")
                .bind(id).bind(id).bind(id).bind(expiry).execute(&pool).await.unwrap();
        }
        // Model a candidate renewed after selection but before the keyed DELETE.
        sqlx::query("UPDATE auth_refresh_tokens SET expires_at = ? WHERE session_id = ?")
            .bind(now + chrono::Duration::days(1))
            .bind(&ids[3])
            .execute(&pool)
            .await
            .unwrap();
        let deleted =
            delete_expired_refresh_candidates(&pool, ids.iter().cloned().collect(), cutoff, 7)
                .await
                .unwrap();
        assert_eq!(deleted, 1);
        for (index, id) in ids.iter().enumerate() {
            let exists: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM auth_refresh_tokens WHERE session_id = ?")
                    .bind(id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(exists, i64::from(index != 0));
        }
        for id in &ids {
            sqlx::query("DELETE FROM auth_refresh_tokens WHERE session_id = ?")
                .bind(id)
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
    }

    #[test]
    fn fresh_database_visibility_retry_is_limited_to_unknown_database() {
        assert!(is_fresh_database_visibility_error_code(1049));
        assert!(!is_fresh_database_visibility_error_code(1045));
        assert!(!is_fresh_database_visibility_error_code(1062));
        assert!(!is_fresh_database_visibility_error_code(2003));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires ASTRA_TEST_DB_IT=1 and a real MySQL/MatrixOne instance"]
    async fn bootstrap_pool_release_waits_for_checked_out_connection() {
        let _ = dotenvy::dotenv();
        assert_eq!(
            std::env::var("ASTRA_TEST_DB_IT").as_deref(),
            Ok("1"),
            "set ASTRA_TEST_DB_IT=1 for the real connection test"
        );
        let mut settings = MatrixOneSettings::from_env();
        settings.database = std::env::var("ASTRA_DATABASE_BOOTSTRAP_CATALOG")
            .unwrap_or_else(|_| "mysql".to_string());
        settings.db_pool_max_connections = 1;
        settings.db_pool_min_connections = 0;
        let pool = BootstrapPool::new(
            connect_matrixone(&settings)
                .await
                .expect("connect a real one-slot bootstrap pool"),
            1,
        );
        let mut checked_out = pool
            .pool()
            .acquire()
            .await
            .expect("check out the real connection");
        let connection_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *checked_out)
            .await
            .expect("read the checked-out server connection id");
        let observer = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect(&settings.database_url_with_password())
            .await
            .expect("connect an independent server-side observer");

        let started = tokio::time::Instant::now();
        let release = tokio::spawn(pool.release());
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            !release.is_finished(),
            "teardown must retain the quota while a connection is checked out"
        );
        let live_before_return: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE conn_id = ?",
        )
        .bind(connection_id)
        .fetch_one(&observer)
        .await
        .expect("observe the checked-out server connection");
        assert_eq!(live_before_return, 1);

        drop(checked_out);
        release
            .await
            .expect("teardown task")
            .expect("release waits for return, then detaches the socket");
        let live_after_release: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE conn_id = ?",
        )
        .bind(connection_id)
        .fetch_one(&observer)
        .await
        .expect("observe server connection teardown");

        assert!(
            started.elapsed() >= std::time::Duration::from_millis(100),
            "quota must not be returned while a connection remains checked out"
        );
        assert_eq!(
            live_after_release, 0,
            "detached socket must be gone server-side"
        );
    }

    #[tokio::test]
    async fn dropping_schema_lease_cancels_heartbeat_task() {
        struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }

        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .connect_lazy("mysql://invalid:invalid@127.0.0.1:1/nonexistent")
            .expect("lazy test pool");
        let (stop_heartbeat, stop_rx) = tokio::sync::oneshot::channel();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let heartbeat = tokio::spawn(async move {
            let _notify_on_drop = NotifyOnDrop(Some(dropped_tx));
            let _ = started_tx.send(());
            let _ = stop_rx.await;
            std::future::pending::<()>().await;
        });
        started_rx.await.expect("heartbeat task started");
        let abort_handle = heartbeat.abort_handle();
        let lease = CoreSchemaDatabaseLease {
            pool,
            holder_id: "test-holder".to_string(),
            stop_heartbeat: Some(stop_heartbeat),
            heartbeat: Some(heartbeat),
        };

        drop(lease);

        tokio::time::timeout(std::time::Duration::from_secs(1), dropped_rx)
            .await
            .expect("heartbeat future must be dropped promptly")
            .expect("heartbeat drop notification");
        assert!(
            abort_handle.is_finished(),
            "dropping the lease must not leave its heartbeat task detached"
        );
    }

    #[test]
    fn edge_dispatch_storage_requires_lossless_text_with_correct_nullability() {
        for (column, nullable) in [("payload_json", true), ("result_json", true)] {
            for data_type in ["longtext", "text", "TEXT"] {
                assert!(
                    validate_edge_pending_dispatch_text_storage(
                        column, data_type, nullable, nullable
                    )
                    .is_ok()
                );
                assert!(
                    validate_edge_pending_dispatch_text_storage(
                        column, data_type, !nullable, nullable
                    )
                    .is_err()
                );
            }
            for data_type in ["json", "mediumtext"] {
                assert!(
                    validate_edge_pending_dispatch_text_storage(
                        column, data_type, nullable, nullable
                    )
                    .is_err()
                );
            }
        }
    }

    struct FakeDatabaseUserRow {
        failed_column: Option<&'static str>,
        display_name: Option<String>,
        is_active: i16,
    }

    impl FakeDatabaseUserRow {
        fn complete() -> Self {
            Self {
                failed_column: None,
                display_name: Some("Test User".to_string()),
                is_active: 1,
            }
        }

        fn fail_on(column: &'static str) -> Self {
            Self {
                failed_column: Some(column),
                ..Self::complete()
            }
        }

        fn fail_if_needed(&self, column: &'static str) -> Result<(), sqlx::Error> {
            if self.failed_column == Some(column) {
                Err(sqlx::Error::ColumnNotFound(column.to_string()))
            } else {
                Ok(())
            }
        }
    }

    impl DatabaseUserRow for FakeDatabaseUserRow {
        fn string_column(&self, column: &'static str) -> Result<String, sqlx::Error> {
            self.fail_if_needed(column)?;
            Ok(match column {
                "user_id" => "user-1",
                "username" => "test-user",
                "email" => "test@example.com",
                "password_hash" => "bcrypt-hash",
                _ => unreachable!("unexpected string column: {column}"),
            }
            .to_string())
        }

        fn optional_string_column(
            &self,
            column: &'static str,
        ) -> Result<Option<String>, sqlx::Error> {
            self.fail_if_needed(column)?;
            assert_eq!(column, "display_name");
            Ok(self.display_name.clone())
        }

        fn i16_column(&self, column: &'static str) -> Result<i16, sqlx::Error> {
            self.fail_if_needed(column)?;
            assert_eq!(column, "is_active");
            Ok(self.is_active)
        }
    }

    #[test]
    fn database_user_row_decode_preserves_database_values() {
        let user = decode_database_user_row(&FakeDatabaseUserRow::complete()).unwrap();

        assert_eq!(user.user_id, "user-1");
        assert_eq!(user.username, "test-user");
        assert_eq!(user.email, "test@example.com");
        assert_eq!(user.password_hash, "bcrypt-hash");
        assert_eq!(user.display_name.as_deref(), Some("Test User"));
        assert!(user.is_active);

        let inactive = decode_database_user_row(&FakeDatabaseUserRow {
            display_name: None,
            is_active: 0,
            ..FakeDatabaseUserRow::complete()
        })
        .unwrap();
        assert_eq!(inactive.display_name, None);
        assert!(!inactive.is_active);
    }

    #[test]
    fn database_user_row_decode_fails_loudly_on_any_missing_column() {
        for column in [
            "user_id",
            "username",
            "email",
            "password_hash",
            "display_name",
            "is_active",
        ] {
            match decode_database_user_row(&FakeDatabaseUserRow::fail_on(column)).unwrap_err() {
                sqlx::Error::ColumnNotFound(name) => assert_eq!(name, column),
                err => panic!("expected ColumnNotFound({column}), got {err:?}"),
            }
        }
    }

    /// Every `agent_id`, `edge_agent_id`, `holder_agent_id`, and
    /// `parent_agent_id` column in DDL MUST use the width encoded in
    /// [`AGENT_ID_LEN`].
    #[test]
    fn agent_id_columns_match_agreed_width() {
        // sanity: AGENT_ID_LEN must produce a reasonable VARCHAR width
        if AGENT_ID_LEN < 32 {
            panic!("AGENT_ID_LEN ({AGENT_ID_LEN}) is too small");
        }
    }

    #[test]
    fn invocation_ledger_bootstrap_requires_the_canonical_identity_key_shape() {
        assert_eq!(TOOL_INVOCATION_LEDGER_REQUIRED_COLUMNS, &["identity_key"]);
        assert_eq!(
            TOOL_INVOCATION_LEDGER_REQUIRED_VARCHAR_WIDTHS,
            &[("identity_key", 71)]
        );
    }

    #[test]
    fn trace_clustering_requires_the_exact_tenant_time_order() {
        for ddl in [AGENT_RUNS_CREATE_SQL, &agent_events_create_sql()] {
            verify_trace_clustering("trace", ddl).unwrap();
            for wrong in [
                "created_at, tenant_id",
                "tenant_id",
                "tenant_id, created_at, user_id",
            ] {
                assert!(
                    verify_trace_clustering("trace", &ddl.replace("tenant_id, created_at", wrong))
                        .is_err()
                );
            }
        }
    }

    #[test]
    fn agent_runs_canonical_columns_have_one_runtime_and_work_authority() {
        let columns = agent_runs_canonical_columns();
        for required in [
            "model_offering_id",
            "resolved_model_name",
            "start_request_fingerprint",
            "work_id",
            "work_branch_id",
            "work_graph_revision",
            "work_item_id",
            "work_item_revision",
            "work_item_attempt_id",
        ] {
            assert!(
                columns.contains(required),
                "missing canonical column {required}"
            );
        }
        for retired in [
            "retry_count",
            "selected_model_json",
            "selected_model_name",
            "selected_model_gateway",
            "provider_request_fingerprint",
        ] {
            assert!(
                !columns.contains(retired),
                "retired column {retired} must not enter the canonical contract"
            );
        }
    }

    fn canonical_provider_attempt_columns() -> BTreeMap<String, ObservedColumnShape> {
        [
            (
                "admission_token",
                ObservedColumnShape {
                    data_type: "char".to_string(),
                    character_maximum_length: Some(32),
                    nullable: false,
                },
            ),
            (
                "provider_protocol",
                ObservedColumnShape {
                    data_type: "varchar".to_string(),
                    character_maximum_length: Some(32),
                    nullable: false,
                },
            ),
            (
                "provider_wire_hash",
                ObservedColumnShape {
                    data_type: "char".to_string(),
                    character_maximum_length: Some(64),
                    nullable: false,
                },
            ),
            (
                "provider_wire_bytes",
                ObservedColumnShape {
                    data_type: "bigint".to_string(),
                    character_maximum_length: None,
                    nullable: false,
                },
            ),
            (
                "context_expired_at",
                ObservedColumnShape {
                    data_type: "datetime".to_string(),
                    character_maximum_length: None,
                    nullable: true,
                },
            ),
            (
                "usage_status",
                ObservedColumnShape {
                    data_type: "varchar".to_string(),
                    character_maximum_length: Some(32),
                    nullable: false,
                },
            ),
        ]
        .into_iter()
        .map(|(name, shape)| (name.to_string(), shape))
        .collect()
    }

    fn canonical_provider_attempt_indexes() -> BTreeMap<String, ObservedIndexShape> {
        [
            (
                "PRIMARY",
                ObservedIndexShape {
                    columns: vec!["user_id".to_string(), "attempt_id".to_string()],
                    non_unique: false,
                },
            ),
            (
                "uq_inference_provider_attempt",
                ObservedIndexShape {
                    columns: vec![
                        "user_id".to_string(),
                        "invocation_id".to_string(),
                        "attempt_index".to_string(),
                    ],
                    non_unique: false,
                },
            ),
        ]
        .into_iter()
        .map(|(name, shape)| (name.to_string(), shape))
        .collect()
    }

    #[test]
    fn provider_attempt_schema_contract_accepts_the_exact_wire_shape() {
        assert!(
            inference_provider_attempt_schema_mismatches(
                &canonical_provider_attempt_columns(),
                &canonical_provider_attempt_indexes(),
            )
            .is_empty()
        );
    }

    #[test]
    fn invocation_schema_contract_requires_an_exact_admission_fence() {
        let exact = [
            (
                "admission_token".to_string(),
                ObservedColumnShape {
                    data_type: "char".to_string(),
                    character_maximum_length: Some(32),
                    nullable: false,
                },
            ),
            (
                "owner_token".to_string(),
                ObservedColumnShape {
                    data_type: "char".to_string(),
                    character_maximum_length: Some(32),
                    nullable: false,
                },
            ),
            (
                "owner_generation".to_string(),
                ObservedColumnShape {
                    data_type: "bigint".to_string(),
                    character_maximum_length: None,
                    nullable: false,
                },
            ),
            (
                "owner_lease_expires_at".to_string(),
                ObservedColumnShape {
                    data_type: "datetime".to_string(),
                    character_maximum_length: None,
                    nullable: false,
                },
            ),
            (
                "usage_status".to_string(),
                ObservedColumnShape {
                    data_type: "varchar".to_string(),
                    character_maximum_length: Some(32),
                    nullable: false,
                },
            ),
            (
                "provider_delivery_state".to_string(),
                ObservedColumnShape {
                    data_type: "varchar".to_string(),
                    character_maximum_length: Some(32),
                    nullable: false,
                },
            ),
        ]
        .into_iter()
        .collect();
        assert!(inference_invocation_schema_mismatches(&exact).is_empty());

        let mut nullable = exact.clone();
        nullable.get_mut("admission_token").unwrap().nullable = true;
        assert!(!inference_invocation_schema_mismatches(&nullable).is_empty());

        let mut wrong_width = exact;
        wrong_width
            .get_mut("admission_token")
            .unwrap()
            .character_maximum_length = Some(36);
        assert!(!inference_invocation_schema_mismatches(&wrong_width).is_empty());
    }

    #[test]
    fn provider_attempt_schema_contract_rejects_independent_column_and_key_drift() {
        let exact_columns = canonical_provider_attempt_columns();
        let exact_indexes = canonical_provider_attempt_indexes();
        let mut cases = Vec::new();

        let mut columns = exact_columns.clone();
        columns.remove("admission_token");
        cases.push((
            "missing NOT NULL column admission_token",
            columns,
            exact_indexes.clone(),
        ));

        let mut columns = exact_columns.clone();
        columns.remove("provider_protocol");
        cases.push((
            "missing NOT NULL column provider_protocol",
            columns,
            exact_indexes.clone(),
        ));

        let mut columns = exact_columns.clone();
        columns.get_mut("provider_protocol").unwrap().nullable = true;
        cases.push((
            "nullable column provider_protocol",
            columns,
            exact_indexes.clone(),
        ));

        let mut columns = exact_columns.clone();
        columns.get_mut("provider_wire_hash").unwrap().data_type = "varchar".to_string();
        cases.push((
            "provider_wire_hash has type varchar",
            columns,
            exact_indexes.clone(),
        ));

        let mut columns = exact_columns.clone();
        columns
            .get_mut("provider_wire_hash")
            .unwrap()
            .character_maximum_length = Some(32);
        cases.push((
            "provider_wire_hash has width Some(32)",
            columns,
            exact_indexes.clone(),
        ));

        let mut columns = exact_columns.clone();
        columns.get_mut("provider_wire_bytes").unwrap().data_type = "int".to_string();
        cases.push((
            "provider_wire_bytes has type int",
            columns,
            exact_indexes.clone(),
        ));

        let mut indexes = exact_indexes.clone();
        indexes.remove("PRIMARY");
        cases.push((
            "missing unique constraint PRIMARY",
            exact_columns.clone(),
            indexes,
        ));

        let mut indexes = exact_indexes.clone();
        indexes
            .get_mut("uq_inference_provider_attempt")
            .unwrap()
            .non_unique = true;
        cases.push((
            "constraint uq_inference_provider_attempt is not unique",
            exact_columns.clone(),
            indexes,
        ));

        let mut indexes = exact_indexes;
        indexes
            .get_mut("uq_inference_provider_attempt")
            .unwrap()
            .columns
            .swap(1, 2);
        cases.push((
            "constraint uq_inference_provider_attempt has columns",
            exact_columns,
            indexes,
        ));

        for (expected, columns, indexes) in cases {
            let reasons = inference_provider_attempt_schema_mismatches(&columns, &indexes);
            assert!(
                reasons.iter().any(|reason| reason.contains(expected)),
                "expected `{expected}` in {reasons:?}"
            );
        }
    }

    #[test]
    fn core_schema_authority_uses_typed_declarations() {
        let mut schema = core_schema_declarations().unwrap();
        assert_eq!(schema.tables["agent_sessions"].owner, "storage");
        assert_eq!(schema.tables["agent_sessions"].ddl_sha256.len(), 64);
        let err = schema
            .declare(
                "another_module",
                "agent_sessions",
                "CREATE TABLE agent_sessions (id INT)",
            )
            .unwrap_err();
        assert!(err.to_string().contains("agent_sessions"));
    }

    #[test]
    fn rows_affected_to_i64_fails_loudly_on_overflow() {
        assert_eq!(
            rows_affected_to_i64(i64::MAX as u64, "event_count_delta").unwrap(),
            i64::MAX
        );
        let err = rows_affected_to_i64(i64::MAX as u64 + 1, "event_count_delta")
            .expect_err("overflow must fail");
        let err = err.to_string();
        assert!(
            err.contains("event_count_delta") && err.contains("exceeds i64::MAX"),
            "error should identify conversion context and overflow: {err}"
        );
    }

    #[test]
    fn parse_quiesce_migrations_opt_in_enforces_exact_allow_or_unset() {
        assert!(
            !parse_quiesce_migrations_opt_in(Err(std::env::VarError::NotPresent))
                .expect("unset should disable quiesce")
        );
        assert!(
            parse_quiesce_migrations_opt_in(Ok("allow".into()))
                .expect("exact `allow` should enable quiesce")
        );
        for bad in ["", "false", "0", "true", "1", "ALLOW", " allow "] {
            let err = parse_quiesce_migrations_opt_in(Ok(bad.into()))
                .expect_err("unexpected value must fail closed")
                .to_string();
            assert!(err.contains(QUIESCE_MIGRATIONS_ENV), "{err}");
        }
        let non_unicode = parse_quiesce_migrations_opt_in(Err(std::env::VarError::NotUnicode(
            std::ffi::OsString::from("bad"),
        )))
        .expect_err("non-unicode must fail closed")
        .to_string();
        assert!(
            non_unicode.contains(QUIESCE_MIGRATIONS_ENV),
            "{non_unicode}"
        );
    }

    #[test]
    fn matches_matrixone_column_type_handles_catalog_formats_and_mismatches() {
        use crate::schema_migration::parse_add_column_sql_type;

        // Exact MatrixOne 4.2.9 information_schema.COLUMNS formats.
        let matching = [
            (
                "VARCHAR(16)",
                "VARCHAR",
                "VARCHAR(16)",
                Some(16),
                None,
                None,
                None,
            ),
            ("CHAR(8)", "CHAR", "CHAR(8)", Some(8), None, None, None),
            ("TEXT", "TEXT", "TEXT(0)", Some(0), None, None, None),
            ("LONGTEXT", "TEXT", "TEXT(0)", Some(0), None, None, None),
            ("LONGTEXT", "TEXT", "LONGTEXT", Some(0), None, None, None),
            ("JSON", "JSON", "JSON(0)", None, None, None, None),
            ("BLOB", "BLOB", "BLOB(0)", Some(0), None, None, None),
            ("BOOLEAN", "BOOL", "BOOL(0)", None, None, None, None),
            (
                "SMALLINT",
                "SMALLINT",
                "SMALLINT(16)",
                None,
                None,
                None,
                None,
            ),
            ("INT", "INT", "INT(32)", None, None, None, None),
            ("BIGINT", "BIGINT", "BIGINT(64)", None, None, None, None),
            (
                "BIGINT UNSIGNED",
                "BIGINT UNSIGNED",
                "BIGINT UNSIGNED(64)",
                None,
                None,
                None,
                None,
            ),
            (
                "DECIMAL(10, 2)",
                "DECIMAL",
                "DECIMAL(10,2)",
                None,
                Some(10),
                Some(2),
                None,
            ),
            (
                "DATETIME",
                "DATETIME",
                "DATETIME(0)",
                None,
                None,
                None,
                Some(0),
            ),
            (
                "DATETIME(6)",
                "DATETIME",
                "DATETIME(6)",
                None,
                None,
                None,
                Some(6),
            ),
            (
                "TIMESTAMP(6)",
                "TIMESTAMP",
                "TIMESTAMP(6)",
                None,
                None,
                None,
                None,
            ),
            ("DATE", "DATE", "DATE(0)", None, None, None, None),
        ];
        for (sql_type, dt, ct, cml, np, ns, dtp) in matching {
            let expected = parse_add_column_sql_type(sql_type).unwrap();
            assert!(
                matches_matrixone_column_type(expected, dt, ct, cml, np, ns, dtp),
                "expected {sql_type} to match ({dt}, {ct}, {cml:?}, {np:?}, {ns:?}, {dtp:?})"
            );
        }

        // Mismatches must be rejected.
        let mismatched = [
            (
                "VARCHAR(16)",
                "VARCHAR",
                "VARCHAR(12)",
                Some(12),
                None,
                None,
                None,
            ),
            ("BIGINT", "INT", "INT(32)", None, None, None, None),
            (
                "BIGINT",
                "BIGINT UNSIGNED",
                "BIGINT UNSIGNED(64)",
                None,
                None,
                None,
                None,
            ),
            (
                "DATETIME(6)",
                "DATETIME",
                "DATETIME(0)",
                None,
                None,
                None,
                Some(0),
            ),
            (
                "DECIMAL(10, 2)",
                "DECIMAL",
                "DECIMAL(10,4)",
                None,
                Some(10),
                Some(4),
                None,
            ),
            ("JSON", "TEXT", "TEXT(0)", Some(0), None, None, None),
        ];
        for (sql_type, dt, ct, cml, np, ns, dtp) in mismatched {
            let expected = parse_add_column_sql_type(sql_type).unwrap();
            assert!(
                !matches_matrixone_column_type(expected, dt, ct, cml, np, ns, dtp),
                "expected {sql_type} NOT to match ({dt}, {ct})"
            );
        }
    }
}
