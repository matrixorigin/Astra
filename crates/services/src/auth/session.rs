use crate::CancellationSafePoolConnection;
use crate::pagination::MAX_API_LIST_LIMIT;
use crate::runs::SessionAdmissionFacts;
use crate::session_lifecycle::{SessionTableDeleteOutcome, hard_delete_session};
use crate::storage::{
    AgentSessionWriteFenceState, acquire_agent_session_write_fence, log_session_audit,
    session_record_from_row,
};
use astra_core::{
    ErrorResponse, MatrixOneSettings, SharedPool, error_response, error_response_coded,
    internal_error,
};
use async_trait::async_trait;
use axum::{Json, http::StatusCode};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, MySql, QueryBuilder, Row, query};
use std::sync::Arc;
use uuid::Uuid;

pub const PROVIDER_SCOPE_PROOF_KEY: &str = "__astra_provider_scope_proof_v1";
pub const PROVIDER_SCOPE_OWNER_KEY: &str = "__astra_provider_scope_owner_v1";
pub const PROVIDER_MEMORY_SCOPE_PROOF_KEY: &str = "__astra_provider_memory_scope_proof_v1";
pub const PROVIDER_SCOPE_METADATA_KEYS: [&str; 3] = [
    PROVIDER_SCOPE_PROOF_KEY,
    PROVIDER_SCOPE_OWNER_KEY,
    PROVIDER_MEMORY_SCOPE_PROOF_KEY,
];

/// MOI 的工作区 ID 是 36 位小写十六进制分组串，生成时不限定 UUID 版本。
/// 只接受已验签 owner 中的规范值，服务级 scope 和其他 provider 不参与分享。
pub(crate) fn trace_workspace_id<'a>(
    user_id: &str,
    owner: &'a crate::runs::ProviderRunOwner,
) -> Option<&'a str> {
    let scope = owner.provider_scope_id.as_str();
    // 仅请求签名认证产生该命名空间。Runner 终端和旧用户令牌也有 provider 上下文。
    (user_id.starts_with("provider_authorized:moi:")
        && owner.provider_id == "moi"
        && scope.len() == 36
        && uuid::Uuid::try_parse(scope).is_ok_and(|id| id.to_string() == scope))
    .then_some(scope)
}

fn has_provider_scope_metadata(metadata: &serde_json::Map<String, serde_json::Value>) -> bool {
    PROVIDER_SCOPE_METADATA_KEYS
        .iter()
        .any(|key| metadata.contains_key(*key))
}
const MAX_SESSION_ACTIVITY_ROWS: u32 = 200;
const SESSION_LIST_CURSOR_FILTER_SQL: &str = " AND (activity_at < ";
const SESSION_LIST_CURSOR_TIE_SQL: &str = " OR (activity_at = ";
const SESSION_LIST_ORDER_SQL: &str = " ORDER BY activity_at DESC, session_id DESC LIMIT ";

/// Session recency includes metadata and established Context head activity,
/// including Controller writes. It does not read immutable conversation history.
/// Keep one row per owner/session and preserve metadata-only sessions.
pub(crate) fn push_session_activity_source(query: &mut QueryBuilder<MySql>, user_id: &str) {
    query.push(
        "(SELECT s.*, COALESCE(h.completed_turn, 0) AS context_completed_turn,
                    GREATEST(COALESCE(s.updated_at, s.created_at),
                              COALESCE(h.updated_at, s.created_at)) AS activity_at
          FROM agent_sessions s
          LEFT JOIN session_context_heads h
            ON h.isolation_domain = 'server' AND h.owner_user_id = s.user_id
           AND h.session_id = s.session_id AND h.branch_id = ",
    );
    query.push_bind(astra_turn_types::DEFAULT_CONVERSATION_BRANCH_ID);
    query.push(
        " AND h.head_json IS NOT NULL AND h.completed_turn > 0
          WHERE s.user_id = ",
    );
    query.push_bind(user_id).push(") AS s");
}
const SESSION_ACTIVITY_SELECT_SQL: &str = "SELECT log_id, action, \
        IFNULL(CAST(details AS CHAR), 'null') AS details_json, \
        DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%f') AS created_at \
     FROM auth_audit_logs \
     WHERE user_id = ? AND resource_type = 'session' AND resource_id = ? \
     ORDER BY created_at DESC, log_id DESC LIMIT ?";
const SESSION_ACTIVITY_SELECT_AFTER_SQL: &str = "SELECT log_id, action, \
        IFNULL(CAST(details AS CHAR), 'null') AS details_json, \
        DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%f') AS created_at \
     FROM auth_audit_logs \
     WHERE user_id = ? AND resource_type = 'session' AND resource_id = ? \
       AND (created_at < ? OR (created_at = ? AND log_id < ?)) \
     ORDER BY created_at DESC, log_id DESC LIMIT ?";

/// Non-secret proof that a local Astra session was active when a run started.
/// It is an absolute ceiling, not a token, refresh credential, or new session
/// authority. Reauthorization requires the original session to remain active
/// and this frozen ceiling to remain unexpired, even after session refresh.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionContinuationGrant {
    pub user_id: String,
    pub session_id: String,
    pub expires_at_unix: i64,
}

impl ExecutionContinuationGrant {
    pub(super) fn from_active_session(
        user_id: String,
        session_id: String,
        expires_at_unix: i64,
    ) -> Self {
        Self {
            user_id,
            session_id,
            expires_at_unix,
        }
    }

    pub(super) fn belongs_to(&self, user_id: &str, session_id: &str) -> bool {
        !self.user_id.is_empty()
            && !self.session_id.is_empty()
            && self.user_id == user_id
            && self.session_id == session_id
            && self.expires_at_unix > 0
    }
}

impl super::AuthPrincipal {
    pub fn internal(user: super::AuthUserRecord) -> Self {
        Self {
            user,
            session_id: None,
            execution_continuation: None,
            origin: super::AuthPrincipalOrigin::Internal,
        }
    }

    pub(super) fn from_local_jwt(
        user: super::AuthUserRecord,
        session_id: String,
        execution_continuation: ExecutionContinuationGrant,
    ) -> Self {
        Self {
            user,
            session_id: Some(session_id),
            execution_continuation: Some(execution_continuation),
            origin: super::AuthPrincipalOrigin::Internal,
        }
    }

    pub(super) fn from_verified_provider_session(
        user: super::AuthUserRecord,
        session_id: String,
        provider_id: String,
        external_subject: String,
        execution_continuation: Option<ExecutionContinuationGrant>,
    ) -> Self {
        Self {
            user,
            session_id: Some(session_id),
            execution_continuation,
            origin: super::AuthPrincipalOrigin::VerifiedProvider {
                provider_id,
                external_subject,
            },
        }
    }

    pub(super) fn from_provider_request(
        user: super::AuthUserRecord,
        context: super::AuthProviderAuthorizedRequestContext,
    ) -> Self {
        Self {
            user,
            session_id: None,
            execution_continuation: None,
            origin: super::AuthPrincipalOrigin::ProviderAuthorizedRequest(context),
        }
    }
}

#[async_trait]
pub trait SessionService: Send + Sync {
    async fn create_session(
        &self,
        user_id: String,
        request: SessionCreateRequestData,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)>;

    /// Create a Session and return any facts observed in the same insert
    /// transaction. The default preserves the older create/read contract for
    /// custom implementations.
    async fn create_session_with_admission_facts(
        &self,
        user_id: String,
        request: SessionCreateRequestData,
    ) -> Result<(SessionRecord, Option<SessionAdmissionFacts>), (StatusCode, Json<ErrorResponse>)>
    {
        self.create_session(user_id, request)
            .await
            .map(|session| (session, None))
    }

    async fn create_provider_session(
        &self,
        _identity: ProviderSessionCreationIdentity,
        _request: SessionCreateRequestData,
        _quota: crate::resource_governor::LimitCheck,
    ) -> Result<SessionCreationResult, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response_coded(
            StatusCode::NOT_IMPLEMENTED,
            "Provider session creation is not configured",
            "provider_session_creation_unconfigured",
        ))
    }

    /// Create a Session with the configured creation quota. Database-backed
    /// implementations reserve daily usage in the Session insert transaction.
    async fn create_session_with_resource_quota(
        &self,
        user_id: String,
        request: SessionCreateRequestData,
        governor: &dyn crate::resource_governor::ResourceGovernor,
    ) -> Result<(SessionRecord, Option<SessionAdmissionFacts>), (StatusCode, Json<ErrorResponse>)>
    {
        crate::resource_governor::enforce_session_create_quota(
            &governor.check_session_create(&user_id).await,
        )?;
        let session = self
            .create_session_with_admission_facts(user_id.clone(), request)
            .await?;
        governor.record_session_created(&user_id).await;
        Ok(session)
    }

    async fn list_sessions(
        &self,
        filter: SessionListFilter,
    ) -> Result<SessionListRecord, (StatusCode, Json<ErrorResponse>)>;

    async fn get_session(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)>;

    /// Apply the Session's access policy and resolve its canonical ID.
    async fn resolve_owned_session_id(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
        self.get_session(session_id, user_id)
            .await
            .map(|session| session.session_id)
    }

    /// Resolve an owned Session and return request-local facts that were
    /// already present in that same authenticated read. Implementations that
    /// cannot provide extra facts retain the safe fallback: the lifecycle
    /// performs its own authoritative lookup when needed.
    async fn get_session_with_admission_facts(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<(SessionRecord, Option<SessionAdmissionFacts>), (StatusCode, Json<ErrorResponse>)>
    {
        self.get_session(session_id, user_id)
            .await
            .map(|session| (session, None))
    }

    /// Resolve a session for an already authenticated provider request.
    /// Implementations may classify confirmed absence as `session_not_found`;
    /// an owner-hidden 404 must never carry that recovery code.
    async fn get_session_for_provider_request(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        self.get_session(session_id, user_id).await
    }

    async fn get_session_for_provider_request_with_admission_facts(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<(SessionRecord, Option<SessionAdmissionFacts>), (StatusCode, Json<ErrorResponse>)>
    {
        self.get_session_for_provider_request(session_id, user_id)
            .await
            .map(|session| (session, None))
    }

    async fn update_session(
        &self,
        session_id: String,
        user_id: String,
        request: SessionUpdateRequestData,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)>;

    /// Update a Session using the workspace from the verified request.
    async fn update_session_with_provider_scope(
        &self,
        session_id: String,
        user_id: String,
        request: SessionUpdateRequestData,
        provider_owner: Option<&crate::runs::ProviderRunOwner>,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        if provider_owner.is_some() {
            return Err(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "provider session authority is unavailable",
            ));
        }
        self.update_session(session_id, user_id, request).await
    }

    /// Ensure a continuation can use an active session. Implementations may
    /// avoid rewriting an already active session while preserving its fence.
    async fn ensure_session_active(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        self.update_session(
            session_id,
            user_id,
            SessionUpdateRequestData {
                title: None,
                metadata: None,
                metadata_patch: None,
                status: Some("active".into()),
            },
        )
        .await
        .map(|_| ())
    }

    async fn delete_session(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)>;

    /// Confirm an earlier delete for this owner before retrying local cleanup.
    async fn session_delete_committed(
        &self,
        _session_id: &str,
        _user_id: &str,
    ) -> Result<bool, (StatusCode, Json<ErrorResponse>)> {
        Ok(false)
    }

    async fn get_session_activity(
        &self,
        session_id: String,
        user_id: String,
        limit: u32,
        cursor: Option<SessionActivityCursor>,
    ) -> Result<SessionActivityRecord, (StatusCode, Json<ErrorResponse>)>;
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SessionCreateRequestData {
    pub agent_id: Option<String>,
    pub title: Option<String>,
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
}

fn web_chat_session_id(
    user_id: &str,
    metadata: &serde_json::Map<String, serde_json::Value>,
) -> Option<String> {
    if metadata.get("source")?.as_str()? != "web_v1" {
        return None;
    }
    let chat_id = metadata.get("web_chat_id")?.as_str()?;
    let alias = chat_id.strip_prefix("web-")?;
    if alias.len() != 36 || Uuid::parse_str(alias).is_err() {
        return None;
    }

    let mut digest = Sha256::new();
    digest.update(b"astra.web-chat-session.v1\0");
    for value in [user_id, chat_id] {
        digest.update((value.len() as u64).to_be_bytes());
        digest.update(value.as_bytes());
    }
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest.finalize()[..16]);
    Some(
        uuid::Builder::from_custom_bytes(bytes)
            .into_uuid()
            .to_string(),
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderSessionCreationIdentity {
    user_id: String,
    session_id: String,
    scope: crate::runs::ProviderRunOwner,
}

impl ProviderSessionCreationIdentity {
    pub fn from_principal(
        principal: &super::AuthPrincipal,
        client_session_ref: &str,
    ) -> Result<Self, (StatusCode, Json<ErrorResponse>)> {
        let super::AuthPrincipalOrigin::ProviderAuthorizedRequest(context) = &principal.origin
        else {
            return Err(error_response_coded(
                StatusCode::FORBIDDEN,
                "client_session_ref requires provider request authorization",
                "provider_session_creation_forbidden",
            ));
        };
        if context.edge_agent_id.is_some() {
            return Err(error_response_coded(
                StatusCode::FORBIDDEN,
                "Edge registration cannot create provider sessions",
                "provider_session_creation_forbidden",
            ));
        }
        if client_session_ref.is_empty()
            || client_session_ref.len() > 255
            || client_session_ref.trim() != client_session_ref
            || client_session_ref.chars().any(char::is_control)
        {
            return Err(error_response_coded(
                StatusCode::BAD_REQUEST,
                "client_session_ref must be an exact nonempty string of at most 255 bytes",
                "client_session_ref_invalid",
            ));
        }
        let mut hash = Sha256::new();
        hash.update(b"astra.provider-session-creation.v1\0");
        for value in [
            &context.provider_id,
            &context.external_subject,
            &context.provider_scope_id,
            &principal.user.user_id,
            client_session_ref,
        ] {
            hash.update((value.len() as u64).to_be_bytes());
            hash.update(value.as_bytes());
        }
        Ok(Self {
            user_id: principal.user.user_id.clone(),
            session_id: format!("{:x}", hash.finalize()),
            scope: crate::runs::ProviderRunOwner {
                provider_id: context.provider_id.clone(),
                provider_scope_id: context.provider_scope_id.clone(),
            },
        })
    }
}

#[derive(Debug)]
pub struct SessionCreationResult {
    pub session: SessionRecord,
    pub created: bool,
    pub admission_facts: SessionAdmissionFacts,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SessionUpdateRequestData {
    pub title: Option<String>,
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
    pub metadata_patch: Option<serde_json::Map<String, serde_json::Value>>,
    pub status: Option<String>,
}

fn apply_metadata_patch(
    metadata: &mut serde_json::Map<String, serde_json::Value>,
    patch: serde_json::Map<String, serde_json::Value>,
) {
    for (key, value) in patch {
        if value.is_null() {
            metadata.remove(&key);
        } else {
            metadata.insert(key, value);
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionListFilter {
    pub user_id: String,
    pub agent_id: Option<String>,
    pub status: Option<String>,
    pub exclude_status: Option<String>,
    pub source: Option<String>,
    pub web_chat_id: Option<String>,
    pub limit: u32,
    pub cursor: Option<SessionListCursor>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SessionRecord {
    pub session_id: String,
    pub user_id: String,
    pub agent_id: Option<String>,
    pub title: Option<String>,
    pub metadata: serde_json::Map<String, serde_json::Value>,
    pub status: String,
    pub event_count: i64,
    pub created_at: String,
    pub updated_at: Option<String>,
    pub ended_at: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SessionListRecord {
    pub sessions: Vec<SessionRecord>,
    pub total: Option<i64>,
    pub limit: u32,
    pub next_cursor: Option<SessionListCursor>,
}

/// Cursor for session list pagination.
///
/// The `updated_at` field carries the value of `COALESCE(updated_at, created_at)` from the
/// database — it is the *ordering key*, not strictly the `updated_at` column.  When a session
/// has never been updated the cursor will contain its `created_at` timestamp.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionListCursor {
    pub updated_at: String,
    pub session_id: String,
}

fn validate_session_list_limit(limit: u32) -> u32 {
    limit.clamp(1, MAX_API_LIST_LIMIT)
}

fn session_list_query_limit(limit: u32) -> i64 {
    i64::from(limit) + 1
}

fn session_list_cursor_db_updated_at(
    cursor: &SessionListCursor,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let updated_at = cursor.updated_at.trim();
    if updated_at.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid session list cursor: updated_at is required",
        ));
    }
    let db_updated_at = updated_at.replace('T', " ");
    if db_updated_at.len() != "YYYY-MM-DD HH:MM:SS.ffffff".len()
        || db_updated_at.as_bytes().get(10) != Some(&b' ')
        || db_updated_at.as_bytes().get(19) != Some(&b'.')
        || chrono::NaiveDateTime::parse_from_str(&db_updated_at, "%Y-%m-%d %H:%M:%S%.6f").is_err()
    {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!("invalid session list cursor timestamp: {updated_at}"),
        ));
    }
    Ok(db_updated_at)
}

fn session_list_cursor_session_id(
    cursor: &SessionListCursor,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let session_id = cursor.session_id.trim();
    if session_id.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid session list cursor: session_id is required",
        ));
    }
    Ok(session_id.to_string())
}

fn session_list_cursor_from_row(
    row: &sqlx::mysql::MySqlRow,
) -> Result<SessionListCursor, (StatusCode, Json<ErrorResponse>)> {
    let updated_at: String = row.try_get("cursor_updated_at").map_err(internal_error)?;
    let session_id: String = row.try_get("session_id").map_err(internal_error)?;
    if updated_at.trim().is_empty() {
        return Err(internal_error(format!(
            "invalid agent_sessions cursor: session_id={session_id}, column=cursor_updated_at, value is empty"
        )));
    }
    if session_id.trim().is_empty() {
        return Err(internal_error(
            "invalid agent_sessions cursor: column=session_id, value is empty",
        ));
    }
    Ok(SessionListCursor {
        updated_at,
        session_id,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionActivityEntryRecord {
    pub log_id: String,
    pub action: String,
    pub details: serde_json::Value,
    pub created_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionActivityRecord {
    pub session_id: String,
    pub activities: Vec<SessionActivityEntryRecord>,
    pub total: i64,
    pub limit: u32,
    pub next_cursor: Option<SessionActivityCursor>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionActivityCursor {
    pub created_at: String,
    pub log_id: String,
}

fn validate_session_activity_limit(limit: u32) -> u32 {
    limit.clamp(1, MAX_SESSION_ACTIVITY_ROWS)
}

fn session_activity_query_limit(limit: u32) -> i64 {
    i64::from(limit) + 1
}

fn session_activity_cursor_db_created_at(
    cursor: &SessionActivityCursor,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let created_at = cursor.created_at.trim();
    if created_at.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid session activity cursor: created_at is required",
        ));
    }
    let db_created_at = created_at.replace('T', " ");
    if db_created_at.len() != "YYYY-MM-DD HH:MM:SS.ffffff".len()
        || db_created_at.as_bytes().get(10) != Some(&b' ')
        || db_created_at.as_bytes().get(19) != Some(&b'.')
        || chrono::NaiveDateTime::parse_from_str(&db_created_at, "%Y-%m-%d %H:%M:%S%.6f").is_err()
    {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!("invalid session activity cursor timestamp: {created_at}"),
        ));
    }
    Ok(db_created_at)
}

fn session_activity_cursor_log_id(
    cursor: &SessionActivityCursor,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let log_id = cursor.log_id.trim();
    if log_id.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid session activity cursor: log_id is required",
        ));
    }
    Ok(log_id.to_string())
}

fn session_activity_cursor_from_entry(
    entry: &SessionActivityEntryRecord,
) -> Result<SessionActivityCursor, (StatusCode, Json<ErrorResponse>)> {
    if entry.created_at.trim().is_empty() {
        return Err(internal_error(format!(
            "invalid auth_audit_logs cursor: log_id={}, column=created_at, value is empty",
            entry.log_id
        )));
    }
    if entry.log_id.trim().is_empty() {
        return Err(internal_error(
            "invalid auth_audit_logs cursor: column=log_id, value is empty",
        ));
    }
    Ok(SessionActivityCursor {
        created_at: entry.created_at.clone(),
        log_id: entry.log_id.clone(),
    })
}

fn parse_session_activity_details(
    log_id: &str,
    details_json: Option<String>,
) -> Result<serde_json::Value, (StatusCode, Json<ErrorResponse>)> {
    let Some(details_json) = details_json else {
        return Ok(serde_json::Value::Null);
    };
    serde_json::from_str(&details_json).map_err(|source| {
        internal_error(format!(
            "invalid auth session activity details JSON: log_id={log_id}: {source}"
        ))
    })
}

fn session_activity_entry_from_row(
    row: sqlx::mysql::MySqlRow,
) -> Result<SessionActivityEntryRecord, (StatusCode, Json<ErrorResponse>)> {
    let log_id: String = row.try_get("log_id").map_err(internal_error)?;
    let action: String = row.try_get("action").map_err(internal_error)?;
    let details = parse_session_activity_details(
        &log_id,
        row.try_get::<Option<String>, _>("details_json")
            .map_err(internal_error)?,
    )?;
    let created_at: String = row.try_get("created_at").map_err(internal_error)?;
    Ok(SessionActivityEntryRecord {
        log_id,
        action,
        details,
        created_at,
    })
}

#[derive(Clone)]
pub struct DatabaseSessionService {
    matrixone: MatrixOneSettings,
    pool: Option<SharedPool>,
    run_tree_notices: Option<crate::runs::RunTreeNotices>,
    scope_encryptor: Option<Arc<super::FernetTokenEncryptor>>,
}

impl std::fmt::Debug for DatabaseSessionService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseSessionService")
            .field("matrixone", &self.matrixone)
            .field("pool", &self.pool)
            .field(
                "scope_encryptor_configured",
                &self.scope_encryptor.is_some(),
            )
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq)]
struct SessionDeletionOutcome {
    session: SessionRecord,
    database_rows_deleted: u64,
    workspace_cleanup_debts_enqueued: u64,
    database_tables_deleted: Vec<SessionTableDeleteOutcome>,
    local_bytes_freed: u64,
    workspaces_removed: u64,
    database_delete_ms: u64,
    local_artifact_delete_ms: u64,
    workspace_delete_ms: u64,
    total_delete_ms: u64,
    cleanup_errors: Vec<String>,
}

impl DatabaseSessionService {
    async fn create_session_record(
        &self,
        user_id: String,
        session_id: String,
        request: SessionCreateRequestData,
        provider_creation: Option<(String, crate::resource_governor::LimitCheck)>,
        reserve_quota: bool,
        provider_scope: Option<&crate::runs::ProviderRunOwner>,
    ) -> Result<SessionCreationResult, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let title = request
            .title
            .unwrap_or_else(|| format!("Session {}", Utc::now().format("%Y-%m-%d %H:%M")));
        let mut metadata = request.metadata.unwrap_or_default();
        if has_provider_scope_metadata(&metadata) {
            return Err(error_response_coded(
                StatusCode::BAD_REQUEST,
                "reserved session metadata key",
                "session_metadata_invalid",
            ));
        }
        let web_session_id = if provider_creation.is_none() {
            web_chat_session_id(&user_id, &metadata)
        } else {
            None
        };
        let has_web_identity = web_session_id.is_some();
        let session_id = web_session_id.unwrap_or(session_id);
        let workspace_id = provider_scope.and_then(|owner| trace_workspace_id(&user_id, owner));
        if let Some(scope) = provider_scope {
            let encryptor = self.scope_encryptor.as_ref().ok_or_else(|| {
                error_response_coded(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "provider session scope is not configured",
                    "provider_session_scope_unavailable",
                )
            })?;
            metadata.insert(
                PROVIDER_SCOPE_PROOF_KEY.to_string(),
                serde_json::Value::String(encryptor.sign_provider_session_scope(
                    &user_id,
                    &session_id,
                    &scope.provider_id,
                    &scope.provider_scope_id,
                )),
            );
            metadata.insert(
                PROVIDER_SCOPE_OWNER_KEY.to_string(),
                serde_json::to_value(scope).map_err(internal_error)?,
            );
            metadata.insert(
                PROVIDER_MEMORY_SCOPE_PROOF_KEY.to_string(),
                serde_json::Value::String(encryptor.sign_provider_memory_scope(
                    &user_id,
                    &session_id,
                    &scope.provider_id,
                    &scope.provider_scope_id,
                )),
            );
        }
        let metadata = serde_json::Value::Object(metadata).to_string();

        let mut connection = CancellationSafePoolConnection::acquire(&pool)
            .await
            .map_err(internal_error)?;
        let mut tx = connection
            .connection_mut()
            .begin()
            .await
            .map_err(internal_error)?;
        let (fence, fence_created) =
            acquire_agent_session_write_fence(&mut tx, &session_id, &user_id)
                .await
                .map_err(internal_error)?;
        match fence {
            AgentSessionWriteFenceState::Writable => {}
            AgentSessionWriteFenceState::PendingDelete
            | AgentSessionWriteFenceState::CompletedDelete => {
                return Err(if has_web_identity {
                    error_response_coded(
                        StatusCode::NOT_FOUND,
                        "Session was deleted.",
                        "session_not_found",
                    )
                } else {
                    internal_error("session has a durable deletion fence")
                });
            }
            AgentSessionWriteFenceState::Missing => {
                return Err(internal_error(
                    "session lifecycle fence disappeared before it could be locked",
                ));
            }
        }

        if has_web_identity
            && !fence_created
            && let Some((session, admission_facts)) = self
                .fetch_session_for_user_with_admission_facts(&mut *tx, &session_id, &user_id, false)
                .await?
        {
            tx.commit().await.map_err(internal_error)?;
            connection.release();
            tracing::debug!(%session_id, "replayed Web Session creation receipt");
            return Ok(SessionCreationResult {
                session,
                created: false,
                admission_facts,
            });
        }

        if let Some((payload_hash, quota)) = &provider_creation {
            let existing = query(
                "SELECT provider_creation_hash, workspace_id FROM agent_sessions WHERE session_id = ? AND user_id = ? LIMIT 1",
            ).bind(&session_id).bind(&user_id).fetch_optional(&mut *tx).await.map_err(internal_error)?;
            if let Some(existing) = existing {
                let stored_workspace: Option<String> =
                    existing.try_get("workspace_id").map_err(internal_error)?;
                if stored_workspace.as_deref() != workspace_id {
                    return Err(error_response_coded(
                        StatusCode::FORBIDDEN,
                        "provider session scope cannot be verified",
                        "provider_session_scope_unverified",
                    ));
                }
                let existing_hash: Option<String> = existing
                    .try_get("provider_creation_hash")
                    .map_err(internal_error)?;
                if existing_hash.as_deref() != Some(payload_hash.as_str()) {
                    return Err(error_response_coded(
                        StatusCode::CONFLICT,
                        "client_session_ref was already used with different creation parameters",
                        "session_creation_conflict",
                    ));
                }
                let (record, admission_facts) = self
                    .fetch_session_for_user_with_admission_facts(
                        &mut *tx,
                        &session_id,
                        &user_id,
                        false,
                    )
                    .await?
                    .ok_or_else(|| internal_error("failed to read idempotent session"))?;
                // Replaying the same deterministic creation intent may read
                // an older unbound Session, but must never backfill its scope.
                if let Some(scope) = provider_scope
                    && (workspace_id.is_some()
                        || record.metadata.contains_key(PROVIDER_SCOPE_PROOF_KEY))
                {
                    let valid = record
                        .metadata
                        .get(PROVIDER_SCOPE_PROOF_KEY)
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|proof| {
                            self.scope_encryptor.as_ref().is_some_and(|encryptor| {
                                encryptor.verify_provider_session_scope(
                                    &user_id,
                                    &session_id,
                                    &scope.provider_id,
                                    &scope.provider_scope_id,
                                    proof,
                                )
                            })
                        });
                    if !valid {
                        return Err(error_response_coded(
                            StatusCode::FORBIDDEN,
                            "provider session scope cannot be verified",
                            "provider_session_scope_unverified",
                        ));
                    }
                }
                tx.commit().await.map_err(internal_error)?;
                connection.release();
                return Ok(SessionCreationResult {
                    session: record,
                    created: false,
                    admission_facts,
                });
            }
            crate::resource_governor::enforce_session_create_quota(quota)?;
        }

        if reserve_quota {
            let quota =
                crate::resource_governor::DatabaseResourceGovernor::reserve_session_creation(
                    &mut tx, &user_id,
                )
                .await
                .map_err(internal_error)?;
            crate::resource_governor::enforce_session_create_quota(&quota)?;
        }

        query(astra_core::matrixone_statement_with_null_shape(
            "INSERT INTO agent_sessions \
             (session_id, user_id, agent_id, title, status, event_count, created_at, updated_at, last_active_at, `metadata`, provider_creation_hash, workspace_id) \
             VALUES (?, ?, ?, ?, 'active', 0, NOW(), NOW(), NOW(), ?, ?, ?)",
            [request.agent_id.is_some(), provider_creation.is_some(), workspace_id.is_some()],
        ))
        .bind(&session_id)
        .bind(&user_id)
        .bind(&request.agent_id)
        .bind(&title)
        .bind(metadata)
        .bind(provider_creation.as_ref().map(|(hash, _)| hash.as_str()))
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(internal_error)?;
        // Read our own insert in the same transaction. A new pooled transaction
        // can use an older MatrixOne snapshot and miss a successfully committed
        // session. Keep database-generated fields, but only return after commit
        // succeeds so a commit failure cannot be reported as successful creation.
        let (record, admission_facts) = self
            .fetch_session_for_user_with_admission_facts(&mut *tx, &session_id, &user_id, false)
            .await?
            .ok_or_else(|| internal_error("failed to read created session"))?;
        debug_assert_eq!(admission_facts.active_plan_id, None);
        tx.commit().await.map_err(internal_error)?;
        connection.release();
        let details = serde_json::json!({
            "title": record.title,
            "agent_id": record.agent_id,
        });
        log_session_audit(&pool, &user_id, "session_create", &session_id, details).await;
        Ok(SessionCreationResult {
            session: record,
            created: true,
            admission_facts,
        })
    }

    pub fn new(matrixone: MatrixOneSettings) -> Self {
        Self {
            matrixone,
            pool: None,
            run_tree_notices: None,
            scope_encryptor: None,
        }
    }

    async fn fetch_session_for_user(
        &self,
        executor: impl sqlx::Executor<'_, Database = MySql>,
        session_id: &str,
        user_id: &str,
    ) -> Result<Option<SessionRecord>, (StatusCode, Json<ErrorResponse>)> {
        self.fetch_session_for_user_with_admission_facts(executor, session_id, user_id, false)
            .await
            .map(|record| record.map(|(session, _)| session))
    }

    async fn fetch_session_for_user_with_admission_facts(
        &self,
        executor: impl sqlx::Executor<'_, Database = MySql>,
        session_id: &str,
        user_id: &str,
        include_scope: bool,
    ) -> Result<Option<(SessionRecord, SessionAdmissionFacts)>, (StatusCode, Json<ErrorResponse>)>
    {
        let mut select = QueryBuilder::<MySql>::new(
            "SELECT session_id, user_id, agent_id, title, status, event_count, \
             active_plan_id, \
             DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s') AS created_at, \
             DATE_FORMAT(activity_at, '%Y-%m-%dT%H:%i:%s') AS updated_at, \
             DATE_FORMAT(ended_at, '%Y-%m-%dT%H:%i:%s') AS ended_at, \
             IFNULL(CAST(`metadata` AS CHAR), '{}') AS metadata_json",
        );
        if include_scope {
            select.push(", ");
            crate::session_fork_coordinator::push_provider_session_scope(
                &mut select,
                user_id,
                session_id,
            );
        }
        select.push(" FROM ");
        push_session_activity_source(&mut select, user_id);
        select
            .push(" WHERE session_id = ")
            .push_bind(session_id)
            .push(" LIMIT 1");
        let row = select
            .build()
            .fetch_optional(executor)
            .await
            .map_err(internal_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let active_plan_id = row.try_get("active_plan_id").map_err(internal_error)?;
        let provider_scope = include_scope
            .then(|| {
                crate::session_fork_coordinator::ProviderSessionScopeFacts::from_row(
                    &row, user_id, session_id,
                )
            })
            .transpose()
            .map_err(internal_error)?;
        let session = session_record_from_row(row)?;
        Ok(Some((
            session,
            SessionAdmissionFacts {
                active_plan_id,
                provider_scope,
            },
        )))
    }

    async fn delete_session_lifecycle(
        &self,
        pool: &sqlx::Pool<MySql>,
        session_id: &str,
        user_id: &str,
    ) -> Result<SessionDeletionOutcome, (StatusCode, Json<ErrorResponse>)> {
        let existing = self
            .fetch_session_for_user(pool, session_id, user_id)
            .await?
            .ok_or_else(|| {
                error_response(
                    StatusCode::NOT_FOUND,
                    format!("Session {session_id} 不存在"),
                )
            })?;

        let hard_delete =
            match hard_delete_session(pool, session_id, user_id, self.run_tree_notices.as_ref())
                .await
            {
                Ok(outcome) => outcome,
                // The owner check above and the delete transaction are necessarily
                // separate. A concurrent owner delete may therefore win before
                // this request marks the session or after both requests have
                // marked it but before this request locks the delete fence. Both
                // are missing-resource outcomes, never internal-server errors.
                Err(error)
                    if error
                        == "delete_session.mark_deleting: session not found or not owned by user" =>
                {
                    return Err(error_response(
                        StatusCode::NOT_FOUND,
                        format!("Session {session_id} 不存在"),
                    ));
                }
                Err(error)
                    if error
                        == "delete_session.lock_lifecycle_fence: pending delete fence not found" =>
                {
                    // A missing fence is only the expected concurrent-delete race
                    // when the owning session disappeared with it. Preserve a
                    // genuine lifecycle inconsistency as an internal error.
                    if self
                        .fetch_session_for_user(pool, session_id, user_id)
                        .await?
                        .is_none()
                    {
                        return Err(error_response(
                            StatusCode::NOT_FOUND,
                            format!("Session {session_id} 不存在"),
                        ));
                    }
                    return Err(internal_error(error));
                }
                Err(error) => return Err(internal_error(error)),
            };

        Ok(SessionDeletionOutcome {
            session: existing,
            database_rows_deleted: hard_delete.database_rows_deleted,
            workspace_cleanup_debts_enqueued: hard_delete.workspace_cleanup_debts_enqueued,
            database_tables_deleted: hard_delete.database_tables_deleted,
            local_bytes_freed: hard_delete.local_bytes_freed,
            workspaces_removed: hard_delete.workspaces_removed,
            database_delete_ms: hard_delete.database_delete_ms,
            local_artifact_delete_ms: hard_delete.local_artifact_delete_ms,
            workspace_delete_ms: hard_delete.workspace_delete_ms,
            total_delete_ms: hard_delete.total_delete_ms,
            cleanup_errors: hard_delete.cleanup_errors,
        })
    }

    pub fn with_pool(mut self, pool: SharedPool) -> Self {
        self.pool = Some(pool);
        self
    }

    pub fn with_run_tree_notices(mut self, sender: crate::runs::RunTreeNotices) -> Self {
        self.run_tree_notices = Some(sender);
        self
    }

    pub fn with_scope_encryptor(mut self, encryptor: Arc<super::FernetTokenEncryptor>) -> Self {
        self.scope_encryptor = Some(encryptor);
        self
    }

    async fn get_pool(&self) -> Result<sqlx::Pool<sqlx::MySql>, sqlx::Error> {
        crate::require_shared_pool(
            self.pool.as_ref(),
            "DatabaseSessionService",
            &self.matrixone,
        )
    }
}

#[async_trait]
impl SessionService for DatabaseSessionService {
    async fn create_session(
        &self,
        user_id: String,
        request: SessionCreateRequestData,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        self.create_session_record(
            user_id,
            Uuid::new_v4().to_string(),
            request,
            None,
            false,
            None,
        )
        .await
        .map(|result| result.session)
    }

    async fn create_session_with_admission_facts(
        &self,
        user_id: String,
        request: SessionCreateRequestData,
    ) -> Result<(SessionRecord, Option<SessionAdmissionFacts>), (StatusCode, Json<ErrorResponse>)>
    {
        self.create_session_record(
            user_id,
            Uuid::new_v4().to_string(),
            request,
            None,
            false,
            None,
        )
        .await
        .map(|result| (result.session, Some(result.admission_facts)))
    }

    async fn create_provider_session(
        &self,
        identity: ProviderSessionCreationIdentity,
        request: SessionCreateRequestData,
        quota: crate::resource_governor::LimitCheck,
    ) -> Result<SessionCreationResult, (StatusCode, Json<ErrorResponse>)> {
        let payload = crate::registry_payload::canonical_serialize(&request)?;
        let payload_hash = format!("{:x}", Sha256::digest(payload.as_bytes()));
        self.create_session_record(
            identity.user_id,
            identity.session_id,
            request,
            Some((payload_hash, quota)),
            true,
            Some(&identity.scope),
        )
        .await
    }

    async fn create_session_with_resource_quota(
        &self,
        user_id: String,
        request: SessionCreateRequestData,
        _governor: &dyn crate::resource_governor::ResourceGovernor,
    ) -> Result<(SessionRecord, Option<SessionAdmissionFacts>), (StatusCode, Json<ErrorResponse>)>
    {
        self.create_session_record(
            user_id,
            Uuid::new_v4().to_string(),
            request,
            None,
            true,
            None,
        )
        .await
        .map(|result| (result.session, Some(result.admission_facts)))
    }

    async fn list_sessions(
        &self,
        filter: SessionListFilter,
    ) -> Result<SessionListRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;

        let limit = validate_session_list_limit(filter.limit);

        let total = None;

        let mut list_query = QueryBuilder::<MySql>::new(
            "SELECT session_id, user_id, agent_id, title, status, event_count, \
             DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s') AS created_at, \
             DATE_FORMAT(activity_at, '%Y-%m-%dT%H:%i:%s') AS updated_at, \
             DATE_FORMAT(ended_at, '%Y-%m-%dT%H:%i:%s') AS ended_at, \
             DATE_FORMAT(activity_at, '%Y-%m-%dT%H:%i:%s.%f') AS cursor_updated_at, \
             IFNULL(CAST(`metadata` AS CHAR), '{}') AS metadata_json \
             FROM ",
        );
        push_session_activity_source(&mut list_query, &filter.user_id);
        list_query.push(" WHERE 1 = 1");
        if let Some(agent_id) = &filter.agent_id {
            list_query.push(" AND agent_id = ");
            list_query.push_bind(agent_id);
        }
        if let Some(status) = &filter.status {
            list_query.push(" AND status = ");
            list_query.push_bind(status);
        }
        if let Some(status) = &filter.exclude_status {
            list_query.push(" AND status <> ").push_bind(status);
        }
        if let Some(source) = &filter.source {
            list_query
                .push(" AND JSON_UNQUOTE(JSON_EXTRACT(`metadata`, '$.source')) = ")
                .push_bind(source);
        }
        if let Some(chat_id) = &filter.web_chat_id {
            list_query
                .push(" AND (session_id = ")
                .push_bind(chat_id)
                .push(" OR JSON_UNQUOTE(JSON_EXTRACT(`metadata`, '$.web_chat_id')) = ")
                .push_bind(chat_id)
                .push(")");
        }
        if let Some(cursor) = &filter.cursor {
            let updated_at = session_list_cursor_db_updated_at(cursor)?;
            let session_id = session_list_cursor_session_id(cursor)?;
            list_query.push(SESSION_LIST_CURSOR_FILTER_SQL);
            list_query.push_bind(updated_at.clone());
            list_query.push(SESSION_LIST_CURSOR_TIE_SQL);
            list_query.push_bind(updated_at);
            list_query.push(" AND session_id < ");
            list_query.push_bind(session_id);
            list_query.push("))");
        }
        list_query.push(SESSION_LIST_ORDER_SQL);
        list_query.push_bind(session_list_query_limit(limit));

        let rows = list_query
            .build()
            .fetch_all(&pool)
            .await
            .map_err(internal_error)?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let cursor = session_list_cursor_from_row(&row)?;
            let session = session_record_from_row(row)?;
            entries.push((session, cursor));
        }
        let has_more = entries.len() > limit as usize;
        if has_more {
            entries.truncate(limit as usize);
        }
        let next_cursor = if has_more {
            entries.last().map(|(_, cursor)| cursor.clone())
        } else {
            None
        };
        let sessions = entries
            .into_iter()
            .map(|(session, _)| session)
            .collect::<Vec<_>>();

        Ok(SessionListRecord {
            sessions,
            total,
            limit,
            next_cursor,
        })
    }

    async fn get_session(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let session = self
            .fetch_session_for_user(&pool, &session_id, &user_id)
            .await?
            .ok_or_else(|| {
                error_response(
                    StatusCode::NOT_FOUND,
                    format!("Session {session_id} 不存在"),
                )
            })?;

        Ok(session)
    }

    async fn resolve_owned_session_id(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let owned_id: Option<String> = sqlx::query_scalar(
            "SELECT session_id FROM agent_sessions WHERE user_id = ? AND session_id = ? LIMIT 1",
        )
        .bind(user_id)
        .bind(&session_id)
        .fetch_optional(&pool)
        .await
        .map_err(internal_error)?;
        owned_id.ok_or_else(|| {
            error_response(
                StatusCode::NOT_FOUND,
                format!("Session {session_id} 不存在"),
            )
        })
    }

    async fn get_session_with_admission_facts(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<(SessionRecord, Option<SessionAdmissionFacts>), (StatusCode, Json<ErrorResponse>)>
    {
        let pool = self.get_pool().await.map_err(internal_error)?;
        self.fetch_session_for_user_with_admission_facts(&pool, &session_id, &user_id, false)
            .await?
            .map(|(session, facts)| (session, Some(facts)))
            .ok_or_else(|| {
                error_response(
                    StatusCode::NOT_FOUND,
                    format!("Session {session_id} 不存在"),
                )
            })
    }

    async fn get_session_for_provider_request(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        self.get_session_for_provider_request_with_admission_facts(session_id, user_id)
            .await
            .map(|(session, _)| session)
    }

    async fn get_session_for_provider_request_with_admission_facts(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<(SessionRecord, Option<SessionAdmissionFacts>), (StatusCode, Json<ErrorResponse>)>
    {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let record = self
            // Every provider turn needs scope evidence. Legacy MOI policy is
            // applied when interpreting the evidence, not when selecting it.
            .fetch_session_for_user_with_admission_facts(&pool, &session_id, &user_id, true)
            .await?;
        match record {
            Some((session, facts)) => Ok((session, Some(facts))),
            None => {
                let exists = query("SELECT 1 FROM agent_sessions WHERE session_id = ? LIMIT 1")
                    .bind(&session_id)
                    .fetch_optional(&pool)
                    .await
                    .map_err(internal_error)?
                    .is_some();
                if exists {
                    Err(error_response(
                        StatusCode::NOT_FOUND,
                        format!("Session {session_id} 不存在"),
                    ))
                } else {
                    Err(error_response_coded(
                        StatusCode::NOT_FOUND,
                        "Session not found",
                        "session_not_found",
                    ))
                }
            }
        }
    }

    async fn update_session(
        &self,
        session_id: String,
        user_id: String,
        request: SessionUpdateRequestData,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        self.update_session_with_provider_scope(session_id, user_id, request, None)
            .await
    }

    async fn update_session_with_provider_scope(
        &self,
        session_id: String,
        user_id: String,
        request: SessionUpdateRequestData,
        provider_owner: Option<&crate::runs::ProviderRunOwner>,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let has_changes = request.title.is_some()
            || request.metadata.is_some()
            || request.metadata_patch.is_some()
            || request.status.is_some();
        let not_found = || {
            error_response(
                StatusCode::NOT_FOUND,
                format!("Session {session_id} 不存在"),
            )
        };
        if let Some(owner) = provider_owner {
            // The scope lookup establishes row existence and ownership in the
            // same read. The existing write fence still guards the mutation.
            crate::session_fork_coordinator::authorize_existing_provider_session(
                &pool,
                &user_id,
                &session_id,
                owner,
                self.scope_encryptor.as_deref(),
            )
            .await
            .map_err(|error| match error {
                crate::SessionForkCoordinatorError::NotFound => not_found(),
                crate::SessionForkCoordinatorError::Forbidden => error_response_coded(
                    StatusCode::FORBIDDEN,
                    "Session is outside the authorized scope",
                    "session_fork_forbidden",
                ),
                _ => {
                    tracing::warn!(%error, "Session scope lookup failed");
                    error_response_coded(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "Session scope is temporarily unavailable",
                        "session_fork_dependency_unavailable",
                    )
                }
            })?;
        }
        if provider_owner.is_none() || !has_changes {
            let existing = self
                .fetch_session_for_user(&pool, &session_id, &user_id)
                .await?
                .ok_or_else(not_found)?;
            if !has_changes {
                return Ok(existing);
            }
        }

        let SessionUpdateRequestData {
            title,
            metadata,
            metadata_patch,
            status,
        } = request;

        if metadata.is_some() && metadata_patch.is_some() {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "metadata and metadata_patch are mutually exclusive",
            ));
        }

        if metadata.as_ref().is_some_and(has_provider_scope_metadata)
            || metadata_patch
                .as_ref()
                .is_some_and(has_provider_scope_metadata)
        {
            return Err(error_response_coded(
                StatusCode::BAD_REQUEST,
                "reserved session metadata key",
                "session_metadata_invalid",
            ));
        }

        // A disconnected cancel request can drop this future before BEGIN
        // is acknowledged. Keep the physical connection guarded until commit.
        let mut connection = CancellationSafePoolConnection::acquire(&pool)
            .await
            .map_err(internal_error)?;
        let mut tx = connection
            .connection_mut()
            .begin()
            .await
            .map_err(internal_error)?;
        match crate::storage::lock_agent_session_write_fence_state(&mut tx, &session_id, &user_id)
            .await
            .map_err(internal_error)?
        {
            crate::storage::AgentSessionWriteFenceState::Writable => {}
            crate::storage::AgentSessionWriteFenceState::PendingDelete
            | crate::storage::AgentSessionWriteFenceState::CompletedDelete => {
                return Err(error_response(
                    StatusCode::NOT_FOUND,
                    format!("Session {session_id} 不存在"),
                ));
            }
            crate::storage::AgentSessionWriteFenceState::Missing => {
                return Err(internal_error(
                    "session lifecycle fence disappeared before it could be locked",
                ));
            }
        }
        let locked = query(
            "SELECT status, IFNULL(CAST(`metadata` AS CHAR), '{}') AS metadata_json \
             FROM agent_sessions WHERE session_id = ? AND user_id = ? FOR UPDATE",
        )
        .bind(&session_id)
        .bind(&user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| {
            error_response(
                StatusCode::NOT_FOUND,
                format!("Session {session_id} 不存在"),
            )
        })?;

        let raw = locked
            .try_get::<String, _>("metadata_json")
            .map_err(internal_error)?;
        let value: serde_json::Value = serde_json::from_str(&raw).map_err(internal_error)?;
        let locked_metadata = value
            .as_object()
            .cloned()
            .ok_or_else(|| internal_error("persisted session metadata must be a JSON object"))?;
        let metadata_patch_for_audit = metadata_patch.clone();
        let metadata = match (metadata, metadata_patch) {
            (Some(mut metadata), None) => {
                for key in PROVIDER_SCOPE_METADATA_KEYS {
                    if let Some(value) = locked_metadata.get(key) {
                        metadata.insert(key.to_string(), value.clone());
                    }
                }
                Some(metadata)
            }
            (None, Some(patch)) => {
                let mut current = locked_metadata;
                apply_metadata_patch(&mut current, patch);
                Some(current)
            }
            (None, None) => None,
            (Some(_), Some(_)) => unreachable!("validated above"),
        };

        if status.as_deref() == Some(astra_core::STATUS_CANCELLED) {
            let key = astra_turn_types::SessionKeyV1::owner_session(
                "server",
                &user_id,
                &session_id,
                astra_turn_types::DEFAULT_CONVERSATION_BRANCH_ID,
            );
            // Recheck under the same Session/admission fence as this status
            // write. A stale HTTP observation cannot cancel a newly admitted Run.
            let blocker =
                crate::session_context_coordinator::locked_execution_reuse_blocker(&mut tx, &key)
                    .await
                    .map_err(|error| internal_error(error.to_string()))?;
            if blocker.is_some() {
                return Err(error_response_coded(
                    StatusCode::CONFLICT,
                    "Session execution changed; repeat the cancellation command",
                    "cancellation_recovery_required",
                ));
            }
        }

        let mut update_query =
            QueryBuilder::<MySql>::new("UPDATE agent_sessions SET updated_at = NOW()");
        if let Some(title) = &title {
            update_query.push(", title = ");
            update_query.push_bind(title);
        }
        if let Some(metadata) = &metadata {
            update_query.push(", `metadata` = ");
            update_query.push_bind(serde_json::Value::Object(metadata.clone()).to_string());
        }
        if let Some(status) = &status {
            update_query.push(", status = ");
            update_query.push_bind(status);
            if status == "ended" {
                update_query.push(", ended_at = NOW()");
            }
        }
        update_query.push(" WHERE session_id = ");
        update_query.push_bind(&session_id);
        update_query.push(" AND user_id = ");
        update_query.push_bind(&user_id);
        // A delete intent is irreversible: the foreground hard-delete may be
        // retried by maintenance after this request returns, so do not let an
        // ordinary session update revive or alter a session being deleted.
        update_query.push(" AND delete_requested_at IS NULL");

        let rows_affected = update_query
            .build()
            .execute(&mut *tx)
            .await
            .map_err(internal_error)?
            .rows_affected();
        if rows_affected == 0 {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                format!("Session {session_id} 不存在"),
            ));
        }
        tx.commit().await.map_err(internal_error)?;

        connection.release();
        let updated = self
            .fetch_session_for_user(&pool, &session_id, &user_id)
            .await?
            .ok_or_else(|| {
                error_response(
                    StatusCode::NOT_FOUND,
                    format!("Session {session_id} 不存在"),
                )
            })?;
        let details = serde_json::json!({
            "title": title,
            "status": status,
            "metadata": metadata,
            "metadata_patch": metadata_patch_for_audit,
        });
        log_session_audit(&pool, &user_id, "session_update", &session_id, details).await;
        Ok(updated)
    }

    async fn ensure_session_active(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        // Do not lazily create a lifecycle fence for a foreign or missing
        // session. Recheck under the fence below to handle concurrent delete.
        let exists: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM agent_sessions WHERE session_id = ? AND user_id = ? \
             AND delete_requested_at IS NULL",
        )
        .bind(&session_id)
        .bind(&user_id)
        .fetch_optional(&pool)
        .await
        .map_err(internal_error)?;
        if exists.is_none() {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                format!("Session {session_id} 不存在"),
            ));
        }
        let mut connection = CancellationSafePoolConnection::acquire(&pool)
            .await
            .map_err(internal_error)?;
        let mut tx = connection
            .connection_mut()
            .begin()
            .await
            .map_err(internal_error)?;
        match crate::storage::lock_agent_session_write_fence_state(&mut tx, &session_id, &user_id)
            .await
            .map_err(internal_error)?
        {
            crate::storage::AgentSessionWriteFenceState::Writable => {}
            crate::storage::AgentSessionWriteFenceState::PendingDelete
            | crate::storage::AgentSessionWriteFenceState::CompletedDelete => {
                return Err(error_response(
                    StatusCode::NOT_FOUND,
                    format!("Session {session_id} 不存在"),
                ));
            }
            crate::storage::AgentSessionWriteFenceState::Missing => {
                return Err(internal_error(
                    "session lifecycle fence disappeared before it could be locked",
                ));
            }
        }
        let status: Option<String> = sqlx::query_scalar(
            "SELECT status FROM agent_sessions WHERE session_id = ? AND user_id = ? \
             AND delete_requested_at IS NULL FOR UPDATE",
        )
        .bind(&session_id)
        .bind(&user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal_error)?;
        let status = status.ok_or_else(|| {
            error_response(
                StatusCode::NOT_FOUND,
                format!("Session {session_id} 不存在"),
            )
        })?;
        tx.commit().await.map_err(internal_error)?;
        connection.release();
        if status == "active" {
            return Ok(());
        }
        self.update_session(
            session_id,
            user_id,
            SessionUpdateRequestData {
                title: None,
                metadata: None,
                metadata_patch: None,
                status: Some("active".into()),
            },
        )
        .await
        .map(|_| ())
    }

    async fn delete_session(
        &self,
        session_id: String,
        user_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let outcome = self
            .delete_session_lifecycle(&pool, &session_id, &user_id)
            .await?;

        let details = serde_json::json!({
            "title": outcome.session.title,
            "database_rows_deleted": outcome.database_rows_deleted,
            "workspace_cleanup_debts_enqueued": outcome.workspace_cleanup_debts_enqueued,
            "database_tables_deleted": outcome.database_tables_deleted,
            "local_bytes_freed": outcome.local_bytes_freed,
            "workspaces_removed": outcome.workspaces_removed,
            "database_delete_ms": outcome.database_delete_ms,
            "local_artifact_delete_ms": outcome.local_artifact_delete_ms,
            "workspace_delete_ms": outcome.workspace_delete_ms,
            "total_delete_ms": outcome.total_delete_ms,
            "cleanup_errors": outcome.cleanup_errors,
        });
        log_session_audit(&pool, &user_id, "session_delete", &session_id, details).await;
        Ok(())
    }

    async fn session_delete_committed(
        &self,
        session_id: &str,
        user_id: &str,
    ) -> Result<bool, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let committed = sqlx::query_scalar::<_, i32>(
            "SELECT 1 FROM agent_session_lifecycle_fences
             WHERE user_id = ? AND session_id = ? AND database_deleted_at IS NOT NULL",
        )
        .bind(user_id)
        .bind(session_id)
        .fetch_optional(&pool)
        .await
        .map_err(internal_error)?;
        Ok(committed.is_some())
    }

    async fn get_session_activity(
        &self,
        session_id: String,
        user_id: String,
        limit: u32,
        cursor: Option<SessionActivityCursor>,
    ) -> Result<SessionActivityRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        self.fetch_session_for_user(&pool, &session_id, &user_id)
            .await?
            .ok_or_else(|| {
                error_response(
                    StatusCode::NOT_FOUND,
                    format!("Session {session_id} 不存在"),
                )
            })?;
        let limit = validate_session_activity_limit(limit);

        let count_row = query(
            "SELECT COUNT(*) as cnt FROM auth_audit_logs \
             WHERE user_id = ? AND resource_type = 'session' AND resource_id = ?",
        )
        .bind(&user_id)
        .bind(&session_id)
        .fetch_one(&pool)
        .await
        .map_err(internal_error)?;
        let total: i64 = count_row.try_get("cnt").map_err(internal_error)?;

        let select_query = if let Some(cursor) = &cursor {
            let created_at = session_activity_cursor_db_created_at(cursor)?;
            let log_id = session_activity_cursor_log_id(cursor)?;
            let mut query = query(SESSION_ACTIVITY_SELECT_AFTER_SQL)
                .bind(&user_id)
                .bind(&session_id)
                .bind(created_at.clone())
                .bind(created_at)
                .bind(log_id);
            query = query.bind(session_activity_query_limit(limit));
            query
        } else {
            let mut query = query(SESSION_ACTIVITY_SELECT_SQL)
                .bind(&user_id)
                .bind(&session_id);
            query = query.bind(session_activity_query_limit(limit));
            query
        };

        let rows = select_query
            .fetch_all(&pool)
            .await
            .map_err(internal_error)?;

        let mut activities = rows
            .into_iter()
            .map(session_activity_entry_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        let has_more = activities.len() > limit as usize;
        if has_more {
            activities.truncate(limit as usize);
        }
        let next_cursor = if has_more {
            activities
                .last()
                .map(session_activity_cursor_from_entry)
                .transpose()?
        } else {
            None
        };

        Ok(SessionActivityRecord {
            session_id,
            activities,
            total,
            limit,
            next_cursor,
        })
    }
}

#[derive(Clone, Debug)]
pub struct UnconfiguredSessionService;

#[async_trait]
impl SessionService for UnconfiguredSessionService {
    async fn create_session(
        &self,
        _user_id: String,
        _request: SessionCreateRequestData,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Session service not configured",
        ))
    }

    async fn list_sessions(
        &self,
        _filter: SessionListFilter,
    ) -> Result<SessionListRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Session service not configured",
        ))
    }

    async fn get_session(
        &self,
        _session_id: String,
        _user_id: String,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Session service not configured",
        ))
    }

    async fn update_session(
        &self,
        _session_id: String,
        _user_id: String,
        _request: SessionUpdateRequestData,
    ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Session service not configured",
        ))
    }

    async fn delete_session(
        &self,
        _session_id: String,
        _user_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Session service not configured",
        ))
    }

    async fn get_session_activity(
        &self,
        _session_id: String,
        _user_id: String,
        _limit: u32,
        _cursor: Option<SessionActivityCursor>,
    ) -> Result<SessionActivityRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Session service not configured",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provider_principal(provider: &str, subject: &str, scope: &str) -> crate::AuthPrincipal {
        crate::AuthPrincipal::from_provider_request(
            crate::AuthUserRecord {
                user_id: "mapped-user".to_string(),
                username: "mapped-user".to_string(),
                email: "mapped@example.test".to_string(),
                display_name: None,
            },
            crate::AuthProviderAuthorizedRequestContext {
                provider_id: provider.to_string(),
                external_subject: subject.to_string(),
                provider_scope_id: scope.to_string(),
                request_authorization_id: "request-1".to_string(),
                edge_agent_id: None,
                runner_terminal: None,
            },
        )
    }

    #[test]
    fn trace_workspace_requires_a_canonical_moi_execution_scope() {
        let workspace = "f943c084-407d-09bd-710c-e58280727456";
        for (provider, scope, expected) in [
            ("moi", workspace, Some(workspace)),
            ("other", workspace, None),
            ("moi", "moi-service", None),
            ("moi", "f943c084407d09bd710ce58280727456", None),
            ("moi", "f943c084-407d-09bd-710c-e58280727456 ", None),
        ] {
            let owner = crate::runs::ProviderRunOwner {
                provider_id: provider.into(),
                provider_scope_id: scope.into(),
            };
            assert_eq!(
                trace_workspace_id("provider_authorized:moi:user", &owner),
                expected
            );
            for user in [
                "external_authorized:moi:user",
                "external_authorized:moi-terminal:user",
                "local",
            ] {
                assert_eq!(trace_workspace_id(user, &owner), None);
            }
        }
    }

    #[test]
    fn provider_session_identity_is_stable_and_partitioned() {
        let principal = provider_principal("provider-a", "a", "bc");
        let identity =
            ProviderSessionCreationIdentity::from_principal(&principal, "conversation-1").unwrap();
        assert_eq!(
            identity,
            ProviderSessionCreationIdentity::from_principal(&principal, "conversation-1").unwrap()
        );
        assert_eq!(identity.session_id.len(), 64);
        crate::validate_persisted_session_id(&identity.session_id).unwrap();
        for different in [
            provider_principal("other", "a", "bc"),
            provider_principal("provider-a", "ab", "c"),
            provider_principal("provider-a", "a", "other"),
        ] {
            assert_ne!(
                identity,
                ProviderSessionCreationIdentity::from_principal(&different, "conversation-1")
                    .unwrap()
            );
        }
        assert_ne!(
            identity,
            ProviderSessionCreationIdentity::from_principal(&principal, "conversation-2").unwrap()
        );
        let mut another_request = principal.clone();
        if let crate::AuthPrincipalOrigin::ProviderAuthorizedRequest(context) =
            &mut another_request.origin
        {
            context.request_authorization_id = "request-after-response-loss".to_string();
        }
        assert_eq!(
            identity,
            ProviderSessionCreationIdentity::from_principal(&another_request, "conversation-1")
                .unwrap()
        );
    }

    #[test]
    fn provider_session_identity_rejects_invalid_reference_and_non_request_credentials() {
        let mut principal = provider_principal("provider-a", "user", "scope-a");
        for invalid in ["", " padded", "padded ", "line\nbreak", &"x".repeat(256)] {
            let error =
                ProviderSessionCreationIdentity::from_principal(&principal, invalid).unwrap_err();
            assert_eq!(error.0, StatusCode::BAD_REQUEST);
        }
        if let crate::AuthPrincipalOrigin::ProviderAuthorizedRequest(context) =
            &mut principal.origin
        {
            context.edge_agent_id = Some("runner-1".to_string());
        }
        assert_eq!(
            ProviderSessionCreationIdentity::from_principal(&principal, "ref")
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        principal.origin = crate::AuthPrincipalOrigin::Internal;
        assert_eq!(
            ProviderSessionCreationIdentity::from_principal(&principal, "ref")
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn session_list_limit_has_hard_cap_and_minimum() {
        assert_eq!(validate_session_list_limit(0), 1);
        assert_eq!(validate_session_list_limit(10), 10);
        assert_eq!(validate_session_list_limit(u32::MAX), MAX_API_LIST_LIMIT);
    }

    #[test]
    fn session_list_cursor_rejects_incomplete_values() {
        let cursor = SessionListCursor {
            updated_at: "2026-04-01T10:00:00.123456".to_string(),
            session_id: "session-1".to_string(),
        };
        assert_eq!(
            session_list_cursor_db_updated_at(&cursor).unwrap(),
            "2026-04-01 10:00:00.123456"
        );
        assert_eq!(
            session_list_cursor_session_id(&cursor).unwrap(),
            "session-1"
        );

        let invalid_time = SessionListCursor {
            updated_at: "2026-04-01T10:00:00".to_string(),
            session_id: "session-1".to_string(),
        };
        assert_eq!(
            session_list_cursor_db_updated_at(&invalid_time)
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );

        let missing_session_id = SessionListCursor {
            updated_at: "2026-04-01T10:00:00.123456".to_string(),
            session_id: "  ".to_string(),
        };
        assert_eq!(
            session_list_cursor_session_id(&missing_session_id)
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn session_list_sql_contract_uses_seek_cursor_not_offset() {
        let order_sql = SESSION_LIST_ORDER_SQL.to_ascii_uppercase();
        let cursor_sql = format!(
            "{}?{}? AND session_id < ?))",
            SESSION_LIST_CURSOR_FILTER_SQL, SESSION_LIST_CURSOR_TIE_SQL
        )
        .to_ascii_uppercase();
        assert!(!order_sql.contains(" OFFSET "));
        assert!(!cursor_sql.contains(" OFFSET "));
        assert!(order_sql.contains("SESSION_ID DESC"));
        assert!(cursor_sql.contains("SESSION_ID < ?"));
    }

    #[test]
    fn session_activity_limit_has_hard_cap_and_minimum() {
        assert_eq!(validate_session_activity_limit(0), 1);
        assert_eq!(validate_session_activity_limit(10), 10);
        assert_eq!(
            validate_session_activity_limit(u32::MAX),
            MAX_SESSION_ACTIVITY_ROWS
        );
    }

    #[test]
    fn session_activity_cursor_rejects_incomplete_values() {
        let cursor = SessionActivityCursor {
            created_at: "2026-04-01T10:00:00.123456".to_string(),
            log_id: "log-1".to_string(),
        };
        assert_eq!(
            session_activity_cursor_db_created_at(&cursor).unwrap(),
            "2026-04-01 10:00:00.123456"
        );
        assert_eq!(session_activity_cursor_log_id(&cursor).unwrap(), "log-1");

        let invalid_time = SessionActivityCursor {
            created_at: "2026-04-01T10:00:00".to_string(),
            log_id: "log-1".to_string(),
        };
        assert_eq!(
            session_activity_cursor_db_created_at(&invalid_time)
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );

        let missing_log_id = SessionActivityCursor {
            created_at: "2026-04-01T10:00:00.123456".to_string(),
            log_id: "  ".to_string(),
        };
        assert_eq!(
            session_activity_cursor_log_id(&missing_log_id)
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn session_activity_sql_contract_uses_seek_cursor_not_offset() {
        let base_sql = SESSION_ACTIVITY_SELECT_SQL.to_ascii_uppercase();
        let cursor_sql = SESSION_ACTIVITY_SELECT_AFTER_SQL.to_ascii_uppercase();
        assert!(!base_sql.contains(" OFFSET "));
        assert!(!cursor_sql.contains(" OFFSET "));
        assert!(cursor_sql.contains("CREATED_AT < ?"));
        assert!(cursor_sql.contains("LOG_ID < ?"));
        assert!(cursor_sql.contains("ORDER BY CREATED_AT DESC, LOG_ID DESC"));
    }

    #[test]
    fn session_activity_details_reject_invalid_json() {
        assert_eq!(
            parse_session_activity_details("log-1", None).unwrap(),
            serde_json::Value::Null
        );

        let parsed = parse_session_activity_details("log-1", Some(r#"{"ok":true}"#.into()))
            .expect("valid audit details JSON");
        assert_eq!(parsed["ok"], serde_json::Value::Bool(true));

        let error = parse_session_activity_details("log-1", Some("{bad".into()))
            .expect_err("invalid audit details JSON should be rejected");
        assert_eq!(error.0, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            error
                .1
                .0
                .detail
                .contains("invalid auth session activity details JSON"),
            "unexpected error: {:?}",
            error.1.0
        );
    }

    #[test]
    fn metadata_patch_preserves_unrelated_keys_and_deletes_null_values() {
        let mut metadata = serde_json::Map::from_iter([
            ("current_model".to_string(), serde_json::json!("qwen3")),
            (
                "workspace_selection".to_string(),
                serde_json::json!({"kind": "server_sandbox"}),
            ),
        ]);
        let patch = serde_json::Map::from_iter([
            ("current_model".to_string(), serde_json::json!("gpt-5.6")),
            ("workspace_selection".to_string(), serde_json::Value::Null),
        ]);

        apply_metadata_patch(&mut metadata, patch);

        assert_eq!(
            metadata.get("current_model"),
            Some(&serde_json::json!("gpt-5.6"))
        );
        assert!(!metadata.contains_key("workspace_selection"));
    }
}
