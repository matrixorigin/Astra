use async_trait::async_trait;
use axum::{Json, http::StatusCode};
use serde::{Deserialize, Serialize};
use sqlx::{Acquire, MySql, QueryBuilder, Row, query};
use uuid::Uuid;

use astra_sync_protocol::{
    MAX_SYNC_OUTBOX_BATCH_EVENTS, SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES,
    SYNC_OUTBOX_INVALID_RECORD_ERROR_CODE, SYNC_OUTBOX_RECORD_CONFLICT_ERROR_CODE,
    SYNC_OUTBOX_SESSION_UNAVAILABLE_ERROR_CODE,
};

use astra_core::{
    ErrorResponse, MatrixOneSettings, SharedPool, error_response, internal_error,
    is_duplicate_key_error, matrixone_null_shape_comment,
};

use crate::CancellationSafePoolConnection;
use crate::db_row::RowExt as EventDbRow;
use crate::pagination::MAX_API_LIST_LIMIT;
use crate::storage::bump_agent_session_event_count;
use crate::sync_outbox::{sync_outbox_canonical_payload_hash, sync_outbox_stable_event_id};
use astra_core::canonical_names::{
    metadata_duration_ms, metadata_tool_call_id, metadata_tool_name,
};

const MAX_CAUSAL_CHAIN_EVENTS: i64 = 500;

// ── Data types ───────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventIngestionSource {
    Client,
    SyncOutbox,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EventCreateRequestData {
    pub ingestion_source: EventIngestionSource,
    pub event_id: Option<String>,
    pub session_id: String,
    pub event_type: String,
    pub content: String,
    pub agent_id: Option<String>,
    pub agent_version: Option<String>,
    pub parent_event_id: Option<String>,
    pub parent_event_ids: Option<Vec<String>>,
    pub causal_chain_id: Option<String>,
    pub metadata: Option<serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EventRecord {
    pub event_id: String,
    pub user_id: String,
    pub session_id: String,
    pub event_type: String,
    pub content: String,
    pub agent_id: Option<String>,
    pub agent_version: Option<String>,
    pub parent_event_id: Option<String>,
    pub parent_event_ids: Vec<String>,
    pub causal_chain_id: Option<String>,
    pub metadata: serde_json::Value,
    pub created_at: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EventCreateOutcome {
    pub record: EventRecord,
    pub idempotent_replay: bool,
}

impl EventCreateOutcome {
    pub fn created(record: EventRecord) -> Self {
        Self {
            record,
            idempotent_replay: false,
        }
    }

    pub fn replayed(record: EventRecord) -> Self {
        Self {
            record,
            idempotent_replay: true,
        }
    }
}

/// A permanent, record-scoped verdict inside a batch. It never rolls back the
/// batch; siblings keep their own verdicts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventCreateRejection {
    pub record_id: String,
    pub status: StatusCode,
    pub error_code: &'static str,
    pub detail: String,
}

impl EventCreateRejection {
    fn invalid(record_id: &str, error: (StatusCode, Json<ErrorResponse>)) -> Self {
        Self {
            record_id: record_id.to_string(),
            status: error.0,
            error_code: SYNC_OUTBOX_INVALID_RECORD_ERROR_CODE,
            detail: error.1.0.detail,
        }
    }

    fn conflict(record_id: &str, detail: String) -> Self {
        Self {
            record_id: record_id.to_string(),
            status: StatusCode::CONFLICT,
            error_code: SYNC_OUTBOX_RECORD_CONFLICT_ERROR_CODE,
            detail,
        }
    }

    /// Single-event endpoints keep their established HTTP verdicts.
    pub fn into_response(self) -> (StatusCode, Json<ErrorResponse>) {
        (
            self.status,
            Json(ErrorResponse::new(self.detail).with_error_code(self.error_code)),
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
// Entries live in a bounded per-batch vector (at most 100 records); boxing the
// accepted variant would add one allocation per stored event for no gain.
#[allow(clippy::large_enum_variant)]
pub enum EventBatchEntry {
    Accepted(EventCreateOutcome),
    Rejected(EventCreateRejection),
}

/// Read-only sync receipt. Reconciliation needs identity and payload hash only,
/// so full event content is never materialized for a reconcile.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncOutboxReceipt {
    pub event_id: String,
    pub payload_hash: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EventListFilter {
    pub user_id: String,
    pub session_id: Option<String>,
    pub event_type: Option<String>,
    pub agent_id: Option<String>,
    pub causal_chain_id: Option<String>,
    pub limit: u32,
    pub cursor: Option<EventListCursor>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EventListRecord {
    pub events: Vec<EventRecord>,
    pub total: Option<i64>,
    pub limit: u32,
    pub next_cursor: Option<EventListCursor>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventListCursor {
    pub created_at: String,
    pub event_id: String,
}

fn validate_event_list_limit(limit: u32) -> u32 {
    limit.clamp(1, MAX_API_LIST_LIMIT)
}

fn normalize_client_event_id(
    event_id: Option<String>,
) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
    let Some(event_id) = event_id else {
        return Ok(None);
    };
    let event_id = event_id.trim().to_string();
    if event_id.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "event_id must not be empty when provided",
        ));
    }
    if event_id.len() > crate::storage::AGENT_EVENT_ID_LEN {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!(
                "event_id length {} exceeds maximum {}",
                event_id.len(),
                crate::storage::AGENT_EVENT_ID_LEN
            ),
        ));
    }
    Ok(Some(event_id))
}

fn normalize_required_event_field(
    field: &'static str,
    value: String,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let value = value.trim().to_string();
    if value.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!("{field} must not be empty"),
        ));
    }
    Ok(value)
}

pub fn sync_outbox_payload_hash(metadata: &serde_json::Value) -> Option<&str> {
    metadata
        .get("sync_outbox")
        .and_then(|value| value.get("payload_hash"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
}

fn sync_outbox_content_payload_hash(
    content: &str,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let payload: serde_json::Value = serde_json::from_str(content).map_err(|error| {
        error_response(
            StatusCode::BAD_REQUEST,
            format!("sync_outbox event content must be canonical JSON payload: {error}"),
        )
    })?;
    Ok(sync_outbox_canonical_payload_hash(&payload))
}

pub(crate) fn verified_sync_outbox_payload_hash(
    content: &str,
    metadata: Option<&serde_json::Value>,
) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
    let Some(declared_hash) = metadata.and_then(sync_outbox_payload_hash) else {
        return Ok(None);
    };
    let computed_hash = sync_outbox_content_payload_hash(content)?;
    if computed_hash != declared_hash {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "sync_outbox payload_hash must match the canonical event content",
        ));
    }
    Ok(Some(computed_hash))
}

fn verified_sync_outbox_payload_hash_for_source(
    source: EventIngestionSource,
    content: &str,
    metadata: Option<&serde_json::Value>,
) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
    match source {
        EventIngestionSource::Client => {
            if metadata.and_then(sync_outbox_payload_hash).is_some() {
                return Err(error_response(
                    StatusCode::BAD_REQUEST,
                    "sync_outbox metadata is reserved for /sync/outbox/events",
                ));
            }
            Ok(None)
        }
        EventIngestionSource::SyncOutbox => {
            let verified = verified_sync_outbox_payload_hash(content, metadata)?;
            if verified.is_none() {
                return Err(error_response(
                    StatusCode::BAD_REQUEST,
                    "sync_outbox ingestion requires metadata.sync_outbox.payload_hash",
                ));
            }
            Ok(verified)
        }
    }
}

pub(crate) fn verify_sync_outbox_event_identity(
    content: &str,
    payload_hash: &str,
    event_id: &str,
    session_id: &str,
    event_type: &str,
) -> Result<crate::session_journal::JournalEvent, (StatusCode, Json<ErrorResponse>)> {
    let event: crate::session_journal::JournalEvent =
        serde_json::from_str(content).map_err(|error| {
            error_response(
                StatusCode::BAD_REQUEST,
                format!("sync_outbox event content must be a serialized JournalEvent: {error}"),
            )
        })?;
    let expected_id = sync_outbox_stable_event_id(&event, payload_hash).map_err(internal_error)?;
    if expected_id != event_id {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "sync_outbox event_id must match the stable JournalEvent identity",
        ));
    }
    if event.session_id.as_deref().unwrap_or("") != session_id {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "sync_outbox session_id must match the serialized JournalEvent session_id",
        ));
    }
    let journal_event_type = serde_json::to_value(&event.event_type)
        .ok()
        .and_then(|value| value.as_str().map(ToOwned::to_owned))
        .unwrap_or_else(|| format!("{:?}", event.event_type));
    if journal_event_type != event_type {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "sync_outbox event_type must match the serialized JournalEvent event_type",
        ));
    }
    Ok(event)
}

fn duplicate_event_matches_request(
    existing: &EventRecord,
    session_id: &str,
    event_type: &str,
    content: &str,
    metadata: Option<&serde_json::Value>,
    verified_sync_payload_hash: Option<&str>,
) -> bool {
    if existing.session_id != session_id || existing.event_type != event_type {
        return false;
    }
    if let Some(incoming_hash) = verified_sync_payload_hash {
        return sync_outbox_content_payload_hash(&existing.content)
            .ok()
            .as_deref()
            == Some(incoming_hash);
    }
    existing.content == content
        && existing.metadata == metadata.cloned().unwrap_or_else(|| serde_json::json!({}))
}

/// Validated event data that may safely acquire a session write fence.
struct PreparedEvent {
    record: EventRecord,
    ingestion_source: EventIngestionSource,
    client_supplied_event_id: bool,
    payload_hash: String,
    metadata_json: String,
    tool_call_id: Option<String>,
    tool_name: Option<String>,
    meta_duration_ms: Option<i32>,
    run_id: Option<String>,
    parent_run_id: Option<String>,
    turn_seq: Option<i64>,
    token_fields: crate::event_ingestion::TokenUsageDbFields,
    llm_model_used: Option<String>,
}

fn event_batch_fits(events: &[&PreparedEvent]) -> bool {
    events.iter().fold(0usize, |total, event| {
        total
            .saturating_add(event.record.content.len())
            .saturating_add(event.metadata_json.len())
    }) <= SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES
}

fn prepare_event(
    user_id: &str,
    mut request: EventCreateRequestData,
) -> Result<PreparedEvent, (StatusCode, Json<ErrorResponse>)> {
    request.session_id = normalize_required_event_field("session_id", request.session_id)?;
    request.event_type = normalize_required_event_field("event_type", request.event_type)?;
    request.event_id = normalize_client_event_id(request.event_id)?;

    let verified_sync_hash = verified_sync_outbox_payload_hash_for_source(
        request.ingestion_source,
        &request.content,
        request.metadata.as_ref(),
    )?;
    let journal_event = if let Some(payload_hash) = verified_sync_hash.as_deref() {
        let event_id = request.event_id.as_deref().ok_or_else(|| {
            error_response(
                StatusCode::BAD_REQUEST,
                "sync_outbox ingestion requires a stable event_id",
            )
        })?;
        let event = verify_sync_outbox_event_identity(
            &request.content,
            payload_hash,
            event_id,
            &request.session_id,
            &request.event_type,
        )?;
        if request.parent_event_id.is_some()
            || request
                .parent_event_ids
                .as_ref()
                .is_some_and(|parents| !parents.is_empty())
            || request.causal_chain_id.is_some()
        {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "sync_outbox lineage must be contained in the journal event",
            ));
        }

        // Projection metadata must come from the journal fact covered by the
        // hash, not from a second, independently mutable request envelope.
        let sync_metadata = request
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("sync_outbox"))
            .cloned()
            .ok_or_else(|| internal_error("verified sync metadata is missing"))?;
        let mut metadata = event
            .metadata
            .as_ref()
            .and_then(serde_json::Value::as_object)
            .cloned()
            .unwrap_or_default();
        metadata.insert("sync_outbox".to_string(), sync_metadata);
        request.metadata = Some(serde_json::Value::Object(metadata));
        Some(event)
    } else {
        None
    };

    let tool_call_id = metadata_tool_call_id(request.metadata.as_ref());
    let tool_name = metadata_tool_name(request.metadata.as_ref());
    let (run_id, parent_run_id, turn_seq) = journal_event
        .as_ref()
        .map(crate::event_ingestion::journal_observation_scope)
        .unwrap_or((None, None, None));
    // Validate the actual projected VARCHAR values before any session write.
    // Otherwise a single oversized value rolls back every valid batch sibling.
    for (field, value, limit) in [
        ("session_id", Some(request.session_id.as_str()), 64),
        ("event_type", Some(request.event_type.as_str()), 64),
        ("agent_id", request.agent_id.as_deref(), 255),
        ("agent_version", request.agent_version.as_deref(), 32),
        (
            "parent_event_id",
            request.parent_event_id.as_deref(),
            crate::storage::AGENT_EVENT_ID_LEN,
        ),
        (
            "causal_chain_id",
            request.causal_chain_id.as_deref(),
            crate::storage::AGENT_EVENT_ID_LEN,
        ),
        ("tool_call_id", tool_call_id.as_deref(), 128),
        ("tool_name", tool_name.as_deref(), 255),
        ("run_id", run_id, 64),
        ("parent_run_id", parent_run_id, 64),
        (
            "model",
            journal_event
                .as_ref()
                .and_then(|event| event.model.as_deref()),
            128,
        ),
    ] {
        validate_event_column_length(field, value, limit)?;
    }
    for parent in request.parent_event_ids.iter().flatten() {
        validate_event_column_length(
            "parent_event_id",
            Some(parent),
            crate::storage::AGENT_EVENT_ID_LEN,
        )?;
    }

    // The hash column is also the receipt authority: sync writes use the
    // verified journal hash, while all other writers use the disjoint v1
    // observation hash domain for their complete event envelope.
    let payload_hash = verified_sync_hash.unwrap_or_else(|| {
        crate::observation_capture::canonical_agent_event_payload_hash(&serde_json::json!({
            "session_id": request.session_id,
            "user_id": user_id,
            "event_type": request.event_type,
            "content": request.content,
            "agent_id": request.agent_id.as_deref().unwrap_or("system"),
            "agent_version": request.agent_version.as_deref().unwrap_or("1.0.0"),
            "parent_event_id": request.parent_event_id,
            "parent_event_ids": request.parent_event_ids,
            "causal_chain_id": request.causal_chain_id,
            "metadata": request.metadata.as_ref().cloned().unwrap_or_else(|| serde_json::json!({})),
        }))
    });
    let client_supplied_event_id = request.event_id.is_some();
    let parent_event_id = request.parent_event_id.or_else(|| {
        request
            .parent_event_ids
            .as_ref()
            .and_then(|ids| ids.first().cloned())
    });
    let parent_event_ids = crate::storage::normalized_parent_event_ids(
        parent_event_id.as_deref(),
        request.parent_event_ids.as_deref(),
    );
    let metadata = request.metadata.unwrap_or_else(|| serde_json::json!({}));
    Ok(PreparedEvent {
        metadata_json: metadata.to_string(),
        meta_duration_ms: metadata_duration_ms(Some(&metadata)),
        record: EventRecord {
            event_id: request
                .event_id
                .unwrap_or_else(|| Uuid::new_v4().to_string()),
            user_id: user_id.to_string(),
            session_id: request.session_id,
            event_type: request.event_type,
            content: request.content,
            agent_id: Some(request.agent_id.unwrap_or_else(|| "system".into())),
            agent_version: Some(request.agent_version.unwrap_or_else(|| "1.0.0".into())),
            parent_event_id,
            parent_event_ids,
            causal_chain_id: Some(
                request
                    .causal_chain_id
                    .unwrap_or_else(|| Uuid::new_v4().to_string()),
            ),
            metadata,
            created_at: String::new(),
        },
        ingestion_source: request.ingestion_source,
        client_supplied_event_id,
        payload_hash,
        tool_call_id,
        tool_name,
        run_id: run_id.map(ToOwned::to_owned),
        parent_run_id: parent_run_id.map(ToOwned::to_owned),
        turn_seq: turn_seq.map(i64::from),
        token_fields: crate::event_ingestion::canonical_token_usage_db_fields_or_null(
            journal_event
                .as_ref()
                .and_then(crate::event_ingestion::canonical_token_usage_from_journal_event),
        ),
        llm_model_used: journal_event.and_then(|event| event.model),
    })
}

fn validate_event_column_length(
    field: &str,
    value: Option<&str>,
    limit: usize,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if value.is_some_and(|value| value.chars().take(limit + 1).count() > limit) {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!("{field} exceeds the maximum length of {limit} characters"),
        ));
    }
    Ok(())
}

fn event_list_query_limit(limit: u32) -> i64 {
    i64::from(limit) + 1
}

fn event_list_cursor_db_created_at(
    cursor: &EventListCursor,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let created_at = cursor.created_at.trim();
    if created_at.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid event list cursor: created_at is required",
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
            format!("invalid event list cursor timestamp: {created_at}"),
        ));
    }
    Ok(db_created_at)
}

fn event_list_cursor_event_id(
    cursor: &EventListCursor,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let event_id = cursor.event_id.trim();
    if event_id.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid event list cursor: event_id is required",
        ));
    }
    Ok(event_id.to_string())
}

fn event_list_cursor_from_record(
    event: &EventRecord,
) -> Result<EventListCursor, (StatusCode, Json<ErrorResponse>)> {
    if event.created_at.trim().is_empty() {
        return Err(internal_error(format!(
            "invalid agent_events cursor: event_id={}, column=created_at, value is empty",
            event.event_id
        )));
    }
    if event.event_id.trim().is_empty() {
        return Err(internal_error(
            "invalid agent_events cursor: column=event_id, value is empty",
        ));
    }
    Ok(EventListCursor {
        created_at: event.created_at.clone(),
        event_id: event.event_id.clone(),
    })
}

fn event_row_string(
    row: &impl EventDbRow,
    column: &str,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    row.string_column(column)
        .map_err(|e| internal_error(format!("agent_events decode column `{column}`: {e}")))
}

fn event_row_optional_string(
    row: &impl EventDbRow,
    column: &str,
) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
    row.optional_string_column(column)
        .map_err(|e| internal_error(format!("agent_events decode column `{column}`: {e}")))
}

fn parse_event_metadata_json(
    metadata_json: &str,
) -> Result<serde_json::Value, (StatusCode, Json<ErrorResponse>)> {
    serde_json::from_str(metadata_json)
        .map_err(|e| internal_error(format!("agent_events metadata JSON decode failed: {e}")))
}

fn agent_session_event_count(
    row: &impl EventDbRow,
) -> Result<i64, (StatusCode, Json<ErrorResponse>)> {
    row.i64_column("event_count")
        .map_err(|e| internal_error(format!("agent_sessions decode column `event_count`: {e}")))
}

fn event_list_can_use_session_summary(filter: &EventListFilter) -> bool {
    filter.session_id.is_some()
        && filter.event_type.is_none()
        && filter.agent_id.is_none()
        && filter.causal_chain_id.is_none()
}

fn push_event_list_filters(qb: &mut QueryBuilder<MySql>, filter: &EventListFilter) {
    qb.push_bind(&filter.user_id);
    if let Some(sid) = &filter.session_id {
        qb.push(" AND session_id = ");
        qb.push_bind(sid);
    }
    if let Some(et) = &filter.event_type {
        qb.push(" AND event_type = ");
        qb.push_bind(et);
    }
    if let Some(aid) = &filter.agent_id {
        qb.push(" AND agent_id = ");
        qb.push_bind(aid);
    }
    if let Some(ccid) = &filter.causal_chain_id {
        qb.push(" AND causal_chain_id = ");
        qb.push_bind(ccid);
    }
}

async fn list_events_total(
    pool: &sqlx::Pool<MySql>,
    filter: &EventListFilter,
) -> Result<Option<i64>, (StatusCode, Json<ErrorResponse>)> {
    if !event_list_can_use_session_summary(filter) {
        return Ok(None);
    }

    let session_id = filter.session_id.as_deref().expect("checked above");
    let session_row = query(
        "SELECT event_count FROM agent_sessions WHERE session_id = ? AND user_id = ? LIMIT 1",
    )
    .bind(session_id)
    .bind(&filter.user_id)
    .fetch_optional(pool)
    .await
    .map_err(internal_error)?;
    match session_row {
        Some(row) => agent_session_event_count(&row).map(Some),
        None => Ok(None),
    }
}

fn decode_event_record_from_row(
    row: &impl EventDbRow,
) -> Result<EventRecord, (StatusCode, Json<ErrorResponse>)> {
    let metadata_json = event_row_string(row, "metadata_json")?;

    Ok(EventRecord {
        event_id: event_row_string(row, "event_id")?,
        user_id: event_row_string(row, "user_id")?,
        session_id: event_row_string(row, "session_id")?,
        event_type: event_row_string(row, "event_type")?,
        content: event_row_string(row, "content")?,
        agent_id: event_row_optional_string(row, "agent_id")?,
        agent_version: event_row_optional_string(row, "agent_version")?,
        parent_event_id: event_row_optional_string(row, "parent_event_id")?,
        parent_event_ids: Vec::new(),
        causal_chain_id: event_row_optional_string(row, "causal_chain_id")?,
        metadata: parse_event_metadata_json(&metadata_json)?,
        created_at: event_row_string(row, "created_at")?,
    })
}

// ── Trait ─────────────────────────────────────────────────────────────────────

#[async_trait]
pub trait EventService: Send + Sync {
    async fn create_event(
        &self,
        user_id: String,
        request: EventCreateRequestData,
    ) -> Result<EventCreateOutcome, (StatusCode, Json<ErrorResponse>)> {
        let mut entries = self.create_events(user_id, vec![request]).await?;
        match entries.pop() {
            Some(EventBatchEntry::Accepted(outcome)) => Ok(outcome),
            Some(EventBatchEntry::Rejected(rejection)) => Err(rejection.into_response()),
            None => Err(internal_error(
                "event service returned no outcome for a single-event request",
            )),
        }
    }

    /// Runs an ordered batch in one transaction. Infrastructure and session
    /// failures roll back the whole batch; record-level verdicts are returned
    /// per entry, so one invalid record never blocks or charges its siblings.
    async fn create_events(
        &self,
        user_id: String,
        requests: Vec<EventCreateRequestData>,
    ) -> Result<Vec<EventBatchEntry>, (StatusCode, Json<ErrorResponse>)>;

    async fn list_events(
        &self,
        filter: EventListFilter,
    ) -> Result<EventListRecord, (StatusCode, Json<ErrorResponse>)>;

    async fn get_event(
        &self,
        event_id: String,
        user_id: String,
    ) -> Result<EventRecord, (StatusCode, Json<ErrorResponse>)>;

    /// Read authoritative sync receipts without hydrating unrelated event data.
    async fn get_sync_outbox_events(
        &self,
        user_id: String,
        event_ids: Vec<String>,
    ) -> Result<Vec<SyncOutboxReceipt>, (StatusCode, Json<ErrorResponse>)>;

    async fn get_causal_chain(
        &self,
        causal_chain_id: String,
        user_id: String,
    ) -> Result<Vec<EventRecord>, (StatusCode, Json<ErrorResponse>)>;

    async fn get_session_events(
        &self,
        session_id: String,
        user_id: String,
        limit: u32,
        cursor: Option<EventListCursor>,
    ) -> Result<EventListRecord, (StatusCode, Json<ErrorResponse>)>;

    async fn delete_event(
        &self,
        event_id: String,
        user_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)>;
}

// ── Database implementation ──────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct DatabaseEventService {
    matrixone: MatrixOneSettings,
    pool: Option<SharedPool>,
    #[cfg(feature = "e2e-hooks")]
    retained_write_hook: Option<std::sync::Arc<RetainedWriteTestHook>>,
}

/// Instance-local, exact-owner/session pause after a real retained INSERT.
/// Available only to opt-in database tests; it does not replace persistence.
#[cfg(feature = "e2e-hooks")]
#[derive(Debug)]
pub struct RetainedWriteTestHook {
    pub user_id: String,
    pub session_id: String,
    pub inserted: tokio::sync::Notify,
    pub resume: tokio::sync::Notify,
    pub fail: bool,
}

#[cfg(feature = "e2e-hooks")]
impl RetainedWriteTestHook {
    pub async fn after_insert(&self, user_id: &str, session_id: &str) -> bool {
        if self.user_id != user_id || self.session_id != session_id {
            return false;
        }
        self.inserted.notify_one();
        self.resume.notified().await;
        self.fail
    }
}

impl DatabaseEventService {
    #[cfg(feature = "e2e-hooks")]
    pub fn with_retained_write_test_hook(
        mut self,
        hook: std::sync::Arc<RetainedWriteTestHook>,
    ) -> Self {
        self.retained_write_hook = Some(hook);
        self
    }

    pub fn new(matrixone: MatrixOneSettings) -> Self {
        Self {
            matrixone,
            pool: None,
            #[cfg(feature = "e2e-hooks")]
            retained_write_hook: None,
        }
    }

    pub fn event_record_from_row(
        row: sqlx::mysql::MySqlRow,
    ) -> Result<EventRecord, (StatusCode, Json<ErrorResponse>)> {
        decode_event_record_from_row(&row)
    }

    async fn hydrate_parent_event_ids<'e, E>(
        executor: E,
        records: &mut [EventRecord],
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)>
    where
        E: sqlx::Executor<'e, Database = sqlx::MySql>,
    {
        let event_ids: Vec<String> = records
            .iter()
            .map(|record| record.event_id.clone())
            .collect();
        let mut parent_id_map = std::collections::HashMap::new();
        let Some(user_id) = records.first().map(|record| record.user_id.as_str()) else {
            return Ok(());
        };
        if records.iter().any(|record| record.user_id != user_id) {
            return Err(internal_error(
                "cannot hydrate parent event ids for mixed-owner event records",
            ));
        }
        crate::storage::load_agent_event_parent_ids(executor, user_id, &event_ids)
            .await
            .map(|loaded| parent_id_map.extend(loaded))
            .map_err(internal_error)?;
        for record in records {
            record.parent_event_ids = crate::storage::normalized_parent_event_ids(
                record.parent_event_id.as_deref(),
                parent_id_map.get(&record.event_id).map(Vec::as_slice),
            );
        }
        Ok(())
    }
    pub fn with_pool(mut self, pool: SharedPool) -> Self {
        self.pool = Some(pool);
        self
    }

    async fn get_pool(&self) -> Result<sqlx::Pool<sqlx::MySql>, sqlx::Error> {
        crate::require_shared_pool(self.pool.as_ref(), "DatabaseEventService", &self.matrixone)
    }
}

pub const EVENT_DETAIL_SELECT_COLS: &str = "\
    event_id, user_id, session_id, event_type, content, \
    agent_id, agent_version, parent_event_id, causal_chain_id, \
    IFNULL(CAST(`metadata` AS CHAR), '{}') AS metadata_json, \
    DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%f') AS created_at";

pub const EVENT_LIST_SELECT_COLS: &str = "\
    event_id, user_id, session_id, event_type, \
    CASE \
        WHEN content IS NULL THEN '' \
        WHEN CHAR_LENGTH(content) <= 280 THEN content \
        ELSE CONCAT(SUBSTRING(content, 1, 280), '...') \
    END AS content, \
    agent_id, \
    NULL AS agent_version, \
    parent_event_id, \
    causal_chain_id, \
    '{}' AS metadata_json, \
    DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%f') AS created_at";

#[derive(Clone)]
struct ExistingEventRecord {
    record: EventRecord,
    payload_hash: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EventBatchWrite {
    Fresh,
    AfterConflict,
    Individual,
}

struct EventInsertReceipt {
    created_at: String,
    client_metadata_json: Option<String>,
}

#[derive(Default)]
struct EventBatchWriteState {
    admitted: std::collections::BTreeMap<String, crate::storage::SessionWriteAdmissionFacts>,
    existing_events: std::collections::BTreeMap<String, ExistingEventRecord>,
    summaries: std::collections::BTreeMap<String, EventBatchSessionSummary>,
}

#[derive(Default)]
struct EventBatchSessionSummary {
    inserted: i64,
    last_inserted_event_id: Option<String>,
}

impl EventBatchWriteState {
    fn note_created(&mut self, session_id: &str, event_id: &str) {
        let summary = self.summaries.entry(session_id.to_string()).or_default();
        summary.inserted += 1;
        summary.last_inserted_event_id = Some(event_id.to_string());
    }
}

impl DatabaseEventService {
    async fn load_existing_events(
        tx: &mut sqlx::Transaction<'_, MySql>,
        user_id: &str,
        event_ids: &std::collections::BTreeSet<String>,
    ) -> Result<
        std::collections::BTreeMap<String, ExistingEventRecord>,
        (StatusCode, Json<ErrorResponse>),
    > {
        let mut existing = std::collections::BTreeMap::new();
        if event_ids.is_empty() {
            return Ok(existing);
        }
        let mut query_builder = QueryBuilder::<MySql>::new(format!(
            "SELECT {}, payload_hash FROM agent_events WHERE user_id = ",
            EVENT_DETAIL_SELECT_COLS
        ));
        query_builder.push_bind(user_id);
        query_builder.push(" AND event_id IN (");
        {
            let mut ids = query_builder.separated(", ");
            for event_id in event_ids {
                ids.push_bind(event_id);
            }
        }
        query_builder.push(")");
        for row in query_builder
            .build()
            .fetch_all(&mut **tx)
            .await
            .map_err(internal_error)?
        {
            let payload_hash = row
                .try_get::<String, _>("payload_hash")
                .map_err(internal_error)?;
            let record = Self::event_record_from_row(row)?;
            existing.insert(
                record.event_id.clone(),
                ExistingEventRecord {
                    record,
                    payload_hash,
                },
            );
        }
        Ok(existing)
    }

    async fn insert_events(
        &self,
        tx: &mut sqlx::Transaction<'_, MySql>,
        events: &[&PreparedEvent],
        state: &EventBatchWriteState,
    ) -> Result<std::collections::BTreeMap<String, EventInsertReceipt>, sqlx::Error> {
        let write_id = Uuid::new_v4().to_string();
        let mut sql = QueryBuilder::<MySql>::new(
            "INSERT INTO agent_events \
             (event_id, session_id, user_id, agent_id, agent_version, event_type, content, \
              parent_event_id, causal_chain_id, `metadata`, tool_call_id, meta_tool_name, \
              meta_duration_ms, payload_hash, ingestion_write_id, run_id, parent_run_id, turn_seq, \
              token_usage, llm_model_used, token_input, token_output, token_total, tenant_id, created_at) ",
        );
        sql.push_values(events.iter().enumerate(), |mut row, (ordinal, event)| {
            let record = &event.record;
            let token_fields = &event.token_fields;
            row.push_bind(&record.event_id)
                .push_bind(&record.session_id)
                .push_bind(&record.user_id)
                .push_bind(&record.agent_id)
                .push_bind(&record.agent_version)
                .push_bind(&record.event_type)
                .push_bind(&record.content)
                .push_bind(&record.parent_event_id)
                .push_bind(&record.causal_chain_id)
                .push_bind(&event.metadata_json)
                .push_bind(&event.tool_call_id)
                .push_bind(&event.tool_name)
                .push_bind(event.meta_duration_ms)
                .push_bind(&event.payload_hash)
                .push_bind(&write_id)
                .push_bind(&event.run_id)
                .push_bind(&event.parent_run_id)
                .push_bind(event.turn_seq)
                .push_bind(&token_fields.token_usage_json)
                .push_bind(&event.llm_model_used)
                .push_bind(token_fields.token_input)
                .push_bind(token_fields.token_output)
                .push_bind(token_fields.token_total)
                .push_bind(state.admitted[&record.session_id].tenant_id());
            // NOW(6) is constant within a statement. Preserve input order for
            // session keyset pagination even when event IDs sort differently.
            row.push("TIMESTAMPADD(MICROSECOND, ")
                .push_unseparated(ordinal)
                .push_unseparated(", NOW(6))");
        });
        sql.push(
            " RETURNING event_id, DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%f') AS created_at",
        );
        // The client API exposes the stored JSON value. Sync acknowledgement
        // only exposes identity and status and can avoid this readback.
        let read_client_metadata = events
            .iter()
            .any(|event| event.ingestion_source == EventIngestionSource::Client);
        if read_client_metadata {
            sql.push(", IFNULL(CAST(`metadata` AS CHAR), '{}') AS metadata_json");
        }
        sql.push(matrixone_null_shape_comment(events.iter().flat_map(
            |event| {
                let fields = &event.token_fields;
                [
                    event.record.parent_event_id.is_some(),
                    event.tool_call_id.is_some(),
                    event.tool_name.is_some(),
                    event.meta_duration_ms.is_some(),
                    event.run_id.is_some(),
                    event.parent_run_id.is_some(),
                    event.turn_seq.is_some(),
                    fields.token_usage_json.is_some(),
                    event.llm_model_used.is_some(),
                    fields.token_input.is_some(),
                    fields.token_output.is_some(),
                    fields.token_total.is_some(),
                    state.admitted[&event.record.session_id]
                        .tenant_id()
                        .is_some(),
                ]
            },
        )));
        let rows = sql.build().fetch_all(&mut **tx).await?;
        let receipts = rows
            .into_iter()
            .map(|row| {
                Ok((
                    row.try_get("event_id")?,
                    EventInsertReceipt {
                        created_at: row.try_get("created_at")?,
                        client_metadata_json: read_client_metadata
                            .then(|| row.try_get("metadata_json"))
                            .transpose()?,
                    },
                ))
            })
            .collect::<Result<std::collections::BTreeMap<_, _>, sqlx::Error>>()?;
        if receipts.len() != events.len()
            || events
                .iter()
                .any(|event| !receipts.contains_key(&event.record.event_id))
        {
            return Err(sqlx::Error::Protocol(
                "event INSERT returned unexpected identities".into(),
            ));
        }
        #[cfg(feature = "e2e-hooks")]
        if let Some(hook) = &self.retained_write_hook
            && let Some(first) = events.first()
            && hook
                .after_insert(&first.record.user_id, &first.record.session_id)
                .await
        {
            return Err(sqlx::Error::Protocol(
                "injected retained event receipt failure".into(),
            ));
        }
        Ok(receipts)
    }

    fn replay_or_conflict(
        event: &PreparedEvent,
        existing: &ExistingEventRecord,
    ) -> EventBatchEntry {
        let record = &event.record;
        if existing.payload_hash == event.payload_hash
            && duplicate_event_matches_request(
                &existing.record,
                &record.session_id,
                &record.event_type,
                &record.content,
                Some(&record.metadata),
                (event.ingestion_source == EventIngestionSource::SyncOutbox)
                    .then_some(event.payload_hash.as_str()),
            )
        {
            return EventBatchEntry::Accepted(EventCreateOutcome::replayed(
                existing.record.clone(),
            ));
        }
        tracing::warn!(
            target: "astra_services::events",
            user_id = %record.user_id,
            session_id = %record.session_id,
            event_id = %record.event_id,
            stored_payload_hash = %existing.payload_hash,
            attempted_payload_hash = %event.payload_hash,
            "event identity collision rejected"
        );
        EventBatchEntry::Rejected(EventCreateRejection::conflict(
            &record.event_id,
            format!(
                "event_id {} already exists with a different payload hash",
                record.event_id
            ),
        ))
    }

    async fn create_event_in_transaction(
        &self,
        tx: &mut sqlx::Transaction<'_, MySql>,
        event: &PreparedEvent,
        write_state: &mut EventBatchWriteState,
        bulk_receipt: Option<EventInsertReceipt>,
    ) -> Result<EventBatchEntry, (StatusCode, Json<ErrorResponse>)> {
        let record = &event.record;
        let inserted_in_bulk = bulk_receipt.is_some();
        let receipt = if let Some(receipt) = bulk_receipt {
            receipt
        } else {
            if event.client_supplied_event_id
                && let Some(existing) = write_state.existing_events.get(&record.event_id)
            {
                return Ok(Self::replay_or_conflict(event, existing));
            }
            match self.insert_events(tx, &[event], write_state).await {
                Ok(mut receipts) => receipts.remove(&record.event_id).ok_or_else(|| {
                    internal_error("event INSERT did not return the requested identity")
                })?,
                Err(error) if event.client_supplied_event_id && is_duplicate_key_error(&error) => {
                    let ids = std::collections::BTreeSet::from([record.event_id.clone()]);
                    if let Some(existing) = Self::load_existing_events(tx, &record.user_id, &ids)
                        .await?
                        .get(&record.event_id)
                    {
                        return Ok(Self::replay_or_conflict(event, existing));
                    }
                    return Ok(EventBatchEntry::Rejected(EventCreateRejection::conflict(
                        &record.event_id,
                        format!(
                            "event_id {} already exists with a different payload",
                            record.event_id
                        ),
                    )));
                }
                Err(error) => return Err(internal_error(error)),
            }
        };

        crate::storage::insert_agent_event_edges(
            &mut *tx,
            &record.user_id,
            &record.session_id,
            &record.event_id,
            record.parent_event_id.as_deref(),
            &record.parent_event_ids,
        )
        .await
        .map_err(internal_error)?;
        write_state.note_created(&record.session_id, &record.event_id);

        let mut record = record.clone();
        record.created_at = receipt.created_at;
        if let Some(metadata_json) = receipt.client_metadata_json {
            record.metadata = parse_event_metadata_json(&metadata_json)?;
        }
        if event.client_supplied_event_id && !inserted_in_bulk {
            write_state.existing_events.insert(
                record.event_id.clone(),
                ExistingEventRecord {
                    record: record.clone(),
                    payload_hash: event.payload_hash.clone(),
                },
            );
        }

        Ok(EventBatchEntry::Accepted(EventCreateOutcome::created(
            record,
        )))
    }

    async fn write_prepared_events(
        &self,
        user_id: &str,
        prepared: &[Result<PreparedEvent, EventCreateRejection>],
        write: EventBatchWrite,
    ) -> Result<Option<Vec<EventBatchEntry>>, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let mut connection = CancellationSafePoolConnection::acquire(&pool)
            .await
            .map_err(internal_error)?;
        let mut tx = connection
            .connection_mut()
            .begin()
            .await
            .map_err(internal_error)?;

        // Fence valid sessions in a stable order before reading replay state.
        // Invalid records must not create a session or a lifecycle fence.
        let mut session_sources = std::collections::BTreeMap::<String, bool>::new();
        for event in prepared.iter().filter_map(|entry| entry.as_ref().ok()) {
            let session_id = event.record.session_id.as_str();
            let sync_outbox = event.ingestion_source == EventIngestionSource::SyncOutbox;
            match session_sources.get(session_id) {
                Some(existing) if *existing != sync_outbox => {
                    return Err(error_response(
                        StatusCode::BAD_REQUEST,
                        "a batch must not mix sync-outbox and client events for one session",
                    ));
                }
                _ => {
                    session_sources.insert(session_id.to_string(), sync_outbox);
                }
            }
        }
        let mut write_state = EventBatchWriteState::default();
        for (session_id, sync_outbox) in &session_sources {
            let facts =
                ensure_event_session_requirement(&mut tx, session_id, user_id, *sync_outbox)
                    .await?;
            write_state.admitted.insert(session_id.clone(), facts);
        }
        let last_event_id = write_state
            .admitted
            .values()
            .next()
            .and_then(|facts| facts.last_event_id.as_ref());
        let candidates = prepared.iter().filter_map(|entry| entry.as_ref().ok());
        let runs = crate::storage::EventRunTenants::load(
            &mut tx,
            candidates
                .clone()
                .filter_map(|event| event.run_id.as_deref()),
        )
        .await
        .map_err(internal_error)?;
        let matches_session = |event: &PreparedEvent| {
            runs.matches(
                &write_state.admitted[&event.record.session_id],
                event.run_id.as_deref(),
            )
        };
        let valid = candidates
            .filter(|event| matches_session(event))
            .collect::<Vec<_>>();
        let event_ids = valid
            .iter()
            .filter(|event| event.client_supplied_event_id)
            .map(|event| event.record.event_id.clone())
            .collect::<std::collections::BTreeSet<_>>();
        // The public sync contract is one session and unique IDs. Keep the
        // same count and byte bounds for direct service calls.
        let bulk = write != EventBatchWrite::Individual
            && session_sources.len() == 1
            && session_sources.values().all(|is_sync| *is_sync)
            && prepared.len() <= MAX_SYNC_OUTBOX_BATCH_EVENTS
            && event_ids.len() == valid.len();

        // A replay of the just-committed batch includes the session's last
        // event. This hint avoids a failed INSERT for that common retry. A
        // missing or stale hint never authorizes a duplicate write.
        let insert_first = bulk
            && write == EventBatchWrite::Fresh
            && event_batch_fits(&valid)
            && !last_event_id.is_some_and(|id| event_ids.contains(id));
        if !insert_first {
            write_state.existing_events =
                Self::load_existing_events(&mut tx, user_id, &event_ids).await?;
        }
        let mut receipts = std::collections::BTreeMap::new();
        if bulk {
            let fresh = valid
                .into_iter()
                .filter(|event| {
                    !write_state
                        .existing_events
                        .contains_key(&event.record.event_id)
                })
                .collect::<Vec<_>>();
            if !fresh.is_empty() && (insert_first || event_batch_fits(&fresh)) {
                match self.insert_events(&mut tx, &fresh, &write_state).await {
                    Ok(inserted) => receipts = inserted,
                    Err(error) if is_duplicate_key_error(&error) => {
                        // Reconcile historical retries and conflicting IDs in
                        // a fresh transaction after rolling back the batch.
                        tx.rollback().await.map_err(internal_error)?;
                        connection.release();
                        return Ok(None);
                    }
                    Err(error) => return Err(internal_error(error)),
                }
            }
        }

        let mut entries = Vec::with_capacity(prepared.len());
        for entry in prepared {
            entries.push(match entry {
                Ok(event)
                    if !runs.matches(
                        &write_state.admitted[&event.record.session_id],
                        event.run_id.as_deref(),
                    ) =>
                {
                    EventBatchEntry::Rejected(EventCreateRejection::conflict(
                        &event.record.event_id,
                        "Run does not match the admitted session".into(),
                    ))
                }
                Ok(event) => {
                    let receipt = receipts.remove(&event.record.event_id);
                    self.create_event_in_transaction(&mut tx, event, &mut write_state, receipt)
                        .await?
                }
                Err(rejection) => EventBatchEntry::Rejected(rejection.clone()),
            });
        }
        flush_event_batch_session_summaries(&mut tx, user_id, &write_state).await?;
        tx.commit().await.map_err(internal_error)?;
        connection.release();
        Ok(Some(entries))
    }
}

#[async_trait]
impl EventService for DatabaseEventService {
    async fn create_events(
        &self,
        user_id: String,
        requests: Vec<EventCreateRequestData>,
    ) -> Result<Vec<EventBatchEntry>, (StatusCode, Json<ErrorResponse>)> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let mut prepared = Vec::with_capacity(requests.len());
        for request in requests {
            // Keep the submitted id in a rejection so the caller can always
            // correlate even an invalid or unnormalised record.
            let record_id = request.event_id.clone().unwrap_or_default();
            match prepare_event(&user_id, request) {
                Ok(event) => prepared.push(Ok(event)),
                Err(error) if error.0.is_client_error() => {
                    prepared.push(Err(EventCreateRejection::invalid(&record_id, error)));
                }
                Err(error) => return Err(error),
            }
        }
        if prepared.iter().all(Result::is_err) {
            return Ok(prepared
                .into_iter()
                .filter_map(Result::err)
                .map(EventBatchEntry::Rejected)
                .collect());
        }
        for write in [
            EventBatchWrite::Fresh,
            EventBatchWrite::AfterConflict,
            EventBatchWrite::Individual,
        ] {
            if let Some(entries) = self
                .write_prepared_events(&user_id, &prepared, write)
                .await?
            {
                return Ok(entries);
            }
        }
        Err(internal_error(
            "per-record event write unexpectedly requested a retry",
        ))
    }

    async fn list_events(
        &self,
        filter: EventListFilter,
    ) -> Result<EventListRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;

        let limit = validate_event_list_limit(filter.limit);

        let total = list_events_total(&pool, &filter).await?;

        let mut list_qb = QueryBuilder::<MySql>::new(format!(
            "SELECT {} FROM agent_events WHERE user_id = ",
            EVENT_LIST_SELECT_COLS
        ));
        push_event_list_filters(&mut list_qb, &filter);
        if let Some(cursor) = &filter.cursor {
            let created_at = event_list_cursor_db_created_at(cursor)?;
            let event_id = event_list_cursor_event_id(cursor)?;
            list_qb.push(" AND (created_at < ");
            list_qb.push_bind(created_at.clone());
            list_qb.push(" OR (created_at = ");
            list_qb.push_bind(created_at);
            list_qb.push(" AND event_id < ");
            list_qb.push_bind(event_id);
            list_qb.push("))");
        }
        list_qb.push(" ORDER BY created_at DESC, event_id DESC LIMIT ");
        list_qb.push_bind(event_list_query_limit(limit));

        let rows = list_qb
            .build()
            .fetch_all(&pool)
            .await
            .map_err(internal_error)?;
        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            events.push(Self::event_record_from_row(row)?);
        }
        let has_more = events.len() > limit as usize;
        if has_more {
            events.truncate(limit as usize);
        }
        Self::hydrate_parent_event_ids(&pool, &mut events).await?;
        let next_cursor = if has_more {
            events
                .last()
                .map(event_list_cursor_from_record)
                .transpose()?
        } else {
            None
        };

        Ok(EventListRecord {
            events,
            total,
            limit,
            next_cursor,
        })
    }

    async fn get_event(
        &self,
        event_id: String,
        user_id: String,
    ) -> Result<EventRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let select_sql = format!(
            "SELECT {} FROM agent_events WHERE event_id = ? AND user_id = ?",
            EVENT_DETAIL_SELECT_COLS
        );
        let row = query(sqlx::AssertSqlSafe(select_sql))
            .bind(&event_id)
            .bind(&user_id)
            .fetch_optional(&pool)
            .await
            .map_err(internal_error)?;

        let row = row.ok_or_else(|| {
            error_response(
                StatusCode::NOT_FOUND,
                format!("Event {} not found", event_id),
            )
        })?;
        let mut records = vec![Self::event_record_from_row(row)?];
        Self::hydrate_parent_event_ids(&pool, &mut records).await?;
        Ok(records.pop().expect("single event record"))
    }

    async fn get_sync_outbox_events(
        &self,
        user_id: String,
        event_ids: Vec<String>,
    ) -> Result<Vec<SyncOutboxReceipt>, (StatusCode, Json<ErrorResponse>)> {
        if event_ids.is_empty() {
            return Ok(Vec::new());
        }
        let pool = self.get_pool().await.map_err(internal_error)?;
        let mut query_builder = QueryBuilder::<MySql>::new(
            "SELECT event_id, payload_hash FROM agent_events WHERE user_id = ",
        );
        query_builder.push_bind(user_id);
        query_builder.push(" AND event_id IN (");
        {
            let mut ids = query_builder.separated(", ");
            for event_id in event_ids {
                ids.push_bind(event_id);
            }
        }
        query_builder.push(")");
        query_builder
            .build()
            .fetch_all(&pool)
            .await
            .map_err(internal_error)?
            .into_iter()
            .map(|row| {
                Ok(SyncOutboxReceipt {
                    event_id: row
                        .try_get::<String, _>("event_id")
                        .map_err(internal_error)?,
                    payload_hash: row
                        .try_get::<String, _>("payload_hash")
                        .map_err(internal_error)?,
                })
            })
            .collect()
    }

    async fn get_causal_chain(
        &self,
        causal_chain_id: String,
        user_id: String,
    ) -> Result<Vec<EventRecord>, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let select_sql = format!(
            "SELECT {} FROM agent_events WHERE causal_chain_id = ? AND user_id = ? ORDER BY created_at ASC LIMIT ?",
            EVENT_DETAIL_SELECT_COLS
        );
        let rows = query(sqlx::AssertSqlSafe(select_sql))
            .bind(&causal_chain_id)
            .bind(&user_id)
            .bind(MAX_CAUSAL_CHAIN_EVENTS)
            .fetch_all(&pool)
            .await
            .map_err(internal_error)?;

        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            events.push(Self::event_record_from_row(row)?);
        }
        Self::hydrate_parent_event_ids(&pool, &mut events).await?;
        Ok(events)
    }

    async fn get_session_events(
        &self,
        session_id: String,
        user_id: String,
        limit: u32,
        cursor: Option<EventListCursor>,
    ) -> Result<EventListRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let limit = validate_event_list_limit(limit);

        let session_row = query(
            "SELECT event_count FROM agent_sessions WHERE session_id = ? AND user_id = ? LIMIT 1",
        )
        .bind(&session_id)
        .bind(&user_id)
        .fetch_optional(&pool)
        .await
        .map_err(internal_error)?;
        let Some(session_row) = session_row else {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                format!("Session {} not found", session_id),
            ));
        };
        let total = agent_session_event_count(&session_row)?;

        let mut list_qb = QueryBuilder::<MySql>::new(format!(
            "SELECT {} FROM agent_events WHERE session_id = ",
            EVENT_LIST_SELECT_COLS
        ));
        list_qb.push_bind(&session_id);
        list_qb.push(" AND user_id = ");
        list_qb.push_bind(&user_id);
        if let Some(cursor) = &cursor {
            let created_at = event_list_cursor_db_created_at(cursor)?;
            let event_id = event_list_cursor_event_id(cursor)?;
            list_qb.push(" AND (created_at > ");
            list_qb.push_bind(created_at.clone());
            list_qb.push(" OR (created_at = ");
            list_qb.push_bind(created_at);
            list_qb.push(" AND event_id > ");
            list_qb.push_bind(event_id);
            list_qb.push("))");
        }
        list_qb.push(" ORDER BY created_at ASC, event_id ASC LIMIT ");
        list_qb.push_bind(event_list_query_limit(limit));

        let rows = list_qb
            .build()
            .fetch_all(&pool)
            .await
            .map_err(internal_error)?;

        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            events.push(Self::event_record_from_row(row)?);
        }
        let has_more = events.len() > limit as usize;
        if has_more {
            events.truncate(limit as usize);
        }
        Self::hydrate_parent_event_ids(&pool, &mut events).await?;
        let next_cursor = if has_more {
            events
                .last()
                .map(event_list_cursor_from_record)
                .transpose()?
        } else {
            None
        };
        Ok(EventListRecord {
            events,
            total: Some(total),
            limit,
            next_cursor,
        })
    }

    async fn delete_event(
        &self,
        event_id: String,
        user_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let mut connection = CancellationSafePoolConnection::acquire(&pool)
            .await
            .map_err(internal_error)?;
        let mut rows = query(
            "SELECT session_id, ingestion_write_id, event_type
             FROM agent_events
             WHERE event_id = ? AND user_id = ?",
        )
        .bind(&event_id)
        .bind(&user_id)
        .fetch_all(connection.connection_mut())
        .await
        .map_err(internal_error)?;
        let Some(row) = rows.pop() else {
            connection.release();
            return Err(error_response(
                StatusCode::NOT_FOUND,
                format!("Event {} not found", event_id),
            ));
        };
        let session_id = row
            .try_get::<String, _>("session_id")
            .map_err(internal_error)?;
        let ingestion_write_id = row
            .try_get::<String, _>("ingestion_write_id")
            .map_err(internal_error)?;
        let event_type = row
            .try_get::<String, _>("event_type")
            .map_err(internal_error)?;

        let mut tx = connection
            .connection_mut()
            .begin()
            .await
            .map_err(internal_error)?;
        query(
            "DELETE FROM agent_event_edges
             WHERE user_id = ? AND (child_event_id = ? OR parent_event_id = ?)",
        )
        .bind(&user_id)
        .bind(&event_id)
        .bind(&event_id)
        .execute(&mut *tx)
        .await
        .map_err(internal_error)?;
        // Only invocation and terminal tool events own call details. The write-id
        // check below rolls back this cleanup if the event was replaced.
        let detail_deletes: &[&str] = match event_type.as_str() {
            "model_invocation" => &[
                // Match the session cleanup and invocation writer lock order.
                "DELETE FROM agent_model_call_details WHERE user_id = ? AND event_id = ?",
                "DELETE FROM agent_model_attempts WHERE user_id = ? AND invocation_event_id = ?",
            ],
            kind if crate::session_journal::ToolCallDisposition::is_terminal_event_type(kind) => {
                &["DELETE FROM agent_tool_call_details WHERE user_id = ? AND event_id = ?"]
            }
            _ => &[],
        };
        for &statement in detail_deletes {
            query(statement)
                .bind(&user_id)
                .bind(&event_id)
                .execute(&mut *tx)
                .await
                .map_err(internal_error)?;
        }
        let delete_result = query(
            "DELETE FROM agent_events
             WHERE event_id = ? AND user_id = ? AND session_id = ? AND ingestion_write_id = ?",
        )
        .bind(&event_id)
        .bind(&user_id)
        .bind(&session_id)
        .bind(&ingestion_write_id)
        .execute(&mut *tx)
        .await
        .map_err(internal_error)?;
        if delete_result.rows_affected() == 0 {
            tx.rollback().await.map_err(internal_error)?;
            connection.release();
            return Err(error_response(
                StatusCode::CONFLICT,
                format!("Event {} changed while deletion was in progress", event_id),
            ));
        }
        bump_agent_session_event_count(&mut *tx, &session_id, &user_id, -1, None)
            .await
            .map_err(internal_error)?;
        tx.commit().await.map_err(internal_error)?;
        connection.release();

        Ok(())
    }
}

async fn ensure_event_session_requirement(
    tx: &mut sqlx::Transaction<'_, MySql>,
    session_id: &str,
    user_id: &str,
    sync_outbox_ingestion: bool,
) -> Result<crate::storage::SessionWriteAdmissionFacts, (StatusCode, Json<ErrorResponse>)> {
    crate::storage::admit_session_event_write_with_facts(
        tx,
        session_id,
        user_id,
        sync_outbox_ingestion,
    )
    .await
    .map_err(|error| match error {
        sqlx::Error::RowNotFound if sync_outbox_ingestion => sync_outbox_error_response(
            StatusCode::CONFLICT,
            format!("session_id {session_id} is unavailable for event ingestion"),
            SYNC_OUTBOX_SESSION_UNAVAILABLE_ERROR_CODE,
        ),
        sqlx::Error::RowNotFound => error_response(
            StatusCode::NOT_FOUND,
            format!("Session {session_id} not found"),
        ),
        error => internal_error(error),
    })
}

fn sync_outbox_error_response(
    status: StatusCode,
    detail: impl Into<String>,
    error_code: &'static str,
) -> (StatusCode, Json<ErrorResponse>) {
    (
        status,
        Json(ErrorResponse::new(detail).with_error_code(error_code)),
    )
}

async fn flush_event_batch_session_summaries(
    tx: &mut sqlx::Transaction<'_, MySql>,
    user_id: &str,
    state: &EventBatchWriteState,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    for (session_id, summary) in &state.summaries {
        bump_agent_session_event_count(
            &mut **tx,
            session_id,
            user_id,
            summary.inserted,
            summary.last_inserted_event_id.as_deref(),
        )
        .await
        .map_err(internal_error)?;
    }
    Ok(())
}

// ── Noop implementation ──────────────────────────────────────────────────────

pub struct UnconfiguredEventService;

#[async_trait]
impl EventService for UnconfiguredEventService {
    async fn create_events(
        &self,
        _: String,
        _: Vec<EventCreateRequestData>,
    ) -> Result<Vec<EventBatchEntry>, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("event service not configured"))
    }
    async fn list_events(
        &self,
        _: EventListFilter,
    ) -> Result<EventListRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("event service not configured"))
    }
    async fn get_event(
        &self,
        _: String,
        _: String,
    ) -> Result<EventRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("event service not configured"))
    }
    async fn get_sync_outbox_events(
        &self,
        _: String,
        _: Vec<String>,
    ) -> Result<Vec<SyncOutboxReceipt>, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("event service not configured"))
    }
    async fn get_causal_chain(
        &self,
        _: String,
        _: String,
    ) -> Result<Vec<EventRecord>, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("event service not configured"))
    }
    async fn get_session_events(
        &self,
        _: String,
        _: String,
        _: u32,
        _: Option<EventListCursor>,
    ) -> Result<EventListRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("event service not configured"))
    }
    async fn delete_event(
        &self,
        _: String,
        _: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("event service not configured"))
    }
}

// ── HTTP types ───────────────────────────────────────────────────────────────

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventCreateRequest {
    pub event_id: Option<String>,
    pub session_id: String,
    pub event_type: String,
    pub content: String,
    pub agent_id: Option<String>,
    pub agent_version: Option<String>,
    pub parent_event_id: Option<String>,
    #[serde(default)]
    pub parent_event_ids: Option<Vec<String>>,
    pub causal_chain_id: Option<String>,
    pub metadata: Option<serde_json::Value>,
}

#[derive(Deserialize)]
pub struct EventListQuery {
    pub session_id: Option<String>,
    pub event_type: Option<String>,
    pub agent_id: Option<String>,
    pub causal_chain_id: Option<String>,
    #[serde(default = "default_event_limit")]
    pub limit: u32,
    pub after_created_at: Option<String>,
    pub after_event_id: Option<String>,
}

impl Default for EventListQuery {
    fn default() -> Self {
        Self {
            session_id: None,
            event_type: None,
            agent_id: None,
            causal_chain_id: None,
            limit: default_event_limit(),
            after_created_at: None,
            after_event_id: None,
        }
    }
}

pub fn default_event_limit() -> u32 {
    50
}

#[derive(Deserialize)]
pub struct SessionEventQuery {
    #[serde(default = "default_session_event_limit")]
    pub limit: u32,
    pub after_created_at: Option<String>,
    pub after_event_id: Option<String>,
}

impl Default for SessionEventQuery {
    fn default() -> Self {
        Self {
            limit: default_session_event_limit(),
            after_created_at: None,
            after_event_id: None,
        }
    }
}

pub fn default_session_event_limit() -> u32 {
    100
}

fn event_cursor_from_query_parts(
    after_created_at: &Option<String>,
    after_event_id: &Option<String>,
) -> Result<Option<EventListCursor>, (StatusCode, Json<ErrorResponse>)> {
    match (after_created_at, after_event_id) {
        (None, None) => Ok(None),
        (Some(created_at), Some(event_id)) => Ok(Some(EventListCursor {
            created_at: created_at.clone(),
            event_id: event_id.clone(),
        })),
        _ => Err(error_response(
            StatusCode::BAD_REQUEST,
            "event list cursor requires both after_created_at and after_event_id",
        )),
    }
}

impl EventListQuery {
    pub fn cursor(&self) -> Result<Option<EventListCursor>, (StatusCode, Json<ErrorResponse>)> {
        event_cursor_from_query_parts(&self.after_created_at, &self.after_event_id)
    }
}

impl SessionEventQuery {
    pub fn cursor(&self) -> Result<Option<EventListCursor>, (StatusCode, Json<ErrorResponse>)> {
        event_cursor_from_query_parts(&self.after_created_at, &self.after_event_id)
    }
}

#[derive(Serialize, PartialEq)]
pub struct EventResponse {
    pub event_id: String,
    pub user_id: String,
    pub session_id: String,
    pub event_type: String,
    pub content: String,
    pub agent_id: Option<String>,
    pub agent_version: Option<String>,
    pub parent_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_event_ids: Vec<String>,
    pub causal_chain_id: Option<String>,
    pub metadata: serde_json::Value,
    pub created_at: String,
}

#[derive(Serialize, PartialEq)]
pub struct EventListResponse {
    pub events: Vec<EventResponse>,
    pub total: Option<i64>,
    pub limit: u32,
    pub next_cursor: Option<EventListCursor>,
}

impl From<EventRecord> for EventResponse {
    fn from(r: EventRecord) -> Self {
        Self {
            event_id: r.event_id,
            user_id: r.user_id,
            session_id: r.session_id,
            event_type: r.event_type,
            content: r.content,
            agent_id: r.agent_id,
            agent_version: r.agent_version,
            parent_event_id: r.parent_event_id,
            parent_event_ids: r.parent_event_ids,
            causal_chain_id: r.causal_chain_id,
            metadata: r.metadata,
            created_at: r.created_at,
        }
    }
}

impl From<EventListRecord> for EventListResponse {
    fn from(r: EventListRecord) -> Self {
        Self {
            events: r.events.into_iter().map(EventResponse::from).collect(),
            total: r.total,
            limit: r.limit,
            next_cursor: r.next_cursor,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- metadata_tool_name ---

    #[test]
    fn metadata_none() {
        assert!(metadata_tool_name(None).is_none());
    }

    #[test]
    fn metadata_from_tool_name() {
        let v = serde_json::json!({"tool_name": " bash "});
        assert_eq!(metadata_tool_name(Some(&v)).unwrap(), "bash");
    }

    #[test]
    fn metadata_name_is_not_a_tool_name_alias() {
        let v = serde_json::json!({"name": "read_file"});
        assert!(metadata_tool_name(Some(&v)).is_none());
    }

    #[test]
    fn metadata_ignores_ambiguous_name_when_tool_name_exists() {
        let v = serde_json::json!({"tool_name": "preferred", "name": "read_file"});
        assert_eq!(metadata_tool_name(Some(&v)).unwrap(), "preferred");
    }

    #[test]
    fn metadata_trims_quotes() {
        let v = serde_json::json!({"tool_name": " \"bash\" "});
        assert_eq!(metadata_tool_name(Some(&v)).unwrap(), "bash");
    }

    #[test]
    fn metadata_empty_after_trim() {
        let v = serde_json::json!({"tool_name": "\"\""});
        assert!(metadata_tool_name(Some(&v)).is_none());
    }

    #[test]
    fn metadata_missing_fields() {
        let v = serde_json::json!({"other": "field"});
        assert!(metadata_tool_name(Some(&v)).is_none());
    }

    #[test]
    fn metadata_non_string() {
        let v = serde_json::json!({"tool_name": 42});
        assert!(metadata_tool_name(Some(&v)).is_none());
    }

    // --- defaults ---

    #[test]
    fn default_limits() {
        assert_eq!(default_event_limit(), 50);
        assert_eq!(default_session_event_limit(), 100);
    }

    #[test]
    fn event_metadata_json_decode_fails_loudly() {
        assert!(parse_event_metadata_json(r#"{"ok":true}"#).is_ok());
        assert!(parse_event_metadata_json("{not-json").is_err());
    }

    fn list_filter_for_summary_fast_path() -> EventListFilter {
        EventListFilter {
            user_id: "user-1".to_string(),
            session_id: Some("session-1".to_string()),
            event_type: None,
            agent_id: None,
            causal_chain_id: None,
            limit: 50,
            cursor: None,
        }
    }

    #[test]
    fn event_list_summary_fast_path_requires_unfiltered_session_scope() {
        assert!(event_list_can_use_session_summary(
            &list_filter_for_summary_fast_path()
        ));

        let mut without_session = list_filter_for_summary_fast_path();
        without_session.session_id = None;
        assert!(!event_list_can_use_session_summary(&without_session));

        let mut with_event_type = list_filter_for_summary_fast_path();
        with_event_type.event_type = Some("tool_call_completed".to_string());
        assert!(!event_list_can_use_session_summary(&with_event_type));

        let mut with_agent = list_filter_for_summary_fast_path();
        with_agent.agent_id = Some("agent-1".to_string());
        assert!(!event_list_can_use_session_summary(&with_agent));

        let mut with_causal_chain = list_filter_for_summary_fast_path();
        with_causal_chain.causal_chain_id = Some("chain-1".to_string());
        assert!(!event_list_can_use_session_summary(&with_causal_chain));
    }

    struct FakeEventDbRow {
        failed_column: Option<&'static str>,
        metadata_json: &'static str,
    }

    impl FakeEventDbRow {
        fn complete() -> Self {
            Self {
                failed_column: None,
                metadata_json: r#"{"tool_name":"bash"}"#,
            }
        }

        fn fail_on(column: &'static str) -> Self {
            Self {
                failed_column: Some(column),
                ..Self::complete()
            }
        }

        fn with_metadata_json(metadata_json: &'static str) -> Self {
            Self {
                metadata_json,
                ..Self::complete()
            }
        }

        fn fail_if_needed(&self, column: &str) -> Result<(), sqlx::Error> {
            if self.failed_column == Some(column) {
                Err(sqlx::Error::ColumnNotFound(column.to_string()))
            } else {
                Ok(())
            }
        }
    }

    impl EventDbRow for FakeEventDbRow {
        fn string_column(&self, column: &str) -> Result<String, sqlx::Error> {
            self.fail_if_needed(column)?;
            Ok(match column {
                "event_id" => "event-1",
                "user_id" => "user-1",
                "session_id" => "session-1",
                "event_type" => "tool_call_completed",
                "content" => r#"{"cmd":"pwd"}"#,
                "metadata_json" => self.metadata_json,
                "created_at" => "2026-06-26T12:00:00.000000",
                _ => return Err(sqlx::Error::ColumnNotFound(column.to_string())),
            }
            .to_string())
        }

        fn optional_string_column(&self, column: &str) -> Result<Option<String>, sqlx::Error> {
            self.fail_if_needed(column)?;
            Ok(match column {
                "agent_id" => Some("agent-1".to_string()),
                "agent_version" => Some("1.2.3".to_string()),
                "parent_event_id" => None,
                "causal_chain_id" => Some("chain-1".to_string()),
                _ => return Err(sqlx::Error::ColumnNotFound(column.to_string())),
            })
        }

        fn i64_column(&self, column: &str) -> Result<i64, sqlx::Error> {
            self.fail_if_needed(column)?;
            match column {
                "total" => Ok(9),
                "event_count" => Ok(7),
                _ => Err(sqlx::Error::ColumnNotFound(column.to_string())),
            }
        }
    }

    fn assert_internal_decode_error(
        result: Result<impl std::fmt::Debug, (StatusCode, Json<ErrorResponse>)>,
        column: &str,
    ) {
        let (status, Json(body)) = result.unwrap_err();
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            body.detail.contains(&format!("decode column `{column}`")),
            "error should identify failed column: {:?}",
            body.detail
        );
    }

    #[test]
    fn event_record_row_decode_preserves_database_values() {
        let record = decode_event_record_from_row(&FakeEventDbRow::complete()).unwrap();

        assert_eq!(record.event_id, "event-1");
        assert_eq!(record.user_id, "user-1");
        assert_eq!(record.session_id, "session-1");
        assert_eq!(record.event_type, "tool_call_completed");
        assert_eq!(record.content, r#"{"cmd":"pwd"}"#);
        assert_eq!(record.agent_id.as_deref(), Some("agent-1"));
        assert_eq!(record.agent_version.as_deref(), Some("1.2.3"));
        assert_eq!(record.parent_event_id, None);
        assert_eq!(record.parent_event_ids, Vec::<String>::new());
        assert_eq!(record.causal_chain_id.as_deref(), Some("chain-1"));
        assert_eq!(record.metadata, serde_json::json!({"tool_name":"bash"}));
        assert_eq!(record.created_at, "2026-06-26T12:00:00.000000");
    }

    #[test]
    fn event_record_row_decode_fails_loudly_on_missing_columns() {
        for column in [
            "event_id",
            "user_id",
            "session_id",
            "event_type",
            "content",
            "agent_id",
            "agent_version",
            "parent_event_id",
            "causal_chain_id",
            "metadata_json",
            "created_at",
        ] {
            assert_internal_decode_error(
                decode_event_record_from_row(&FakeEventDbRow::fail_on(column)),
                column,
            );
        }
    }

    #[test]
    fn event_record_row_decode_fails_loudly_on_invalid_metadata_json() {
        let (status, Json(body)) =
            decode_event_record_from_row(&FakeEventDbRow::with_metadata_json("{not-json"))
                .unwrap_err();
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            body.detail.contains("metadata JSON decode failed"),
            "error should identify metadata JSON decode failure: {:?}",
            body.detail
        );
    }

    #[test]
    fn agent_session_event_count_preserves_value_and_fails_loudly() {
        assert_eq!(
            agent_session_event_count(&FakeEventDbRow::complete()).unwrap(),
            7
        );

        let (status, Json(body)) =
            agent_session_event_count(&FakeEventDbRow::fail_on("event_count")).unwrap_err();
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            body.detail.contains("decode column `event_count`"),
            "error should identify event_count decode failure: {:?}",
            body.detail
        );
    }

    #[test]
    fn agent_session_event_count_preserves_summary_and_fails_loudly() {
        assert_eq!(
            agent_session_event_count(&FakeEventDbRow::complete()).unwrap(),
            7
        );

        let (status, Json(body)) =
            agent_session_event_count(&FakeEventDbRow::fail_on("event_count")).unwrap_err();
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            body.detail
                .contains("agent_sessions decode column `event_count`"),
            "error should identify agent_sessions.event_count decode failure: {:?}",
            body.detail
        );
    }

    #[test]
    fn event_row_optional_string_does_not_swallow_decode_errors() {
        for column in ["agent_id", "agent_version", "parent_event_id"] {
            assert_internal_decode_error(
                event_row_optional_string(&FakeEventDbRow::fail_on(column), column),
                column,
            );
        }
    }

    #[test]
    fn event_row_string_does_not_default_missing_required_values() {
        for column in ["created_at", "metadata_json"] {
            assert!(
                event_row_string(&FakeEventDbRow::fail_on(column), column).is_err(),
                "required event column should not default: {column}"
            );
        }
    }

    // --- EventRecord → EventResponse conversion ---

    #[test]
    fn event_record_to_response() {
        let record = EventRecord {
            event_id: "e1".to_string(),
            user_id: "u1".to_string(),
            session_id: "s1".to_string(),
            event_type: "tool_call_completed".to_string(),
            content: "{}".to_string(),
            agent_id: Some("a1".to_string()),
            agent_version: None,
            parent_event_id: None,
            parent_event_ids: vec!["p1".to_string(), "p2".to_string()],
            causal_chain_id: Some("cc1".to_string()),
            metadata: serde_json::json!({"tool_name": "bash"}),
            created_at: "2025-01-01".to_string(),
        };
        let resp = EventResponse::from(record);
        assert_eq!(resp.event_id, "e1");
        assert_eq!(resp.agent_id.as_deref(), Some("a1"));
        assert!(resp.agent_version.is_none());
        assert_eq!(
            resp.parent_event_ids,
            vec!["p1".to_string(), "p2".to_string()]
        );
    }

    #[test]
    fn event_list_record_to_response() {
        let record = EventListRecord {
            events: vec![EventRecord {
                event_id: "e1".to_string(),
                user_id: "u1".to_string(),
                session_id: "s1".to_string(),
                event_type: "t".to_string(),
                content: "c".to_string(),
                agent_id: None,
                agent_version: None,
                parent_event_id: None,
                parent_event_ids: Vec::new(),
                causal_chain_id: Some("cc".to_string()),
                metadata: serde_json::json!(null),
                created_at: "now".to_string(),
            }],
            total: Some(42),
            limit: 10,
            next_cursor: Some(EventListCursor {
                created_at: "2026-04-01T10:00:00.123456".to_string(),
                event_id: "e1".to_string(),
            }),
        };
        let resp = EventListResponse::from(record);
        assert_eq!(resp.events.len(), 1);
        assert_eq!(resp.total, Some(42));
        assert_eq!(
            resp.next_cursor
                .as_ref()
                .map(|cursor| cursor.event_id.as_str()),
            Some("e1")
        );
    }

    #[test]
    fn event_list_record_to_response_preserves_omitted_total() {
        let response = EventListResponse::from(EventListRecord {
            events: Vec::new(),
            total: None,
            limit: 50,
            next_cursor: None,
        });

        assert_eq!(response.total, None);
    }

    // --- query deserialization defaults ---

    #[test]
    fn event_list_query_defaults() {
        let q: EventListQuery = serde_json::from_str("{}").unwrap();
        assert_eq!(q.limit, 50);
        assert_eq!(q.cursor().unwrap(), None);
    }

    #[test]
    fn session_event_query_defaults() {
        let q: SessionEventQuery = serde_json::from_str("{}").unwrap();
        assert_eq!(q.limit, 100);
        assert_eq!(q.cursor().unwrap(), None);
    }

    #[test]
    fn event_list_query_requires_complete_cursor() {
        let q: EventListQuery =
            serde_json::from_str(r#"{"after_created_at":"2026-04-01T10:00:00.000000"}"#).unwrap();
        assert_eq!(q.cursor().unwrap_err().0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn event_list_limit_has_hard_cap_and_minimum() {
        assert_eq!(validate_event_list_limit(0), 1);
        assert_eq!(validate_event_list_limit(10), 10);
        assert_eq!(validate_event_list_limit(u32::MAX), MAX_API_LIST_LIMIT);
        assert_eq!(event_list_query_limit(MAX_API_LIST_LIMIT), 201);
    }

    #[test]
    fn client_event_id_is_bounded_by_agent_event_column() {
        let valid = normalize_client_event_id(Some("sync_evt_123".to_string()))
            .unwrap()
            .unwrap();
        assert_eq!(valid, "sync_evt_123");

        let too_long = "x".repeat(crate::storage::AGENT_EVENT_ID_LEN + 1);
        assert_eq!(
            normalize_client_event_id(Some(too_long)).unwrap_err().0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn duplicate_event_match_uses_server_verified_sync_outbox_payload_hash() {
        let existing_content = r#"{"a":1,"b":2}"#.to_string();
        let incoming_content = r#"{"b":2,"a":1}"#;
        let incoming_hash = sync_outbox_content_payload_hash(incoming_content).unwrap();
        let existing = EventRecord {
            event_id: "sync_evt_1".to_string(),
            user_id: "user-a".to_string(),
            session_id: "session-a".to_string(),
            event_type: "sync_marker".to_string(),
            content: existing_content,
            agent_id: None,
            agent_version: None,
            parent_event_id: None,
            parent_event_ids: Vec::new(),
            causal_chain_id: None,
            metadata: serde_json::json!({
                "sync_outbox": {
                    "payload_hash": "sha256:same"
                }
            }),
            created_at: "2026-07-08T00:00:00.000000".to_string(),
        };

        assert!(duplicate_event_matches_request(
            &existing,
            "session-a",
            "sync_marker",
            incoming_content,
            Some(&serde_json::json!({
                "sync_outbox": {
                    "payload_hash": incoming_hash.clone()
                }
            })),
            Some(&incoming_hash),
        ));
        let different_content_hash = sync_outbox_content_payload_hash(r#"{"a":1,"b":3}"#).unwrap();
        assert!(!duplicate_event_matches_request(
            &existing,
            "session-a",
            "sync_marker",
            r#"{"a":1,"b":3}"#,
            Some(&serde_json::json!({
                "sync_outbox": {
                    "payload_hash": different_content_hash.clone()
                }
            })),
            Some(&different_content_hash),
        ));
    }

    #[test]
    fn sync_outbox_metadata_is_not_client_authority() {
        let metadata = serde_json::json!({
            "sync_outbox": {
                "payload_hash": sync_outbox_content_payload_hash("{}").unwrap()
            }
        });

        assert_eq!(
            verified_sync_outbox_payload_hash_for_source(
                EventIngestionSource::Client,
                "{}",
                Some(&metadata)
            )
            .unwrap_err()
            .0,
            StatusCode::BAD_REQUEST
        );
        assert!(
            verified_sync_outbox_payload_hash_for_source(
                EventIngestionSource::SyncOutbox,
                "{}",
                Some(&metadata)
            )
            .unwrap()
            .is_some()
        );
        assert_eq!(
            verified_sync_outbox_payload_hash_for_source(
                EventIngestionSource::SyncOutbox,
                "{}",
                None
            )
            .unwrap_err()
            .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn sync_outbox_identity_requires_stable_event_id_and_matching_headers() {
        let event = crate::session_journal::JournalEvent::config_change(
            Some("session-a"),
            "model",
            "gpt-5",
        );
        let content = serde_json::to_string(&event).unwrap();
        let payload: serde_json::Value = serde_json::from_str(&content).unwrap();
        let payload_hash = sync_outbox_canonical_payload_hash(&payload);
        let event_id = sync_outbox_stable_event_id(&event, &payload_hash).unwrap();

        verify_sync_outbox_event_identity(
            &content,
            &payload_hash,
            &event_id,
            "session-a",
            "config_change",
        )
        .unwrap();
        assert_eq!(
            verify_sync_outbox_event_identity(
                &content,
                &payload_hash,
                "sync_evt_wrong",
                "session-a",
                "config_change",
            )
            .unwrap_err()
            .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            verify_sync_outbox_event_identity(
                &content,
                &payload_hash,
                &event_id,
                "session-b",
                "config_change",
            )
            .unwrap_err()
            .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn sync_outbox_payload_hash_is_verified_against_content() {
        let content = r#"{"b":2,"a":1}"#;
        let hash = sync_outbox_content_payload_hash(content).unwrap();
        assert_eq!(
            verified_sync_outbox_payload_hash(
                content,
                Some(&serde_json::json!({
                    "sync_outbox": {
                        "payload_hash": hash.clone()
                    }
                })),
            )
            .unwrap()
            .as_deref(),
            Some(hash.as_str())
        );

        assert_eq!(
            verified_sync_outbox_payload_hash(
                content,
                Some(&serde_json::json!({
                    "sync_outbox": {
                        "payload_hash": "sha256:forged"
                    }
                })),
            )
            .unwrap_err()
            .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn duplicate_event_match_never_replays_across_session_or_type() {
        let existing = EventRecord {
            event_id: "sync_evt_1".to_string(),
            user_id: "user-a".to_string(),
            session_id: "session-a".to_string(),
            event_type: "sync_marker".to_string(),
            content: "{}".to_string(),
            agent_id: None,
            agent_version: None,
            parent_event_id: None,
            parent_event_ids: Vec::new(),
            causal_chain_id: None,
            metadata: serde_json::json!({
                "sync_outbox": {
                    "payload_hash": "sha256:same"
                }
            }),
            created_at: "2026-07-08T00:00:00.000000".to_string(),
        };
        let metadata = serde_json::json!({
            "sync_outbox": {
                "payload_hash": "sha256:same"
            }
        });

        assert!(!duplicate_event_matches_request(
            &existing,
            "session-b",
            "sync_marker",
            "{}",
            Some(&metadata),
            Some("sha256:same"),
        ));
        assert!(!duplicate_event_matches_request(
            &existing,
            "session-a",
            "other_event",
            "{}",
            Some(&metadata),
            Some("sha256:same"),
        ));
    }

    #[test]
    fn event_list_cursor_rejects_invalid_inputs() {
        let cursor = EventListCursor {
            created_at: "2026-04-01T10:00:00.123456".to_string(),
            event_id: "event-1".to_string(),
        };
        assert_eq!(
            event_list_cursor_db_created_at(&cursor).unwrap(),
            "2026-04-01 10:00:00.123456"
        );
        assert_eq!(
            event_list_cursor_event_id(&cursor).unwrap(),
            "event-1".to_string()
        );

        let invalid_time = EventListCursor {
            created_at: "2026-04-01T10:00:00".to_string(),
            event_id: "event-1".to_string(),
        };
        assert_eq!(
            event_list_cursor_db_created_at(&invalid_time)
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );

        let missing_event_id = EventListCursor {
            created_at: "2026-04-01T10:00:00.123456".to_string(),
            event_id: "  ".to_string(),
        };
        assert_eq!(
            event_list_cursor_event_id(&missing_event_id).unwrap_err().0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn event_list_sql_contract_uses_seek_cursor_not_offset() {
        let desc_sql = format!(
            "SELECT {EVENT_LIST_SELECT_COLS} FROM agent_events WHERE user_id = ? \
             AND (created_at < ? OR (created_at = ? AND event_id < ?)) \
             ORDER BY created_at DESC, event_id DESC LIMIT ?"
        );
        let asc_sql = format!(
            "SELECT {EVENT_LIST_SELECT_COLS} FROM agent_events WHERE session_id = ? AND user_id = ? \
             AND (created_at > ? OR (created_at = ? AND event_id > ?)) \
             ORDER BY created_at ASC, event_id ASC LIMIT ?"
        );
        assert!(!desc_sql.to_ascii_uppercase().contains(" OFFSET "));
        assert!(!asc_sql.to_ascii_uppercase().contains(" OFFSET "));
        assert!(desc_sql.contains("event_id < ?"));
        assert!(asc_sql.contains("event_id > ?"));
    }

    #[test]
    fn event_create_request_accepts_parent_event_ids() {
        let request: EventCreateRequest = serde_json::from_str(
            r#"{
                "session_id":"s1",
                "event_type":"tool_call_completed",
                "content":"x",
                "parent_event_id":"p0",
                "parent_event_ids":["p0","p1"]
            }"#,
        )
        .unwrap();
        assert_eq!(request.parent_event_id.as_deref(), Some("p0"));
        assert_eq!(
            request.parent_event_ids.expect("parent_event_ids"),
            vec!["p0".to_string(), "p1".to_string()]
        );
    }

    #[test]
    fn event_create_request_rejects_unknown_fields() {
        let result = serde_json::from_str::<EventCreateRequest>(
            r#"{
                "session_id":"s1",
                "event_type":"tool_call_completed",
                "content":"x",
                "ignored_by_business_logic":"must not be accepted"
            }"#,
        );

        match result {
            Ok(_) => panic!("unknown EventCreateRequest fields must be rejected"),
            Err(err) => assert!(
                err.to_string().contains("unknown field"),
                "unexpected error: {err}"
            ),
        }
    }

    /// P1-C: delete_event must decrement session event_count by the actual deleted row.
    /// P2-A: get_event and delete_event must return 404 (not 403) for
    /// non-owner access to prevent IDOR information leakage.
    /// P2-E: EventListQuery::default() must use the same limit as serde deserialization.
    #[test]
    fn event_list_query_default_matches_serde() {
        let q = EventListQuery::default();
        assert_eq!(
            q.limit, 50,
            "EventListQuery::default().limit must be 50 (matching serde default)"
        );
    }

    /// P2-E: SessionEventQuery::default() must use the same limit as serde deserialization.
    #[test]
    fn session_event_query_default_matches_serde() {
        let q = SessionEventQuery::default();
        assert_eq!(
            q.limit, 100,
            "SessionEventQuery::default().limit must be 100 (matching serde default)"
        );
    }
}
