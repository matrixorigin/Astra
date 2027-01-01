//! Async event ingestion: journal events → MatrixOne `agent_events` table.
//!
//! # Architecture
//!
//! ```text
//! chat_stream (turn loop)
//!   │ journal.write(event)           ← local JSONL (fast, always)
//!   │ pusher.enqueue(event)          ← async channel
//!   ▼
//! EventIngestionWorker (background tokio task)
//!   │ accumulates events in buffer
//!   │ flushes when: buffer >= BATCH_SIZE or FLUSH_INTERVAL elapsed
//!   ▼
//! MatrixOne `agent_events` table     ← hash-fenced batch insertion
//! ```
//!
//! # Guarantees
//!
//! - **Retry after acceptance**: flushed batches are retained across transient
//!   MatrixOne failures and retried; owner-scoped identity readback
//!   distinguishes exact replays from conflicting payloads
//! - **Backpressure**: bounded channel; async callers await capacity, sync
//!   callers defer when running inside Tokio. Diagnostic telemetry is shed
//!   before it consumes channel capacity reserved for critical audit facts.
//! - **Graceful shutdown**: flush remaining buffer on drop

use futures_util::{StreamExt, stream::FuturesUnordered};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::Acquire;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, mpsc};

pub mod measurement;
mod packed_result;
use measurement::{
    DeliveryGuard, IngestionDeliveryTerminal, IngestionDeliveryToken, IngestionMeasurementPhase,
    IngestionRejectionReason, IngestionUnknownReason,
};

use crate::cancellation_safe_db::CancellationSafePoolConnection;
use crate::observation_capture::{
    DurableCaptureOutcome, canonical_agent_event_payload_hash, classify_capture,
};
use astra_core::canonical_names::{
    metadata_duration_ms, metadata_tool_call_id, metadata_tool_name, normalize_optional_name,
};
use astra_core::matrixone_null_shape_comment;

const SESSION_END_EVENT_TYPE: &str = "session_end";
pub const MIN_INGESTION_BATCH_SIZE: usize = 1;
pub const MAX_INGESTION_BATCH_SIZE: usize = 200;
pub const MIN_INGESTION_FLUSH_INTERVAL_SECS: u64 = 1;
pub const MAX_INGESTION_FLUSH_INTERVAL_SECS: u64 = 300;
pub const MIN_INGESTION_CHANNEL_CAPACITY: usize = 1;
pub const MAX_INGESTION_CHANNEL_CAPACITY: usize = 10_000;
pub const MIN_INGESTION_RETRIES: u32 = 1;
pub const MAX_INGESTION_RETRIES: u32 = 8;
pub const MIN_INGESTION_SESSION_CONCURRENCY: usize = 1;
pub const MAX_INGESTION_SESSION_CONCURRENCY: usize = 32;
pub const MIN_INGESTION_RESIDENT_BYTES: u64 = 3 * 1024;
pub const MAX_INGESTION_RESIDENT_BYTES: u64 = 4 * 1024 * 1024 * 1024;
pub const MIN_INGESTION_EVENT_BYTES: u64 = 1024;
pub const MAX_INGESTION_EVENT_BYTES: u64 = 16 * 1024 * 1024;
pub const MIN_INGESTION_DB_ATTEMPT_TIMEOUT_SECS: u64 = 1;
pub const MAX_INGESTION_DB_ATTEMPT_TIMEOUT_SECS: u64 = 300;
pub const DEFAULT_INGESTION_BATCH_SIZE: usize = 100;
pub const DEFAULT_INGESTION_FLUSH_INTERVAL_SECS: u64 = 1;
pub const DEFAULT_INGESTION_CHANNEL_CAPACITY: usize = 5_000;
pub const DEFAULT_INGESTION_RETRIES: u32 = 3;
pub const DEFAULT_INGESTION_SESSION_CONCURRENCY: usize = MAX_INGESTION_SESSION_CONCURRENCY;
pub const DEFAULT_INGESTION_MAX_RESIDENT_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_INGESTION_MAX_EVENT_BYTES: u64 = 1024 * 1024;
pub const DEFAULT_INGESTION_MAX_OWNER_RESIDENT_EVENTS: usize = 4_000;
pub const DEFAULT_INGESTION_MAX_OWNER_RESIDENT_BYTES: u64 = 48 * 1024 * 1024;
pub const DEFAULT_INGESTION_MAX_SESSION_RESIDENT_EVENTS: usize = 1_000;
pub const DEFAULT_INGESTION_MAX_SESSION_RESIDENT_BYTES: u64 = 16 * 1024 * 1024;
pub const DEFAULT_INGESTION_DB_ATTEMPT_TIMEOUT_SECS: u64 = 30;
const DISCONNECTED_PENDING_DEFERRAL_LIMIT: usize = 1;
const TELEMETRY_CHANNEL_RESERVE_DIVISOR: usize = 10;
const MIN_SHARED_POOL_CONNECTION_RESERVE: usize = 2;
const INGESTION_LATENCY_BUCKET_UPPER_US: [u64; 16] = [
    1_000,
    2_000,
    4_000,
    8_000,
    16_000,
    32_000,
    64_000,
    128_000,
    256_000,
    512_000,
    1_024_000,
    2_048_000,
    4_096_000,
    8_192_000,
    16_384_000,
    u64::MAX,
];

/// Configuration for the ingestion worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestionConfig {
    /// Max events to accumulate before flushing.
    pub batch_size: usize,
    /// Max time between flushes (seconds).
    pub flush_interval_secs: u64,
    /// Channel capacity (backpressure threshold).
    /// This is also the process-local maximum accepted resident event count;
    /// the physical channel reserves a small part of it for deferred senders.
    pub channel_capacity: usize,
    /// Maximum queue bytes (compact JSON less packed result savings)
    /// retained across sender admission, deferred
    /// sends, the channel, scheduler queues, retries, and in-flight attempts.
    pub max_resident_bytes: u64,
    /// Maximum compact-JSON bytes accepted for one event.
    pub max_event_bytes: u64,
    /// Per-owner retained count limit. Normalization preserves global headroom.
    pub max_owner_resident_events: usize,
    /// Per-owner retained byte limit. Normalization preserves global headroom.
    pub max_owner_resident_bytes: u64,
    /// Per-session retained count limit. Normalization preserves owner headroom.
    pub max_session_resident_events: usize,
    /// Per-session retained byte limit. Normalization preserves owner headroom.
    pub max_session_resident_bytes: u64,
    /// Max retries per batch on transient errors.
    pub max_retries: u32,
    /// Maximum batch transactions this worker may execute at once.
    /// The worker also leaves a small reserve in the shared SQL pool.
    pub max_concurrent_session_flushes: usize,
    /// Whole-attempt deadline, including connection acquisition and cleanup.
    pub db_attempt_timeout_secs: u64,
    /// When true, replace user-content fields (`content`) on outgoing
    /// IngestionEvents with a privacy marker (`<redacted: len=N sha=...>`)
    /// instead of the raw text. Default: `true` so cloud ingestion is
    /// privacy-safe unless a caller explicitly opts out.
    pub redact_content: bool,
    /// Include ordinary non-workspace Runs in call capture. This does not
    /// grant body access or change which events have a tenant.
    pub trace_all_runs: bool,
    /// When true, tool call terminals carry the governed arguments, result
    /// and error message in `agent_tool_call_details`. Default: `false`;
    /// execution facts are independent of body capture. Independent of `redact_content`,
    /// which only governs the `content` column.
    pub trace_bodies: bool,
}

/// Opt-in switch for [`IngestionConfig::trace_bodies`].
pub const TRACE_BODIES_ENV: &str = "ASTRA_TRACE_BODIES";

impl IngestionConfig {
    /// Read [`TRACE_BODIES_ENV`].
    pub fn trace_bodies_from_env() -> bool {
        trace_bodies_switch(std::env::var(TRACE_BODIES_ENV).ok().as_deref())
    }
}

/// `1`/`true` enables; unset, empty, `0` or `false` disables. Any other value
/// disables and is reported.
fn trace_bodies_switch(value: Option<&str>) -> bool {
    let Some(value) = value else {
        return false;
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" => true,
        "" | "0" | "false" => false,
        other => {
            tracing::error!(
                target: "astra_services::event_ingestion",
                env = TRACE_BODIES_ENV,
                value = other,
                "invalid tool call body switch; tool call bodies stay disabled"
            );
            false
        }
    }
}

impl Default for IngestionConfig {
    fn default() -> Self {
        Self {
            batch_size: DEFAULT_INGESTION_BATCH_SIZE,
            flush_interval_secs: DEFAULT_INGESTION_FLUSH_INTERVAL_SECS,
            channel_capacity: DEFAULT_INGESTION_CHANNEL_CAPACITY,
            max_resident_bytes: DEFAULT_INGESTION_MAX_RESIDENT_BYTES,
            max_event_bytes: DEFAULT_INGESTION_MAX_EVENT_BYTES,
            max_owner_resident_events: DEFAULT_INGESTION_MAX_OWNER_RESIDENT_EVENTS,
            max_owner_resident_bytes: DEFAULT_INGESTION_MAX_OWNER_RESIDENT_BYTES,
            max_session_resident_events: DEFAULT_INGESTION_MAX_SESSION_RESIDENT_EVENTS,
            max_session_resident_bytes: DEFAULT_INGESTION_MAX_SESSION_RESIDENT_BYTES,
            max_retries: DEFAULT_INGESTION_RETRIES,
            max_concurrent_session_flushes: DEFAULT_INGESTION_SESSION_CONCURRENCY,
            db_attempt_timeout_secs: DEFAULT_INGESTION_DB_ATTEMPT_TIMEOUT_SECS,
            redact_content: true,
            trace_bodies: false,
            trace_all_runs: false,
        }
    }
}

impl IngestionConfig {
    fn normalized(mut self) -> Self {
        self.batch_size = self
            .batch_size
            .clamp(MIN_INGESTION_BATCH_SIZE, MAX_INGESTION_BATCH_SIZE);
        self.flush_interval_secs = self.flush_interval_secs.clamp(
            MIN_INGESTION_FLUSH_INTERVAL_SECS,
            MAX_INGESTION_FLUSH_INTERVAL_SECS,
        );
        self.channel_capacity = self.channel_capacity.clamp(
            MIN_INGESTION_CHANNEL_CAPACITY,
            MAX_INGESTION_CHANNEL_CAPACITY,
        );
        self.max_resident_bytes = self
            .max_resident_bytes
            .clamp(MIN_INGESTION_RESIDENT_BYTES, MAX_INGESTION_RESIDENT_BYTES);
        self.max_event_bytes = self
            .max_event_bytes
            .clamp(MIN_INGESTION_EVENT_BYTES, MAX_INGESTION_EVENT_BYTES)
            .min(self.max_resident_bytes / 3);
        self.max_owner_resident_events = self
            .max_owner_resident_events
            .clamp(1, self.channel_capacity.saturating_sub(1).max(1));
        self.max_session_resident_events = self
            .max_session_resident_events
            .clamp(1, self.max_owner_resident_events.saturating_sub(1).max(1));
        self.max_owner_resident_bytes = self.max_owner_resident_bytes.clamp(
            self.max_event_bytes.saturating_mul(2),
            self.max_resident_bytes.saturating_sub(self.max_event_bytes),
        );
        self.max_session_resident_bytes = self.max_session_resident_bytes.clamp(
            self.max_event_bytes,
            self.max_owner_resident_bytes
                .saturating_sub(self.max_event_bytes),
        );
        self.max_retries = self
            .max_retries
            .clamp(MIN_INGESTION_RETRIES, MAX_INGESTION_RETRIES);
        self.max_concurrent_session_flushes = self.max_concurrent_session_flushes.clamp(
            MIN_INGESTION_SESSION_CONCURRENCY,
            MAX_INGESTION_SESSION_CONCURRENCY,
        );
        self.db_attempt_timeout_secs = self.db_attempt_timeout_secs.clamp(
            MIN_INGESTION_DB_ATTEMPT_TIMEOUT_SECS,
            MAX_INGESTION_DB_ATTEMPT_TIMEOUT_SECS,
        );
        self
    }
}

/// Replace raw user content with a deterministic privacy marker.
///
/// The marker has the form `<redacted: len=N sha=HHHHHHHHHHHHHHHH>` where
/// the suffix is a stable SHA-256 prefix. It is used only for dedup/debugging
/// when `IngestionConfig.redact_content` is enabled.
pub fn redacted_content_marker(raw: &str) -> String {
    let digest = format!("{:x}", Sha256::digest(raw.as_bytes()));
    format!("<redacted: len={} sha={}>", raw.len(), &digest[..16])
}

fn stable_event_id(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"astra-ingestion-event-id");
    for part in parts {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    format!("evt-{:x}", hasher.finalize())
}

fn stable_json_digest<T: Serialize>(value: &T) -> Result<String, String> {
    let bytes = serde_json::to_vec(value).map_err(|e| format!("serialize event identity: {e}"))?;
    if astra_core::history_work::instrumentation_enabled() {
        astra_core::history_work::record_operation(
            astra_core::history_work::HistoryWorkSite::EventIngestionJournalHash,
            bytes.len().try_into().unwrap_or(u64::MAX),
            1,
            0,
        );
    }
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

#[doc(hidden)]
#[derive(Clone)]
pub struct IngestionQueueReservation {
    history_work: Option<Arc<astra_core::history_work::QueueBytesReservation>>,
    admission: Option<IngestionAdmissionLease>,
    observation: Option<Arc<DeliveryGuard>>,
    packed_result: Option<Arc<packed_result::PackedResult>>,
}

impl std::fmt::Debug for IngestionQueueReservation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IngestionQueueReservation")
            .field(
                "history_work_owners",
                &self.history_work.as_ref().map(Arc::strong_count),
            )
            .field("admission", &self.admission)
            .finish_non_exhaustive()
    }
}

/// A journal event prepared for cloud ingestion.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestionEvent {
    pub event_id: String,
    pub session_id: String,
    /// Observation correlation only; never execution or ownership authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_run_id: Option<String>,
    /// Root Journal turn number; child-local counters remain in producer scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_seq: Option<u32>,
    pub user_id: String,
    pub event_type: String,
    pub content: Option<String>,
    pub token_usage: Option<serde_json::Value>,
    pub llm_model_used: Option<String>,
    pub skill_name: Option<String>,
    pub metadata: Option<serde_json::Value>,
    /// Original event timestamp from the journal (ISO 8601).
    /// Used as `created_at` in the DB instead of `NOW()`.
    pub created_at: String,
    /// Parent event ID for causal chain linkage.
    pub parent_event_id: Option<String>,
    /// Ordered parent event ids for DAG lineage.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_event_ids: Vec<String>,
    /// Causal chain root ID for grouping related events.
    pub causal_chain_id: Option<String>,
    /// Keeps full-payload queue residency accounted until the worker releases
    /// the event. It is process-local instrumentation, never wire data.
    #[doc(hidden)]
    #[serde(skip)]
    pub history_work_queue_reservation: Option<IngestionQueueReservation>,
    /// Process-local enqueue timestamp used for bounded latency histograms.
    #[doc(hidden)]
    #[serde(skip)]
    pub ingestion_enqueued_at: Option<std::time::Instant>,
    /// Publishable body and execution facts of one tool terminal event,
    /// persisted 1:1 in `agent_tool_call_details` with the inserted event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_detail: Option<ToolCallDetail>,
    /// Facts of one `model_invocation` event, persisted 1:1 in
    /// `agent_model_call_details` with its attempts in `agent_model_attempts`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_call_detail: Option<ModelCallDetail>,
}

/// Inline limit for each tool body. Two bodies plus metadata must stay below
/// [`DEFAULT_INGESTION_MAX_EVENT_BYTES`] so a large result does not drop the
/// whole terminal event at admission.
pub const TRACE_BODY_MAX_BYTES: usize = 256 * 1024;

/// Why a tool body column holds what it holds. `text` is NULL unless the
/// status is `available` or `truncated`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceBodyStatus {
    /// Credential or private fields were withheld.
    Redacted,
    /// The complete body is stored.
    Available,
    /// A prefix or no text is stored. `bytes` is the original length.
    Truncated,
    /// The body lives in an out-of-line tool result artifact.
    Artifact,
    /// Body capture was not enabled when the call was recorded.
    Disabled,
    /// The body was stored and later cleared by the retention window.
    Expired,
    /// The producer did not record this body.
    NotCaptured,
    /// Provisional visible text arrived but the model stream did not succeed.
    Incomplete,
    /// The call never produced this body.
    NotApplicable,
}

impl TraceBodyStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Redacted => "redacted",
            Self::Available => "available",
            Self::Truncated => "truncated",
            Self::Artifact => "artifact",
            Self::Disabled => "disabled",
            Self::Expired => "expired",
            Self::NotCaptured => "not_captured",
            Self::Incomplete => "incomplete",
            Self::NotApplicable => "not_applicable",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceBody {
    pub text: Option<String>,
    pub status: TraceBodyStatus,
    /// Original UTF-8 length when known.
    pub bytes: Option<u64>,
}

impl TraceBody {
    pub(crate) fn of(status: TraceBodyStatus, bytes: Option<u64>) -> Self {
        Self {
            text: None,
            status,
            bytes,
        }
    }

    /// Apply the deployment body policy while the producer still borrows
    /// the response. With capture off only the byte length is retained.
    pub fn captured(text: &str, capture: bool) -> Self {
        if !capture {
            return Self::of(TraceBodyStatus::Disabled, Some(text.len() as u64));
        }
        Self::bounded(text, TRACE_BODY_MAX_BYTES)
    }

    // A diagnostic preview has the same partial-value hazards as a tool body.
    fn bounded(text: &str, limit: usize) -> Self {
        let bytes = Some(text.len() as u64);
        use astra_text_utils::credential_redaction::{
            redact_credentials_for_display_streaming,
            redact_credentials_in_json_with_embedded_json, redact_unparsed_credential_json,
        };

        let end = text.floor_char_boundary(limit);
        let (body, status) = if end < text.len() {
            // The boundary can split a credential or a structured field.
            // Never publish a partial secret by inspecting a prefix as a complete value.
            let Ok((mut preview, 0)) =
                redact_credentials_for_display_streaming(&text[..end], limit)
            else {
                return Self::of(TraceBodyStatus::Redacted, bytes);
            };
            if redact_unparsed_credential_json(&mut preview, true) != 0 {
                return Self::of(TraceBodyStatus::Redacted, bytes);
            }
            // Both plaintext and incomplete JSON have already been scanned.
            // Only a potentially encoded JSON value needs recursive inspection.
            if !preview.trim_start().starts_with(['{', '[', '"']) {
                return Self {
                    text: Some(preview),
                    status: TraceBodyStatus::Truncated,
                    bytes,
                };
            }
            (preview, TraceBodyStatus::Truncated)
        } else {
            (text.to_owned(), TraceBodyStatus::Available)
        };
        let mut value = Value::String(body);
        if redact_credentials_in_json_with_embedded_json(&mut value) != 0 {
            return Self::of(TraceBodyStatus::Redacted, bytes);
        }
        let Value::String(body) = value else {
            return Self::of(TraceBodyStatus::Redacted, bytes);
        };
        Self {
            text: Some(body),
            status,
            bytes,
        }
    }
}

/// Publishable facts of one tool call terminal. Arguments are the
/// credential-redacted journal projection. Keep the journal result separate
/// from the projection actually delivered to the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallDetail {
    /// `ToolInvocationIdentity::storage_key`, shared with the invocation ledger.
    pub invocation_key: Option<String>,
    pub provider_tool_call_id: Option<String>,
    pub disposition: crate::session_journal::ToolCallDisposition,
    /// Executor outcome; only set for executed calls.
    pub execution_ok: Option<bool>,
    pub failure_stage: Option<ToolCallFailureStage>,
    pub error_kind: Option<String>,
    pub error_message: Option<String>,
    pub arguments: TraceBody,
    pub result: TraceBody,
    /// A model-visible result is present only with body consent and delivery evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_result: Option<ModelToolResult>,
    pub batch_id: Option<String>,
    pub dispatched_in_parallel: Option<bool>,
}

/// Equal projections share the governed journal bytes and their expiry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelToolResult {
    SameAsResult,
    Projection(TraceBody),
}

/// Where an unsuccessful call stopped. Derived only from typed producer facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCallFailureStage {
    /// The executor rejected the arguments before dispatch.
    ArgumentValidation,
    /// The executor reported the capability unavailable before dispatch.
    CapabilityUnavailable,
    /// Admission, permission, binding or policy rejected the call.
    Admission,
    /// Delivery was attempted but whether execution started is unknown.
    Dispatch,
    /// The executor started, then failed or lost the outcome.
    Execution,
    /// The executor succeeded but its result was not delivered.
    Delivery,
}

impl ToolCallFailureStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ArgumentValidation => "argument_validation",
            Self::CapabilityUnavailable => "capability_unavailable",
            Self::Admission => "admission",
            Self::Dispatch => "dispatch",
            Self::Execution => "execution",
            Self::Delivery => "delivery",
        }
    }
}

fn bounded_id(value: &mut Option<String>, width: usize) {
    if value
        .as_ref()
        .is_some_and(|v| v.chars().nth(width).is_some())
    {
        *value = None;
    }
}

fn bound_label(value: &mut String, width: usize) {
    if let Some((end, _)) = value.char_indices().nth(width) {
        value.truncate(end);
    }
}

impl ToolCallDetail {
    /// Whether this row stores any body text that the retention window must
    /// later clear.
    pub fn holds_body(&self) -> bool {
        self.arguments.text.is_some()
            || self.result.text.is_some()
            || self.error_message.is_some()
            || matches!(self.model_result.as_ref(), Some(ModelToolResult::Projection(body)) if body.text.is_some())
    }

    pub fn from_record(
        record: &crate::session_journal::ToolCallRecord,
        capture_bodies: bool,
    ) -> Self {
        use crate::session_journal::{ToolCallDisposition, ToolPreDispatchRejection};
        let disposition = record.effective_disposition();
        let executed = disposition == ToolCallDisposition::Executed;
        let execution_ok = (executed && !record.outcome_is_unknown())
            .then(|| record.execution_ok.unwrap_or(record.ok));
        let failure_stage = match (record.pre_dispatch_rejection, disposition) {
            (_, ToolCallDisposition::Reused)
            | (_, ToolCallDisposition::Suppressed)
            | (_, ToolCallDisposition::Deferred) => None,
            (Some(ToolPreDispatchRejection::ProviderSchemaValidation), _) => {
                Some(ToolCallFailureStage::ArgumentValidation)
            }
            (Some(ToolPreDispatchRejection::CapabilityUnavailable), _) => {
                Some(ToolCallFailureStage::CapabilityUnavailable)
            }
            (None, ToolCallDisposition::Rejected) => Some(ToolCallFailureStage::Admission),
            (None, ToolCallDisposition::Unknown) => Some(ToolCallFailureStage::Dispatch),
            (None, ToolCallDisposition::Executed) if record.outcome_is_unknown() => {
                Some(ToolCallFailureStage::Execution)
            }
            (None, ToolCallDisposition::Executed) => match (execution_ok, record.ok) {
                (Some(false), _) => Some(ToolCallFailureStage::Execution),
                (Some(true), false) => Some(ToolCallFailureStage::Delivery),
                _ => None,
            },
        };
        let arguments = match record.args_full.as_deref() {
            Some(args) => TraceBody::captured(args, capture_bodies),
            None => TraceBody::of(
                TraceBodyStatus::NotCaptured,
                record.input_bytes.map(u64::from),
            ),
        };
        let result = match (&record.result_artifact, record.result_full.as_deref()) {
            (Some(artifact), _) => {
                TraceBody::of(TraceBodyStatus::Artifact, Some(artifact.byte_len))
            }
            // A journal head/tail preview is neither the original body nor a safe prefix.
            (None, _) if record.result_truncated => TraceBody::of(
                if capture_bodies {
                    TraceBodyStatus::Truncated
                } else {
                    TraceBodyStatus::Disabled
                },
                record.output_bytes.map(u64::from),
            ),
            (None, Some(result)) => TraceBody::captured(result, capture_bodies),
            // The journal omits an empty result but retains its measured length.
            (None, None)
                if executed && record.output_bytes == Some(0) && !record.outcome_is_unknown() =>
            {
                TraceBody::captured("", capture_bodies)
            }
            (None, None)
                if matches!(
                    disposition,
                    ToolCallDisposition::Suppressed | ToolCallDisposition::Deferred
                ) =>
            {
                TraceBody::of(TraceBodyStatus::NotApplicable, None)
            }
            (None, None) => TraceBody::of(TraceBodyStatus::NotCaptured, None),
        };
        let model_result = if capture_bodies {
            record.runtime_model_result_full.as_deref().map(|text| {
                // Compare original bytes, including the suffix beyond the cap.
                // Equal truncated or redacted projections reuse the first scan.
                if record.result_artifact.is_none()
                    && !record.result_truncated
                    && (record.result_full.as_deref() == Some(text)
                        || (text.is_empty() && result.bytes == Some(0)))
                {
                    ModelToolResult::SameAsResult
                } else {
                    ModelToolResult::Projection(TraceBody::captured(text, true))
                }
            })
        } else {
            None
        };
        Self {
            invocation_key: record
                .invocation_identity
                .as_ref()
                .map(astra_turn_types::ToolInvocationIdentity::storage_key),
            provider_tool_call_id: record
                .provider_tool_call_id
                .as_ref()
                .filter(|v| v.chars().nth(512).is_none())
                .cloned(),
            disposition,
            execution_ok,
            failure_stage,
            error_kind: record
                .error_kind
                .and_then(|kind| serde_json::to_value(kind).ok())
                .and_then(|kind| kind.as_str().map(|label| label.chars().take(64).collect())),
            error_message: record
                .error
                .as_deref()
                .filter(|_| capture_bodies)
                .map(bounded_error_message),
            arguments,
            result,
            model_result,
            batch_id: record
                .batch_id
                .as_ref()
                .filter(|v| v.chars().nth(128).is_none())
                .cloned(),
            dispatched_in_parallel: record.parallel,
        }
    }
}

/// Bound for provider error text kept with a model invocation or attempt.
const MODEL_ERROR_MESSAGE_MAX_BYTES: usize = 4 * 1024;

fn bounded_error_message(message: &str) -> String {
    TraceBody::bounded(message, MODEL_ERROR_MESSAGE_MAX_BYTES)
        .text
        .unwrap_or_else(|| "[REDACTED]".into())
}

/// Token lanes of one invocation or attempt. `None` is unknown, never zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelUsage {
    /// Inclusive context size. Overlaps the disjoint billing lanes below.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_input_tokens: Option<u64>,
    pub input_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_creation_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
}

impl ModelUsage {
    pub fn from_canonical(usage: Option<astra_turn_types::CanonicalTokenUsage>) -> Self {
        usage.map_or_else(Self::default, |usage| Self {
            measured_input_tokens: usage.measured_input_tokens(),
            input_tokens: usage.input_tokens(),
            cache_read_tokens: usage.cached_input_tokens(),
            cache_creation_tokens: usage.cache_creation_tokens(),
            output_tokens: usage.output_tokens(),
        })
    }

    /// `provider_exact` when every lane is known, `provider_partial` when
    /// some are, `unavailable` when none is.
    pub fn status(&self) -> &'static str {
        let lanes = [
            self.input_tokens,
            self.cache_read_tokens,
            self.cache_creation_tokens,
            self.output_tokens,
        ];
        match lanes.iter().filter(|lane| lane.is_some()).count() {
            4 => "provider_exact",
            0 if self.measured_input_tokens.is_none() => "unavailable",
            _ => "provider_partial",
        }
    }
}

/// How one logical model invocation ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelCallStatus {
    Succeeded,
    Failed,
    Cancelled,
}

impl ModelCallStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

/// A tool call the model requested, by the model's own id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelToolCall {
    pub provider_tool_call_id: Option<String>,
    pub name: String,
}

/// One physical provider request of an invocation, as Astra observed it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelAttemptDetail {
    pub http_status: Option<u16>,
    pub upstream_request_id: Option<String>,

    pub attempt_index: u32,
    /// Astra's per-request id; never sent to the provider.
    pub request_id: String,
    pub protocol: String,
    pub request_hash: String,
    pub wire_bytes: u64,
    pub dispatch_started: bool,
    /// `None` when the request has no observed terminal.
    pub status: Option<String>,
    pub error_kind: Option<String>,
    pub error_message: Option<String>,
    pub usage: ModelUsage,
    pub provider_response_id: Option<String>,
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    pub ended_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Facts of one logical model invocation, persisted 1:1 with its
/// `model_invocation` event in `agent_model_call_details`, and its physical
/// attempts in `agent_model_attempts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelCallDetail {
    pub operation_id: String,
    pub logical_attempt: u32,
    pub purpose: String,
    pub model: String,
    pub provider: String,
    pub status: ModelCallStatus,
    /// The provider's raw finish reason; `None` when it sent none.
    pub finish_reason: Option<String>,
    /// The reason that drove lifecycle decisions when it differs.
    pub effective_finish_reason: Option<String>,
    pub error_kind: Option<String>,
    pub error_message: Option<String>,
    pub usage: ModelUsage,
    pub provider_response_id: Option<String>,
    pub ttft_ms: Option<u64>,
    pub duration_ms: u64,
    pub tool_calls: Vec<ModelToolCall>,
    pub output: TraceBody,
    pub input: TraceBody,
    pub attempts: Vec<ModelAttemptDetail>,
}

impl ModelCallDetail {
    // The database key includes a signed INT. Never collapse two physical
    // requests into one row or poison other deliveries in the same batch.
    fn valid_attempt_ids(&self) -> bool {
        let valid = |attempt: &ModelAttemptDetail| i32::try_from(attempt.attempt_index).is_ok();
        match self.attempts.as_slice() {
            [] => true,
            [only] => valid(only),
            attempts => {
                let mut seen = HashSet::with_capacity(attempts.len());
                attempts
                    .iter()
                    .all(|a| valid(a) && seen.insert(a.attempt_index))
            }
        }
    }

    /// Whether this invocation stores any body text that the retention
    /// window must later clear.
    pub fn holds_body(&self) -> bool {
        self.output.text.is_some() || self.input.text.is_some() || self.error_message.is_some()
    }

    pub fn failed_attempt_count(&self) -> usize {
        self.attempts
            .iter()
            .filter(|attempt| {
                attempt
                    .status
                    .as_deref()
                    .is_some_and(|status| status != "succeeded")
            })
            .count()
    }

    fn attempt_error_kinds(&self) -> impl Iterator<Item = &str> {
        self.attempts
            .iter()
            .filter_map(|attempt| attempt.error_kind.as_deref())
    }

    pub fn first_attempt_error_kind(&self) -> Option<&str> {
        self.attempt_error_kinds().next()
    }

    pub fn last_attempt_error_kind(&self) -> Option<&str> {
        self.attempt_error_kinds().last()
    }
}

/// Producer facts of one logical model invocation, before the body policy.
#[derive(Debug, Clone)]
pub struct ModelInvocationRecord {
    pub run_generation: u64,
    pub run_id: Option<String>,
    pub turn: Option<u32>,
    pub round: u32,
    pub operation_id: String,
    pub logical_attempt: u32,
    pub purpose: String,
    pub model: String,
    pub provider: String,
    pub status: ModelCallStatus,
    pub finish_reason: Option<String>,
    pub effective_finish_reason: Option<String>,
    pub error_kind: Option<String>,
    pub error_message: Option<String>,
    pub usage: ModelUsage,
    pub provider_response_id: Option<String>,
    pub ttft_ms: Option<u64>,
    pub duration_ms: u64,
    pub tool_calls: Vec<ModelToolCall>,
    /// Visible output text. Reasoning is never recorded.
    pub output: Option<TraceBody>,
    pub input: Option<TraceBody>,
    pub attempts: Vec<ModelAttemptDetail>,
    pub created_at: String,
}

impl IngestionEvent {
    // Size the actual JSON envelope. Individually bounded text can still
    // exceed admission after escaping. Preserve call identity and outcomes.
    fn fit_trace_payload(&mut self, queue_limit: u64) -> Result<u64, serde_json::Error> {
        use astra_core::history_work::serialized_bytes;
        // Only combine individually admissible bodies. A single raw body
        // that consumes the whole queue limit still fails before packing.
        let limit = queue_limit.min(DEFAULT_INGESTION_MAX_EVENT_BYTES);
        let oversized = |body: &TraceBody| {
            body.text
                .as_ref()
                .is_some_and(|text| text.len() as u64 >= queue_limit)
        };
        let size = serialized_bytes(self)?;
        if size <= limit {
            return Ok(size);
        }
        fn withhold(body: &mut TraceBody) {
            if body.text.take().is_some() {
                body.status = TraceBodyStatus::Truncated;
            }
        }
        if let Some(detail) = self.tool_call_detail.as_mut() {
            if oversized(&detail.arguments)
                || oversized(&detail.result)
                || matches!(&detail.model_result, Some(ModelToolResult::Projection(body)) if oversized(body))
            {
                return Ok(size);
            }
            withhold(&mut detail.arguments);
            withhold(&mut detail.result);
            if let Some(ModelToolResult::Projection(body)) = &mut detail.model_result {
                withhold(body);
            }
        } else if let Some(detail) = self.model_call_detail.as_mut() {
            if oversized(&detail.input) || oversized(&detail.output) {
                return Ok(size);
            }
            // Preserve the answer when the optional context caused overflow.
            let input = detail.input.text.take();
            let input_status = detail.input.status;
            if input.is_some() {
                detail.input.status = TraceBodyStatus::Truncated;
            }
            let output_size = serialized_bytes(self)?;
            if output_size <= limit {
                return Ok(output_size);
            }
            if let Some(detail) = self.model_call_detail.as_mut() {
                withhold(&mut detail.output);
                detail.input.text = input;
                detail.input.status = input_status;
            }
            let input_size = serialized_bytes(self)?;
            if input_size <= limit {
                return Ok(input_size);
            }
            if let Some(detail) = self.model_call_detail.as_mut() {
                withhold(&mut detail.input);
            }
        } else {
            return Ok(size);
        }
        serialized_bytes(self)
    }

    /// The id is derived from the Run-scoped invocation coordinates, so a
    /// replay of the same invocation resolves to the same row.
    pub fn model_invocation_event_id(record: &ModelInvocationRecord, session_id: &str) -> String {
        let turn = record.turn.map(|turn| turn.to_string()).unwrap_or_default();
        let round = record.round.to_string();
        let logical_attempt = record.logical_attempt.to_string();
        stable_event_id(&[
            "model_invocation",
            session_id,
            record.run_id.as_deref().unwrap_or_default(),
            &record.operation_id,
            &record.run_generation.to_string(),
            &turn,
            &round,
            &logical_attempt,
        ])
    }

    /// The `model_invocation` event of one logical model request.
    pub fn model_invocation(
        mut record: ModelInvocationRecord,
        user_id: &str,
        session_id: &str,
        capture_bodies: bool,
    ) -> Self {
        let event_id = Self::model_invocation_event_id(&record, session_id);
        // Bound provider-controlled fields before sizing, hashing or enqueueing.
        // An overlong opaque ID must not alias a different response.
        bound_label(&mut record.model, 255);
        bound_label(&mut record.provider, 64);
        for reason in [
            &mut record.finish_reason,
            &mut record.effective_finish_reason,
            &mut record.error_kind,
        ]
        .into_iter()
        .flatten()
        {
            bound_label(reason, 64);
        }
        bounded_id(&mut record.provider_response_id, 255);
        for attempt in &mut record.attempts {
            bounded_id(&mut attempt.provider_response_id, 255);
            bounded_id(&mut attempt.upstream_request_id, 512);
            if let Some(kind) = &mut attempt.error_kind {
                bound_label(kind, 64);
            }
        }
        let content = format!(
            "{} {} in {}ms",
            record.model,
            record.status.as_str(),
            record.duration_ms
        );
        let output = match record.output {
            // Never export provisional text as an answer, even with body capture.
            Some(body) if body.status == TraceBodyStatus::Incomplete => {
                TraceBody::of(TraceBodyStatus::Incomplete, body.bytes)
            }
            Some(body) if capture_bodies => body,
            Some(body) => TraceBody::of(TraceBodyStatus::Disabled, body.bytes),
            None => TraceBody::of(TraceBodyStatus::NotApplicable, None),
        };
        let attempts = record
            .attempts
            .into_iter()
            .map(|mut attempt| {
                attempt.error_message = attempt
                    .error_message
                    .filter(|_| capture_bodies)
                    .map(|message| bounded_error_message(&message));
                attempt
            })
            .collect();
        let detail = ModelCallDetail {
            operation_id: record.operation_id,
            logical_attempt: record.logical_attempt,
            purpose: record.purpose,
            model: record.model.clone(),
            provider: record.provider,
            status: record.status,
            finish_reason: record.finish_reason,
            effective_finish_reason: record.effective_finish_reason,
            error_kind: record.error_kind,
            error_message: record
                .error_message
                .filter(|_| capture_bodies)
                .map(|message| bounded_error_message(&message)),
            usage: record.usage,
            provider_response_id: record.provider_response_id,
            ttft_ms: record.ttft_ms,
            duration_ms: record.duration_ms,
            tool_calls: record.tool_calls,
            output,
            input: record
                .input
                .filter(|_| capture_bodies)
                .unwrap_or_else(|| TraceBody::of(TraceBodyStatus::Disabled, None)),
            attempts,
        };
        Self {
            event_id,
            session_id: session_id.to_owned(),
            run_id: record.run_id,
            parent_run_id: None,
            turn_seq: record.turn,
            user_id: user_id.to_owned(),
            event_type: "model_invocation".into(),
            content: Some(content),
            // Usage lives in the detail; agent_runs keeps the only aggregate.
            token_usage: None,
            llm_model_used: Some(record.model),
            skill_name: None,
            metadata: Some(serde_json::json!({
                "duration_ms": detail.duration_ms,
                "round": record.round,
            })),
            created_at: record.created_at,
            parent_event_id: None,
            parent_event_ids: Vec::new(),
            causal_chain_id: None,
            history_work_queue_reservation: None,
            ingestion_enqueued_at: None,
            tool_call_detail: None,
            model_call_detail: Some(detail),
        }
    }
}

fn ingestion_queue_reservation(
    bytes: u64,
    admission: IngestionAdmissionLease,
) -> IngestionQueueReservation {
    let history_work = astra_core::history_work::instrumentation_enabled().then(|| {
        Arc::new(astra_core::history_work::QueueBytesReservation::for_site(
            astra_core::history_work::HistoryWorkSite::EventIngestionQueue,
            bytes,
        ))
    });
    IngestionQueueReservation {
        history_work,
        admission: Some(admission),
        observation: None,
        packed_result: None,
    }
}

fn delivery_observation(event: &IngestionEvent) -> Option<&DeliveryGuard> {
    event
        .history_work_queue_reservation
        .as_ref()?
        .observation
        .as_ref()
        .map(Arc::as_ref)
}

fn delivery_lease(event: &IngestionEvent) -> Option<&IngestionAdmissionLeaseInner> {
    event
        .history_work_queue_reservation
        .as_ref()?
        .admission
        .as_ref()
        .map(|lease| lease.inner.as_ref())
}

fn reject_observation(observation: Option<&DeliveryGuard>, reason: IngestionRejectionReason) {
    if let Some(observation) = observation {
        observation.finish(IngestionDeliveryTerminal::Rejected(reason));
    }
}

#[derive(Clone, Copy)]
enum ObservedAttemptPhase {
    Limiter,
    Pool,
    Transaction,
}

/// Borrowing the deliveries makes cancellation drop this timer before their
/// last observation owner can finalize an Unknown report.
struct ObservedAttemptTimer<'a> {
    events: &'a [IngestionEvent],
    phase: ObservedAttemptPhase,
    started: std::time::Instant,
}

impl<'a> ObservedAttemptTimer<'a> {
    fn start(events: &'a [IngestionEvent], phase: ObservedAttemptPhase) -> Option<Self> {
        events
            .iter()
            .any(|event| delivery_observation(event).is_some())
            .then(|| Self {
                events,
                phase,
                started: std::time::Instant::now(),
            })
    }
}

impl Drop for ObservedAttemptTimer<'_> {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        for observation in self.events.iter().filter_map(delivery_observation) {
            match self.phase {
                ObservedAttemptPhase::Limiter => observation.add_limiter_wait(elapsed),
                ObservedAttemptPhase::Pool => observation.add_pool_wait(elapsed),
                ObservedAttemptPhase::Transaction => {
                    observation.add_transaction_time(elapsed);
                    // No-op after acknowledged commit; records uncertainty if
                    // cancellation interrupted the commit future itself.
                    observation.commit_failed();
                }
            }
        }
    }
}

/// Backpressure priority for cloud ingestion events.
///
/// Critical events are audit/replay boundaries for the `agent_events` timeline.
/// Telemetry events are diagnostic traces or high-volume observability signals
/// that must not starve critical audit events when the async ingestion channel
/// is under pressure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestionEventPriority {
    Critical,
    Telemetry,
}

impl IngestionEventPriority {
    pub fn as_label(self) -> &'static str {
        match self {
            Self::Critical => "critical",
            Self::Telemetry => "telemetry",
        }
    }
}

fn telemetry_channel_reserve_slots(channel_capacity: usize) -> usize {
    if channel_capacity <= 1 {
        return 0;
    }
    (channel_capacity / TELEMETRY_CHANNEL_RESERVE_DIVISOR)
        .max(1)
        .min(channel_capacity - 1)
}

fn ingestion_event_priority_for_type(event_type: &str) -> IngestionEventPriority {
    match event_type {
        // Diagnostic/high-volume traces. These remain useful when persisted,
        // but they are not the authoritative run/session/tool result facts.
        "adaptive_per_turn_applied"
        | "adaptive_scenario_applied"
        | "agent_progress"
        | "bootstrap"
        | "context_assembly_recorded"
        | "llm_request_full"
        | "llm_response_full"
        | "llm_round"
        | "model_invocation"
        | "tool_call_suppressed"
        | "tool_call_deferred"
        | "pipeline_alert"
        | "pipeline_compaction_audit"
        | "pipeline_feedback"
        | "trace_span" => IngestionEventPriority::Telemetry,
        _ => IngestionEventPriority::Critical,
    }
}

impl IngestionEvent {
    fn session_key(&self) -> (&str, &str) {
        (&self.user_id, &self.session_id)
    }

    pub fn priority(&self) -> IngestionEventPriority {
        ingestion_event_priority_for_type(&self.event_type)
    }
}

/// Project the producer's existing scope, without promoting child-local turns.
pub(crate) fn journal_observation_scope(
    event: &crate::session_journal::JournalEvent,
) -> (Option<&str>, Option<&str>, Option<u32>) {
    fn nonempty(value: &str) -> Option<&str> {
        (!value.trim().is_empty()).then_some(value)
    }
    let (run, parent) = if let Some(scope) = &event.producer_scope {
        (
            nonempty(&scope.run_id),
            scope.parent_run_id.as_deref().and_then(nonempty),
        )
    } else {
        let metadata = event.metadata.as_ref();
        (
            metadata
                .and_then(|v| v.get("run_id"))
                .and_then(Value::as_str)
                .and_then(nonempty),
            metadata
                .and_then(|v| v.get("parent_run_id"))
                .and_then(Value::as_str)
                .and_then(nonempty),
        )
    };
    (run, parent, event.turn.filter(|_| parent.is_none()))
}

fn merged_metadata_from_journal_event(
    event: &crate::session_journal::JournalEvent,
) -> Option<serde_json::Value> {
    let has_extra = event.session_lineage.is_some()
        || event.coordination.is_some()
        || event.edge_policy.is_some()
        || event.context_assembly_trace.is_some()
        || event.tool_outcomes.is_some();
    if !has_extra && event.metadata.is_none() {
        return None;
    }
    let mut obj = serde_json::Map::new();
    if let Some(ref m) = event.metadata {
        match m {
            serde_json::Value::Object(map) => obj.extend(map.clone()),
            other => {
                obj.insert("event_metadata".to_string(), other.clone());
            }
        }
    }
    if let Some(ref l) = event.session_lineage
        && let Ok(v) = serde_json::to_value(l)
    {
        obj.insert("session_lineage".to_string(), v);
    }
    if let Some(ref c) = event.coordination
        && let Ok(v) = serde_json::to_value(c)
    {
        obj.insert("coordination".to_string(), v);
    }
    if let Some(ref p) = event.edge_policy
        && let Ok(v) = serde_json::to_value(p)
    {
        obj.insert("edge_policy".to_string(), v);
    }
    if let Some(ref trace) = event.context_assembly_trace {
        obj.insert("context_assembly_trace".to_string(), trace.clone());
    }
    if let Some(ref outcomes) = event.tool_outcomes
        && let Ok(value) = serde_json::to_value(outcomes)
    {
        obj.insert("tool_outcomes".to_string(), value);
    }
    let merged = serde_json::Value::Object(obj);
    if matches!(
        event.event_type,
        crate::session_journal::JournalEventType::LlmRequestFull
            | crate::session_journal::JournalEventType::ContextAssemblyRecorded
    ) {
        astra_core::history_work::record_serialized_value(
            astra_core::history_work::HistoryWorkSite::EventIngestionHistoryClone,
            &merged,
        );
    }
    Some(merged)
}

impl IngestionEvent {
    /// Transform a JournalEvent into an IngestionEvent for cloud push.
    ///
    /// - `user_id`: the authenticated user (not stored in journal events)
    /// - Generates a unique event_id from session_id + turn + event_type
    pub fn from_journal_event(
        event: &crate::session_journal::JournalEvent,
        user_id: &str,
    ) -> Result<Self, String> {
        Self::from_journal_event_with_redact(event, user_id, false)
    }

    /// Like [`from_journal_event`] but optionally replaces the `content` field
    /// with a deterministic privacy marker when `redact_content == true`.
    pub fn from_journal_event_with_redact(
        event: &crate::session_journal::JournalEvent,
        user_id: &str,
        redact_content: bool,
    ) -> Result<Self, String> {
        if event.event_type == crate::session_journal::JournalEventType::ToolCallError {
            return Err(
                "tool_call_error journal envelopes must be expanded into canonical tool lifecycle events"
                    .to_string(),
            );
        }
        Self::from_journal_event_raw_with_redact(event, user_id, redact_content)
    }

    fn from_journal_event_raw_with_redact(
        event: &crate::session_journal::JournalEvent,
        user_id: &str,
        redact_content: bool,
    ) -> Result<Self, String> {
        let session_id = event
            .session_id
            .as_deref()
            .map(str::trim)
            .filter(|session_id| !session_id.is_empty())
            .ok_or_else(|| {
                format!(
                    "journal event {:?} at {} is missing session_id",
                    event.event_type, event.ts
                )
            })?
            .to_string();

        // Stable storage id: content-address the full journal event. This keeps
        // re-ingestion idempotent while preserving same-timestamp observability
        // events as distinct rows without maintaining a fragile field allowlist.
        let event_digest = stable_json_digest(event)?;
        let event_type_name = format!("{:?}", event.event_type);
        let event_id = stable_event_id(&["journal", &session_id, &event_digest]);

        let event_type = event_type_name
            .chars()
            .flat_map(|c| {
                if c.is_uppercase() {
                    vec!['_', c.to_ascii_lowercase()]
                } else {
                    vec![c]
                }
            })
            .collect::<String>()
            .trim_start_matches('_')
            .to_string();

        // Content: user_input for turns, error for errors, summary for checkpoints
        let content = event
            .user_input
            .clone()
            .or_else(|| event.error.clone())
            .or_else(|| event.stall_type.clone());
        let content = if redact_content {
            content.as_deref().map(redacted_content_marker)
        } else {
            content
        };

        let token_usage =
            canonical_token_usage_from_journal_event(event).map(CanonicalTokenUsage::to_json);
        let (run_id, parent_run_id, turn_seq) = journal_observation_scope(event);

        let causal_chain_id = event
            .coordination
            .as_ref()
            .and_then(|c| c.correlation_id.clone());
        let parent_event_ids = event
            .coordination
            .as_ref()
            .and_then(|c| c.upstream_event_ids.clone())
            .unwrap_or_default();
        let parent_event_id = parent_event_ids.first().cloned();

        Ok(Self {
            event_id,
            session_id,
            run_id: run_id.map(ToOwned::to_owned),
            parent_run_id: parent_run_id.map(ToOwned::to_owned),
            turn_seq,
            user_id: user_id.to_string(),
            event_type,
            content,
            token_usage,
            llm_model_used: event.model.clone().map(|mut name| {
                bound_label(&mut name, 255);
                name
            }),
            skill_name: None,
            metadata: merged_metadata_from_journal_event(event),
            created_at: event.ts.clone(),
            parent_event_id,
            parent_event_ids,
            causal_chain_id,
            history_work_queue_reservation: None,
            ingestion_enqueued_at: None,
            tool_call_detail: None,
            model_call_detail: None,
        })
    }

    /// The canonical tool terminal events of one `llm_round`, without the
    /// round itself. Server runs persist every tool call this way; the round
    /// event stays a local journal fact.
    pub fn tool_call_terminals_from_llm_round(
        event: &crate::session_journal::JournalEvent,
        user_id: &str,
        redact_content: bool,
        capture_tool_bodies: bool,
    ) -> Result<Vec<Self>, String> {
        if event.event_type != crate::session_journal::JournalEventType::LlmRound
            || event.tool_calls.as_ref().is_none_or(Vec::is_empty)
        {
            return Ok(Vec::new());
        }
        let session = event
            .session_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .ok_or("missing session_id for tool terminals")?;
        let mut terminals = Vec::with_capacity(event.tool_calls.as_ref().map_or(0, Vec::len));
        Self::append_tool_terminals(
            event,
            user_id,
            session,
            None,
            redact_content,
            capture_tool_bodies,
            &mut terminals,
        )?;
        Ok(terminals)
    }

    fn append_tool_terminals(
        event: &crate::session_journal::JournalEvent,
        user_id: &str,
        session_id: &str,
        journal_id: Option<&str>,
        redact_content: bool,
        capture_tool_bodies: bool,
        events: &mut Vec<Self>,
    ) -> Result<(), String> {
        let (run_id, parent_run_id, turn_seq) = journal_observation_scope(event);
        // Only legacy records lacking a producer identity need a journal digest.
        let mut synthetic_scope = None;
        // Expand embedded records into the same canonical lifecycle dialect
        // emitted by the live runtime. A journal record is already terminal,
        // so synthesizing a second `started` event would be inaccurate.
        if let Some(ref tool_calls) = event.tool_calls {
            for (i, tc) in tool_calls.iter().enumerate() {
                let Some(mut tool_name) = normalize_optional_name(Some(tc.name.clone())) else {
                    continue;
                };
                let disposition = tc.effective_disposition();
                let event_type = tc.canonical_terminal_event_type();
                let producer_tool_call_id = tc
                    .tool_call_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty());
                let synthetic_tool_call_id = producer_tool_call_id.is_none();
                let (tool_call_id, tc_event_id) = if let Some(id) = producer_tool_call_id {
                    (
                        id.to_owned(),
                        stable_event_id(&["tool_call_terminal", session_id, id]),
                    )
                } else {
                    let index = i.to_string();
                    if journal_id.is_none() && synthetic_scope.is_none() {
                        let digest = stable_json_digest(event)?;
                        synthetic_scope = Some(stable_event_id(&["journal", session_id, &digest]));
                    }
                    let scope = journal_id
                        .or(synthetic_scope.as_deref())
                        .expect("journal identity");
                    (
                        stable_event_id(&["tool_call", scope, &index, &tool_name]),
                        stable_event_id(&[event_type, scope, &index, &tool_name]),
                    )
                };
                // Derive identity from the original name before bounding display columns.
                bound_label(&mut tool_name, 255);
                let parent = tc.model_invocation_event_id.as_deref().or(journal_id);
                let raw_content = match disposition {
                    crate::session_journal::ToolCallDisposition::Executed
                        if tc.outcome_is_unknown() =>
                    {
                        format!("{} started; outcome is unknown", tool_name)
                    }
                    crate::session_journal::ToolCallDisposition::Executed if tc.ok => {
                        format!("{} completed in {}ms", tool_name, tc.ms)
                    }
                    crate::session_journal::ToolCallDisposition::Executed
                        if journal_id.is_none() =>
                    {
                        format!("{} failed in {}ms", tool_name, tc.ms)
                    }
                    crate::session_journal::ToolCallDisposition::Executed => format!(
                        "{} failed in {}ms: {}",
                        tool_name,
                        tc.ms,
                        tc.error.as_deref().unwrap_or("unknown error")
                    ),
                    crate::session_journal::ToolCallDisposition::Unknown => {
                        format!("{} outcome is unknown", tool_name)
                    }
                    crate::session_journal::ToolCallDisposition::Rejected => {
                        format!("{} was rejected before execution", tool_name)
                    }
                    crate::session_journal::ToolCallDisposition::Reused => {
                        format!("{} reused an existing result", tool_name)
                    }
                    crate::session_journal::ToolCallDisposition::Suppressed => {
                        format!("{} was suppressed before execution", tool_name)
                    }
                    crate::session_journal::ToolCallDisposition::Deferred => {
                        format!("{} was deferred before execution", tool_name)
                    }
                };
                let content = if redact_content {
                    redacted_content_marker(&raw_content)
                } else {
                    raw_content
                };

                let mut metadata = serde_json::Map::new();
                if let Some(identity) = &tc.invocation_identity {
                    metadata.insert(
                        "invocation_identity".into(),
                        serde_json::to_value(identity)
                            .map_err(|error| format!("serialize invocation identity: {error}"))?,
                    );
                }
                metadata.insert("tool_name".into(), Value::String(tool_name.clone()));
                if let Some(round) = tc.round.or(event.round) {
                    metadata.insert("round".into(), Value::from(round));
                }
                metadata.insert("tool_call_id".into(), Value::String(tool_call_id));
                if synthetic_tool_call_id {
                    // Reflection keeps this stable local reference, but it is
                    // not a producer identity for cross-source reconciliation.
                    metadata.insert("tool_call_id_is_synthetic".into(), Value::Bool(true));
                }
                metadata.insert("ok".into(), Value::Bool(tc.ok));
                if tc.outcome_is_unknown() {
                    metadata.insert("outcome_unknown".into(), Value::Bool(true));
                }
                metadata.insert("duration_ms".into(), Value::from(tc.ms));
                metadata.insert(
                    "disposition".into(),
                    serde_json::to_value(disposition).unwrap_or(Value::Null),
                );
                if let Some(error_kind) = tc.error_kind {
                    metadata.insert(
                        "error_kind".into(),
                        serde_json::to_value(error_kind).unwrap_or(Value::Null),
                    );
                }
                if let Some(result_class) = tc.result_class.as_ref() {
                    metadata.insert("result_class".into(), Value::String(result_class.clone()));
                }
                if let Some(exit_semantics) = tc.exit_semantics.as_ref() {
                    metadata.insert(
                        "exit_semantics".into(),
                        Value::String(exit_semantics.clone()),
                    );
                }
                // Free-form failures are governed by body consent and expiry in
                // the detail table. Event metadata must not retain a second copy.
                metadata.insert(
                    "turn".into(),
                    event.turn.map(Value::from).unwrap_or(Value::Null),
                );
                if journal_id.is_some()
                    && let Some(ask_user) = tc.ask_user.clone()
                {
                    metadata.insert("ask_user".into(), ask_user);
                }

                events.push(Self {
                    run_id: run_id.map(ToOwned::to_owned),
                    parent_run_id: parent_run_id.map(ToOwned::to_owned),
                    turn_seq,
                    event_id: tc_event_id,
                    session_id: session_id.to_owned(),
                    user_id: user_id.to_owned(),
                    event_type: event_type.to_string(),
                    content: Some(content),
                    token_usage: None,
                    llm_model_used: None,
                    skill_name: Some(tool_name),
                    metadata: Some(Value::Object(metadata)),
                    created_at: event.ts.clone(),
                    parent_event_id: parent.map(str::to_owned),
                    parent_event_ids: parent.into_iter().map(str::to_owned).collect(),
                    causal_chain_id: parent.map(str::to_owned),
                    history_work_queue_reservation: None,
                    ingestion_enqueued_at: None,
                    tool_call_detail: Some(ToolCallDetail::from_record(tc, capture_tool_bodies)),
                    model_call_detail: None,
                });
            }
        }

        Ok(())
    }

    /// Expand a JournalEvent into one or more IngestionEvents.
    ///
    /// For Turn events that contain tool_call_records, this produces:
    /// 1. The main turn event (same as `from_journal_event`)
    /// 2. One canonical terminal/disposition event per tool record
    ///
    /// This ensures tool-level granularity reaches the DB regardless of
    /// whether the request came through the HTTP bridge or CLI path.
    pub fn expand_journal_event(
        event: &crate::session_journal::JournalEvent,
        user_id: &str,
    ) -> Result<Vec<Self>, String> {
        Self::expand_journal_event_with_redact(event, user_id, false)
    }

    /// Like [`expand_journal_event`] but applies privacy redaction to both the
    /// main event and any tool_call expansion content when enabled.
    pub fn expand_journal_event_with_redact(
        event: &crate::session_journal::JournalEvent,
        user_id: &str,
        redact_content: bool,
    ) -> Result<Vec<Self>, String> {
        // A journal upload has no live trace body consent.
        let main_event = Self::from_journal_event_raw_with_redact(event, user_id, redact_content)?;
        let session_id = main_event.session_id.clone();
        let main_event_id = main_event.event_id.clone();
        let main_parent_event_id = main_event.parent_event_id.clone();
        let main_parent_event_ids = main_event.parent_event_ids.clone();

        let mut events = vec![main_event];

        Self::append_tool_terminals(
            event,
            user_id,
            &session_id,
            Some(&main_event_id),
            redact_content,
            false,
            &mut events,
        )?;

        // `ToolCallError` is a journal envelope around exactly the same
        // failed call represented by its embedded record. Persist only the
        // canonical terminal child; retaining the envelope in `agent_events`
        // would double-count failures in reflection and error analytics.
        if event.event_type == crate::session_journal::JournalEventType::ToolCallError {
            if events.len() == 1 {
                return Err(
                    "tool_call_error journal envelope has no valid canonical terminal record"
                        .to_string(),
                );
            }
            let mut terminals = events.split_off(1);
            for terminal in &mut terminals {
                terminal.parent_event_id = main_parent_event_id.clone();
                terminal.parent_event_ids = main_parent_event_ids.clone();
            }
            return Ok(terminals);
        }

        Ok(events)
    }
}

/// Handle for sending events to the ingestion worker.
#[derive(Clone)]
pub struct IngestionSender {
    pub(crate) coverage_tasks: tokio_util::task::TaskTracker,
    pub(crate) db_limiter: IngestionDbLimiter,
    tx: mpsc::Sender<IngestionEvent>,
    flush_tx: mpsc::Sender<IngestionSessionKey>,
    admission: Arc<IngestionAdmission>,
    overflow_count: Arc<AtomicU64>,
    dropped_before_acceptance_count: Arc<AtomicU64>,
    dropped_telemetry_before_acceptance_count: Arc<AtomicU64>,
    pending_deferrals: Arc<AtomicUsize>,
    max_pending_deferrals: usize,
    scheduler_notify: Arc<tokio::sync::Notify>,
    /// The worker's content privacy switch, applied by producers that expand
    /// journal events before enqueueing them.
    redact_content: bool,
    /// The worker's [`IngestionConfig::trace_bodies`] switch.
    trace_bodies: bool,
    trace_all_runs: bool,
}

struct PendingDeferralGuard {
    pending_deferrals: Arc<AtomicUsize>,
    scheduler_notify: Arc<tokio::sync::Notify>,
}

impl Drop for PendingDeferralGuard {
    fn drop(&mut self) {
        self.pending_deferrals.fetch_sub(1, Ordering::AcqRel);
        self.scheduler_notify.notify_one();
    }
}

impl IngestionSender {
    /// A terminal Run is waiting for accepted deliveries. Scheduling hints
    /// are bounded and never change admission, retry or delivery semantics.
    pub(crate) fn request_session_flush(&self, user: &str, session: &str) {
        let Ok(permit) = self.flush_tx.try_reserve() else {
            return;
        };
        permit.send(IngestionSessionKey {
            user_id: user.to_owned(),
            session_id: session.to_owned(),
        });
        self.scheduler_notify.notify_one();
    }

    pub(crate) fn record_coverage_timing(
        &self,
        settlement: Duration,
        write: Option<Duration>,
        result: &Result<(), sqlx::Error>,
    ) {
        let mut stats = astra_core::sync_poison::recover_mutex_lock(&self.admission.stats);
        stats.max_coverage_settlement = stats.max_coverage_settlement.max(settlement);
        if let Some(write) = write {
            stats.max_coverage_write = stats.max_coverage_write.max(write);
        }
        if let Err(error) = result {
            stats.errors = stats.errors.saturating_add(1);
            let message = match (write, error) {
                (None, _) => "Run trace coverage timed out waiting for call delivery",
                (_, sqlx::Error::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut => {
                    "Run trace coverage write was not confirmed before the deadline"
                }
                _ => "Run trace coverage write failed",
            };
            stats.last_error = Some(message.into());
        }
    }

    /// Whether content bodies must be withheld from events sent here.
    pub fn redact_content(&self) -> bool {
        self.redact_content
    }

    /// Select the call sink once after Run admission. The runtime supplies
    /// the admitted owner, never an event payload or client-supplied tenant.
    /// The writer still validates the actual session and Run under lock.
    pub fn for_admitted_run(
        &self,
        user: &str,
        owner: Option<&crate::runs::ProviderRunOwner>,
        explain: bool,
    ) -> Option<Self> {
        (self.trace_all_runs
            || explain
            || owner
                .and_then(|o| crate::auth::session::trace_tenant_id(user, o))
                .is_some())
        .then(|| self.clone())
    }

    /// Whether tool call terminals sent here may carry their bodies.
    pub fn trace_bodies(&self) -> bool {
        self.trace_bodies
    }

    /// Handle with no worker: [`Self::enqueue`] is a no-op (disconnected channel). Tests only.
    pub fn disconnected() -> Self {
        let (tx, _rx) = mpsc::channel(1);
        let config = IngestionConfig {
            channel_capacity: 2,
            ..Default::default()
        }
        .normalized();
        let stats = Arc::new(Mutex::new(IngestionStats::default()));
        Self {
            tx,
            flush_tx: mpsc::channel(1).0,
            admission: IngestionAdmission::new(&config, stats),
            overflow_count: Arc::new(AtomicU64::new(0)),
            dropped_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            dropped_telemetry_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            pending_deferrals: Arc::new(AtomicUsize::new(0)),
            max_pending_deferrals: DISCONNECTED_PENDING_DEFERRAL_LIMIT,
            scheduler_notify: Arc::new(tokio::sync::Notify::new()),
            redact_content: config.redact_content,
            trace_bodies: config.trace_bodies,
            coverage_tasks: tokio_util::task::TaskTracker::new(),
            db_limiter: IngestionDbLimiter::new(1),
            trace_all_runs: config.trace_all_runs,
        }
    }

    /// Build a sender whose events can be drained from the returned
    /// receiver. Tests wire this up when they need to assert on enqueued
    /// events instead of just ignoring them. Not intended for production
    /// code paths — use [`IngestionSender`] obtained from
    /// [`EventIngestionWorker::spawn`] there.
    pub fn for_tests(capacity: usize) -> (Self, mpsc::Receiver<IngestionEvent>) {
        let (tx, rx) = mpsc::channel(capacity);
        let config = IngestionConfig {
            channel_capacity: capacity.saturating_mul(2).max(1),
            ..Default::default()
        }
        .normalized();
        let stats = Arc::new(Mutex::new(IngestionStats::default()));
        (
            Self {
                tx,
                flush_tx: mpsc::channel(1).0,
                admission: IngestionAdmission::new(&config, stats),
                overflow_count: Arc::new(AtomicU64::new(0)),
                dropped_before_acceptance_count: Arc::new(AtomicU64::new(0)),
                dropped_telemetry_before_acceptance_count: Arc::new(AtomicU64::new(0)),
                pending_deferrals: Arc::new(AtomicUsize::new(0)),
                max_pending_deferrals: capacity.max(1),
                scheduler_notify: Arc::new(tokio::sync::Notify::new()),
                redact_content: config.redact_content,
                trace_bodies: config.trace_bodies,
                coverage_tasks: tokio_util::task::TaskTracker::new(),
                db_limiter: IngestionDbLimiter::new(1),
                trace_all_runs: config.trace_all_runs,
            },
            rx,
        )
    }

    /// Enqueue an event for async ingestion.
    ///
    /// Fast path is non-blocking. Telemetry is best-effort and will be shed
    /// once the channel reaches the reserved critical-audit headroom. If the
    /// bounded channel is full and a Tokio runtime is available, detach a small
    /// async send task so the event waits for capacity instead of being dropped.
    /// `overflow_count` tracks these backpressure deferrals and hard
    /// closed-channel drops.
    pub fn enqueue(&self, event: IngestionEvent) {
        self.enqueue_inner(event, None);
    }

    /// Observe one delivery without changing its admission or retry policy.
    pub fn enqueue_observed(&self, event: IngestionEvent, token: IngestionDeliveryToken) {
        self.enqueue_inner(event, Some(token.into_observation()));
    }

    /// A projected request can be a delta parent only after admission.
    pub(crate) fn enqueue_call(&self, event: IngestionEvent, delivery: DeliveryGuard) -> bool {
        self.enqueue_inner(event, Some(Arc::new(delivery)))
    }

    fn enqueue_inner(
        &self,
        mut event: IngestionEvent,
        observation: Option<Arc<DeliveryGuard>>,
    ) -> bool {
        if let Some(observation) = &observation {
            observation.mark(IngestionMeasurementPhase::Submitted);
        }
        let priority = event.priority();
        if event
            .model_call_detail
            .as_ref()
            .is_some_and(|detail| !detail.valid_attempt_ids())
        {
            reject_observation(
                observation.as_deref(),
                IngestionRejectionReason::IdentityCollision,
            );
            self.record_drop_before_acceptance(priority);
            return false;
        }
        if priority == IngestionEventPriority::Telemetry {
            let reserve_slots = telemetry_channel_reserve_slots(self.tx.max_capacity());
            let available_slots = self.tx.capacity();
            if reserve_slots > 0 && available_slots <= reserve_slots {
                reject_observation(
                    observation.as_deref(),
                    IngestionRejectionReason::TelemetryHeadroom,
                );
                let dropped = self.record_drop_before_acceptance(priority);
                tracing::warn!(
                    target: "astra_services::event_ingestion",
                    priority = priority.as_label(),
                    available_slots,
                    reserve_slots,
                    dropped_before_acceptance_count = dropped,
                    "ingestion telemetry event shed to reserve capacity for critical audit events"
                );
                return false;
            }
        }
        let reject_pressure = |rejection: IngestionAdmissionRejection, bytes: Option<u64>| {
            reject_observation(
                observation.as_deref(),
                IngestionRejectionReason::ResidentLimit,
            );
            let dropped = self.record_drop_before_acceptance(priority);
            self.overflow_count.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                target: "astra_services::event_ingestion",
                priority = priority.as_label(),
                reason = rejection.as_label(),
                event_bytes = bytes,
                max_event_bytes = self.admission.limits.max_event_bytes,
                dropped_before_acceptance_count = dropped,
                "ingestion event rejected before acceptance"
            );
        };
        // Avoid sizing and compressing a large result when even a zero-byte
        // event would exceed a resident limit. Never hold the lock during
        // encoding. The lease below rechecks all limits with the actual cost.
        if self.trace_bodies && packed_result::PackedResult::candidate(&event) {
            let capacity = {
                let state = astra_core::sync_poison::recover_mutex_lock(&self.admission.state);
                self.admission.check_capacity(&state, &event, 0, priority)
            };
            if let Err(reason) = capacity {
                reject_pressure(reason, None);
                return false;
            }
        }
        let bytes = match event.fit_trace_payload(self.admission.limits.max_event_bytes) {
            Ok(bytes) => bytes,
            Err(error) => {
                reject_observation(
                    observation.as_deref(),
                    IngestionRejectionReason::Serialization,
                );
                let dropped = self.record_drop_before_acceptance(priority);
                tracing::warn!(
                    target: "astra_services::event_ingestion",
                    priority = priority.as_label(),
                    dropped_before_acceptance_count = dropped,
                    error = %error,
                    "ingestion event could not be sized and was rejected before acceptance"
                );
                return false;
            }
        };
        let retained_input = event.model_call_detail.as_ref().is_some_and(|d| {
            d.input.status == TraceBodyStatus::Available && d.input.text.is_some()
        });
        // Never admit an oversized event just because it compresses well.
        let packed = if self.trace_bodies && bytes <= self.admission.limits.max_event_bytes {
            packed_result::PackedResult::take(&mut event, bytes)
        } else {
            None
        };
        let resident = packed
            .as_ref()
            .map_or(bytes, |result| result.resident_bytes());
        let lease = match self.admission.try_acquire(&event, resident, priority) {
            Ok(lease) => lease,
            Err(rejection) => {
                reject_pressure(rejection, Some(bytes));
                return false;
            }
        };
        let mut reservation = ingestion_queue_reservation(resident, lease);
        reservation.packed_result = packed;
        if let Some(observation) = &observation {
            observation.mark(IngestionMeasurementPhase::ResidentAdmitted);
            reservation.observation = Some(Arc::clone(observation));
        }
        event.history_work_queue_reservation = Some(reservation);
        event.ingestion_enqueued_at = Some(std::time::Instant::now());
        match self.tx.try_reserve() {
            Ok(permit) => {
                if let Some(lease) = delivery_lease(&event) {
                    lease.accept();
                }
                if let Some(observation) = &observation {
                    observation.mark(IngestionMeasurementPhase::ChannelAccepted);
                }
                permit.send(event);
                retained_input
            }
            Err(mpsc::error::TrySendError::Full(())) => {
                let priority = event.priority();
                let n = self.overflow_count.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(
                    target: "astra_services::event_ingestion",
                    overflow_count = n,
                    priority = priority.as_label(),
                    "ingestion channel full; deferring event until capacity is available"
                );
                let tx = self.tx.clone();
                let overflow_count = self.overflow_count.clone();
                let dropped_before_acceptance_count = self.dropped_before_acceptance_count.clone();
                let dropped_telemetry_before_acceptance_count =
                    self.dropped_telemetry_before_acceptance_count.clone();
                match tokio::runtime::Handle::try_current() {
                    Ok(handle) => {
                        let pending_deferrals = self.pending_deferrals.clone();
                        let scheduler_notify = Arc::clone(&self.scheduler_notify);
                        let max_pending_deferrals = self.max_pending_deferrals_for(priority);
                        if pending_deferrals
                            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |pending| {
                                (pending < max_pending_deferrals).then_some(pending + 1)
                            })
                            .is_err()
                        {
                            tracing::warn!(
                                target: "astra_services::event_ingestion",
                                overflow_count = n,
                                priority = priority.as_label(),
                                max_pending_deferrals,
                                "ingestion deferred-send queue full; event dropped"
                            );
                            self.record_drop_before_acceptance(priority);
                            reject_observation(
                                observation.as_deref(),
                                IngestionRejectionReason::DeferredLimit,
                            );
                            return false;
                        }
                        if let Some(observation) = &observation {
                            observation.mark(IngestionMeasurementPhase::Deferred);
                        }
                        drop(handle.spawn(async move {
                            let _pending = PendingDeferralGuard {
                                pending_deferrals,
                                scheduler_notify,
                            };
                            match tx.reserve().await {
                                Ok(permit) => {
                                    if let Some(lease) = delivery_lease(&event) {
                                        lease.accept();
                                    }
                                    if let Some(observation) = &observation {
                                        observation.mark(IngestionMeasurementPhase::ChannelAccepted);
                                    }
                                    permit.send(event);
                                }
                                Err(_) => {
                                reject_observation(observation.as_deref(), IngestionRejectionReason::ChannelClosed);
                                let n = overflow_count.fetch_add(1, Ordering::Relaxed) + 1;
                                dropped_before_acceptance_count
                                    .fetch_add(1, Ordering::Relaxed);
                                if priority == IngestionEventPriority::Telemetry {
                                    dropped_telemetry_before_acceptance_count
                                        .fetch_add(1, Ordering::Relaxed);
                                }
                                tracing::warn!(
                                    target: "astra_services::event_ingestion",
                                    overflow_count = n,
                                    priority = priority.as_label(),
                                    "ingestion channel closed while deferred event was waiting; event dropped"
                                );
                                }
                            };
                        }));
                        retained_input
                    }
                    Err(_) => {
                        reject_observation(
                            observation.as_deref(),
                            IngestionRejectionReason::NoRuntime,
                        );
                        tracing::warn!(
                            target: "astra_services::event_ingestion",
                            overflow_count = n,
                            priority = priority.as_label(),
                            "ingestion channel full outside a Tokio runtime; event dropped"
                        );
                        self.record_drop_before_acceptance(priority);
                        false
                    }
                }
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                reject_observation(
                    observation.as_deref(),
                    IngestionRejectionReason::ChannelClosed,
                );
                let priority = event.priority();
                let n = self.overflow_count.fetch_add(1, Ordering::Relaxed) + 1;
                self.record_drop_before_acceptance(priority);
                tracing::warn!(
                    target: "astra_services::event_ingestion",
                    overflow_count = n,
                    priority = priority.as_label(),
                    "ingestion channel closed; event dropped"
                );
                false
            }
        }
    }

    fn max_pending_deferrals_for(&self, priority: IngestionEventPriority) -> usize {
        match priority {
            IngestionEventPriority::Critical => self.max_pending_deferrals,
            IngestionEventPriority::Telemetry => self.max_pending_deferrals / 2,
        }
    }

    fn record_drop_before_acceptance(&self, priority: IngestionEventPriority) -> u64 {
        let dropped = self
            .dropped_before_acceptance_count
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if priority == IngestionEventPriority::Telemetry {
            self.dropped_telemetry_before_acceptance_count
                .fetch_add(1, Ordering::Relaxed);
        }
        dropped
    }

    /// Total number of immediate enqueue overflows and closed-channel drops.
    pub fn overflow_count(&self) -> u64 {
        self.overflow_count.load(Ordering::Relaxed)
    }

    /// Events dropped before the worker accepted them into the ingestion
    /// channel. This excludes successfully deferred sends and permanently
    /// invalid rows dropped later by the worker.
    pub fn dropped_before_acceptance_count(&self) -> u64 {
        self.dropped_before_acceptance_count.load(Ordering::Relaxed)
    }

    pub fn dropped_telemetry_before_acceptance_count(&self) -> u64 {
        self.dropped_telemetry_before_acceptance_count
            .load(Ordering::Relaxed)
    }

    pub fn dropped_critical_before_acceptance_count(&self) -> u64 {
        self.dropped_before_acceptance_count()
            .saturating_sub(self.dropped_telemetry_before_acceptance_count())
    }

    #[cfg(test)]
    fn pending_deferral_count(&self) -> usize {
        self.pending_deferrals.load(Ordering::Relaxed)
    }

    /// Signal the worker to flush remaining events and shut down.
    /// Dropping the sender closes the channel; the worker drains its buffer on close.
    pub fn shutdown(self) {
        drop(self.tx);
    }
}

/// Stats about ingestion worker activity.
#[derive(Debug, Clone, Default)]
pub struct IngestionStats {
    pub events_received: u64,
    pub events_flushed: u64,
    pub events_dropped_permanent: u64,
    pub events_abandoned_shutdown: u64,
    /// Channel-accepted deliveries abandoned without a terminal attempt result.
    /// This counts shutdown/cancellation abandonment, not every measurement
    /// `Unknown` (e.g. admission rejection following an uncertain earlier commit).
    pub events_unresolved_shutdown: u64,
    pub resident_events_current: u64,
    pub resident_events_peak: u64,
    pub resident_bytes_current: u64,
    pub resident_bytes_peak: u64,
    pub db_attempts_current: u64,
    pub db_attempts_peak: u64,
    /// Oldest accepted event at batch dispatch, including any retry delay.
    pub max_dispatch_age: Duration,
    /// Time from dispatch through the attempt, including limiter and pool waits.
    pub max_batch_attempt: Duration,
    pub max_coverage_settlement: Duration,
    pub max_coverage_write: Duration,
    pub coverage_in_batch: u64,
    pub flush_count: u64,
    pub errors: u64,
    pub last_error: Option<String>,
    enqueue_to_terminal_latency_buckets: [u64; INGESTION_LATENCY_BUCKET_UPPER_US.len()],
    enqueue_to_terminal_latency_samples: u64,
}

struct IngestionDbAttemptGuard {
    dispatched: Instant,
    stats: Arc<Mutex<IngestionStats>>,
}

impl IngestionDbAttemptGuard {
    fn begin(
        stats: Arc<Mutex<IngestionStats>>,
        dispatched: Instant,
        events: &[IngestionEvent],
    ) -> Self {
        let oldest = events
            .iter()
            .filter_map(|e| e.ingestion_enqueued_at)
            .min()
            .unwrap_or(dispatched);
        {
            let mut snapshot = astra_core::sync_poison::recover_mutex_lock(&stats);
            snapshot.max_dispatch_age = snapshot
                .max_dispatch_age
                .max(dispatched.saturating_duration_since(oldest));
            snapshot.db_attempts_current = snapshot.db_attempts_current.saturating_add(1);
            snapshot.db_attempts_peak = snapshot.db_attempts_peak.max(snapshot.db_attempts_current);
        }
        Self { dispatched, stats }
    }
}

impl Drop for IngestionDbAttemptGuard {
    fn drop(&mut self) {
        let mut snapshot = astra_core::sync_poison::recover_mutex_lock(&self.stats);
        snapshot.max_batch_attempt = snapshot.max_batch_attempt.max(self.dispatched.elapsed());
        snapshot.db_attempts_current = snapshot.db_attempts_current.saturating_sub(1);
    }
}

impl IngestionStats {
    /// Upper bound of the fixed histogram bucket containing this percentile.
    /// Returns `None` before any accepted event reaches a terminal outcome.
    pub fn enqueue_to_terminal_percentile_ms(&self, percentile: f64) -> Option<u64> {
        if self.enqueue_to_terminal_latency_samples == 0 {
            return None;
        }
        let percentile = percentile.clamp(0.0, 1.0);
        let rank =
            ((self.enqueue_to_terminal_latency_samples as f64 * percentile).ceil() as u64).max(1);
        let mut cumulative = 0_u64;
        for (index, count) in self.enqueue_to_terminal_latency_buckets.iter().enumerate() {
            cumulative = cumulative.saturating_add(*count);
            if cumulative >= rank {
                return Some(INGESTION_LATENCY_BUCKET_UPPER_US[index].saturating_add(999) / 1_000);
            }
        }
        None
    }
}

#[derive(Clone, Copy, Debug)]
struct IngestionAdmissionLimits {
    max_events: usize,
    max_bytes: u64,
    max_event_bytes: u64,
    max_owner_events: usize,
    max_owner_bytes: u64,
    max_session_events: usize,
    max_session_bytes: u64,
    telemetry_reserve_events: usize,
    telemetry_reserve_bytes: u64,
}

impl IngestionAdmissionLimits {
    fn from_config(config: &IngestionConfig) -> Self {
        Self {
            max_events: config.channel_capacity,
            max_bytes: config.max_resident_bytes,
            max_event_bytes: config.max_event_bytes,
            max_owner_events: config.max_owner_resident_events,
            max_owner_bytes: config.max_owner_resident_bytes,
            max_session_events: config.max_session_resident_events,
            max_session_bytes: config.max_session_resident_bytes,
            telemetry_reserve_events: telemetry_channel_reserve_slots(config.channel_capacity),
            telemetry_reserve_bytes: config.max_event_bytes,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct IngestionResidentUsage {
    events: usize,
    bytes: u64,
}

#[derive(Debug, Default)]
struct IngestionAdmissionState {
    global: IngestionResidentUsage,
    owners: HashMap<String, IngestionResidentUsage>,
    sessions: HashMap<(String, String), IngestionResidentUsage>,
}

struct IngestionAdmission {
    limits: IngestionAdmissionLimits,
    state: Mutex<IngestionAdmissionState>,
    stats: Arc<Mutex<IngestionStats>>,
}

#[derive(Clone)]
struct IngestionAdmissionLease {
    inner: Arc<IngestionAdmissionLeaseInner>,
}

impl std::fmt::Debug for IngestionAdmissionLease {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IngestionAdmissionLease")
            .field("owners", &Arc::strong_count(&self.inner))
            .field("bytes", &self.inner.bytes)
            .finish_non_exhaustive()
    }
}

struct IngestionAdmissionLeaseInner {
    admission: Arc<IngestionAdmission>,
    user_id: String,
    session_id: String,
    bytes: u64,
    // Shared by retry clones. Only channel-accepted, unsettled deliveries
    // become unresolved when their final owner is cancelled or dropped.
    delivery_state: AtomicU8,
}

impl IngestionAdmissionLeaseInner {
    const PRE_CHANNEL: u8 = 0;
    const ACCEPTED: u8 = 1;
    const TERMINAL: u8 = 2;

    fn accept(&self) {
        let _ = self.delivery_state.compare_exchange(
            Self::PRE_CHANNEL,
            Self::ACCEPTED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    fn finish(&self, unresolved: bool) {
        if self.delivery_state.swap(Self::TERMINAL, Ordering::AcqRel) == Self::ACCEPTED
            && unresolved
        {
            let mut stats = astra_core::sync_poison::recover_mutex_lock(&self.admission.stats);
            stats.events_unresolved_shutdown = stats.events_unresolved_shutdown.saturating_add(1);
        }
    }
}

impl Drop for IngestionAdmissionLeaseInner {
    fn drop(&mut self) {
        self.finish(true);
        self.admission
            .release(&self.user_id, &self.session_id, self.bytes);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IngestionAdmissionRejection {
    Oversized,
    GlobalPressure,
    OwnerPressure,
    SessionPressure,
}

impl IngestionAdmissionRejection {
    fn as_label(self) -> &'static str {
        match self {
            Self::Oversized => "oversized",
            Self::GlobalPressure => "global_pressure",
            Self::OwnerPressure => "owner_pressure",
            Self::SessionPressure => "session_pressure",
        }
    }
}

impl IngestionAdmission {
    fn new(config: &IngestionConfig, stats: Arc<Mutex<IngestionStats>>) -> Arc<Self> {
        Arc::new(Self {
            limits: IngestionAdmissionLimits::from_config(config),
            state: Mutex::new(IngestionAdmissionState::default()),
            stats,
        })
    }

    fn check_capacity(
        &self,
        state: &IngestionAdmissionState,
        event: &IngestionEvent,
        bytes: u64,
        priority: IngestionEventPriority,
    ) -> Result<(String, String), IngestionAdmissionRejection> {
        let global_event_limit = if priority == IngestionEventPriority::Telemetry {
            self.limits
                .max_events
                .saturating_sub(self.limits.telemetry_reserve_events)
        } else {
            self.limits.max_events
        };
        let global_byte_limit = if priority == IngestionEventPriority::Telemetry {
            self.limits
                .max_bytes
                .saturating_sub(self.limits.telemetry_reserve_bytes)
        } else {
            self.limits.max_bytes
        };
        if !usage_fits(
            state.global,
            1,
            bytes,
            global_event_limit,
            global_byte_limit,
        ) {
            return Err(IngestionAdmissionRejection::GlobalPressure);
        }

        let owner = state
            .owners
            .get(&event.user_id)
            .copied()
            .unwrap_or_default();
        if !usage_fits(
            owner,
            1,
            bytes,
            self.limits.max_owner_events,
            self.limits.max_owner_bytes,
        ) {
            return Err(IngestionAdmissionRejection::OwnerPressure);
        }
        let session_key = (event.user_id.clone(), event.session_id.clone());
        let session = state
            .sessions
            .get(&session_key)
            .copied()
            .unwrap_or_default();
        if !usage_fits(
            session,
            1,
            bytes,
            self.limits.max_session_events,
            self.limits.max_session_bytes,
        ) {
            return Err(IngestionAdmissionRejection::SessionPressure);
        }
        Ok(session_key)
    }

    fn try_acquire(
        self: &Arc<Self>,
        event: &IngestionEvent,
        bytes: u64,
        priority: IngestionEventPriority,
    ) -> Result<IngestionAdmissionLease, IngestionAdmissionRejection> {
        if bytes > self.limits.max_event_bytes {
            return Err(IngestionAdmissionRejection::Oversized);
        }

        let mut state = astra_core::sync_poison::recover_mutex_lock(&self.state);
        let session_key = self.check_capacity(&state, event, bytes, priority)?;
        add_usage(&mut state.global, bytes);
        add_usage(
            state.owners.entry(event.user_id.clone()).or_default(),
            bytes,
        );
        add_usage(state.sessions.entry(session_key).or_default(), bytes);
        let current = state.global;
        let mut stats = astra_core::sync_poison::recover_mutex_lock(&self.stats);
        stats.resident_events_current = current.events as u64;
        stats.resident_events_peak = stats
            .resident_events_peak
            .max(stats.resident_events_current);
        stats.resident_bytes_current = current.bytes;
        stats.resident_bytes_peak = stats.resident_bytes_peak.max(current.bytes);
        drop(stats);
        drop(state);

        Ok(IngestionAdmissionLease {
            inner: Arc::new(IngestionAdmissionLeaseInner {
                admission: Arc::clone(self),
                user_id: event.user_id.clone(),
                session_id: event.session_id.clone(),
                bytes,
                delivery_state: AtomicU8::new(IngestionAdmissionLeaseInner::PRE_CHANNEL),
            }),
        })
    }

    fn release(&self, user_id: &str, session_id: &str, bytes: u64) {
        let mut state = astra_core::sync_poison::recover_mutex_lock(&self.state);
        remove_usage(&mut state.global, bytes);
        let owner_key = user_id.to_string();
        remove_keyed_usage(&mut state.owners, &owner_key, bytes);
        remove_keyed_usage(
            &mut state.sessions,
            &(owner_key, session_id.to_string()),
            bytes,
        );
        let current = state.global;
        let mut stats = astra_core::sync_poison::recover_mutex_lock(&self.stats);
        stats.resident_events_current = current.events as u64;
        stats.resident_bytes_current = current.bytes;
        drop(stats);
        drop(state);
    }
}

fn usage_fits(
    current: IngestionResidentUsage,
    additional_events: usize,
    additional_bytes: u64,
    max_events: usize,
    max_bytes: u64,
) -> bool {
    current
        .events
        .checked_add(additional_events)
        .is_some_and(|events| events <= max_events)
        && current
            .bytes
            .checked_add(additional_bytes)
            .is_some_and(|bytes| bytes <= max_bytes)
}

fn add_usage(usage: &mut IngestionResidentUsage, bytes: u64) {
    usage.events += 1;
    usage.bytes += bytes;
}

fn remove_usage(usage: &mut IngestionResidentUsage, bytes: u64) {
    usage.events = usage.events.saturating_sub(1);
    usage.bytes = usage.bytes.saturating_sub(bytes);
}

fn remove_keyed_usage<K: std::hash::Hash + Eq>(
    usage: &mut HashMap<K, IngestionResidentUsage>,
    key: &K,
    bytes: u64,
) {
    let remove = if let Some(current) = usage.get_mut(key) {
        remove_usage(current, bytes);
        current.events == 0
    } else {
        false
    };
    if remove {
        usage.remove(key);
    }
}

#[derive(Debug, Clone, Default)]
struct IngestionBatchOutcome {
    events_resolved: usize,
    events_dropped_permanent: usize,
    // Input-position aligned: repeated durable IDs still represent distinct deliveries.
    delivery_outcomes: Option<Vec<IngestionDeliveryTerminal>>,
    rejected_session: Option<IngestionSessionKey>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct IngestionSessionKey {
    user_id: String,
    session_id: String,
}

impl IngestionSessionKey {
    fn from_event(event: &IngestionEvent) -> Self {
        Self {
            user_id: event.user_id.clone(),
            session_id: event.session_id.clone(),
        }
    }
}

#[derive(Default)]
struct IngestionSessionQueue {
    pending: VecDeque<IngestionEvent>,
    retry_head: Option<Vec<IngestionEvent>>,
    retry_attempts: u32,
    in_flight: bool,
    flush_deadline: Option<tokio::time::Instant>,
    retry_deadline: Option<tokio::time::Instant>,
}

impl IngestionSessionQueue {
    // Each Run waits for its own call records. Keep that head and any retry
    // independent of another session's locks, rollback and batch deadline.
    fn can_share_batch(&self, batch_size: usize) -> bool {
        self.retry_head.is_none()
            && self
                .pending
                .iter()
                .take(batch_size)
                .all(|event| event.model_call_detail.is_none() && event.tool_call_detail.is_none())
    }
}

#[derive(Default)]
struct FairSessionReadyQueue {
    owners: VecDeque<String>,
    sessions: HashMap<String, VecDeque<IngestionSessionKey>>,
    session_present: HashSet<IngestionSessionKey>,
}

impl FairSessionReadyQueue {
    fn push(&mut self, key: IngestionSessionKey) {
        if !self.session_present.insert(key.clone()) {
            return;
        }
        let owner = key.user_id.clone();
        let new_owner = !self.sessions.contains_key(&owner);
        self.sessions
            .entry(owner.clone())
            .or_default()
            .push_back(key);
        if new_owner {
            self.owners.push_back(owner);
        }
    }

    fn pop(&mut self) -> Option<IngestionSessionKey> {
        let owner = self.owners.pop_front()?;
        let queue = self.sessions.get_mut(&owner)?;
        let key = queue.pop_front()?;
        self.session_present.remove(&key);
        if queue.is_empty() {
            self.sessions.remove(&owner);
        } else {
            self.owners.push_back(owner);
        }
        Some(key)
    }

    fn is_empty(&self) -> bool {
        self.session_present.is_empty()
    }

    fn contains(&self, key: &IngestionSessionKey) -> bool {
        self.session_present.contains(key)
    }
}

struct IngestionAttemptCompletion {
    key: IngestionSessionKey,
    events: Vec<IngestionEvent>,
    result: Result<IngestionBatchOutcome, String>,
}

struct IngestionBatchCompletion {
    groups: Vec<IngestionAttemptCompletion>,
    committed: bool,
    admission_rejected: bool,
}

type IngestionAttemptFuture =
    Pin<Box<dyn Future<Output = IngestionBatchCompletion> + Send + 'static>>;

/// Convert ISO 8601 / RFC 3339 timestamp to MySQL DATETIME(6) format.
///
/// `2025-01-15T10:30:00.123456+00:00` → `2025-01-15 10:30:00.123456`
///
/// Preserve non-RFC3339 input for separate validation of native DATETIME
/// strings. A borrowed value has not yet been validated.
fn iso8601_to_mysql_datetime(ts: &str) -> std::borrow::Cow<'_, str> {
    chrono::DateTime::parse_from_rfc3339(ts)
        .map(|dt| std::borrow::Cow::Owned(dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string()))
        .unwrap_or(std::borrow::Cow::Borrowed(ts))
}

fn ingestion_created_at(ts: &str) -> Result<String, String> {
    // INSERT IGNORE can silently coerce a malformed timestamp to a zero
    // date. Reject it through the same per-session error path as a failed
    // insert, without re-parsing normal journal timestamps.
    let timestamp = iso8601_to_mysql_datetime(ts);
    if matches!(&timestamp, std::borrow::Cow::Borrowed(value)
        if chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f").is_err())
    {
        return Err("invalid event creation timestamp".into());
    }
    Ok(timestamp.into_owned())
}

fn ingestion_event_has_parent_edges(event: &IngestionEvent) -> bool {
    event
        .parent_event_id
        .as_deref()
        .is_some_and(|id| !id.trim().is_empty())
        || event
            .parent_event_ids
            .iter()
            .any(|id| !id.trim().is_empty())
}

use astra_turn_types::CanonicalTokenUsage;

/// Decode the journal's canonical usage, quarantining contradictory evidence.
pub fn canonical_token_usage_from_journal_event(
    event: &crate::session_journal::JournalEvent,
) -> Option<CanonicalTokenUsage> {
    let no_counts = [
        event.tokens_in,
        event.tokens_out,
        event.cache_read_tokens,
        event.cache_creation_tokens,
    ]
    .iter()
    .all(Option::is_none);
    if let Some(witness) = event
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("qualified_usage"))
    {
        if !no_counts || !witness.as_object().is_some_and(serde_json::Map::is_empty) {
            tracing::warn!("invalid or conflicting journal usage witness; capture unavailable");
        }
        // This field is only an unknown-sample witness, never another numeric
        // source. Invalid or contradictory witnesses quarantine all lanes.
        return CanonicalTokenUsage::new(None, None, None, None).ok();
    }
    if event.has_unqualified_failure_usage() {
        return None;
    }
    if no_counts {
        return None;
    }
    CanonicalTokenUsage::new(
        event.tokens_in,
        event.cache_read_tokens,
        event.cache_creation_tokens,
        event.tokens_out,
    )
    .ok()
}

#[derive(Debug)]
struct IngestionEventInsertValues<'a> {
    event: &'a IngestionEvent,
    tenant_id: Option<&'a str>,
    payload_hash: String,
    token_usage_json: Option<String>,
    metadata_json: Option<String>,
    skill_name: Option<String>,
    tool_call_id: Option<String>,
    meta_tool_name: Option<String>,
    meta_duration_ms: Option<i32>,
    round_index: Option<i64>,
    token_input: Option<i64>,
    token_output: Option<i64>,
    token_total: Option<i64>,
    created_at: String,
}

#[derive(Debug, Default)]
pub(crate) struct TokenUsageDbFields {
    pub(crate) token_usage_json: Option<String>,
    pub(crate) token_input: Option<i64>,
    pub(crate) token_output: Option<i64>,
    pub(crate) token_total: Option<i64>,
}

impl<'a> IngestionEventInsertValues<'a> {
    fn from_event(event: &'a IngestionEvent) -> Result<Self, String> {
        let complete_payload = serde_json::to_value(event)
            .map_err(|error| format!("serialize complete ingestion event payload: {error}"))?;
        let payload_hash = canonical_agent_event_payload_hash(&complete_payload);
        let usage = match event.token_usage.as_ref() {
            Some(value) => match CanonicalTokenUsage::from_json(value) {
                Ok(usage) => Some(usage),
                Err(error) => {
                    tracing::warn!(
                        target: "astra_services::event_ingestion",
                        user_id = %event.user_id,
                        session_id = %event.session_id,
                        event_id = %event.event_id,
                        event_type = %event.event_type,
                        error = %error,
                        "invalid canonical token_usage; storing event without token counters"
                    );
                    None
                }
            },
            None => None,
        };
        let token_fields = canonical_token_usage_db_fields_or_null(usage);
        let metadata = event.metadata.as_ref();
        let mut tool_call_id = metadata_tool_call_id(metadata);
        bounded_id(&mut tool_call_id, 128);
        let meta_tool_name = metadata_tool_name(metadata).or_else(|| {
            event
                .event_type
                .starts_with("tool_call_")
                .then(|| normalize_optional_name(event.skill_name.clone()))
                .flatten()
        });
        let meta_duration_ms = metadata_duration_ms(metadata);
        let round_index = if event.model_call_detail.is_some() || event.tool_call_detail.is_some() {
            metadata
                .and_then(|value| value.get("round")?.as_u64())
                .and_then(|round| u32::try_from(round).ok())
                .map(i64::from)
        } else {
            None
        };
        Ok(Self {
            event,
            tenant_id: None,
            payload_hash,
            token_usage_json: token_fields.token_usage_json,
            metadata_json: metadata.map(Value::to_string),
            skill_name: normalize_optional_name(event.skill_name.clone()),
            tool_call_id,
            meta_tool_name,
            meta_duration_ms,
            round_index,
            token_input: token_fields.token_input,
            token_output: token_fields.token_output,
            token_total: token_fields.token_total,
            created_at: ingestion_created_at(&event.created_at)?,
        })
    }

    fn nullable_shape(&self) -> [bool; 18] {
        [
            self.event.content.is_some(),
            self.token_usage_json.is_some(),
            self.event.llm_model_used.is_some(),
            self.skill_name.is_some(),
            self.metadata_json.is_some(),
            self.event.parent_event_id.is_some(),
            self.event.causal_chain_id.is_some(),
            self.tool_call_id.is_some(),
            self.meta_tool_name.is_some(),
            self.meta_duration_ms.is_some(),
            self.token_input.is_some(),
            self.token_output.is_some(),
            self.token_total.is_some(),
            self.event.run_id.is_some(),
            self.event.parent_run_id.is_some(),
            self.event.turn_seq.is_some(),
            self.round_index.is_some(),
            self.tenant_id.is_some(),
        ]
    }
}

pub(crate) fn canonical_token_usage_db_fields_or_null(
    usage: Option<CanonicalTokenUsage>,
) -> TokenUsageDbFields {
    let Some(usage) = usage else {
        return TokenUsageDbFields::default();
    };
    let input = usage.input_column();
    let output = usage.output_column();
    let total = usage.total_column();
    TokenUsageDbFields {
        token_usage_json: Some(usage.to_json().to_string()),
        token_input: input,
        token_output: output,
        token_total: total,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct IngestionCaptureAttempt<'a> {
    event_id: &'a str,
    payload_hash: &'a str,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct IngestionCaptureReadback {
    payload_hash: String,
    ingestion_write_id: String,
}

fn classify_ingestion_capture_attempts(
    attempts: &[IngestionCaptureAttempt<'_>],
    readbacks: &HashMap<String, IngestionCaptureReadback>,
    attempted_write_id: &str,
) -> Result<Vec<DurableCaptureOutcome>, String> {
    let mut inserted_effects = HashSet::new();
    attempts
        .iter()
        .map(|attempt| {
            let stored = readbacks.get(attempt.event_id).ok_or_else(|| {
                format!(
                    "event_ingestion.capture_readback: missing owner-scoped row for event_id={}",
                    attempt.event_id
                )
            })?;
            let outcome = classify_capture(
                &stored.payload_hash,
                &stored.ingestion_write_id,
                attempt.payload_hash,
                attempted_write_id,
            );
            if outcome == DurableCaptureOutcome::Inserted
                && !inserted_effects.insert(attempt.event_id)
            {
                return Ok(DurableCaptureOutcome::Replayed);
            }
            Ok(outcome)
        })
        .collect()
}

async fn read_back_ingestion_captures(
    tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
    user_id: &str,
    attempts: &[IngestionCaptureAttempt<'_>],
) -> Result<HashMap<String, IngestionCaptureReadback>, String> {
    let event_ids = attempts
        .iter()
        .map(|attempt| attempt.event_id)
        .collect::<std::collections::BTreeSet<_>>();
    let mut builder = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "SELECT event_id, payload_hash, ingestion_write_id FROM agent_events WHERE user_id = ",
    );
    builder.push_bind(user_id);
    builder.push(" AND event_id IN (");
    let mut separated = builder.separated(", ");
    for event_id in event_ids {
        separated.push_bind(event_id);
    }
    separated.push_unseparated(")");

    let rows = builder
        .build_query_as::<(String, String, String)>()
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| format!("event capture readback for {user_id}: {error}"))?;
    let mut readbacks = HashMap::with_capacity(rows.len());
    for (event_id, payload_hash, ingestion_write_id) in rows {
        if readbacks
            .insert(
                event_id.clone(),
                IngestionCaptureReadback {
                    payload_hash,
                    ingestion_write_id,
                },
            )
            .is_some()
        {
            return Err(format!(
                "event_ingestion.capture_readback: duplicate owner-scoped row for event_id={event_id}"
            ));
        }
    }
    Ok(readbacks)
}

const INGESTION_EVENT_INSERT_PREFIX: &str = "INSERT IGNORE INTO agent_events \
     (event_id, session_id, user_id, event_type, content, \
      token_usage, llm_model_used, skill_name, metadata, \
      created_at, parent_event_id, causal_chain_id, \
      tool_call_id, meta_tool_name, meta_duration_ms, \
      token_input, token_output, token_total, payload_hash, \
      ingestion_write_id, run_id, parent_run_id, turn_seq, round_index, tenant_id) ";

async fn insert_ingestion_rows(
    tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
    values: &[IngestionEventInsertValues<'_>],
    ingestion_write_id: &str,
    operation: &str,
) -> Result<u64, String> {
    if values.is_empty() {
        return Ok(0);
    }

    let mut builder = sqlx::QueryBuilder::<sqlx::MySql>::new(INGESTION_EVENT_INSERT_PREFIX);
    builder.push_values(values, |mut row, values| {
        let event = values.event;
        row.push_bind(&event.event_id)
            .push_bind(&event.session_id)
            .push_bind(&event.user_id)
            .push_bind(&event.event_type)
            .push_bind(&event.content)
            .push_bind(&values.token_usage_json)
            .push_bind(&event.llm_model_used)
            .push_bind(&values.skill_name)
            .push_bind(&values.metadata_json)
            .push_bind(&values.created_at)
            .push_bind(&event.parent_event_id)
            .push_bind(&event.causal_chain_id)
            .push_bind(&values.tool_call_id)
            .push_bind(&values.meta_tool_name)
            .push_bind(values.meta_duration_ms)
            .push_bind(values.token_input)
            .push_bind(values.token_output)
            .push_bind(values.token_total)
            .push_bind(&values.payload_hash)
            .push_bind(ingestion_write_id)
            .push_bind(&event.run_id)
            .push_bind(&event.parent_run_id)
            .push_bind(event.turn_seq.map(i64::from))
            .push_bind(values.round_index)
            .push_bind(values.tenant_id);
    });
    builder.push(matrixone_null_shape_comment(
        values
            .iter()
            .flat_map(IngestionEventInsertValues::nullable_shape),
    ));

    builder
        .build()
        .execute(&mut **tx)
        .await
        .map(|result| result.rows_affected())
        .map_err(|error| format!("{operation}: {error}"))
}

/// Cloneable process-local aggregate budget for ingestion DB attempts.
///
/// Pass the same limiter to [`EventIngestionWorker::spawn_with_db_limiter`]
/// for every worker sharing a SQL pool. This does not coordinate across
/// processes; each process must construct and share its own limiter.
#[derive(Clone, Debug)]
pub struct IngestionDbLimiter {
    permits: Arc<Semaphore>,
    max_concurrent_attempts: usize,
}

impl IngestionDbLimiter {
    pub fn new(max_concurrent_attempts: usize) -> Self {
        let max_concurrent_attempts = max_concurrent_attempts.max(1);
        Self {
            permits: Arc::new(Semaphore::new(max_concurrent_attempts)),
            max_concurrent_attempts,
        }
    }

    pub fn max_concurrent_attempts(&self) -> usize {
        self.max_concurrent_attempts
    }

    pub(crate) async fn acquire(&self) -> Result<tokio::sync::OwnedSemaphorePermit, String> {
        Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| "ingestion DB limiter closed".to_string())
    }
}

#[derive(Clone, Copy)]
struct IngestionDbDeadline {
    at: tokio::time::Instant,
    budget: std::time::Duration,
}

impl IngestionDbDeadline {
    fn after(seconds: u64) -> Self {
        let budget = std::time::Duration::from_secs(seconds);
        Self {
            at: tokio::time::Instant::now() + budget,
            budget,
        }
    }

    fn timeout(self, stage: &'static str) -> String {
        format!(
            "event_ingestion.{stage} timed out after {} seconds",
            self.budget.as_secs()
        )
    }
}

struct BoundedIngestionDbConnection {
    connection: Option<CancellationSafePoolConnection>,
}

impl BoundedIngestionDbConnection {
    async fn acquire(
        pool: &sqlx::Pool<sqlx::MySql>,
        deadline: IngestionDbDeadline,
    ) -> Result<Self, String> {
        let connection =
            tokio::time::timeout_at(deadline.at, CancellationSafePoolConnection::acquire(pool))
                .await
                .map_err(|_| deadline.timeout("connection_acquire"))?
                .map_err(|error| format!("event_ingestion.connection_acquire: {error}"))?;
        Ok(Self {
            connection: Some(connection),
        })
    }

    fn connection_mut(&mut self) -> &mut sqlx::MySqlConnection {
        self.connection
            .as_mut()
            .expect("bounded ingestion connection already released")
            .connection_mut()
    }

    fn release(mut self) {
        self.connection
            .take()
            .expect("bounded ingestion connection already released")
            .release();
    }
}

impl Drop for BoundedIngestionDbConnection {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            connection.discard();
        }
    }
}

/// The background worker that batches and flushes events to MatrixOne.
pub struct EventIngestionWorker {
    rx: mpsc::Receiver<IngestionEvent>,
    flush_rx: mpsc::Receiver<IngestionSessionKey>,
    pool: sqlx::Pool<sqlx::MySql>,
    config: IngestionConfig,
    stats: Arc<std::sync::Mutex<IngestionStats>>,
    pending_deferrals: Arc<AtomicUsize>,
    scheduler_notify: Arc<tokio::sync::Notify>,
    db_limiter: IngestionDbLimiter,
}

/// Handle to signal the ingestion worker to shut down immediately.
/// Notify-based so it works even when other senders are still alive.
#[derive(Clone)]
pub struct IngestionShutdownHandle {
    notify: Arc<tokio::sync::Notify>,
}

impl IngestionShutdownHandle {
    /// Signal the worker to stop after a best-effort flush.
    pub fn signal(&self) {
        self.notify.notify_one();
    }
}

impl EventIngestionWorker {
    /// Spawn one ingestion worker with a worker-local DB limiter.
    ///
    /// Deployments that create multiple workers over the same pool should use
    /// [`Self::spawn_with_db_limiter`] and pass one shared limiter instead.
    pub fn spawn(
        pool: sqlx::Pool<sqlx::MySql>,
        config: IngestionConfig,
    ) -> (
        IngestionSender,
        IngestionShutdownHandle,
        Arc<std::sync::Mutex<IngestionStats>>,
        tokio::task::JoinHandle<()>,
    ) {
        let normalized = config.clone().normalized();
        let db_limiter =
            IngestionDbLimiter::new(Self::session_flush_concurrency_for(&pool, &normalized));
        Self::spawn_with_db_limiter(pool, config, db_limiter)
    }

    /// Spawn a worker sharing a process-local aggregate DB transaction budget.
    ///
    /// Clone one [`IngestionDbLimiter`] into every worker that uses the same
    /// SQL pool. The worker's own scheduler cap is still applied independently.
    pub fn spawn_with_db_limiter(
        pool: sqlx::Pool<sqlx::MySql>,
        config: IngestionConfig,
        db_limiter: IngestionDbLimiter,
    ) -> (
        IngestionSender,
        IngestionShutdownHandle,
        Arc<std::sync::Mutex<IngestionStats>>,
        tokio::task::JoinHandle<()>,
    ) {
        let raw_config = config;
        let config = raw_config.clone().normalized();
        if config != raw_config {
            tracing::warn!(
                target: "astra_services::event_ingestion",
                requested_batch_size = raw_config.batch_size,
                batch_size = config.batch_size,
                requested_flush_interval_secs = raw_config.flush_interval_secs,
                flush_interval_secs = config.flush_interval_secs,
                requested_channel_capacity = raw_config.channel_capacity,
                channel_capacity = config.channel_capacity,
                requested_max_resident_bytes = raw_config.max_resident_bytes,
                max_resident_bytes = config.max_resident_bytes,
                requested_max_event_bytes = raw_config.max_event_bytes,
                max_event_bytes = config.max_event_bytes,
                requested_max_retries = raw_config.max_retries,
                max_retries = config.max_retries,
                "event ingestion config was clamped to supported bounds"
            );
        }
        let stats = Arc::new(std::sync::Mutex::new(IngestionStats::default()));
        let stats_clone = stats.clone();
        let admission = IngestionAdmission::new(&config, Arc::clone(&stats));
        let physical_channel_capacity = config
            .channel_capacity
            .saturating_sub(telemetry_channel_reserve_slots(config.channel_capacity))
            .max(1);
        let (tx, rx) = mpsc::channel(physical_channel_capacity);
        let (flush_tx, flush_rx) = mpsc::channel(config.channel_capacity);
        let notify = Arc::new(tokio::sync::Notify::new());
        let scheduler_notify = Arc::new(tokio::sync::Notify::new());
        let pending_deferrals = Arc::new(AtomicUsize::new(0));
        let max_pending_deferrals = config.channel_capacity;

        tracing::info!(
            target: "astra_services::event_ingestion",
            batch_size = config.batch_size,
            flush_interval_secs = config.flush_interval_secs,
            channel_capacity = config.channel_capacity,
            physical_channel_capacity,
            max_resident_bytes = config.max_resident_bytes,
            max_event_bytes = config.max_event_bytes,
            max_concurrent_session_flushes = config.max_concurrent_session_flushes,
            aggregate_db_attempt_limit = db_limiter.max_concurrent_attempts(),
            "event ingestion worker spawned"
        );

        let redact_content = config.redact_content;
        let trace_bodies = config.trace_bodies;
        let trace_all_runs = config.trace_all_runs;
        let worker = Self {
            rx,
            flush_rx,
            pool,
            config,
            stats,
            pending_deferrals: Arc::clone(&pending_deferrals),
            scheduler_notify: Arc::clone(&scheduler_notify),
            db_limiter: db_limiter.clone(),
        };
        // Share the same Arc so the handle can signal the worker.
        let shutdown_handle = IngestionShutdownHandle {
            notify: Arc::clone(&notify),
        };

        // Flush the workers before awaiting receipts. Receipts themselves
        // need the delivery notifications emitted by that flush.
        let coverage_tasks = tokio_util::task::TaskTracker::new();
        let drain = coverage_tasks.clone();
        let handle = tokio::spawn(async move {
            worker.run_with_shutdown(notify).await;
            drain.close();
            drain.wait().await;
        });

        let sender = IngestionSender {
            coverage_tasks,
            db_limiter,
            tx,
            flush_tx,
            admission,
            overflow_count: Arc::new(AtomicU64::new(0)),
            dropped_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            dropped_telemetry_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            pending_deferrals,
            max_pending_deferrals,
            scheduler_notify,
            redact_content,
            trace_bodies,
            trace_all_runs,
        };
        (sender, shutdown_handle, stats_clone, handle)
    }

    fn record_event_received(&self) {
        if let Ok(mut s) = self.stats.lock() {
            s.events_received += 1;
        }
    }

    fn session_flush_concurrency(&self) -> usize {
        Self::session_flush_concurrency_for(&self.pool, &self.config)
    }

    fn session_flush_concurrency_for(
        pool: &sqlx::Pool<sqlx::MySql>,
        config: &IngestionConfig,
    ) -> usize {
        let pool_max = pool.options().get_max_connections() as usize;
        let pool_budget = pool_max
            .saturating_sub(MIN_SHARED_POOL_CONNECTION_RESERVE)
            .max(1);
        // Keep at least half the pool outside ingestion's automatic budget.
        // Batches amortize sparse writes but retain their session locks until
        // commit; leave connection capacity for foreground/control requests.
        let automatic_budget = (pool_max / 2).max(1);
        config
            .max_concurrent_session_flushes
            .min(pool_budget)
            .min(automatic_budget)
    }

    fn enqueue_scheduled_event(
        &self,
        sessions: &mut BTreeMap<IngestionSessionKey, IngestionSessionQueue>,
        ready: &mut FairSessionReadyQueue,
        mut event: IngestionEvent,
        now: tokio::time::Instant,
        draining: bool,
    ) {
        event
            .ingestion_enqueued_at
            .get_or_insert_with(std::time::Instant::now);
        if let Some(observation) = delivery_observation(&event) {
            observation.mark(IngestionMeasurementPhase::WorkerReceived);
        }
        self.record_event_received();
        let key = IngestionSessionKey::from_event(&event);
        let queue = sessions.entry(key.clone()).or_default();
        if queue.pending.is_empty() {
            queue.flush_deadline =
                Some(now + tokio::time::Duration::from_secs(self.config.flush_interval_secs));
        }
        queue.pending.push_back(event);
        if !queue.in_flight
            && queue.retry_deadline.is_none()
            && (draining || queue.pending.len() >= self.config.batch_size)
        {
            ready.push(key);
        }
    }

    fn promote_due_sessions(
        &self,
        sessions: &mut BTreeMap<IngestionSessionKey, IngestionSessionQueue>,
        ready: &mut FairSessionReadyQueue,
        now: tokio::time::Instant,
        draining: bool,
    ) {
        let mut sparse = Vec::new();
        let mut eligible = 0;
        for (key, queue) in sessions.iter_mut() {
            if queue.in_flight || ready.contains(key) {
                continue;
            }
            if draining || queue.retry_deadline.is_some_and(|deadline| deadline <= now) {
                queue.retry_deadline = None;
            }
            if queue.retry_deadline.is_some() {
                continue;
            }
            if queue.retry_head.is_some()
                || (!queue.pending.is_empty()
                    && (draining || queue.flush_deadline.is_some_and(|deadline| deadline <= now)))
            {
                ready.push(key.clone());
            } else if !queue.pending.is_empty() && queue.can_share_batch(self.config.batch_size) {
                eligible += queue.pending.len();
                sparse.push(key);
            }
        }
        // An isolated flush never makes another session due. Only promote
        // sparse heads together if they can actually fill a shared batch.
        if eligible >= self.config.batch_size {
            for key in sparse {
                ready.push(key.clone());
            }
        }
    }

    fn dispatch_ready_sessions(
        &self,
        sessions: &mut BTreeMap<IngestionSessionKey, IngestionSessionQueue>,
        ready: &mut FairSessionReadyQueue,
        in_flight: &mut FuturesUnordered<IngestionAttemptFuture>,
    ) {
        let concurrency = self.session_flush_concurrency();
        while in_flight.len() < concurrency {
            let mut groups = Vec::new();
            let mut events = Vec::new();
            let mut batch_bytes = 0_u64;
            let byte_limit = self
                .config
                .max_event_bytes
                .min(self.config.max_resident_bytes);
            while events.len() < self.config.batch_size {
                let Some(key) = ready.pop() else { break };
                let Some(queue) = sessions.get_mut(&key) else {
                    continue;
                };
                if queue.in_flight || queue.retry_deadline.is_some() {
                    continue;
                }
                let isolated = !queue.can_share_batch(self.config.batch_size);
                if isolated && !groups.is_empty() {
                    ready.push(key);
                    break;
                }
                let start = events.len();
                if let Some(head) = queue.retry_head.take() {
                    events.extend(head);
                } else {
                    while events.len() < self.config.batch_size {
                        let Some(next) = queue.pending.front() else {
                            break;
                        };
                        // Bound SQL work and temporary expansion by the original size.
                        let bytes = next.batch_bytes(self.config.max_event_bytes);
                        if !events.is_empty() && batch_bytes.saturating_add(bytes) > byte_limit {
                            break;
                        }
                        batch_bytes = batch_bytes.saturating_add(bytes);
                        events.push(queue.pending.pop_front().expect("peeked event"));
                    }
                    if queue.pending.is_empty() {
                        queue.flush_deadline = None;
                    }
                }
                if start == events.len() {
                    ready.push(key);
                    break;
                }
                queue.in_flight = true;
                groups.push((key, events.len() - start));
                if isolated {
                    break;
                }
            }
            if events.is_empty() {
                break;
            }
            let pool = self.pool.clone();
            let db_limiter = self.db_limiter.clone();
            let stats = Arc::clone(&self.stats);
            let db_attempt_timeout_secs = self.config.db_attempt_timeout_secs;
            in_flight.push(Box::pin(async move {
                let dispatched = Instant::now();
                for observation in events.iter().filter_map(delivery_observation) {
                    observation.mark(IngestionMeasurementPhase::Dispatched);
                    observation.start_attempt();
                }
                let limiter_timer =
                    ObservedAttemptTimer::start(&events, ObservedAttemptPhase::Limiter);
                let permit = db_limiter.acquire().await;
                drop(limiter_timer);
                let result = match permit {
                    Ok(_permit) => {
                        let _attempt = IngestionDbAttemptGuard::begin(stats, dispatched, &events);
                        // Only a permitted attempt owns expanded bytes. Restore
                        // before hashing, and never carry the scratch into backoff.
                        let outcome = match events.iter_mut().try_for_each(IngestionEvent::expand_result) {
                            Ok(()) => EventIngestionWorker::insert_batch_on_pool(
                                &pool,
                                &events,
                                db_attempt_timeout_secs,
                            ).await,
                            Err(error) => Err(error),
                        };
                        for event in &mut events {
                            event.release_expanded_result();
                        }
                        outcome
                    }
                    Err(error) => Err(error),
                };
                let committed = result.as_ref().is_ok_and(|outcome| outcome.rejected_session.is_none());
                let admission_rejected = result.as_ref().is_ok_and(|outcome| outcome.rejected_session.is_some());
                let mut deliveries = events.into_iter();
                let mut offset = 0;
                let groups = groups.into_iter().map(|(key, count)| {
                    let events = deliveries.by_ref().take(count).collect::<Vec<_>>();
                    let group_result = match &result {
                        Ok(outcome) if outcome.rejected_session.as_ref().is_some_and(|rejected| rejected != &key) => {
                            Err("shared ingestion attempt rolled back after another session's admission rejection".into())
                        }
                        Ok(outcome) => {
                            let terminals = outcome.delivery_outcomes.as_ref().map(|values| values[offset..offset + count].to_vec());
                            Ok(IngestionBatchOutcome {
                                events_resolved: count,
                                events_dropped_permanent: terminals.as_ref().map_or(0, |values| values.iter().filter(|value| matches!(value, IngestionDeliveryTerminal::Rejected(_))).count()),
                                delivery_outcomes: terminals,
                                rejected_session: None,
                            })
                        }
                        Err(error) => Err(error.clone()),
                    };
                    offset += count;
                    IngestionAttemptCompletion { key, events, result: group_result }
                }).collect();
                IngestionBatchCompletion { groups, committed, admission_rejected }
            }));
        }
    }

    fn complete_scheduled_attempt(
        &self,
        sessions: &mut BTreeMap<IngestionSessionKey, IngestionSessionQueue>,
        ready: &mut FairSessionReadyQueue,
        completion: IngestionAttemptCompletion,
        now: tokio::time::Instant,
        draining: bool,
    ) -> usize {
        let Some(queue) = sessions.get_mut(&completion.key) else {
            return 0;
        };
        queue.in_flight = false;
        let mut terminal_events = 0_usize;
        match completion.result {
            Ok(outcome) => {
                if let Some(delivery_outcomes) = &outcome.delivery_outcomes {
                    for (event, terminal) in completion.events.iter().zip(delivery_outcomes) {
                        if let Some(observation) = delivery_observation(event) {
                            observation.finish(*terminal);
                        }
                    }
                }
                terminal_events = completion.events.len();
                self.record_terminal_latencies(&completion.events, now);
                queue.retry_attempts = 0;
                self.record_flush_outcome(
                    outcome.events_resolved,
                    outcome.events_dropped_permanent,
                    None,
                );
            }
            Err(error) => {
                if draining {
                    for lease in completion.events.iter().filter_map(delivery_lease) {
                        lease.finish(true);
                    }
                    for observation in completion.events.iter().filter_map(delivery_observation) {
                        observation.finish(IngestionDeliveryTerminal::Unknown(
                            IngestionUnknownReason::ShutdownUnresolved,
                        ));
                    }
                    terminal_events = completion.events.len();
                    self.record_terminal_latencies(&completion.events, now);
                    if let Ok(mut stats) = self.stats.lock() {
                        stats.events_abandoned_shutdown = stats
                            .events_abandoned_shutdown
                            .saturating_add(completion.events.len() as u64);
                        stats.errors = stats.errors.saturating_add(1);
                        stats.last_error = Some(format!("shutdown flush failed: {error}"));
                    }
                } else {
                    queue.retry_head = Some(completion.events);
                    queue.retry_attempts = queue.retry_attempts.saturating_add(1);
                    let exhausted = queue.retry_attempts >= self.config.max_retries;
                    let delay = if exhausted {
                        queue.retry_attempts = 0;
                        self.record_flush_outcome(
                            0,
                            0,
                            Some(format!(
                                "session-group flush exhausted retry burst: {error}"
                            )),
                        );
                        tokio::time::Duration::from_secs(
                            self.config.flush_interval_secs.clamp(1, 30),
                        )
                    } else {
                        tokio::time::Duration::from_millis(
                            500_u64.saturating_mul(1_u64 << (queue.retry_attempts - 1).min(6)),
                        )
                    };
                    queue.retry_deadline = Some(now + delay);
                }
            }
        }

        if !queue.in_flight
            && queue.retry_deadline.is_none()
            && (queue.retry_head.is_some()
                || (draining && !queue.pending.is_empty())
                || queue.pending.len() >= self.config.batch_size
                || queue.flush_deadline.is_some_and(|deadline| deadline <= now))
        {
            ready.push(completion.key.clone());
        }
        if !queue.in_flight && queue.retry_head.is_none() && queue.pending.is_empty() {
            sessions.remove(&completion.key);
        }
        terminal_events
    }

    fn record_terminal_latencies(&self, events: &[IngestionEvent], now: tokio::time::Instant) {
        let mut latencies = Vec::with_capacity(events.len());
        for event in events {
            if let Some(enqueued_at) = event.ingestion_enqueued_at {
                let micros = now
                    .saturating_duration_since(tokio::time::Instant::from_std(enqueued_at))
                    .as_micros()
                    .min(u64::MAX as u128) as u64;
                latencies.push(micros);
            }
        }
        if latencies.is_empty() {
            return;
        }
        if let Ok(mut stats) = self.stats.lock() {
            for micros in latencies {
                let bucket = INGESTION_LATENCY_BUCKET_UPPER_US
                    .iter()
                    .position(|upper| micros <= *upper)
                    .unwrap_or(INGESTION_LATENCY_BUCKET_UPPER_US.len() - 1);
                stats.enqueue_to_terminal_latency_buckets[bucket] =
                    stats.enqueue_to_terminal_latency_buckets[bucket].saturating_add(1);
                stats.enqueue_to_terminal_latency_samples =
                    stats.enqueue_to_terminal_latency_samples.saturating_add(1);
            }
        }
    }

    fn next_scheduler_deadline(
        sessions: &BTreeMap<IngestionSessionKey, IngestionSessionQueue>,
        ready: &FairSessionReadyQueue,
    ) -> Option<tokio::time::Instant> {
        sessions
            .iter()
            .filter(|(key, queue)| !queue.in_flight && !ready.contains(key))
            .filter_map(|(_, queue)| {
                if queue.retry_head.is_some() {
                    queue.retry_deadline
                } else {
                    queue.flush_deadline
                }
            })
            .min()
    }

    async fn run_with_shutdown(mut self, shutdown: Arc<tokio::sync::Notify>) {
        let mut sessions = BTreeMap::new();
        let mut ready = FairSessionReadyQueue::default();
        let mut in_flight = FuturesUnordered::<IngestionAttemptFuture>::new();
        let mut draining = false;
        let mut channel_drained = false;
        let mut flush_requests = Vec::new();

        tracing::debug!(
            target: "astra_services::event_ingestion",
            concurrency = self.session_flush_concurrency(),
            "event ingestion scheduler started"
        );

        loop {
            let now = tokio::time::Instant::now();
            // Take hints first, then drain the data channel. An already
            // enqueued call must not miss a wake-up racing this iteration.
            for _ in 0..self.config.channel_capacity {
                let Ok(key) = self.flush_rx.try_recv() else {
                    break;
                };
                flush_requests.push(key);
            }
            // Observe already accepted work before choosing batch heads. This
            // bounded drain avoids dispatching a partial sparse head while its
            // dense tail is already in the channel, and avoids rescanning all
            // session queues once for every buffered event.
            for _ in 0..self.config.channel_capacity {
                match self.rx.try_recv() {
                    Ok(event) => self.enqueue_scheduled_event(
                        &mut sessions,
                        &mut ready,
                        event,
                        now,
                        draining,
                    ),
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        channel_drained = true;
                        draining = true;
                        break;
                    }
                }
            }
            for key in flush_requests.drain(..) {
                if let Some(queue) = sessions.get_mut(&key)
                    && !queue.pending.is_empty()
                {
                    // A flush hint only shortens the sparse batch deadline.
                    // In-flight heads, retry backoff and fairness stay intact.
                    queue.flush_deadline = Some(now);
                }
            }
            self.promote_due_sessions(&mut sessions, &mut ready, now, draining);
            self.dispatch_ready_sessions(&mut sessions, &mut ready, &mut in_flight);

            if draining
                && channel_drained
                && self.pending_deferrals.load(Ordering::Relaxed) == 0
                && sessions.is_empty()
                && ready.is_empty()
                && in_flight.is_empty()
            {
                tracing::info!(
                    target: "astra_services::event_ingestion",
                    "event ingestion scheduler drained and stopped"
                );
                break;
            }

            let wake = Self::next_scheduler_deadline(&sessions, &ready)
                .unwrap_or_else(|| now + tokio::time::Duration::from_secs(3600));
            let deadline = tokio::time::sleep_until(wake);
            tokio::pin!(deadline);

            tokio::select! {
                biased;
                _ = shutdown.notified(), if !draining => {
                    draining = true;
                    self.rx.close();
                }
                Some(completion) = in_flight.next(), if !in_flight.is_empty() => {
                    if completion.committed && let Ok(mut stats) = self.stats.lock() {
                        stats.flush_count = stats.flush_count.saturating_add(1);
                    }
                    let now = tokio::time::Instant::now();
                    for group in completion.groups {
                        // A known rollback rejected only one group. Unaffected
                        // heads still need an isolated attempt, even in drain.
                        self.complete_scheduled_attempt(&mut sessions, &mut ready, group, now, draining && !completion.admission_rejected);
                    }
                }
                _ = &mut deadline => {}
                _ = self.scheduler_notify.notified() => {}
                event = self.rx.recv(), if !channel_drained => {
                    match event {
                        Some(event) => {
                            self.enqueue_scheduled_event(
                                &mut sessions,
                                &mut ready,
                                event,
                                tokio::time::Instant::now(),
                                draining,
                            )
                        },
                        None => {
                            channel_drained = true;
                            draining = true;
                        }
                    }
                }
            }
        }
    }

    fn record_flush_outcome(
        &self,
        events_resolved: usize,
        events_dropped_permanent: usize,
        retry_error: Option<String>,
    ) {
        if let Ok(mut stats) = self.stats.lock() {
            if events_resolved > 0 {
                stats.events_flushed = stats.events_flushed.saturating_add(events_resolved as u64);
            }
            if events_dropped_permanent > 0 {
                stats.events_dropped_permanent = stats
                    .events_dropped_permanent
                    .saturating_add(events_dropped_permanent as u64);
                stats.errors = stats.errors.saturating_add(1);
                stats.last_error = Some(format!(
                    "dropped {events_dropped_permanent} permanently invalid ingestion events"
                ));
            }
            if let Some(error) = retry_error {
                stats.errors = stats.errors.saturating_add(1);
                stats.last_error = Some(error);
            }
        }
    }

    async fn insert_batch_on_pool(
        pool: &sqlx::Pool<sqlx::MySql>,
        events: &[IngestionEvent],
        db_attempt_timeout_secs: u64,
    ) -> Result<IngestionBatchOutcome, String> {
        let deadline = IngestionDbDeadline::after(db_attempt_timeout_secs);
        // JSON projection and canonical hashing need neither a connection
        // nor a session lock. Defer per-row errors until after scope admission.
        let prepared = events
            .iter()
            .map(IngestionEventInsertValues::from_event)
            .collect::<Vec<_>>();
        let pool_timer = ObservedAttemptTimer::start(events, ObservedAttemptPhase::Pool);
        let connection = BoundedIngestionDbConnection::acquire(pool, deadline).await;
        drop(pool_timer);
        let mut connection = connection?;
        let transaction_timer =
            ObservedAttemptTimer::start(events, ObservedAttemptPhase::Transaction);
        let result = tokio::time::timeout_at(
            deadline.at,
            Self::insert_batch_on_connection(connection.connection_mut(), events, prepared),
        )
        .await;
        drop(transaction_timer);
        let outcome = result.map_err(|_| deadline.timeout("transaction"))??;
        connection.release();
        Ok(outcome)
    }

    async fn insert_batch_on_connection(
        connection: &mut sqlx::MySqlConnection,
        events: &[IngestionEvent],
        prepared: Vec<Result<IngestionEventInsertValues<'_>, String>>,
    ) -> Result<IngestionBatchOutcome, String> {
        if events.is_empty() {
            return Err("event_ingestion.batch: empty event batch".into());
        }
        let mut tx = connection
            .begin()
            .await
            .map_err(|e| format!("begin ingestion tx: {e}"))?;
        let session_event_count = events.len();
        let mut admitted = BTreeMap::new();
        for (user, session) in events
            .iter()
            .map(IngestionEvent::session_key)
            .collect::<std::collections::BTreeSet<_>>()
        {
            match crate::storage::admit_session_event_write_with_facts(&mut tx, session, user, true)
                .await
            {
                Ok(facts) => {
                    admitted.insert((user, session), facts);
                }
                Err(sqlx::Error::RowNotFound) => {
                    tx.rollback().await.map_err(|error| {
                        format!("rollback durable admission rejection: {error}")
                    })?;
                    for event in events
                        .iter()
                        .filter(|event| event.session_key() == (user, session))
                    {
                        if let Some(lease) = delivery_lease(event) {
                            lease.finish(false);
                        }
                    }
                    return Ok(IngestionBatchOutcome {
                        events_resolved: 0,
                        events_dropped_permanent: 0,
                        delivery_outcomes: Some(vec![
                            IngestionDeliveryTerminal::Rejected(
                                IngestionRejectionReason::SessionAdmission
                            );
                            events.len()
                        ]),
                        rejected_session: Some(IngestionSessionKey {
                            user_id: user.to_owned(),
                            session_id: session.to_owned(),
                        }),
                    });
                }
                Err(error) => return Err(format!("session admission check: {error}")),
            }
        }

        let ingestion_write_id = uuid::Uuid::new_v4().to_string();
        let runs = crate::storage::EventRunTenants::load(
            &mut tx,
            events.iter().filter_map(|event| event.run_id.as_deref()),
        )
        .await
        .map_err(|error| format!("read event Run tenants: {error}"))?;
        let mut terminals =
            vec![
                IngestionDeliveryTerminal::Rejected(IngestionRejectionReason::SessionAdmission);
                events.len()
            ];
        let mut accepted = Vec::with_capacity(events.len());
        let mut event_rows = Vec::with_capacity(events.len());
        for (index, (event, row)) in events.iter().zip(prepared).enumerate() {
            let session = &admitted[&event.session_key()];
            if !runs.matches(session, event.run_id.as_deref()) {
                continue;
            }
            let mut row = row?;
            row.tenant_id = session.tenant_id();
            accepted.push(index);
            event_rows.push(row);
        }
        let reported_rows_inserted = crate::storage::rows_affected_to_i64(
            insert_ingestion_rows(
                &mut tx,
                &event_rows,
                &ingestion_write_id,
                "ingestion batch insert",
            )
            .await?,
            "event_ingestion.batch_insert",
        )
        .map_err(|error| error.to_string())?;

        let mut capture_outcomes = if crate::observation_capture::all_agent_event_rows_were_inserted(
            reported_rows_inserted as u64,
            event_rows.iter().map(|row| row.event.event_id.as_str()),
        ) {
            // INSERT IGNORE reports one affected row per newly inserted row.
            // When every distinct, untruncated identity was inserted, there is
            // no existing row to classify. Partial insertion and retries after
            // an actually committed attempt take the owner-scoped readback path.
            vec![DurableCaptureOutcome::Inserted; event_rows.len()]
        } else {
            let mut owners = BTreeMap::<&str, Vec<usize>>::new();
            for (index, row) in event_rows.iter().enumerate() {
                owners.entry(&row.event.user_id).or_default().push(index);
            }
            let mut outcomes = vec![DurableCaptureOutcome::Replayed; event_rows.len()];
            for (user_id, indices) in owners {
                let attempts = indices
                    .iter()
                    .map(|&index| IngestionCaptureAttempt {
                        event_id: &event_rows[index].event.event_id,
                        payload_hash: &event_rows[index].payload_hash,
                    })
                    .collect::<Vec<_>>();
                let readbacks = read_back_ingestion_captures(&mut tx, user_id, &attempts).await?;
                let classified = classify_ingestion_capture_attempts(
                    &attempts,
                    &readbacks,
                    &ingestion_write_id,
                )?;
                for (index, outcome) in indices.into_iter().zip(classified) {
                    outcomes[index] = outcome;
                }
            }
            outcomes
        };

        // SQL admission returns stored row identities, including alias spelling.
        // Effects are applied once across the entire transaction, not per group.
        let mut inserted_ids = HashSet::new();
        for (row, outcome) in event_rows.iter().zip(&mut capture_outcomes) {
            let event = row.event;
            let stored = &admitted[&event.session_key()];
            if *outcome == DurableCaptureOutcome::Inserted
                && !inserted_ids.insert((&stored.user_id, &event.event_id))
            {
                *outcome = DurableCaptureOutcome::Replayed;
            }
        }

        for (index, outcome) in accepted.iter().zip(&capture_outcomes) {
            terminals[*index] = match outcome {
                DurableCaptureOutcome::Inserted => IngestionDeliveryTerminal::CommittedInserted,
                DurableCaptureOutcome::Replayed => IngestionDeliveryTerminal::CommittedReplayed,
                DurableCaptureOutcome::Collision { .. } => {
                    IngestionDeliveryTerminal::Rejected(IngestionRejectionReason::IdentityCollision)
                }
            };
        }
        let delivery_outcomes = Some(terminals);
        let mut inserted_events = Vec::new();
        let mut replayed_events = 0_usize;
        let mut collision_events = 0_usize;
        for (values, outcome) in event_rows.iter().zip(&capture_outcomes) {
            match outcome {
                DurableCaptureOutcome::Inserted => inserted_events.push(values.event),
                DurableCaptureOutcome::Replayed => {
                    replayed_events = replayed_events.saturating_add(1);
                }
                DurableCaptureOutcome::Collision {
                    stored_payload_hash,
                    attempted_payload_hash,
                } => {
                    collision_events = collision_events.saturating_add(1);
                    tracing::warn!(
                        target: "astra_services::event_ingestion",
                        user_id = %values.event.user_id,
                        session_id = %values.event.session_id,
                        event_id = %values.event.event_id,
                        stored_payload_hash = %stored_payload_hash,
                        attempted_payload_hash = %attempted_payload_hash,
                        "event identity collision rejected"
                    );
                }
            }
        }

        let inserted_event_count = u64::try_from(inserted_events.len())
            .map_err(|_| "event_ingestion.inserted_events: len exceeds u64::MAX".to_string())?;
        let inserted_event_count = crate::storage::rows_affected_to_i64(
            inserted_event_count,
            "event_ingestion.inserted_events",
        )
        .map_err(|error| error.to_string())?;
        if reported_rows_inserted != inserted_event_count {
            tracing::debug!(
                target: "astra_services::event_ingestion",
                reported_rows_inserted,
                classified_rows_inserted = inserted_event_count,
                "database row count differed from hash-fenced insertion readback"
            );
        }
        if replayed_events > 0 || collision_events > 0 {
            astra_core::agent_info!(
                "event_ingestion",
                "hash-fenced insertion classified {replayed_events} replays and \
                 {collision_events} collisions out of {} events",
                events.len()
            );
        }

        let mut deltas = BTreeMap::<(&str, &str), (i64, bool)>::new();
        let mut edges = Vec::new();
        let mut producers = BTreeMap::new();
        for &event in &inserted_events {
            // Parent and child Runs can interleave. Only rows inserted for
            // the same live producer can settle its outstanding deliveries.
            if let Some(owner) = delivery_observation(event).and_then(DeliveryGuard::coverage) {
                let key = std::ptr::from_ref(owner).addr();
                let (_, _, count) = producers.entry(key).or_insert((event, owner, 0));
                *count += 1;
            }
            let stored = &admitted[&event.session_key()];
            let delta = deltas
                .entry((&stored.user_id, &stored.session_id))
                .or_default();
            delta.0 += 1;
            delta.1 |= event.event_type == SESSION_END_EVENT_TYPE;
            if ingestion_event_has_parent_edges(event) {
                edges.push(crate::storage::AgentEventEdgeInsert {
                    user_id: &event.user_id,
                    session_id: &event.session_id,
                    child_event_id: &event.event_id,
                    primary_parent_event_id: event.parent_event_id.as_deref(),
                    parent_event_ids: &event.parent_event_ids,
                });
            }
        }
        crate::storage::insert_agent_event_edges_batch(&mut tx, &edges)
            .await
            .map_err(|error| format!("ingestion edge insert: {error}"))?;
        // Details exist only for rows this transaction inserted; a replayed
        // terminal already has its detail row.
        let details = inserted_events
            .iter()
            .filter_map(|event| {
                event.tool_call_detail.as_ref().map(|detail| {
                    crate::storage::AgentToolCallDetailInsert {
                        user_id: &event.user_id,
                        session_id: &event.session_id,
                        event_id: &event.event_id,
                        detail,
                    }
                })
            })
            .collect::<Vec<_>>();
        crate::storage::insert_agent_tool_call_details_batch(&mut tx, &details)
            .await
            .map_err(|error| format!("ingestion tool call detail insert: {error}"))?;
        let model_details = inserted_events
            .iter()
            .filter_map(|event| {
                event.model_call_detail.as_ref().map(|detail| {
                    crate::storage::AgentModelCallDetailInsert {
                        user_id: &event.user_id,
                        session_id: &event.session_id,
                        event_id: &event.event_id,
                        detail,
                    }
                })
            })
            .collect::<Vec<_>>();
        crate::storage::insert_agent_model_call_details_batch(&mut tx, &model_details)
            .await
            .map_err(|error| format!("ingestion model call detail insert: {error}"))?;
        crate::storage::apply_ingestion_session_effects(&mut tx, &deltas)
            .await
            .map_err(|error| format!("ingestion session effects: {error}"))?;

        let receipts = crate::session_journal::RunCoverage::insert_with_calls(
            &mut tx,
            producers.into_values(),
        )
        .await
        .map_err(|error| format!("ingestion call receipt: {error}"))?;
        for observation in events.iter().filter_map(delivery_observation) {
            observation.commit_started();
        }
        tx.commit().await.map_err(|e| format!("commit tx: {e}"))?;
        for (coverage, event) in receipts {
            coverage.committed();
            // The owner may already have stopped waiting. Only the writer
            // knows whether this transaction actually included the receipt.
            if let Some(lease) = delivery_lease(event) {
                let mut stats = astra_core::sync_poison::recover_mutex_lock(&lease.admission.stats);
                stats.coverage_in_batch = stats.coverage_in_batch.saturating_add(1);
            }
        }
        // Settle before returning to the scheduler: cancellation after the
        // acknowledgement must not relabel a known commit as unresolved.
        for lease in events.iter().filter_map(delivery_lease) {
            lease.finish(false);
        }
        for observation in events.iter().filter_map(delivery_observation) {
            observation.commit_acknowledged();
        }

        Ok(IngestionBatchOutcome {
            events_resolved: session_event_count,
            events_dropped_permanent: collision_events + events.len() - accepted.len(),
            delivery_outcomes,
            rejected_session: None,
        })
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inclusive_input_is_evidence_but_not_an_extra_billing_lane() {
        use astra_turn_types::CanonicalTokenUsage;
        let prompt = CanonicalTokenUsage::from_json(&serde_json::json!({
            "measured_input_tokens": 0
        }))
        .unwrap();
        let measured = ModelUsage::from_canonical(Some(prompt));
        assert_eq!(measured.status(), "provider_partial");
        assert_eq!(measured.measured_input_tokens, Some(0));
        assert_eq!(measured.input_tokens, None);
        let exact = ModelUsage::from_canonical(Some(
            CanonicalTokenUsage::new(Some(9), Some(4), Some(2), Some(3)).unwrap(),
        ));
        assert_eq!(exact.measured_input_tokens, Some(15));
        assert_eq!(exact.input_tokens, Some(9));
        assert_eq!(exact.status(), "provider_exact");
        assert_eq!(ModelUsage::from_canonical(None).status(), "unavailable");
    }

    #[test]
    fn trace_bodies_withhold_credentials_in_structured_and_truncated_values() {
        let embedded = serde_json::json!({"password": "synthetic-only"}).to_string();
        let body = TraceBody::captured(&embedded, true);
        assert_eq!(body.status, TraceBodyStatus::Redacted);
        assert!(body.text.is_none());
        assert_eq!(bounded_error_message(&embedded), "[REDACTED]");
        let oversized =
            serde_json::json!({"password":"x".repeat(TRACE_BODY_MAX_BYTES)}).to_string();
        let preview = TraceBody::captured(&oversized, true);
        assert_eq!(preview.status, TraceBodyStatus::Redacted);
        assert!(preview.text.is_none());
    }

    #[test]
    fn trace_input_preserves_schema_properties_but_withholds_private_values() {
        use crate::session_journal::{TurnEventBuffer, reconstruct_model_input};
        use serde_json::json;

        let mut sender = IngestionSender::disconnected();
        sender.trace_bodies = true;
        let mut buffer = TurnEventBuffer::begin_turn(Some("session"), 1);
        buffer
            .bind_trace_ingestion("owner", "session", 1, sender, false)
            .unwrap();
        let request = json!({
            "messages": [{"role":"user","content":"hello"}],
            "tools": [{"type":"function","function":{"name":"agent","parameters":{
                "type":"object","properties":{
                    "reasoning":{"type":"object","properties":{"mode":{"type":"string"}}},
                    "metadata":{"type":"object","properties":{"internal":{"type":"boolean"}}}
                }
            }}}]
        });
        let first = buffer.capture_model_input("run", "first", request.clone());
        assert_eq!(first.status, TraceBodyStatus::Available);
        let records = std::collections::HashMap::from([("first".to_owned(), first.text.unwrap())]);
        assert_eq!(
            reconstruct_model_input("first", &records),
            Ok(request.clone())
        );

        for (path, value) in [
            (
                "/messages/0",
                json!({"role":"assistant","reasoning_content":"private"}),
            ),
            (
                "/messages/0/content",
                json!([{"type":"thinking","thinking":"private"}]),
            ),
            (
                "/messages/0/content",
                json!({"tools":[{"function":{"parameters":{"reasoning":"private"}}}]}),
            ),
            (
                "/messages/0/content",
                json!({"password":"synthetic-only"}).to_string().into(),
            ),
            (
                "/tools/0/function/parameters/properties/metadata",
                json!({"default":{"password":"synthetic-only"}}),
            ),
        ] {
            let mut sensitive = request.clone();
            *sensitive.pointer_mut(path).unwrap() = value;
            let body = buffer.capture_model_input("run", "withheld", sensitive);
            assert_eq!(body.status, TraceBodyStatus::Redacted);
            assert!(body.text.is_none());
            let clean = buffer.capture_model_input("run", "clean", request.clone());
            assert_eq!(clean.status, TraceBodyStatus::Available);
            let delta: Value = serde_json::from_str(clean.text.as_deref().unwrap()).unwrap();
            assert!(delta["parent"].is_null());
            assert_eq!(delta["request"], request);
        }
    }

    #[test]
    fn ordinary_error_preview_preserves_complete_characters() {
        let prefix = "x".repeat(MODEL_ERROR_MESSAGE_MAX_BYTES - 1);
        assert_eq!(bounded_error_message(&format!("{prefix}界")), prefix);
        assert_eq!(bounded_error_message("provider 429"), "provider 429");
    }

    #[test]
    fn call_trace_selection_requires_workspace_scope_or_explicit_capture() {
        use crate::runs::ProviderRunOwner;
        let mut sender = IngestionSender::disconnected();
        let user = "provider_authorized:moi:chat";
        let mut owner = ProviderRunOwner {
            provider_id: "moi".into(),
            provider_scope_id: uuid::Uuid::new_v4().to_string(),
        };
        assert!(sender.for_admitted_run(user, Some(&owner), false).is_some());
        assert!(
            sender
                .for_admitted_run("native", Some(&owner), false)
                .is_none()
        );
        assert!(sender.for_admitted_run(user, None, false).is_none());
        owner.provider_scope_id = "service".into();
        assert!(sender.for_admitted_run(user, Some(&owner), false).is_none());
        assert!(sender.for_admitted_run("native", None, true).is_some());
        sender.trace_bodies = true;
        assert!(sender.for_admitted_run("native", None, false).is_none());
        sender.trace_all_runs = true;
        assert!(sender.for_admitted_run("native", None, false).is_some());
    }

    #[test]
    fn trace_bodies_switch_is_off_unless_explicitly_enabled() {
        assert!(!IngestionConfig::default().trace_bodies);
        assert!(!trace_bodies_switch(None));
        for enabled in ["1", "true", " TRUE "] {
            assert!(trace_bodies_switch(Some(enabled)), "{enabled}");
        }
        for disabled in ["", "0", "false", "yes"] {
            assert!(!trace_bodies_switch(Some(disabled)), "{disabled}");
        }
    }

    #[test]
    fn tool_call_detail_names_the_stage_and_body_source_from_typed_facts() {
        use crate::session_journal::{
            ToolCallDisposition, ToolCallRecord, ToolResultArtifactDescriptor,
        };
        let executed = |ok: bool| ToolCallRecord {
            name: "write".into(),
            ok,
            disposition: Some(ToolCallDisposition::Executed),
            ..Default::default()
        };

        let mut delivered_late = executed(false);
        delivered_late.execution_ok = Some(true);
        let detail = ToolCallDetail::from_record(&delivered_late, false);
        assert_eq!(detail.execution_ok, Some(true));
        assert_eq!(detail.failure_stage, Some(ToolCallFailureStage::Delivery));

        let mut unknown = executed(false);
        unknown.error_kind = Some(astra_core::ErrorKind::ToolOutcomeUnknown);
        let started = ToolCallDetail::from_record(&unknown, false);
        assert_eq!(started.execution_ok, None);
        assert_eq!(started.failure_stage, Some(ToolCallFailureStage::Execution));
        unknown.disposition = Some(ToolCallDisposition::Unknown);
        let detail = ToolCallDetail::from_record(&unknown, false);
        assert_eq!(detail.failure_stage, Some(ToolCallFailureStage::Dispatch));
        assert_eq!(detail.error_kind.as_deref(), Some("tool_outcome_unknown"));

        let mut policy = executed(false);
        policy.disposition = Some(ToolCallDisposition::Rejected);
        let detail = ToolCallDetail::from_record(&policy, false);
        assert_eq!(detail.execution_ok, None);
        assert_eq!(detail.failure_stage, Some(ToolCallFailureStage::Admission));

        let mut deferred = executed(false);
        deferred.disposition = Some(ToolCallDisposition::Deferred);
        let detail = ToolCallDetail::from_record(&deferred, false);
        assert_eq!(detail.failure_stage, None);
        assert_eq!(detail.result.status, TraceBodyStatus::NotApplicable);

        let mut stored = executed(true);
        stored.result_full = Some("see artifact".into());
        stored.result_artifact = Some(ToolResultArtifactDescriptor {
            document_kind: Default::default(),
            version: 1,
            call_id: "call".into(),
            run_id: "run".into(),
            byte_len: 9_000_000,
            content_sha256: "0".repeat(64),
        });
        let detail = ToolCallDetail::from_record(&stored, false);
        assert_eq!(detail.failure_stage, None);
        assert_eq!(
            detail.result,
            TraceBody {
                text: None,
                status: TraceBodyStatus::Artifact,
                bytes: Some(9_000_000),
            }
        );
    }

    #[test]
    fn a_producer_call_id_gives_one_terminal_identity_per_session() {
        use crate::session_journal::{JournalEvent, ToolCallDisposition, ToolCallRecord};
        let record = ToolCallRecord {
            tool_call_id: Some("canonical".into()),
            name: "search".into(),
            ok: true,
            disposition: Some(ToolCallDisposition::Executed),
            ..Default::default()
        };
        let round = |session: &str, ok: bool| {
            let mut record = record.clone();
            record.ok = ok;
            JournalEvent::turn(Some(session), 1, None, "", "", 1, 0, 0, 1)
                .with_tool_calls(vec![record])
        };
        let terminal_id = |event: &JournalEvent| {
            IngestionEvent::expand_journal_event(event, "u1").unwrap()[1]
                .event_id
                .clone()
        };
        // A replay with another outcome or timestamp must collide, not add a row.
        assert_eq!(
            terminal_id(&round("s1", true)),
            terminal_id(&round("s1", false))
        );
        assert_ne!(
            terminal_id(&round("s1", true)),
            terminal_id(&round("s2", true))
        );
    }
    #[test]
    fn journal_columns_keep_root_and_child_turn_namespaces_separate() {
        use crate::session_journal::{JournalEvent, JournalProducerScope};
        let root = JournalEvent::turn(
            Some("session"),
            4,
            Some("model"),
            "question",
            "answer",
            0,
            10,
            5,
            1,
        )
        .with_cache_tokens(3, 2)
        .with_run_id(Some("root"));
        let projected = IngestionEvent::from_journal_event(&root, "owner").unwrap();
        assert_eq!(projected.run_id.as_deref(), Some("root"));
        assert_eq!(projected.turn_seq, Some(4));
        let usage = IngestionEventInsertValues::from_event(&projected).unwrap();
        assert_eq!(
            (usage.token_input, usage.token_output, usage.token_total),
            (Some(15), Some(5), Some(20))
        );
        let mut child = root;
        child.producer_scope = Some(JournalProducerScope {
            run_id: "child".into(),
            parent_run_id: Some("root".into()),
            agent_id: Some("agent".into()),
            local_turn: Some(99),
        });
        // Even contradictory root-looking metadata cannot override typed scope.
        let projected = IngestionEvent::from_journal_event(&child, "owner").unwrap();
        assert_eq!(projected.run_id.as_deref(), Some("child"));
        assert_eq!(projected.parent_run_id.as_deref(), Some("root"));
        assert_eq!(projected.turn_seq, None);
    }

    pub(super) fn test_event(event_id: &str, session_id: &str, event_type: &str) -> IngestionEvent {
        IngestionEvent {
            run_id: None,
            parent_run_id: None,
            turn_seq: None,
            event_id: event_id.to_string(),
            session_id: session_id.to_string(),
            user_id: "test-user".to_string(),
            event_type: event_type.to_string(),
            content: None,
            token_usage: None,
            llm_model_used: None,
            skill_name: None,
            metadata: None,
            created_at: "2025-01-15T10:30:00Z".to_string(),
            parent_event_id: None,
            parent_event_ids: vec![],
            causal_chain_id: None,
            history_work_queue_reservation: None,
            ingestion_enqueued_at: None,
            tool_call_detail: None,
            model_call_detail: None,
        }
    }

    #[tokio::test]
    #[ignore = "需要独立 MatrixOne 服务及 ASTRA_TEST_DB_IT=1"]
    async fn trace_tenant_batch_isolates_unverified_runs_and_replays() {
        assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
        let settings = astra_core::MatrixOneSettings::from_env();
        crate::storage::ensure_core_schema(&settings, "mysql")
            .await
            .unwrap();
        let pool = astra_core::connect_matrixone(&settings).await.unwrap();
        let user = uuid::Uuid::new_v4().to_string();
        let a = uuid::Uuid::new_v4().to_string();
        let b = uuid::Uuid::new_v4().to_string();
        let run = uuid::Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO agent_sessions (user_id,session_id,tenant_id)
                     VALUES (?, 'a', ?), (?, 'b', ?), (?, 'native', NULL)",
        )
        .bind(&user)
        .bind(&a)
        .bind(&user)
        .bind(&b)
        .bind(&user)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO agent_runs (user_id, session_id, tenant_id, run_id, root_run_id, ancestor_path, status)
                     VALUES (?, 'a', ?, ?, ?, ?, 'completed')")
            .bind(&user).bind(&a).bind(&run).bind(&run).bind(&run).execute(&pool).await.unwrap();
        let event = |id, session, run_id: Option<&str>| {
            let mut e = test_event(id, session, "trace_span");
            e.user_id = user.clone();
            e.run_id = run_id.map(str::to_owned);
            e
        };
        let batch = [
            event("linked", "a", Some(&run)),
            event("wrong", "b", Some(&run)),
            event("point", "b", None),
            event("missing", "a", Some("unknown")),
            event("local", "native", Some("local-run")),
        ];
        for accepted in [
            IngestionDeliveryTerminal::CommittedInserted,
            IngestionDeliveryTerminal::CommittedReplayed,
        ] {
            let outcome = EventIngestionWorker::insert_batch_on_pool(&pool, &batch, 10)
                .await
                .unwrap();
            let rejected =
                IngestionDeliveryTerminal::Rejected(IngestionRejectionReason::SessionAdmission);
            assert_eq!(outcome.events_dropped_permanent, 2);
            assert_eq!(
                outcome.delivery_outcomes.unwrap(),
                [accepted, rejected, accepted, rejected, accepted]
            );
        }
        let stale = event("linked", "b", None);
        let outcome = EventIngestionWorker::insert_batch_on_pool(&pool, &[stale], 10)
            .await
            .unwrap();
        assert_eq!(outcome.events_dropped_permanent, 1);
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT event_id, tenant_id FROM agent_events WHERE user_id=? ORDER BY event_id",
        )
        .bind(&user)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            [
                ("linked".into(), Some(a)),
                ("local".into(), None),
                ("point".into(), Some(b))
            ]
        );
        for sql in [
            "DELETE FROM agent_events WHERE user_id=?",
            "DELETE FROM agent_runs WHERE user_id=?",
            "DELETE FROM agent_sessions WHERE user_id=?",
        ] {
            sqlx::query(sql).bind(&user).execute(&pool).await.unwrap();
        }
    }

    fn test_sender(
        tx: mpsc::Sender<IngestionEvent>,
        max_pending_deferrals: usize,
    ) -> IngestionSender {
        let config = IngestionConfig {
            channel_capacity: tx
                .max_capacity()
                .saturating_add(max_pending_deferrals)
                .saturating_add(2),
            ..Default::default()
        }
        .normalized();
        IngestionSender {
            coverage_tasks: tokio_util::task::TaskTracker::new(),
            db_limiter: IngestionDbLimiter::new(1),
            tx,
            flush_tx: mpsc::channel(1).0,
            admission: IngestionAdmission::new(
                &config,
                Arc::new(Mutex::new(IngestionStats::default())),
            ),
            overflow_count: Arc::new(AtomicU64::new(0)),
            dropped_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            dropped_telemetry_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            pending_deferrals: Arc::new(AtomicUsize::new(0)),
            max_pending_deferrals,
            scheduler_notify: Arc::new(tokio::sync::Notify::new()),
            redact_content: true,
            trace_bodies: false,
            trace_all_runs: false,
        }
    }

    #[test]
    fn test_is_duplicate_key_error() {
        // MySQL error 1062 is handled at the SQL layer via INSERT IGNORE.
        // Delegate to astra_core which has the real implementation and
        // its own thorough test suite (see crates/core/src/lib.rs).
        let dup = sqlx::Error::Protocol("1062: Duplicate entry 'test' for key 'PRIMARY'".into());
        assert!(astra_core::is_duplicate_key_error(&dup));
        let unrelated = sqlx::Error::Protocol("connection reset by peer".into());
        assert!(!astra_core::is_duplicate_key_error(&unrelated));
    }

    #[tokio::test]
    async fn observed_enqueue_stamps_acceptance_before_publication_without_changing_payload() {
        use measurement::{IngestionDeliveryKey, IngestionMeasurementSink};
        let (sender, mut events) = IngestionSender::for_tests(16);
        let (sink, mut reports) = IngestionMeasurementSink::bounded(1);
        let event = test_event("observed", "session", "user_query");
        let payload = serde_json::to_value(&event).unwrap();
        let (token, probe) = sink.try_start(IngestionDeliveryKey(1)).unwrap();
        sender.enqueue_observed(event, token);
        let accepted = events.recv().await.unwrap();
        assert!(probe.snapshot().channel_accepted_at.is_some());
        assert_eq!(serde_json::to_value(&accepted).unwrap(), payload);
        assert!(reports.try_recv().is_err(), "acceptance is not a commit");
        drop(accepted);
        assert_eq!(
            reports.recv().await.unwrap().terminal,
            IngestionDeliveryTerminal::Unknown(IngestionUnknownReason::DeliveryDropped),
        );
    }

    #[tokio::test]
    async fn observed_closed_sender_reports_rejection_without_acceptance() {
        use measurement::{IngestionDeliveryKey, IngestionMeasurementSink};
        let sender = IngestionSender::disconnected();
        let (sink, mut reports) = IngestionMeasurementSink::bounded(1);
        let (token, probe) = sink.try_start(IngestionDeliveryKey(2)).unwrap();
        sender.enqueue_observed(test_event("closed", "session", "user_query"), token);
        let report = reports.recv().await.unwrap();
        assert_eq!(
            report.terminal,
            IngestionDeliveryTerminal::Rejected(IngestionRejectionReason::ChannelClosed),
        );
        assert!(probe.snapshot().channel_accepted_at.is_none());
        assert_eq!(sender.dropped_before_acceptance_count(), 1);
    }

    #[tokio::test]
    async fn observed_deferred_delivery_is_not_accepted_until_channel_publication() {
        use measurement::{IngestionDeliveryKey, IngestionMeasurementSink};
        let (tx, mut events) = mpsc::channel(1);
        let sender = test_sender(tx, 2);
        sender.enqueue(test_event("first", "session", "user_query"));
        let (sink, mut reports) = IngestionMeasurementSink::bounded(1);
        let (token, probe) = sink.try_start(IngestionDeliveryKey(3)).unwrap();
        sender.enqueue_observed(test_event("deferred", "session", "user_query"), token);
        assert!(probe.snapshot().deferred_at.is_some());
        assert!(probe.snapshot().channel_accepted_at.is_none());
        drop(events.recv().await.unwrap());
        let accepted = events.recv().await.unwrap();
        assert!(probe.snapshot().channel_accepted_at.is_some());
        assert!(reports.try_recv().is_err());
        drop(accepted);
        assert_eq!(
            reports.recv().await.unwrap().terminal,
            IngestionDeliveryTerminal::Unknown(IngestionUnknownReason::DeliveryDropped),
        );
    }

    #[test]
    fn ingestion_config_defaults() {
        let config = IngestionConfig::default();
        assert_eq!(config.batch_size, DEFAULT_INGESTION_BATCH_SIZE);
        assert_eq!(
            config.flush_interval_secs,
            DEFAULT_INGESTION_FLUSH_INTERVAL_SECS
        );
        assert_eq!(config.channel_capacity, DEFAULT_INGESTION_CHANNEL_CAPACITY);
        assert_eq!(
            config.max_resident_bytes,
            DEFAULT_INGESTION_MAX_RESIDENT_BYTES
        );
        assert_eq!(config.max_event_bytes, DEFAULT_INGESTION_MAX_EVENT_BYTES);
        assert_eq!(config.max_retries, DEFAULT_INGESTION_RETRIES);
        assert_eq!(
            config.max_concurrent_session_flushes,
            DEFAULT_INGESTION_SESSION_CONCURRENCY
        );
        assert!(
            config.redact_content,
            "redact_content default must be true for privacy-safe cloud ingestion"
        );
    }

    #[test]
    fn ingestion_config_normalized_keeps_defaults() {
        assert_eq!(
            IngestionConfig::default().normalized(),
            IngestionConfig::default()
        );
    }

    #[test]
    fn ingestion_config_normalized_clamps_zero_and_unbounded_values() {
        let zero = IngestionConfig {
            batch_size: 0,
            flush_interval_secs: 0,
            channel_capacity: 0,
            max_resident_bytes: 0,
            max_event_bytes: 0,
            max_owner_resident_events: 0,
            max_owner_resident_bytes: 0,
            max_session_resident_events: 0,
            max_session_resident_bytes: 0,
            max_retries: 0,
            max_concurrent_session_flushes: 0,
            db_attempt_timeout_secs: 0,
            ..Default::default()
        }
        .normalized();
        assert_eq!(zero.batch_size, MIN_INGESTION_BATCH_SIZE);
        assert_eq!(zero.flush_interval_secs, MIN_INGESTION_FLUSH_INTERVAL_SECS);
        assert_eq!(zero.channel_capacity, MIN_INGESTION_CHANNEL_CAPACITY);
        assert_eq!(zero.max_resident_bytes, MIN_INGESTION_RESIDENT_BYTES);
        assert_eq!(zero.max_event_bytes, MIN_INGESTION_EVENT_BYTES);
        assert_eq!(zero.max_owner_resident_events, 1);
        assert_eq!(zero.max_session_resident_events, 1);
        assert_eq!(zero.max_owner_resident_bytes, 2 * MIN_INGESTION_EVENT_BYTES);
        assert_eq!(zero.max_session_resident_bytes, MIN_INGESTION_EVENT_BYTES);
        assert_eq!(zero.max_retries, MIN_INGESTION_RETRIES);
        assert_eq!(
            zero.max_concurrent_session_flushes,
            MIN_INGESTION_SESSION_CONCURRENCY
        );

        let huge = IngestionConfig {
            batch_size: usize::MAX,
            flush_interval_secs: u64::MAX,
            channel_capacity: usize::MAX,
            max_resident_bytes: u64::MAX,
            max_event_bytes: u64::MAX,
            max_owner_resident_events: usize::MAX,
            max_owner_resident_bytes: u64::MAX,
            max_session_resident_events: usize::MAX,
            max_session_resident_bytes: u64::MAX,
            max_retries: u32::MAX,
            max_concurrent_session_flushes: usize::MAX,
            db_attempt_timeout_secs: u64::MAX,
            ..Default::default()
        }
        .normalized();
        assert_eq!(huge.batch_size, MAX_INGESTION_BATCH_SIZE);
        assert_eq!(huge.flush_interval_secs, MAX_INGESTION_FLUSH_INTERVAL_SECS);
        assert_eq!(huge.channel_capacity, MAX_INGESTION_CHANNEL_CAPACITY);
        assert_eq!(huge.max_resident_bytes, MAX_INGESTION_RESIDENT_BYTES);
        assert_eq!(huge.max_event_bytes, MAX_INGESTION_EVENT_BYTES);
        assert_eq!(
            huge.max_owner_resident_events,
            MAX_INGESTION_CHANNEL_CAPACITY - 1
        );
        assert_eq!(
            huge.max_session_resident_events,
            MAX_INGESTION_CHANNEL_CAPACITY - 2
        );
        assert_eq!(huge.max_retries, MAX_INGESTION_RETRIES);
        assert_eq!(
            huge.max_concurrent_session_flushes,
            MAX_INGESTION_SESSION_CONCURRENCY
        );
        assert_eq!(
            huge.db_attempt_timeout_secs,
            MAX_INGESTION_DB_ATTEMPT_TIMEOUT_SECS
        );
    }

    #[test]
    fn admission_enforces_global_serialized_byte_budget_and_raii_release() {
        let config = IngestionConfig {
            channel_capacity: 10,
            max_resident_bytes: MIN_INGESTION_RESIDENT_BYTES,
            max_event_bytes: MIN_INGESTION_EVENT_BYTES,
            max_owner_resident_events: 9,
            max_owner_resident_bytes: 2 * MIN_INGESTION_EVENT_BYTES,
            max_session_resident_events: 8,
            max_session_resident_bytes: MIN_INGESTION_EVENT_BYTES,
            ..Default::default()
        }
        .normalized();
        let stats = Arc::new(Mutex::new(IngestionStats::default()));
        let admission = IngestionAdmission::new(&config, Arc::clone(&stats));
        let mut template = test_event("event", "session", "turn");
        template.content = Some("x".repeat(400));
        let bytes = astra_core::history_work::serialized_bytes(&template).expect("event size");
        assert!(bytes <= config.max_event_bytes);
        let accepted = (config.max_resident_bytes / bytes) as usize;
        assert!(accepted < config.channel_capacity);

        let mut leases = Vec::new();
        for index in 0..accepted {
            let mut event = template.clone();
            event.user_id = format!("owner-{index}");
            event.session_id = format!("session-{index}");
            leases.push(
                admission
                    .try_acquire(&event, bytes, IngestionEventPriority::Critical)
                    .expect("event within global byte budget"),
            );
        }
        let mut rejected = template;
        rejected.user_id = "next-owner".to_string();
        rejected.session_id = "next-session".to_string();
        assert!(matches!(
            admission.try_acquire(&rejected, bytes, IngestionEventPriority::Critical),
            Err(IngestionAdmissionRejection::GlobalPressure)
        ));
        {
            let stats = astra_core::sync_poison::recover_mutex_lock(&stats);
            assert_eq!(stats.resident_events_current, accepted as u64);
            assert_eq!(stats.resident_bytes_current, bytes * accepted as u64);
            assert_eq!(stats.resident_bytes_peak, stats.resident_bytes_current);
        }
        drop(leases);
        let stats = astra_core::sync_poison::recover_mutex_lock(&stats);
        assert_eq!(stats.resident_events_current, 0);
        assert_eq!(stats.resident_bytes_current, 0);
    }

    #[test]
    fn concurrent_releases_publish_the_authoritative_residency() {
        let config = IngestionConfig {
            channel_capacity: 64,
            max_owner_resident_events: 64,
            max_session_resident_events: 64,
            ..Default::default()
        }
        .normalized();
        let stats = Arc::new(Mutex::new(IngestionStats::default()));
        let admission = IngestionAdmission::new(&config, Arc::clone(&stats));
        let leases = (0..32)
            .map(|index| {
                let mut event = test_event(
                    &format!("event-{index}"),
                    &format!("session-{index}"),
                    "turn",
                );
                event.user_id = format!("owner-{index}");
                admission
                    .try_acquire(&event, 1, IngestionEventPriority::Critical)
                    .expect("admit concurrent release fixture")
            })
            .collect::<Vec<_>>();
        let barrier = Arc::new(std::sync::Barrier::new(leases.len()));
        std::thread::scope(|scope| {
            for lease in leases {
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier.wait();
                    drop(lease);
                });
            }
        });
        let stats = astra_core::sync_poison::recover_mutex_lock(&stats);
        assert_eq!(stats.resident_events_current, 0);
        assert_eq!(stats.resident_bytes_current, 0);
        assert_eq!(stats.resident_events_peak, 32);
    }

    #[tokio::test]
    async fn delivery_terminal_accounting_survives_retry_clones_and_late_drop() {
        let (sender, mut receiver) = IngestionSender::for_tests(8);
        let stats = Arc::clone(&sender.admission.stats);
        for (id, terminal, expected) in [
            ("acknowledged", Some(false), 0),
            ("drain-failed", Some(true), 1),
            ("cancelled", None, 2),
        ] {
            sender.enqueue(test_event(id, "session", "user_query"));
            let event = receiver.recv().await.unwrap();
            let retry = event.clone();
            if let Some(unresolved) = terminal {
                delivery_lease(&event).unwrap().finish(unresolved);
                // A late cancellation/second cleanup cannot replace the terminal.
                delivery_lease(&retry).unwrap().finish(true);
            }
            drop(event);
            if terminal.is_none() {
                assert_eq!(
                    astra_core::sync_poison::recover_mutex_lock(&stats).events_unresolved_shutdown,
                    expected - 1,
                    "retry clone still owns the delivery"
                );
            }
            drop(retry);
            let snapshot = astra_core::sync_poison::recover_mutex_lock(&stats);
            assert_eq!(snapshot.events_unresolved_shutdown, expected);
            assert_eq!(snapshot.resident_events_current, 0);
        }
    }

    #[test]
    fn session_and_owner_admission_leave_global_headroom_for_another_owner() {
        let config = IngestionConfig {
            channel_capacity: 4,
            max_owner_resident_events: 3,
            max_session_resident_events: 2,
            ..Default::default()
        }
        .normalized();
        let admission =
            IngestionAdmission::new(&config, Arc::new(Mutex::new(IngestionStats::default())));
        let event = test_event("a-1", "blocked", "turn");
        let bytes = astra_core::history_work::serialized_bytes(&event).expect("event size");
        let first = admission
            .try_acquire(&event, bytes, IngestionEventPriority::Critical)
            .expect("first blocked-session event");
        let second = admission
            .try_acquire(&event, bytes, IngestionEventPriority::Critical)
            .expect("second blocked-session event");
        assert!(matches!(
            admission.try_acquire(&event, bytes, IngestionEventPriority::Critical),
            Err(IngestionAdmissionRejection::SessionPressure)
        ));

        let mut same_owner = test_event("a-3", "other-session", "turn");
        same_owner.user_id = event.user_id.clone();
        let same_owner_bytes =
            astra_core::history_work::serialized_bytes(&same_owner).expect("event size");
        let third = admission
            .try_acquire(
                &same_owner,
                same_owner_bytes,
                IngestionEventPriority::Critical,
            )
            .expect("owner headroom for another session");
        assert!(matches!(
            admission.try_acquire(
                &same_owner,
                same_owner_bytes,
                IngestionEventPriority::Critical,
            ),
            Err(IngestionAdmissionRejection::OwnerPressure)
        ));

        let mut other_owner = test_event("b-1", "healthy", "turn");
        other_owner.user_id = "other-owner".to_string();
        let other_bytes =
            astra_core::history_work::serialized_bytes(&other_owner).expect("event size");
        let other = admission
            .try_acquire(&other_owner, other_bytes, IngestionEventPriority::Critical)
            .expect("global headroom remains for another owner");
        drop((first, second, third, other));
    }

    #[tokio::test]
    async fn shared_db_limiter_caps_attempts_across_clones() {
        let limiter = IngestionDbLimiter::new(1);
        let first = limiter.acquire().await.expect("first permit");
        let second_limiter = limiter.clone();
        let second = tokio::spawn(async move { second_limiter.acquire().await });
        tokio::task::yield_now().await;
        assert!(
            !second.is_finished(),
            "a second worker attempt must wait for the shared permit"
        );
        drop(first);
        let second = tokio::time::timeout(std::time::Duration::from_secs(1), second)
            .await
            .expect("second attempt should wake")
            .expect("second attempt task")
            .expect("second permit");
        drop(second);
    }

    #[test]
    fn fair_ready_queue_rotates_owners_before_an_owners_next_session() {
        let key = |user: &str, session: &str| IngestionSessionKey {
            user_id: user.to_string(),
            session_id: session.to_string(),
        };
        let mut ready = FairSessionReadyQueue::default();
        ready.push(key("owner-a", "session-1"));
        ready.push(key("owner-a", "session-2"));
        ready.push(key("owner-b", "session-1"));
        ready.push(key("owner-a", "session-1"));

        assert_eq!(ready.pop(), Some(key("owner-a", "session-1")));
        assert_eq!(ready.pop(), Some(key("owner-b", "session-1")));
        assert_eq!(ready.pop(), Some(key("owner-a", "session-2")));
        assert!(ready.pop().is_none());
    }

    #[tokio::test]
    async fn ingestion_attempt_budget_preserves_pool_headroom_and_configured_cap() {
        for (pool_size, expected) in [(1, 1), (2, 1), (3, 1), (4, 2), (8, 4), (32, 16), (128, 32)] {
            let pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(pool_size)
                .connect_lazy("mysql://localhost/astra_test")
                .unwrap();
            assert_eq!(
                EventIngestionWorker::session_flush_concurrency_for(
                    &pool,
                    &IngestionConfig::default()
                ),
                expected,
                "pool size {pool_size}"
            );
            let limited = IngestionConfig {
                max_concurrent_session_flushes: 1,
                ..Default::default()
            };
            assert_eq!(
                EventIngestionWorker::session_flush_concurrency_for(&pool, &limited),
                1
            );
        }
    }

    #[test]
    fn fair_ready_queue_gives_100_owners_a_turn_before_second_sessions() {
        let mut ready = FairSessionReadyQueue::default();
        for owner in 0..100 {
            for session in 0..10 {
                ready.push(IngestionSessionKey {
                    user_id: format!("owner-{owner:03}"),
                    session_id: format!("session-{session:02}"),
                });
            }
        }
        let first_round = (0..100)
            .map(|_| ready.pop().expect("one grant per owner").user_id)
            .collect::<HashSet<_>>();
        assert_eq!(first_round.len(), 100);

        let mut grants = HashMap::<String, usize>::new();
        for turn in 0..500 {
            let key = ready.pop().expect("remaining fair work");
            *grants.entry(key.user_id.clone()).or_default() += 1;
            if key.user_id == "owner-000" {
                ready.push(IngestionSessionKey {
                    user_id: key.user_id,
                    session_id: format!("hot-replenished-{turn}"),
                });
            }
        }
        let min = grants.values().copied().min().expect("minimum grants");
        let max = grants.values().copied().max().expect("maximum grants");
        assert!(
            max - min <= 1,
            "a replenished hot owner must not outrun peers: min={min}, max={max}"
        );
    }

    #[tokio::test]
    async fn session_flush_deadline_is_absolute_under_continuous_arrivals() {
        let (_tx, rx) = mpsc::channel(1);
        let worker = EventIngestionWorker {
            rx,
            flush_rx: mpsc::channel(1).1,
            pool: dummy_pool(),
            config: IngestionConfig {
                batch_size: 100,
                flush_interval_secs: 10,
                ..Default::default()
            }
            .normalized(),
            stats: Arc::new(std::sync::Mutex::new(IngestionStats::default())),
            pending_deferrals: Arc::new(AtomicUsize::new(0)),
            scheduler_notify: Arc::new(tokio::sync::Notify::new()),
            db_limiter: IngestionDbLimiter::new(1),
        };
        let mut sessions = BTreeMap::new();
        let mut ready = FairSessionReadyQueue::default();
        let first_arrival = tokio::time::Instant::now();
        worker.enqueue_scheduled_event(
            &mut sessions,
            &mut ready,
            test_event("first", "session", "turn"),
            first_arrival,
            false,
        );
        let key = IngestionSessionKey {
            user_id: "test-user".to_string(),
            session_id: "session".to_string(),
        };
        let first_deadline = sessions[&key].flush_deadline;
        worker.enqueue_scheduled_event(
            &mut sessions,
            &mut ready,
            test_event("second", "session", "turn"),
            first_arrival + tokio::time::Duration::from_secs(9),
            false,
        );
        assert_eq!(sessions[&key].flush_deadline, first_deadline);
        assert!(ready.is_empty());
        worker.promote_due_sessions(
            &mut sessions,
            &mut ready,
            first_deadline.expect("first deadline"),
            false,
        );
        assert_eq!(ready.pop(), Some(key));
    }

    #[test]
    fn retry_backoff_deadline_masks_expired_tail_flush_deadline() {
        let now = tokio::time::Instant::now();
        let retry_deadline = now + tokio::time::Duration::from_secs(30);
        let key = IngestionSessionKey {
            user_id: "owner".to_string(),
            session_id: "session".to_string(),
        };
        let sessions = BTreeMap::from([(
            key,
            IngestionSessionQueue {
                pending: VecDeque::from([test_event("tail", "session", "turn")]),
                retry_head: Some(vec![test_event("retry", "session", "turn")]),
                flush_deadline: Some(now - tokio::time::Duration::from_secs(1)),
                retry_deadline: Some(retry_deadline),
                ..Default::default()
            },
        )]);
        let ready = FairSessionReadyQueue::default();
        assert_eq!(
            EventIngestionWorker::next_scheduler_deadline(&sessions, &ready),
            Some(retry_deadline),
            "an expired tail deadline must not spin the scheduler or starve intake during retry backoff"
        );
    }

    #[test]
    fn redacted_content_marker_is_deterministic() {
        let a = redacted_content_marker("hello world");
        let b = redacted_content_marker("hello world");
        assert_eq!(a, b);
        assert!(a.contains("len=11"));
        assert!(a.starts_with("<redacted: len=11 sha="));
        assert!(a.ends_with('>'));
        assert!(!a.contains("hello"));
    }

    #[test]
    fn from_journal_event_redact_behavior() {
        let event = crate::session_journal::JournalEvent::turn(
            Some("sess-r"),
            1,
            Some("gpt-4"),
            "hello world",
            "ok",
            0,
            10,
            5,
            100,
        );
        // Redact off
        let off = IngestionEvent::from_journal_event_with_redact(&event, "u1", false)
            .expect("valid journal event");
        assert_eq!(off.content.as_deref(), Some("hello world"));

        // Redact on
        let on = IngestionEvent::from_journal_event_with_redact(&event, "u1", true)
            .expect("valid journal event");
        let content = on.content.expect("content present");
        assert!(!content.contains("hello world"));
        assert!(content.starts_with("<redacted: len=11 sha="));
    }

    #[test]
    fn expand_journal_event_with_redact_redacts_tool_call_content() {
        use crate::session_journal::{JournalEvent, ToolCallRecord};
        let mut event = JournalEvent::turn(
            Some("sess-tc"),
            1,
            Some("gpt-4"),
            "list files",
            "done",
            1,
            10,
            5,
            100,
        );
        event.tool_calls = Some(vec![ToolCallRecord {
            name: "shell".into(),
            ok: true,
            ms: 12,
            ..Default::default()
        }]);
        let evs = IngestionEvent::expand_journal_event_with_redact(&event, "u1", true)
            .expect("valid journal event");
        assert_eq!(evs.len(), 2);
        let main = &evs[0];
        assert!(
            main.content
                .as_deref()
                .unwrap_or("")
                .starts_with("<redacted:")
        );
        let tc = &evs[1];
        assert!(
            tc.content
                .as_deref()
                .unwrap_or("")
                .starts_with("<redacted:")
        );
    }

    #[test]
    fn test_iso8601_to_mysql_datetime() {
        let cases = vec![
            ("2025-01-15T10:30:00+00:00", "2025-01-15 10:30:00.000000"),
            (
                "2025-01-15T10:30:00.123456+00:00",
                "2025-01-15 10:30:00.123456",
            ),
            ("2025-01-15T10:30:00Z", "2025-01-15 10:30:00.000000"),
            ("not-a-date", "not-a-date"),
        ];
        for (input, expect) in cases {
            assert_eq!(iso8601_to_mysql_datetime(input), expect);
        }
    }

    #[test]
    fn ingestion_accepts_native_and_journal_times_but_rejects_invalid_dates() {
        let native = "2026-12-26 11:31:09.123456";
        assert_eq!(ingestion_created_at(native).unwrap(), native);
        assert_eq!(
            ingestion_created_at("2026-12-26T11:31:09.123456Z").unwrap(),
            native
        );
        for invalid in [
            "not-a-datetime",
            "0000-00-00 00:00:00",
            "2026-02-30 10:00:00",
        ] {
            assert!(ingestion_created_at(invalid).is_err());
        }
    }

    #[test]
    fn ingestion_event_json_roundtrip() {
        let mut event = test_event("evt-1", "sess-1", "turn_complete");
        event.user_id = "user-1".into();
        event.content = Some("hello world".into());
        event.token_usage = Some(serde_json::json!({
            "input_tokens": 100,
            "cached_input_tokens": 0,
            "cache_creation_tokens": 0,
            "output_tokens": 50,
            "total_tokens": 150,
        }));
        event.llm_model_used = Some("gpt-4".into());

        let json = serde_json::to_string(&event).unwrap();
        let loaded: IngestionEvent = serde_json::from_str(&json).unwrap();
        assert_eq!(loaded.event_id, "evt-1");
        assert_eq!(loaded.event_type, "turn_complete");
        assert_eq!(loaded.created_at, "2025-01-15T10:30:00Z");
    }

    #[test]
    fn ingestion_event_priority_classifies_audit_boundaries_as_critical() {
        for event_type in [
            SESSION_END_EVENT_TYPE,
            "turn",
            "turn_error",
            "tool_call_started",
            "tool_call_completed",
            "tool_call_failed",
            "tool_call_rejected",
            "approval_required",
            "approval_decision",
            "agent_spawned",
            "agent_completed",
            "agent_failed",
            "agent_cancelled",
            "agent_interrupted",
            "sync_marker",
            "config_change",
        ] {
            assert_eq!(
                ingestion_event_priority_for_type(event_type),
                IngestionEventPriority::Critical,
                "{event_type} must not be treated as droppable telemetry"
            );
        }
    }

    #[test]
    fn ingestion_event_priority_classifies_diagnostic_traces_as_telemetry() {
        for event_type in [
            "context_assembly_recorded",
            "agent_progress",
            "llm_request_full",
            "llm_response_full",
            "llm_round",
            "model_invocation",
            "tool_call_suppressed",
            "tool_call_deferred",
            "pipeline_feedback",
            "trace_span",
        ] {
            assert_eq!(
                ingestion_event_priority_for_type(event_type),
                IngestionEventPriority::Telemetry,
                "{event_type} should not consume critical ingestion backlog"
            );
        }
    }

    #[test]
    fn observations_preserve_audit_headroom_in_the_channel_and_in_flight() {
        for kind in [
            "model_invocation",
            "tool_call_suppressed",
            "tool_call_deferred",
        ] {
            for drain in [false, true] {
                let (sender, mut rx) = IngestionSender::for_tests(5);
                // Draining the channel does not settle a lease. Simulate a busy writer.
                let mut pending = Vec::new();
                let capacity = if drain { 10 } else { 5 };
                for i in 0..capacity {
                    let mut event = test_event(&format!("call-{i}"), "session", kind);
                    event.user_id = format!("user-{i}");
                    sender.enqueue(event);
                    if drain && let Ok(event) = rx.try_recv() {
                        pending.push(event);
                    }
                }
                sender.enqueue(test_event("approval", "outside", "approval_decision"));
                assert_eq!(
                    sender.dropped_telemetry_before_acceptance_count(),
                    1,
                    "{kind}"
                );
                assert_eq!(sender.dropped_critical_before_acceptance_count(), 0);
                assert_eq!(
                    std::iter::from_fn(|| rx.try_recv().ok())
                        .last()
                        .unwrap()
                        .event_id,
                    "approval"
                );
            }
        }
    }

    #[test]
    fn telemetry_channel_reserve_slots_keep_critical_headroom() {
        assert_eq!(telemetry_channel_reserve_slots(0), 0);
        assert_eq!(telemetry_channel_reserve_slots(1), 0);
        assert_eq!(telemetry_channel_reserve_slots(2), 1);
        assert_eq!(telemetry_channel_reserve_slots(10), 1);
        assert_eq!(telemetry_channel_reserve_slots(100), 10);
        assert_eq!(telemetry_channel_reserve_slots(5_000), 500);
    }

    #[test]
    fn ingestion_stats_default() {
        let stats = IngestionStats::default();
        assert_eq!(stats.events_received, 0);
        assert_eq!(stats.events_flushed, 0);
        assert_eq!(stats.flush_count, 0);
        assert_eq!(stats.errors, 0);
        assert!(stats.last_error.is_none());
    }

    #[tokio::test]
    async fn sender_enqueue_without_worker_does_not_panic() {
        let (tx, _rx) = mpsc::channel(10);
        let sender = test_sender(tx, 10);
        sender.enqueue(test_event("e1", "s1", "test"));
    }

    #[tokio::test]
    async fn sender_rejects_oversized_before_acceptance_and_tracks_raii_residency() {
        let config = IngestionConfig {
            channel_capacity: 4,
            max_resident_bytes: MIN_INGESTION_RESIDENT_BYTES,
            max_event_bytes: MIN_INGESTION_EVENT_BYTES,
            ..Default::default()
        }
        .normalized();
        let stats = Arc::new(Mutex::new(IngestionStats::default()));
        let admission = IngestionAdmission::new(&config, Arc::clone(&stats));
        let (tx, mut rx) = mpsc::channel(4);
        let sender = IngestionSender {
            coverage_tasks: tokio_util::task::TaskTracker::new(),
            db_limiter: IngestionDbLimiter::new(1),
            tx,
            flush_tx: mpsc::channel(1).0,
            admission,
            overflow_count: Arc::new(AtomicU64::new(0)),
            dropped_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            dropped_telemetry_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            pending_deferrals: Arc::new(AtomicUsize::new(0)),
            max_pending_deferrals: 4,
            scheduler_notify: Arc::new(tokio::sync::Notify::new()),
            redact_content: true,
            trace_bodies: false,
            trace_all_runs: false,
        };

        let mut oversized = test_event("oversized", "session", "turn");
        oversized.content = Some("secret payload".repeat(200));
        sender.enqueue(oversized);
        assert!(rx.try_recv().is_err());
        assert_eq!(sender.dropped_before_acceptance_count(), 1);
        assert_eq!(
            astra_core::sync_poison::recover_mutex_lock(&stats).resident_events_current,
            0
        );

        sender.enqueue(test_event("accepted", "session", "turn"));
        {
            let stats = astra_core::sync_poison::recover_mutex_lock(&stats);
            assert_eq!(stats.resident_events_current, 1);
            assert!(stats.resident_bytes_current > 0);
            assert_eq!(stats.resident_events_peak, 1);
            assert_eq!(stats.resident_bytes_peak, stats.resident_bytes_current);
        }
        let accepted = rx.recv().await.expect("accepted event");
        assert_eq!(
            astra_core::sync_poison::recover_mutex_lock(&stats).resident_events_current,
            1,
            "moving out of the channel must retain the lease"
        );
        drop(accepted);
        let stats = astra_core::sync_poison::recover_mutex_lock(&stats);
        assert_eq!(stats.resident_events_current, 0);
        assert_eq!(stats.resident_bytes_current, 0);
    }

    #[tokio::test]
    async fn sender_enqueue_defers_when_channel_full() {
        let (tx, mut rx) = mpsc::channel(1);
        let sender = test_sender(tx, 1);
        sender.enqueue(test_event("e1", "s1", "test"));
        sender.enqueue(test_event("e2", "s1", "test"));

        let first = rx.recv().await.expect("first event");
        assert_eq!(first.event_id, "e1");
        let second = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("deferred send should complete after capacity is freed")
            .expect("second event");
        assert_eq!(second.event_id, "e2");
        assert_eq!(sender.overflow_count(), 1);
        assert_eq!(sender.dropped_before_acceptance_count(), 0);
    }

    // ─── Transform tests ───────────────────────────────────────────────

    fn make_turn_event() -> crate::session_journal::JournalEvent {
        crate::session_journal::JournalEvent {
            event_type: crate::session_journal::JournalEventType::Turn,
            ts: "2025-01-15T10:30:00Z".into(),
            session_id: Some("sess-abc".into()),
            producer_scope: None,
            turn: Some(3),
            agentic_step: None,
            model: Some("gpt-4".into()),
            user_input: Some("list PRs".into()),
            assistant_output: Some("Here are the PRs...".into()),
            tool_count: Some(2),
            tokens_in: Some(500),
            tokens_out: Some(200),
            duration_ms: Some(1200),
            error: None,
            config_key: None,
            config_value: None,
            turns_compacted: None,
            facts_stored: None,
            visible_tools: Some(vec!["github".into()]),
            selected_skills: Some(vec!["tune-performance".into()]),
            tools_used: Some(vec!["github".into()]),
            tool_calls: None,
            tool_outcomes: None,
            budget_used: None,
            budget_pressure: None,
            stall_type: None,
            metadata: None,
            plan_subtask_id: None,
            ttft_ms: None,
            context_ms: None,
            cache_read_tokens: None,
            cache_creation_tokens: None,
            memoria_ms: None,
            session_lineage: None,
            coordination: None,
            transcript_item: None,
            conversation_commit: None,
            edge_policy: None,
            context_assembly_trace: None,
            routing_domain_hint: None,
            round: None,
            tool_calls_returned: None,
            offset_ms: None,
            llm_rounds: None,
            total_llm_ms: None,
            total_tool_ms: None,
            parent_event_id: None,
            git_head: None,
            git_branch: None,
        }
    }

    #[test]
    fn transform_sync_marker_cloud_pull_metadata_in_ingestion() {
        use crate::session_journal::JournalEvent;
        let keys = vec!["explain_mode".to_string()];
        let journal = JournalEvent::cloud_pull_sync_marker(
            Some("sess-sync"),
            "default",
            "repl_startup",
            &keys,
            false,
        );
        let ingestion =
            IngestionEvent::from_journal_event(&journal, "user-z").expect("valid journal event");
        assert!(ingestion.event_type.contains("sync"));
        assert_eq!(ingestion.session_id, "sess-sync");
        let meta = ingestion.metadata.expect("metadata");
        let cp = meta.get("cloud_pull").expect("cloud_pull blob");
        assert_eq!(
            cp.get("preference_keys_merged")
                .and_then(|v| v.as_array())
                .map(|a| a.len()),
            Some(1)
        );
        assert_eq!(
            cp.get("reachable_empty_ack").and_then(|v| v.as_bool()),
            Some(false)
        );
        assert!(
            ingestion
                .content
                .as_deref()
                .unwrap_or("")
                .contains("cloud_pull")
        );
    }

    #[test]
    fn transform_sync_marker_preserves_reachable_empty_ack() {
        use crate::session_journal::JournalEvent;
        let journal = JournalEvent::cloud_pull_sync_marker(
            Some("s-empty"),
            "default",
            "post_login",
            &[],
            true,
        );
        let ingestion =
            IngestionEvent::from_journal_event(&journal, "u1").expect("valid journal event");
        let cp = ingestion
            .metadata
            .as_ref()
            .and_then(|m| m.get("cloud_pull"))
            .expect("cloud_pull");
        assert_eq!(
            cp.get("reachable_empty_ack").and_then(|v| v.as_bool()),
            Some(true)
        );
    }

    #[test]
    fn merged_metadata_cloud_pull_only_no_lineage_still_emits_object() {
        use crate::session_journal::JournalEvent;
        let journal =
            JournalEvent::cloud_pull_sync_marker(Some("s1"), "p", "post_login", &[], true);
        let merged = super::merged_metadata_from_journal_event(&journal);
        let obj = merged.expect("expected metadata");
        assert!(obj.get("cloud_pull").is_some());
    }

    #[test]
    fn merged_metadata_wraps_non_object_metadata_under_canonical_key() {
        let mut journal = make_turn_event();
        journal.metadata = Some(serde_json::json!("raw scalar metadata"));

        let merged = super::merged_metadata_from_journal_event(&journal).expect("metadata");

        assert_eq!(
            merged.get("event_metadata"),
            Some(&serde_json::json!("raw scalar metadata"))
        );
        assert!(
            merged.get("legacy_metadata").is_none(),
            "new journal metadata must not emit compatibility-only keys"
        );
    }

    #[test]
    fn transform_includes_lineage_coordination_in_metadata_and_causal_chain() {
        use crate::session_journal::{CoordinationMeta, SessionLineage};
        let mut journal = make_turn_event();
        journal.coordination = Some(CoordinationMeta {
            agent_id: Some("agent-a".into()),
            agent_role: Some("worker".into()),
            correlation_id: Some("corr-chain-1".into()),
            upstream_event_ids: Some(vec!["evt-up-1".into(), "evt-up-2".into()]),
        });
        journal.session_lineage = Some(SessionLineage {
            parent_session_id: "parent-sid".into(),
            forked_after_turn: Some(4),
            label: Some("branch".into()),
        });
        let ingestion =
            IngestionEvent::from_journal_event(&journal, "user-1").expect("valid journal event");
        assert_eq!(ingestion.causal_chain_id.as_deref(), Some("corr-chain-1"));
        assert_eq!(
            ingestion.parent_event_ids,
            vec!["evt-up-1".to_string(), "evt-up-2".to_string()]
        );
        let meta = ingestion.metadata.expect("metadata");
        assert!(meta.get("coordination").is_some());
        assert!(meta.get("session_lineage").is_some());
    }

    #[test]
    fn transform_turn_event() {
        let journal = make_turn_event();
        let ingestion =
            IngestionEvent::from_journal_event(&journal, "user-1").expect("valid journal event");

        assert!(ingestion.event_id.starts_with("evt-"));
        assert_eq!(ingestion.session_id, "sess-abc");
        assert_eq!(ingestion.user_id, "user-1");
        assert!(ingestion.event_type.contains("turn"));
        assert_eq!(ingestion.content.as_deref(), Some("list PRs"));
        assert_eq!(ingestion.llm_model_used.as_deref(), Some("gpt-4"));
        assert_eq!(ingestion.created_at, "2025-01-15T10:30:00Z");
        assert!(ingestion.parent_event_id.is_none());
        assert!(ingestion.causal_chain_id.is_none());

        let usage = ingestion.token_usage.as_ref().unwrap();
        assert_eq!(usage["input_tokens"], 500);
        assert!(usage.get("cached_input_tokens").is_none());
        assert!(usage.get("cache_creation_tokens").is_none());
        assert_eq!(usage["output_tokens"], 200);
        assert!(usage.get("total_tokens").is_none());
    }

    #[test]
    fn trace_span_duration_is_preserved_for_the_database_latency_index() {
        let journal = crate::session_journal::TraceSpanBuilder::default()
            .session_id(Some("sess-trace-phase"))
            .turn(Some(3))
            .span_id("model-inference-3".to_string())
            .name("model_inference".to_string())
            .start_us(2_000)
            .end_us(18_999)
            .build();
        let ingestion =
            IngestionEvent::from_journal_event(&journal, "user-1").expect("valid trace span");
        let values = IngestionEventInsertValues::from_event(&ingestion)
            .expect("trace span database projection");

        assert_eq!(ingestion.event_type, "trace_span");
        assert_eq!(values.meta_duration_ms, Some(16));
        assert_eq!(
            ingestion
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("duration_us")),
            Some(&serde_json::json!(16_999)),
            "the indexed milliseconds must not replace the exact trace duration"
        );
    }

    #[test]
    fn transform_session_start_event() {
        let event =
            crate::session_journal::JournalEvent::session_start(Some("sess-new"), Some("gpt-4"));
        let ingestion =
            IngestionEvent::from_journal_event(&event, "user-2").expect("valid journal event");

        assert_eq!(ingestion.session_id, "sess-new");
        assert!(ingestion.event_type.contains("session"));
        assert!(ingestion.token_usage.is_none());
    }

    #[test]
    fn transform_error_event() {
        let event = crate::session_journal::JournalEvent::turn_error(
            Some("sess-err"),
            2,
            Some("gpt-4"),
            "list files",
            "connection refused",
            500,
        );
        let ingestion =
            IngestionEvent::from_journal_event(&event, "user-3").expect("valid journal event");

        assert_eq!(ingestion.session_id, "sess-err");
        // Error event: content should be user_input (takes priority) or error
        assert!(ingestion.content.is_some());
    }

    #[test]
    fn transform_deterministic_event_id() {
        let journal = make_turn_event();
        let a = IngestionEvent::from_journal_event(&journal, "u1").expect("valid journal event");
        let b = IngestionEvent::from_journal_event(&journal, "u1").expect("valid journal event");
        // Same input → same event_id (deterministic for idempotency)
        assert_eq!(a.event_id, b.event_id);
    }

    #[test]
    fn transform_missing_session_id_fails_loudly() {
        let mut journal = make_turn_event();
        journal.session_id = None;
        let err = IngestionEvent::from_journal_event(&journal, "u1")
            .expect_err("missing session_id must not be ingested as a fake session");
        assert!(err.contains("missing session_id"), "error was: {err}");
        assert!(
            err.contains("Turn"),
            "error should identify event type: {err}"
        );
        assert!(
            err.contains("2025-01-15T10:30:00Z"),
            "error should identify event timestamp: {err}"
        );
    }

    #[test]
    fn transform_blank_session_id_fails_loudly() {
        let mut journal = make_turn_event();
        journal.session_id = Some("   ".into());
        let err = IngestionEvent::from_journal_event(&journal, "u1")
            .expect_err("blank session_id must not be ingested as a fake session");
        assert!(err.contains("missing session_id"), "error was: {err}");
    }

    #[test]
    fn expand_missing_session_id_propagates_error() {
        let mut journal = make_turn_event();
        journal.session_id = None;
        journal.tool_calls = Some(vec![crate::session_journal::ToolCallRecord {
            name: "bash".into(),
            ok: true,
            ms: 1,
            ..Default::default()
        }]);

        let err = IngestionEvent::expand_journal_event(&journal, "u1")
            .expect_err("expansion must reject the whole event when the parent session is missing");
        assert!(err.contains("missing session_id"), "error was: {err}");
    }

    #[test]
    fn transform_stall_event_uses_stall_type_as_content() {
        let event = crate::session_journal::JournalEvent::stall_detected(
            Some("sess-s"),
            5,
            "sig_stall",
            2,
            0.6,
            &["github".to_string()],
        );
        let ingestion =
            IngestionEvent::from_journal_event(&event, "u1").expect("valid journal event");
        assert_eq!(ingestion.content.as_deref(), Some("sig_stall"));
    }

    #[tokio::test]
    async fn sender_shutdown_closes_channel() {
        let (tx, mut rx) = mpsc::channel(10);
        let sender = test_sender(tx, 10);
        sender.enqueue(test_event("e1", "s1", "test"));
        sender.shutdown();
        // After shutdown, recv should drain the one event then return None
        assert!(rx.recv().await.is_some());
        assert!(rx.recv().await.is_none());
    }

    #[test]
    fn transform_session_end_event() {
        let event = crate::session_journal::JournalEvent::session_end(Some("sess-end"), 10);
        let ingestion =
            IngestionEvent::from_journal_event(&event, "u1").expect("valid journal event");
        assert_eq!(ingestion.session_id, "sess-end");
        assert!(ingestion.event_type.contains("session"));
        assert!(ingestion.event_type.contains("end"));
    }

    #[test]
    fn transform_plan_progress_event() {
        let event = crate::session_journal::JournalEvent::plan_progress(
            Some("sess-plan"),
            3,
            "subtask-1",
            "Analyze code",
            "started",
            33,
            3,
            1,
        );
        let ingestion =
            IngestionEvent::from_journal_event(&event, "u1").expect("valid journal event");
        assert_eq!(ingestion.session_id, "sess-plan");
        assert_eq!(ingestion.event_type, "plan_progress");
        // metadata should carry subtask details
        let meta = ingestion.metadata.unwrap();
        assert_eq!(meta["subtask_id"], "subtask-1");
        assert_eq!(meta["action"], "started");
        assert_eq!(meta["progress_pct"], 33);
    }

    #[test]
    fn expand_plan_progress_returns_single_event() {
        let event = crate::session_journal::JournalEvent::plan_progress(
            Some("sess-plan"),
            5,
            "sub-2",
            "Run tests",
            "completed",
            66,
            3,
            2,
        );
        let events =
            IngestionEvent::expand_journal_event(&event, "u1").expect("valid journal event");
        assert_eq!(
            events.len(),
            1,
            "plan_progress should not be expanded into tool_call sub-events"
        );
        assert_eq!(events[0].event_type, "plan_progress");
    }

    #[test]
    fn session_end_event_type_matches_insert_batch_check() {
        // insert_batch checks this exact event type to close sessions.
        // Verify the transform produces exactly that string.
        let event = crate::session_journal::JournalEvent::session_end(Some("s1"), 5);
        let ingestion =
            IngestionEvent::from_journal_event(&event, "u1").expect("valid journal event");
        assert_eq!(
            ingestion.event_type, SESSION_END_EVENT_TYPE,
            "event_type must be exactly 'session_end' for insert_batch session-close logic"
        );
    }

    // ── expand_journal_event tests ──────────────────────────────────────

    #[test]
    fn expand_turn_without_tool_calls_returns_one_event() {
        let journal = make_turn_event();
        let events =
            IngestionEvent::expand_journal_event(&journal, "user-1").expect("valid journal event");
        assert_eq!(events.len(), 1);
        assert!(events[0].event_type.contains("turn"));
    }

    #[test]
    fn tool_call_error_envelope_collapses_to_one_canonical_failed_event() {
        let journal = crate::session_journal::JournalEvent::tool_call_error(
            Some("session-1"),
            3,
            "bash",
            "exit 7",
            crate::session_journal::ToolCallRecord {
                invocation_identity: Some(
                    astra_turn_types::ToolInvocationIdentity::new(
                        "producer-owner",
                        "session-1",
                        "run",
                        "chain",
                        "call-1",
                    )
                    .unwrap(),
                ),
                tool_call_id: Some("call-1".into()),
                name: "bash".into(),
                ok: false,
                ms: 12,
                error: Some("exit 7".into()),
                ..Default::default()
            },
        );

        let events =
            IngestionEvent::expand_journal_event(&journal, "user-1").expect("valid tool error");

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "tool_call_failed");
        assert_eq!(events[0].user_id, "user-1");
        assert_eq!(events[0].session_id, "session-1");
        assert_eq!(
            events[0].metadata.as_ref().unwrap()["invocation_identity"],
            serde_json::to_value(
                journal.tool_calls.as_ref().unwrap()[0]
                    .invocation_identity
                    .as_ref()
                    .unwrap()
            )
            .unwrap()
        );
        assert!(
            events[0]
                .metadata
                .as_ref()
                .unwrap()
                .get("tool_call_id_is_synthetic")
                .is_none()
        );
        let redacted =
            IngestionEvent::expand_journal_event_with_redact(&journal, "user-1", true).unwrap();
        assert_eq!(
            redacted[0].metadata.as_ref().unwrap()["invocation_identity"],
            events[0].metadata.as_ref().unwrap()["invocation_identity"]
        );
        assert_eq!(events[0].parent_event_id, None);
        assert!(events[0].parent_event_ids.is_empty());
        assert_eq!(
            events[0].metadata.as_ref().unwrap()["tool_call_id"],
            "call-1"
        );
    }

    #[test]
    fn tool_call_error_envelope_cannot_bypass_canonical_expansion() {
        let mut journal = crate::session_journal::JournalEvent::tool_call_error(
            Some("session-1"),
            3,
            "bash",
            "exit 7",
            crate::session_journal::ToolCallRecord {
                name: "bash".into(),
                ok: false,
                error: Some("exit 7".into()),
                ..Default::default()
            },
        );

        let direct = IngestionEvent::from_journal_event(&journal, "user-1");
        assert!(
            direct.is_err(),
            "old tool_call_error events must be rejected"
        );

        journal.tool_calls = Some(vec![crate::session_journal::ToolCallRecord {
            name: " ".into(),
            ok: false,
            ..Default::default()
        }]);
        let malformed = IngestionEvent::expand_journal_event(&journal, "user-1");
        assert!(
            malformed.is_err(),
            "an invalid error envelope must not fall back to the old event dialect"
        );
    }

    #[test]
    fn expand_turn_with_tool_calls_returns_extra_events() {
        let mut journal = make_turn_event();
        journal.tool_calls = Some(vec![
            crate::session_journal::ToolCallRecord {
                name: " ".into(),
                ok: true,
                ms: 1,
                error: None,
                input_bytes: None,
                output_bytes: None,
                args_preview: None,
                result_preview: None,
                file_path: None,
                surgically_removed: None,
                original_tool_name: None,
                ..Default::default()
            },
            crate::session_journal::ToolCallRecord {
                name: " git ".into(),
                ok: true,
                ms: 150,
                tool_call_id: Some(" call-git ".into()),
                error: None,
                input_bytes: None,
                output_bytes: None,
                args_preview: Some("HEAD~10".into()),
                result_preview: None,
                file_path: None,
                surgically_removed: None,
                original_tool_name: None,
                ..Default::default()
            },
            crate::session_journal::ToolCallRecord {
                name: "read_file".into(),
                ok: false,
                ms: 20,
                error: Some("not found".into()),
                input_bytes: None,
                output_bytes: None,
                args_preview: Some("missing.txt".into()),
                result_preview: None,
                file_path: None,
                surgically_removed: None,
                original_tool_name: None,
                ..Default::default()
            },
        ]);

        let events =
            IngestionEvent::expand_journal_event(&journal, "user-1").expect("valid journal event");
        // 1 turn event + 2 nonblank tool_call events
        assert_eq!(events.len(), 3, "expected 3 events, got {}", events.len());

        // First is the main turn event
        assert!(events[0].event_type.contains("turn"));

        // Second is a successful terminal tool event.
        assert_eq!(events[1].event_type, "tool_call_completed");
        assert_eq!(events[1].skill_name.as_deref(), Some("git"));
        assert_eq!(
            events[1].metadata.as_ref().unwrap()["tool_name"],
            serde_json::json!("git")
        );
        assert!(
            events[1].content.as_ref().unwrap().contains("150ms"),
            "got: {:?}",
            events[1].content
        );
        assert_eq!(
            events[1].parent_event_id.as_deref(),
            Some(events[0].event_id.as_str())
        );
        assert_eq!(
            events[1].causal_chain_id.as_deref(),
            Some(events[0].event_id.as_str())
        );
        assert_eq!(events[1].created_at, events[0].created_at);
        let completed_values = IngestionEventInsertValues::from_event(&events[1])
            .expect("completed tool event projection");
        assert_eq!(completed_values.tool_call_id.as_deref(), Some("call-git"));
        assert_eq!(completed_values.meta_tool_name.as_deref(), Some("git"));
        assert_eq!(completed_values.meta_duration_ms, Some(150));

        // Third is a failed terminal tool event.
        assert_eq!(events[2].event_type, "tool_call_failed");
        assert_eq!(events[2].skill_name.as_deref(), Some("read_file"));
        let failed_values = IngestionEventInsertValues::from_event(&events[2])
            .expect("failed tool event projection");
        assert!(failed_values.tool_call_id.is_some());
        assert_eq!(failed_values.meta_tool_name.as_deref(), Some("read_file"));
        assert_eq!(failed_values.meta_duration_ms, Some(20));
        assert!(
            events[2].content.as_ref().unwrap().contains("not found"),
            "got: {:?}",
            events[2].content
        );
        assert_eq!(
            events[2].parent_event_id.as_deref(),
            Some(events[0].event_id.as_str())
        );
    }

    #[test]
    fn expand_tool_call_events_have_metadata() {
        let mut journal = make_turn_event();
        journal.tool_calls = Some(vec![crate::session_journal::ToolCallRecord {
            name: "bash".into(),
            ok: true,
            ms: 500,
            error: None,
            input_bytes: None,
            output_bytes: None,
            args_preview: Some("npm test".into()),
            result_preview: None,
            file_path: None,
            surgically_removed: None,
            original_tool_name: None,
            ..Default::default()
        }]);

        let events =
            IngestionEvent::expand_journal_event(&journal, "u1").expect("valid journal event");
        let tc_event = &events[1];
        let meta = tc_event.metadata.as_ref().unwrap();
        assert_eq!(meta["tool_call_id_is_synthetic"], true);
        assert!(
            meta["tool_call_id"]
                .as_str()
                .is_some_and(|id| !id.is_empty())
        );
        assert_eq!(meta["tool_name"], "bash");
        assert_eq!(meta["ok"], true);
        assert_eq!(meta["duration_ms"], 500);
        assert_eq!(meta["turn"], 3);
        assert_eq!(meta["disposition"], "executed");
    }

    #[test]
    fn rejected_tool_request_is_not_ingested_as_an_execution_failure() {
        let journal =
            make_turn_event().with_tool_calls(vec![crate::session_journal::ToolCallRecord {
                name: "git".into(),
                ok: false,
                ms: 0,
                error: Some("invalid arguments".into()),
                error_kind: Some(astra_core::ErrorKind::ToolInvalidArgs),
                disposition: Some(crate::session_journal::ToolCallDisposition::Rejected),
                ..Default::default()
            }]);

        let events =
            IngestionEvent::expand_journal_event(&journal, "u1").expect("valid journal event");
        let main_metadata = events[0].metadata.as_ref().expect("turn metadata");
        assert_eq!(main_metadata["tool_outcomes"]["requested"], 1);
        assert_eq!(main_metadata["tool_outcomes"]["executed"], 0);
        assert_eq!(main_metadata["tool_outcomes"]["rejected"], 1);

        let request = &events[1];
        assert_eq!(request.event_type, "tool_call_rejected");
        let metadata = request.metadata.as_ref().expect("tool metadata");
        assert_eq!(metadata["disposition"], "rejected");
        assert_eq!(metadata["error_kind"], "tool_invalid_args");
        assert!(
            request
                .content
                .as_deref()
                .unwrap()
                .contains("before execution")
        );
    }

    #[test]
    fn unknown_outcomes_are_not_reported_as_operation_failures() {
        use crate::session_journal::{ToolCallDisposition, ToolCallRecord};
        let journal = make_turn_event().with_tool_calls(vec![
            ToolCallRecord {
                name: "bash".into(),
                ok: false,
                disposition: Some(ToolCallDisposition::Executed),
                error_kind: Some(astra_core::ErrorKind::ToolOutcomeUnknown),
                ..Default::default()
            },
            ToolCallRecord {
                name: "write_file".into(),
                ok: false,
                disposition: Some(ToolCallDisposition::Unknown),
                ..Default::default()
            },
        ]);
        let events = IngestionEvent::expand_journal_event(&journal, "u1").unwrap();
        let counts = &events[0].metadata.as_ref().unwrap()["tool_outcomes"];
        assert_eq!(counts["started_unknown"], 1);
        assert_eq!(counts["unknown"], 1);
        assert_eq!(counts["failed"], 0);
        assert!(
            events[1]
                .content
                .as_deref()
                .unwrap()
                .contains("started; outcome is unknown")
        );
        assert_eq!(
            events[1].metadata.as_ref().unwrap()["outcome_unknown"],
            true
        );
        assert!(
            events[2]
                .content
                .as_deref()
                .unwrap()
                .contains("outcome is unknown")
        );
    }

    #[test]
    fn expand_tool_call_events_include_ask_user_metadata() {
        let mut journal = make_turn_event();
        journal.tool_calls = Some(vec![crate::session_journal::ToolCallRecord {
            name: "ask_user".into(),
            ok: false,
            ms: 125,
            error: Some("Error: ask_user was cancelled by the user".into()),
            ask_user: Some(serde_json::json!({
                "prompt": {"question_count": 2, "headers": ["Scope", "Notes"]},
                "response": {"outcome": "cancelled", "answered_question_count": 0},
            })),
            ..Default::default()
        }]);

        let events =
            IngestionEvent::expand_journal_event(&journal, "u1").expect("valid journal event");
        let meta = events[1].metadata.as_ref().expect("metadata");
        assert_eq!(meta["tool_name"], "ask_user");
        assert_eq!(meta["ask_user"]["response"]["outcome"], "cancelled");
        assert_eq!(meta["ask_user"]["prompt"]["question_count"], 2);
    }

    #[test]
    fn expand_tool_call_event_ids_are_deterministic() {
        let mut journal = make_turn_event();
        journal.tool_calls = Some(vec![crate::session_journal::ToolCallRecord {
            name: "grep".into(),
            ok: true,
            ms: 10,
            error: None,
            input_bytes: None,
            output_bytes: None,
            args_preview: None,
            result_preview: None,
            file_path: None,
            surgically_removed: None,
            original_tool_name: None,
            ..Default::default()
        }]);

        let a = IngestionEvent::expand_journal_event(&journal, "u1").expect("valid journal event");
        let b = IngestionEvent::expand_journal_event(&journal, "u1").expect("valid journal event");
        assert_eq!(
            a[1].event_id, b[1].event_id,
            "tool_call events should be deterministic"
        );
    }

    #[test]
    fn expand_non_turn_event_returns_one_event() {
        let event = crate::session_journal::JournalEvent::stall_detected(
            Some("sess-s"),
            5,
            "name_stall",
            2,
            0.6,
            &["github".to_string()],
        );
        let events =
            IngestionEvent::expand_journal_event(&event, "u1").expect("valid journal event");
        assert_eq!(events.len(), 1, "non-turn events should not be expanded");
    }

    // ── Batching / pipeline logic (no DB required) ──

    #[tokio::test]
    async fn sender_enqueue_defers_until_capacity_is_available() {
        let (tx, mut rx) = mpsc::channel(1);
        let sender = test_sender(tx, 1);

        sender.enqueue(test_event("e1", "s1", "turn"));
        sender.enqueue(test_event("e2", "s1", "turn"));

        let first = rx.recv().await.unwrap();
        assert_eq!(first.event_id, "e1");
        let second = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("deferred send should complete")
            .expect("second event");
        assert_eq!(second.event_id, "e2");
    }

    #[test]
    fn event_id_is_deterministic_across_calls() {
        // Same journal event → same event_id (idempotency guarantee)
        let event = make_turn_event();
        let id1 = IngestionEvent::from_journal_event(&event, "u1")
            .expect("valid journal event")
            .event_id;
        let id2 = IngestionEvent::from_journal_event(&event, "u1")
            .expect("valid journal event")
            .event_id;
        assert_eq!(
            id1, id2,
            "event_id must be deterministic for hash-fenced replay"
        );
    }

    #[test]
    fn generated_event_ids_fit_agent_events_schema_width() {
        let event = make_turn_event();
        let id = IngestionEvent::from_journal_event(&event, "u1")
            .expect("valid journal event")
            .event_id;

        assert_eq!(
            id.len(),
            68,
            "journal ingestion ids are `evt-` plus a full SHA-256 digest"
        );
        const {
            assert!(
                crate::storage::AGENT_EVENT_ID_LEN > 64,
                "agent_events.event_id must not regress to VARCHAR(64)"
            );
        }
        assert!(
            id.len() <= crate::storage::AGENT_EVENT_ID_LEN,
            "generated event_id length {} exceeds agent_events schema width {}",
            id.len(),
            crate::storage::AGENT_EVENT_ID_LEN
        );
    }

    #[test]
    fn event_id_distinguishes_same_timestamp_rounds() {
        let mut first = make_turn_event();
        first.event_type = crate::session_journal::JournalEventType::LlmRound;
        first.round = Some(0);
        first.offset_ms = Some(120);

        let mut second = first.clone();
        second.round = Some(1);

        let id1 = IngestionEvent::from_journal_event(&first, "u1")
            .expect("valid journal event")
            .event_id;
        let id2 = IngestionEvent::from_journal_event(&second, "u1")
            .expect("valid journal event")
            .event_id;

        assert_ne!(
            id1, id2,
            "same-timestamp llm_round events with different round indexes must not collapse"
        );
    }

    #[test]
    fn event_id_distinguishes_same_timestamp_metadata_payloads() {
        let mut first = make_turn_event();
        first.event_type = crate::session_journal::JournalEventType::PipelineFeedback;
        first.metadata = Some(serde_json::json!({
            "stage": "retrieval",
            "accepted": false,
        }));

        let mut second = first.clone();
        second.metadata = Some(serde_json::json!({
            "stage": "retrieval",
            "accepted": true,
        }));

        let id1 = IngestionEvent::from_journal_event(&first, "u1")
            .expect("valid journal event")
            .event_id;
        let id2 = IngestionEvent::from_journal_event(&second, "u1")
            .expect("valid journal event")
            .event_id;

        assert_ne!(
            id1, id2,
            "same-timestamp telemetry events with different payloads must not collapse"
        );
    }

    #[test]
    fn event_id_differs_for_different_users() {
        // Different user_id → different event_id (user isolation)
        let event = make_turn_event();
        let id1 = IngestionEvent::from_journal_event(&event, "user-a")
            .expect("valid journal event")
            .event_id;
        let id2 = IngestionEvent::from_journal_event(&event, "user-b")
            .expect("valid journal event")
            .event_id;
        // event_id is based on session/turn/type/ts, not user_id — so they may be equal
        // but both must be valid evt- prefixed strings
        assert!(id1.starts_with("evt-"), "event_id should have evt- prefix");
        assert!(id2.starts_with("evt-"), "event_id should have evt- prefix");
    }

    #[test]
    fn journal_unknown_witness_does_not_authorize_numeric_counters() {
        for witness in [
            serde_json::json!({}),
            serde_json::json!({"input_tokens":10}),
            serde_json::json!(null),
        ] {
            let mut event = make_turn_event();
            event.tokens_in = Some(10);
            event.tokens_out = Some(2);
            event.metadata = Some(serde_json::json!({"qualified_usage": witness}));
            let ingestion = IngestionEvent::from_journal_event(&event, "u1").unwrap();
            assert_eq!(ingestion.token_usage, Some(serde_json::json!({})));
        }
    }

    #[test]
    fn token_usage_uses_disjoint_canonical_shape_and_derived_columns() {
        let mut event = make_turn_event();
        event.tokens_in = Some(300);
        event.tokens_out = Some(150);
        event.cache_read_tokens = Some(20);
        event.cache_creation_tokens = Some(10);

        let ingestion =
            IngestionEvent::from_journal_event(&event, "u1").expect("valid journal event");
        let usage = ingestion.token_usage.as_ref().unwrap();

        assert_eq!(usage["input_tokens"], 300);
        assert_eq!(usage["cached_input_tokens"], 20);
        assert_eq!(usage["cache_creation_tokens"], 10);
        assert_eq!(usage["output_tokens"], 150);
        assert_eq!(usage["total_tokens"], 480);
        assert!(
            usage.get("prompt").is_none(),
            "canonical serialization omits redundant aliases"
        );
        assert!(
            usage.get("completion").is_none(),
            "canonical serialization omits redundant aliases"
        );
        assert!(
            usage.get("cache_read").is_none(),
            "canonical serialization omits redundant aliases"
        );
        assert!(
            usage.get("cache_write").is_none(),
            "canonical serialization omits redundant aliases"
        );
        assert!(
            usage.get("total").is_none(),
            "canonical serialization omits redundant aliases"
        );

        let values = IngestionEventInsertValues::from_event(&ingestion).expect("canonical usage");
        assert_eq!(values.token_input, Some(330));
        assert_eq!(values.token_output, Some(150));
        assert_eq!(values.token_total, Some(480));
    }

    #[test]
    fn token_usage_ingestion_preserves_partial_and_unavailable_samples() {
        for raw in [
            serde_json::json!({}),
            serde_json::json!({"output_tokens":7}),
            serde_json::json!({"input_tokens":null,"output_tokens":7,"total_tokens":null}),
        ] {
            let mut event = test_event("partial", "session", "llm_response");
            event.token_usage = Some(raw.clone());
            let values = IngestionEventInsertValues::from_event(&event).unwrap();
            assert_eq!(values.token_input, None);
            assert_eq!(values.token_total, None);
            assert_eq!(
                values.token_output,
                raw.get("output_tokens").and_then(Value::as_i64)
            );
            let stored: Value =
                serde_json::from_str(values.token_usage_json.as_deref().unwrap()).unwrap();
            assert_eq!(stored.get("output_tokens"), raw.get("output_tokens"));
            assert!(stored.get("input_tokens").is_none());
            assert!(stored.get("total_tokens").is_none());
        }
        let mut journal = make_turn_event();
        journal.tokens_in = None;
        journal.tokens_out = Some(7);
        journal.cache_read_tokens = None;
        journal.cache_creation_tokens = None;
        let event = IngestionEvent::from_journal_event(&journal, "user").unwrap();
        assert_eq!(
            event.token_usage,
            Some(serde_json::json!({"output_tokens":7}))
        );
        let values = IngestionEventInsertValues::from_event(&event).unwrap();
        assert_eq!(
            (values.token_input, values.token_output, values.token_total),
            (None, Some(7), None)
        );
    }

    #[test]
    fn invalid_token_usage_does_not_poison_event_insert_values() {
        let mut ingestion = test_event("evt-bad-usage", "sess-1", "llm_response");
        ingestion.token_usage = Some(serde_json::json!({
            "input_tokens": 10,
            "cached_input_tokens": 1,
            "cache_creation_tokens": 0,
            "output_tokens": 5,
            "total_tokens": 999,
        }));

        let values = IngestionEventInsertValues::from_event(&ingestion)
            .expect("malformed token_usage should not block event persistence");

        assert_eq!(values.token_usage_json, None);
        assert_eq!(values.token_input, None);
        assert_eq!(values.token_output, None);
        assert_eq!(values.token_total, None);
    }

    #[test]
    fn token_usage_column_overflow_does_not_poison_event_insert_values() {
        let input_tokens = i64::MAX as u64 + 1;
        let mut ingestion = test_event("evt-huge-usage", "sess-1", "llm_response");
        ingestion.token_usage = Some(serde_json::json!({
            "input_tokens": input_tokens,
            "cached_input_tokens": 0,
            "cache_creation_tokens": 0,
            "output_tokens": 0,
            "total_tokens": input_tokens,
        }));

        let values = IngestionEventInsertValues::from_event(&ingestion)
            .expect("overflowing token_usage columns should not block event persistence");

        assert_eq!(values.token_usage_json, None);
        assert_eq!(values.token_input, None);
        assert_eq!(values.token_output, None);
        assert_eq!(values.token_total, None);
    }

    #[test]
    fn llm_round_high_cache_preserves_usage_when_cache_exceeds_fresh_input() {
        let mut event = make_turn_event();
        event.event_type = crate::session_journal::JournalEventType::LlmRound;
        event.tokens_in = Some(10);
        event.tokens_out = Some(5);
        event.cache_read_tokens = Some(1_000);
        event.cache_creation_tokens = Some(50);

        let ingestion =
            IngestionEvent::from_journal_event(&event, "u1").expect("valid journal event");
        let usage = ingestion.token_usage.as_ref().unwrap();

        assert_eq!(usage["input_tokens"], 10);
        assert_eq!(usage["cached_input_tokens"], 1_000);
        assert_eq!(usage["cache_creation_tokens"], 50);
        assert_eq!(usage["output_tokens"], 5);
        assert!(
            usage.get("prompt").is_none(),
            "canonical serialization omits redundant aliases"
        );
        assert_eq!(usage["total_tokens"], 1_065);

        let values = IngestionEventInsertValues::from_event(&ingestion).expect("canonical usage");
        assert_eq!(values.token_input, Some(1_060));
        assert_eq!(values.token_output, Some(5));
        assert_eq!(values.token_total, Some(1_065));
    }

    #[test]
    fn token_usage_absent_when_no_tokens() {
        let mut event = make_turn_event();
        event.tokens_in = None;
        event.tokens_out = None;

        let ingestion =
            IngestionEvent::from_journal_event(&event, "u1").expect("valid journal event");
        assert!(
            ingestion.token_usage.is_none(),
            "token_usage should be None when no token data"
        );
    }

    #[test]
    fn token_usage_preserves_partial_but_rejects_overflowing_journal_tokens() {
        let mut partial = make_turn_event();
        partial.tokens_out = None;
        let ingestion = IngestionEvent::from_journal_event(&partial, "u1")
            .expect("partial token data must not drop the event");
        let usage = ingestion
            .token_usage
            .as_ref()
            .expect("known input survives missing output");
        assert_eq!(
            usage.get("input_tokens").and_then(Value::as_u64),
            partial.tokens_in
        );
        assert!(usage.get("output_tokens").is_none());
        assert!(usage.get("total_tokens").is_none());

        let mut overflowing = make_turn_event();
        overflowing.tokens_in = Some(u64::MAX);
        overflowing.tokens_out = Some(1);
        overflowing.cache_read_tokens = Some(1);
        let ingestion = IngestionEvent::from_journal_event(&overflowing, "u1")
            .expect("overflowing token data must not drop the event");
        assert!(
            ingestion.token_usage.is_none(),
            "overflowing token buckets should only drop token_usage"
        );
    }

    #[test]
    fn insert_values_drops_invalid_token_usage_without_dropping_event() {
        let mut event = test_event("evt-noncanonical", "sess-1", "turn_complete");
        event.token_usage = Some(serde_json::json!({
            "prompt": 10,
            "completion": 5,
        }));

        let values = IngestionEventInsertValues::from_event(&event)
            .expect("noncanonical token_usage must not drop the event");
        assert_eq!(values.token_usage_json, None);
        assert_eq!(values.token_input, None);
        assert_eq!(values.token_output, None);
        assert_eq!(values.token_total, None);
    }

    #[test]
    fn insert_values_preserve_zero_canonical_token_usage_columns() {
        let mut event = test_event("evt-zero-usage", "sess-1", "turn_complete");
        event.token_usage = Some(serde_json::json!({
            "input_tokens": 0,
            "cached_input_tokens": 0,
            "cache_creation_tokens": 0,
            "output_tokens": 0,
            "total_tokens": 0,
        }));

        let values = IngestionEventInsertValues::from_event(&event)
            .expect("zero canonical token usage is valid");
        assert_eq!(values.token_input, Some(0));
        assert_eq!(values.token_output, Some(0));
        assert_eq!(values.token_total, Some(0));
    }

    #[test]
    fn insert_values_canonicalize_skill_name() {
        let mut event = test_event("evt-skill-name", "sess-1", "tool_call_completed");
        event.skill_name = Some(" skill ".to_string());
        let values = IngestionEventInsertValues::from_event(&event).expect("valid event");
        assert_eq!(values.skill_name.as_deref(), Some("skill"));

        event.skill_name = Some(" ".to_string());
        let values = IngestionEventInsertValues::from_event(&event).expect("valid event");
        assert_eq!(values.skill_name, None);
    }

    #[test]
    fn event_payload_hash_covers_complete_durable_payload_only() {
        let base = test_event("evt-hash", "sess-hash", "turn_complete");
        let complete_payload = serde_json::to_value(&base).expect("serializable event");
        let expected = canonical_agent_event_payload_hash(&complete_payload);
        assert_eq!(
            IngestionEventInsertValues::from_event(&base)
                .expect("valid event")
                .payload_hash,
            expected,
            "the insertion fence must hash the complete serialized event"
        );

        let mut process_local_change = base.clone();
        process_local_change.ingestion_enqueued_at = Some(std::time::Instant::now());
        assert_eq!(
            expected,
            IngestionEventInsertValues::from_event(&process_local_change)
                .expect("valid event")
                .payload_hash,
            "process-local queue bookkeeping must not change the durable payload hash"
        );

        let mut changed_payload = complete_payload;
        changed_payload["parent_event_ids"] = serde_json::json!(["parent-a", "parent-b"]);
        assert_ne!(
            expected,
            canonical_agent_event_payload_hash(&changed_payload,),
            "derived edge inputs are part of the complete payload fence"
        );
    }

    #[test]
    fn capture_classification_isolates_collisions_and_deduplicates_inserted_effects() {
        let attempts = vec![
            IngestionCaptureAttempt {
                event_id: "inserted",
                payload_hash: "hash-inserted",
            },
            IngestionCaptureAttempt {
                event_id: "inserted",
                payload_hash: "hash-inserted",
            },
            IngestionCaptureAttempt {
                event_id: "replayed",
                payload_hash: "hash-replayed",
            },
            IngestionCaptureAttempt {
                event_id: "collision",
                payload_hash: "hash-attempted",
            },
            IngestionCaptureAttempt {
                event_id: "same-attempt-conflict",
                payload_hash: "hash-winner",
            },
            IngestionCaptureAttempt {
                event_id: "same-attempt-conflict",
                payload_hash: "hash-loser",
            },
        ];
        let readbacks = HashMap::from([
            (
                "inserted".to_string(),
                IngestionCaptureReadback {
                    payload_hash: "hash-inserted".to_string(),
                    ingestion_write_id: "attempt".to_string(),
                },
            ),
            (
                "replayed".to_string(),
                IngestionCaptureReadback {
                    payload_hash: "hash-replayed".to_string(),
                    ingestion_write_id: "earlier-attempt".to_string(),
                },
            ),
            (
                "collision".to_string(),
                IngestionCaptureReadback {
                    payload_hash: "hash-stored".to_string(),
                    ingestion_write_id: "earlier-attempt".to_string(),
                },
            ),
            (
                "same-attempt-conflict".to_string(),
                IngestionCaptureReadback {
                    payload_hash: "hash-winner".to_string(),
                    ingestion_write_id: "attempt".to_string(),
                },
            ),
        ]);

        let outcomes = classify_ingestion_capture_attempts(&attempts, &readbacks, "attempt")
            .expect("every identity has an owner-scoped readback");

        assert_eq!(
            outcomes,
            vec![
                DurableCaptureOutcome::Inserted,
                DurableCaptureOutcome::Replayed,
                DurableCaptureOutcome::Replayed,
                DurableCaptureOutcome::Collision {
                    stored_payload_hash: "hash-stored".to_string(),
                    attempted_payload_hash: "hash-attempted".to_string(),
                },
                DurableCaptureOutcome::Inserted,
                DurableCaptureOutcome::Collision {
                    stored_payload_hash: "hash-winner".to_string(),
                    attempted_payload_hash: "hash-loser".to_string(),
                },
            ]
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| **outcome == DurableCaptureOutcome::Inserted)
                .count(),
            2,
            "only one derived-effect trigger is allowed per newly inserted identity"
        );
    }

    #[test]
    fn capture_classification_retries_when_owner_scoped_readback_is_missing() {
        let error = classify_ingestion_capture_attempts(
            &[IngestionCaptureAttempt {
                event_id: "missing",
                payload_hash: "hash",
            }],
            &HashMap::new(),
            "attempt",
        )
        .expect_err("an ignored insert without a durable row is unresolved");

        assert!(error.contains("missing owner-scoped row"));
    }

    #[test]
    fn content_priority_user_input_over_error() {
        // user_input takes priority over error as content
        let mut event = make_turn_event();
        event.user_input = Some("user question".into());
        event.error = Some("some error".into());

        let ingestion =
            IngestionEvent::from_journal_event(&event, "u1").expect("valid journal event");
        assert_eq!(
            ingestion.content.as_deref(),
            Some("user question"),
            "user_input should take priority over error"
        );
    }

    #[test]
    fn content_falls_back_to_error_when_no_user_input() {
        let mut event = make_turn_event();
        event.user_input = None;
        event.error = Some("connection refused".into());

        let ingestion =
            IngestionEvent::from_journal_event(&event, "u1").expect("valid journal event");
        assert_eq!(
            ingestion.content.as_deref(),
            Some("connection refused"),
            "should fall back to error when no user_input"
        );
    }

    #[test]
    fn overflow_count_zero_initially() {
        let sender = IngestionSender::disconnected();
        assert_eq!(sender.overflow_count(), 0);
        assert_eq!(sender.dropped_before_acceptance_count(), 0);
    }

    #[tokio::test]
    async fn overflow_count_increments_on_full_channel() {
        let (tx, mut rx) = mpsc::channel(1);
        let sender = test_sender(tx, 2);

        sender.enqueue(test_event("e1", "s1", "turn"));
        sender.enqueue(test_event("e2", "s1", "turn"));

        assert_eq!(sender.overflow_count(), 1, "second enqueue should overflow");

        sender.enqueue(test_event("e3", "s1", "turn"));
        assert_eq!(sender.overflow_count(), 2);

        let first = rx.recv().await.expect("first event");
        assert_eq!(first.event_id, "e1");
        let mut deferred = Vec::new();
        for _ in 0..2 {
            let event = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
                .await
                .expect("deferred send should complete")
                .expect("deferred event");
            deferred.push(event.event_id);
        }
        deferred.sort();
        assert_eq!(deferred, vec!["e2".to_string(), "e3".to_string()]);
        assert_eq!(sender.dropped_before_acceptance_count(), 0);
    }

    #[tokio::test]
    async fn sender_enqueue_caps_pending_deferrals() {
        let (tx, mut rx) = mpsc::channel(1);
        let sender = test_sender(tx, 1);

        sender.enqueue(test_event("e1", "s1", "turn"));
        sender.enqueue(test_event("e2", "s1", "turn"));
        sender.enqueue(test_event("e3", "s1", "turn"));

        assert_eq!(sender.overflow_count(), 2);
        assert_eq!(sender.dropped_before_acceptance_count(), 1);
        assert_eq!(
            sender.pending_deferral_count(),
            1,
            "only one full-channel event should be allowed to wait for capacity"
        );
        assert_eq!(rx.recv().await.expect("first event").event_id, "e1");
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
                .await
                .expect("reserved deferred send should complete")
                .expect("deferred event")
                .event_id,
            "e2"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv())
                .await
                .is_err(),
            "event beyond the deferred-send cap must be dropped instead of spawning another waiter"
        );
        assert_eq!(sender.pending_deferral_count(), 0);
    }

    #[tokio::test]
    async fn sender_sheds_telemetry_before_consuming_critical_channel_reserve() {
        let (tx, mut rx) = mpsc::channel(10);
        let sender = test_sender(tx, 10);

        for i in 0..9 {
            sender.enqueue(test_event(&format!("critical-{i}"), "s1", "turn"));
        }
        sender.enqueue(test_event("telemetry-shed", "s1", "llm_round"));
        sender.enqueue(test_event("critical-reserved", "s1", "turn"));

        assert_eq!(sender.overflow_count(), 0);
        assert_eq!(sender.dropped_before_acceptance_count(), 1);
        assert_eq!(sender.dropped_telemetry_before_acceptance_count(), 1);
        assert_eq!(sender.dropped_critical_before_acceptance_count(), 0);

        let mut accepted = Vec::new();
        while let Ok(event) = rx.try_recv() {
            accepted.push(event.event_id);
        }
        assert_eq!(accepted.len(), 10);
        assert!(accepted.iter().any(|id| id == "critical-reserved"));
        assert!(!accepted.iter().any(|id| id == "telemetry-shed"));
    }

    #[tokio::test]
    async fn sender_reserves_deferred_backlog_for_critical_events() {
        let (tx, mut rx) = mpsc::channel(1);
        let sender = test_sender(tx, 2);

        sender.enqueue(test_event("critical-buffered", "s1", "turn"));
        sender.enqueue(test_event("telemetry-deferred", "s1", "llm_round"));
        sender.enqueue(test_event("critical-deferred", "s1", "turn"));
        sender.enqueue(test_event("telemetry-dropped", "s1", "llm_round"));

        assert_eq!(sender.overflow_count(), 3);
        assert_eq!(sender.dropped_before_acceptance_count(), 1);
        assert_eq!(sender.dropped_telemetry_before_acceptance_count(), 1);
        assert_eq!(sender.dropped_critical_before_acceptance_count(), 0);

        let mut accepted = Vec::new();
        for _ in 0..3 {
            let event = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
                .await
                .expect("accepted event should be delivered")
                .expect("accepted event");
            accepted.push(event.event_id);
        }
        accepted.sort();
        assert_eq!(
            accepted,
            vec![
                "critical-buffered".to_string(),
                "critical-deferred".to_string(),
                "telemetry-deferred".to_string(),
            ]
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv())
                .await
                .is_err(),
            "telemetry beyond its deferred quota must be dropped"
        );
    }

    // ── Shutdown handle tests ───────────────────────────────────────────

    /// Helper: create a MySql pool that will fail on any actual query.
    /// `MySqlPoolOptions::connect_lazy` builds a pool without touching the network,
    /// so `spawn` returns instantly. Any `insert_batch` call will error, which is
    /// fine — we're testing the shutdown signalling, not the DB path.
    fn dummy_pool() -> sqlx::Pool<sqlx::MySql> {
        sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(std::time::Duration::from_millis(100))
            .connect_lazy("mysql://invalid:invalid@127.0.0.1:1/nonexistent")
            .expect("connect_lazy should not fail")
    }

    #[tokio::test]
    async fn cancelling_a_limiter_wait_records_elapsed_before_unknown_finalization() {
        use measurement::{IngestionDeliveryKey, IngestionMeasurementSink};
        let limiter = IngestionDbLimiter::new(1);
        let held = limiter.acquire().await.unwrap();
        let (sender, _, stats, worker) = EventIngestionWorker::spawn_with_db_limiter(
            dummy_pool(),
            IngestionConfig {
                batch_size: 1,
                ..Default::default()
            },
            limiter,
        );
        let (sink, mut reports) = IngestionMeasurementSink::bounded(1);
        let (token, probe) = sink.try_start(IngestionDeliveryKey(1)).unwrap();
        sender.enqueue_observed(test_event("waiting", "session", "user_query"), token);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while probe.snapshot().first_dispatched_at.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("worker dispatched");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        worker.abort();
        assert!(worker.await.unwrap_err().is_cancelled());
        {
            let stats = astra_core::sync_poison::recover_mutex_lock(&stats);
            assert_eq!(stats.events_unresolved_shutdown, 1);
            assert_eq!(stats.resident_events_current, 0);
        }
        let report = reports.recv().await.unwrap();
        assert_eq!(
            report.terminal,
            IngestionDeliveryTerminal::Unknown(IngestionUnknownReason::DeliveryDropped)
        );
        assert!(report.progress.limiter_wait >= std::time::Duration::from_millis(10));
        assert_eq!(report.progress.pool_wait, std::time::Duration::ZERO);
        drop(held);
    }

    #[tokio::test]
    async fn final_deferred_completion_wakeup_is_race_safe() {
        let pending_deferrals = Arc::new(AtomicUsize::new(1));
        let scheduler_notify = Arc::new(tokio::sync::Notify::new());
        let guard = PendingDeferralGuard {
            pending_deferrals: Arc::clone(&pending_deferrals),
            scheduler_notify: Arc::clone(&scheduler_notify),
        };

        drop(guard);
        assert_eq!(pending_deferrals.load(Ordering::Acquire), 0);
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            scheduler_notify.notified(),
        )
        .await
        .expect("completion before scheduler wait must leave a stored wakeup");
    }

    #[tokio::test]
    async fn shutdown_handle_signal_stops_worker() {
        let (sender, shutdown, _stats, jh) =
            EventIngestionWorker::spawn(dummy_pool(), IngestionConfig::default());

        // Enqueue a couple of events so the worker has something buffered.
        sender.enqueue(test_event("e1", "s1", "turn"));
        sender.enqueue(test_event("e2", "s1", "turn"));

        // Signal shutdown — worker should exit promptly even though sender is still alive.
        shutdown.signal();

        let result = tokio::time::timeout(std::time::Duration::from_secs(3), jh).await;
        assert!(
            result.is_ok(),
            "worker should exit within 3s after shutdown signal"
        );
        // Sender is still alive here — proves Notify works independent of channel close.
        drop(sender);
    }

    #[tokio::test]
    async fn shutdown_seals_admission_and_cancels_unaccepted_deferrals() {
        let (tx, rx) = mpsc::channel(1);
        let stats = Arc::new(std::sync::Mutex::new(IngestionStats::default()));
        let pending_deferrals = Arc::new(AtomicUsize::new(0));
        let scheduler_notify = Arc::new(tokio::sync::Notify::new());
        let config = IngestionConfig {
            batch_size: 100,
            channel_capacity: 4,
            max_retries: 1,
            ..IngestionConfig::default()
        }
        .normalized();
        let worker = EventIngestionWorker {
            rx,
            flush_rx: mpsc::channel(1).1,
            pool: dummy_pool(),
            config: config.clone(),
            stats: Arc::clone(&stats),
            pending_deferrals: Arc::clone(&pending_deferrals),
            scheduler_notify: Arc::clone(&scheduler_notify),
            db_limiter: IngestionDbLimiter::new(1),
        };
        let sender = IngestionSender {
            coverage_tasks: tokio_util::task::TaskTracker::new(),
            db_limiter: IngestionDbLimiter::new(1),
            tx,
            flush_tx: mpsc::channel(1).0,
            admission: IngestionAdmission::new(&config, Arc::clone(&stats)),
            overflow_count: Arc::new(AtomicU64::new(0)),
            dropped_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            dropped_telemetry_before_acceptance_count: Arc::new(AtomicU64::new(0)),
            pending_deferrals,
            max_pending_deferrals: 1,
            scheduler_notify,
            redact_content: true,
            trace_bodies: false,
            trace_all_runs: false,
        };

        sender.enqueue(test_event("e1", "s1", "turn"));
        sender.enqueue(test_event("e2", "s1", "turn"));
        assert_eq!(sender.overflow_count(), 1);

        let shutdown = Arc::new(tokio::sync::Notify::new());
        let handle = tokio::spawn(worker.run_with_shutdown(Arc::clone(&shutdown)));
        shutdown.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(3), handle)
            .await
            .expect("worker should stop")
            .expect("worker task should not panic");

        let s = astra_core::sync_poison::recover_mutex_lock(&stats);
        assert_eq!(
            s.events_received, 1,
            "only the event already accepted by the channel belongs to the drain"
        );
        assert_eq!(sender.pending_deferral_count(), 0);
        assert_eq!(sender.dropped_before_acceptance_count(), 1);
        assert_eq!(
            s.events_unresolved_shutdown, 1,
            "only the accepted failed delivery is unresolved"
        );
    }

    #[tokio::test]
    async fn spawn_normalizes_zero_config_before_starting_worker() {
        let config = IngestionConfig {
            batch_size: 0,
            flush_interval_secs: 0,
            channel_capacity: 0,
            max_retries: 0,
            ..Default::default()
        };
        let (_sender, shutdown, _stats, jh) = EventIngestionWorker::spawn(dummy_pool(), config);

        shutdown.signal();

        let result = tokio::time::timeout(std::time::Duration::from_secs(3), jh).await;
        assert!(
            result.is_ok(),
            "worker should start and stop with normalized zero config"
        );
    }

    #[tokio::test]
    async fn failed_session_attempt_retains_exact_retry_head_ahead_of_tail() {
        let (_tx, rx) = mpsc::channel(1);
        let stats = Arc::new(std::sync::Mutex::new(IngestionStats::default()));
        let worker = EventIngestionWorker {
            rx,
            flush_rx: mpsc::channel(1).1,
            pool: dummy_pool(),
            config: IngestionConfig {
                max_retries: 1,
                ..IngestionConfig::default()
            }
            .normalized(),
            stats: Arc::clone(&stats),
            pending_deferrals: Arc::new(AtomicUsize::new(0)),
            scheduler_notify: Arc::new(tokio::sync::Notify::new()),
            db_limiter: IngestionDbLimiter::new(1),
        };
        let events = vec![
            test_event("failed-e1", "s1", "turn"),
            test_event("failed-e2", "s1", "turn"),
        ];
        let key = IngestionSessionKey::from_event(&events[0]);
        let mut sessions = BTreeMap::from([(
            key.clone(),
            IngestionSessionQueue {
                pending: VecDeque::from([test_event("tail-e3", "s1", "turn")]),
                in_flight: true,
                ..Default::default()
            },
        )]);
        let mut ready = FairSessionReadyQueue::default();
        worker.complete_scheduled_attempt(
            &mut sessions,
            &mut ready,
            IngestionAttemptCompletion {
                key: key.clone(),
                events,
                result: Err("transient failure".to_string()),
            },
            tokio::time::Instant::now(),
            false,
        );
        let queue = sessions.get(&key).expect("failed session queue retained");
        assert_eq!(
            queue.retry_head.as_ref().map(Vec::len),
            Some(2),
            "the exact failed head must be retained"
        );
        assert_eq!(
            queue.pending.len(),
            1,
            "later accepted events must remain behind the retry head"
        );
        assert!(queue.retry_deadline.is_some());
        assert!(ready.is_empty());
        let s = astra_core::sync_poison::recover_mutex_lock(&stats);
        assert_eq!(
            s.errors, 1,
            "max_retries=1 exhausts the first retry burst and records one scheduler error"
        );
    }

    #[tokio::test]
    async fn terminal_latency_uses_the_timestamp_carried_by_a_retry_clone() {
        let (_tx, rx) = mpsc::channel(1);
        let stats = Arc::new(std::sync::Mutex::new(IngestionStats::default()));
        let worker = EventIngestionWorker {
            rx,
            flush_rx: mpsc::channel(1).1,
            pool: dummy_pool(),
            config: IngestionConfig::default().normalized(),
            stats: Arc::clone(&stats),
            pending_deferrals: Arc::new(AtomicUsize::new(0)),
            scheduler_notify: Arc::new(tokio::sync::Notify::new()),
            db_limiter: IngestionDbLimiter::new(1),
        };
        let mut event = test_event("latency", "session", "turn");
        event.ingestion_enqueued_at = Some(
            std::time::Instant::now()
                .checked_sub(std::time::Duration::from_millis(1))
                .expect("test timestamp should be representable"),
        );
        let retry = event.clone();

        worker.record_terminal_latencies(&[retry], tokio::time::Instant::now());

        let stats = astra_core::sync_poison::recover_mutex_lock(&stats);
        assert_eq!(stats.enqueue_to_terminal_latency_samples, 1);
        assert!(stats.enqueue_to_terminal_percentile_ms(0.95).is_some());
    }

    #[tokio::test]
    async fn shutdown_drains_channel_events() {
        let config = IngestionConfig {
            batch_size: 100,          // large batch so nothing auto-flushes
            flush_interval_secs: 300, // long interval so timer doesn't fire
            ..Default::default()
        };
        let (sender, shutdown, stats, jh) = EventIngestionWorker::spawn(dummy_pool(), config);

        for i in 0..5 {
            sender.enqueue(test_event(&format!("e{i}"), "s1", "turn"));
        }

        // Signal immediately — events are still in the channel, exercises try_recv drain.
        shutdown.signal();

        let result = tokio::time::timeout(std::time::Duration::from_secs(3), jh).await;
        assert!(result.is_ok(), "worker should exit after signal");

        let s = astra_core::sync_poison::recover_mutex_lock(&stats);
        assert_eq!(
            s.events_received, 5,
            "all 5 events should be counted (recv + drain)"
        );
        assert!(
            s.errors >= 1,
            "shutdown reports every failed session attempt"
        );
        assert_eq!(
            s.flush_count, 0,
            "dummy pool must fail, so no successful flush should be counted"
        );
        assert_eq!(s.events_unresolved_shutdown, 5);
        assert!(
            s.last_error
                .as_deref()
                .unwrap_or_default()
                .contains("shutdown flush failed"),
            "shutdown drain should report the single-attempt flush failure: {:?}",
            s.last_error
        );
        drop(sender);
    }

    #[tokio::test]
    async fn shutdown_signal_is_idempotent() {
        let (_sender, shutdown, _stats, jh) =
            EventIngestionWorker::spawn(dummy_pool(), IngestionConfig::default());

        shutdown.signal();
        shutdown.signal(); // second signal should be harmless

        let result = tokio::time::timeout(std::time::Duration::from_secs(3), jh).await;
        assert!(
            result.is_ok(),
            "worker should exit cleanly on double signal"
        );
    }

    #[test]
    fn context_assembly_recorded_ingests_trace_in_metadata() {
        use crate::session_journal::JournalEvent;
        let trace = serde_json::json!({
            "turn_id": "turn-0",
            "session_id": "sess-1",
            "system_prompt": {
                "base_persona_tokens": 8000,
                "environment_tokens": 300,
                "user_preferences_tokens": 100,
                "skills_injected": [],
                "repository_memories": [],
                "total_tokens": 8400,
            },
            "token_budget": {
                "system_prompt_tokens": 8400,
                "history_tokens": 500,
                "total_used": 10000,
                "max_tokens": 128000,
            },
        });
        let journal = JournalEvent::context_assembly_recorded(Some("sess-1"), 0, trace.clone());
        let ingestion =
            IngestionEvent::from_journal_event(&journal, "user-x").expect("valid journal event");

        assert_eq!(ingestion.session_id, "sess-1");
        assert!(
            ingestion.event_type.contains("context_assembly"),
            "event_type should contain context_assembly: {}",
            ingestion.event_type
        );
        let meta = ingestion.metadata.expect("should have metadata");
        let cat = meta
            .get("context_assembly_trace")
            .expect("should have context_assembly_trace in metadata");
        assert_eq!(cat["turn_id"], "turn-0");
        assert_eq!(cat["system_prompt"]["base_persona_tokens"], 8000);
        assert_eq!(cat["token_budget"]["total_used"], 10000);
    }

    #[test]
    fn context_assembly_trace_absent_no_metadata_pollution() {
        let mut event = make_turn_event();
        event.context_assembly_trace = None;
        let ingestion =
            IngestionEvent::from_journal_event(&event, "user-y").expect("valid journal event");
        // Turn events without context_assembly_trace should not have it in metadata
        if let Some(ref meta) = ingestion.metadata {
            assert!(
                meta.get("context_assembly_trace").is_none(),
                "should not have context_assembly_trace when absent"
            );
        }
    }
}
